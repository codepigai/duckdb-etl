import os
import re
import time
import yaml
import duckdb
from datetime import timedelta
from dotenv import load_dotenv

ENV_PATTERN = re.compile(r"\$\{([^}:]+)(?::-([^}]*))?\}")


def render_env(text: str) -> str:
    """将字符串中的 ${VAR} 或 ${VAR:-default} 替换为真实环境变量"""
    def replace_match(match):
        var_name = match.group(1)
        default_val = match.group(2)
        val = os.getenv(var_name)
        if val is not None and val != "":
            return val
        if default_val is not None:
            return default_val
        raise EnvironmentError(f"缺少必要的环境变量: {var_name}，请检查 .env 或系统配置")

    return ENV_PATTERN.sub(replace_match, text)


def load_config(path: str = "config.yaml", env_file: str = ".env") -> dict:
    """加载 .env 和 YAML 配置，仅对实际用到的目标库校验环境变量"""
    load_dotenv(dotenv_path=env_file)
    with open(path, "r", encoding="utf-8") as f:
        cfg = yaml.safe_load(f)

    cfg["source"]["dsn"] = render_env(cfg["source"]["dsn"])

    used_targets = {t["target"] for t in cfg["tables"]}
    for name in used_targets:
        t_cfg = cfg["targets"][name]
        t_cfg["dsn"] = render_env(t_cfg["dsn"])
        t_cfg["schema"] = render_env(t_cfg["schema"])

    return cfg


def init_connection(cfg: dict) -> duckdb.DuckDBPyConnection:
    """初始化 DuckDB 会话并挂载源库与目标库"""
    con = duckdb.connect()

    # 1. 挂载 MySQL 5.7 源库（只读）
    con.execute("INSTALL mysql; LOAD mysql;")
    con.execute("SET mysql_tinyint1_as_boolean = false;")
    con.execute(f"ATTACH '{cfg['source']['dsn']}' AS src (TYPE MYSQL, READ_ONLY);")

    # 2. 按需挂载目标数仓
    used_targets = {t["target"] for t in cfg["tables"]}
    for name in used_targets:
        t_cfg = cfg["targets"][name]
        t_type = t_cfg["type"]
        if t_type == "postgres":
            con.execute("INSTALL postgres; LOAD postgres;")
            con.execute(f"ATTACH '{t_cfg['dsn']}' AS {name} (TYPE POSTGRES);")
        elif t_type == "mssql":
            con.execute("INSTALL mssql FROM community; LOAD mssql;")
            con.execute(f"ATTACH '{t_cfg['dsn']}' AS {name} (TYPE mssql);")
        else:
            raise ValueError(f"不支持的目标类型: {t_type}")

    return con


def table_exists(con: duckdb.DuckDBPyConnection, full_dst: str) -> bool:
    """检查目标表是否存在（同时兼容 PostgreSQL 和 SQL Server）"""
    try:
        con.execute(f"SELECT 1 FROM {full_dst} LIMIT 0;")
        return True
    except duckdb.CatalogException:
        return False
    except Exception as e:
        msg = str(e).lower()
        if any(k in msg for k in ("does not exist", "invalid object name", "not found")):
            return False
        raise


def sync_full(con: duckdb.DuckDBPyConnection, src_table: str, full_dst: str, cols_str: str) -> str:
    """全量覆盖同步；若目标表不存在则自动建表并全量写入"""
    if not table_exists(con, full_dst):
        con.execute(f"CREATE TABLE {full_dst} AS SELECT {cols_str} FROM src.{src_table};")
        return "INIT-FULL"

    con.execute("BEGIN TRANSACTION;")
    con.execute(f"TRUNCATE TABLE {full_dst};")
    con.execute(f"INSERT INTO {full_dst} ({cols_str}) SELECT {cols_str} FROM src.{src_table};")
    con.execute("COMMIT;")
    return "FULL"


def sync_incremental(
    con: duckdb.DuckDBPyConnection,
    src_table: str,
    full_dst: str,
    full_stg: str,
    cols_str: str,
    pk_list: list[str],
    cursor_col: str,
    lookback_min: int,
) -> tuple[str, int]:
    """基于水位线的增量同步；若目标表不存在则自动建表并全量初始化"""
    # 0. 目标表不存在 -> 自动建表 + 全量写入
    if not table_exists(con, full_dst):
        con.execute(f"CREATE TABLE {full_dst} AS SELECT {cols_str} FROM src.{src_table};")
        total_cnt = con.execute(f"SELECT COUNT(*) FROM {full_dst};").fetchone()[0]
        return "INIT-INCR", total_cnt

    # 1. 获取目标表当前水位线
    max_ts = con.execute(f"SELECT MAX({cursor_col}) FROM {full_dst}").fetchone()[0]
    if max_ts is None:
        watermark = "1970-01-01 00:00:00"
    else:
        watermark = (max_ts - timedelta(minutes=lookback_min)).strftime("%Y-%m-%d %H:%M:%S")

    # 2. 从 MySQL 抽取增量批次到 DuckDB 内存临时表
    con.execute(f"""
        CREATE OR REPLACE TEMP TABLE delta_batch AS
        SELECT {cols_str} FROM src.{src_table}
        WHERE {cursor_col} >= TIMESTAMP '{watermark}';
    """)
    delta_cnt = con.execute("SELECT COUNT(*) FROM delta_batch").fetchone()[0]
    if delta_cnt == 0:
        return "INCR", 0

    # 3. 写入目标库的 Staging 中转表
    con.execute(f"DROP TABLE IF EXISTS {full_stg};")
    con.execute(f"CREATE TABLE {full_stg} AS SELECT * FROM delta_batch;")

    # 4. 拼接单主键/复合主键的关联条件
    join_cond = " AND ".join([f"t.{k} = s.{k}" for k in pk_list])

    # 5. 事务内 Delete + Insert 实现 Upsert
    con.execute("BEGIN TRANSACTION;")
    con.execute(f"""
        DELETE FROM {full_dst} AS t
        WHERE EXISTS (SELECT 1 FROM {full_stg} AS s WHERE {join_cond});
    """)
    con.execute(f"INSERT INTO {full_dst} ({cols_str}) SELECT {cols_str} FROM {full_stg};")
    con.execute("COMMIT;")

    # 6. 清理中转表
    con.execute(f"DROP TABLE IF EXISTS {full_stg};")
    return "INCR", delta_cnt


def main():
    cfg = load_config("config.yaml", ".env")
    con = init_connection(cfg)
    con.execute("CALL start_ui_server();")
    for tbl in cfg["tables"]:
        start = time.time()
        target_name = tbl["target"]
        schema = cfg["targets"][target_name]["schema"]
        src_table = tbl["src_table"]
        dst_table = tbl["dst_table"]
        full_dst = f"{target_name}.{schema}.{dst_table}"
        full_stg = f"{target_name}.{schema}.stg_{dst_table}"
        cols_str = ", ".join(tbl["columns"])
        mode = tbl.get("mode", "full")

        try:
            if mode == "full":
                tag = sync_full(con, src_table, full_dst, cols_str)
                print(f"[OK] [{tag}] {src_table} -> {full_dst} ({time.time() - start:.2f}s)")
            elif mode == "incremental":
                tag, cnt = sync_incremental(
                    con,
                    src_table,
                    full_dst,
                    full_stg,
                    cols_str,
                    tbl["pk"],
                    tbl["cursor_col"],
                    tbl.get("lookback_minutes", 10),
                )
                print(f"[OK] [{tag}] {src_table} -> {full_dst} | 处理 {cnt} 行 ({time.time() - start:.2f}s)")
            else:
                raise ValueError(f"不支持的同步模式: {mode}")
        except Exception as e:
            try:
                con.execute("ROLLBACK;")
            except Exception:
                pass
            print(f"[FAIL] {src_table} -> {full_dst} | 错误: {e}")

    con.close()


if __name__ == "__main__":
    main()