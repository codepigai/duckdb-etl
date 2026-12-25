import os
import re
import json
import time
import duckdb
from datetime import datetime, timedelta
from dotenv import load_dotenv
from backend.models import get_db, perf_record, get_setting
from backend.mssql_ddl import (
    ddl_connect,
    ensure_indexes,
    normalize_index_key_columns,
    narrow_varchar_columns,
    resolve_pk_cols,
    drop_table_clean,
    reorganize_cci,
    mssql_table_exists,
    index_exists,
    cci_name,
)

ENV_PATTERN = re.compile(r"\$\{([^}:]+)(?::-([^}]*))?\}")


def _log(logs: list, msg: str, level: str = "INFO"):
    logs.append(f"[{datetime.now().strftime('%H:%M:%S')}] {level}  {msg}")


# --- 系统参数（系统管理页可调）：mssql 查询超时 / 抽取重试策略 ---

def apply_mssql_settings(con: duckdb.DuckDBPyConnection):
    """应用 mssql 扩展会话参数（LOAD mssql 之后调用）。
    mssql_query_timeout：查询静默超时秒数（0=不限）。扩展默认仅 30 秒——
    源库走 linked server 视图等慢查询，服务端 30 秒不回包即断连，
    报 "IO Error: Connection closed while waiting for COLMETADATA"。"""
    try:
        timeout = int(get_setting("mssql_query_timeout", "300"))
    except Exception:
        timeout = 300
    con.execute(f"SET mssql_query_timeout = {max(0, timeout)};")


def conn_transient_error(e: Exception) -> bool:
    """是否为连接类瞬时错误（可重抽）：断连 / 重置 / 超时等 IO 层问题。
    SQL 语义错误（列不存在 / 语法等）不重试。"""
    msg = str(e).lower()
    return any(k in msg for k in (
        "io error", "connection closed", "connection reset", "broken pipe",
        "connection refused", "connection aborted", "connection timed out",
        "login timeout", "timeout expired", "server closed", "failed to connect",
    ))


def extract_retry_settings() -> tuple:
    """抽取重试策略（系统管理页可调）：(重试次数, 重试间隔秒)。"""
    try:
        cnt = max(0, int(get_setting("extract_retry_count", "2")))
    except Exception:
        cnt = 2
    try:
        gap = max(0, int(get_setting("extract_retry_interval", "30")))
    except Exception:
        gap = 30
    return cnt, gap


def extract_with_retry(fn, logs: list = None, step_desc: str = "源库抽取"):
    """源库抽取遇连接类瞬时错误自动重抽（只重跑只读抽取动作，不碰已写入数据）。
    fn: 零参可调用（内部执行抽取语句，可返回暂存表名等结果）；重试次数/间隔由系统管理参数配置。"""
    retry_cnt, retry_gap = extract_retry_settings()
    if retry_cnt <= 0:
        return fn()
    attempt = 0
    while True:
        try:
            return fn()
        except Exception as e:
            if attempt >= retry_cnt or not conn_transient_error(e):
                raise
            attempt += 1
            if logs is not None:
                _log(logs, f"[RETRY] {step_desc} 连接类错误中断（{str(e)[:120]}），"
                           f"{retry_gap}s 后第 {attempt}/{retry_cnt} 次重抽", "WARN")
            time.sleep(retry_gap)


def drop_stg_variants(con, dst_schema: str, base: str, max_n: int = 0):
    """尽力清理暂存表残留（含历次重抽的独立表名变体）。残留表可能被服务端孤儿语句
    占锁（DROP 会被 mssql 扩展静默跳过），故逐个 try/except 不阻塞主流程。"""
    for n in range(0, max(0, max_n) + 1):
        name = base if n == 0 else f"{base}_r{n}"
        try:
            con.execute(f"DROP TABLE IF EXISTS {qname('dst', dst_schema, name)};")
        except Exception:
            pass


def render_env(text: str) -> str:
    load_dotenv(dotenv_path=os.path.join(os.path.dirname(os.path.dirname(os.path.abspath(__file__))), ".env"),
                override=True)
    def replace_match(match):
        var_name, default_val = match.group(1), match.group(2)
        val = os.getenv(var_name)
        if val:
            return val
        if default_val is not None:
            return default_val
        raise EnvironmentError(f"缺少环境变量: {var_name}")
    return ENV_PATTERN.sub(replace_match, text)

def table_exists(con: duckdb.DuckDBPyConnection, full_dst: str) -> bool:
    try:
        con.execute(f"SELECT 1 FROM {full_dst} LIMIT 0;")
        return True
    except Exception as e:
        msg = str(e).lower()
        if any(k in msg for k in ("does not exist", "invalid object name", "not found", "catalog")):
            return False
        raise

def norm_ident(name: str) -> str:
    """归一化标识符：剥掉首尾空白与历史配置里 MySQL 风格的反引号包裹（如 `position`）。
    旧版引擎把反引号当引号解析（语义即 position），剥除后语义不变"""
    s = str(name).strip()
    if len(s) >= 2 and s.startswith("`") and s.endswith("`"):
        s = s[1:-1].replace("``", "`")
    return s


def qid(name: str) -> str:
    """DuckDB 标识符引用（双引号）：兼容 group/type/user 等保留字列名。
    DuckDB 引号标识符匹配不区分大小写（仅保留大小写），对既有配置无影响"""
    return '"' + norm_ident(name).replace('"', '""') + '"'


def qname(*parts: str) -> str:
    """多段限定名的 SQL 引用：('dst', 'dbo', 't') -> "dst"."dbo"."t\""""
    return ".".join(qid(p) for p in parts)


def qts(name: str) -> str:
    """T-SQL 标识符引用（方括号）：转义 ] 防标识符逃逸。
    拼入 mssql_scan 的 T-SQL 文本前整体过 tsql_literal 转义单引号"""
    return "[" + norm_ident(name).replace("]", "]]") + "]"


def tsql_literal(tsql: str) -> str:
    """整段 T-SQL 嵌入 mssql_scan('alias', '<T-SQL>') 单引号字符串：单引号翻倍。
    注意对整段只做一次转义（内部标识符值不要再单独转义）"""
    return tsql.replace("'", "''")


def split_src_name(src_t: str) -> tuple:
    """拆源表限定名为 (database, schema, table)，空串表示未指定。
    三段 = 库.schema.表（仅 mssql 源支持跨库）；两段 = schema.表；一段 = 表"""
    parts = [norm_ident(p) for p in str(src_t).split(".")]
    if len(parts) == 1:
        return "", "", parts[0]
    if len(parts) == 2:
        return "", parts[0], parts[1]
    if len(parts) == 3:
        return parts[0], parts[1], parts[2]
    raise ValueError(f"源表名不支持超过三段的限定名: {src_t}")


def src_ref(src_t: str, alias: str = "src") -> str:
    """源表 SQL 引用（mysql/postgres）：支持 schema.table 限定名，裸表名保持原行为。
    三段限定名（库.schema.表）仅 mssql 源支持（走 src_relation 的 T-SQL 通路），此处拒绝。
    alias 为 ATTACH 时的数据库别名（transform 模块多数据源时使用，默认 'src' 保持原行为）"""
    if "." in src_t:
        schema, tbl = src_t.split(".", 1)
        if "." in tbl:
            raise ValueError(f"源表名 {src_t} 仅 SQL Server 源支持三段限定名（库.schema.表）")
        return f"{alias}.{qid(schema)}.{qid(tbl)}"
    return f"{alias}.{qid(src_t)}"


def _is_non_unicode(ty: str) -> bool:
    base = ty.upper().split("(")[0].strip()
    return base in ("VARCHAR", "CHAR", "TEXT",
                    "MSSQL_VARCHAR", "MSSQL_CHAR", "MSSQL_TEXT")


def attach_mssql_db(con, dsn: str, alias: str, read_only: bool = False):
    """挂载 mssql。SQL Server 2008 的 ATTACH 启动校验查询含 THROW 语法（2012+）会失败，
    自动降级 lazy_validation 跳过启动校验（不影响数据读写）"""
    ro = ", READ_ONLY" if read_only else ""
    try:
        con.execute(f"ATTACH '{dsn}' AS {alias} (TYPE mssql{ro});")
    except Exception as e:
        msg = str(e)
        if "THROW" not in msg and "Incorrect syntax" not in msg:
            raise
        con.execute(f"ATTACH '{dsn}' AS {alias} (TYPE mssql{ro}, lazy_validation true);")


def lake_data_path(conn_row) -> str:
    """ducklake 连接的 Parquet 数据目录：相对路径按工作目录（容器 /app）解析，统一补尾部斜杠"""
    p = str(conn_row["data_path"] or "").strip()
    if not p:
        raise ValueError(f"ducklake 连接 `{conn_row['name']}` 未配置 DATA_PATH（Parquet 数据目录）")
    if not os.path.isabs(p):
        p = os.path.abspath(p)
    return p.rstrip("/") + "/"


def attach_ducklake(con, meta_dsn: str, data_path: str, alias: str, read_only: bool = False):
    """挂载 DuckLake 湖仓：目录元数据存 PostgreSQL（meta_dsn 形如 ducklake:postgres:...），
    数据文件存 DATA_PATH 下的 Parquet。DuckLake 提供 ACID 事务与快照时间旅行"""
    con.execute("INSTALL ducklake; LOAD ducklake;")
    con.execute("INSTALL postgres; LOAD postgres;")
    ro = ", READ_ONLY" if read_only else ""
    con.execute(f"ATTACH '{meta_dsn}' AS {alias} (DATA_PATH '{data_path}'{ro});")


def fileset_dir(conn_id) -> str:
    """文件数据集（type='file' 连接）的存储目录：每连接一个文件池"""
    return os.path.join("data", "filesets", str(conn_id))


def fileset_parquet_path(conn_id: int, fid: int) -> str:
    """文件记录对应的 Parquet 数据文件（一文件=一表）"""
    return os.path.join(fileset_dir(conn_id), "files", f"{fid}.parquet")


def attach_file_dataset(con, conn_row, alias: str, read_only: bool = False):
    """挂载文件数据集源：按上传记录建内存视图 alias.main.表 = read_parquet(...)。
    Parquet 只读天然并发，规避 DuckDB 同进程同库文件「句柄独占」限制
    （多查询会话 / 上传 / 删除 可并存）；尚无上传时挂载空内存库"""
    from backend.models import get_db
    con.execute(f"ATTACH ':memory:' AS {qid(alias)};")
    db = get_db()
    try:
        rows = db.execute(
            "SELECT id, table_name FROM file_datasets WHERE conn_id = ? ORDER BY id",
            (conn_row["id"],)).fetchall()
    finally:
        db.close()
    for r in rows:
        p = fileset_parquet_path(conn_row["id"], r["id"])
        if os.path.exists(p):
            con.execute(
                f"CREATE SCHEMA IF NOT EXISTS {qid(alias)}.main;"
                f"CREATE OR REPLACE VIEW {qid(alias)}.main.{qid(r['table_name'])} AS "
                f"SELECT * FROM read_parquet('{p}');")


def mssql_columns_meta(con, alias: str, tbl: str):
    """源表列元数据 (schema, {列名: 类型})。

    支持三段限定名（库.schema.表）跨库取元数据：跨库时 duckdb_columns() 看不到其他库，
    直接查服务端 [{库}].INFORMATION_SCHEMA.COLUMNS。

    duckdb_columns() 的元数据查询含 THROW 语法（SQL Server 2012+），2008 及以下会失败，
    失败时回退 INFORMATION_SCHEMA（2008 兼容）。
    """
    db, explicit_schema, short = split_src_name(tbl)
    if db:
        where = f"TABLE_NAME = '{short}'"
        if explicit_schema:
            where += f" AND TABLE_SCHEMA = '{explicit_schema}'"
        inner = (f"SELECT TABLE_SCHEMA, COLUMN_NAME, DATA_TYPE FROM {qts(db)}.INFORMATION_SCHEMA.COLUMNS "
                 f"WHERE {where} ORDER BY ORDINAL_POSITION")
        rows = con.execute(
            f"SELECT TABLE_SCHEMA, COLUMN_NAME, DATA_TYPE FROM mssql_scan('{alias}', '{tsql_literal(inner)}')"
        ).fetchall()
    else:
        try:
            sql = ("SELECT schema_name, column_name, data_type FROM duckdb_columns() "
                   "WHERE database_name = ? AND table_name = ?")
            params = [alias, short]
            if explicit_schema:
                sql += " AND schema_name = ?"
                params.append(explicit_schema)
            rows = con.execute(sql, params).fetchall()
        except Exception:
            where = f"TABLE_NAME = '{short}'"
            if explicit_schema:
                where += f" AND TABLE_SCHEMA = '{explicit_schema}'"
            inner = ("SELECT TABLE_SCHEMA, COLUMN_NAME, DATA_TYPE FROM INFORMATION_SCHEMA.COLUMNS "
                     f"WHERE {where} ORDER BY ORDINAL_POSITION")
            rows = con.execute(
                f"SELECT TABLE_SCHEMA, COLUMN_NAME, DATA_TYPE FROM mssql_scan('{alias}', '{tsql_literal(inner)}')"
            ).fetchall()
    schema = explicit_schema
    if not schema:
        schemas = {r[0] for r in rows}
        schema = schemas.pop() if len(schemas) == 1 else "dbo"
    return schema, {r[1]: r[2] for r in rows}


def source_varchar_lengths(con, src_conn, src_t: str, alias: str = "src") -> dict:
    """源表字符列的定义长度 {列名小写: 字符数}——mssql 目标建表收窄用（查不到返回 {}，保持 max）。
    mysql/postgres 走 information_schema（扫描器可查）；mssql 走 INFORMATION_SCHEMA（含跨库三段名）。
    探测失败不阻塞同步（返回 {} 即旧行为）。"""
    out = {}
    try:
        stype = src_conn["type"]
        db, explicit_schema, short = split_src_name(src_t)
        if stype in ("mysql", "postgres"):
            if stype == "mysql":
                schema = explicit_schema or ""
                if not schema:
                    m = re.search(r"database=([^\s;]+)", render_env(src_conn["dsn"]), re.IGNORECASE)
                    schema = m.group(1) if m else ""
            else:
                schema = explicit_schema or "public"
            if not schema:
                return {}
            rows = con.execute(
                f"SELECT column_name, character_maximum_length "
                f"FROM {qid(alias)}.information_schema.columns "
                f"WHERE table_schema = ? AND table_name = ?",
                [schema, short]).fetchall()
        elif stype == "mssql":
            where = f"TABLE_NAME = '{short}'"
            if explicit_schema:
                where += f" AND TABLE_SCHEMA = '{explicit_schema}'"
            scope = f"{qts(db)}." if db else ""
            inner = (f"SELECT COLUMN_NAME, CHARACTER_MAXIMUM_LENGTH FROM {scope}INFORMATION_SCHEMA.COLUMNS "
                     f"WHERE {where} AND CHARACTER_MAXIMUM_LENGTH IS NOT NULL")
            rows = con.execute(
                f"SELECT COLUMN_NAME, CHARACTER_MAXIMUM_LENGTH FROM mssql_scan('{alias}', '{tsql_literal(inner)}')"
            ).fetchall()
        else:
            return {}
        for name, ln in rows:
            if ln and 1 <= int(ln) <= 4000:
                out[str(name).lower()] = int(ln)
    except Exception:
        return {}
    return out


def src_relation(con, src_conn, src_t: str, cols: list, where_sql: str = "",
                 alias: str = "src", tbl_alias: str = "") -> str:
    """生成 FROM 子句中的源数据关系，where_sql 为不含 WHERE 关键字的过滤条件。
    alias 为 ATTACH 时的数据库别名（transform 模块多数据源时使用，默认 'src' 保持原行为）。
    tbl_alias 为源表的关系别名（transform 输入别名）：给了之后过滤条件里可用
    `别名.列名` 限定（如 pir.fbk11='1'），默认 '' 不加别名保持原行为。

    - mysql / postgres：`alias.表` 引用，过滤条件下推由 DuckDB 处理
    - mssql：走 `mssql_scan('alias', '<T-SQL>')`，非 Unicode 字符列在服务端
      CONVERT(NVARCHAR(MAX)) 后返回——mssql 扩展对非 UTF-8 排序规则（如
      Chinese_PRC/GBK）的 varchar 列按字节原样返回，直接扫描会乱码；
      过滤条件必须写进内层 T-SQL，保证在 SQL Server 端执行
    """
    if src_conn["type"] != "mssql":
        ref = src_ref(src_t, alias)
        if tbl_alias:
            ref = f"{ref} AS {qid(tbl_alias)}"
        return f"{ref} WHERE {where_sql}" if where_sql else ref

    db, schema, tbl = split_src_name(src_t)
    # 识别非 Unicode 字符列（需转换），同时解析裸表名所在 schema（2008 兼容回退）；
    # 三段名（库.schema.表）跨库取数：T-SQL 三段名 [库].[schema].[表]，同连接直读
    resolved_schema, ty_map = mssql_columns_meta(con, alias, src_t)
    schema = schema or resolved_schema
    if cols is None:
        cols = list(ty_map.keys())   # 未指定投影 = 全部列（比对等场景不配列清单）
    non_uni = [c for c in cols if _is_non_unicode(ty_map.get(c, ""))]
    proj = []
    for c in cols:
        if c in non_uni:
            proj.append(f"CONVERT(NVARCHAR(MAX), {qts(c)}) AS {qts(c)}")
        else:
            proj.append(qts(c))
    # 注意：WHERE 中不可出现 varchar 列谓词——那会触发扩展的“解码模式”
    # （对非法字节行报提供程序 7339 错误）。字节模式返回 GBK 乱码（可逆），
    # 由调用方经 BLOB 还原 + 服务端 TRY_CONVERT 解码（见 run_task）。
    tbl_ref = f"{qts(db)}.{qts(schema)}.{qts(tbl)}" if db else f"{qts(schema)}.{qts(tbl)}"
    if tbl_alias:
        tbl_ref += f" AS {qts(tbl_alias)}"
    inner = f"SELECT {', '.join(proj)} FROM {tbl_ref}"
    if where_sql:
        inner += f" WHERE {where_sql}"
    return f"mssql_scan('{alias}', '{tsql_literal(inner)}')"


def non_uni_columns(con, src_t: str, cols: list, alias: str = "src") -> list:
    """mssql 源表配置字段中属于非 Unicode 字符列（varchar/char/text）的部分"""
    _, ty_map = mssql_columns_meta(con, alias, src_t)
    return [c for c in cols if _is_non_unicode(ty_map.get(c, ""))]


# CP1252 逆映射：字节模式乱码 = 原始字节按 CP1252 展开（0x80-0x9F 区映射到特殊字符，
# 如 0x94→U+201D、0x8E→U+017D），还原时必须按此表折回字节，否则 GBK1 区生僻字损坏
_CP1252_INV = {
    8364: 128, 8218: 130, 402: 131, 8222: 132, 8230: 133, 8224: 134, 8225: 135,
    8240: 136, 8249: 137, 338: 140, 381: 142, 8216: 145, 8217: 146, 8220: 147,
    8221: 148, 8226: 149, 8211: 150, 8212: 151, 8482: 153, 8250: 154, 339: 156,
    382: 158, 376: 159,
}


def mojibake_blob_expr(col: str) -> str:
    """字节模式乱码（原始字节按 CP1252 展开的字符串）→ 原始字节 BLOB，可逆无损"""
    q = col.replace('"', '""')
    when_sql = " ".join(f"WHEN {cp} THEN {b}" for cp, b in _CP1252_INV.items())
    byte_expr = (f"CASE ord(x) {when_sql} "
                 f"ELSE (CASE WHEN ord(x) > 255 THEN 63 ELSE ord(x) END) END")
    return (f"unhex(array_to_string(list_transform(string_split(\"{q}\", ''), "
            f"lambda x: lpad(hex({byte_expr}), 2, '0')), ''))")


def decode_select_expr(col: str, need_decode: bool) -> str:
    """服务端解码表达式：原始字节 → VARCHAR（按库默认代码页 GBK 解释）→ TRY 转 Unicode，
    非法字节行优雅降级为 NULL"""
    if need_decode:
        return f"TRY_CONVERT(NVARCHAR(MAX), CAST([{col}] AS VARCHAR(MAX))) AS [{col}]"
    return f"[{col}]"


def gbk_decode_expr(col: str) -> str:
    """值级守卫的 GBK 解码（DuckDB 内，ducklake 目标 / transform 输入用）：
    仅当值含 Latin-1 区字符（乱码特征，GBK 双字节经 CP1252 展开必然落 0x80-0xFF）才解码，
    干净文本（数仓表读回 / 纯 ASCII）原样通过——同列可能混杂两种形态，按值判别最稳"""
    q = qid(col)
    return (f"CASE WHEN regexp_matches({q}, '[\u0080-\u00ff]') "
            f"THEN gbk_decode({mojibake_blob_expr(col)}) ELSE {q} END AS {q}")


# MSSQL_ 包装类型 → duckdb 原生类型（ducklake/parquet 不识别包装类型，
# 会报 "Unsupported user-defined type"，写入前需 CAST 归一）
_MSSQL_NATIVE = {
    "NVARCHAR": "VARCHAR", "NCHAR": "VARCHAR", "VARCHAR": "VARCHAR", "CHAR": "VARCHAR",
    "NTEXT": "VARCHAR", "TEXT": "VARCHAR",
    "BIT": "BOOLEAN", "TINYINT": "SMALLINT", "INT": "INTEGER", "BIGINT": "BIGINT",
    "FLOAT": "DOUBLE", "REAL": "FLOAT",
    "MONEY": "DECIMAL(19,4)", "SMALLMONEY": "DECIMAL(19,4)",
    "DATETIME": "TIMESTAMP", "SMALLDATETIME": "TIMESTAMP", "DATETIME2": "TIMESTAMP",
    "DATETIMEOFFSET": "TIMESTAMP", "DATE": "DATE", "TIME": "TIME",
    "UNIQUEIDENTIFIER": "VARCHAR", "SQL_VARIANT": "VARCHAR", "XML": "VARCHAR",
    "BINARY": "BLOB", "VARBINARY": "BLOB", "IMAGE": "BLOB",
}


def _mssql_native_type(ts: str) -> str:
    """MSSQL_NVARCHAR(30) -> VARCHAR；MSSQL_NUMERIC(38,4) -> DECIMAL(38,4)"""
    body = str(ts)[len("MSSQL_"):]
    base = body.split("(")[0].strip().upper()
    if base in ("NUMERIC", "DECIMAL"):
        return "DECIMAL" + body[len(base):] if "(" in body else "DECIMAL(38,18)"
    return _MSSQL_NATIVE.get(base, "VARCHAR")   # 未知包装类型兜底 VARCHAR


def ducklake_native_casts(con, rel: str) -> dict:
    """检测关系中需要归一的 MSSQL_ 包装列 → {列名: 原生类型}（写 ducklake 前 CAST 用）"""
    out = {}
    try:
        for row in con.execute(f"DESCRIBE SELECT * FROM {rel}").fetchall():
            name, ty = row[0], str(row[1])
            if ty.upper().startswith("MSSQL_"):
                out[name] = _mssql_native_type(ty)
    except Exception:
        pass   # 元数据探测失败不阻塞（无包装列时按原样写）
    return out


def write_rows_staged(con, ddl_con, dst_schema: str, dst_t: str, cols: list,
                      non_uni: list, src_rel: str, sync_ts: str, with_audit: bool,
                      logs: list = None):
    """全量写入（乱码列通道）：duckdb 字节暂存 → 服务端 TRY 解码 INSERT → 清理暂存。
    返回（抽取耗时, 写入耗时）供阶段耗时统计"""
    stg_base = f"stg_bin_{dst_t}"
    blob_proj = ", ".join(
        f'{mojibake_blob_expr(c)} AS {qid(c)}' if c in non_uni else qid(c) for c in cols)
    _attempt = {"n": 0}

    def _extract():
        # 每次重抽换独立暂存表名（stg_bin_x / stg_bin_x_r1 …）：目标库暂存表非事务性，
        # 抽取中断会留空表壳，且被杀连接的服务端语句可能仍在写表（DROP 被静默跳过），
        # 固定表名会与残留互相踩；独立表名彻底避让
        n = _attempt["n"]
        _attempt["n"] += 1
        name = stg_base if n == 0 else f"{stg_base}_r{n}"
        con.execute(f"DROP TABLE IF EXISTS {qname('dst', dst_schema, name)};")
        con.execute(f"CREATE TABLE {qname('dst', dst_schema, name)} AS SELECT {blob_proj} FROM {src_rel};")
        return name

    drop_stg_variants(con, dst_schema, stg_base, extract_retry_settings()[0] + 1)
    t0 = time.time()
    stg_used = extract_with_retry(_extract, logs, f"抽取 {src_rel}")
    e_dur = time.time() - t0
    col_list = ", ".join(f"[{c}]" for c in cols)
    sel = ", ".join(decode_select_expr(c, c in non_uni) for c in cols)
    if with_audit:
        col_list += ", [duckengine_createtime], [duckengine_updatetime]"
        sel += f", '{sync_ts}', '{sync_ts}'"
    cur = ddl_con.cursor()
    try:
        t0 = time.time()
        cur.execute(
            f"INSERT INTO [{dst_schema}].[{dst_t}] ({col_list}) "
            f"SELECT {sel} FROM [{dst_schema}].[{stg_used}]"
        )
        w_dur = time.time() - t0
    finally:
        cur.close()
    drop_stg_variants(con, dst_schema, stg_base, extract_retry_settings()[0] + 1)
    return e_dur, w_dur


def run_task(task_id: int, trigger_by: str = "API", table_id: int = None) -> dict:
    """执行同步任务。table_id 非空时只跑指定表（表级触发，供分时调度），
    不传保持原行为：跑该任务下全部启用表。"""
    db = get_db()
    task = db.execute("SELECT * FROM tasks WHERE id = ?", (task_id,)).fetchone()
    if not task:
        raise ValueError(f"任务 ID={task_id} 不存在")

    src_conn = db.execute("SELECT * FROM connections WHERE id = ?", (task["source_id"],)).fetchone()
    dst_conn = db.execute("SELECT * FROM connections WHERE id = ?", (task["target_id"],)).fetchone()
    sql = "SELECT * FROM task_tables WHERE task_id = ? AND enabled = 1"
    params = [task_id]
    if table_id:
        sql += " AND id = ?"
        params.append(table_id)
    tables = db.execute(sql, params).fetchall()

    now_str = datetime.now().strftime("%Y-%m-%d %H:%M:%S")
    cur = db.execute(
        "INSERT INTO task_runs (task_id, kind, trigger_by, status, started_at) VALUES (?, 'SYNC', ?, 'RUNNING', ?)",
        (task_id, trigger_by, now_str),
    )
    run_id = cur.lastrowid
    db.execute("UPDATE tasks SET last_status = 'RUNNING', last_run_at = ? WHERE id = ?", (now_str, task_id))
    db.commit()

    logs = [f"[{now_str}] INFO  开始执行任务 #{task_id} ({task['name']})，触发方式: {trigger_by}"
            + (f"，仅同步表配置 #{table_id}" if table_id else "")]
    start_total = time.time()
    total_rows = 0
    failed_cnt = 0
    tables_result = []   # 逐表执行结果（返回给调用方）

    def _perf(phase, step, obj, rows, dur, detail=""):
        """阶段耗时统计（EXTRACT 抽取 / WRITE 写入）"""
        perf_record(run_id, "SYNC", task_id, phase, step,
                    db_type=(src_conn["type"] if phase == "EXTRACT" else dst_conn["type"]),
                    conn_id=(task["source_id"] if phase == "EXTRACT" else task["target_id"]),
                    object_name=obj, rows_count=rows, duration=dur, detail=detail)

    con = duckdb.connect()
    ddl_con = None   # SQL Server DDL 直连（建索引 / 干净删表），仅 mssql 目标库
    try:
        # 资源预算：限制单会话内存水位（超出溢出 temp 落盘），防止长期运行的进程内存棘轮
        _tmp = os.path.join("data", "duckdb-temp", "sync")
        os.makedirs(_tmp, exist_ok=True)
        con.execute(f"SET temp_directory = '{_tmp}';")
        con.execute("SET memory_limit = '4GB';")
        con.execute("SET max_temp_directory_size = '20GB';")
        # 1. 挂载源库（mysql / mssql / postgres / ducklake 均支持，只读）
        src_dsn = render_env(src_conn["dsn"])
        if src_conn["type"] == "mysql":
            con.execute("INSTALL mysql; LOAD mysql;")
            con.execute("SET mysql_tinyint1_as_boolean = false;")
            con.execute(f"ATTACH '{src_dsn}' AS src (TYPE MYSQL, READ_ONLY);")
        elif src_conn["type"] == "mssql":
            con.execute("INSTALL mssql FROM community; LOAD mssql;")
            apply_mssql_settings(con)
            attach_mssql_db(con, src_dsn, "src", read_only=True)
        elif src_conn["type"] == "postgres":
            con.execute("INSTALL postgres; LOAD postgres;")
            con.execute(f"ATTACH '{src_dsn}' AS src (TYPE POSTGRES, READ_ONLY);")
        elif src_conn["type"] == "ducklake":
            attach_ducklake(con, src_dsn, lake_data_path(src_conn), "src", read_only=True)
        elif src_conn["type"] == "file":
            attach_file_dataset(con, src_conn, "src", read_only=True)

        # 2. 挂载目标库
        dst_dsn = render_env(dst_conn["dsn"])
        dst_schema = render_env(dst_conn["schema_name"])
        if dst_conn["type"] == "mssql":
            con.execute("INSTALL mssql FROM community; LOAD mssql;")
            apply_mssql_settings(con)
            attach_mssql_db(con, dst_dsn, "dst")
            ddl_con = ddl_connect(dst_dsn)
        elif dst_conn["type"] == "postgres":
            con.execute("INSTALL postgres; LOAD postgres;")
            con.execute(f"ATTACH '{dst_dsn}' AS dst (TYPE POSTGRES);")
        elif dst_conn["type"] == "ducklake":
            attach_ducklake(con, dst_dsn, lake_data_path(dst_conn), "dst")
            # 目标 schema 幂等创建（DuckLake 不会自动建 schema）
            con.execute(f"CREATE SCHEMA IF NOT EXISTS {qname('dst', dst_schema)};")

        logs.append(f"[{datetime.now().strftime('%H:%M:%S')}] INFO  源库与目标库挂载成功")
        if ddl_con:
            logs.append(f"[{datetime.now().strftime('%H:%M:%S')}] INFO  SQL Server DDL 通道就绪（索引维护 / 干净删表）")

        # 3. 逐表同步
        for tbl in tables:
            t_start = time.time()
            src_t, dst_t = norm_ident(tbl["src_table"]), norm_ident(tbl["dst_table"])
            full_dst = f"dst.{dst_schema}.{dst_t}"       # 日志展示用
            dst_ref = qname("dst", dst_schema, dst_t)    # SQL 引用（引号标识符，兼容保留字/特殊字符）
            stg_ref = qname("dst", dst_schema, f"stg_{dst_t}")
            cols = [norm_ident(c) for c in json.loads(tbl["columns"])]
            pk_list = [norm_ident(c) for c in json.loads(tbl["pk_cols"])]
            cols_str = ", ".join(qid(c) for c in cols)
            create_cci = bool(tbl["create_cci"])
            create_pk_idx = bool(tbl["create_pk_index"])
            # 附带审计字段的写入列
            sync_ts = datetime.now().strftime("%Y-%m-%d %H:%M:%S")
            ct_col, ut_col = qid("duckengine_createtime"), qid("duckengine_updatetime")
            dst_cols_with_audit = f"{cols_str}, {ct_col}, {ut_col}"
            mode = tbl["mode"]
            watermark_str = ""
            rows_cnt = 0

            try:
                exists = table_exists(con, dst_ref)
                # 源数据关系（mssql 源走 mssql_scan 字节模式，防非 UTF-8 排序规则乱码/坏行报错）
                src_empty = src_relation(con, src_conn, src_t, cols, "1 = 0")
                src_full = src_relation(con, src_conn, src_t, cols)
                # mssql 源的非 Unicode 字符列解码通道：
                # - mssql 目标库：字节暂存 + 服务端 TRY 解码（write_rows_staged / stg_txt）
                # - ducklake 目标库：DuckDB 内 gbk_decode UDF 解码（与服务端字节等价）
                # - 其他目标库：暂不支持（明确报错）
                non_uni = non_uni_columns(con, src_t, cols) if src_conn["type"] == "mssql" else []
                ducklake_dst = dst_conn["type"] == "ducklake"
                decode_in_duckdb = bool(non_uni) and ducklake_dst
                if non_uni and not ddl_con and not ducklake_dst:
                    raise ValueError(
                        "MSSQL 源含非 Unicode 字符列（GBK 等排序规则），暂仅支持 SQL Server / DuckLake 目标库"
                        "（SQL Server 走服务端解码通道，DuckLake 走引擎内解码）"
                    )
                if decode_in_duckdb:
                    from backend.transform_engine import register_gbk_udf
                    register_gbk_udf(con)
                # 业务列投影：ducklake 目标乱码列值级守卫解码 + MSSQL_ 包装列 CAST 归一
                # （MSSQL_NVARCHAR 等包装类型 ducklake 不识别，报 Unsupported user-defined type）
                native_casts = ducklake_native_casts(con, src_empty) if ducklake_dst else {}

                def _col_expr(c):
                    if c in non_uni and decode_in_duckdb:
                        return gbk_decode_expr(c)
                    if c in native_casts:
                        return f"CAST({qid(c)} AS {native_casts[c]}) AS {qid(c)}"
                    return qid(c)

                cols_sel = ", ".join(_col_expr(c) for c in cols)
                select_with_audit = (f"{cols_sel}, TIMESTAMP '{sync_ts}' AS {ct_col}, "
                                     f"TIMESTAMP '{sync_ts}' AS {ut_col}")

                if not exists:
                    # 首次同步（full/incremental 相同）：① 建表 → ② 键列归一化（空表秒级）→ ③ 写入初始全量 → ④ 建索引
                    init_tag = f"INIT-{mode.upper()}"
                    step_log = lambda lv, msg: _log(logs, f"[{init_tag}] {msg}", lv)  # noqa: E731
                    con.execute(f"CREATE TABLE {dst_ref} AS SELECT {select_with_audit} FROM {src_empty};")
                    _log(logs, f"[{init_tag}] 建表 {full_dst}（含审计字段 duckengine_createtime / duckengine_updatetime）")
                    if ddl_con:
                        _vlen = source_varchar_lengths(con, src_conn, src_t)
                        if _vlen:
                            narrow_varchar_columns(ddl_con, dst_schema, dst_t, _vlen, log=step_log)
                    if ddl_con and create_pk_idx:
                        normalize_index_key_columns(ddl_con, dst_schema, dst_t,
                                                    resolve_pk_cols(cols, pk_list), log=step_log)
                    if non_uni and ddl_con:
                        e_dur, w_dur = write_rows_staged(con, ddl_con, dst_schema, dst_t, cols, non_uni,
                                                         src_full, sync_ts, with_audit=True, logs=logs)
                    else:
                        # 抽取/写入分相：源库 → 本地暂存 → 目标库（与增量/GBK 通道一致，阶段耗时可分别统计）
                        t0 = time.time()
                        extract_with_retry(
                            lambda: con.execute(
                                f"CREATE OR REPLACE TEMP TABLE __stg_load AS SELECT {select_with_audit} FROM {src_full};"),
                            logs, f"抽取 {src_t}")
                        e_dur = time.time() - t0
                        t0 = time.time()
                        con.execute(f"INSERT INTO {dst_ref} ({dst_cols_with_audit}) SELECT * FROM __stg_load;")
                        w_dur = time.time() - t0
                        con.execute("DROP TABLE IF EXISTS __stg_load;")
                    rows_cnt = con.execute(f"SELECT COUNT(*) FROM {dst_ref};").fetchone()[0]
                    _log(logs, f"[{init_tag}] 写入初始全量数据 {src_t} -> {full_dst} | {rows_cnt} 行")
                    _perf("EXTRACT", "source_extract", src_t, rows_cnt, e_dur)
                    _perf("WRITE", "target_write", dst_t, rows_cnt, w_dur)
                    if ddl_con:
                        t0 = time.time()
                        ensure_indexes(ddl_con, dst_schema, dst_t, cols, create_cci, create_pk_idx, pk_list,
                                       log=step_log)
                        _perf("WRITE", "index_build", dst_t, rows_cnt, time.time() - t0, detail=init_tag)
                    tag = init_tag
                elif mode == "full":
                    if ddl_con:
                        # SQL Server：干净删表重建，连同索引一起删除，数据页回收不留残留
                        step_log = lambda lv, msg: _log(logs, f"[FULL] {msg}", lv)  # noqa: E731
                        drop_table_clean(ddl_con, dst_schema, dst_t)
                        _log(logs, f"[FULL] DROP TABLE {full_dst}（含索引，数据页已回收）")
                        con.execute(f"CREATE TABLE {dst_ref} AS SELECT {select_with_audit} FROM {src_empty};")
                        _log(logs, f"[FULL] 建表 {full_dst}（含审计字段）")
                        if ddl_con:
                            _vlen = source_varchar_lengths(con, src_conn, src_t)
                            if _vlen:
                                narrow_varchar_columns(ddl_con, dst_schema, dst_t, _vlen, log=step_log)
                        if create_pk_idx:
                            normalize_index_key_columns(ddl_con, dst_schema, dst_t,
                                                        resolve_pk_cols(cols, pk_list), log=step_log)
                        if non_uni:
                            e_dur, w_dur = write_rows_staged(con, ddl_con, dst_schema, dst_t, cols, non_uni,
                                                             src_full, sync_ts, with_audit=True, logs=logs)
                        else:
                            # 抽取/写入分相：源库 → 本地暂存 → 目标库
                            t0 = time.time()
                            extract_with_retry(
                                lambda: con.execute(
                                    f"CREATE OR REPLACE TEMP TABLE __stg_load AS SELECT {select_with_audit} FROM {src_full};"),
                                logs, f"抽取 {src_t}")
                            e_dur = time.time() - t0
                            t0 = time.time()
                            con.execute(f"INSERT INTO {dst_ref} ({dst_cols_with_audit}) SELECT * FROM __stg_load;")
                            w_dur = time.time() - t0
                            con.execute("DROP TABLE IF EXISTS __stg_load;")
                        rows_cnt = con.execute(f"SELECT COUNT(*) FROM {dst_ref};").fetchone()[0]
                        _log(logs, f"[FULL] 写入全量数据 {src_t} -> {full_dst} | {rows_cnt} 行")
                        _perf("EXTRACT", "source_extract", src_t, rows_cnt, e_dur)
                        _perf("WRITE", "target_write", dst_t, rows_cnt, w_dur)
                        t0 = time.time()
                        ensure_indexes(ddl_con, dst_schema, dst_t, cols, create_cci, create_pk_idx, pk_list,
                                       log=step_log)
                        _perf("WRITE", "index_build", dst_t, rows_cnt, time.time() - t0)
                    elif ducklake_dst:
                        # DuckLake：事务内 DELETE + INSERT 保留表对象（旧快照仍可时间旅行回查）
                        t0 = time.time()
                        extract_with_retry(
                            lambda: con.execute(
                                f"CREATE OR REPLACE TEMP TABLE __stg_load AS SELECT {select_with_audit} FROM {src_full};"),
                            logs, f"抽取 {src_t}")
                        e_dur = time.time() - t0
                        t0 = time.time()
                        con.execute("BEGIN TRANSACTION;")
                        con.execute(f"DELETE FROM {dst_ref};")
                        con.execute(f"INSERT INTO {dst_ref} ({dst_cols_with_audit}) SELECT * FROM __stg_load;")
                        con.execute("COMMIT;")
                        w_dur = time.time() - t0
                        con.execute("DROP TABLE IF EXISTS __stg_load;")
                        rows_cnt = con.execute(f"SELECT COUNT(*) FROM {dst_ref};").fetchone()[0]
                        _log(logs, f"[FULL] DuckLake 事务覆盖 {full_dst} | {rows_cnt} 行（旧版本可按快照回查）")
                        _perf("EXTRACT", "source_extract", src_t, rows_cnt, e_dur)
                        _perf("WRITE", "target_write", dst_t, rows_cnt, w_dur)
                    else:
                        # PG 目标库保持原有 TRUNCATE + INSERT 流程（抽取/写入分相统计）
                        t0 = time.time()
                        extract_with_retry(
                            lambda: con.execute(
                                f"CREATE OR REPLACE TEMP TABLE __stg_load AS SELECT {select_with_audit} FROM {src_full};"),
                            logs, f"抽取 {src_t}")
                        e_dur = time.time() - t0
                        con.execute("BEGIN TRANSACTION;")
                        con.execute(f"TRUNCATE TABLE {dst_ref};")
                        t0 = time.time()
                        con.execute(f"INSERT INTO {dst_ref} ({dst_cols_with_audit}) SELECT * FROM __stg_load;")
                        w_dur = time.time() - t0
                        con.execute("COMMIT;")
                        con.execute("DROP TABLE IF EXISTS __stg_load;")
                        rows_cnt = con.execute(f"SELECT COUNT(*) FROM {dst_ref};").fetchone()[0]
                        _perf("EXTRACT", "source_extract", src_t, rows_cnt, e_dur)
                        _perf("WRITE", "target_write", dst_t, rows_cnt, w_dur)
                    tag = "FULL"
                else:
                    # 增量同步：保留已有记录的 duckengine_createtime，仅刷新 duckengine_updatetime
                    pk_str = ", ".join(qid(k) for k in pk_list)
                    cursor_col = norm_ident(tbl["cursor_col"])
                    lookback = tbl["lookback_minutes"]

                    max_ts = con.execute(f"SELECT MAX({qid(cursor_col)}) FROM {dst_ref}").fetchone()[0]
                    # 水位线按游标列类型生成过滤条件（where_sql 不含 WHERE 关键字，随源数据关系下推）：
                    # - 时间戳游标：水位线回退 lookback 分钟，防迟到数据（TIMESTAMP 字面量比较）
                    # - 数值游标（自增键型增量）：直接取 MAX 值，回溯分钟不适用（忽略并告警）
                    is_mssql_src = src_conn["type"] == "mssql"
                    if max_ts is None:
                        watermark_str = ""
                        where_sql = ""
                    elif isinstance(max_ts, datetime):
                        watermark_str = (max_ts - timedelta(minutes=lookback)).strftime("%Y-%m-%d %H:%M:%S")
                        where_sql = (f"{qts(cursor_col)} >= '{watermark_str}'" if is_mssql_src
                                     else f"{qid(cursor_col)} >= TIMESTAMP '{watermark_str}'")
                    elif isinstance(max_ts, (int, float)):
                        watermark_str = str(int(max_ts))
                        where_sql = (f"{qts(cursor_col)} >= {watermark_str}" if is_mssql_src
                                     else f"{qid(cursor_col)} >= {watermark_str}")
                        if lookback:
                            _log(logs, f"[INCR] 游标 {cursor_col} 为数值类型（自增键增量），"
                                       f"回溯分钟不适用，本次忽略", "WARN")
                    else:
                        raise ValueError(
                            f"游标列 {cursor_col} 类型不支持（{type(max_ts).__name__}），"
                            f"请改用时间戳列或数值型自增键列"
                        )

                    # 1. 从源库抽取业务字段到内存（mssql 源：过滤条件下推到服务端执行）
                    t0 = time.time()
                    src_delta = src_relation(con, src_conn, src_t, cols, where_sql)
                    stg_txt = qname("dst", dst_schema, f"stg_txt_{dst_t}")
                    if non_uni and ddl_con:
                        # 乱码列通道（mssql 目标库）：字节暂存 → 服务端 TRY 解码 → duckdb 读取解码后的增量
                        stg_base = f"stg_bin_{dst_t}"
                        blob_proj = ", ".join(
                            f'{mojibake_blob_expr(c)} AS {qid(c)}' if c in non_uni else qid(c) for c in cols)
                        _attempt = {"n": 0}

                        def _extract_incr():
                            # 每次重抽换独立暂存表名（stg_bin_x / stg_bin_x_r1 …）：目标库暂存表
                            # 非事务性，抽取中断会留空表壳，且被杀连接的服务端语句可能仍在写表
                            # （DROP 被 mssql 扩展静默跳过），固定表名会与残留互相踩；独立表名彻底避让
                            n = _attempt["n"]
                            _attempt["n"] += 1
                            name = stg_base if n == 0 else f"{stg_base}_r{n}"
                            con.execute(f"DROP TABLE IF EXISTS {qname('dst', dst_schema, name)};")
                            con.execute(
                                f"CREATE TABLE {qname('dst', dst_schema, name)} AS SELECT {blob_proj} FROM {src_delta};")
                            return name

                        drop_stg_variants(con, dst_schema, stg_base, extract_retry_settings()[0] + 1)
                        stg_used = extract_with_retry(_extract_incr, logs, f"抽取增量 {src_t}")
                        sel = ", ".join(decode_select_expr(c, c in non_uni) for c in cols)
                        cur = ddl_con.cursor()
                        try:
                            cur.execute(f"DROP TABLE IF EXISTS [{dst_schema}].[stg_txt_{dst_t}];"
                                        f"SELECT {sel} INTO [{dst_schema}].[stg_txt_{dst_t}] "
                                        f"FROM [{dst_schema}].[{stg_used}];")
                        finally:
                            cur.close()
                        drop_stg_variants(con, dst_schema, stg_base, extract_retry_settings()[0] + 1)
                        con.execute(f"CREATE OR REPLACE TEMP TABLE delta_batch AS SELECT {cols_str} FROM {stg_txt};")
                    else:
                        # ducklake 目标的乱码列已在 cols_sel 投影处 gbk_decode 解码
                        extract_with_retry(
                            lambda: con.execute(f"""
                                CREATE OR REPLACE TEMP TABLE delta_batch AS
                                SELECT {cols_sel} FROM {src_delta};
                            """),
                            logs, f"抽取增量 {src_t}")
                    rows_cnt = con.execute("SELECT COUNT(*) FROM delta_batch").fetchone()[0]
                    e_dur = time.time() - t0
                    _perf("EXTRACT", "source_extract", src_t, rows_cnt, e_dur,
                          detail="gbk_decode" if non_uni else "")
                    tag = "INCR"

                    # 幂等索引检查：缺失自动补建（覆盖存量表迁移场景）
                    if ddl_con:
                        t0 = time.time()
                        ensure_indexes(ddl_con, dst_schema, dst_t, cols, create_cci, create_pk_idx, pk_list,
                                       log=lambda lv, msg: _log(logs, f"[INCR] {msg}", lv))
                        _perf("WRITE", "index_build", dst_t, rows_cnt, time.time() - t0, detail="check")

                    if rows_cnt > 0:
                        t0 = time.time()
                        join_cond = " AND ".join([f"t.{qid(k)} = s.{qid(k)}" for k in pk_list])
                        join_be = " AND ".join([f"b.{qid(k)} = e.{qid(k)}" for k in pk_list])
                        b_cols = ", ".join([f"b.{qid(c)}" for c in cols])

                        # 2. 仅将本次增量主键写入中转（ducklake 用会话临时表，不污染湖仓；
                        #    mssql/pg 保持目标库 stg_ 中转表）
                        if ducklake_dst:
                            keys_ref = "__stg_keys"
                            con.execute(f"CREATE OR REPLACE TEMP TABLE {keys_ref} AS SELECT {pk_str} FROM delta_batch;")
                        else:
                            keys_ref = stg_ref
                            con.execute(f"DROP TABLE IF EXISTS {stg_ref};")
                            con.execute(f"CREATE TABLE {stg_ref} AS SELECT {pk_str} FROM delta_batch;")

                        # 3. 从目标库精准捞出这批主键原有的 duckengine_createtime
                        con.execute(f"""
                            CREATE OR REPLACE TEMP TABLE existing_ct AS
                            SELECT {pk_str}, {ct_col}
                            FROM {dst_ref} AS t
                            WHERE EXISTS (SELECT 1 FROM {keys_ref} AS s WHERE {join_cond});
                        """)

                        # 4. 在 DuckDB 内存合并：老数据保留原 createtime，新数据用当前时间；updatetime 统一刷新
                        con.execute(f"""
                            CREATE OR REPLACE TEMP TABLE delta_final AS
                            SELECT
                                {b_cols},
                                COALESCE(e.{ct_col}, TIMESTAMP '{sync_ts}') AS {ct_col},
                                TIMESTAMP '{sync_ts}' AS {ut_col}
                            FROM delta_batch AS b
                            LEFT JOIN existing_ct AS e ON {join_be};
                        """)

                        # 5. 事务内 Delete + Insert
                        con.execute("BEGIN TRANSACTION;")
                        con.execute(f"DELETE FROM {dst_ref} AS t WHERE EXISTS (SELECT 1 FROM {keys_ref} AS s WHERE {join_cond});")
                        con.execute(f"INSERT INTO {dst_ref} ({dst_cols_with_audit}) SELECT {dst_cols_with_audit} FROM delta_final;")
                        con.execute("COMMIT;")
                        if not ducklake_dst:
                            con.execute(f"DROP TABLE IF EXISTS {stg_ref};")
                        _perf("WRITE", "target_write", dst_t, rows_cnt, time.time() - t0, detail="upsert")

                    # 清理解码暂存（mssql 目标解码通道；增量 0 行时也可能存在）
                    if non_uni and ddl_con:
                        con.execute(f"DROP TABLE IF EXISTS {stg_txt};")

                t_dur = round(time.time() - t_start, 2)
                total_rows += rows_cnt
                logs.append(f"[{datetime.now().strftime('%H:%M:%S')}] INFO  [{tag}] {src_t} -> {full_dst} | {rows_cnt} 行 ({t_dur}s)")
                db.execute(
                    "INSERT INTO task_run_details (run_id, table_name, mode, watermark, rows_count, duration, status) VALUES (?, ?, ?, ?, ?, ?, 'SUCCESS')",
                    (run_id, f"{src_t} -> {dst_t}", tag, watermark_str, rows_cnt, t_dur),
                )
                db.commit()
                tables_result.append({
                    "src_table": src_t,
                    "dst_table": dst_t,
                    "mode": tag,
                    "rows_count": rows_cnt,
                    "duration": t_dur,
                    "watermark": watermark_str,
                    "status": "SUCCESS",
                    "error": "",
                })

            except Exception as e:
                try:
                    con.execute("ROLLBACK;")
                except Exception:
                    pass
                failed_cnt += 1
                t_dur = round(time.time() - t_start, 2)
                err = str(e)
                if conn_transient_error(e):
                    err += (" | 连接类错误（慢查询/瞬时断连）：可在 系统管理 → 参数配置 "
                            "调整 mssql_query_timeout 与抽取重试次数/间隔")
                logs.append(f"[{datetime.now().strftime('%H:%M:%S')}] ERROR {src_t} -> {full_dst} | {err}")
                db.execute(
                    "INSERT INTO task_run_details (run_id, table_name, mode, watermark, rows_count, duration, status, error_msg) VALUES (?, ?, ?, ?, 0, ?, 'FAILED', ?)",
                    (run_id, f"{src_t} -> {dst_t}", mode.upper(), watermark_str, t_dur, err),
                )
                db.commit()
                tables_result.append({
                    "src_table": src_t,
                    "dst_table": dst_t,
                    "mode": mode.upper(),
                    "rows_count": 0,
                    "duration": t_dur,
                    "watermark": watermark_str,
                    "status": "FAILED",
                    "error": err,
                })

    except Exception as e:
        failed_cnt = len(tables) or 1
        logs.append(f"[{datetime.now().strftime('%H:%M:%S')}] FATAL 任务初始化失败: {e}")
    finally:
        con.close()
        if ddl_con:
            try:
                ddl_con.close()
            except Exception:
                pass

    total_dur = round(time.time() - start_total, 2)
    final_status = "SUCCESS" if failed_cnt == 0 else ("FAILED" if failed_cnt == len(tables) else "PARTIAL_FAILED")
    fin_str = datetime.now().strftime("%Y-%m-%d %H:%M:%S")
    logs.append(f"[{fin_str}] INFO  任务结束，状态: {final_status}，总耗时: {total_dur}s")

    db.execute(
        "UPDATE task_runs SET status=?, finished_at=?, duration=?, total_rows=?, logs=? WHERE id=?",
        (final_status, fin_str, total_dur, total_rows, "\n".join(logs), run_id),
    )
    db.execute("UPDATE tasks SET last_status=?, last_run_at=? WHERE id=?", (final_status, fin_str, task_id))
    db.commit()
    db.close()

    return {
        "run_id": run_id,
        "status": final_status,
        "total_rows": total_rows,
        "duration": total_dur,
        "tables": tables_result,
    }


def run_reorg(task_id: int, trigger_by: str = "API", table_id: int = None) -> dict:
    """CCI 索引重组子任务（仅 SQL Server 目标库）。

    对启用 CCI 的同步表逐个执行 ALTER INDEX cci_xxx ON schema.t REORGANIZE，
    合并增量 DELETE 产生的 delta store / 删除标记碎片。
    独立运行批次：task_runs.kind = 'REORG'，可单独调用、单独看日志。
    """
    db = get_db()
    task = db.execute("SELECT * FROM tasks WHERE id = ?", (task_id,)).fetchone()
    if not task:
        db.close()
        raise ValueError(f"任务 ID={task_id} 不存在")
    dst_conn = db.execute("SELECT * FROM connections WHERE id = ?", (task["target_id"],)).fetchone()
    if dst_conn["type"] != "mssql":
        db.close()
        raise ValueError("CCI 索引重组仅支持 SQL Server 目标库")

    sql = "SELECT * FROM task_tables WHERE task_id = ? AND enabled = 1 AND create_cci = 1"
    params = [task_id]
    if table_id:
        sql += " AND id = ?"
        params.append(table_id)
    tables = db.execute(sql, params).fetchall()

    now_str = datetime.now().strftime("%Y-%m-%d %H:%M:%S")
    cur = db.execute(
        "INSERT INTO task_runs (task_id, kind, trigger_by, status, started_at) VALUES (?, 'REORG', ?, 'RUNNING', ?)",
        (task_id, trigger_by, now_str),
    )
    run_id = cur.lastrowid
    db.commit()

    logs = [f"[{now_str}] INFO  开始执行 CCI 索引重组子任务 #{task_id} ({task['name']})，触发方式: {trigger_by}"]
    start_total = time.time()
    failed_cnt = 0
    tables_result = []

    if not tables:
        _log(logs, "本任务没有启用 CCI 的同步表，无须重组")
    else:
        dst_schema = render_env(dst_conn["schema_name"])
        conn = None
        try:
            conn = ddl_connect(render_env(dst_conn["dsn"]))
            for tbl in tables:
                t_start = time.time()
                dst_t = tbl["dst_table"]
                full_dst = f"{dst_schema}.{dst_t}"
                cci = cci_name(dst_t)
                status = "SUCCESS"
                err = ""
                try:
                    if not mssql_table_exists(conn, dst_schema, dst_t):
                        status = "SKIPPED"
                        _log(logs, f"跳过 {full_dst}：目标表不存在", "WARN")
                    elif not index_exists(conn, dst_schema, dst_t, cci):
                        status = "SKIPPED"
                        _log(logs, f"跳过 {full_dst}：不存在 CCI 索引 {cci}（下次同步会自动补建）", "WARN")
                    else:
                        reorganize_cci(conn, dst_schema, dst_t, cci)
                        t_dur = round(time.time() - t_start, 2)
                        _log(logs, f"[REORG] ALTER INDEX {cci} ON {full_dst} REORGANIZE ({t_dur}s)")
                        perf_record(run_id, "REORG", task_id, "WRITE", "index_reorg",
                                    db_type="mssql", conn_id=task["target_id"],
                                    object_name=dst_t, duration=t_dur)
                except Exception as e:
                    status = "FAILED"
                    err = str(e)
                    failed_cnt += 1
                    _log(logs, f"{full_dst} CCI 重组失败: {err}", "ERROR")

                t_dur = round(time.time() - t_start, 2)
                db.execute(
                    "INSERT INTO task_run_details (run_id, table_name, mode, watermark, rows_count, duration, status, error_msg) VALUES (?, ?, 'REORG', '', 0, ?, ?, ?)",
                    (run_id, full_dst, t_dur, status, err),
                )
                db.commit()
                tables_result.append({
                    "src_table": tbl["src_table"],
                    "dst_table": dst_t,
                    "mode": "REORG",
                    "rows_count": 0,
                    "duration": t_dur,
                    "watermark": "",
                    "status": status,
                    "error": err,
                })
        except Exception as e:
            failed_cnt = len(tables) or 1
            _log(logs, f"重组子任务初始化失败: {e}", "FATAL")
        finally:
            if conn:
                try:
                    conn.close()
                except Exception:
                    pass

    total_dur = round(time.time() - start_total, 2)
    final_status = "SUCCESS" if failed_cnt == 0 else ("FAILED" if failed_cnt == len(tables) else "PARTIAL_FAILED")
    fin_str = datetime.now().strftime("%Y-%m-%d %H:%M:%S")
    _log(logs, f"重组子任务结束，状态: {final_status}，总耗时: {total_dur}s")

    db.execute(
        "UPDATE task_runs SET status=?, finished_at=?, duration=?, total_rows=?, logs=? WHERE id=?",
        (final_status, fin_str, total_dur, 0, "\n".join(logs), run_id),
    )
    db.commit()
    db.close()

    return {
        "run_id": run_id,
        "kind": "REORG",
        "status": final_status,
        "total_rows": 0,
        "duration": total_dur,
        "tables": tables_result,
    }