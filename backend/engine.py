import os
import re
import json
import time
import duckdb
from datetime import datetime, timedelta
from dotenv import load_dotenv
from backend.models import get_db

ENV_PATTERN = re.compile(r"\$\{([^}:]+)(?::-([^}]*))?\}")

def render_env(text: str) -> str:
    load_dotenv(override=True)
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

def src_ref(src_t: str) -> str:
    """源表 SQL 引用：支持 schema.table 限定名（非默认 schema 的表），裸表名保持原行为"""
    if "." in src_t:
        schema, tbl = src_t.split(".", 1)
        return f'src."{schema}"."{tbl}"'
    return f"src.{src_t}"


def run_task(task_id: int, trigger_by: str = "API") -> dict:
    db = get_db()
    task = db.execute("SELECT * FROM tasks WHERE id = ?", (task_id,)).fetchone()
    if not task:
        raise ValueError(f"任务 ID={task_id} 不存在")

    src_conn = db.execute("SELECT * FROM connections WHERE id = ?", (task["source_id"],)).fetchone()
    dst_conn = db.execute("SELECT * FROM connections WHERE id = ?", (task["target_id"],)).fetchone()
    tables = db.execute(
        "SELECT * FROM task_tables WHERE task_id = ? AND enabled = 1", (task_id,)
    ).fetchall()

    now_str = datetime.now().strftime("%Y-%m-%d %H:%M:%S")
    cur = db.execute(
        "INSERT INTO task_runs (task_id, trigger_by, status, started_at) VALUES (?, ?, 'RUNNING', ?)",
        (task_id, trigger_by, now_str),
    )
    run_id = cur.lastrowid
    db.execute("UPDATE tasks SET last_status = 'RUNNING', last_run_at = ? WHERE id = ?", (now_str, task_id))
    db.commit()

    logs = [f"[{now_str}] INFO  开始执行任务 #{task_id} ({task['name']})，触发方式: {trigger_by}"]
    start_total = time.time()
    total_rows = 0
    failed_cnt = 0
    tables_result = []   # 逐表执行结果（返回给调用方）

    con = duckdb.connect()
    try:
        # 1. 挂载源库
        src_dsn = render_env(src_conn["dsn"])
        if src_conn["type"] == "mysql":
            con.execute("INSTALL mysql; LOAD mysql;")
            con.execute("SET mysql_tinyint1_as_boolean = false;")
            con.execute(f"ATTACH '{src_dsn}' AS src (TYPE MYSQL, READ_ONLY);")

        # 2. 挂载目标库
        dst_dsn = render_env(dst_conn["dsn"])
        dst_schema = render_env(dst_conn["schema_name"])
        if dst_conn["type"] == "mssql":
            con.execute("INSTALL mssql FROM community; LOAD mssql;")
            con.execute(f"ATTACH '{dst_dsn}' AS dst (TYPE mssql);")
        elif dst_conn["type"] == "postgres":
            con.execute("INSTALL postgres; LOAD postgres;")
            con.execute(f"ATTACH '{dst_dsn}' AS dst (TYPE POSTGRES);")

        logs.append(f"[{datetime.now().strftime('%H:%M:%S')}] INFO  源库与目标库挂载成功")

        # 3. 逐表同步
        for tbl in tables:
            t_start = time.time()
            src_t, dst_t = tbl["src_table"], tbl["dst_table"]
            src_sql = src_ref(src_t)
            full_dst = f"dst.{dst_schema}.{dst_t}"
            full_stg = f"dst.{dst_schema}.stg_{dst_t}"
            cols = json.loads(tbl["columns"])
            cols_str = ", ".join(cols)
            # 附带审计字段的写入列
            sync_ts = datetime.now().strftime("%Y-%m-%d %H:%M:%S")
            dst_cols_with_audit = f"{cols_str}, duckengine_createtime, duckengine_updatetime"
            select_with_audit = f"{cols_str}, TIMESTAMP '{sync_ts}' AS duckengine_createtime, TIMESTAMP '{sync_ts}' AS duckengine_updatetime"
            mode = tbl["mode"]
            watermark_str = ""
            rows_cnt = 0

            try:
                exists = table_exists(con, full_dst)

                if not exists:
                    # 首次新建表：自动带上 duckengine_createtime & duckengine_updatetime
                    con.execute(f"CREATE TABLE {full_dst} AS SELECT {select_with_audit} FROM {src_sql};")
                    rows_cnt = con.execute(f"SELECT COUNT(*) FROM {full_dst};").fetchone()[0]
                    tag = f"INIT-{mode.upper()}"
                elif mode == "full":
                    con.execute("BEGIN TRANSACTION;")
                    con.execute(f"TRUNCATE TABLE {full_dst};")
                    con.execute(f"INSERT INTO {full_dst} ({dst_cols_with_audit}) SELECT {select_with_audit} FROM {src_sql};")
                    con.execute("COMMIT;")
                    rows_cnt = con.execute(f"SELECT COUNT(*) FROM {full_dst};").fetchone()[0]
                    tag = "FULL"
                else:
                    # 增量同步：保留已有记录的 duckengine_createtime，仅刷新 duckengine_updatetime
                    pk_list = json.loads(tbl["pk_cols"])
                    pk_str = ", ".join(pk_list)
                    cursor_col = tbl["cursor_col"]
                    lookback = tbl["lookback_minutes"]

                    max_ts = con.execute(f"SELECT MAX({cursor_col}) FROM {full_dst}").fetchone()[0]
                    watermark_str = (
                        "1970-01-01 00:00:00"
                        if max_ts is None
                        else (max_ts - timedelta(minutes=lookback)).strftime("%Y-%m-%d %H:%M:%S")
                    )

                    # 1. 从 MySQL 抽取业务字段到内存
                    con.execute(f"""
                        CREATE OR REPLACE TEMP TABLE delta_batch AS
                        SELECT {cols_str} FROM {src_sql}
                        WHERE {cursor_col} >= TIMESTAMP '{watermark_str}';
                    """)
                    rows_cnt = con.execute("SELECT COUNT(*) FROM delta_batch").fetchone()[0]
                    tag = "INCR"

                    if rows_cnt > 0:
                        join_cond = " AND ".join([f"t.{k} = s.{k}" for k in pk_list])
                        join_be = " AND ".join([f"b.{k} = e.{k}" for k in pk_list])
                        b_cols = ", ".join([f"b.{c}" for c in cols])

                        # 2. 仅将本次增量主键写入目标库中转表
                        con.execute(f"DROP TABLE IF EXISTS {full_stg};")
                        con.execute(f"CREATE TABLE {full_stg} AS SELECT {pk_str} FROM delta_batch;")

                        # 3. 从目标库精准捞出这批主键原有的 duckengine_createtime
                        con.execute(f"""
                            CREATE OR REPLACE TEMP TABLE existing_ct AS
                            SELECT {pk_str}, duckengine_createtime
                            FROM {full_dst} AS t
                            WHERE EXISTS (SELECT 1 FROM {full_stg} AS s WHERE {join_cond});
                        """)

                        # 4. 在 DuckDB 内存合并：老数据保留原 createtime，新数据用当前时间；updatetime 统一刷新
                        con.execute(f"""
                            CREATE OR REPLACE TEMP TABLE delta_final AS
                            SELECT
                                {b_cols},
                                COALESCE(e.duckengine_createtime, TIMESTAMP '{sync_ts}') AS duckengine_createtime,
                                TIMESTAMP '{sync_ts}' AS duckengine_updatetime
                            FROM delta_batch AS b
                            LEFT JOIN existing_ct AS e ON {join_be};
                        """)

                        # 5. 事务内 Delete + Insert
                        con.execute("BEGIN TRANSACTION;")
                        con.execute(f"DELETE FROM {full_dst} AS t WHERE EXISTS (SELECT 1 FROM {full_stg} AS s WHERE {join_cond});")
                        con.execute(f"INSERT INTO {full_dst} ({dst_cols_with_audit}) SELECT {dst_cols_with_audit} FROM delta_final;")
                        con.execute("COMMIT;")
                        con.execute(f"DROP TABLE IF EXISTS {full_stg};")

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