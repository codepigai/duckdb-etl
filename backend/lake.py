"""湖仓维护（DuckLake）：快照保留期清理 + 定时调度 + 执行记录。

- 快照概览：数量 / 时间范围 / 表清单
- 过期清理：按保留天数过期快照（ducklake_expire_snapshots）+ 清理已过期快照的
  数据文件（ducklake_cleanup_old_files）+ 清理孤儿文件（ducklake_delete_orphaned_files），
  支持 dry_run 预览影响
- 定时调度：每连接可设每天 HH:MM 自动清理（后台线程，执行记录留存 lake_maint_runs）
"""
import json
import threading
import time
from datetime import datetime, date
from fastapi import APIRouter, HTTPException
from pydantic import BaseModel
import duckdb
from backend.models import get_db
from backend.engine import render_env, attach_ducklake, lake_data_path, qid

router = APIRouter(prefix="/api/lake", tags=["lake"])


def _lake_conn(conn_id: int):
    db = get_db()
    try:
        row = db.execute("SELECT * FROM connections WHERE id = ?", (conn_id,)).fetchone()
        if not row:
            raise HTTPException(status_code=404, detail="连接不存在")
        if row["type"] != "ducklake":
            raise HTTPException(status_code=400, detail="该连接不是 DuckLake（type=ducklake）")
        return dict(row)
    finally:
        db.close()


def _do_expire(conn_row, keep_days: int, dry_run: bool) -> dict:
    """快照保留期清理（API 与定时调度共用）：过期快照 + 数据文件 + 孤儿文件"""
    con = duckdb.connect()
    try:
        attach_ducklake(con, render_env(conn_row["dsn"]), lake_data_path(conn_row), "lakeq")
        cutoff = f"(now() - INTERVAL '{int(keep_days)} days')"
        steps = []
        expired = con.execute(
            f"SELECT COUNT(*) FROM ducklake_snapshots('lakeq') "
            f"WHERE snapshot_time < {cutoff}").fetchone()[0]
        r1 = con.execute(
            f"SELECT * FROM ducklake_expire_snapshots('lakeq', older_than := {cutoff}, "
            f"dry_run := {'true' if dry_run else 'false'})").fetchall()
        steps.append({"step": "expire_snapshots", "affected": expired, "detail_rows": len(r1)})
        r2 = con.execute(
            f"SELECT * FROM ducklake_cleanup_old_files('lakeq', older_than := {cutoff}, "
            f"dry_run := {'true' if dry_run else 'false'})").fetchall()
        steps.append({"step": "cleanup_old_files", "affected": len(r2), "detail_rows": len(r2)})
        r3 = con.execute(
            f"SELECT * FROM ducklake_delete_orphaned_files('lakeq', "
            f"dry_run := {'true' if dry_run else 'false'})").fetchall()
        steps.append({"step": "delete_orphaned_files", "affected": len(r3), "detail_rows": len(r3)})
        snaps = con.execute(
            "SELECT COUNT(*), MIN(snapshot_time), MAX(snapshot_time) "
            "FROM ducklake_snapshots('lakeq')").fetchone()
        return {
            "steps": steps,
            "snapshot_count_now": snaps[0] or 0,
            "message": ("预览完成（未实际清理），确认无误后再执行" if dry_run else "清理完成"),
        }
    finally:
        con.close()


@router.get("/overview")
def lake_overview(conn_id: int):
    """快照概览：快照数 / 时间范围 / 表与行数"""
    conn_row = _lake_conn(conn_id)
    con = duckdb.connect()
    try:
        attach_ducklake(con, render_env(conn_row["dsn"]), lake_data_path(conn_row), "lakeq")
        snaps = con.execute(
            "SELECT COUNT(*), MIN(snapshot_time), MAX(snapshot_time) "
            "FROM ducklake_snapshots('lakeq')").fetchone()
        tables = []
        for r in con.execute("SELECT schema_name, table_name FROM duckdb_tables() "
                             "WHERE database_name = 'lakeq' ORDER BY 1, 2").fetchall():
            try:
                n = con.execute(
                    f"SELECT COUNT(*) FROM lakeq.{r[0]}.{r[1]}").fetchone()[0]
            except Exception:
                n = None
            tables.append({"schema": r[0], "table": r[1], "rows": n})
        return {
            "conn_id": conn_id, "name": conn_row["name"],
            "snapshot_count": snaps[0] or 0,
            "first_snapshot": str(snaps[1])[:19] if snaps[1] else "",
            "last_snapshot": str(snaps[2])[:19] if snaps[2] else "",
            "tables": tables,
        }
    finally:
        con.close()


class ExpireReq(BaseModel):
    conn_id: int
    keep_days: int = 90
    dry_run: bool = True


def _record_run(conn_id: int, keep_days: int, status: str, message: str, steps: list, duration: float):
    """维护执行记录留存（定时与手动共用）"""
    try:
        db = get_db()
        db.execute(
            "INSERT INTO lake_maint_runs (conn_id, started_at, keep_days, status, message, steps, duration) "
            "VALUES (?,?,?,?,?,?,?)",
            (conn_id, datetime.now().strftime("%Y-%m-%d %H:%M:%S"), keep_days, status, message,
             json.dumps(steps, ensure_ascii=False), round(float(duration), 2)))
        db.commit()
        db.close()
    except Exception:
        pass


@router.post("/expire")
def lake_expire(req: ExpireReq):
    """快照保留期清理（手动）：dry_run=true 仅预览不执行；实际执行留存记录"""
    if not (1 <= req.keep_days <= 3650):
        raise HTTPException(status_code=400, detail="保留天数范围 1-3650")
    conn_row = _lake_conn(req.conn_id)
    t0 = time.time()
    try:
        out = _do_expire(conn_row, req.keep_days, req.dry_run)
        if not req.dry_run:
            _record_run(req.conn_id, req.keep_days, "SUCCESS", out.get("message") or "清理完成",
                        out.get("steps") or [], time.time() - t0)
        return {"conn_id": req.conn_id, "keep_days": req.keep_days, "dry_run": req.dry_run, **out}
    except HTTPException:
        raise
    except Exception as e:
        if not req.dry_run:
            _record_run(req.conn_id, req.keep_days, "FAILED", str(e)[:500], [], time.time() - t0)
        raise HTTPException(status_code=500, detail=f"维护执行失败: {e}")


# ---------------------------------------------------------------------------
# 定时调度 + 执行记录
# ---------------------------------------------------------------------------

class DropTableReq(BaseModel):
    conn_id: int
    schema_name: str = "main"
    table: str


@router.post("/drop-table")
def drop_lake_table(req: DropTableReq):
    """受控删表（替代工作台任意 DDL；工作台保持严格只读）。

    DuckLake 特性：DROP 后旧快照保留期内仍可时间旅行恢复（AT (VERSION => n)），
    真正物理清除要等快照过期+清理，天然可回滚"""
    import re as _re
    table = (req.table or "").strip()
    schema = (req.schema_name or "main").strip()
    if not table or not _re.match(r"^[A-Za-z0-9_\u4e00-\u9fa5]+$", table):
        raise HTTPException(status_code=400, detail="表名不合法")
    if not _re.match(r"^[A-Za-z0-9_\u4e00-\u9fa5]+$", schema):
        raise HTTPException(status_code=400, detail="schema 不合法")
    conn_row = _lake_conn(req.conn_id)
    con = duckdb.connect()
    t0 = time.time()
    try:
        attach_ducklake(con, render_env(conn_row["dsn"]), lake_data_path(conn_row), "lakeq")
        try:
            n = con.execute(
                f"SELECT COUNT(*) FROM lakeq.{qid(schema)}.{qid(table)}").fetchone()[0]
        except Exception:
            raise HTTPException(status_code=404, detail=f"表 {schema}.{table} 不存在")
        # 删除前的快照号（恢复锚点）
        v = con.execute("SELECT COALESCE(MAX(snapshot_id), 0) FROM ducklake_snapshots('lakeq')").fetchone()[0]
        con.execute(f"DROP TABLE lakeq.{qid(schema)}.{qid(table)}")
        msg = f"删除表 {schema}.{table}（{n} 行）"
        recovery_sql = (f"CREATE TABLE db{req.conn_id}.{qid(schema)}.{qid(table)} AS "
                        f"SELECT * FROM db{req.conn_id}.{qid(schema)}.{qid(table)} "
                        f"AT (VERSION => {int(v)})   -- {msg}；此为删除前版本，粘到 SQL 工作台执行即可恢复")
        _record_run(req.conn_id, 0, "DROP TABLE", msg,
                    [{"step": "drop_table", "affected": 1, "recovery_sql": recovery_sql}], time.time() - t0)
        return {"ok": True, "rows": n, "recovery_sql": recovery_sql,
                "message": f"{msg}；旧快照保留期内仍可按版本恢复（时间旅行）"}
    except HTTPException:
        raise
    except Exception as e:
        raise HTTPException(status_code=500, detail=f"删除失败: {e}")
    finally:
        con.close()


class DeleteRowsReq(BaseModel):
    conn_id: int
    schema_name: str = "main"
    table: str
    where: str = ""          # WHERE 条件（不含 WHERE 关键字）
    confirm: bool = False    # false=仅预览影响；true=实际执行


def _check_where(where: str):
    """WHERE 条件安全扫描：禁多语句/注释/DDL·DML 关键字（防注入其他语句）"""
    import re as _re
    from backend.transform_engine import _strip_sql_literals
    stripped = _strip_sql_literals(where or "")
    bad = _re.search(r";|--|/\*|\b(union|insert|update|delete|drop|create|alter|attach|detach|"
                     r"copy|export|import|pragma|call|set|reset|install|load)\b", stripped, _re.I)
    if bad:
        raise HTTPException(status_code=400,
                            detail=f"条件含不允许的内容：`{bad.group(0)}`（只允许纯 WHERE 条件表达式）")


@router.post("/delete-rows")
def delete_rows(req: DeleteRowsReq):
    """受控删行（预览 → 确认执行）：按 WHERE 条件删除湖仓表中的行。

    安全设计：WHERE 必填且安全扫描（禁多语句/DDL）；先预览受影响行数+样本，
    confirm=true 才执行；DuckLake 删除是快照事务——删错可按旧版本恢复（时间旅行）"""
    import re as _re
    table = (req.table or "").strip()
    schema = (req.schema_name or "main").strip()
    where = (req.where or "").strip()
    if not table or not _re.match(r"^[A-Za-z0-9_\u4e00-\u9fa5]+$", table):
        raise HTTPException(status_code=400, detail="表名不合法")
    if not _re.match(r"^[A-Za-z0-9_\u4e00-\u9fa5]+$", schema):
        raise HTTPException(status_code=400, detail="schema 不合法")
    if not where:
        raise HTTPException(status_code=400, detail="必须填写 WHERE 条件（清空整表可写 1=1）")
    _check_where(where)
    conn_row = _lake_conn(req.conn_id)
    con = duckdb.connect()
    t0 = time.time()
    try:
        attach_ducklake(con, render_env(conn_row["dsn"]), lake_data_path(conn_row), "lakeq")
        rel = f"lakeq.{qid(schema)}.{qid(table)}"
        try:
            total = con.execute(f"SELECT COUNT(*) FROM {rel}").fetchone()[0]
        except Exception:
            raise HTTPException(status_code=404, detail=f"表 {schema}.{table} 不存在")
        try:
            affected = con.execute(
                f"SELECT COUNT(*) FROM {rel} WHERE {where}").fetchone()[0]
        except Exception as e:
            raise HTTPException(status_code=400, detail=f"WHERE 条件无效: {e}")

        if not req.confirm:
            # 预览：受影响行数 + 样本
            try:
                cols = [{"name": r[0], "type": r[1]} for r in con.execute(
                    f"DESCRIBE SELECT * FROM {rel}").fetchall()]
                sample = [[(v.isoformat() if isinstance(v, (datetime, date)) else v)
                           for v in r] for r in con.execute(
                    f"SELECT * FROM {rel} WHERE {where} LIMIT 20").fetchall()]
            except Exception:
                cols, sample = [], []
            return {"confirm_required": True, "table": f"{schema}.{table}",
                    "total_rows": total, "affected": affected,
                    "columns": cols, "sample": sample,
                    "message": f"预览：将删除 {affected} 行（全表 {total} 行）；确认后再执行"}

        # 执行删除（快照事务，删错可按旧版本恢复）
        v = con.execute("SELECT COALESCE(MAX(snapshot_id), 0) FROM ducklake_snapshots('lakeq')").fetchone()[0]
        con.execute("BEGIN TRANSACTION;")
        try:
            con.execute(f"DELETE FROM {rel} WHERE {where}")
            con.execute("COMMIT;")
        except Exception:
            try:
                con.execute("ROLLBACK;")
            except Exception:
                pass
            raise
        msg = f"删除 {schema}.{table} 中 {affected} 行（全表 {total} → {total - affected} 行）"
        recovery_sql = (f"INSERT INTO db{req.conn_id}.{qid(schema)}.{qid(table)} "
                        f"SELECT * FROM db{req.conn_id}.{qid(schema)}.{qid(table)} "
                        f"AT (VERSION => {int(v)}) WHERE {where}   -- 删前版本取回被删的行（删除后未再写入同键数据时可直接执行）")
        _record_run(req.conn_id, 0, "DELETE ROWS", msg,
                    [{"step": "delete_rows", "affected": affected, "recovery_sql": recovery_sql}],
                    time.time() - t0)
        return {"ok": True, "affected": affected, "total_rows": total - affected,
                "recovery_sql": recovery_sql,
                "message": f"{msg}；如需找回，旧快照保留期内可按版本恢复（时间旅行）"}
    except HTTPException:
        raise
    except Exception as e:
        raise HTTPException(status_code=500, detail=f"删除失败: {e}")
    finally:
        con.close()


# ---------------------------------------------------------------------------
# 定时调度 + 执行记录
# ---------------------------------------------------------------------------

class ScheduleReq(BaseModel):
    conn_id: int
    keep_days: int = 90
    run_at: str = "03:00"
    enabled: bool = False


@router.get("/schedule")
def get_schedule(conn_id: int):
    """定时清理配置 + 该连接最近执行记录"""
    _lake_conn(conn_id)
    db = get_db()
    try:
        row = db.execute("SELECT * FROM lake_maint_schedule WHERE conn_id = ?", (conn_id,)).fetchone()
        cfg = dict(row) if row else {"conn_id": conn_id, "keep_days": 90, "run_at": "03:00", "enabled": False}
        runs = [dict(r) for r in db.execute(
            "SELECT * FROM lake_maint_runs WHERE conn_id = ? ORDER BY id DESC LIMIT 20",
            (conn_id,)).fetchall()]
        for r in runs:
            r["steps"] = json.loads(r.get("steps") or "[]")
        return {"schedule": cfg, "runs": runs}
    finally:
        db.close()


@router.post("/schedule")
def save_schedule(req: ScheduleReq):
    """保存定时清理配置（每连接一行）"""
    _lake_conn(req.conn_id)
    if not (1 <= req.keep_days <= 3650):
        raise HTTPException(status_code=400, detail="保留天数范围 1-3650")
    import re as _re
    if not _re.match(r"^([01]\d|2[0-3]):[0-5]\d$", req.run_at or ""):
        raise HTTPException(status_code=400, detail="执行时刻格式 HH:MM")
    db = get_db()
    try:
        row = db.execute("SELECT id FROM lake_maint_schedule WHERE conn_id = ?", (req.conn_id,)).fetchone()
        if row:
            db.execute("UPDATE lake_maint_schedule SET keep_days=?, run_at=?, enabled=? WHERE id=?",
                       (req.keep_days, req.run_at, 1 if req.enabled else 0, row["id"]))
        else:
            db.execute("INSERT INTO lake_maint_schedule (conn_id, keep_days, run_at, enabled) VALUES (?,?,?,?)",
                       (req.conn_id, req.keep_days, req.run_at, 1 if req.enabled else 0))
        db.commit()
        return {"message": "定时清理配置已保存",
                "schedule": {"conn_id": req.conn_id, "keep_days": req.keep_days,
                             "run_at": req.run_at, "enabled": req.enabled}}
    finally:
        db.close()


@router.get("/runs")
def list_lake_runs(limit: int = 50, conn_id: int | None = None):
    """维护执行记录（定时/手动）"""
    db = get_db()
    try:
        limit = max(1, min(int(limit), 200))
        if conn_id:
            rows = db.execute("SELECT * FROM lake_maint_runs WHERE conn_id = ? ORDER BY id DESC LIMIT ?",
                              (conn_id, limit)).fetchall()
        else:
            rows = db.execute("SELECT * FROM lake_maint_runs ORDER BY id DESC LIMIT ?", (limit,)).fetchall()
        out = []
        for r in rows:
            item = dict(r)
            item["steps"] = json.loads(item.get("steps") or "[]")
            out.append(item)
        return out
    finally:
        db.close()


@router.delete("/runs")
def clear_lake_runs():
    db = get_db()
    try:
        n = db.execute("SELECT COUNT(*) FROM lake_maint_runs").fetchone()[0]
        db.execute("DELETE FROM lake_maint_runs")
        db.commit()
        return {"ok": True, "deleted": n}
    finally:
        db.close()


# ---------------------------------------------------------------------------
# 后台调度线程（每天 HH:MM 执行一次；记录留存、当天去重）
# ---------------------------------------------------------------------------

_sched_thread = None


def _run_scheduled(conn_row, keep_days: int):
    """定时执行一次清理并留存记录"""
    t0 = time.time()
    try:
        out = _do_expire(conn_row, keep_days, dry_run=False)
        status, message = "SUCCESS", out.get("message") or "清理完成"
        steps = out.get("steps") or []
    except Exception as e:
        status, message, steps = "FAILED", str(e)[:500], []
    _record_run(conn_row["id"], keep_days, status, message, steps, time.time() - t0)


def start_lake_scheduler():
    """启动定时清理线程（幂等，进程内单实例）"""
    global _sched_thread
    if _sched_thread is not None:
        return

    def loop():
        while True:
            time.sleep(60)
            try:
                now = datetime.now()
                db = get_db()
                rows = db.execute("SELECT * FROM lake_maint_schedule WHERE enabled = 1").fetchall()
                # 当天已执行的连接跳过
                done = {r[0] for r in db.execute(
                    "SELECT DISTINCT conn_id FROM lake_maint_runs WHERE started_at LIKE ?",
                    (now.strftime("%Y-%m-%d") + "%",)).fetchall()}
                todo = [dict(r) for r in rows if r["conn_id"] not in done
                        and now.strftime("%H:%M") >= (r["run_at"] or "03:00")]
                db.close()
                for r in todo:
                    try:
                        conn_row = _lake_conn(r["conn_id"])
                    except Exception:
                        continue
                    _run_scheduled(conn_row, int(r["keep_days"] or 90))
            except Exception:
                pass   # 调度循环容错，不影响主服务

    _sched_thread = threading.Thread(target=loop, daemon=True, name="lake-maint-scheduler")
    _sched_thread.start()
