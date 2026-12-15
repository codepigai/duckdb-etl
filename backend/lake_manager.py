"""DuckLake Manager（P2）：快照 / 历史查询 / 变更 Feed / 容量 / 维护 / 备份恢复。

能力按运行时探测适配（ducklake 函数以实际扩展为准，禁止按官方最新文档硬编码）：
    ducklake_snapshots(catalog)                       快照列表（目录级，多表提交）
    ducklake_table_info(catalog)                      表文件数/字节
    ducklake_list_files(catalog, table)               表数据文件清单
    ducklake_table_changes(catalog, sch, tbl, from, to) 提交变更（区间两端包含）
    AT (VERSION => n)                                 时间旅行（固定版本可复现）

语义约束（随结果输出）：Feed 不是独立持久 CDC，检查点消费应查 last_processed+1 → 固定 end；
rowid 为内部标识非业务主键；update 可能表现为 preimage/postimage 成对事件，不猜测合并；
过期/不存在版本明确报错，不回退当前表。
"""
import hashlib
import json
import os
import shutil
import time
from datetime import datetime

import duckdb
from fastapi import APIRouter, HTTPException
from pydantic import BaseModel

from backend.models import get_db
from backend.engine import render_env, attach_ducklake, lake_data_path, qid

router = APIRouter(prefix="/api/lakes", tags=["lakes"])

BACKUP_ROOT = os.path.join("data", "lake_backups")
FEED_NOTES = [
    "变更区间两端包含；消费检查点应查询 last_processed+1 至固定 end 版本",
    "rowid 为内部标识，不能作为跨库业务主键",
    "update 可能表现为 preimage/postimage 成对事件（见 change_type），未配对事件保留原样不猜测",
    "Feed 受历史保留与 Schema 演进约束，不是独立持久 CDC 日志；端点差异不能还原中间提交",
]


def _conn_row(conn_id: int):
    db = get_db()
    row = db.execute("SELECT * FROM connections WHERE id = ?", (conn_id,)).fetchone()
    db.close()
    if not row:
        raise HTTPException(status_code=404, detail="连接不存在")
    if row["type"] != "ducklake":
        raise HTTPException(status_code=400, detail="仅支持 ducklake 连接")
    return row


def _attach(conn_row, read_only: bool = True):
    con = duckdb.connect()
    con.execute("INSTALL ducklake; LOAD ducklake;")
    attach_ducklake(con, render_env(conn_row["dsn"]), lake_data_path(conn_row), "lakeq",
                    read_only=read_only)
    return con


def _record_op(conn_id: int, operation: str, parameters: dict, dry_run: bool,
               status: str, audit: str, duration: float):
    db = get_db()
    db.execute(
        "INSERT INTO lake_operations (catalog_connection_id, operation, parameters, dry_run, "
        "actor, status, audit, duration, created_at) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)",
        (conn_id, operation, json.dumps(parameters, ensure_ascii=False), int(dry_run),
         "admin", status, audit, round(duration, 2),
         datetime.now().strftime("%Y-%m-%d %H:%M:%S")))
    db.commit()
    db.close()


# ---------------------------------------------------------------------------
# 能力 / 快照 / 表 / 容量
# ---------------------------------------------------------------------------

@router.get("/{conn_id}/capabilities")
def capabilities(conn_id: int):
    conn = _conn_row(conn_id)
    con = _attach(conn)
    try:
        fns = {r[0] for r in con.execute(
            "SELECT DISTINCT function_name FROM duckdb_functions() "
            "WHERE function_name LIKE 'ducklake%'").fetchall()}
        return {
            "connection_id": conn_id, "data_path": lake_data_path(conn),
            "duckdb_version": duckdb.__version__,
            "functions": sorted(fns),
            "time_travel": "ducklake_scan" in fns,
            "change_feed": "ducklake_table_changes" in fns,
            "snapshots": "ducklake_snapshots" in fns,
            "maintenance_ops": sorted(fns & {
                "ducklake_expire_snapshots", "ducklake_cleanup_old_files",
                "ducklake_delete_orphaned_files", "ducklake_merge_adjacent_files",
                "ducklake_rewrite_data_files", "ducklake_flush_inlined_data"}),
        }
    finally:
        con.close()


@router.get("/{conn_id}/snapshots")
def snapshots(conn_id: int, limit: int = 100):
    conn = _conn_row(conn_id)
    con = _attach(conn)
    try:
        rows = con.execute(
            "SELECT * FROM ducklake_snapshots('lakeq') ORDER BY snapshot_id DESC LIMIT ?",
            (limit,)).fetchall()
        cols = [d[0] for d in con.execute(
            "SELECT * FROM ducklake_snapshots('lakeq') LIMIT 0").description]
        snaps = [dict(zip(cols, _flat(r))) for r in rows]
    finally:
        con.close()
    # 任务关联：transform_runs.output_snapshots = {"model_key": snapshot_id}
    assoc = {}
    db = get_db()
    for r in db.execute(
            "SELECT id, task_id, output_snapshots FROM transform_runs "
            "WHERE output_snapshots IS NOT NULL AND output_snapshots != '' "
            "ORDER BY id DESC LIMIT 500").fetchall():
        try:
            for mk, sid in json.loads(r[2] or "{}").items():
                assoc.setdefault(int(sid), []).append(
                    {"run_id": r[0], "task_id": r[1], "model_key": mk})
        except Exception:
            pass
    db.close()
    for s in snaps:
        s["task_runs"] = assoc.get(int(s.get("snapshot_id") or 0), [])
    return {"snapshots": snaps,
            "note": "快照属于目录提交（可能涉及多表），不是各表独立版本；配置变化不受快照版本化保护"}


@router.get("/{conn_id}/tables")
def tables(conn_id: int):
    conn = _conn_row(conn_id)
    con = _attach(conn)
    try:
        rows = con.execute(
            "SELECT schema_name, table_name FROM duckdb_tables() "
            "WHERE database_name = 'lakeq' ORDER BY schema_name, table_name").fetchall()
        info = {}
        try:
            for r in con.execute("SELECT * FROM ducklake_table_info('lakeq')").fetchall():
                info[r[0]] = {"file_count": r[4], "file_size_bytes": r[5],
                              "delete_file_count": r[6], "delete_file_size_bytes": r[7]}
        except Exception:
            pass
        out = [{"schema": s, "table": t, **info.get(t, {})} for s, t in rows]
        return {"tables": out}
    finally:
        con.close()


@router.get("/{conn_id}/storage")
def storage(conn_id: int):
    conn = _conn_row(conn_id)
    con = _attach(conn)
    try:
        snaps = con.execute(
            "SELECT COUNT(*), MIN(snapshot_time), MAX(snapshot_time) "
            "FROM ducklake_snapshots('lakeq')").fetchone()
        tinfo = con.execute("SELECT * FROM ducklake_table_info('lakeq')").fetchall()
        active_files = sum(r[4] or 0 for r in tinfo)
        active_bytes = sum(r[5] or 0 for r in tinfo)
        del_files = sum(r[6] or 0 for r in tinfo)
        del_bytes = sum(r[7] or 0 for r in tinfo)
    finally:
        con.close()
    # 磁盘实际占用（data_path 全量文件；共享文件只计一次，物理占用以磁盘为准）
    disk_bytes, disk_files = 0, 0
    root = lake_data_path(conn)
    for dirpath, _, names in os.walk(root):
        for n in names:
            try:
                disk_bytes += os.path.getsize(os.path.join(dirpath, n))
                disk_files += 1
            except OSError:
                pass
    return {
        "snapshot_count": snaps[0], "first_snapshot_time": str(snaps[1]), "last_snapshot_time": str(snaps[2]),
        "active_files": active_files, "active_bytes": active_bytes,
        "delete_files": del_files, "delete_bytes": del_bytes,
        "disk_files": disk_files, "disk_bytes": disk_bytes, "data_path": root,
        "note": ("active=当前版本引用文件；delete=删除向量文件；disk=data_path 磁盘实际占用"
                 "（含历史仍引用与孤儿文件，共享文件不重复计入 active）。"
                 "统计时间 " + datetime.now().strftime("%Y-%m-%d %H:%M:%S") +
                 "；估算可回收空间 ≠ 立即可释放空间"),
    }


def _flat(r):
    return [str(x) if isinstance(x, (datetime, bytes)) or x.__class__.__name__ == "UUID" else x
            for x in r]


# ---------------------------------------------------------------------------
# 历史查询（时间旅行）与变更 Feed
# ---------------------------------------------------------------------------

def _resolve_version(con, version, as_of):
    if version not in (None, ""):
        v = int(version)
        ok = con.execute(
            "SELECT COUNT(*) FROM ducklake_snapshots('lakeq') WHERE snapshot_id = ?", (v,)).fetchone()[0]
        if not ok:
            raise HTTPException(status_code=404, detail={
                "code": "expired_snapshot", "message": f"快照版本 v{v} 不存在或已过期，不回退当前表"})
        return v, False
    if as_of:
        row = con.execute(
            "SELECT MAX(snapshot_id) FROM ducklake_snapshots('lakeq') WHERE snapshot_time <= ?",
            (str(as_of),)).fetchone()
        if not row[0]:
            raise HTTPException(status_code=404, detail={
                "code": "expired_snapshot", "message": f"没有早于 {as_of} 的快照"})
        return int(row[0]), True
    v = con.execute("SELECT MAX(snapshot_id) FROM ducklake_snapshots('lakeq')").fetchone()[0]
    return int(v or 0), False


class HistoryReq(BaseModel):
    schema_name: str = "main"
    table: str
    version: int | None = None
    as_of: str | None = None
    filter: str = ""
    limit: int = 200


@router.post("/{conn_id}/history-query")
def history_query(conn_id: int, req: HistoryReq):
    if req.limit > 1000:
        raise HTTPException(status_code=400, detail="limit 最大 1000")
    conn = _conn_row(conn_id)
    con = _attach(conn)
    try:
        ver, from_time = _resolve_version(con, req.version, req.as_of)
        rel = f"lakeq.{qid(req.schema_name)}.{qid(req.table)} AT (VERSION => {ver})"
        where = f" WHERE {req.filter}" if req.filter.strip() else ""
        try:
            desc = con.execute(f"SELECT * FROM {rel} LIMIT 0").description
        except Exception as e:
            hint = ""
            if "does not exist at version" in str(e) or "Catalog Error" in str(e):
                hint = (f"——该表在 v{ver} 时尚不存在（表可能在该时间点之后才创建），"
                        f"请选更晚的时间或版本")
            raise HTTPException(status_code=404, detail={
                "code": "expired_snapshot",
                "message": f"所选时间/版本解析为 v{ver}，但表 {req.schema_name}.{req.table} "
                           f"在该版本不可读{hint}"})
        cols = [d[0] for d in desc]
        rows = con.execute(f"SELECT * FROM {rel}{where} LIMIT {req.limit}").fetchall()
        return {"version": ver, "resolved_from_time": from_time, "columns": cols,
                "rows": [_flat(r) for r in rows], "limit": req.limit,
                "note": "已解析为固定版本 v%d，可复现；过期版本不回退当前表" % ver}
    finally:
        con.close()


class ChangesReq(BaseModel):
    schema_name: str = "main"
    table: str
    from_version: int
    to_version: int
    limit: int = 500


@router.post("/{conn_id}/changes")
def changes(conn_id: int, req: ChangesReq):
    if req.limit > 5000:
        raise HTTPException(status_code=400, detail="limit 最大 5000")
    if req.to_version < req.from_version:
        raise HTTPException(status_code=400, detail="to_version 不能小于 from_version")
    conn = _conn_row(conn_id)
    con = _attach(conn)
    try:
        rel = (f"ducklake_table_changes('lakeq', '{req.schema_name}', '{req.table}', "
               f"{req.from_version}, {req.to_version})")
        try:
            desc = con.execute(f"SELECT * FROM {rel} LIMIT 0").description
        except Exception as e:
            raise HTTPException(status_code=400, detail={
                "code": "unsupported_capability",
                "message": f"变更区间不可读（版本不存在/表在区间内不存在）: {e}"})
        cols = [d[0] for d in desc]
        rows = con.execute(f"SELECT * FROM {rel} LIMIT {req.limit}").fetchall()
        ops = {}
        for r in rows:
            ops[str(r[2])] = ops.get(str(r[2]), 0) + 1
        return {"columns": cols, "rows": [_flat(r) for r in rows],
                "operation_counts": ops, "row_count": len(rows),
                "complete": len(rows) < req.limit,
                "notes": FEED_NOTES}
    finally:
        con.close()


class SnapshotDiffReq(BaseModel):
    schema_name: str = "main"
    table: str
    from_version: int
    to_version: int
    key_columns: list = []
    rules: dict = {}
    name: str = ""


@router.post("/{conn_id}/snapshot-diff")
def snapshot_diff(conn_id: int, req: SnapshotDiffReq):
    """两个快照状态调用公共 Diff（复用比较语义；快照引用一致性 exact）"""
    conn = _conn_row(conn_id)
    _conn_row(conn_id)   # 校验类型
    from backend import diff_engine as de

    def ref(v):
        return {"kind": "snapshot", "connection_id": conn_id,
                "table": f"{req.schema_name}.{req.table}", "snapshot_version": v}

    rules = dict(req.rules or {})
    rules["key_columns"] = [str(k) for k in (req.key_columns or rules.get("key_columns") or [])]
    cfg = {"left_ref": ref(req.from_version), "right_ref": ref(req.to_version),
           "rules": rules, "group_by": [str(g) for g in (req.rules or {}).get("group_by", [])]}
    run_id = de.start_diff_run(
        cfg, name=req.name or f"快照比对 {req.schema_name}.{req.table} v{req.from_version}→v{req.to_version}")
    return {"run_id": run_id,
            "message": f"快照比对作业已提交（v{req.from_version} → v{req.to_version}，consistency=exact）"}


# ---------------------------------------------------------------------------
# 维护（preview → run 两段式，操作审计）
# ---------------------------------------------------------------------------

class MaintReq(BaseModel):
    op: str                      # expire | cleanup | orphan | merge | rewrite | flush_inlined
    keep_days: int = 30
    schema_name: str = "main"
    table: str = ""


def _maint_sql(op: str, req: MaintReq, dry_run: bool) -> tuple:
    cutoff = (datetime.now().timestamp() - req.keep_days * 86400)
    cutoff_sql = f"TO_TIMESTAMP({cutoff})"
    tbl = f"'{req.table}'" if req.table else ""
    if op == "expire":
        return ("expire + cleanup + orphan（快照保留期清理）",
                [f"SELECT * FROM ducklake_expire_snapshots('lakeq', older_than := {cutoff_sql})",
                 f"SELECT * FROM ducklake_cleanup_old_files('lakeq', older_than := {cutoff_sql})",
                 f"SELECT * FROM ducklake_delete_orphaned_files('lakeq')"])
    if op == "cleanup":
        return ("cleanup_old_files（清理已过期快照引用的旧文件）",
                [f"SELECT * FROM ducklake_cleanup_old_files('lakeq', older_than := {cutoff_sql})"])
    if op == "orphan":
        return ("delete_orphaned_files（清理孤儿文件）",
                [f"SELECT * FROM ducklake_delete_orphaned_files('lakeq')"])
    if op == "merge":
        return ("merge_adjacent_files（小文件合并，需指定表）",
                [f"SELECT * FROM ducklake_merge_adjacent_files('lakeq', {tbl})"])
    if op == "rewrite":
        return ("rewrite_data_files（重写数据文件，需指定表）",
                [f"SELECT * FROM ducklake_rewrite_data_files('lakeq', {tbl})"])
    if op == "flush_inlined":
        return ("flush_inlined_data（内联数据落盘为 Parquet）",
                ["SELECT * FROM ducklake_flush_inlined_data('lakeq')"])
    raise HTTPException(status_code=400, detail=f"不支持的维护操作: {op}")


@router.post("/{conn_id}/maintenance/preview")
def maintenance_preview(conn_id: int, req: MaintReq):
    conn = _conn_row(conn_id)
    title, sqls = _maint_sql(req.op, req, True)
    con = _attach(conn)
    try:
        snap_before = con.execute(
            "SELECT COUNT(*) FROM ducklake_snapshots('lakeq')").fetchone()[0]
        target_info = []
        if req.table:
            for r in con.execute("SELECT * FROM ducklake_table_info('lakeq')").fetchall():
                if r[0] == req.table:
                    target_info.append({"table": r[0], "file_count": r[4], "file_size_bytes": r[5]})
        return {"operation": title, "dry_run": True, "params": req.dict(),
                "snapshot_count_now": snap_before, "target": target_info,
                "impact_note": ("expire/cleanup/orphan 的实际影响以执行结果为准（预览给出当前快照数与目标文件数）；"
                                "过期快照（元数据）与物理删除是两个阶段，受保护窗口内的对象不会被清理")}
    finally:
        con.close()


@router.post("/{conn_id}/maintenance/runs")
def maintenance_run(conn_id: int, req: MaintReq):
    conn = _conn_row(conn_id)
    title, sqls = _maint_sql(req.op, req, False)
    t0 = time.time()
    con = _attach(conn, read_only=False)
    try:
        snap_before = con.execute(
            "SELECT COUNT(*) FROM ducklake_snapshots('lakeq')").fetchone()[0]
        steps = []
        for sql in sqls:
            try:
                cur = con.execute(sql)
                n = len(cur.fetchall())
                steps.append({"sql": sql.split("(")[0], "affected": n})
            except Exception as e:
                steps.append({"sql": sql.split("(")[0], "error": str(e)[:200]})
        snap_after = con.execute(
            "SELECT COUNT(*) FROM ducklake_snapshots('lakeq')").fetchone()[0]
        dur = time.time() - t0
        audit = f"{title} keep_days={req.keep_days} table={req.table or '-'}"
        _record_op(conn_id, req.op, req.dict(), False, "SUCCESS", audit, dur)
        return {"message": f"{title} 完成（{dur:.1f}s）", "steps": steps,
                "snapshot_count_before": snap_before, "snapshot_count_after": snap_after,
                "note": "已写入操作审计（lake_operations）"}
    except Exception as e:
        _record_op(conn_id, req.op, req.dict(), False, "FAILED", str(e)[:500], time.time() - t0)
        raise HTTPException(status_code=500, detail=f"维护失败: {e}")
    finally:
        con.close()


# ---------------------------------------------------------------------------
# 备份与恢复演练
# ---------------------------------------------------------------------------

def _sha256(path):
    h = hashlib.sha256()
    with open(path, "rb") as f:
        for chunk in iter(lambda: f.read(1 << 20), b""):
            h.update(chunk)
    return h.hexdigest()


class BackupReq(BaseModel):
    force: bool = False     # 有运行中任务时仍强制备份（默认拒绝）


@router.post("/{conn_id}/backups")
def create_backup(conn_id: int, req: BackupReq = BackupReq()):
    conn = _conn_row(conn_id)
    # 写入暂停检查：MVP 流程要求无运行中任务（force 可越过并记录）
    db = get_db()
    running = db.execute("SELECT COUNT(*) FROM task_runs WHERE status = 'RUNNING'").fetchone()[0] \
        + db.execute("SELECT COUNT(*) FROM transform_runs WHERE status = 'RUNNING'").fetchone()[0] \
        + db.execute("SELECT COUNT(*) FROM diff_runs WHERE status = 'RUNNING'").fetchone()[0]
    db.close()
    if running and not req.force:
        raise HTTPException(status_code=409, detail={
            "code": "resource_limit",
            "message": f"有 {running} 个运行中任务/作业，备份前请暂停写入（或 force=true 强制并记录不一致风险）"})

    t0 = time.time()
    ts = datetime.now().strftime("%Y%m%d-%H%M%S")
    backup_dir = os.path.join(BACKUP_ROOT, f"conn{conn_id}", ts)
    files_dir = os.path.join(backup_dir, "data")
    os.makedirs(files_dir, exist_ok=True)

    con = _attach(conn)
    try:
        snap = con.execute(
            "SELECT MAX(snapshot_id) FROM ducklake_snapshots('lakeq')").fetchone()[0]
        tables = con.execute(
            "SELECT schema_name, table_name FROM duckdb_tables() WHERE database_name = 'lakeq'").fetchall()
        file_entries = []
        for sch, tbl in tables:
            try:
                for r in con.execute(
                        f"SELECT data_file, data_file_size_bytes FROM "
                        f"ducklake_list_files('lakeq', '{tbl}')").fetchall():
                    src = r[0]
                    if not src or not os.path.exists(src):
                        continue
                    rel = os.path.relpath(src, lake_data_path(conn))
                    dst = os.path.join(files_dir, rel)
                    os.makedirs(os.path.dirname(dst), exist_ok=True)
                    shutil.copy2(src, dst)
                    file_entries.append({"table": f"{sch}.{tbl}", "rel_path": rel,
                                         "bytes": r[1], "sha256": _sha256(dst)})
            except Exception:
                continue
    finally:
        con.close()

    # 目录库备份：pg_dump 可用时整库导出；否则降级导出湖仓元数据快照（明确标记）
    catalog_mode, catalog_file = "pg_dump", "catalog.sql"
    pg_dump = shutil.which("pg_dump")
    if pg_dump:
        env = os.environ.copy()
        dsn = render_env(conn["dsn"])   # ducklake:postgres:...
        import re as _re
        m = dict(_re.findall(r"(dbname|host|port|user|password)=([^\s]+)", dsn))
        rc = os.system(
            f"{pg_dump} -h {m.get('host', 'localhost')} -p {m.get('port', 5432)} "
            f"-U {m.get('user', '')} {m.get('dbname', '')} > "
            f"'{os.path.join(backup_dir, catalog_file)}' 2>/dev/null")
        if rc != 0:
            catalog_mode = "fallback"
    else:
        catalog_mode = "fallback"
    if catalog_mode == "fallback":
        catalog_file = "catalog_fallback.json"
        con2 = _attach(conn)
        try:
            snaps = con2.execute("SELECT * FROM ducklake_snapshots('lakeq')").fetchall()
            cols = [d[0] for d in con2.execute(
                "SELECT * FROM ducklake_snapshots('lakeq') LIMIT 0").description]
            with open(os.path.join(backup_dir, catalog_file), "w", encoding="utf-8") as f:
                json.dump([dict(zip(cols, _flat(r))) for r in snaps], f, ensure_ascii=False,
                          default=str)
        finally:
            con2.close()

    # 上次备份时间 → 实测 RPO 间隔
    db = get_db()
    prev = db.execute(
        "SELECT created_at FROM lake_backup_manifests WHERE catalog_connection_id = ? "
        "ORDER BY id DESC LIMIT 1", (conn_id,)).fetchone()
    db.close()
    rpo_note = ("距上次备份 " + prev[0] if prev else "首次备份（无历史间隔）")

    total_bytes = sum(e["bytes"] or 0 for e in file_entries)
    manifest = {
        "created_at": datetime.now().strftime("%Y-%m-%d %H:%M:%S"),
        "catalog_connection_id": conn_id, "catalog_version": snap,
        "catalog_mode": catalog_mode, "catalog_file": catalog_file,
        "backup_path": backup_dir,
        "data_path": lake_data_path(conn), "files": file_entries,
        "file_count": len(file_entries), "total_bytes": total_bytes,
        "rpo_note": rpo_note, "backup_seconds": round(time.time() - t0, 2),
        "note": ("文件级备份 + 目录库导出；恢复需同时恢复两者。"
                 + ("目录库为 pg_dump 全量导出" if catalog_mode == "pg_dump"
                    else "本机无 pg_dump，目录库为元数据降级导出（catalog_fallback.json，"
                         "恢复能力有限，发布镜像将带 postgresql-client）")),
    }
    manifest_path = os.path.join(backup_dir, "manifest.json")
    with open(manifest_path, "w", encoding="utf-8") as f:
        json.dump(manifest, f, ensure_ascii=False, indent=2)

    db = get_db()
    cur = db.execute(
        "INSERT INTO lake_backup_manifests (catalog_connection_id, catalog_version, backup_path, "
        "manifest_path, checksums, file_count, total_bytes, rpo_note, created_at) "
        "VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)",
        (conn_id, snap, backup_dir, manifest_path,
         json.dumps({e["rel_path"]: e["sha256"] for e in file_entries}),
         len(file_entries), total_bytes, rpo_note, manifest["created_at"]))
    backup_id = cur.lastrowid
    db.commit()
    db.close()
    _record_op(conn_id, "backup", {"backup_dir": backup_dir}, False, "SUCCESS",
               f"snapshot v{snap} files={len(file_entries)} bytes={total_bytes}", time.time() - t0)
    return {"backup_id": backup_id, "manifest": manifest,
            "message": f"备份完成（v{snap}，{len(file_entries)} 个文件 / {total_bytes} 字节，{manifest['backup_seconds']}s）"}


@router.get("/operations")
def list_operations(limit: int = 50, conn_id: int | None = None):
    """维护/备份/恢复操作审计（lake_operations）"""
    db = get_db()
    db.row_factory = None
    where, args = (" WHERE catalog_connection_id = ?", [conn_id]) if conn_id else ("", [])
    rows = db.execute(
        f"SELECT id, catalog_connection_id, operation, parameters, dry_run, actor, status, "
        f"audit, duration, created_at FROM lake_operations{where} "
        f"ORDER BY id DESC LIMIT ?", args + [limit]).fetchall()
    db.close()
    cols = ("id", "conn_id", "operation", "parameters", "dry_run", "actor", "status",
            "audit", "duration", "created_at")
    out = []
    for r in rows:
        d = dict(zip(cols, r))
        try:
            d["parameters"] = json.loads(d["parameters"] or "{}")
        except Exception:
            pass
        out.append(d)
    return out


@router.get("/backups")
def list_backups(conn_id: int | None = None):
    db = get_db()
    db.row_factory = None
    where, args = (" WHERE catalog_connection_id = ?", [conn_id]) if conn_id else ("", [])
    rows = db.execute(
        f"SELECT id, catalog_connection_id, catalog_version, backup_path, file_count, "
        f"total_bytes, restore_test_status, restore_test_note, rpo_note, created_at "
        f"FROM lake_backup_manifests{where} ORDER BY id DESC LIMIT 100", args).fetchall()
    db.close()
    cols = ("id", "conn_id", "catalog_version", "backup_path", "file_count", "total_bytes",
            "restore_test_status", "restore_test_note", "rpo_note", "created_at")
    return [dict(zip(cols, r)) for r in rows]


@router.post("/backups/{backup_id}/restore-test")
def restore_test(backup_id: int):
    """隔离恢复演练（不覆盖生产）：校验备份文件摘要 → Parquet 可读 → 记录结论。
    完整目录库恢复演练需 pg_dump/pg_restore 环境（发布镜像提供），届时置 FULL_DRILL"""
    db = get_db()
    row = db.execute("SELECT * FROM lake_backup_manifests WHERE id = ?", (backup_id,)).fetchone()
    if not row:
        db.close()
        raise HTTPException(status_code=404, detail="备份不存在")
    manifest_path = row["manifest_path"]
    backup_dir = row["backup_path"]
    db.close()
    with open(manifest_path, encoding="utf-8") as f:
        manifest = json.load(f)
    backup_dir = manifest.get("backup_path") or backup_dir
    bad, unreadable, checked_rows = [], [], 0
    con = duckdb.connect()
    try:
        for e in manifest["files"]:
            p = os.path.join(backup_dir, "data", e["rel_path"])
            if not os.path.exists(p) or _sha256(p) != e["sha256"]:
                bad.append(e["rel_path"])
                continue
            try:
                n = con.execute(f"SELECT COUNT(*) FROM read_parquet('{p}')").fetchone()[0]
                checked_rows += n
            except Exception:
                unreadable.append(e["rel_path"])
    finally:
        con.close()
    ok = not bad and not unreadable
    status = "FILES_VERIFIED" if ok else "FAILED"
    note = (f"校验 {len(manifest['files'])} 个文件摘要{'全部一致' if ok else f'，{len(bad)} 个摘要不符、{len(unreadable)} 个不可读'}；"
            f"Parquet 可读行数合计 {checked_rows}。"
            + ("目录库恢复演练待 pg_dump/pg_restore 环境（未做完整切换演练，RTO 未实测）"
               if manifest.get("catalog_mode") != "pg_dump" else
               "目录库为 pg_dump 导出，完整演练需 pg_restore 到隔离库后复验（未做）"))
    db = get_db()
    db.execute("UPDATE lake_backup_manifests SET restore_test_status = ?, restore_test_note = ? "
               "WHERE id = ?", (status, note, backup_id))
    db.commit()
    db.close()
    _record_op(row["catalog_connection_id"], "restore_test", {"backup_id": backup_id}, False,
               status, note, 0)
    return {"restore_test_status": status, "note": note,
            "checked_files": len(manifest["files"]), "checked_rows": checked_rows}
