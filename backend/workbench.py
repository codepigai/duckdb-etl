"""SQL 工作台（Workbench）：跨库只读查询。

- 每个「查询标签」= 一个独立 DuckDB 会话（独立 ATTACH 集 / 临时表 / 资源预算）
- 数据源手动勾选挂载（mysql / mssql / postgres / ducklake，全部只读），SQL 里跨库自由 JOIN
- 严格只读：语句白名单（SELECT/WITH/SHOW/DESCRIBE/...）+ 危险函数黑名单（禁 mssql_scan /
  read_parquet 等绕过 ATTACH 直读外部的通道），与转换引擎同一套安全思路
- 查询历史持久化在 meta.db（workbench_history），会话本身是内存态（空闲自动回收）
"""
import os
import re
import time
import json
import threading
import uuid
import decimal
from datetime import datetime, date
import duckdb
from fastapi import APIRouter, HTTPException
from pydantic import BaseModel
from backend.models import get_db
from backend.engine import render_env
from backend.transform_engine import _strip_sql_literals, _FORBIDDEN_FUNCS, _attach_source

router = APIRouter(prefix="/api/workbench", tags=["workbench"])

# ---------------------------------------------------------------------------
# 常量
# ---------------------------------------------------------------------------

VALID_ALIAS = re.compile(r"^[A-Za-z_][A-Za-z0-9_]{0,62}$")
# 只读语句白名单（首关键字）
_ALLOWED_PREFIXES = (
    "select", "with", "from", "values", "table", "pivot", "unpivot",
    "explain", "describe", "summarize", "show",
)
SESSION_IDLE_SECONDS = 30 * 60      # 空闲会话回收
DEFAULT_MAX_ROWS = 10_000
MAX_ROWS_LIMIT = 500_000
DEFAULT_TIMEOUT = 300               # 单查询超时（秒）

# sid -> {"con", "attached": {alias: {...}}, "lock", "running", "cancel",
#         "created_at", "last_used", "threads", "memory_limit"}
_sessions: dict = {}
_sessions_lock = threading.Lock()


def _log_time() -> str:
    return datetime.now().strftime("%Y-%m-%d %H:%M:%S")


def _sweep_sessions() -> int:
    """回收空闲超时的会话（每次 API 调用时顺带执行，惰性清理；返回回收数）。
    正在执行查询（running）的会话绝不回收"""
    now = time.time()
    with _sessions_lock:
        dead = [sid for sid, s in _sessions.items()
                if not s["running"] and now - s["last_used"] > SESSION_IDLE_SECONDS]
        for sid in dead:
            s = _sessions.pop(sid)
            try:
                s["con"].close()
            except Exception:
                pass
    return len(dead)


def sweep_sessions() -> int:
    """公开入口：内存定期回收等外部维护调用（语义与惰性清理一致，仅回收空闲会话）"""
    return _sweep_sessions()


def _get_session(sid: str) -> dict:
    _sweep_sessions()
    with _sessions_lock:
        s = _sessions.get(sid)
    if not s:
        raise HTTPException(status_code=404, detail="查询会话不存在或已过期，请新建标签页")
    s["last_used"] = time.time()
    return s


def _check_readonly_sql(sql: str):
    """只读校验：逐语句白名单 + 危险函数黑名单（去掉字面量后扫描）"""
    stripped = _strip_sql_literals(sql)
    for stmt in stripped.split(";"):
        s = stmt.strip()
        if not s:
            continue
        low = " ".join(s.lower().split())
        first = low.split(None, 1)[0] if low else ""
        if not low.startswith(_ALLOWED_PREFIXES):
            raise HTTPException(
                status_code=400,
                detail=f"工作台严格只读，语句 `{first.upper()}` 不允许："
                       f"仅支持 SELECT / WITH / SHOW / DESCRIBE / SUMMARIZE / EXPLAIN / VALUES 等查询语句")
    m = _FORBIDDEN_FUNCS.search(stripped)
    if m:
        raise HTTPException(
            status_code=400,
            detail=f"语句含禁止的函数 `{m.group(1)}(`：禁止绕过数据源挂载直读外部文件/在源库执行任意语句")


def _json_val(v):
    """结果值 → JSON 可序列化（datetime/Decimal/bytes/嵌套统一转字符串或原生标量）"""
    if v is None or isinstance(v, (bool, int, float, str)):
        return v
    if isinstance(v, decimal.Decimal):
        return float(v)
    if isinstance(v, (datetime, date)):
        return v.isoformat()
    if isinstance(v, (bytes, bytearray)):
        return "0x" + bytes(v).hex()
    return str(v)


# ---------------------------------------------------------------------------
# 请求模型
# ---------------------------------------------------------------------------

class CreateSessionReq(BaseModel):
    conn_ids: list[int]
    aliases: dict[str, str] = {}      # {"连接ID": 自定义别名}，缺省 db{id}
    threads: int = 4
    memory_limit: str = "4GB"


class QueryReq(BaseModel):
    sql: str
    max_rows: int = DEFAULT_MAX_ROWS
    timeout_seconds: int = DEFAULT_TIMEOUT


# ---------------------------------------------------------------------------
# 会话管理
# ---------------------------------------------------------------------------

def _attach_workbench_source(con, conn_row, alias: str):
    """工作台数据源挂载（只读）：复用转换引擎的 _attach_source"""
    _attach_source(con, dict(conn_row), alias)


@router.post("/sessions")
def create_session(req: CreateSessionReq):
    if not req.conn_ids:
        raise HTTPException(status_code=400, detail="请至少选择一个数据源")
    if not (1 <= req.threads <= 16):
        raise HTTPException(status_code=400, detail="threads 取值范围 1-16")

    db = get_db()
    try:
        conns = []
        for cid in req.conn_ids:
            row = db.execute("SELECT * FROM connections WHERE id = ?", (cid,)).fetchone()
            if not row:
                raise HTTPException(status_code=400, detail=f"连接 ID={cid} 不存在")
            if not row["enabled"]:
                raise HTTPException(status_code=400, detail=f"连接 `{row['name']}` 已禁用")
            conns.append(dict(row))
    finally:
        db.close()

    # 别名：默认 db{id}，可自定义（合法标识符且不重复）
    attached, used = {}, set()
    for c in conns:
        alias = (req.aliases.get(str(c["id"])) or "").strip() or f"db{c['id']}"
        if not VALID_ALIAS.match(alias):
            raise HTTPException(status_code=400, detail=f"别名 `{alias}` 不合法（字母/数字/下划线，字母开头）")
        if alias.lower() in used:
            raise HTTPException(status_code=400, detail=f"别名 `{alias}` 重复")
        used.add(alias.lower())
        attached[alias] = {"conn_id": c["id"], "name": c["name"], "type": c["type"]}

    con = duckdb.connect()
    try:
        con.execute(f"SET threads = {req.threads};")
        con.execute(f"SET memory_limit = '{req.memory_limit}';")
        # 超出内存上限时溢出 temp 落盘（而非报错），并为大结果集查询提供受控缓冲
        _tmp = os.path.join("data", "duckdb-temp", "workbench")
        os.makedirs(_tmp, exist_ok=True)
        con.execute(f"SET temp_directory = '{_tmp}';")
        con.execute("SET max_temp_directory_size = '20GB';")
        for c in conns:
            alias = next(a for a, meta in attached.items() if meta["conn_id"] == c["id"])
            try:
                _attach_workbench_source(con, c, alias)
            except Exception as e:
                raise HTTPException(status_code=500, detail=f"挂载数据源 `{c['name']}` 失败: {e}")
    except HTTPException:
        con.close()
        raise
    except Exception as e:
        con.close()
        raise HTTPException(status_code=500, detail=f"创建查询会话失败: {e}")

    sid = uuid.uuid4().hex[:12]
    entry = {
        "con": con,
        "attached": attached,
        "lock": threading.Lock(),
        "running": False,
        "cancel": False,
        "created_at": _log_time(),
        "last_used": time.time(),
        "threads": req.threads,
        "memory_limit": req.memory_limit,
    }
    with _sessions_lock:
        _sessions[sid] = entry
    return {
        "session_id": sid,
        "attached": [{"alias": a, **m} for a, m in attached.items()],
    }


@router.get("/sessions")
def list_sessions():
    _sweep_sessions()
    with _sessions_lock:
        return [
            {"session_id": sid,
             "attached": [{"alias": a, **m} for a, m in s["attached"].items()],
             "running": s["running"],
             "created_at": s["created_at"]}
            for sid, s in _sessions.items()
        ]


@router.delete("/sessions/{sid}")
def close_session(sid: str):
    with _sessions_lock:
        s = _sessions.pop(sid, None)
    if not s:
        return {"ok": True, "closed": False}
    try:
        s["con"].close()
    except Exception:
        pass
    return {"ok": True, "closed": True}


@router.post("/sessions/{sid}/cancel")
def cancel_query(sid: str):
    s = _get_session(sid)
    if not s["running"]:
        return {"ok": True, "cancelled": False}
    s["cancel"] = True
    try:
        s["con"].interrupt()
    except Exception:
        pass
    return {"ok": True, "cancelled": True}


# ---------------------------------------------------------------------------
# 查询执行
# ---------------------------------------------------------------------------

@router.post("/sessions/{sid}/query")
def run_query(sid: str, req: QueryReq):
    s = _get_session(sid)
    if not (req.sql or "").strip():
        raise HTTPException(status_code=400, detail="SQL 不能为空")
    max_rows = max(1, min(int(req.max_rows or DEFAULT_MAX_ROWS), MAX_ROWS_LIMIT))
    timeout = max(10, min(int(req.timeout_seconds or DEFAULT_TIMEOUT), 3600))
    _check_readonly_sql(req.sql)

    with _sessions_lock:
        if s["running"]:
            raise HTTPException(status_code=409, detail="该标签有查询正在执行，请先停止或等待完成")
        s["running"] = True
        s["cancel"] = False

    con = s["con"]
    timed_out = threading.Event()

    def _watchdog():
        if not timed_out.is_set() and s["running"] and not s["cancel"]:
            s["cancel"] = True
            timed_out.set()
            try:
                con.interrupt()
            except Exception:
                pass

    timer = threading.Timer(timeout, _watchdog)
    status, error_msg, cols, rows, row_count, truncated = "SUCCESS", "", [], [], 0, False
    t0 = time.time()
    try:
        timer.start()
        # 多语句逐条执行，最后一句产出结果集（前置语句立即执行，错误即时暴露）
        stmts = duckdb.extract_statements(req.sql)
        if not stmts:
            raise HTTPException(status_code=400, detail="SQL 为空")
        result = None
        for st in stmts[:-1]:
            if s["cancel"]:
                break
            con.execute(st.query)
        if not s["cancel"]:
            result = con.sql(stmts[-1].query)
        if s["cancel"] and result is None:
            status = "TIMEOUT" if timed_out.is_set() else "CANCELLED"
            error_msg = "查询超时已中断" if timed_out.is_set() else "查询已取消"
        elif result is not None:
            cols = [{"name": c, "type": str(t)} for c, t in zip(result.columns, result.types)] \
                if result.columns else []
            fetched = result.limit(max_rows + 1).fetchall()   # DuckDB 2.0：关系不保留结果，limit+fetchall
            truncated = len(fetched) > max_rows
            rows = [[_json_val(v) for v in r] for r in fetched[:max_rows]]
            row_count = len(rows)
    except HTTPException:
        raise
    except Exception as e:
        err = str(e)
        if s["cancel"] and timed_out.is_set():
            status, error_msg = "TIMEOUT", f"查询超时（{timeout}s）已中断"
        elif s["cancel"]:
            status, error_msg = "CANCELLED", "查询已取消"
        else:
            status, error_msg = "FAILED", err
    finally:
        timer.cancel()
        s["running"] = False
        s["cancel"] = False
        s["last_used"] = time.time()

    duration = round(time.time() - t0, 3)
    _record_history(req.sql, list(s["attached"].values()), status, row_count, duration, error_msg)
    return {
        "status": status,
        "columns": cols,
        "rows": rows,
        "row_count": row_count,
        "truncated": truncated,
        "duration": duration,
        "error": error_msg,
    }


def _record_history(sql: str, attached: list, status: str, row_count: int,
                    duration: float, error_msg: str):
    """查询历史落库（失败不影响查询结果返回）"""
    try:
        db = get_db()
        db.execute(
            "INSERT INTO workbench_history (created_at, conn_ids, sql_text, status, row_count, duration, error_msg) "
            "VALUES (?, ?, ?, ?, ?, ?, ?)",
            (_log_time(),
             json.dumps([a["conn_id"] for a in attached], ensure_ascii=False),
             sql.strip(), status, int(row_count), round(float(duration), 3), (error_msg or "")[:2000]))
        db.commit()
        db.close()
    except Exception:
        pass


# ---------------------------------------------------------------------------
# SQL 文件（备查 / 复用）
# ---------------------------------------------------------------------------

class SqlFileReq(BaseModel):
    name: str
    sql_text: str = ""
    conn_ids: list = []      # 保存时关联的查询连接 [{conn_id, alias}]（打开文件时直接开窗口复用）


@router.get("/sql-files")
def list_sql_files():
    db = get_db()
    try:
        rows = db.execute("SELECT * FROM workbench_sql_files ORDER BY updated_at DESC").fetchall()
        return [dict(r) for r in rows]
    finally:
        db.close()


@router.post("/sql-files")
def create_sql_file(req: SqlFileReq):
    name = (req.name or "").strip()
    if not name:
        raise HTTPException(status_code=400, detail="文件名不能为空")
    if len(name) > 100:
        raise HTTPException(status_code=400, detail="文件名过长（≤100 字）")
    now = datetime.now().strftime("%Y-%m-%d %H:%M:%S")
    db = get_db()
    try:
        cur = db.execute(
            "INSERT INTO workbench_sql_files (name, sql_text, conn_ids, created_at, updated_at) VALUES (?,?,?,?,?)",
            (name, req.sql_text or "", json.dumps(req.conn_ids or [], ensure_ascii=False), now, now))
        db.commit()
        return {"id": cur.lastrowid, "message": f"SQL 已保存：{name}"}
    finally:
        db.close()


@router.put("/sql-files/{fid}")
def update_sql_file(fid: int, req: SqlFileReq):
    db = get_db()
    try:
        row = db.execute("SELECT * FROM workbench_sql_files WHERE id = ?", (fid,)).fetchone()
        if not row:
            raise HTTPException(status_code=404, detail="SQL 文件不存在")
        name = (req.name or "").strip() or row["name"]
        conn_json = json.dumps(req.conn_ids or [], ensure_ascii=False) if req.conn_ids else (row["conn_ids"] or "[]")
        db.execute("UPDATE workbench_sql_files SET name=?, sql_text=?, conn_ids=?, updated_at=? WHERE id=?",
                   (name, req.sql_text or "", conn_json, datetime.now().strftime("%Y-%m-%d %H:%M:%S"), fid))
        db.commit()
        return {"id": fid, "message": f"已更新：{name}"}
    finally:
        db.close()


@router.delete("/sql-files/{fid}")
def delete_sql_file(fid: int):
    db = get_db()
    try:
        row = db.execute("SELECT name FROM workbench_sql_files WHERE id = ?", (fid,)).fetchone()
        if not row:
            raise HTTPException(status_code=404, detail="SQL 文件不存在")
        db.execute("DELETE FROM workbench_sql_files WHERE id = ?", (fid,))
        db.commit()
        return {"ok": True, "message": f"已删除：{row['name']}"}
    finally:
        db.close()


# ---------------------------------------------------------------------------
# 查询历史
# ---------------------------------------------------------------------------

@router.get("/history")
def list_history(limit: int = 50, offset: int = 0, q: str = ""):
    db = get_db()
    try:
        limit = max(1, min(int(limit), 500))
        offset = max(0, int(offset))
        if q.strip():
            like = f"%{q.strip()}%"
            rows = db.execute(
                "SELECT * FROM workbench_history WHERE sql_text LIKE ? "
                "ORDER BY id DESC LIMIT ? OFFSET ?", (like, limit, offset)).fetchall()
        else:
            rows = db.execute(
                "SELECT * FROM workbench_history ORDER BY id DESC LIMIT ? OFFSET ?",
                (limit, offset)).fetchall()
        return [dict(r) for r in rows]
    finally:
        db.close()


@router.delete("/history/{hid}")
def delete_history(hid: int):
    db = get_db()
    try:
        db.execute("DELETE FROM workbench_history WHERE id = ?", (hid,))
        db.commit()
        return {"ok": True}
    finally:
        db.close()


@router.delete("/history")
def clear_history():
    db = get_db()
    try:
        n = db.execute("SELECT COUNT(*) FROM workbench_history").fetchone()[0]
        db.execute("DELETE FROM workbench_history")
        db.commit()
        return {"ok": True, "deleted": n}
    finally:
        db.close()
