"""DuckDB SQL Transform 管理 API（多模型版）。

遵循现有项目约定：/api 前缀、?pretty 格式化（PrettyJSON 中间件）、
wait 阻塞模式给 Rust 调度平台、异步模式给 Web 页面。
触发限流/并发保护与同步接口行为一致（成功后冷却、force 逃生口、429），
并增加目标表级互斥锁（同目标表不允许并发发布，防 staging 冲突）。
"""
import os
import html
import json
import time
import threading
import duckdb
from datetime import datetime
from fastapi import APIRouter, HTTPException, BackgroundTasks, Cookie, Request
from fastapi.responses import HTMLResponse
from pydantic import BaseModel
from backend.models import get_db
from backend import transform_engine as te
from backend import transform_git as tg
from backend import assets as bassets
from backend.authutil import api_identity, require_owner, require_admin, owner_fields, AUTH_COOKIE

router = APIRouter(prefix="/api/transform", tags=["transform"])

TRIGGER_RATE_LIMIT_SECONDS = int(os.getenv("TRIGGER_RATE_LIMIT_SECONDS", "600"))


# ---------------------------------------------------------------------------
# 请求模型
# ---------------------------------------------------------------------------

class SourceReq(BaseModel):
    alias: str
    datasource_id: int
    source_ref: str
    is_query: bool = False
    read_mode: str = "materialize"       # 'scan' | 'materialize'
    columns: list[str] = []
    filter_sql: str = ""
    filter_note: str = ""              # 过滤条件的业务说明（人工填写，导出 Git 的 sources.yml）
    decode_columns: list[str] = []
    column_descriptions: dict = {}       # 任务级字段说明（资产字典之上的覆盖层）
    allow_missing: bool = False          # 可选输入：源表不存在时按占位列定义建空表（如增量模型自引用）
    placeholder_columns: str = ""        # 占位列定义：'year VARCHAR, month VARCHAR'
    description: str = ""
    asset_id: int | None = None          # 数据资产引用（NULL=任务私有输入）
    upstream_kind: str = ""              # 上游关联（血缘声明）：'' | 'sync' | 'transform'
    upstream_ref: dict = {}              # sync: {task_id, table_id} | transform: {task_id, model_key}


class TargetReq(BaseModel):
    """发布目标（模型主目标之外的附加目标，如最终库）"""
    datasource_id: int
    schema_name: str = ""
    table_name: str
    write_mode: str = "OVERWRITE"        # 'APPEND' | 'OVERWRITE' | 'UPSERT'
    key_columns: list[str] = []
    allow_empty: bool = False
    with_audit: bool = True


class ModelReq(BaseModel):
    seq: int
    model_key: str                       # 下游模型引用名（SQL 里 FROM model_key）
    name: str = ""
    description: str = ""                # 模型业务说明
    sql_text: str                        # DuckDB SQL（可多语句，最后一句 SELECT 为输出）
    datasource_id: int                   # 输出目标连接（主目标，通常为湖仓）
    schema_name: str = ""
    table_name: str
    write_mode: str = "OVERWRITE"        # 'APPEND' | 'OVERWRITE' | 'UPSERT'
    key_columns: list[str] = []
    allow_empty: bool = False
    with_audit: bool = True
    extra_targets: list[TargetReq] = []  # 附加发布目标：主目标成功后逐个发布（fail-fast）


class PrereqReq(BaseModel):
    """前置任务：转换任务执行前先按序执行（同步任务可指定表）"""
    kind: str                            # 'sync' | 'transform'
    task_id: int
    table_id: int | None = None          # 同步任务可指定表（不传 = 全部启用表）


class TaskReq(BaseModel):
    name: str
    description: str = ""
    doc_text: str = ""               # 任务文档（markdown，类 dbt overview.md，随 Git 导出）
    enabled: bool = True
    resources: dict = {}
    prerequisites: list[PrereqReq] = []  # 前置任务（按序执行，fail-fast）
    sources: list[SourceReq]
    models: list[ModelReq]
    change_note: str = ""                # 保存时的业务变更说明（记入版本历史 / Git 提交信息）


class PreviewReq(BaseModel):
    config: TaskReq | None = None        # 传入则用未保存的配置预览
    model_key: str = ""                  # 预览哪个模型（缺省 = 最后一个）
    limit: int = 50


class GitSyncReq(BaseModel):
    message: str = ""


class GitConfigReq(BaseModel):
    repo_url: str = ""
    username: str = ""
    token: str = ""          # 留空 = 保持不变
    branch: str = ""


# ---------------------------------------------------------------------------
# 触发限流 / 并发保护（与同步接口规则一致，独立状态空间）
# ---------------------------------------------------------------------------

_guard_lock = threading.Lock()
_task_state: dict = {}      # task_id -> {"in_flight", "last_accept_ts", "last_outcome"}
_target_inflight: set = set()  # "conn_id|schema|table" 发布互斥锁


def _target_keys(cfg: dict) -> list:
    out = []
    for m in cfg["models"]:
        out.append(f"{m['datasource_id']}|{m.get('schema_name', '')}|{m['table_name']}")
        for t in te._extra_targets(m):   # 附加发布目标同样进互斥锁
            out.append(f"{int(t['datasource_id'])}|{t.get('schema_name', '')}|{t['table_name']}")
    return out


def _trigger_guard(task_id: int, force: bool, cfg: dict):
    """触发前原子检查：任务并发槽位 + 冷却限流 + 目标表互斥锁"""
    now = time.time()
    tgts = _target_keys(cfg)
    with _guard_lock:
        st = _task_state.setdefault(
            task_id, {"in_flight": False, "last_accept_ts": 0.0, "last_outcome": None})
        if st["in_flight"]:
            raise HTTPException(
                status_code=429,
                detail=f"转换任务 #{task_id} 正在执行中，不允许并发运行，请稍后再试")
        busy = [t for t in tgts if t in _target_inflight]
        if busy:
            raise HTTPException(
                status_code=429,
                detail=f"目标表 {busy[0]} 正在被其他任务发布，同目标不允许并发，请稍后再试")
        if not force and st["last_outcome"] == "SUCCESS" and now - st["last_accept_ts"] < TRIGGER_RATE_LIMIT_SECONDS:
            wait_sec = int(TRIGGER_RATE_LIMIT_SECONDS - (now - st["last_accept_ts"])) + 1
            raise HTTPException(
                status_code=429,
                detail=f"触发过于频繁：转换任务 #{task_id} {TRIGGER_RATE_LIMIT_SECONDS // 60} 分钟内只允许触发一次，"
                       f"约 {wait_sec} 秒后可再次触发（force=true 可绕过）")
        st["in_flight"] = True
        st["last_accept_ts"] = now
        st["last_outcome"] = None
        for t in tgts:
            _target_inflight.add(t)
        return st, tgts


def _run_guarded(func, task_id: int, st: dict, tgts: list, **kwargs):
    outcome = "FAILED"
    try:
        res = func(task_id, **kwargs)
        outcome = "SUCCESS" if isinstance(res, dict) and res.get("status") == "SUCCESS" else "FAILED"
        return res
    finally:
        with _guard_lock:
            st["in_flight"] = False
            st["last_outcome"] = outcome
            for t in tgts:
                _target_inflight.discard(t)


# ---------------------------------------------------------------------------
# 工具：DB 读写 / 配置转换
# ---------------------------------------------------------------------------

def _task_row(task_id: int):
    db = get_db()
    try:
        row = db.execute("SELECT * FROM transform_tasks WHERE id = ?", (task_id,)).fetchone()
        return dict(row) if row else None
    finally:
        db.close()


def _require_task_owner(task_id: int, session: str):
    """归属校验并返回任务行（管理员 / 无 Cookie 调度放行；普通用户仅自己）"""
    row = _task_row(task_id)
    if not row:
        raise HTTPException(status_code=404, detail=f"转换任务 ID={task_id} 不存在")
    require_owner(api_identity(session), row.get("created_by"))
    return row


def _dump_config(cfg: dict) -> dict:
    """引擎 cfg 结构（{task, sources, models}）→ API 展示结构。
    字段说明合并：资产字典 + 任务覆盖（覆盖优先），另带 asset_* 供前端标注来源"""
    task = cfg["task"]
    res = task.get("resources") or {}
    db = get_db()
    try:
        srcs = []
        for s in cfg["sources"]:
            info = bassets.resolve_source_asset(db, s)
            overrides = json.loads(s.get("column_descriptions") or "{}")
            srcs.append({
                **{k: s[k] for k in ("alias", "datasource_id", "source_ref", "filter_sql", "filter_note", "description")},
                "is_query": bool(s["is_query"]),
                "read_mode": s["read_mode"],
                "allow_missing": bool(s.get("allow_missing", 0)),
                "placeholder_columns": s.get("placeholder_columns") or "",
                "columns": json.loads(s.get("columns") or "[]"),
                "decode_columns": json.loads(s.get("decode_columns") or "[]"),
                "asset_id": s.get("asset_id"),
                "asset_type": info["asset_type"],
                "asset_name": info["asset_name"],
                "asset_descriptions": info["asset_descriptions"],
                "upstream_kind": s.get("upstream_kind") or "",
                "upstream_ref": json.loads(s.get("upstream_ref") or "{}"),
                "column_descriptions": {**info["asset_descriptions"],
                                        **{c: d for c, d in overrides.items() if str(d or "").strip()}},
            })
    finally:
        db.close()
    return {
        "id": task["id"],
        "name": task["name"],
        "description": task.get("description", ""),
        "doc_text": task.get("doc_text") or "",
        "enabled": bool(task.get("enabled", 1)),
        "resources": res if isinstance(res, dict) else json.loads(res or "{}"),
        "prerequisites": task.get("prerequisites") if isinstance(task.get("prerequisites"), list)
                         else json.loads(task.get("prerequisites") or "[]"),
        "last_status": task.get("last_status", "IDLE"),
        "last_run_at": task.get("last_run_at", ""),
        "sources": srcs,
        "models": [
            {**{k: m[k] for k in ("seq", "model_key", "name", "description", "sql_text",
                                  "datasource_id", "schema_name", "table_name", "write_mode")},
             "key_columns": json.loads(m.get("key_columns") or "[]"),
             "allow_empty": bool(m.get("allow_empty", 0)),
             "with_audit": bool(m.get("with_audit", 1)),
             "extra_targets": [{**t, "allow_empty": bool(t.get("allow_empty", 0)),
                                "with_audit": bool(t.get("with_audit", 1))}
                               for t in te._extra_targets(m)]}
            for m in cfg["models"]
        ],
    }


def _req_to_cfg(req: TaskReq, task_id: int = 0) -> dict:
    """API 请求 → 引擎 cfg 结构（validate_config 可直接消费）"""
    return {
        "task": {
            "id": task_id,
            "name": req.name,
            "description": req.description,
            "doc_text": req.doc_text or "",
            "enabled": 1 if req.enabled else 0,
            "resources": req.resources or {},
            "prerequisites": [{"kind": p.kind, "task_id": p.task_id,
                               "table_id": p.table_id} for p in req.prerequisites],
        },
        "sources": [
            {"alias": s.alias, "datasource_id": s.datasource_id, "source_ref": s.source_ref,
             "is_query": 1 if s.is_query else 0, "read_mode": s.read_mode,
             "columns": json.dumps(s.columns, ensure_ascii=False),
             "filter_sql": s.filter_sql,
             "filter_note": s.filter_note,
             "asset_id": s.asset_id,
             "decode_columns": json.dumps(s.decode_columns, ensure_ascii=False),
             "column_descriptions": json.dumps(s.column_descriptions or {}, ensure_ascii=False),
             "allow_missing": 1 if s.allow_missing else 0,
             "placeholder_columns": s.placeholder_columns or "",
             "description": s.description,
             "upstream_kind": s.upstream_kind or "",
             "upstream_ref": json.dumps(s.upstream_ref or {}, ensure_ascii=False)}
            for s in req.sources
        ],
        "models": [
            {"seq": m.seq, "model_key": m.model_key, "name": m.name,
             "description": m.description, "sql_text": m.sql_text,
             "datasource_id": m.datasource_id, "schema_name": m.schema_name,
             "table_name": m.table_name, "write_mode": m.write_mode,
             "key_columns": json.dumps(m.key_columns, ensure_ascii=False),
             "allow_empty": 1 if m.allow_empty else 0,
             "with_audit": 1 if m.with_audit else 0,
             "extra_targets": json.dumps(
                 [{"datasource_id": t.datasource_id, "schema_name": t.schema_name,
                   "table_name": t.table_name, "write_mode": t.write_mode,
                   "key_columns": t.key_columns, "allow_empty": t.allow_empty,
                   "with_audit": t.with_audit} for t in m.extra_targets], ensure_ascii=False)}
            for m in req.models
        ],
    }


def _check_datasources(cfg: dict):
    """校验引用的连接存在且启用（创建/更新前）。主目标与附加发布目标仅支持 mssql/postgres/ducklake"""
    ids = {s["datasource_id"] for s in cfg["sources"]} | {m["datasource_id"] for m in cfg["models"]}
    for m in cfg["models"]:
        for t in te._extra_targets(m):
            ids.add(int(t["datasource_id"]))
    db = get_db()
    try:
        for cid in ids:
            row = db.execute("SELECT name, role, type, enabled FROM connections WHERE id = ?", (cid,)).fetchone()
            if not row:
                raise ValueError(f"引用的连接 ID={cid} 不存在")
            if not row["enabled"]:
                raise ValueError(f"引用的连接 `{row['name']}` 已禁用")
            if row["type"] not in ("mysql", "mssql", "postgres", "ducklake", "file"):
                raise ValueError(f"连接 `{row['name']}` 类型 {row['type']} 不支持")
        for m in cfg["models"]:
            for t in te._extra_targets(m):
                row = db.execute("SELECT name, type FROM connections WHERE id = ?", (int(t["datasource_id"]),)).fetchone()
                if row["type"] not in ("mssql", "postgres", "ducklake"):
                    raise ValueError(f"模型 `{m['model_key']}` 附加目标连接 `{row['name']}` "
                                     f"类型 {row['type']} 不支持（仅 mssql / postgres / ducklake）")
    finally:
        db.close()


def _check_prereqs(cfg: dict, task_id: int = 0):
    """前置任务 / 上游关联引用校验（创建/更新前）：
    引用存在、同步表归属正确、转换前置无静态循环（DFS 全图检测）"""
    db = get_db()
    try:
        for p in (cfg["task"].get("prerequisites") or []):
            kind, pid = p["kind"], int(p["task_id"])
            if kind == "sync":
                row = db.execute("SELECT id, name FROM tasks WHERE id = ?", (pid,)).fetchone()
                if not row:
                    raise ValueError(f"前置同步任务 #{pid} 不存在")
                if p.get("table_id"):
                    t = db.execute("SELECT id FROM task_tables WHERE id = ? AND task_id = ?",
                                   (int(p["table_id"]), pid)).fetchone()
                    if not t:
                        raise ValueError(f"前置同步任务 #{pid} 的表配置 #{p['table_id']} 不存在")
            else:
                row = db.execute("SELECT id, name FROM transform_tasks WHERE id = ?", (pid,)).fetchone()
                if not row:
                    raise ValueError(f"前置转换任务 #{pid} 不存在")
        for s in cfg["sources"]:
            if s.get("upstream_kind"):
                uref = json.loads(s.get("upstream_ref") or "{}")
                upid = int(uref.get("task_id") or 0)
                if s["upstream_kind"] == "sync":
                    if not db.execute("SELECT id FROM tasks WHERE id = ?", (upid,)).fetchone():
                        raise ValueError(f"输入 `{s['alias']}` 的上游同步任务 #{upid} 不存在")
                    if uref.get("table_id") and not db.execute(
                            "SELECT id FROM task_tables WHERE id = ? AND task_id = ?",
                            (int(uref["table_id"]), upid)).fetchone():
                        raise ValueError(f"输入 `{s['alias']}` 的上游表配置 #{uref['table_id']} 不存在")
                else:
                    row = db.execute("SELECT model_key FROM transform_models WHERE task_id = ?",
                                     (upid,)).fetchone()
                    if not row:
                        raise ValueError(f"输入 `{s['alias']}` 的上游转换任务 #{upid} 不存在或无模型")
                    mk = str(uref.get("model_key") or "")
                    if mk and not db.execute(
                            "SELECT 1 FROM transform_models WHERE task_id = ? AND model_key = ?",
                            (upid, mk)).fetchone():
                        raise ValueError(f"输入 `{s['alias']}` 的上游转换任务 #{upid} 无模型 `{mk}`")

        # 静态环检测：从保存后（task_id 归位）的图上 DFS 转换前置链
        def _prereqs_of(tid):
            if tid == tid0:   # 当前任务以未保存的新配置为准
                return [p for p in (cfg["task"].get("prerequisites") or []) if p.get("kind") == "transform"]
            r = db.execute("SELECT prerequisites FROM transform_tasks WHERE id = ?", (tid,)).fetchone()
            if not r or not r["prerequisites"]:
                return []
            return [p for p in json.loads(r["prerequisites"]) if p.get("kind") == "transform"]

        tid0 = int(task_id or cfg["task"].get("id") or 0)
        if tid0:
            stack, seen = [tid0], set()
            while stack:
                cur = stack.pop()
                for p in _prereqs_of(cur):
                    nxt = int(p["task_id"])
                    if nxt == tid0 or nxt in seen:
                        if nxt == tid0:
                            raise ValueError(f"前置任务存在循环依赖（转换任务 #{tid0} ↔ #{nxt}）")
                        continue
                    seen.add(nxt)
                    stack.append(nxt)
    finally:
        db.close()


def _change_summary(prev: dict | None, cur: dict) -> str:
    """与上一版本的变更摘要（粗粒度，供版本列表展示）"""
    if not prev:
        return "初始版本"
    parts = []
    pt, ct = prev.get("task", {}), cur.get("task", {})
    if (pt.get("name"), pt.get("description")) != (ct.get("name"), ct.get("description")):
        parts.append("任务信息变更")
    if (pt.get("resources") or {}) != (ct.get("resources") or {}):
        parts.append("资源配置变更")
    if json.dumps(pt.get("prerequisites") or [], sort_keys=True, default=str) != \
            json.dumps(ct.get("prerequisites") or [], sort_keys=True, default=str):
        parts.append("前置任务变更")
    if json.dumps(prev.get("sources"), sort_keys=True, default=str) != json.dumps(cur.get("sources"), sort_keys=True, default=str):
        parts.append("输入源变更")
    prev_models = {m["model_key"]: m for m in prev.get("models", [])}
    cur_models = {m["model_key"]: m for m in cur.get("models", [])}
    for k, m in cur_models.items():
        if k not in prev_models:
            parts.append(f"新增模型 {k}")
        elif json.dumps(prev_models[k], sort_keys=True, default=str) != json.dumps(m, sort_keys=True, default=str):
            if prev_models[k].get("sql_text") != m.get("sql_text"):
                parts.append(f"模型 {k} SQL 修改")
            else:
                parts.append(f"模型 {k} 配置变更")
    for k in prev_models:
        if k not in cur_models:
            parts.append(f"删除模型 {k}")
    return "；".join(parts) or "无实质变更"


def _add_version(db, task_id: int, cfg: dict, change_note: str = "") -> int:
    """保存后追加版本快照（本地历史，git 之外的回滚兜底）"""
    row = db.execute(
        "SELECT version, snapshot FROM transform_task_versions WHERE task_id = ? "
        "ORDER BY version DESC LIMIT 1", (task_id,)).fetchone()
    prev = json.loads(row["snapshot"]) if row else None
    version = (row["version"] + 1) if row else 1
    auto = _change_summary(prev, cfg)
    summary = change_note.strip() or auto
    if change_note.strip() and auto not in ("初始版本", "无实质变更"):
        summary = f"{change_note.strip()}（{auto}）"
    db.execute(
        "INSERT INTO transform_task_versions (task_id, version, saved_at, summary, change_note, snapshot) "
        "VALUES (?, ?, ?, ?, ?, ?)",
        (task_id, version, datetime.now().strftime("%Y-%m-%d %H:%M:%S"), summary,
         change_note.strip(), json.dumps(cfg, ensure_ascii=False, default=str)))
    return version


def _snapshot_to_req(cfg: dict) -> TaskReq:
    """版本快照（引擎 cfg 结构）→ TaskReq（走统一保存入口）。
    兼容旧版快照（steps + target → 合成单模型）"""
    task = cfg["task"]
    sources = [SourceReq(
        alias=s["alias"], datasource_id=s["datasource_id"], source_ref=s["source_ref"],
        is_query=bool(s["is_query"]), read_mode=s["read_mode"],
        columns=json.loads(s.get("columns") or "[]"), filter_sql=s.get("filter_sql") or "",
        filter_note=s.get("filter_note") or "",
        asset_id=s.get("asset_id"),
        decode_columns=json.loads(s.get("decode_columns") or "[]"),
        column_descriptions=json.loads(s.get("column_descriptions") or "{}"),
        allow_missing=bool(s.get("allow_missing", 0)),
        placeholder_columns=s.get("placeholder_columns") or "",
        description=s.get("description") or "",
        upstream_kind=s.get("upstream_kind") or "",
        upstream_ref=json.loads(s.get("upstream_ref") or "{}")) for s in cfg["sources"]]

    def _targets_of(m):
        return [TargetReq(
            datasource_id=int(t["datasource_id"]), schema_name=t.get("schema_name") or "",
            table_name=t["table_name"], write_mode=t.get("write_mode") or "OVERWRITE",
            key_columns=(json.loads(t.get("key_columns")) if isinstance(t.get("key_columns"), str)
                         else (t.get("key_columns") or [])),
            allow_empty=bool(t.get("allow_empty", 0)),
            with_audit=bool(t.get("with_audit", 1))) for t in te._extra_targets(m)]

    models = []
    if cfg.get("models"):
        models = [ModelReq(
            seq=m["seq"], model_key=m["model_key"], name=m.get("name") or "",
            description=m.get("description") or "", sql_text=m["sql_text"],
            datasource_id=m["datasource_id"], schema_name=m.get("schema_name") or "",
            table_name=m["table_name"], write_mode=m["write_mode"],
            key_columns=json.loads(m.get("key_columns") or "[]"),
            allow_empty=bool(m.get("allow_empty", 0)),
            with_audit=bool(m.get("with_audit", 1)),
            extra_targets=_targets_of(m)) for m in cfg["models"]]
    else:
        # 旧版快照：steps + 单目标 → 合成单模型
        steps = cfg.get("steps", [])
        tgt = cfg.get("target") or {}
        result_step = [s for s in steps if s.get("is_result")]
        key = (result_step[-1]["step_key"] if result_step else "model1") or "model1"
        models = [ModelReq(
            seq=1, model_key=key,
            name=(result_step[-1].get("name") if result_step else "") or "",
            description="", sql_text="\n\n".join(s["sql_text"].rstrip().rstrip(";") for s in steps),
            datasource_id=tgt["datasource_id"], schema_name=tgt.get("schema_name") or "",
            table_name=tgt["table_name"], write_mode=tgt.get("write_mode") or "OVERWRITE",
            key_columns=json.loads(tgt.get("key_columns") or "[]"),
            allow_empty=bool(tgt.get("allow_empty", 0)),
            with_audit=bool(tgt.get("with_audit", 1)))]

    return TaskReq(
        name=task["name"], description=task.get("description", ""),
        doc_text=task.get("doc_text") or "",
        enabled=bool(task.get("enabled", 1)), resources=task.get("resources") or {},
        prerequisites=[PrereqReq(kind=p["kind"], task_id=int(p["task_id"]),
                                 table_id=p.get("table_id") or None)
                       for p in (task.get("prerequisites") or [])],
        sources=sources, models=models)


def _save_task(task_id: int, req: TaskReq, cfg: dict, created_by=None):
    """整体保存（事务内替换 sources/models），成功后记录版本快照"""
    db = get_db()
    try:
        prereqs_json = json.dumps([{"kind": p.kind, "task_id": p.task_id, "table_id": p.table_id}
                                   for p in req.prerequisites], ensure_ascii=False)
        if task_id:
            db.execute(
                "UPDATE transform_tasks SET name=?, description=?, doc_text=?, enabled=?, resources=?, prerequisites=? WHERE id=?",
                (req.name, req.description, req.doc_text or "", 1 if req.enabled else 0,
                 json.dumps(req.resources or {}, ensure_ascii=False), prereqs_json, task_id))
            db.execute("DELETE FROM transform_sources WHERE task_id = ?", (task_id,))
            db.execute("DELETE FROM transform_models WHERE task_id = ?", (task_id,))
        else:
            cur = db.execute(
                "INSERT INTO transform_tasks (name, description, doc_text, enabled, resources, prerequisites, created_by) "
                "VALUES (?, ?, ?, ?, ?, ?, ?)",
                (req.name, req.description, req.doc_text or "", 1 if req.enabled else 0,
                 json.dumps(req.resources or {}, ensure_ascii=False), prereqs_json, created_by))
            task_id = cur.lastrowid
        for s in cfg["sources"]:
            descs = json.loads(s.get("column_descriptions") or "{}")
            cols = json.loads(s.get("columns") or "[]")
            aid = s.get("asset_id")
            if not s.get("is_query") and not aid:
                # 输入=别的任务模型产出表时自动挂接 MODEL 资产（消费链）；
                # SOURCE 资产为显式共享（任务里「存为公共资产」），不自动登记
                aid = bassets.match_model_asset(db, s["datasource_id"], s["source_ref"])
            if aid:
                shared = bassets.asset_columns(db, aid)
                bassets.merge_asset_columns(db, aid, [(c, "") for c in cols], descs)
                # 与资产字典一致的说明不进覆盖层（保持共享联动）
                descs = {c: d for c, d in descs.items() if (shared.get(c) or "") != (d or "").strip()}
            db.execute(
                "INSERT INTO transform_sources (task_id, alias, datasource_id, source_ref, is_query, "
                "read_mode, columns, filter_sql, filter_note, decode_columns, column_descriptions, description, "
                "asset_id, allow_missing, placeholder_columns, upstream_kind, upstream_ref) "
                "VALUES (?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?)",
                (task_id, s["alias"], s["datasource_id"], s["source_ref"], s["is_query"],
                 s["read_mode"], s["columns"], s["filter_sql"], s.get("filter_note") or "",
                 s["decode_columns"],
                 json.dumps(descs, ensure_ascii=False), s["description"], aid,
                 s.get("allow_missing") or 0, s.get("placeholder_columns") or "",
                 s.get("upstream_kind") or "", s.get("upstream_ref") or "{}"))
        for m in cfg["models"]:
            bassets.upsert_model_asset(db, task_id, m)   # 模型产出表自动登记 MODEL 资产
            db.execute(
                "INSERT INTO transform_models (task_id, seq, model_key, name, description, sql_text, "
                "datasource_id, schema_name, table_name, write_mode, key_columns, allow_empty, with_audit, extra_targets) "
                "VALUES (?,?,?,?,?,?,?,?,?,?,?,?,?,?)",
                (task_id, m["seq"], m["model_key"], m["name"], m["description"], m["sql_text"],
                 m["datasource_id"], m["schema_name"], m["table_name"], m["write_mode"],
                 m["key_columns"], m["allow_empty"], m["with_audit"],
                 m.get("extra_targets") or "[]"))
        # 版本快照（task.id 归位后入库）
        cfg["task"]["id"] = task_id
        _add_version(db, task_id, cfg, req.change_note)
        db.commit()
        return task_id
    finally:
        db.close()


# ---------------------------------------------------------------------------
# 任务 CRUD
# ---------------------------------------------------------------------------

@router.get("/tasks")
def list_transform_tasks():
    db = get_db()
    try:
        tasks = [dict(r) for r in db.execute("SELECT * FROM transform_tasks ORDER BY id").fetchall()]
        out = []
        for t in tasks:
            item = _dump_config(te.load_task_config(t["id"]))
            item.update(owner_fields(t.get("created_by")))
            last = db.execute(
                "SELECT id, status, started_at, finished_at, duration, rows_written FROM transform_runs "
                "WHERE task_id = ? ORDER BY id DESC LIMIT 1", (t["id"],)).fetchone()
            item["last_run"] = dict(last) if last else None
            out.append(item)
        return out
    finally:
        db.close()


@router.post("/tasks")
def create_transform_task(req: TaskReq, session: str = Cookie(default="", alias=AUTH_COOKIE)):
    cfg = _req_to_cfg(req)
    try:
        te.validate_config(cfg)
        _check_datasources(cfg)
        _check_prereqs(cfg)
    except ValueError as e:
        raise HTTPException(status_code=400, detail=str(e))
    ident = api_identity(session)
    task_id = _save_task(0, req, cfg, created_by=(ident["user_id"] if ident and not ident["is_admin"] else None))
    return {"id": task_id, "message": f"转换任务 #{task_id} 创建成功"}


@router.get("/tasks/{task_id}")
def get_transform_task(task_id: int):
    try:
        cfg = te.load_task_config(task_id)
    except ValueError as e:
        raise HTTPException(status_code=404, detail=str(e))
    out = _dump_config(cfg)
    out.update(owner_fields(cfg["task"].get("created_by")))
    return out


@router.put("/tasks/{task_id}")
def update_transform_task(task_id: int, req: TaskReq, session: str = Cookie(default="", alias=AUTH_COOKIE)):
    _require_task_owner(task_id, session)
    if not _task_row(task_id):
        raise HTTPException(status_code=404, detail=f"转换任务 ID={task_id} 不存在")
    cfg = _req_to_cfg(req, task_id)
    try:
        te.validate_config(cfg)
        _check_datasources(cfg)
        _check_prereqs(cfg, task_id)
    except ValueError as e:
        raise HTTPException(status_code=400, detail=str(e))
    _save_task(task_id, req, cfg)
    return {"id": task_id, "message": f"转换任务 #{task_id} 更新成功"}


@router.delete("/tasks/{task_id}")
def delete_transform_task(task_id: int, session: str = Cookie(default="", alias=AUTH_COOKIE)):
    _require_task_owner(task_id, session)
    if not _task_row(task_id):
        raise HTTPException(status_code=404, detail=f"转换任务 ID={task_id} 不存在")
    with _guard_lock:
        st = _task_state.get(task_id)
        if st and st["in_flight"]:
            raise HTTPException(status_code=409, detail="任务正在执行中，不能删除")
    db = get_db()
    try:
        # 被其他任务作为前置 / 输入上游引用时拦截（血缘保护）
        refs = []
        for r in db.execute("SELECT id, name, prerequisites FROM transform_tasks WHERE id != ?",
                            (task_id,)).fetchall():
            for p in (json.loads(r["prerequisites"] or "[]") if r["prerequisites"] else []):
                if int(p.get("task_id") or 0) == task_id:
                    refs.append(f"任务 #{r['id']} `{r['name']}`（前置任务）")
                    break
        for r in db.execute("SELECT task_id, alias, upstream_ref FROM transform_sources "
                            "WHERE upstream_kind = 'transform' AND task_id != ?", (task_id,)).fetchall():
            if int((json.loads(r["upstream_ref"] or "{}")).get("task_id") or 0) == task_id:
                tname = db.execute("SELECT name FROM transform_tasks WHERE id = ?", (r["task_id"],)).fetchone()
                refs.append(f"任务 #{r['task_id']} `{tname['name'] if tname else ''}`（输入 `{r['alias']}` 上游）")
        if refs:
            raise HTTPException(status_code=409,
                                detail=f"任务被以下引用，不能删除：{'；'.join(refs)}（请先解除引用）")
        db.execute("DELETE FROM transform_step_runs WHERE run_id IN (SELECT id FROM transform_runs WHERE task_id = ?)",
                   (task_id,))
        db.execute("DELETE FROM perf_timings WHERE task_id = ? AND kind = 'TRANSFORM'", (task_id,))
        db.execute("DELETE FROM transform_runs WHERE task_id = ?", (task_id,))
        db.execute("DELETE FROM transform_sources WHERE task_id = ?", (task_id,))
        db.execute("DELETE FROM transform_models WHERE task_id = ?", (task_id,))
        # 兼容清理旧结构残留
        db.execute("DELETE FROM transform_steps WHERE task_id = ?", (task_id,))
        db.execute("DELETE FROM transform_targets WHERE task_id = ?", (task_id,))
        db.execute("DELETE FROM transform_task_versions WHERE task_id = ?", (task_id,))
        # 产出的 MODEL 资产随任务删除（避免孤儿资产；SOURCE 资产为共享不动）
        for r in db.execute("SELECT id FROM data_assets WHERE producer_task_id = ? AND asset_type = 'MODEL'",
                            (task_id,)).fetchall():
            db.execute("DELETE FROM data_asset_columns WHERE asset_id = ?", (r["id"],))
        db.execute("DELETE FROM data_assets WHERE producer_task_id = ? AND asset_type = 'MODEL'", (task_id,))
        db.execute("DELETE FROM transform_tasks WHERE id = ?", (task_id,))
        db.commit()
    finally:
        db.close()
    return {"message": f"转换任务 #{task_id} 已删除（含运行历史与版本记录）"}


# ---------------------------------------------------------------------------
# 校验 / 预览 / 运行
# ---------------------------------------------------------------------------

@router.post("/tasks/{task_id}/validate")
def validate_transform_task(task_id: int, req: TaskReq | None = None,
                            session: str = Cookie(default="", alias=AUTH_COOKIE)):
    """深度校验：结构 + SQL 安全 + 空数据预执行（语法/绑定/引用错误在此全部暴露）。
    不拉源数据、不碰目标库，返回每个模型的输出列清单"""
    _require_task_owner(task_id, session)
    try:
        if req is not None:
            cfg = _req_to_cfg(req, task_id)
            _check_datasources(cfg)
            _check_prereqs(cfg, task_id)
        else:
            cfg = te.load_task_config(task_id)
        report = te.precheck_transform(cfg)
    except ValueError as e:
        raise HTTPException(status_code=400, detail=str(e))
    return {
        "ok": True,
        "message": "配置校验通过（含 SQL 预执行检查）",
        "models": report["models"],
        "steps": report["steps"],
    }


@router.post("/tasks/{task_id}/preview")
def preview_transform_task(task_id: int, req: PreviewReq = PreviewReq(),
                           session: str = Cookie(default="", alias=AUTH_COOKIE)):
    """只读预览：指定模型的样例数据（LIMIT），独立小资源会话，绝不写目标库。
    上游模型正常计算并可被引用，但不发布"""
    _require_task_owner(task_id, session)
    try:
        if req.config is not None:
            cfg = _req_to_cfg(req.config, task_id)
            _check_datasources(cfg)
            cfg["task"]["resources"] = te._validate_resources(req.config.resources or {})
        else:
            if not _task_row(task_id):
                raise ValueError(f"转换任务 ID={task_id} 不存在")
            cfg = te.load_task_config(task_id)
        res = te.preview_transform(task_id, cfg, model_key=req.model_key, limit=req.limit)
    except ValueError as e:
        raise HTTPException(status_code=400, detail=str(e))
    return res


def _do_trigger(task_id: int, background_tasks: BackgroundTasks | None,
                wait: bool, trigger: str, force: bool, session: str = ""):
    """触发执行（POST / GET 共用）：归属校验 → 配置校验 → 限流/并发闸 → 同步或后台执行"""
    _require_task_owner(task_id, session)
    try:
        cfg = te.load_task_config(task_id)
        te.validate_config(cfg)
    except ValueError as e:
        raise HTTPException(status_code=404 if "不存在" in str(e) else 400, detail=str(e))

    st, tgts = _trigger_guard(task_id, force, cfg)

    if wait:
        try:
            res = _run_guarded(te.run_transform, task_id, st, tgts, trigger_by=trigger)
        except ValueError as e:
            raise HTTPException(status_code=500, detail={"status": "FAILED", "error": str(e)})
        if res["status"] != "SUCCESS":
            raise HTTPException(status_code=500, detail=res)
        return res
    if background_tasks is not None:
        background_tasks.add_task(_run_guarded, te.run_transform, task_id, st, tgts, trigger_by="MANUAL")
        return {"message": f"Transform task #{task_id} started in background"}
    # 无 BackgroundTasks（非 FastAPI 请求上下文）：直接同步跑完
    return _run_guarded(te.run_transform, task_id, st, tgts, trigger_by=trigger)


@router.post("/tasks/{task_id}/run")
def trigger_transform_task(task_id: int, background_tasks: BackgroundTasks,
                           wait: bool = False, trigger: str = "API", force: bool = False,
                           session: str = Cookie(default="", alias=AUTH_COOKIE)):
    """触发转换任务：wait=true 同步执行（Rust 调度平台），否则后台执行（Web 按钮）"""
    return _do_trigger(task_id, background_tasks, wait, trigger, force, session=session)


def _run_page(task_id: int, detail, ok: bool) -> str:
    """浏览器触发入口的结果页（Superset 等看板 <a href> 点开看）"""
    def esc(v):
        return html.escape("" if v is None else str(v))

    task = _task_row(task_id)
    name = task["name"] if task else ""
    res = detail if isinstance(detail, dict) else {"error": str(detail)}
    status = res.get("status") or ("SUCCESS" if ok else "FAILED")
    ok = status == "SUCCESS"
    pill = ("✅ 数据获取成功" if ok else ("⏳ 已触发，后台运行中" if status == "STARTED"
            else "❌ 数据获取失败"))
    color = "#16a34a" if ok else ("#2563eb" if status == "STARTED" else "#dc2626")

    run = _run_row(res["run_id"]) if res.get("run_id") else None
    logs = (run or {}).get("logs") or ""
    tail = "\n".join(logs.splitlines()[-40:])

    rows = ""
    for m in res.get("models") or []:
        st_ok = m.get("status") == "SUCCESS"
        err = m.get("error_msg") or ""
        rows += (f"<tr><td>{esc(m.get('step_key'))}</td><td>{esc(m.get('name') or '—')}</td>"
                 f"<td style='color:{'#16a34a' if st_ok else '#dc2626'}'>{esc(m.get('status'))}</td>"
                 f"<td class='num'>{esc(m.get('row_count'))}</td><td class='num'>{esc(m.get('duration'))}s</td>"
                 f"<td class='err'>{esc(err)}</td></tr>")

    stats = [("运行 ID", res.get("run_id") or "—"),
             ("状态", status),
             ("写入行数", res.get("rows_written", "—")),
             ("耗时", f"{res.get('duration', '—')}s"),
             ("发布状态", res.get("publication_state") or "—"),
             ("完成时间", (run or {}).get("finished_at") or datetime.now().strftime("%Y-%m-%d %H:%M:%S"))]
    stats_html = "".join(
        f"<div class='stat'><div class='k'>{esc(k)}</div><div class='v'>{esc(v)}</div></div>" for k, v in stats)

    err = res.get("error") or ("" if ok else res.get("detail") or "")
    err_html = f"<div class='errbox'>{esc(err)}</div>" if err else ""

    return f"""<!DOCTYPE html>
<html lang="zh-CN"><head><meta charset="utf-8">
<meta name="viewport" content="width=device-width, initial-scale=1">
<title>{esc(pill)} · 转换任务 #{task_id}</title>
<style>
  body{{font-family:system-ui,-apple-system,"Microsoft YaHei",sans-serif;background:#f1f5f9;margin:0;padding:24px;color:#0f172a}}
  .card{{max-width:860px;margin:0 auto 16px;background:#fff;border-radius:12px;padding:20px 24px;box-shadow:0 1px 3px rgba(0,0,0,.08)}}
  h1{{font-size:18px;margin:0 0 4px}} .sub{{color:#64748b;font-size:13px;margin:0 0 14px}}
  .pill{{display:inline-block;padding:6px 14px;border-radius:999px;color:#fff;font-size:14px;font-weight:600;background:{color}}}
  .grid{{display:grid;grid-template-columns:repeat(3,1fr);gap:12px;margin-top:16px}}
  .stat{{background:#f8fafc;border-radius:8px;padding:10px 12px}} .k{{font-size:11px;color:#94a3b8}}
  .v{{font-size:15px;font-weight:600;margin-top:2px}}
  table{{width:100%;border-collapse:collapse;font-size:13px;margin-top:8px}}
  th{{text-align:left;color:#94a3b8;font-weight:500;padding:6px 8px;border-bottom:1px solid #e2e8f0}}
  td{{padding:6px 8px;border-bottom:1px solid #f1f5f9}} .num{{text-align:right;font-variant-numeric:tabular-nums}}
  .err{{color:#dc2626;max-width:260px}} .errbox{{background:#fef2f2;color:#b91c1c;border-radius:8px;padding:12px 14px;margin-top:14px;font-size:13px;white-space:pre-wrap}}
  pre{{background:#0f172a;color:#e2e8f0;border-radius:8px;padding:14px;font-size:12px;overflow:auto;max-height:340px;white-space:pre-wrap}}
  .btn{{display:inline-block;padding:9px 18px;border-radius:8px;background:#4f46e5;color:#fff;text-decoration:none;font-size:14px;font-weight:600;margin-right:10px}}
  .btn2{{display:inline-block;padding:9px 18px;border-radius:8px;background:#fff;color:#475569;border:1px solid #cbd5e1;text-decoration:none;font-size:14px}}
</style></head><body>
  <div class="card">
    <h1>{esc(pill)}</h1>
    <p class="sub">转换任务 #{task_id}「{esc(name)}」 · {esc((run or {}).get('started_at') or datetime.now().strftime('%Y-%m-%d %H:%M:%S'))} 触发</p>
    <span class="pill" style="background:{color}">{esc(status)}</span>
    <div class="grid">{stats_html}</div>
    {err_html}
  </div>
  {f'<div class="card"><h1>模型执行明细</h1><table><tr><th>模型</th><th>名称</th><th>状态</th><th class="num">行数</th><th class="num">耗时</th><th>错误</th></tr>{rows}</table></div>' if rows else ''}
  {f'<div class="card"><h1>运行日志（末尾 40 行）</h1><pre>{esc(tail)}</pre></div>' if tail else ''}
  <div class="card">
    <a class="btn" href="/api/transform/tasks/{task_id}/run?wait=true&pretty=true">🔄 重新获取数据</a>
    {'' if ok else f'<a class="btn2" href="/api/transform/tasks/{task_id}/run?wait=true&force=true" style="margin-right:10px">⚡ 强制刷新（跳过冷却）</a>'}
    <a class="btn2" href="/api/transform/tasks/{task_id}/runs?pretty=true">📋 查看运行历史</a>
    <span style="color:#94a3b8;font-size:12px;margin-left:8px">数据已写入目标表，可回看板刷新查看</span>
  </div>
</body></html>"""


@router.get("/tasks/{task_id}/run")
def trigger_transform_task_get(task_id: int, request: Request, background_tasks: BackgroundTasks,
                               wait: bool = False, trigger: str = "API", force: bool = False,
                               session: str = Cookie(default="", alias=AUTH_COOKIE)):
    """GET 触发入口：供 Superset 等看板用 markdown <a href=".../run?wait=true"> 直接点击更新数据。
    浏览器（Accept: text/html）返回可读结果页，其余客户端返回与 POST 相同的 JSON"""
    if "text/html" not in (request.headers.get("accept") or "").lower():
        return _do_trigger(task_id, background_tasks, wait, trigger, force, session=session)
    try:
        res = _do_trigger(task_id, background_tasks, wait, trigger, force, session=session)
    except HTTPException as e:
        return HTMLResponse(_run_page(task_id, e.detail, ok=False), status_code=200)
    started = isinstance(res, dict) and "message" in res and "run_id" not in res
    return HTMLResponse(_run_page(task_id, res, ok=not started), status_code=200)


@router.post("/runs/{run_id}/cancel")
def cancel_transform_run(run_id: int, session: str = Cookie(default="", alias=AUTH_COOKIE)):
    """取消运行：中断执行中的语句（发布阶段同样中断，事务保证不留部分发布）"""
    run = _run_row(run_id)
    if run:
        _require_task_owner(run["task_id"], session)
    if te.cancel_run(run_id):
        return {"message": f"运行 #{run_id} 取消请求已发送"}
    raise HTTPException(status_code=404, detail=f"运行 #{run_id} 不在执行中（可能已结束）")


# ---------------------------------------------------------------------------
# 运行历史
# ---------------------------------------------------------------------------

def _run_row(run_id: int):
    db = get_db()
    try:
        row = db.execute("SELECT * FROM transform_runs WHERE id = ?", (run_id,)).fetchone()
        return dict(row) if row else None
    finally:
        db.close()


@router.get("/tasks/{task_id}/runs")
def list_transform_runs(task_id: int, limit: int = 20):
    if not _task_row(task_id):
        raise HTTPException(status_code=404, detail=f"转换任务 ID={task_id} 不存在")
    db = get_db()
    try:
        rows = db.execute(
            "SELECT id, trigger_by, status, publication_state, rows_written, started_at, finished_at, duration "
            "FROM transform_runs WHERE task_id = ? ORDER BY id DESC LIMIT ?", (task_id, limit)).fetchall()
        return [dict(r) for r in rows]
    finally:
        db.close()


@router.get("/runs/{run_id}")
def get_transform_run(run_id: int):
    run = _run_row(run_id)
    if not run:
        raise HTTPException(status_code=404, detail=f"运行 ID={run_id} 不存在")
    db = get_db()
    try:
        steps = [dict(r) for r in db.execute(
            "SELECT step_key, name, status, row_count, duration, error_msg, phase, target_ref "
            "FROM transform_step_runs WHERE run_id = ? ORDER BY id", (run_id,)).fetchall()]
    finally:
        db.close()
    return {
        "id": run["id"],
        "task_id": run["task_id"],
        "trigger_by": run["trigger_by"],
        "status": run["status"],
        "publication_state": run["publication_state"],
        "rows_written": run["rows_written"],
        "started_at": run["started_at"],
        "finished_at": run["finished_at"],
        "duration": run["duration"],
        "steps": steps,
        "config_snapshot": json.loads(run["config_snapshot"]) if run["config_snapshot"] else None,
        "logs": run["logs"],
    }


@router.get("/runs/{run_id}/logs")
def get_transform_run_logs(run_id: int):
    run = _run_row(run_id)
    if not run:
        raise HTTPException(status_code=404, detail=f"运行 ID={run_id} 不存在")
    return {"run_id": run_id, "status": run["status"], "logs": run["logs"]}


@router.get("/runs/{run_id}/lake-data")
def run_lake_data(run_id: int, view: str = "", model_key: str = "", version: int | None = None, limit: int = 50):
    """时间旅行：查看某次运行相关的「当时数据」（仅 DuckLake 表）。

    view：'output:{model_key}' 产出表 / 'input:{alias}' 输入表，缺省=最后一个模型的产出表。
    version 缺省=该次运行的发布快照（全库版本锚点，产出/输入同锚；精确）；
    历史运行无快照记录时按运行时间就近定位 ≤ 运行时刻的最新快照（近似，exact=false）。
    返回该版本数据、可选表清单与快照清单（可切换）"""
    from datetime import date
    from backend.engine import attach_ducklake, lake_data_path, render_env, qname
    limit = max(1, min(int(limit), 500))
    db = get_db()
    try:
        run = db.execute("SELECT * FROM transform_runs WHERE id = ?", (run_id,)).fetchone()
        if not run:
            raise HTTPException(status_code=404, detail="运行记录不存在")
        cfg = json.loads(run["config_snapshot"] or "{}")
        models = cfg.get("models") or []
        sources = cfg.get("sources") or []
        snaps_map = json.loads(run["output_snapshots"] or "{}")
        started_at = run["started_at"]
        run_status = run["status"]

        def _lake_meta(did):
            row = db.execute("SELECT * FROM connections WHERE id = ?", (did,)).fetchone()
            if not row or row["type"] != "ducklake":
                return None
            return {"dsn": row["dsn"], "data_path": row["data_path"] or "",
                    "name": row["name"], "conn_id": row["id"]}

        # 可查看的表清单（DuckLake 表才有历史版本）：产出表 + ducklake 输入表
        tables = []
        for m in models:
            lm = _lake_meta(m.get("datasource_id"))
            if lm:
                tables.append({"view": f"output:{m['model_key']}",
                               "label": f"产出 · {m['table_name']}",
                               "kind": "output", "model_key": m["model_key"],
                               "datasource_id": m["datasource_id"],
                               "schema": m.get("schema_name") or "main",
                               "table": m["table_name"], "_lake": lm})
        for s in sources:
            lm = _lake_meta(s.get("datasource_id"))
            if not lm or s.get("is_query"):
                continue
            parts = str(s["source_ref"]).split(".")
            schema, table = (parts[-2], parts[-1]) if len(parts) >= 2 else ("main", parts[0])
            tables.append({"view": f"input:{s['alias']}",
                           "label": f"输入 · {s['alias']}（{table}）",
                           "kind": "input", "model_key": "",
                           "datasource_id": s["datasource_id"],
                           "schema": schema, "table": table, "_lake": lm})
    finally:
        db.close()
    if not tables:
        raise HTTPException(status_code=400, detail="该运行没有 DuckLake 表可回看（仅 DuckLake 表有历史版本）")

    # 目标表解析：view > model_key > 缺省最后一个产出表
    sel = None
    if view:
        sel = next((t for t in tables if t["view"] == view), None)
        if not sel:
            raise HTTPException(status_code=404, detail=f"表 {view} 不在可查看清单中")
    else:
        if model_key:
            sel = next((t for t in tables if t["view"] == f"output:{model_key}"), None)
        if not sel:
            outs = [t for t in tables if t["kind"] == "output"]
            sel = outs[-1] if outs else tables[0]

    exact = True
    con = duckdb.connect()
    try:
        lm = sel["_lake"]
        attach_ducklake(con, render_env(lm["dsn"]),
                        lake_data_path({"data_path": lm["data_path"], "name": lm["name"]}),
                        "lakeq", read_only=True)
        snaps = [{"snapshot_id": int(r[0]), "snapshot_time": str(r[1])[:19], "changes": str(r[2] or "")}
                 for r in con.execute(
                     "SELECT snapshot_id, snapshot_time, changes FROM ducklake_snapshots('lakeq') "
                     "ORDER BY snapshot_id").fetchall()]
        if version is None:
            v = snaps_map.get(sel.get("model_key") or "") if sel["kind"] == "output" else None
            if v is None and snaps_map:
                v = max(int(x) for x in snaps_map.values())   # 全库版本锚点：产出/输入同锚
            if v is not None:
                version = int(v)
            else:
                exact = False
                cand = [s for s in snaps if s["snapshot_time"] <= str(started_at)[:19]]
                version = cand[-1]["snapshot_id"] if cand else (snaps[-1]["snapshot_id"] if snaps else None)
        if version is None:
            raise HTTPException(status_code=404, detail="该湖仓还没有任何快照")
        version = int(version)
        if not any(s["snapshot_id"] == version for s in snaps):
            raise HTTPException(status_code=404, detail=f"快照 {version} 不存在")
        schema, table = sel["schema"], sel["table"]
        try:
            cols = [{"name": r[0], "type": r[1]} for r in con.execute(
                f"DESCRIBE SELECT * FROM {qname('lakeq', schema, table)} AT (VERSION => {version})").fetchall()]
            rows = [[(v.isoformat() if isinstance(v, (datetime, date)) else v)
                     for v in r] for r in con.execute(
                f"SELECT * FROM {qname('lakeq', schema, table)} AT (VERSION => {version}) "
                f"LIMIT {limit}").fetchall()]
        except Exception as e:
            raise HTTPException(status_code=400, detail=f"该快照版本下表不可查（可能尚未创建或已删除）: {e}")
        clean_tables = [{k: v for k, v in t.items() if not k.startswith("_")} for t in tables]
        return {
            "run_id": run_id, "run_status": run_status,
            "view": sel["view"], "kind": sel["kind"], "model_key": sel.get("model_key") or "",
            "schema": schema, "table": table,
            "datasource_id": sel["datasource_id"],
            "version": version, "exact": exact,
            "tables": clean_tables, "snapshots": snaps[-100:],
            "columns": cols, "rows": rows, "row_count": len(rows), "limit": limit,
        }
    finally:
        con.close()


@router.delete("/runs/{run_id}")
def delete_transform_run(run_id: int, session: str = Cookie(default="", alias=AUTH_COOKIE)):
    run = _run_row(run_id)
    if not run:
        raise HTTPException(status_code=404, detail=f"运行 ID={run_id} 不存在")
    _require_task_owner(run["task_id"], session)
    db = get_db()
    try:
        db.execute("DELETE FROM transform_step_runs WHERE run_id = ?", (run_id,))
        db.execute("DELETE FROM perf_timings WHERE run_id = ? AND kind = 'TRANSFORM'", (run_id,))
        db.execute("DELETE FROM transform_runs WHERE id = ?", (run_id,))
        db.commit()
    finally:
        db.close()
    return {"message": f"运行记录 #{run_id} 已删除"}


@router.delete("/tasks/{task_id}/runs")
def clear_transform_runs(task_id: int, session: str = Cookie(default="", alias=AUTH_COOKIE)):
    _require_task_owner(task_id, session)
    if not _task_row(task_id):
        raise HTTPException(status_code=404, detail=f"转换任务 ID={task_id} 不存在")
    db = get_db()
    try:
        n = db.execute("SELECT COUNT(*) FROM transform_runs WHERE task_id = ?", (task_id,)).fetchone()[0]
        db.execute("DELETE FROM transform_step_runs WHERE run_id IN "
                   "(SELECT id FROM transform_runs WHERE task_id = ?)", (task_id,))
        db.execute("DELETE FROM perf_timings WHERE task_id = ? AND kind = 'TRANSFORM'", (task_id,))
        db.execute("DELETE FROM transform_runs WHERE task_id = ?", (task_id,))
        db.commit()
    finally:
        db.close()
    return {"message": f"已清空任务 #{task_id} 的 {n} 条运行记录"}


# ---------------------------------------------------------------------------
# 版本历史（本地快照，回滚兜底）
# ---------------------------------------------------------------------------

@router.get("/tasks/{task_id}/versions")
def list_transform_versions(task_id: int, limit: int = 50):
    if not _task_row(task_id):
        raise HTTPException(status_code=404, detail=f"转换任务 ID={task_id} 不存在")
    db = get_db()
    try:
        rows = db.execute(
            "SELECT version, saved_at, summary, change_note FROM transform_task_versions "
            "WHERE task_id = ? ORDER BY version DESC LIMIT ?", (task_id, limit)).fetchall()
        return [dict(r) for r in rows]
    finally:
        db.close()


@router.get("/tasks/{task_id}/versions/{version}")
def get_transform_version(task_id: int, version: int):
    db = get_db()
    try:
        row = db.execute(
            "SELECT * FROM transform_task_versions WHERE task_id = ? AND version = ?",
            (task_id, version)).fetchone()
        if not row:
            raise HTTPException(status_code=404, detail=f"版本 v{version} 不存在")
        snap = json.loads(row["snapshot"])
    finally:
        db.close()
    models = snap.get("models") or []
    if not models and snap.get("steps"):
        # 旧版快照：展示步骤
        return {
            "version": row["version"], "saved_at": row["saved_at"], "summary": row["summary"],
            "change_note": row["change_note"] if "change_note" in row.keys() else "",
            "steps": [{"seq": s["seq"], "step_key": s["step_key"], "name": s.get("name") or "",
                       "is_result": bool(s["is_result"]), "sql_text": s["sql_text"]}
                      for s in snap["steps"]],
            "config": snap,
        }
    return {
        "version": row["version"], "saved_at": row["saved_at"], "summary": row["summary"],
        "change_note": row["change_note"] if "change_note" in row.keys() else "",
        "steps": [{"seq": m["seq"], "step_key": m["model_key"], "name": m.get("name") or "",
                   "is_result": True, "sql_text": m["sql_text"]} for m in models],
        "config": snap,
    }


@router.post("/tasks/{task_id}/versions/{version}/restore")
def restore_transform_version(task_id: int, version: int, session: str = Cookie(default="", alias=AUTH_COOKIE)):
    """回滚到历史版本（作为新版本保存，历史不丢失）"""
    _require_task_owner(task_id, session)
    if not _task_row(task_id):
        raise HTTPException(status_code=404, detail=f"转换任务 ID={task_id} 不存在")
    db = get_db()
    try:
        row = db.execute(
            "SELECT snapshot FROM transform_task_versions WHERE task_id = ? AND version = ?",
            (task_id, version)).fetchone()
    finally:
        db.close()
    if not row:
        raise HTTPException(status_code=404, detail=f"版本 v{version} 不存在")
    snap = json.loads(row["snapshot"])
    snap["task"]["id"] = task_id
    try:
        req = _snapshot_to_req(snap)
        req.change_note = f"⏪ 回滚自版本 v{version}"
        cfg = _req_to_cfg(req, task_id)
        te.validate_config(cfg)
        _check_datasources(cfg)
        _save_task(task_id, req, cfg)
    except ValueError as e:
        raise HTTPException(status_code=400, detail=f"回滚失败: {e}")
    return {"message": f"已回滚到版本 v{version}（保存为新版本）"}


# ---------------------------------------------------------------------------
# Git 同步（SQL 资产导出到 Gitea，手动触发）
# ---------------------------------------------------------------------------

@router.get("/git/config")
def get_git_config(session: str = Cookie(default="", alias=AUTH_COOKIE)):
    require_admin(api_identity(session))
    c = tg.git_config()
    return {"repo_url": c["repo_url"], "username": c["username"], "branch": c["branch"],
            "token_set": bool(c["token"]), "export_dir": tg.EXPORT_ROOT,
            "auth_mode": "ssh" if tg.is_ssh_url(c["repo_url"]) else "token",
            "ssh_public_key": tg.ssh_public_key(c), "ssh_key_path": c["ssh_key"]}


@router.put("/git/config")
def set_git_config(req: GitConfigReq, session: str = Cookie(default="", alias=AUTH_COOKIE)):
    require_admin(api_identity(session))
    """Git 同步配置写入 .env（GIT_REPO_URL / GIT_USERNAME / GIT_TOKEN / GIT_BRANCH）"""
    from dotenv import set_key
    if not os.path.exists(".env"):
        open(".env", "a").close()
    set_key(".env", "GIT_REPO_URL", req.repo_url.strip())
    set_key(".env", "GIT_BRANCH", (req.branch.strip() or tg.DEFAULT_BRANCH))
    if req.username.strip():
        set_key(".env", "GIT_USERNAME", req.username.strip())
    if req.token.strip():       # 留空保持原令牌，避免误清
        set_key(".env", "GIT_TOKEN", req.token.strip())
    return {"message": "Git 同步配置已保存（写入 .env）"}


@router.post("/tasks/{task_id}/git-sync")
def git_sync_task(task_id: int, req: GitSyncReq = GitSyncReq(),
                  session: str = Cookie(default="", alias=AUTH_COOKIE)):
    """手动同步该任务的 SQL 资产到 Git（导出 + commit + push）"""
    _require_task_owner(task_id, session)
    try:
        cfg = te.load_task_config(task_id)
        te.validate_config(cfg)     # 同步前校验，避免把坏配置推上仓库
        res = tg.sync_tasks_to_git([cfg], message=req.message)
    except ValueError as e:
        raise HTTPException(status_code=400, detail=str(e))
    return res


@router.post("/git/sync-all")
def git_sync_all(req: GitSyncReq = GitSyncReq(), session: str = Cookie(default="", alias=AUTH_COOKIE)):
    require_admin(api_identity(session))   # 全量同步涉及所有任务，仅管理员
    """手动同步全部转换任务的 SQL 资产到 Git"""
    db = get_db()
    try:
        ids = [r["id"] for r in db.execute("SELECT id FROM transform_tasks ORDER BY id").fetchall()]
    finally:
        db.close()
    if not ids:
        raise HTTPException(status_code=400, detail="没有转换任务可同步")
    cfgs = []
    for tid in ids:
        try:
            cfg = te.load_task_config(tid)
            te.validate_config(cfg)
            cfgs.append(cfg)
        except ValueError as e:
            raise HTTPException(status_code=400, detail=f"任务 #{tid} 校验失败，已中止同步: {e}")
    try:
        res = tg.sync_tasks_to_git(cfgs, message=req.message)
    except ValueError as e:
        raise HTTPException(status_code=400, detail=str(e))
    return res


# ---------------------------------------------------------------------------
# 数据资产（跨任务共享的表配置 + 字段字典 + 血缘）
# ---------------------------------------------------------------------------

class AssetColumnReq(BaseModel):
    column_name: str
    data_type: str = ""
    description: str = ""


class AssetReq(BaseModel):
    name: str = ""
    description: str = ""
    columns: list[AssetColumnReq] = []


class AssetCreateReq(BaseModel):
    datasource_id: int
    source_ref: str
    name: str = ""
    description: str = ""
    columns: list[str] = []
    column_descriptions: dict = {}


def _asset_dict(db, a) -> dict:
    cols = [dict(r) for r in db.execute(
        "SELECT column_name, data_type, description FROM data_asset_columns "
        "WHERE asset_id=? ORDER BY id", (a["id"],))]
    refs = db.execute("SELECT COUNT(*) FROM transform_sources WHERE asset_id=?", (a["id"],)).fetchone()[0]
    producer = None
    if a["producer_task_id"]:
        t = db.execute("SELECT name FROM transform_tasks WHERE id=?", (a["producer_task_id"],)).fetchone()
        producer = {"task_id": a["producer_task_id"], "task_name": t["name"] if t else "（任务已删除）",
                    "model_key": a["producer_model_key"] or ""}
    return {"id": a["id"], "asset_type": a["asset_type"] or "SOURCE", "name": a["name"],
            "datasource_id": a["datasource_id"], "schema_name": a["schema_name"] or "",
            "source_ref": a["source_ref"], "is_query": bool(a["is_query"]),
            "description": a["description"] or "", "columns": cols,
            "refs": refs, "producer": producer,
            "updated_at": a["updated_at"] if "updated_at" in a.keys() else ""}


@router.get("/assets")
def list_assets(q: str = "", type: str = ""):
    """资产列表：SOURCE（源头表/视图）+ MODEL（模型产出表），含引用数与字段字典完备度"""
    db = get_db()
    try:
        out = []
        for a in db.execute("SELECT * FROM data_assets ORDER BY asset_type, name").fetchall():
            if type and a["asset_type"] != type:
                continue
            if q and q.lower() not in f"{a['name']} {a['source_ref']}".lower():
                continue
            out.append(_asset_dict(db, a))
        return out
    finally:
        db.close()


@router.get("/assets/{asset_id}")
def get_asset(asset_id: int):
    """资产详情：字段字典 + 引用明细（哪些任务/输入在用、覆盖与过滤差异）"""
    db = get_db()
    try:
        a = db.execute("SELECT * FROM data_assets WHERE id=?", (asset_id,)).fetchone()
        if not a:
            raise HTTPException(status_code=404, detail=f"资产 ID={asset_id} 不存在")
        out = _asset_dict(db, a)
        pmap = bassets.prereq_map(db)   # 引用任务的前置（运行前先执行的同步/转换任务）
        refs = []
        for s in db.execute(
                "SELECT s.*, t.name AS task_name FROM transform_sources s "
                "JOIN transform_tasks t ON t.id = s.task_id WHERE s.asset_id=? ORDER BY s.task_id",
                (asset_id,)).fetchall():
            overrides = json.loads(s["column_descriptions"] or "{}")
            refs.append({"task_id": s["task_id"], "task_name": s["task_name"], "alias": s["alias"],
                         "columns": json.loads(s["columns"] or "[]"),
                         "filter_sql": s["filter_sql"] or "",
                         "overrides": overrides,
                         "prereqs": pmap.get(s["task_id"], []),
                         "description": s["description"] or ""})
        out["references"] = refs
        return out
    finally:
        db.close()


@router.post("/assets")
def create_asset(req: AssetCreateReq):
    """登记公共资产（把某张表的配置收进资产库），返回 asset_id"""
    db = get_db()
    try:
        aid = bassets.upsert_source_asset(db, req.datasource_id, req.source_ref,
                                          req.columns, req.column_descriptions,
                                          description=req.description or "")
        if req.name:
            db.execute("UPDATE data_assets SET name=? WHERE id=?", (req.name, aid))
        db.commit()
        return {"asset_id": aid, "message": f"资产登记成功（ID={aid}）"}
    finally:
        db.close()


@router.put("/assets/{asset_id}")
def update_asset(asset_id: int, req: AssetReq):
    """更新资产：名称/业务说明/字段字典（字典说明是共享层，改动对所有引用任务生效）"""
    db = get_db()
    try:
        a = db.execute("SELECT * FROM data_assets WHERE id=?", (asset_id,)).fetchone()
        if not a:
            raise HTTPException(status_code=404, detail=f"资产 ID={asset_id} 不存在")
        if req.name:
            db.execute("UPDATE data_assets SET name=?, updated_at=? WHERE id=?",
                       (req.name, datetime.now().strftime("%Y-%m-%d %H:%M:%S"), asset_id))
        db.execute("UPDATE data_assets SET description=?, updated_at=? WHERE id=?",
                   (req.description or "", datetime.now().strftime("%Y-%m-%d %H:%M:%S"), asset_id))
        for c in req.columns:
            cur = db.execute(
                "UPDATE data_asset_columns SET data_type=?, description=? "
                "WHERE asset_id=? AND column_name=?",
                (c.data_type or "", c.description or "", asset_id, c.column_name))
            if cur.rowcount == 0:
                db.execute(
                    "INSERT INTO data_asset_columns (asset_id, column_name, data_type, description) "
                    "VALUES (?, ?, ?, ?)", (asset_id, c.column_name, c.data_type or "", c.description or ""))
        db.commit()
        return {"message": f"资产 #{asset_id} 已更新（引用任务的字段说明联动生效）"}
    finally:
        db.close()


@router.delete("/assets/{asset_id}")
def delete_asset(asset_id: int, session: str = Cookie(default="", alias=AUTH_COOKIE)):
    require_admin(api_identity(session))   # 资产管理仅管理员（普通用户界面不可见）
    """删除资产 = 取消与转换任务的关联：
    字典说明回写到各引用输入（覆盖优先不丢信息）→ 解除引用 → 删资产。
    MODEL 资产删除后，产出任务下次保存时会重新登记"""
    db = get_db()
    try:
        a = db.execute("SELECT * FROM data_assets WHERE id=?", (asset_id,)).fetchone()
        if not a:
            raise HTTPException(status_code=404, detail=f"资产 ID={asset_id} 不存在")
        n = bassets.unlink_and_delete_asset(db, asset_id)
        db.commit()
        note = "（模型产出资产在产出任务下次保存时会重新登记）" if a["asset_type"] == "MODEL" else ""
        return {"message": f"资产 #{asset_id} 已删除，解除 {n} 个任务输入关联（说明已回写任务级）{note}"}
    finally:
        db.close()


@router.get("/lineage")
def get_lineage():
    """数据血缘：资产 → 任务输入 → 模型（含模型间依赖）→ 模型产出资产"""
    db = get_db()
    try:
        return bassets.lineage(db)
    finally:
        db.close()
