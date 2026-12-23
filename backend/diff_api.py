"""公共 Data Diff —— REST API（P1）。

    POST   /api/diff/validate            深度校验（结构 + 键预检，返回违规样本）
    POST   /api/diff/runs                发起比对作业（202 异步，返回 run_id）
    GET    /api/diff/runs                运行历史
    GET    /api/diff/runs/{id}           运行详情（含摘要）
    GET    /api/diff/runs/{id}/rows      明细分页（稳定排序）
    GET    /api/diff/runs/{id}/export    导出 CSV / JSON（流式，防公式注入）
    POST   /api/diff/runs/{id}/cancel    取消运行中作业
    DELETE /api/diff/runs/{id}           删除运行与产物
    GET/POST/PUT/DELETE /api/diff/definitions  可复用比对定义

错误码（detail.code）：invalid_ref / invalid_rules / duplicate_key / null_key /
unsupported_capability / expired_snapshot / resource_limit / not_found
"""
import json
import os

from fastapi import APIRouter, HTTPException, Cookie
from fastapi.responses import FileResponse
from pydantic import BaseModel

from backend.models import get_db
from backend import diff_engine as de
from backend.diff_dataset import DiffError
from backend.authutil import api_identity, require_owner, owner_fields, AUTH_COOKIE

router = APIRouter(prefix="/api/diff", tags=["diff"])


def _err(e: DiffError):
    raise HTTPException(status_code=400, detail={
        "code": e.code, "message": str(e), "samples": e.samples})


class DiffValidateReq(BaseModel):
    left_ref: dict
    right_ref: dict
    rules: dict = {}
    key_columns: list = []
    group_by: list = []


class DiffRunReq(BaseModel):
    name: str = ""
    definition_id: int | None = None
    left_ref: dict | None = None
    right_ref: dict | None = None
    rules: dict = {}
    key_columns: list = []
    group_by: list = []


class DefinitionReq(BaseModel):
    name: str
    left_ref: dict
    right_ref: dict
    rules: dict = {}
    key_columns: list = []
    group_by: list = []
    owner: str = ""


def _cfg_of(left_ref: dict, right_ref: dict, rules: dict, key_columns: list,
            group_by: list) -> dict:
    r = dict(rules or {})
    if key_columns:
        r["key_columns"] = [str(k) for k in key_columns]
    return {"left_ref": left_ref, "right_ref": right_ref,
            "rules": r, "group_by": [str(g) for g in (group_by or [])]}


# ---------------------------------------------------------------------------
# 校验与运行
# ---------------------------------------------------------------------------

@router.post("/validate")
def diff_validate(req: DiffValidateReq):
    try:
        return de.validate_diff(_cfg_of(req.left_ref, req.right_ref, req.rules,
                                        req.key_columns, req.group_by))
    except DiffError as e:
        _err(e)


@router.post("/runs")
def diff_run(req: DiffRunReq):
    definition_revision = 0
    name = req.name
    if req.definition_id:
        db = get_db()
        d = db.execute("SELECT * FROM diff_definitions WHERE id = ?", (req.definition_id,)).fetchone()
        db.close()
        if not d:
            raise HTTPException(status_code=404, detail="比对定义不存在")
        req.left_ref = req.left_ref or json.loads(d["left_ref_json"])
        req.right_ref = req.right_ref or json.loads(d["right_ref_json"])
        req.rules = req.rules or json.loads(d["rules_json"])
        req.group_by = req.group_by or json.loads(d["group_by_json"])
        name = name or d["name"]
        definition_revision = d["revision"]
    if not req.left_ref or not req.right_ref:
        raise HTTPException(status_code=400, detail="left_ref / right_ref 必填（或指定 definition_id）")
    cfg = _cfg_of(req.left_ref, req.right_ref, req.rules, req.key_columns, req.group_by)
    try:
        de.validate_rules(cfg["rules"])
    except DiffError as e:
        _err(e)
    run_id = de.start_diff_run(cfg, name=name, definition_id=req.definition_id,
                               definition_revision=definition_revision)
    return {"run_id": run_id, "message": "比对作业已提交（异步执行）"}


@router.get("/runs")
def list_runs(limit: int = 50, offset: int = 0, definition_id: int | None = None):
    db = get_db()
    db.row_factory = None
    where, args = "", []
    if definition_id:
        where, args = " WHERE definition_id = ?", [definition_id]
    total = db.execute(f"SELECT COUNT(*) FROM diff_runs{where}", args).fetchone()[0]
    rows = db.execute(
        f"SELECT id, definition_id, name, status, consistency, artifact_rows, duration, "
        f"started_at, finished_at, error FROM diff_runs{where} "
        f"ORDER BY id DESC LIMIT ? OFFSET ?", args + [limit, offset]).fetchall()
    db.close()
    return {"total": total,
            "runs": [dict(zip(("id", "definition_id", "name", "status", "consistency",
                               "artifact_rows", "duration", "started_at", "finished_at", "error"),
                              [str(x) if x is not None else "" for x in r])) for r in rows]}


@router.get("/runs/{run_id}")
def get_run(run_id: int):
    db = get_db()
    db.row_factory = None
    row = db.execute("SELECT * FROM diff_runs WHERE id = ?", (run_id,)).fetchone()
    db.close()
    if not row:
        raise HTTPException(status_code=404, detail="运行不存在")
    cols = ("id", "definition_id", "definition_revision", "name", "left_ref_json",
            "right_ref_json", "rules_json", "group_by_json", "status", "resolved_versions",
            "consistency", "summary_json", "error", "artifact_rows", "duration",
            "started_at", "finished_at")
    d = dict(zip(cols, row))
    for k in ("left_ref_json", "right_ref_json", "rules_json", "group_by_json", "summary_json"):
        try:
            d[k.replace("_json", "")] = json.loads(d.pop(k) or ("[]" if "group_by" in k else "{}"))
        except Exception:
            d[k.replace("_json", "")] = {}
    return d


@router.get("/runs/{run_id}/rows")
def get_rows(run_id: int, change_type: str = "", offset: int = 0, limit: int = 100):
    if limit > 1000:
        raise HTTPException(status_code=400, detail="limit 最大 1000")
    return de.rows_page(run_id, change_type, offset, limit)


@router.get("/runs/{run_id}/export")
def export_rows(run_id: int, format: str = "csv", change_type: str = ""):
    if format not in ("csv", "json"):
        raise HTTPException(status_code=400, detail="format 仅支持 csv / json")
    try:
        path = de.export_rows(run_id, format, change_type)
    except DiffError as e:
        _err(e)
    fname = f"diff-run-{run_id}{('-' + change_type) if change_type else ''}.{format}"
    return FileResponse(path, filename=fname,
                        media_type="text/csv" if format == "csv" else "application/json")


@router.post("/runs/{run_id}/cancel")
def cancel_run(run_id: int):
    if de.cancel_diff_run(run_id):
        return {"message": "已请求取消"}
    raise HTTPException(status_code=409, detail="该运行不在执行中")


@router.delete("/runs/{run_id}")
def delete_run(run_id: int):
    db = get_db()
    arts = db.execute("SELECT path FROM diff_artifacts WHERE run_id = ?", (run_id,)).fetchall()
    for (p,) in arts:
        try:
            if os.path.abspath(p).startswith(os.path.abspath(de.DIFF_ROOT)) and os.path.isfile(p):
                os.remove(p)
        except Exception:
            pass
    db.execute("DELETE FROM diff_artifacts WHERE run_id = ?", (run_id,))
    db.execute("DELETE FROM diff_runs WHERE id = ?", (run_id,))
    db.commit()
    db.close()
    return {"message": "运行与产物已删除"}


# ---------------------------------------------------------------------------
# 比对定义（可复用配置）
# ---------------------------------------------------------------------------

@router.get("/definitions")
def list_definitions():
    db = get_db()
    db.row_factory = None
    rows = db.execute(
        "SELECT id, name, owner, revision, left_ref_json, right_ref_json, rules_json, "
        "group_by_json, updated_at, created_by FROM diff_definitions ORDER BY id DESC").fetchall()
    db.close()
    out = []
    for r in rows:
        d = dict(zip(("id", "name", "owner", "revision", "left_ref", "right_ref",
                      "rules", "group_by", "updated_at", "created_by"), r))
        d.update(owner_fields(d.get("created_by")))
        for k in ("left_ref", "right_ref", "rules", "group_by"):
            try:
                d[k] = json.loads(d[k] or "{}")
            except Exception:
                d[k] = {}
        out.append(d)
    return out


@router.post("/definitions")
def create_definition(req: DefinitionReq, session: str = Cookie(default="", alias=AUTH_COOKIE)):
    ident = api_identity(session)
    db = get_db()
    cur = db.execute(
        "INSERT INTO diff_definitions (name, left_ref_json, right_ref_json, rules_json, "
        "group_by_json, owner, revision, created_at, updated_at, created_by) VALUES (?, ?, ?, ?, ?, ?, 1, ?, ?, ?)",
        (req.name, json.dumps(req.left_ref, ensure_ascii=False),
         json.dumps(req.right_ref, ensure_ascii=False),
         json.dumps(req.rules, ensure_ascii=False),
         json.dumps(req.group_by, ensure_ascii=False), req.owner,
         _now(), _now(),
         ident["user_id"] if ident and not ident["is_admin"] else None))
    db.commit()
    db.close()
    return {"id": cur.lastrowid, "message": "比对定义已保存"}


@router.put("/definitions/{def_id}")
def update_definition(def_id: int, req: DefinitionReq, session: str = Cookie(default="", alias=AUTH_COOKIE)):
    db = get_db()
    row = db.execute("SELECT created_by FROM diff_definitions WHERE id = ?", (def_id,)).fetchone()
    if not row:
        db.close()
        raise HTTPException(status_code=404, detail="比对定义不存在")
    require_owner(api_identity(session), row["created_by"])
    db.execute(
        "UPDATE diff_definitions SET name = ?, left_ref_json = ?, right_ref_json = ?, "
        "rules_json = ?, group_by_json = ?, owner = ?, revision = revision + 1, updated_at = ? "
        "WHERE id = ?",
        (req.name, json.dumps(req.left_ref, ensure_ascii=False),
         json.dumps(req.right_ref, ensure_ascii=False),
         json.dumps(req.rules, ensure_ascii=False),
         json.dumps(req.group_by, ensure_ascii=False), req.owner, _now(), def_id))
    db.commit()
    db.close()
    return {"message": "比对定义已更新（revision +1）"}


@router.delete("/definitions/{def_id}")
def delete_definition(def_id: int, session: str = Cookie(default="", alias=AUTH_COOKIE)):
    db = get_db()
    row = db.execute("SELECT created_by FROM diff_definitions WHERE id = ?", (def_id,)).fetchone()
    if not row:
        db.close()
        raise HTTPException(status_code=404, detail="比对定义不存在")
    require_owner(api_identity(session), row["created_by"])
    db.execute("DELETE FROM diff_definitions WHERE id = ?", (def_id,))
    db.commit()
    db.close()
    return {"message": "比对定义已删除（运行历史保留）"}


def _now():
    from datetime import datetime
    return datetime.now().strftime("%Y-%m-%d %H:%M:%S")
