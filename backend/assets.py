"""数据资产库（跨任务共享的表配置 + 字段字典 + 血缘）。

资产两类：
- SOURCE：源头物理表/视图——同「连接 + 表」在多个转换任务里使用时，配置聚合共享
- MODEL：转换任务模型写出的表——保存任务时自动登记，下游任务可当输入引用，血缘串链

字段说明采用「共享联动 + 任务级覆盖」：
- 字典（列名 + 业务说明）维护在资产上，改一处全部任务生效
- transform_sources.column_descriptions 为任务级覆盖层（同名列覆盖资产说明）
- 读取时合并：资产说明 + 覆盖层（覆盖优先）

同步任务的表设计上兼容（task_tables 未来可挂 asset_id），本期只接转换任务。
"""
import json
import re
from datetime import datetime

from backend.models import get_db


def _now() -> str:
    return datetime.now().strftime("%Y-%m-%d %H:%M:%S")


def _split_ref(source_ref: str) -> tuple:
    """拆表引用：[库.]schema.表 / schema.表 / 表 → (schema, table)"""
    parts = [p.strip() for p in str(source_ref or "").split(".") if p.strip()]
    if len(parts) >= 2:
        return parts[-2], parts[-1]
    return "", (parts[-1] if parts else "")


# ---------------------------------------------------------------------------
# 登记 / 更新
# ---------------------------------------------------------------------------

def upsert_source_asset(db, datasource_id: int, source_ref: str,
                        columns: list, descs: dict, description: str = "") -> int:
    """登记/更新 SOURCE 资产（同 连接+表 唯一），合并字段字典（已有说明不覆盖），返回 asset_id"""
    schema, table = _split_ref(source_ref)
    row = db.execute(
        "SELECT id FROM data_assets WHERE asset_type='SOURCE' AND datasource_id=? AND source_ref=?",
        (datasource_id, source_ref)).fetchone()
    if row:
        asset_id = row["id"]
        if description:
            db.execute("UPDATE data_assets SET description=?, updated_at=? WHERE id=?",
                       (description, _now(), asset_id))
    else:
        cur = db.execute(
            "INSERT INTO data_assets (asset_type, name, datasource_id, schema_name, source_ref, "
            "is_query, description, created_at, updated_at) "
            "VALUES ('SOURCE', ?, ?, ?, ?, 0, ?, ?, ?)",
            (table or source_ref, datasource_id, schema, source_ref, description or "", _now(), _now()))
        asset_id = cur.lastrowid
    merge_asset_columns(db, asset_id, [(c, "") for c in columns or []], descs or {})
    return asset_id


def upsert_model_asset(db, task_id: int, model: dict) -> int:
    """登记/更新 MODEL 资产（同 产出任务+模型 唯一），返回 asset_id。
    字段字典列名由运行/校验结果经 sync_asset_columns 补齐，说明人工维护"""
    key = model["model_key"]
    row = db.execute(
        "SELECT id FROM data_assets WHERE asset_type='MODEL' AND producer_task_id=? AND producer_model_key=?",
        (task_id, key)).fetchone()
    name = (model.get("name") or "").strip() or model["table_name"]
    if row:
        asset_id = row["id"]
        db.execute(
            "UPDATE data_assets SET name=?, datasource_id=?, schema_name=?, source_ref=?, "
            "description=?, updated_at=? WHERE id=?",
            (name, model["datasource_id"], model.get("schema_name") or "", model["table_name"],
             model.get("description") or "", _now(), asset_id))
    else:
        cur = db.execute(
            "INSERT INTO data_assets (asset_type, name, datasource_id, schema_name, source_ref, "
            "is_query, description, producer_task_id, producer_model_key, created_at, updated_at) "
            "VALUES ('MODEL', ?, ?, ?, ?, 0, ?, ?, ?, ?, ?)",
            (name, model["datasource_id"], model.get("schema_name") or "", model["table_name"],
             model.get("description") or "", task_id, key, _now(), _now()))
        asset_id = cur.lastrowid
    return asset_id


def merge_asset_columns(db, asset_id: int, cols: list, descs: dict):
    """合并字段字典：新列补登记（含类型），已有说明不覆盖（说明统一走资产页/覆盖层维护）"""
    existing = {r["column_name"]: r["id"] for r in db.execute(
        "SELECT id, column_name FROM data_asset_columns WHERE asset_id=?", (asset_id,))}
    for name, ty in cols:
        name = str(name).strip()
        if not name or name in existing:
            if name in existing and ty:
                db.execute("UPDATE data_asset_columns SET data_type=? WHERE id=? AND data_type=''",
                           (str(ty), existing[name]))
            continue
        cur = db.execute(
            "INSERT INTO data_asset_columns (asset_id, column_name, data_type, description) "
            "VALUES (?, ?, ?, ?)", (asset_id, name, str(ty or ""), (descs or {}).get(name, "")))
        existing[name] = cur.lastrowid
    # 字典中缺失说明的列，用调用方说明补空（不覆盖已有）
    for name, desc in (descs or {}).items():
        if name in existing and desc:
            db.execute("UPDATE data_asset_columns SET description=? WHERE id=? AND (description IS NULL OR description='')",
                       (desc, existing[name]))


def sync_asset_columns(db, asset_id: int, cols: list):
    """用运行/校验得到的真实输出列刷新字典列名与类型（说明保持不变）"""
    merge_asset_columns(db, asset_id, [(c[0], c[1] if len(c) > 1 else "") for c in cols], {})


def sync_model_columns(task_id: int, model_key: str, cols: list):
    """运行后刷新 MODEL 资产字典的列名/类型（独立连接，说明不动）"""
    db = get_db()
    try:
        row = db.execute(
            "SELECT id FROM data_assets WHERE asset_type='MODEL' AND producer_task_id=? AND producer_model_key=?",
            (task_id, model_key)).fetchone()
        if row:
            merge_asset_columns(db, row["id"], [(c[0], c[1] if len(c) > 1 else "") for c in cols], {})
        db.commit()
    finally:
        db.close()


def match_model_asset(db, datasource_id: int, source_ref: str):
    """输入引用的表是否是某任务模型的产出表（同连接 + 表名，schema 允许省略）→ asset_id 或 None"""
    schema, table = _split_ref(source_ref)
    rows = db.execute(
        "SELECT id, schema_name FROM data_assets WHERE asset_type='MODEL' AND datasource_id=? AND source_ref=?",
        (datasource_id, table)).fetchall()
    for r in rows:
        if not schema or not r["schema_name"] or schema == r["schema_name"]:
            return r["id"]
    return None


# ---------------------------------------------------------------------------
# 读取（说明合并）
# ---------------------------------------------------------------------------

def asset_columns(db, asset_id: int) -> dict:
    """资产字段字典 → {列名: 说明}"""
    return {r["column_name"]: (r["description"] or "") for r in db.execute(
        "SELECT column_name, description FROM data_asset_columns WHERE asset_id=?", (asset_id,))}


def merged_descs(db, asset_id, overrides: dict) -> dict:
    """合并说明：资产字典 + 任务覆盖（覆盖优先）"""
    out = dict(asset_columns(db, asset_id)) if asset_id else {}
    for k, v in (overrides or {}).items():
        if str(v or "").strip():
            out[k] = v
    return out


def resolve_source_asset(db, s: dict) -> dict:
    """transform_sources 行 → 资产信息（无资产返回空骨架）"""
    aid = s.get("asset_id")
    if not aid:
        return {"asset_id": None, "asset_type": "", "asset_name": "", "asset_descriptions": {}}
    row = db.execute("SELECT * FROM data_assets WHERE id=?", (aid,)).fetchone()
    if not row:
        return {"asset_id": aid, "asset_type": "", "asset_name": "", "asset_descriptions": {}}
    return {"asset_id": aid, "asset_type": row["asset_type"], "asset_name": row["name"],
            "asset_descriptions": asset_columns(db, aid)}


def unlink_and_delete_asset(db, asset_id: int) -> int:
    """删除资产 = 取消与转换任务的关联：
    字典说明回写到各引用输入的任务级说明（覆盖优先，不丢信息）→ 引用置空 → 删资产。
    返回解除的引用数。MODEL 资产删除后，产出任务下次保存时会重新登记"""
    refs = db.execute("SELECT * FROM transform_sources WHERE asset_id=?", (asset_id,)).fetchall()
    shared = asset_columns(db, asset_id)
    for s in refs:
        overrides = json.loads(s["column_descriptions"] or "{}")
        merged = {c: d for c, d in shared.items() if str(d or "").strip()}
        merged.update({c: d for c, d in overrides.items() if str(d or "").strip()})
        db.execute("UPDATE transform_sources SET asset_id=NULL, column_descriptions=? WHERE id=?",
                   (json.dumps(merged, ensure_ascii=False), s["id"]))
    db.execute("DELETE FROM data_asset_columns WHERE asset_id=?", (asset_id,))
    db.execute("DELETE FROM data_assets WHERE id=?", (asset_id,))
    return len(refs)


# ---------------------------------------------------------------------------
# 血缘
# ---------------------------------------------------------------------------

def _model_refs(sql_text: str, names: set) -> list:
    """模型 SQL 里 FROM/JOIN 引用到的已知对象（输入别名 / 上游模型 key），顺序稳定"""
    refs = []
    for m in re.finditer(r"\b(?:from|join)\s+([A-Za-z_]\w*)", str(sql_text or ""), re.I):
        n = m.group(1)
        if n in names and n not in refs:
            refs.append(n)
    return refs


def prereq_map(db) -> dict:
    """转换任务前置映射 {task_id: [{kind, task_id, name}]}——血缘/引用明细展示运行编排依赖"""
    out = {}
    for t in db.execute("SELECT id, name, prerequisites FROM transform_tasks").fetchall():
        plist = json.loads(t["prerequisites"] or "[]") if t["prerequisites"] else []
        rows = []
        for p in plist:
            pid = int(p.get("task_id") or 0)
            if p.get("kind") == "sync":
                r = db.execute("SELECT name FROM tasks WHERE id=?", (pid,)).fetchone()
                rows.append({"kind": "sync", "task_id": pid,
                             "name": (r["name"] if r else "") or f"同步任务#{pid}"})
            else:
                r = db.execute("SELECT name FROM transform_tasks WHERE id=?", (pid,)).fetchone()
                rows.append({"kind": "transform", "task_id": pid,
                             "name": (r["name"] if r else "") or f"转换任务#{pid}"})
        if rows:
            out[t["id"]] = rows
    return out


def lineage(db) -> dict:
    """数据血缘（表去重展示）：
    inputs  全部输入表（每张表只出现一次）：使用者（含输入说明）+ 是否资产(📚) + 是否模型产出
    outputs 全部模型产出表：产出方 + 模型间依赖（仅模型级，不展开输入）+ 被谁消费
    assets  资产清单（id/name/type/description 业务说明，悬停提示用）"""
    assets = {a["id"]: dict(a) for a in db.execute("SELECT * FROM data_assets")}
    tasks_meta = {t["id"]: t["name"] for t in db.execute("SELECT id, name FROM transform_tasks")}

    # 输出索引：(datasource_id, 表名) -> 产出信息
    out_index = {}
    outputs = []
    for m in db.execute("SELECT * FROM transform_models ORDER BY task_id, seq").fetchall():
        m = dict(m)
        model_keys = {x["model_key"] for x in db.execute(
            "SELECT model_key FROM transform_models WHERE task_id=?", (m["task_id"],))}
        refs_all = _model_refs(m["sql_text"], model_keys)
        item = {"task_id": m["task_id"], "task_name": tasks_meta.get(m["task_id"], ""),
                "model_key": m["model_key"], "name": m["name"] or "",
                "description": m.get("description") or "",
                "datasource_id": m["datasource_id"], "schema_name": m["schema_name"] or "",
                "table_name": m["table_name"], "model_refs": refs_all,
                "asset_id": next((aid for aid, a in assets.items()
                                  if a["asset_type"] == "MODEL" and a["producer_task_id"] == m["task_id"]
                                  and a["producer_model_key"] == m["model_key"]), None),
                "consumers": []}
        out_index[(m["datasource_id"], m["table_name"].lower())] = item
        outputs.append(item)

    # 输入表（去重：同 连接+表 只出现一次）
    inputs = {}
    for s in db.execute("SELECT * FROM transform_sources ORDER BY task_id, id").fetchall():
        s = dict(s)
        cols = json.loads(s.get("columns") or "[]")
        tname = s["source_ref"].split(".")[-1] if not s.get("is_query") else ""
        key = (s["datasource_id"], (tname or s["alias"]).lower()) if not s.get("is_query") \
            else (s["datasource_id"], f"__query__{s['alias']}")
        row = inputs.setdefault(key, {
            "datasource_id": s["datasource_id"],
            "table": tname or f"（查询）{s['alias']}",
            "source_ref": s["source_ref"],
            "is_query": bool(s.get("is_query")),
            "asset_id": s.get("asset_id"),
            "producer": None,
            "consumers": [],
        })
        row["consumers"].append({"task_id": s["task_id"],
                                 "task_name": tasks_meta.get(s["task_id"], ""),
                                 "alias": s["alias"], "cols": len(cols),
                                 "description": s.get("description") or "",
                                 "filter_sql": s.get("filter_sql") or ""})
        # 挂接产出关系（跨任务消费链）
        prod = out_index.get((s["datasource_id"], (tname or "").lower()))
        if prod:
            row["producer"] = {"task_id": prod["task_id"], "task_name": prod["task_name"],
                               "model_key": prod["model_key"]}
            if prod["task_id"] != s["task_id"]:   # 下游消费（不含自产自用）
                prod["consumers"].append({"task_id": s["task_id"],
                                          "task_name": tasks_meta.get(s["task_id"], ""),
                                          "alias": s["alias"]})

    return {"inputs": list(inputs.values()), "outputs": outputs,
            "prereqs": prereq_map(db),
            "sync_tasks": [{"id": t["id"], "name": t["name"],
                            "targets": [{"conn_id": t["target_id"], "table": x["dst_table"]}
                                        for x in db.execute(
                                            "SELECT dst_table FROM task_tables WHERE task_id=? AND enabled=1",
                                            (t["id"],)).fetchall()]}
                           for t in db.execute("SELECT id, name, target_id FROM tasks").fetchall()],
            "assets": [{"id": aid, "name": a["name"], "asset_type": a["asset_type"],
                        "description": a.get("description") or ""} for aid, a in assets.items()]}


# ---------------------------------------------------------------------------
# 一次性迁移（幂等）：现有配置自动登记资产
# ---------------------------------------------------------------------------

def migrate_assets():
    """启动幂等迁移：只登记模型产出表为 MODEL 资产（自动管理）。
    SOURCE 资产按「显式共享」原则不再自动登记——任务里「存为公共资产」才成为资产"""
    db = get_db()
    try:
        for m in db.execute("SELECT * FROM transform_models ORDER BY task_id, seq").fetchall():
            upsert_model_asset(db, m["task_id"], dict(m))
        db.commit()
    finally:
        db.close()
