"""公共 Data Diff —— 比较引擎（P1）。

比较语义（A=left 为基准、B=right 为比较目标）：
    仅 B 存在 = INSERT，仅 A = DELETE，同键非键字段变化 = UPDATE，全同 = SAME
    主键变化在净差异中表现为 DELETE+INSERT（FULL OUTER JOIN 天然成立）

规则（rules_json，随运行固化）：复合键按类型逐列关联（不拼字符串）、NULL 安全比较、
NULL 与空串不等价（可配）、浮点 abs/rel 双容差、Decimal 精确、时间精度截断、
大小写/空白/Unicode NFC 归一可配。无键仅开放结构/汇总/多重集比较，不伪造 UPDATE。

执行：每作业独立 DuckDB 会话（受控 temp_directory 落盘），明细流式写 Parquet
（禁止 fetchall 全量进内存）；哈希不用于最终相等判定。
"""
import csv
import hashlib
import json
import os
import shutil
import threading
import time
from datetime import datetime, date

import duckdb

from backend.models import get_db
from backend.diff_dataset import (
    DEFAULT_RULES, DiffError, validate_rules, resolve_dataset, summarize_consistency,
)

DIFF_ROOT = os.path.join("data", "diff")
RUNS_ROOT = os.path.join(DIFF_ROOT, "runs")
TMP_ROOT = os.path.join(DIFF_ROOT, "tmp")
DEFAULT_RESOURCES = {
    "threads": 2, "memory_limit": "4GB", "timeout_seconds": 1800,
    "max_temp_directory_size": "20GB",
}
DIFF_RETENTION_DAYS = 30
_MULTISET_NOTE = "无键模式：仅结构/汇总/多重集比较，不产出 INSERT/DELETE/UPDATE 行级分类"

# 运行中作业注册表（取消用）：run_id -> {"con": ..., "state": {...}}
_active: dict = {}
_active_lock = threading.Lock()


# ---------------------------------------------------------------------------
# 表达式构造
# ---------------------------------------------------------------------------

_TEXT_TYPES = ("VARCHAR", "CHAR", "TEXT", "STRING", "MSSQL_VARCHAR", "MSSQL_CHAR", "MSSQL_TEXT")


def _is_text(t: str) -> bool:
    return (t or "").upper().split("(")[0].strip() in _TEXT_TYPES


def _norm(col_sql: str, rules: dict, dtype: str = "VARCHAR") -> str:
    """文本归一化表达式（trim / lower / NFC）；非文本列原样返回"""
    if not _is_text(dtype):
        return col_sql
    e = col_sql
    if rules["trim_whitespace"]:
        e = f"trim({e})"
    if not rules["case_sensitive"]:
        e = f"lower({e})"
    if rules.get("unicode_normalize"):
        e = f"nfc_normalize({e})"
    return e


def _value_eq(l_sql: str, r_sql: str, ltype: str, rtype: str, rules: dict) -> str:
    """NULL 安全的等值表达式（含容差）。l_sql/r_sql 为已归一化的值表达式"""
    if rules["null_equals_empty"] and (_is_text(ltype) or not ltype):
        l_sql = f"NULLIF({l_sql}, '')"
        r_sql = f"NULLIF({r_sql}, '')"
    t = (ltype or "").upper()
    if t in ("FLOAT", "DOUBLE", "REAL") or (rtype or "").upper() in ("FLOAT", "DOUBLE", "REAL"):
        abs_tol = float(rules["float_abs_tol"])
        rel_tol = float(rules["float_rel_tol"])
        return (f"(CASE WHEN {l_sql} IS NULL OR {r_sql} IS NULL THEN {l_sql} IS NOT DISTINCT FROM {r_sql} "
                f"WHEN {l_sql} = {r_sql} THEN true "
                f"ELSE abs({l_sql} - {r_sql}) <= {abs_tol} "
                f"OR abs({l_sql} - {r_sql}) <= {rel_tol} * greatest(abs({l_sql}), abs({r_sql})) END)")
    if t.startswith(("TIMESTAMP", "DATETIME", "TIME")) and rules["time_precision"] != "exact":
        unit = "second" if rules["time_precision"] == "second" else "millisecond"
        return (f"(date_trunc('{unit}', {l_sql}) IS NOT DISTINCT FROM "
                f"date_trunc('{unit}', {r_sql}))")
    # Decimal 精确 / 其余类型：直接 NULL 安全比较
    return f"({l_sql} IS NOT DISTINCT FROM {r_sql})"


def _is_float(t: str) -> bool:
    return (t or "").upper() in ("FLOAT", "DOUBLE", "REAL")


# ---------------------------------------------------------------------------
# 校验（结构 + 键预检，不写产物）
# ---------------------------------------------------------------------------

def validate_diff(cfg: dict) -> dict:
    """深度校验：解析两侧 → Schema 兼容 → 键存在/唯一/非空预检（返回违规样本）"""
    rules = validate_rules(cfg.get("rules"))
    keys = [str(k) for k in (rules.get("key_columns") or cfg.get("key_columns") or [])]
    group_by = [str(g) for g in (cfg.get("group_by") or [])]
    os.makedirs(TMP_ROOT, exist_ok=True)
    temp_dir = os.path.join(TMP_ROOT, f"validate-{int(time.time() * 1000)}")
    from backend.transform_engine import new_session
    con = new_session(DEFAULT_RESOURCES, temp_dir)
    try:
        left = resolve_dataset(con, cfg["left_ref"], "diff_left")
        right = resolve_dataset(con, cfg["right_ref"], "diff_right")
        rep = _check_schema_keys(con, left, right, keys, group_by, rules, check_data=True)
        rep.update({"left": left, "right": right,
                    "consistency": summarize_consistency(left, right), "rules": rules})
        return rep
    finally:
        con.close()
        shutil.rmtree(temp_dir, ignore_errors=True)


def _check_schema_keys(con, left: dict, right: dict, keys: list, group_by: list,
                       rules: dict, check_data: bool = False) -> dict:
    lmap = {c["name"]: c["type"] for c in left["columns"]}
    rmap = {c["name"]: c["type"] for c in right["columns"]}
    lmap_l = {k.lower(): k for k in lmap}
    rmap_l = {k.lower(): k for k in rmap}
    warnings = []
    # 字段映射（左列名 -> 右列名）：大小写不敏感解析；未配映射按同名（忽略大小写）相交
    cmap_in = {str(k): str(v) for k, v in (rules.get("column_map") or {}).items()}
    cmap = {}
    if cmap_in:
        for k, v in cmap_in.items():
            lk, rk = lmap_l.get(k.lower()), rmap_l.get(v.lower())
            if not lk or not rk:
                raise DiffError("invalid_rules", f"字段映射列不存在: {k} -> {v}")
            cmap[lk] = rk
    else:
        for lk in lmap:
            rk = rmap_l.get(lk.lower())
            if rk:
                cmap[lk] = rk
    left_only = sorted(set(lmap) - set(cmap))
    right_only = sorted(set(rmap) - set(cmap.values()))
    type_mismatches = [{"column": k, "left": lmap[k], "right": rmap[v]}
                       for k, v in cmap.items() if lmap.get(k) and rmap.get(v)
                       and lmap[k].split("(")[0] != rmap[v].split("(")[0]]
    if type_mismatches:
        warnings.append(f"{len(type_mismatches)} 个映射字段类型不一致（按各自类型比较，注意语义）")

    # 键/分组列解析（大小写不敏感，回写实际列名）
    keys_res = []
    for k in keys:
        lk = lmap_l.get(str(k).lower())
        if not lk:
            raise DiffError("invalid_rules", f"键列在左侧不存在: {k}")
        rk = cmap.get(lk) or rmap_l.get(str(k).lower())
        if not rk:
            raise DiffError("invalid_rules", f"键列在右侧不存在: {k}（可配字段映射）")
        if lk not in cmap:
            cmap[lk] = rk
        keys_res.append(lk)
    keys = keys_res
    group_res = []
    for g in group_by:
        lg = lmap_l.get(str(g).lower())
        if not lg:
            raise DiffError("invalid_rules", f"分组列在左侧不存在: {g}")
        rg = cmap.get(lg) or rmap_l.get(str(g).lower())
        if not rg:
            raise DiffError("invalid_rules", f"分组列在右侧不存在: {g}")
        if lg not in cmap:
            cmap[lg] = rg
        group_res.append(lg)
    group_by = group_res

    mode = "row" if keys else "multiset"
    if not keys:
        warnings.append(_MULTISET_NOTE)

    key_check = {"duplicate": False, "null": False, "samples": []}
    if keys and check_data:
        for side, rel, key_names in (
                ("left", "diff_left", keys),
                ("right", "diff_right", [cmap.get(k, k) for k in keys])):
            kcols = ", ".join(f'"{c}"' for c in key_names)
            null_cond = " OR ".join(f'"{c}" IS NULL' for c in key_names)
            nulls = con.execute(
                f"SELECT COUNT(*) FROM {rel} WHERE {null_cond}").fetchone()[0]
            if nulls:
                key_check["null"] = True
                key_check["samples"] += [
                    {"side": side, "reason": "null_key", **dict(zip(keys, r))}
                    for r in con.execute(
                        f"SELECT {kcols} FROM {rel} WHERE {null_cond} LIMIT 5").fetchall()]
            dups = con.execute(
                f"SELECT COUNT(*) FROM (SELECT {kcols} FROM {rel} GROUP BY {kcols} "
                f"HAVING COUNT(*) > 1)").fetchone()[0]
            if dups:
                key_check["duplicate"] = True
                key_check["samples"] += [
                    {"side": side, "reason": "duplicate_key", **dict(zip(keys, r))}
                    for r in con.execute(
                        f"SELECT {kcols} FROM {rel} GROUP BY {kcols} HAVING COUNT(*) > 1 "
                        f"LIMIT 5").fetchall()]
        if key_check["null"] or key_check["duplicate"]:
            raise DiffError(
                "duplicate_key" if key_check["duplicate"] else "null_key",
                f"键预检不通过（重复键={key_check['duplicate']} 空键={key_check['null']}），"
                f"默认拒绝比较；样本见 samples", key_check["samples"])

    return {
        "mode": mode, "key_columns": keys, "group_by": group_by, "column_map": cmap,
        "schema_diff": {"left_only": left_only, "right_only": right_only,
                        "type_mismatches": type_mismatches},
        "key_check": key_check, "warnings": warnings,
    }


# ---------------------------------------------------------------------------
# 比较 SQL 构造
# ---------------------------------------------------------------------------

def _build_diff_sql(left_cols, right_cols, keys, cmap, rules, mode) -> dict:
    """生成明细 SELECT（change_type / changed_columns / 逐字段左右值）与字段差异聚合"""
    lmap = {c["name"]: c["type"] for c in left_cols}
    rmap = {c["name"]: c["type"] for c in right_cols}
    pairs = [(k, v) for k, v in cmap.items() if k not in keys]
    key_pairs = [(k, cmap.get(k, k)) for k in keys]

    if mode != "row":
        return {"select": None, "pairs": pairs, "key_pairs": key_pairs}

    on_sql = " AND ".join(
        f'l."{lk}" IS NOT DISTINCT FROM r."{rk}"' for lk, rk in key_pairs)
    join_sql = f"diff_left l FULL OUTER JOIN diff_right r ON {on_sql}"

    key_sel = ", ".join(
        f'COALESCE(l."{lk}", r."{rk}") AS "key_{lk}"' for lk, rk in key_pairs)
    diff_flags = []
    changed_cases = []
    for lk, rk in pairs:
        le = _norm(f'l."{lk}"', rules, lmap.get(lk, ""))
        re_ = _norm(f'r."{rk}"', rules, rmap.get(rk, ""))
        eq = _value_eq(le, re_, lmap.get(lk, ""), rmap.get(rk, ""), rules)
        diff_flags.append(f"(NOT {eq})")
        changed_cases.append(f"CASE WHEN NOT {eq} THEN '{lk}' END")
    any_diff = " OR ".join(f"({f})" for f in diff_flags) or "false"
    changed_sql = (f"array_to_string(list_filter([{', '.join(changed_cases)}], "
                   f"lambda x: x IS NOT NULL), ',')" if pairs else "''")

    val_sel = ", ".join(
        f'l."{lk}" AS "{lk}__l", r."{rk}" AS "{rk}__r"' for lk, rk in pairs)

    l_side_null = " AND ".join(f'l."{lk}" IS NULL' for lk, _ in key_pairs)
    r_side_null = " AND ".join(f'r."{rk}" IS NULL' for _, rk in key_pairs)
    change_sql = (f"CASE WHEN {l_side_null} THEN 'INSERT' "
                  f"WHEN {r_side_null} THEN 'DELETE' "
                  f"WHEN {any_diff} THEN 'UPDATE' ELSE 'SAME' END")
    select = f"""SELECT
        {change_sql} AS change_type,
        {key_sel},
        {changed_sql} AS changed_columns
        {(',' + val_sel) if val_sel else ''}
    FROM {join_sql}"""

    # 字段差异计数（仅匹配行）——与明细同一比较表达式，口径一致
    col_parts = []
    for lk, rk in pairs:
        eq = _value_eq(_norm(f'l."{lk}"', rules, lmap.get(lk, "")),
                       _norm(f'r."{rk}"', rules, rmap.get(rk, "")),
                       lmap.get(lk, ""), rmap.get(rk, ""), rules)
        col_parts.append(
            f'SUM(CASE WHEN l."{lk}" IS NOT NULL AND r."{rk}" IS NOT NULL '
            f'AND NOT {eq} THEN 1 ELSE 0 END) AS "{lk}"')
    col_diffs = ", ".join(col_parts)
    col_diff_sql = (f"SELECT {col_diffs} FROM {join_sql}" if pairs else None)
    return {"select": select, "col_diff_sql": col_diff_sql,
            "pairs": pairs, "key_pairs": key_pairs}


# ---------------------------------------------------------------------------
# 作业执行
# ---------------------------------------------------------------------------

def start_diff_run(cfg: dict, name: str = "", definition_id: int | None = None,
                   definition_revision: int = 0, trigger_by: str = "API") -> int:
    """登记运行并启动后台作业，返回 run_id"""
    rules = validate_rules(cfg.get("rules"))
    db = get_db()
    now_str = datetime.now().strftime("%Y-%m-%d %H:%M:%S")
    cur = db.execute(
        "INSERT INTO diff_runs (definition_id, definition_revision, name, left_ref_json, "
        "right_ref_json, rules_json, group_by_json, status, started_at) "
        "VALUES (?, ?, ?, ?, ?, ?, ?, 'RUNNING', ?)",
        (definition_id, definition_revision, name,
         json.dumps(cfg["left_ref"], ensure_ascii=False),
         json.dumps(cfg["right_ref"], ensure_ascii=False),
         json.dumps(rules, ensure_ascii=False),
         json.dumps(cfg.get("group_by") or [], ensure_ascii=False), now_str))
    run_id = cur.lastrowid
    db.commit()
    db.close()
    t = threading.Thread(target=_run_guarded, args=(run_id, cfg), daemon=True)
    t.start()
    return run_id


def _run_guarded(run_id: int, cfg: dict):
    state = {"reason": None}
    con_holder = {"con": None}
    with _active_lock:
        _active[run_id] = {"state": state, "con_holder": con_holder}
    try:
        result = _run_diff(run_id, cfg, state, con_holder)
        _finish(run_id, "SUCCESS", result)
    except DiffError as e:
        _finish(run_id, "FAILED", {"error_code": e.code, "samples": e.samples}, error=str(e))
    except Exception as e:
        reason = state.get("reason")
        status = {"TIMEOUT": "TIMEOUT", "CANCELLED": "CANCELLED"}.get(reason or "", "FAILED")
        _finish(run_id, status, {"error_code": reason or "error"}, error=str(e))
    finally:
        with _active_lock:
            _active.pop(run_id, None)


def _finish(run_id: int, status: str, summary: dict, error: str = ""):
    db = get_db()
    row = db.execute("SELECT started_at FROM diff_runs WHERE id = ?", (run_id,)).fetchone()
    try:
        dur = round((datetime.now() - datetime.strptime(row["started_at"], "%Y-%m-%d %H:%M:%S")).total_seconds(), 2)
    except Exception:
        dur = 0
    db.execute(
        "UPDATE diff_runs SET status = ?, summary_json = ?, error = ?, duration = ?, "
        "artifact_rows = ?, consistency = ?, finished_at = ? WHERE id = ?",
        (status, json.dumps(summary, ensure_ascii=False, default=str), error, dur,
         int(summary.get("artifact_rows") or 0), str(summary.get("consistency") or ""),
         datetime.now().strftime("%Y-%m-%d %H:%M:%S"), run_id))
    db.commit()
    db.close()


def cancel_diff_run(run_id: int) -> bool:
    with _active_lock:
        entry = _active.get(run_id)
    if not entry:
        return False
    entry["state"]["reason"] = "CANCELLED"
    try:
        entry["con_holder"]["con"].interrupt()
    except Exception:
        pass
    return True


def mark_interrupted():
    """启动清扫：进程重启遗留的 RUNNING 标记为 INTERRUPTED"""
    db = get_db()
    db.execute("UPDATE diff_runs SET status = 'INTERRUPTED', error = '服务重启，作业中断' "
               "WHERE status = 'RUNNING'")
    db.commit()
    db.close()


def _run_diff(run_id: int, cfg: dict, state: dict, con_holder: dict) -> dict:
    t0 = time.time()
    rules = validate_rules(cfg.get("rules"))
    keys = [str(k) for k in (rules.get("key_columns") or cfg.get("key_columns") or [])]
    group_by = [str(g) for g in (cfg.get("group_by") or [])]
    run_dir = os.path.join(RUNS_ROOT, str(run_id))
    temp_dir = os.path.join(TMP_ROOT, f"run-{run_id}")
    os.makedirs(run_dir, exist_ok=True)

    from backend.transform_engine import new_session, _start_watchdog
    con = new_session(DEFAULT_RESOURCES, temp_dir)
    con_holder["con"] = con
    _start_watchdog(lambda: con, state, DEFAULT_RESOURCES["timeout_seconds"])
    try:
        left = resolve_dataset(con, cfg["left_ref"], "diff_left")
        right = resolve_dataset(con, cfg["right_ref"], "diff_right")
        checks = _check_schema_keys(con, left, right, keys, group_by, rules, check_data=True)
        cmap = checks["column_map"]
        mode = checks["mode"]
        keys = checks["key_columns"]     # 大小写不敏感解析后的实际列名
        group_by = checks["group_by"]
        summary = {
            "mode": mode, "rules": rules,
            "consistency": summarize_consistency(left, right),
            "left": {k: left[k] for k in ("kind", "consistency", "anchor", "resolved_versions", "notes")},
            "right": {k: right[k] for k in ("kind", "consistency", "anchor", "resolved_versions", "notes")},
            "schema_diff": checks["schema_diff"], "warnings": checks["warnings"],
            "key_check": checks["key_check"],
        }

        built = _build_diff_sql(left["columns"], right["columns"], keys, cmap, rules, mode)
        rows_path = os.path.join(run_dir, "rows.parquet")

        if mode == "row":
            # 明细：流式写 Parquet（受控落盘，不 fetchall）
            con.execute(f"COPY ({built['select']}) TO '{rows_path}' (FORMAT PARQUET);")
            counts = dict(zip(
                ("delete", "insert", "same", "update"),
                [0, 0, 0, 0]))
            for ct, n in con.execute(
                    f"SELECT change_type, COUNT(*) FROM read_parquet('{rows_path}') "
                    f"GROUP BY change_type").fetchall():
                counts[ct.lower()] = n
            summary["counts"] = counts
            summary["artifact_rows"] = sum(counts.values())
            if built.get("col_diff_sql"):
                row = con.execute(built["col_diff_sql"]).fetchone()
                summary["column_diffs"] = {
                    p[0]: int(v or 0) for p, v in zip(built["pairs"], row)}
            # 行数上限截断标记
            if summary["artifact_rows"] > rules["max_output_rows"]:
                summary["truncated"] = True
                summary["warnings"].append(
                    f"明细行数 {summary['artifact_rows']} 超过 max_output_rows={rules['max_output_rows']}，"
                    f"导出与分页按上限截取")
            _register_artifact(run_id, "rows", rows_path, summary["artifact_rows"])
        else:
            summary["counts"] = {}
            if _MULTISET_NOTE not in summary["warnings"]:
                summary["warnings"].append(_MULTISET_NOTE)
            summary["artifact_rows"] = 0

        # 多重集/无键与有键都做分组汇总（摘要一致不证明明细一致）
        if group_by:
            summary["group_summary"] = _group_summary(
                con, group_by, cmap, keys, rules)
        summary["elapsed_seconds"] = round(time.time() - t0, 2)
        return summary
    finally:
        try:
            con.close()
        except Exception:
            pass
        shutil.rmtree(temp_dir, ignore_errors=True)


def _group_summary(con, group_by, cmap, keys, rules) -> dict:
    """分组汇总：COUNT + 数值列 SUM/MIN/MAX 两侧对照 + 容差内一致标记"""
    # 分组表达式：SELECT 侧带 AS 别名，GROUP BY 侧必须用裸表达式（GROUP BY 不允许别名）
    g_exprs = [f'COALESCE(l."{g}", r."{cmap.get(g, g)}")' for g in group_by]
    g_l = ", ".join(f'{e} AS "{g}"' for e, g in zip(g_exprs, group_by))
    g_by = ", ".join(g_exprs)
    on_sql = " AND ".join(f'l."{k}" IS NOT DISTINCT FROM r."{cmap.get(k, k)}"' for k in keys) \
        if keys else "false"
    # 数值列（映射对里取两侧都是数值的；排除分组列与键列）
    try:
        _ltypes = {r[0]: str(r[1]).upper().split("(")[0].strip()
                   for r in con.execute("DESCRIBE diff_left").fetchall()}
    except Exception:
        _ltypes = {}
    _NUMERIC = {"TINYINT", "SMALLINT", "INTEGER", "BIGINT", "HUGEINT", "UTINYINT", "USMALLINT",
                "UINTEGER", "UBIGINT", "UHUGEINT", "FLOAT", "REAL", "DOUBLE", "DECIMAL", "NUMERIC"}
    num_pairs = []
    for lk, rk in cmap.items():
        if lk in group_by or lk in keys:
            continue
        if _ltypes and _ltypes.get(lk) not in _NUMERIC:
            continue   # SUM/MIN/MAX 仅数值列；文本/时间列聚合会报类型错误
        num_pairs.append((lk, rk))
    metrics = []
    for lk, rk in num_pairs[:20]:   # 指标列上限 20，防列爆炸
        for fn in ("SUM", "MIN", "MAX"):
            # 两侧同名列必须带 l./r. 前缀（FULL OUTER JOIN 下裸列名歧义）
            metrics.append((f'{fn}(l."{lk}") AS "{fn}_{lk}_l"', f'{fn}(r."{rk}") AS "{fn}_{rk}_r"', lk, fn))
    sel = ", ".join([g_l] + [m[0] for m in metrics] + [m[1] for m in metrics])
    # 无键模式 on_sql="false"：FULL JOIN 永不配对 = 两侧按分组独立聚合对照；
    # 不能用 ON true（笛卡尔积会把一侧的行数翻倍、另一侧汇总退化成全局值）
    join = f"diff_left l FULL OUTER JOIN diff_right r ON {on_sql}"
    sql = f"SELECT {sel} FROM {join} GROUP BY {g_by} LIMIT {rules['group_limit'] + 1}"
    out_cols = [d[0] for d in con.execute(f"SELECT * FROM ({sql}) LIMIT 0").description]
    rows = con.execute(sql).fetchall()
    truncated = len(rows) > rules["group_limit"]
    rows = rows[: rules["group_limit"]]
    return {
        "columns": out_cols,
        "rows": [dict(zip(out_cols, [str(v) if isinstance(v, (datetime, date, bytes)) else v
                                     for v in r])) for r in rows],
        "truncated": truncated,
        "note": "摘要一致不证明明细一致（摘要比较仅作辅助核对）",
    }


def _register_artifact(run_id: int, kind: str, path: str, rows: int):
    checksum = ""
    try:
        h = hashlib.sha256()
        with open(path, "rb") as f:
            for chunk in iter(lambda: f.read(1 << 20), b""):
                h.update(chunk)
        checksum = h.hexdigest()
    except Exception:
        pass
    size = os.path.getsize(path) if os.path.exists(path) else 0
    expires = (datetime.now().timestamp() + DIFF_RETENTION_DAYS * 86400)
    db = get_db()
    db.execute(
        "INSERT INTO diff_artifacts (run_id, kind, path, checksum, rows, size, created_at, expires_at) "
        "VALUES (?, ?, ?, ?, ?, ?, ?, ?)",
        (run_id, kind, path, checksum, rows, size,
         datetime.now().strftime("%Y-%m-%d %H:%M:%S"),
         datetime.fromtimestamp(expires).strftime("%Y-%m-%d %H:%M:%S")))
    db.commit()
    db.close()


def purge_expired_artifacts():
    """过期产物回收（启动时与新运行完成后调用）"""
    db = get_db()
    rows = db.execute(
        "SELECT id, path FROM diff_artifacts WHERE expires_at IS NOT NULL AND expires_at < ?",
        (datetime.now().strftime("%Y-%m-%d %H:%M:%S"),)).fetchall()
    for r in rows:
        try:
            if os.path.abspath(r["path"]).startswith(os.path.abspath(DIFF_ROOT)):
                if os.path.isfile(r["path"]):
                    os.remove(r["path"])
                d = os.path.dirname(r["path"])
                if os.path.isdir(d) and not os.listdir(d):
                    os.rmdir(d)
        except Exception:
            pass
        db.execute("DELETE FROM diff_artifacts WHERE id = ?", (r["id"],))
    db.commit()
    db.close()
    return len(rows)


# ---------------------------------------------------------------------------
# 结果读取（分页 / 导出）
# ---------------------------------------------------------------------------

def _run_row(run_id: int):
    db = get_db()
    row = db.execute("SELECT * FROM diff_runs WHERE id = ?", (run_id,)).fetchone()
    db.close()
    return row


def rows_page(run_id: int, change_type: str = "", offset: int = 0, limit: int = 100):
    """明细行分页（稳定排序：change_type + 键序），不 fetchall"""
    db = get_db()
    art = db.execute(
        "SELECT path FROM diff_artifacts WHERE run_id = ? AND kind = 'rows'",
        (run_id,)).fetchone()
    db.close()
    if not art or not os.path.exists(art["path"]):
        return {"rows": [], "columns": [], "total": 0}
    con = duckdb.connect()
    try:
        where = f"WHERE change_type = '{change_type}'" if change_type else ""
        total = con.execute(
            f"SELECT COUNT(*) FROM read_parquet('{art['path']}') {where}").fetchone()[0]
        desc = con.execute(
            f"SELECT * FROM read_parquet('{art['path']}') LIMIT 0").description
        columns = [d[0] for d in desc]
        key_cols = [c for c in columns if c.startswith("key_")]
        order = ", ".join(f'"{c}"' for c in (["change_type"] + key_cols)) or "1"
        rows = con.execute(
            f"SELECT * FROM read_parquet('{art['path']}') {where} "
            f"ORDER BY {order} LIMIT {int(limit)} OFFSET {int(offset)}").fetchall()
        return {"rows": [_jsonable(r) for r in rows], "columns": columns, "total": total}
    finally:
        con.close()


def export_rows(run_id: int, fmt: str = "csv", change_type: str = "") -> str:
    """流式导出到临时文件，返回文件路径。CSV 文本列防公式注入（=+-@ 前缀 '）"""
    page = rows_page(run_id, change_type, 0, 1)
    if not page["columns"]:
        raise DiffError("not_found", "该运行没有明细行产物")
    db = get_db()
    art = db.execute("SELECT path FROM diff_artifacts WHERE run_id = ? AND kind = 'rows'",
                     (run_id,)).fetchone()
    db.close()
    out_dir = os.path.join(RUNS_ROOT, str(run_id))
    os.makedirs(out_dir, exist_ok=True)
    suffix = f"_{change_type}" if change_type else ""
    out_path = os.path.join(out_dir, f"export{suffix}.{fmt}")
    con = duckdb.connect()
    try:
        where = f"WHERE change_type = '{change_type}'" if change_type else ""
        key_cols = [c for c in page["columns"] if c.startswith("key_")]
        order = ", ".join(f'"{c}"' for c in (["change_type"] + key_cols)) or "1"
        cur = con.execute(
            f"SELECT * FROM read_parquet('{art['path']}') {where} ORDER BY {order}")
        cols = [d[0] for d in cur.description]
        with open(out_path, "w", newline="", encoding="utf-8-sig" if fmt == "csv" else "utf-8") as f:
            if fmt == "csv":
                w = csv.writer(f)
                w.writerow(cols)
                while True:
                    batch = cur.fetchmany(1000)
                    if not batch:
                        break
                    for r in batch:
                        w.writerow([_csv_safe(v) for v in r])
            else:
                f.write("[")
                first = True
                while True:
                    batch = cur.fetchmany(1000)
                    if not batch:
                        break
                    for r in batch:
                        if not first:
                            f.write(",")
                        f.write(json.dumps(dict(zip(cols, _jsonable(r))), ensure_ascii=False,
                                           default=str))
                        first = False
                f.write("]")
    finally:
        con.close()
    return out_path


def _csv_safe(v):
    """CSV 防公式注入：文本值以 = + - @ 开头的加前导单引号"""
    if isinstance(v, str) and v[:1] in ("=", "+", "-", "@"):
        return "'" + v
    return v


def _jsonable(r):
    return [x.isoformat(sep=" ") if isinstance(x, (datetime, date)) else
            (x.hex() if isinstance(x, bytes) else x) for x in r]
