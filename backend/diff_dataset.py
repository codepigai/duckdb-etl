"""公共 Data Diff —— 数据集引用与解析（P1）。

DatasetRef 描述比对的一侧输入，resolve 后注册为独立 DuckDB 会话内的临时视图：
    kind = table    已有连接的表（mysql / mssql / postgres / ducklake，支持过滤与投影）
    kind = sql      只读 SQL 结果集（mssql 走服务端 T-SQL 下推，其余在联邦层执行）
    kind = file     文件数据集（filesets 上传的 Excel/CSV，Parquet 存储）
    kind = snapshot DuckLake 指定版本（AT (VERSION => n) 时间旅行）

一致性语义（consistency，随运行固化到 diff_runs.consistency）：
    exact        文件（内容摘要）/ 快照（固定版本）——可复现
    best_effort  远端活表 / SQL（跨系统拿不到同一时点，记录抽取时间窗与水位锚点）
"""
import json
import os
import time
from datetime import datetime

from backend.models import get_db
from backend.engine import (
    render_env, attach_mssql_db, attach_ducklake, attach_file_dataset, lake_data_path,
    src_ref, split_src_name, src_relation, qid, qts, tsql_literal,
    non_uni_columns, gbk_decode_expr,
)

DATASET_KINDS = ["table", "sql", "file", "snapshot"]

# 比对默认规则（全部可在 rules_json 覆盖，随运行固化保存）
DEFAULT_RULES = {
    "float_abs_tol": 1e-9,        # 浮点绝对容差
    "float_rel_tol": 1e-6,        # 浮点相对容差
    "decimal_exact": True,        # Decimal 精确比较（不用浮点容差）
    "time_precision": "second",   # second | millisecond | exact
    "case_sensitive": True,       # 文本大小写敏感
    "trim_whitespace": False,     # 比较前修剪文本两头空白
    "null_equals_empty": False,   # NULL 与空串是否等价（默认不等价）
    "unicode_normalize": False,   # Unicode NFC 归一（默认关闭）
    "max_output_rows": 1_000_000,  # 明细行产物上限（超出标记 truncated）
    "group_limit": 10_000,        # 分组汇总最大组数（超出标记 truncated）
}


class DiffError(ValueError):
    """带错误码的比对错误（API 按码返回：duplicate_key / null_key / ...）"""

    def __init__(self, code: str, message: str, samples: list | None = None):
        super().__init__(message)
        self.code = code
        self.samples = samples or []


def validate_rules(rules: dict) -> dict:
    """合并默认规则并校验取值范围；扩展键（key_columns / column_map / metrics 等）原样透传"""
    out = dict(DEFAULT_RULES)
    out.update({k: v for k, v in (rules or {}).items()})
    if out["time_precision"] not in ("second", "millisecond", "exact"):
        raise DiffError("invalid_rules", f"time_precision 不合法: {out['time_precision']}")
    if out["float_abs_tol"] < 0 or out["float_rel_tol"] < 0:
        raise DiffError("invalid_rules", "浮点容差不能为负")
    out["max_output_rows"] = max(1, int(out["max_output_rows"]))
    out["group_limit"] = max(1, int(out["group_limit"]))
    return out


# ---------------------------------------------------------------------------
# 连接挂载（会话内幂等：同一连接左右两侧共用一个 catalog 别名）
# ---------------------------------------------------------------------------

def _attached(con) -> set:
    try:
        return {r[0] for r in con.execute("SELECT database_name FROM duckdb_databases()").fetchall()}
    except Exception:
        return set()


def attach_connection(con, conn_row, alias: str):
    """把连接挂到会话（幂等），返回 catalog 别名"""
    if alias in _attached(con):
        return alias
    dsn = render_env(conn_row["dsn"])
    t = conn_row["type"]
    if t == "mysql":
        con.execute("INSTALL mysql; LOAD mysql;")
        con.execute("SET mysql_tinyint1_as_boolean = false;")
        con.execute(f"ATTACH '{dsn}' AS {alias} (TYPE MYSQL, READ_ONLY);")
    elif t == "mssql":
        con.execute("INSTALL mssql FROM community; LOAD mssql;")
        from backend.engine import apply_mssql_settings
        apply_mssql_settings(con)
        attach_mssql_db(con, dsn, alias, read_only=True)
    elif t == "postgres":
        con.execute("INSTALL postgres; LOAD postgres;")
        con.execute(f"ATTACH '{dsn}' AS {alias} (TYPE POSTGRES, READ_ONLY);")
    elif t == "ducklake":
        attach_ducklake(con, dsn, lake_data_path(conn_row), alias, read_only=True)
    elif t == "file":
        attach_file_dataset(con, conn_row, alias, read_only=True)
    else:
        raise DiffError("unsupported_capability", f"不支持的连接类型: {t}")
    return alias


def _conn_row(conn_id: int):
    db = get_db()
    row = db.execute("SELECT * FROM connections WHERE id = ?", (conn_id,)).fetchone()
    db.close()
    if not row:
        raise DiffError("invalid_ref", f"连接不存在: #{conn_id}")
    return row


# ---------------------------------------------------------------------------
# DatasetRef 解析
# ---------------------------------------------------------------------------

def resolve_dataset(con, ref: dict, side_alias: str, logs: list | None = None) -> dict:
    """把 DatasetRef 解析并注册为会话内临时视图 side_alias（diff_left / diff_right）。
    返回 {relation, consistency, resolved_versions, columns, notes}"""
    logs = logs if logs is not None else []
    if not isinstance(ref, dict):
        raise DiffError("invalid_ref", "DatasetRef 必须是对象")
    kind = ref.get("kind")
    if kind not in DATASET_KINDS:
        raise DiffError("invalid_ref", f"kind 不支持: {kind}（可选 {DATASET_KINDS}）")
    proj = [str(c).strip() for c in (ref.get("projection") or [])]
    filt = str(ref.get("filter") or "").strip()
    notes = []
    resolved = {"kind": kind}

    if kind == "table":
        conn = _conn_row(int(ref["connection_id"]))
        db_alias = attach_connection(con, conn, f"ddb{ref['connection_id']}")
        src_t = str(ref.get("table") or "").strip()
        if not src_t:
            raise DiffError("invalid_ref", "table 不能为空")
        cols = proj
        where_extra = ""
        if conn["type"] == "mssql":
            # 先取列元数据：对象不存在时明确报错（跨库需三段名），避免拼出空投影 SQL
            from backend.engine import mssql_columns_meta
            _, ty_map = mssql_columns_meta(con, db_alias, src_t)
            if not ty_map:
                raise DiffError(
                    "invalid_ref",
                    f"表不存在或无法读取列: {src_t}（连接 #{ref['connection_id']} 默认库内未找到；"
                    f"跨库对象请用「库.schema.表」三段限定名，如 FSDBA1.dbo.表名）")
            if not cols:
                cols = list(ty_map.keys())
            # 过滤条件下推到服务端 T-SQL（src_relation），乱码列走字节模式
            base_rel = src_relation(con, conn, src_t, cols, filt, alias=db_alias,
                                    tbl_alias=f"{side_alias}_src")
            non_uni = non_uni_columns(con, src_t, cols, alias=db_alias)
        else:
            base_rel = src_ref(src_t, db_alias)
            where_extra = filt   # 联邦层过滤
            non_uni = []
        resolved["anchor"] = {"extracted_at": datetime.now().strftime("%Y-%m-%d %H:%M:%S")}
        consistency = "best_effort"
    elif kind == "sql":
        conn = _conn_row(int(ref["connection_id"]))
        db_alias = attach_connection(con, conn, f"ddb{ref['connection_id']}")
        sql = str(ref.get("sql") or "").strip().rstrip(";")
        if not sql:
            raise DiffError("invalid_ref", "sql 不能为空")
        if conn["type"] == "mssql":
            # mssql 查询走服务端 T-SQL 下推
            base_rel = f"mssql_scan('{db_alias}', '{tsql_literal(sql)}')"
        else:
            # mysql / postgres / ducklake / file：查询在联邦层以 DuckDB 方言执行
            base_rel = f"({sql})"
        where_extra = filt
        non_uni = []
        resolved["anchor"] = {"extracted_at": datetime.now().strftime("%Y-%m-%d %H:%M:%S")}
        consistency = "best_effort"
    elif kind == "file":
        fid = ref.get("file_id")
        db2 = get_db()
        row = db2.execute("SELECT * FROM file_datasets WHERE id = ?", (fid,)).fetchone()
        db2.close()
        if not row:
            raise DiffError("invalid_ref", f"文件数据集不存在: #{fid}")
        conn = _conn_row(int(row["conn_id"]))
        db_alias = attach_connection(con, conn, f"ddb{row['conn_id']}")
        tbl = row["table_name"]
        base_rel = f"{db_alias}.main.{qid(tbl)}"
        non_uni = []
        resolved["anchor"] = {"file_id": fid, "stored_name": row["stored_name"],
                              "row_count": row["row_count"]}
        consistency = "exact"   # 文件内容固定（Parquet 快照）
        notes.append(f"file #{fid} {row['original_name']}（{row['row_count']} 行）")
        where_extra = filt
    else:  # snapshot
        conn = _conn_row(int(ref["connection_id"]))
        if conn["type"] != "ducklake":
            raise DiffError("invalid_ref", "snapshot 仅支持 ducklake 连接")
        db_alias = attach_connection(con, conn, f"ddb{ref['connection_id']}")
        ver = ref.get("snapshot_version")
        if ver in (None, ""):
            ver = con.execute(
                f"SELECT COALESCE(MAX(snapshot_id), 0) FROM ducklake_snapshots('{db_alias}')").fetchone()[0]
            notes.append(f"未指定版本，取当前最新快照 v{ver}")
        ver = int(ver)
        _, sch, tbl = split_src_name(ref.get("table") or "")
        if not sch or not tbl:
            raise DiffError("invalid_ref", "snapshot 需要 schema.table 限定名")
        base_rel = f"{db_alias}.{qid(sch)}.{qid(tbl)} AT (VERSION => {ver})"
        non_uni = []
        resolved["resolved_version"] = ver
        consistency = "exact"
        resolved["anchor"] = {"snapshot_version": ver}
        where_extra = filt

    # 投影 + 过滤统一收口到临时视图，比较 SQL 只面向视图
    if proj:
        proj_sql = ", ".join(
            (gbk_decode_expr(c) if c in non_uni else qid(c)) for c in proj)
    elif non_uni:
        base_cols = [r[0] for r in con.execute(f"DESCRIBE SELECT * FROM {base_rel}").fetchall()]
        proj_sql = ", ".join(
            (gbk_decode_expr(c) if c in non_uni else qid(c)) for c in base_cols)
    else:
        proj_sql = "*"
    where_sql = f" WHERE {where_extra}" if where_extra else ""
    con.execute(f"CREATE OR REPLACE TEMP VIEW {side_alias} AS "
                f"SELECT {proj_sql} FROM {base_rel}{where_sql};")

    cols = [(r[0], str(r[1])) for r in con.execute(f"DESCRIBE SELECT * FROM {side_alias}").fetchall()]
    resolved.update({
        "relation": side_alias,
        "consistency": consistency,
        "resolved_versions": resolved.get("resolved_version"),
        "columns": [{"name": n, "type": t} for n, t in cols],
        "notes": notes,
    })
    return resolved


def summarize_consistency(left: dict, right: dict) -> str:
    """两侧一致性取弱者：任一侧 best_effort 则整体 best_effort"""
    if left.get("consistency") == "exact" and right.get("consistency") == "exact":
        return "exact"
    return "best_effort"
