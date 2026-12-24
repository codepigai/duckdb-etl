"""DuckDB SQL Transform 执行引擎（多模型版）。

任务模型（dbt models 式）：一个任务 = 一个建模项目
    输入注册（多数据源别名 + 人工字段说明）
    → 多个「模型」按序执行（模型 SQL 可多语句，最后一句 SELECT 为输出）
    → 每个模型写入自己的目标表（APPEND / OVERWRITE / UPSERT）
    → 下游模型可引用上游模型（SQL 里 FROM model_key，内存结果复用）

设计要点（与同步引擎 engine.py 的关系）：
- 复用 engine.py 的 ATTACH / mssql_scan 字节通道 / GBK 乱码还原（mojibake_blob_expr）
- GBK 解码在【输入注册处】完成（Python UDF，字节语义与服务端 TRY_CONVERT 等价，已实测），
  模型 SQL 全程干净文本
- 语句切分用 duckdb 引擎解析（extract_statements），不做分号字符串拆分
- SQL 安全：语句白名单 + 危险函数黑名单 + 会话 enable_external_access=false；
  目标库在会话初始化时挂载，白名单保证模型 SQL 无法绕过发布器写库
"""
import os
import re
import json
import time
import codecs
import shutil
import threading
import duckdb
from datetime import datetime
from backend.models import get_db, perf_record
from backend import assets as bassets
from backend.engine import (
    render_env,
    attach_mssql_db,
    apply_mssql_settings,
    attach_ducklake,
    attach_file_dataset,
    lake_data_path,
    mssql_columns_meta,
    split_src_name,
    norm_ident,
    qid,
    qname,
    qts,
    tsql_literal,
    src_relation,
    non_uni_columns,
    gbk_decode_expr,
    ducklake_native_casts,
    table_exists,
    _is_non_unicode,
    run_task as run_sync_task,
)

# ---------------------------------------------------------------------------
# 常量与工具
# ---------------------------------------------------------------------------

VALID_ALIAS = re.compile(r"^[A-Za-z_][A-Za-z0-9_]{0,62}$")

# duckdb 中断异常（超时/取消看门狗触发）
InterruptException = getattr(duckdb, "InterruptException", Exception)

RESERVED_ALIASES = {"dst", "src", "temp", "main", "memory", "pg_catalog",
                    "information_schema", "sqlite", "system"}
SIZE_PATTERN = re.compile(r"^\d+(\.\d+)?\s*(B|KB|MB|GB|TB)$", re.I)

# 步骤 SQL 危险语句（黑名单兜底）：DDL/DCL/会话控制/扩展管理
_FORBIDDEN_STMTS = {"attach", "detach", "copy", "install", "load", "export",
                    "import", "pragma", "call", "set", "reset", "force", "update_extension"}
# 模型 SQL 语句白名单（主防线）：只允许查询与临时表/视图计算，
# 模型 SQL 无法绕过发布器写外部库——目标库写入只能走发布器（staging + 事务）
_ALLOWED_STMT_PREFIXES = (
    "select", "with", "from", "values", "table", "pivot", "unpivot",
    "explain", "describe", "summarize",
)
_ALLOWED_CREATE_PREFIXES = (
    "create temp ", "create temporary ",
    "create or replace temp ", "create or replace temporary ",
)
# 危险表函数 / 文件函数：绕过输入注册直接访问外部数据（含在源库执行任意 T-SQL 的 mssql_scan）
_FORBIDDEN_FUNCS = re.compile(
    r"\b(mssql_scan|mysql_scan|mysql_query|postgres_scan|postgres_query|sqlite_scan|sqlite_query|"
    r"duckdb_queries|read_csv|read_csv_auto|read_parquet|parquet_scan|read_json|read_json_auto|"
    r"read_ndjson|read_ndjson_auto|read_text|read_blob|glob|sniff_csv|delta_scan|iceberg_scan|"
    r"iceberg_snapshots|httpfs)\s*\(", re.I)

DEFAULT_RESOURCES = {
    "threads": 4,
    "memory_limit": "4GB",
    "timeout_seconds": 1800,
    "max_temp_directory_size": "50GB",
}


def _log(logs: list, msg: str, level: str = "INFO"):
    logs.append(f"[{datetime.now().strftime('%H:%M:%S')}] {level}  {msg}")


def _strip_sql_literals(sql: str) -> str:
    """去掉注释与字符串字面量，仅用于安全扫描（不做执行解析）"""
    out, i, n = [], 0, len(sql)
    while i < n:
        c = sql[i]
        if c == "-" and sql[i:i + 2] == "--":
            j = sql.find("\n", i)
            i = n if j < 0 else j
        elif c == "/" and sql[i:i + 2] == "/*":
            j = sql.find("*/", i + 2)
            i = n if j < 0 else j + 2
        elif c == "'":
            j = i + 1
            while j < n:
                if sql[j] == "'":
                    if j + 1 < n and sql[j + 1] == "'":
                        j += 2
                        continue
                    break
                j += 1
            out.append("''")
            i = j + 1
        else:
            out.append(c)
            i += 1
    return "".join(out)


def check_sql_safety(sql: str, context: str = "SQL"):
    """SQL 安全校验：语句白名单（查询/临时表/视图）+ 危险函数黑名单。
    这不是完整沙箱（真正的隔离需独立 Worker），是纵深防御的第一层：
    目标库写入只能走发布器，模型 SQL 无法绕过写外部库"""
    stripped = _strip_sql_literals(sql)
    for stmt in stripped.split(";"):
        s = stmt.strip()
        if not s:
            continue
        low = " ".join(s.lower().split())
        first = low.split(None, 1)[0] if low else ""
        if first in _FORBIDDEN_STMTS:
            raise ValueError(
                f"{context} 含禁止的语句 `{first.upper()}`：禁止外部文件/扩展管理/会话控制语句")
        ok = (low.startswith(_ALLOWED_STMT_PREFIXES)
              or any(low.startswith(p) for p in _ALLOWED_CREATE_PREFIXES))
        if not ok:
            raise ValueError(
                f"{context} 的语句 `{first.upper()}` 不允许：SQL 只允许 SELECT / WITH / "
                f"CREATE TEMP TABLE|VIEW 等计算语句；目标库写入由发布器统一完成")
    m = _FORBIDDEN_FUNCS.search(stripped)
    if m:
        raise ValueError(
            f"{context} 含禁止的函数 `{m.group(1)}(`：禁止绕过输入注册直接访问外部数据/文件；"
            f"请通过输入别名/模型名引用数据")


def gbk_decode(blob_val):
    """DuckDB Python UDF：乱码还原后的原始字节 → GBK 文本，非法字节优雅降级 NULL。
    语义与同步引擎服务端 TRY_CONVERT(NVARCHAR, CAST(b AS VARCHAR)) 字节等价（已实测）"""
    if blob_val is None:
        return None
    try:
        return codecs.decode(bytes(blob_val), "gbk")
    except Exception:
        return None


_PLACEHOLDER_TYPE = re.compile(
    r"^(VARCHAR|TEXT|STRING|CHAR\(\d+\)|INTEGER|INT|BIGINT|SMALLINT|TINYINT|HUGEINT"
    r"|DOUBLE|FLOAT|REAL|DECIMAL\(\d+(,\d+)?\)|NUMERIC\(\d+(,\d+)?\)"
    r"|TIMESTAMP|DATETIME|DATE|TIME|BOOLEAN|BOOL)$", re.I)


def parse_placeholder_columns(text: str) -> list:
    """占位列定义解析（可选输入建空表用）：'year VARCHAR, month VARCHAR' → [(列名, 类型)]。
    类型限标量（空表要参与聚合/比较，复杂类型拒绝）"""
    out = []
    for name, ty in re.findall(r"([A-Za-z_][A-Za-z0-9_]*)\s+([A-Za-z]+(?:\(\d+(?:\s*,\s*\d+)?\))?)",
                              text or ""):
        t = re.sub(r"\s+", "", ty).upper()
        if not _PLACEHOLDER_TYPE.match(t):
            raise ValueError(f"占位列定义的类型 `{ty}` 不支持（仅标量类型，如 VARCHAR / BIGINT / DOUBLE / TIMESTAMP）")
        out.append((norm_ident(name), t))
    return out


def register_gbk_udf(con):
    """注册 gbk_decode UDF（幂等：同会话多表重复注册时先移除旧定义）"""
    try:
        con.create_function("gbk_decode", gbk_decode, ["BLOB"], "VARCHAR", null_handling="SPECIAL")
    except Exception:
        try:
            con.remove_function("gbk_decode")
        except Exception:
            pass
        con.create_function("gbk_decode", gbk_decode, ["BLOB"], "VARCHAR", null_handling="SPECIAL")


# ---------------------------------------------------------------------------
# 配置加载 / 校验
# ---------------------------------------------------------------------------

def load_task_config(task_id: int) -> dict:
    """读取任务完整配置（运行时冻结为快照）。结构：{task, sources, models}"""
    db = get_db()
    try:
        task = db.execute("SELECT * FROM transform_tasks WHERE id = ?", (task_id,)).fetchone()
        if not task:
            raise ValueError(f"转换任务 ID={task_id} 不存在")
        sources = [dict(r) for r in db.execute(
            "SELECT * FROM transform_sources WHERE task_id = ? ORDER BY id", (task_id,)).fetchall()]
        models = [dict(r) for r in db.execute(
            "SELECT * FROM transform_models WHERE task_id = ? ORDER BY seq, id", (task_id,)).fetchall()]
        return {
            "task": {**dict(task),
                     "resources": json.loads(task["resources"] or "{}"),
                     "prerequisites": json.loads(task["prerequisites"] or "[]") if task["prerequisites"] else []},
            "sources": sources,
            "models": models,
        }
    finally:
        db.close()


def _validate_resources(res: dict) -> dict:
    out = dict(DEFAULT_RESOURCES)
    res = res or {}
    if not isinstance(res, dict):
        raise ValueError("resources 必须是对象")
    for k in ("threads", "timeout_seconds"):
        if res.get(k) not in (None, ""):
            try:
                out[k] = int(res[k])
            except (TypeError, ValueError):
                raise ValueError(f"resources.{k} 必须是整数")
    if not (1 <= out["threads"] <= 64):
        raise ValueError("resources.threads 取值范围 1-64")
    if not (10 <= out["timeout_seconds"] <= 86400):
        raise ValueError("resources.timeout_seconds 取值范围 10-86400 秒")
    for k in ("memory_limit", "max_temp_directory_size"):
        if res.get(k):
            if not SIZE_PATTERN.match(str(res[k]).strip()):
                raise ValueError(f"resources.{k} 格式不正确（示例：4GB / 512MB）")
            out[k] = str(res[k]).strip()
    return out


def validate_config(cfg: dict):
    """结构校验（不触碰数据）：输入、模型、资源。cfg = {task, sources, models}"""
    task = cfg["task"]
    sources, models = cfg["sources"], cfg["models"]

    if not str(task.get("name", "")).strip():
        raise ValueError("任务名称不能为空")

    # 输入
    if not sources:
        raise ValueError("至少配置一个输入源")
    aliases = set()
    for s in sources:
        alias = str(s.get("alias", "")).strip()
        if not VALID_ALIAS.match(alias):
            raise ValueError(f"输入别名 `{alias}` 不合法（字母/数字/下划线，字母开头）")
        if alias.lower() in RESERVED_ALIASES:
            raise ValueError(f"输入别名 `{alias}` 是保留名称，请换一个")
        if alias.lower() in aliases:
            raise ValueError(f"输入别名 `{alias}` 重复")
        aliases.add(alias.lower())
        if not str(s.get("source_ref", "")).strip():
            raise ValueError(f"输入 `{alias}` 的源表/查询不能为空")
        if s.get("read_mode", "materialize") not in ("scan", "materialize"):
            raise ValueError(f"输入 `{alias}` 的 read_mode 只支持 scan / materialize")
        if s.get("is_query") and str(s.get("filter_sql", "")).strip():
            raise ValueError(f"输入 `{alias}` 是查询模式，过滤条件请写进查询 SQL")
        for f in ("columns", "decode_columns", "column_descriptions"):
            try:
                json.loads(s.get(f) or ("{}" if f == "column_descriptions" else "[]"))
            except json.JSONDecodeError:
                raise ValueError(f"输入 `{alias}` 的 {f} 必须是 JSON")
        if s.get("allow_missing"):
            if s.get("is_query"):
                raise ValueError(f"输入 `{alias}` 的「可选（表不存在建空表）」仅支持表模式")
            if not parse_placeholder_columns(s.get("placeholder_columns") or ""):
                raise ValueError(
                    f"输入 `{alias}` 启用了「可选（表不存在建空表）」，必须配置占位列定义"
                    f"（如 year VARCHAR, month VARCHAR）")

    # 模型
    if not models:
        raise ValueError("至少配置一个数据模型")
    keys = set()
    for m in models:
        key = str(m.get("model_key", "")).strip()
        if not VALID_ALIAS.match(key):
            raise ValueError(f"模型 ID `{key}` 不合法（字母/数字/下划线，字母开头）")
        if key.lower() in keys:
            raise ValueError(f"模型 ID `{key}` 重复")
        keys.add(key.lower())
        if key.lower() in aliases:
            raise ValueError(f"模型 ID `{key}` 与输入别名冲突")
        if not str(m.get("sql_text", "")).strip():
            raise ValueError(f"模型 `{key}` 的 SQL 不能为空")
        check_sql_safety(m["sql_text"], f"模型 `{key}`")
        if not str(m.get("table_name", "")).strip():
            raise ValueError(f"模型 `{key}` 的目标表名不能为空")
        mode = m.get("write_mode", "OVERWRITE")
        if mode not in ("APPEND", "OVERWRITE", "UPSERT"):
            raise ValueError(f"模型 `{key}` 的 write_mode 只支持 APPEND / OVERWRITE / UPSERT")
        if mode == "UPSERT":
            try:
                key_cols = json.loads(m.get("key_columns") or "[]")
            except json.JSONDecodeError:
                raise ValueError(f"模型 `{key}` 的 key_columns 必须是 JSON 数组")
            if not key_cols:
                raise ValueError(f"模型 `{key}` 是 UPSERT 模式，必须配置唯一键 key_columns")
        # 附加发布目标（主目标之后发布，如最终库）：校验规则与主目标一致
        try:
            extra_targets = json.loads(m.get("extra_targets") or "[]")
        except json.JSONDecodeError:
            raise ValueError(f"模型 `{key}` 的 extra_targets 必须是 JSON 数组")
        if not isinstance(extra_targets, list):
            raise ValueError(f"模型 `{key}` 的 extra_targets 必须是数组")
        for ti, tgt in enumerate(extra_targets):
            tname = f"模型 `{key}` 附加目标#{ti + 1}"
            if not isinstance(tgt, dict) or not int(tgt.get("datasource_id") or 0):
                raise ValueError(f"{tname} 缺少目标连接 datasource_id")
            if not str(tgt.get("table_name", "")).strip():
                raise ValueError(f"{tname} 的目标表名不能为空")
            tmode = tgt.get("write_mode", "OVERWRITE")
            if tmode not in ("APPEND", "OVERWRITE", "UPSERT"):
                raise ValueError(f"{tname} 的 write_mode 只支持 APPEND / OVERWRITE / UPSERT")
            if tmode == "UPSERT":
                try:
                    tk = json.loads(tgt.get("key_columns") or "[]") if isinstance(tgt.get("key_columns"), str) else (tgt.get("key_columns") or [])
                except json.JSONDecodeError:
                    raise ValueError(f"{tname} 的 key_columns 必须是 JSON 数组")
                if not tk:
                    raise ValueError(f"{tname} 是 UPSERT 模式，必须配置唯一键 key_columns")

    # 前置任务（执行时先跑的关联同步/转换任务）
    prereqs = task.get("prerequisites") or []
    if not isinstance(prereqs, list):
        raise ValueError("prerequisites 必须是数组")
    for p in prereqs:
        if not isinstance(p, dict) or p.get("kind") not in ("sync", "transform"):
            raise ValueError("前置任务条目必须是 {kind: 'sync'|'transform', ...}")
        if not int(p.get("task_id") or 0):
            raise ValueError("前置任务条目缺少 task_id")
        if p["kind"] == "transform" and int(p["task_id"]) == int(task.get("id") or 0):
            raise ValueError("前置任务不能包含自身")

    # 输入上游关联（血缘声明，不参与执行）
    for s in sources:
        uk = str(s.get("upstream_kind") or "")
        if uk not in ("", "sync", "transform"):
            raise ValueError(f"输入 `{s.get('alias')}` 的 upstream_kind 只支持 '' / sync / transform")
        if uk:
            try:
                uref = json.loads(s.get("upstream_ref") or "{}")
            except json.JSONDecodeError:
                raise ValueError(f"输入 `{s.get('alias')}` 的 upstream_ref 必须是 JSON")
            if not int(uref.get("task_id") or 0):
                raise ValueError(f"输入 `{s.get('alias')}` 的上游关联缺少 task_id")

    _validate_resources(task.get("resources") or {})


# ---------------------------------------------------------------------------
# 会话 / 挂载
# ---------------------------------------------------------------------------

def _attach_source(con, conn_row, alias: str):
    """挂载源库（只读）：复用同步引擎的连接方式"""
    dsn = render_env(conn_row["dsn"])
    t = conn_row["type"]
    if t == "mysql":
        con.execute("INSTALL mysql; LOAD mysql;")
        con.execute("SET mysql_tinyint1_as_boolean = false;")
        con.execute(f"ATTACH '{dsn}' AS {alias} (TYPE MYSQL, READ_ONLY);")
    elif t == "mssql":
        con.execute("INSTALL mssql FROM community; LOAD mssql;")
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
        raise ValueError(f"不支持的源库类型: {t}")


def _attach_target(con, conn_row, alias: str):
    dsn = render_env(conn_row["dsn"])
    t = conn_row["type"]
    if t == "mssql":
        con.execute("INSTALL mssql FROM community; LOAD mssql;")
        apply_mssql_settings(con)
        attach_mssql_db(con, dsn, alias)
    elif t == "postgres":
        con.execute("INSTALL postgres; LOAD postgres;")
        con.execute(f"ATTACH '{dsn}' AS {alias} (TYPE POSTGRES);")
    elif t == "ducklake":
        attach_ducklake(con, dsn, lake_data_path(conn_row), alias)
    else:
        raise ValueError(f"不支持的目标库类型: {t}（模型输出仅支持 mssql / postgres / ducklake）")


def _default_schema(conn_row) -> str:
    s = render_env(conn_row["schema_name"]) if conn_row["schema_name"] else ""
    if s:
        return s
    if conn_row["type"] == "mssql":
        return "dbo"
    return "main" if conn_row["type"] == "ducklake" else "public"


def resolve_conn(conn_id: int) -> dict:
    db = get_db()
    try:
        row = db.execute("SELECT * FROM connections WHERE id = ?", (conn_id,)).fetchone()
        if not row:
            raise ValueError(f"引用的连接 ID={conn_id} 不存在")
        return dict(row)
    finally:
        db.close()


def new_session(resources: dict, temp_dir: str) -> duckdb.DuckDBPyConnection:
    """独立 DuckDB 会话 + 资源预算（threads/memory_limit/temp_directory）"""
    con = duckdb.connect()
    con.execute(f"SET threads = {int(resources['threads'])};")
    con.execute(f"SET memory_limit = '{resources['memory_limit']}';")
    os.makedirs(temp_dir, exist_ok=True)
    con.execute(f"SET temp_directory = '{temp_dir}';")
    con.execute(f"SET max_temp_directory_size = '{resources['max_temp_directory_size']}';")
    register_gbk_udf(con)
    return con


# ---------------------------------------------------------------------------
# 输入注册
# ---------------------------------------------------------------------------

def _desc_types(con, rel: str) -> list:
    """(列名, DuckDB 类型) 列表"""
    return [(r[0], r[1]) for r in con.execute(f"DESCRIBE SELECT * FROM {rel}").fetchall()]


def _register_one(con, s: dict, conn_row, alias_db: str, logs: list, precheck: bool = False,
                  perf_ctx: dict | None = None):
    """把单个输入注册为 DuckDB 可查询对象（别名 -> 视图 / 临时表）。
    precheck=True：注册为空数据视图（LIMIT 0，不拉源数据），仅供校验时语法/绑定检查"""
    alias = s["alias"]
    ctype = conn_row["type"]
    is_query = bool(s["is_query"])
    cols = [norm_ident(c) for c in json.loads(s.get("columns") or "[]")]
    decode_cols = [norm_ident(c) for c in json.loads(s.get("decode_columns") or "[]")]
    filter_sql = str(s.get("filter_sql") or "").strip()
    read_mode = s.get("read_mode") or "materialize"

    if ctype == "mssql":
        if is_query:
            # 源查询走 T-SQL（mssql_scan），类型识别用 DESCRIBE 启发式：
            # MSSQL_NVARCHAR/NCHAR 干净返回；其余字符列按乱码列处理（字节模式可逆）
            rel = f"mssql_scan('{alias_db}', '{tsql_literal(s['source_ref'])}') AS {qid(alias)}"
            desc = _desc_types(con, rel)
            all_cols = [c for c, _ in desc]
            if not decode_cols:
                decode_cols = [c for c, t in desc if _is_non_unicode(t)]
        else:
            # 表模式：INFORMATION_SCHEMA 精确识别非 Unicode 列（与同步引擎一致）
            if not cols:
                _, ty_map = mssql_columns_meta(con, alias_db, s["source_ref"])
                cols = list(ty_map.keys())
            if not cols:
                # 表不存在（或无列）：交给上层「可选输入」/清晰报错路径处理，
                # 绝不拼出 SELECT FROM 空投影 SQL（会报误导性的语法错误）
                raise ValueError(f"source_missing: 源表 `{s['source_ref']}` 不存在")
            rel = src_relation(con, conn_row, s["source_ref"], cols, filter_sql,
                               alias=alias_db, tbl_alias=alias)
            all_cols = cols
            if not decode_cols:
                decode_cols = non_uni_columns(con, s["source_ref"], cols, alias=alias_db)
        if not cols:
            cols = all_cols
    else:
        # mysql / postgres：联邦查询（过滤条件由 DuckDB 下推）
        if is_query:
            # 源查询在联邦层以 DuckDB 方言执行（scanner 不透传原生方言）
            rel = f"({s['source_ref']}) AS {qid(alias)}"
        else:
            from backend.engine import src_ref
            ref = f"{src_ref(s['source_ref'], alias_db)} AS {qid(alias)}"
            rel = f"{ref} WHERE {filter_sql}" if filter_sql else ref
        if not cols and decode_cols:
            desc = _desc_types(con, rel)
            cols = [c for c, _ in desc]
        all_cols = cols

    missing = [c for c in decode_cols if all_cols and c not in all_cols]
    if missing:
        raise ValueError(f"输入 `{alias}` 的 decode_columns 含不存在的列: {missing}")

    proj = []
    for c in (cols or []):
        if c in decode_cols:
            proj.append(gbk_decode_expr(c))
        else:
            proj.append(qid(c))
    proj_sql = ", ".join(proj) if proj else "*"

    obj = qid(alias)
    # ducklake 数据文件 / file 数据集（read_parquet 视图）在沙箱会话（禁外部访问）不可读，需本地物化
    remote_file = ctype in ("ducklake", "file")

    def _perf(rows, dur, detail=""):
        if perf_ctx:
            perf_record(perf_ctx.get("run_id"), "TRANSFORM", perf_ctx.get("task_id"), "EXTRACT",
                        "input_extract", db_type=conn_row["type"], conn_id=s["datasource_id"],
                        object_name=alias, rows_count=rows, duration=dur, detail=detail)

    if precheck:
        # 远程文件类源注册为空数据临时表（校验阶段之后会话禁外部访问，视图回读数据文件会失败）
        if remote_file:
            con.execute(f"CREATE OR REPLACE TEMP TABLE {obj} AS SELECT {proj_sql} FROM {rel} LIMIT 0;")
        else:
            con.execute(f"CREATE OR REPLACE TEMP VIEW {obj} AS SELECT {proj_sql} FROM {rel} LIMIT 0;")
        _log(logs, f"输入 `{alias}` 校验注册完成（空数据，不拉源数据）")
        return
    if decode_cols or remote_file or read_mode == "materialize":
        if read_mode == "scan" and (decode_cols or remote_file):
            reason = ("含 GBK 解码列（解码需一次性落地）" if decode_cols
                      else f"为 {ctype} 源（沙箱会话无法扫描远端数据文件）")
            _log(logs, f"输入 `{alias}` {reason}，自动改为本地物化", "WARN")
        t0 = time.time()
        con.execute(f"CREATE OR REPLACE TEMP TABLE {obj} AS SELECT {proj_sql} FROM {rel};")
        n = con.execute(f"SELECT COUNT(*) FROM {obj};").fetchone()[0]
        _log(logs, f"输入 `{alias}` 已本地物化（{conn_row['name']}）| {n} 行")
        _perf(n, time.time() - t0, "materialize" + ("+gbk_decode" if decode_cols else ""))
    else:
        # TEMP VIEW：会话级对象，不受 search_path 影响（普通 VIEW 会建到 search_path 首位库）
        t0 = time.time()
        con.execute(f"CREATE OR REPLACE TEMP VIEW {obj} AS SELECT {proj_sql} FROM {rel};")
        _log(logs, f"输入 `{alias}` 已注册为远程扫描视图（{conn_row['name']}）")
        _perf(0, time.time() - t0, "scan")


def _register_placeholder(con, s: dict, logs: list):
    """可选输入：源表不存在时按占位列定义注册空临时表（如增量模型自引用 {{this}} 首跑）。
    空表要参与聚合/比较，列类型由 placeholder_columns 显式声明"""
    cols_def = parse_placeholder_columns(s.get("placeholder_columns") or "")
    if not cols_def:
        raise ValueError(
            f"输入 `{s['alias']}` 源表不存在，且未配置占位列定义（placeholder_columns），无法建空表占位")
    proj = ", ".join(f"CAST(NULL AS {t}) AS {qid(n)}" for n, t in cols_def)
    con.execute(f"CREATE OR REPLACE TEMP TABLE {qid(s['alias'])} AS SELECT {proj} WHERE 1 = 0;")
    _log(logs, f"输入 `{s['alias']}` 源表不存在，已按占位列定义注册空表（可选输入，首跑等价全量）", "WARN")


def register_inputs(con, cfg: dict, logs: list, precheck: bool = False, perf_ctx: dict | None = None):
    """注册全部输入：每个数据源 ATTACH 一次（别名 cdb{datasource_id}），逐个别名注册。
    两阶段：先完成全部 ATTACH 并设置 search_path（查询模式表名解析需要），再注册对象。
    precheck=True 时全部注册为空数据视图（深度校验用，不拉源数据）"""
    db = get_db()
    try:
        attached = {}
        for s in cfg["sources"]:
            did = s["datasource_id"]
            if did not in attached:
                conn_row = db.execute("SELECT * FROM connections WHERE id = ?", (did,)).fetchone()
                if not conn_row:
                    raise ValueError(f"输入 `{s['alias']}` 引用的连接 ID={did} 不存在")
                if not conn_row["enabled"]:
                    raise ValueError(f"输入 `{s['alias']}` 引用的连接 `{conn_row['name']}` 已禁用")
                conn_row = dict(conn_row)
                alias_db = f"cdb{did}"
                _attach_source(con, conn_row, alias_db)
                _log(logs, f"源库挂载成功: {conn_row['name']} -> {alias_db}（只读）")
                attached[did] = (conn_row, alias_db)

        # 名称解析：mysql/postgres 查询模式的 SQL 在联邦层执行，
        # 设置 search_path 后未限定表名（如 workflows）可直接引用
        schemas = []
        for conn_row, alias_db in attached.values():
            if conn_row["type"] in ("mysql", "postgres"):
                rows = con.execute(
                    "SELECT DISTINCT schema_name FROM duckdb_schemas() WHERE database_name = ? "
                    "AND schema_name NOT IN ('information_schema', 'pg_catalog')", (alias_db,)).fetchall()
                schemas += [f"{alias_db}.{r[0]}" for r in rows]
        if schemas:
            # 注意：search_path 多值必须以无空格逗号分隔（带空格会被解析为整体名称）
            con.execute(f"SET search_path = '{','.join(schemas)}';")

        for s in cfg["sources"]:
            conn_row, alias_db = attached[s["datasource_id"]]
            try:
                _register_one(con, s, conn_row, alias_db, logs, precheck=precheck, perf_ctx=perf_ctx)
            except Exception as e:
                msg = str(e)
                low = msg.lower()
                # 可选输入（如增量模型自引用 {{this}}）：源表不存在时按占位列定义建空表
                missing = msg.startswith("source_missing") or any(
                    k in low for k in ("does not exist", "invalid object name", "not found"))
                if s.get("allow_missing") and missing:
                    _register_placeholder(con, s, logs)
                    continue
                if missing:
                    raise ValueError(
                        f"输入 `{s['alias']}` 的源表 `{s['source_ref']}` 不存在。"
                        f"若是增量模型自引用输出表（首跑时表还没建），请在输入卡片开启「可选输入」并配置"
                        f"占位列定义（如 `update_time TIMESTAMP`）；否则请确认表名 / 库名是否正确") from e
                hint = ""
                if "referenced table" in low:
                    hint = (f"：过滤条件/查询里引用了未定义的表别名，"
                            f"请改用裸列名或输入别名 `{s['alias']}` 限定（如 {s['alias']}.列名）")
                raise ValueError(f"输入 `{s['alias']}` 注册失败{hint}，原始错误: {msg}") from e
    finally:
        db.close()


# ---------------------------------------------------------------------------
# 模型执行 / 结果校验
# ---------------------------------------------------------------------------

class TransformCancelled(Exception):
    pass


# ---------------------------------------------------------------------------
# 前置任务编排（执行转换前先跑关联的同步 / 转换任务）
# ---------------------------------------------------------------------------

def _extra_targets(m: dict) -> list:
    """模型附加发布目标（cfg 里 extra_targets 为 JSON 字符串，容错已解析的列表）"""
    v = m.get("extra_targets")
    if not v:
        return []
    if isinstance(v, str):
        try:
            return json.loads(v) or []
        except json.JSONDecodeError:
            return []
    return list(v)


def _target_ref(t: dict) -> str:
    """发布目标标识（步骤明细区分主/附加目标）"""
    return f"{t.get('schema_name') or ''}.{t.get('table_name') or ''}".strip(".")


def _run_prerequisites(task_id: int, prereqs: list, logs: list, model_runs: list, stack: list):
    """前置任务编排：按配置顺序执行关联的同步/转换任务，fail-fast（任一失败本次转换不开始）。
    转换前置递归执行其自身前置（环检测 + 深度上限 5）；同步前置可指定表（table_id）。
    stack = 调用链上的祖先任务 ID（含自身），用于防环。"""
    chain = list(stack) + [task_id]
    if len(chain) > 5:
        raise ValueError(f"前置任务依赖层级过深（上限 5 层）: {' → '.join('#%d' % t for t in chain)}")
    for i, p in enumerate(prereqs):
        kind, pid = str(p.get("kind") or ""), int(p.get("task_id") or 0)
        if pid in chain:
            raise ValueError(f"前置任务存在循环依赖: {' → '.join('#%d' % t for t in chain + [pid])}")
        # 显示名带真实任务名（运行明细可识别）
        _db = get_db()
        try:
            if kind == "sync":
                r = _db.execute("SELECT name FROM tasks WHERE id = ?", (pid,)).fetchone()
                nm = (r["name"] if r else "") or f"同步任务#{pid}"
                label = (f"前置#{i + 1} {nm}（同步#{pid}"
                         + (f"·表#{p['table_id']}" if p.get("table_id") else "") + "）")
            else:
                r = _db.execute("SELECT name FROM transform_tasks WHERE id = ?", (pid,)).fetchone()
                nm = (r["name"] if r else "") or f"转换任务#{pid}"
                label = f"前置#{i + 1} {nm}（转换#{pid}）"
        finally:
            _db.close()
        _log(logs, f"开始执行 {label}")
        t0 = time.time()
        try:
            if kind == "sync":
                res = run_sync_task(pid, trigger_by="PREREQ", table_id=p.get("table_id") or None)
                st = res.get("status", "FAILED")
                rows = res.get("total_rows", 0)
                err = "" if st == "SUCCESS" else f"同步结果 {st}（详见同步任务 #{pid} 运行历史）"
            else:
                res = run_transform(pid, trigger_by="PREREQ", _stack=chain)
                st = res.get("status", "FAILED")
                rows = res.get("rows_written", 0)
                err = "" if st == "SUCCESS" else (res.get("error") or f"转换结果 {st}")
            if st != "SUCCESS":
                raise RuntimeError(err or st)
            dur = round(time.time() - t0, 2)
            model_runs.append({"step_key": f"__prereq_{i + 1}", "name": label, "status": "SUCCESS",
                               "row_count": rows, "duration": dur, "error_msg": "",
                               "phase": "PREREQ", "seq": 0})
            _log(logs, f"{label} 执行成功：{rows} 行 / {dur}s")
        except Exception as e:
            dur = round(time.time() - t0, 2)
            model_runs.append({"step_key": f"__prereq_{i + 1}", "name": label, "status": "FAILED",
                               "row_count": 0, "duration": dur, "error_msg": str(e),
                               "phase": "PREREQ", "seq": 0})
            raise ValueError(f"{label} 执行失败（fail-fast，本次模型计算未开始）: {e}") from e


def classify_sql_error(e: Exception, key: str) -> ValueError:
    """把 SQL 执行错误归类成可读信息（语法 / 引用 / 类型 / 执行），
    保留引擎原始错误（含 LINE 行号）"""
    msg = str(e)
    low = msg.lower()
    if "parser error" in low:
        kind = "语法错误"
    elif "binder error" in low or "catalog error" in low:
        kind = "引用错误（列/函数/表不存在或不匹配）"
    elif "conversion" in low or "invalid input" in low or "type mismatch" in low:
        kind = "类型/转换错误"
    else:
        kind = "执行错误"
    return ValueError(f"模型 `{key}` {kind}: {msg}")


def _check_stop(state: dict):
    if state.get("reason"):
        raise TransformCancelled(state["reason"])


def _exec_stmt(con, sql: str, state: dict, key: str, logs: list):
    """执行单条语句（中断归类 + 错误分类）"""
    try:
        con.execute(sql)
    except Exception as e:
        if state.get("reason") or isinstance(e, InterruptException):
            raise TransformCancelled(state.get("reason") or "CANCELLED")
        _log(logs, f"模型 `{key}` 执行失败: {e}", "ERROR")
        raise classify_sql_error(e, key)


def execute_model(con, model: dict, out_table: str, logs: list,
                  state: dict, model_runs: list, perf_ctx: dict | None = None) -> tuple:
    """执行一个模型：duckdb 引擎解析语句，前置语句逐条执行，最后一句 SELECT 落 out_table。
    返回 (结果列 [(name, type)], 行数)。模型间引用：上游模型已注册为同名 TEMP VIEW。
    perf_ctx 非空时逐语句记录 COMPUTE 阶段耗时（多步 SQL 每步耗时）"""
    key, name = model["model_key"], model.get("name") or ""

    def _perf(rows, dur, detail=""):
        if perf_ctx:
            perf_record(perf_ctx.get("run_id"), "TRANSFORM", perf_ctx.get("task_id"), "COMPUTE",
                        "sql_stmt", db_type="duckdb", object_name=key,
                        rows_count=rows, duration=dur, detail=detail)

    def _stmt_summary(query, idx, total):
        s = " ".join(str(query).split())
        return f"{idx}/{total}: " + (s[:70] + ("…" if len(s) > 70 else ""))
    check_sql_safety(model["sql_text"], f"模型 `{key}`")
    t0 = time.time()
    try:
        stmts = duckdb.extract_statements(str(model["sql_text"]).strip())
    except Exception as e:
        dur = round(time.time() - t0, 2)
        model_runs.append({"step_key": key, "name": name, "status": "FAILED",
                           "row_count": 0, "duration": dur, "error_msg": str(e)})
        raise classify_sql_error(e, key)
    if not stmts:
        raise ValueError(f"模型 `{key}` SQL 为空")

    last = stmts[-1]
    if last.type != duckdb.StatementType.SELECT:
        dur = round(time.time() - t0, 2)
        model_runs.append({"step_key": key, "name": name, "status": "FAILED",
                           "row_count": 0, "duration": dur,
                           "error_msg": f"最后一条语句不是 SELECT（{last.type}）"})
        raise ValueError(
            f"模型 `{key}` 的最后一条语句必须是返回结果集的 SELECT（模型输出 = 最后一句）；"
            f"建表/清洗等过程写成前置语句（CREATE TEMP TABLE ...）")

    try:
        n_stmts = len(stmts)
        for si, st in enumerate(stmts[:-1], 1):
            _check_stop(state)
            t0 = time.time()
            _exec_stmt(con, st.query, state, key, logs)
            _perf(0, time.time() - t0, _stmt_summary(st.query, si, n_stmts))
        _check_stop(state)
        t0 = time.time()
        _exec_stmt(
            con,
            f"CREATE OR REPLACE TEMP TABLE {out_table} AS "
            # 收尾括号单独一行：若模型 SQL 以 -- 行注释结尾，直接拼接会被注释吞掉
            # （外层子查询括号不闭合 → Parser Error），换行后任何尾注释都不影响
            f"SELECT * FROM (\n{last.query.rstrip().rstrip(';')}\n) AS __model_wrap;",
            state, key, logs)
        last_dur = time.time() - t0
    except TransformCancelled:
        dur = round(time.time() - t0, 2)
        model_runs.append({"step_key": key, "name": name, "status": "FAILED",
                           "row_count": 0, "duration": dur,
                           "error_msg": f"执行被中断（{state.get('reason') or 'CANCELLED'}）"})
        raise

    cols = _desc_types(con, out_table)
    rows = con.execute(f"SELECT COUNT(*) FROM {out_table};").fetchone()[0]
    _perf(rows, last_dur, _stmt_summary(last.query, len(stmts), len(stmts)) + "（模型输出）")
    dur = round(time.time() - t0, 2)
    model_runs.append({"step_key": key, "name": name, "status": "SUCCESS",
                       "row_count": rows, "duration": dur, "error_msg": ""})
    _log(logs, f"模型 `{key}`{f'（{name}）' if name else ''} 计算完成 | {rows} 行 ({dur}s)")
    return cols, rows


def check_result_schema(key: str, cols: list, logs: list | None = None):
    """结果字段校验：列名非空不重复、类型可映射（复杂类型明确拒绝，禁止静默截断）。
    TIMESTAMPTZ 不阻断但告警：落库 datetimeoffset 按 UTC 存储，显示会差时区"""
    if not cols:
        raise ValueError(f"模型 `{key}` 没有输出列")
    seen = set()
    for name, ty in cols:
        if not str(name).strip():
            raise ValueError(f"模型 `{key}` 输出列名不能为空")
        low = name.lower()
        if low in seen:
            raise ValueError(f"模型 `{key}` 输出列名重复（不区分大小写）: {name}")
        seen.add(low)
        base = str(ty).upper().split("(")[0].strip()
        if base in ("LIST", "STRUCT", "MAP", "UNION", "ARRAY", "ENUM") or "[" in str(ty):
            raise ValueError(
                f"模型 `{key}` 输出列 `{name}` 类型 {ty} 不支持写入目标库（复杂类型），请展平为标量")
        if logs is not None and "TIME ZONE" in str(ty).upper():
            _log(logs, f"模型 `{key}` 输出列 `{name}` 为 TIMESTAMPTZ：落库 datetimeoffset 会按 UTC 存储，"
                       f"显示会差时区；要本地时间请写 CAST(now() AS TIMESTAMP)", "WARN")


def check_upsert_result(con, result_table: str, key: str, key_columns: list):
    """UPSERT 校验：键值非空且唯一（空键/重复键明确报错）"""
    pk_str = ", ".join(qid(k) for k in key_columns)
    null_cond = " OR ".join(f"{qid(k)} IS NULL" for k in key_columns)
    nulls = con.execute(
        f"SELECT COUNT(*) FROM {result_table} WHERE {null_cond};").fetchone()[0]
    if nulls:
        raise ValueError(f"模型 `{key}` UPSERT 唯一键含 NULL 值（{nulls} 行），请过滤或补齐")
    dups = con.execute(
        f"SELECT COUNT(*) FROM (SELECT {pk_str} FROM {result_table} "
        f"GROUP BY {pk_str} HAVING COUNT(*) > 1);").fetchone()[0]
    if dups:
        raise ValueError(f"模型 `{key}` UPSERT 唯一键存在重复值（{dups} 组），结果不唯一无法更新")


def register_model_view(con, model_key: str, out_table: str):
    """模型结果注册为同名 TEMP VIEW，供下游模型引用（内存复用，不重复读库）"""
    con.execute(f"CREATE OR REPLACE TEMP VIEW {qid(model_key)} AS SELECT * FROM {out_table};")


# ---------------------------------------------------------------------------
# 发布（staging + 目标库事务）
# ---------------------------------------------------------------------------

def publish(con, result_table: str, model: dict, conn_row: dict, dst_alias: str,
            logs: list, sync_ts: str, pub_state: dict) -> int:
    """模型输出发布：staging 暂存 → 校验 → 事务发布。返回写入行数。
    pub_state 由调用方传入并回填 {"state": COMMITTED|ABORTED|COMMIT_UNKNOWN|""}"""
    key = model["model_key"]
    result_cols = _desc_types(con, result_table)
    col_names = [c for c, _ in result_cols]
    rows = con.execute(f"SELECT COUNT(*) FROM {result_table};").fetchone()[0]

    mode = model["write_mode"]
    key_columns = [norm_ident(k) for k in json.loads(model.get("key_columns") or "[]")]
    with_audit = bool(model.get("with_audit", 1))
    allow_empty = bool(model.get("allow_empty", 0))

    # 发布前校验（全部在本地结果集上完成，失败不触碰目标库）
    check_result_schema(key, result_cols, logs)
    if mode == "OVERWRITE" and rows == 0 and not allow_empty:
        raise ValueError(f"模型 `{key}` 空结果默认阻止全量覆盖：确认无误后开启 allow_empty 显式授权")
    if mode == "UPSERT":
        col_lows = {c.lower() for c in col_names}
        missing_keys = [k for k in key_columns if k.lower() not in col_lows]
        if missing_keys:
            raise ValueError(f"模型 `{key}` UPSERT 唯一键不在输出列中: {missing_keys}")
        check_upsert_result(con, result_table, key, key_columns)

    if rows == 0 and mode in ("APPEND", "UPSERT"):
        _log(logs, f"模型 `{key}` 结果为空，{mode} 模式无数据可发布，跳过写入", "WARN")
        pub_state["state"] = ""
        return 0

    dst_schema = model.get("schema_name") or _default_schema(conn_row)
    dst_schema = render_env(dst_schema)
    dst_t = norm_ident(model["table_name"])
    full_dst = f"{dst_schema}.{dst_t}"
    dst_ref = qname(dst_alias, dst_schema, dst_t)
    stg_name = f"stg_tr_{dst_t}"
    is_lake = conn_row.get("type") == "ducklake"
    if is_lake:
        # ducklake 目标：staging 用会话临时表，不往湖仓写中转表（避免污染目录/多余快照）
        stg_ref = qid(f"__stg_pub_{dst_t}")
    else:
        stg_ref = qname(dst_alias, dst_schema, stg_name)

    exists = table_exists(con, dst_ref)
    # 目标表已存在时对齐既有结构：旧表无审计列则降级为不带审计写入（不改旧表结构）；
    # 输出列必须都存在于目标表（结构不符提前报清晰错误，不碰目标库）
    do_ct, do_ut = with_audit, with_audit
    if exists:
        try:
            existing_cols = [c for c, _ in _desc_types(con, dst_ref)]
        except Exception:
            existing_cols = []
        if existing_cols:
            lows = {c.lower() for c in existing_cols}
            missing = [c for c in col_names if c.lower() not in lows]
            if missing:
                raise ValueError(
                    f"模型 `{key}` 输出列 {missing} 在目标表 {full_dst} 中不存在"
                    f"（目标表现有列: {existing_cols}），请在模型 SQL 中别名对齐或调整目标表")
            do_ct = do_ct and "duckengine_createtime" in lows
            do_ut = do_ut and "duckengine_updatetime" in lows
            if with_audit and not (do_ct and do_ut):
                _log(logs, f"[PUBLISH] 目标表 {full_dst} 无审计列（duckengine_createtime/updatetime），"
                           f"按原表结构写入、不修改旧表（仅新建表带审计列）", "WARN")

    ct_col, ut_col = qid("duckengine_createtime"), qid("duckengine_updatetime")
    # ducklake 目标：MSSQL_ 包装类型列 CAST 归一（包装类型 ducklake 不识别）
    cast_map = ducklake_native_casts(con, result_table) if is_lake else {}

    def _qcol(c):
        return f"CAST({qid(c)} AS {cast_map[c]}) AS {qid(c)}" if c in cast_map else qid(c)

    cols_str = ", ".join(_qcol(c) for c in col_names)
    audit_cols = ([ct_col] if do_ct else []) + ([ut_col] if do_ut else [])
    cols_with_audit = f"{cols_str}, {', '.join(audit_cols)}" if audit_cols else cols_str
    audit_sel = ([f"TIMESTAMP '{sync_ts}' AS {ct_col}"] if do_ct else []) + \
                ([f"TIMESTAMP '{sync_ts}' AS {ut_col}"] if do_ut else [])
    select_with_audit = f"{cols_str}, {', '.join(audit_sel)}" if audit_sel else cols_str

    publication = pub_state
    publication["state"] = "ABORTED"
    try:
        if not exists:
            # 首次输出：建表 + 写入（目标库类型映射由 DuckDB 扩展处理）
            if is_lake:
                con.execute(f"CREATE SCHEMA IF NOT EXISTS {qname(dst_alias, dst_schema)};")
            con.execute(f"CREATE TABLE {dst_ref} AS SELECT {select_with_audit} FROM {result_table};")
            publication["state"] = "COMMITTED"
            _log(logs, f"[PUBLISH] 建表 {full_dst} 并写入 {rows} 行")
            return rows

        # staging 暂存（先落目标库，校验通过后事务发布；提交失败可从 staging 恢复；
        # ducklake 目标用会话临时表暂存，ACID 事务保证原子提交）
        if is_lake:
            con.execute(f"CREATE OR REPLACE TEMP TABLE {stg_ref} AS SELECT {select_with_audit} FROM {result_table};")
        else:
            con.execute(f"DROP TABLE IF EXISTS {stg_ref};")
            con.execute(f"CREATE TABLE {stg_ref} AS SELECT {select_with_audit} FROM {result_table};")
        _log(logs, f"[PUBLISH] staging 表 {stg_name} 暂存 {rows} 行")

        phase = "publish"
        try:
            if mode == "APPEND":
                con.execute("BEGIN TRANSACTION;")
                con.execute(f"INSERT INTO {dst_ref} ({cols_with_audit}) "
                            f"SELECT {cols_with_audit} FROM {stg_ref};")
                phase = "commit"
                con.execute("COMMIT;")

            elif mode == "OVERWRITE":
                con.execute("BEGIN TRANSACTION;")
                con.execute(f"DELETE FROM {dst_ref};")
                con.execute(f"INSERT INTO {dst_ref} ({cols_with_audit}) "
                            f"SELECT {cols_with_audit} FROM {stg_ref};")
                phase = "commit"
                con.execute("COMMIT;")

            else:  # UPSERT：仅更新输入中出现的键，不自动清除源端已消失的分组
                pk_str = ", ".join(qid(k) for k in key_columns)
                join_cond = " AND ".join(f"t.{qid(k)} = s.{qid(k)}" for k in key_columns)
                if do_ct:
                    # 老记录保留原 createtime（与同步引擎 Upsert 语义一致；目标表有该列才走）
                    join_be = " AND ".join(f"b.{qid(k)} = e.{qid(k)}" for k in key_columns)
                    b_cols = ", ".join(
                        (f"CAST(b.{qid(c)} AS {cast_map[c]}) AS {qid(c)}" if c in cast_map
                         else f"b.{qid(c)}") for c in col_names)
                    con.execute(
                        f"CREATE OR REPLACE TEMP TABLE __existing_ct AS "
                        f"SELECT {pk_str}, {ct_col} FROM {dst_ref} AS t "
                        f"WHERE EXISTS (SELECT 1 FROM {stg_ref} AS s WHERE {join_cond});")
                    extra_sel = f"COALESCE(e.{ct_col}, TIMESTAMP '{sync_ts}') AS {ct_col}" + \
                                (f", TIMESTAMP '{sync_ts}' AS {ut_col}" if do_ut else "")
                    con.execute(
                        f"CREATE OR REPLACE TEMP TABLE __delta_final AS "
                        f"SELECT {b_cols}, {extra_sel} "
                        f"FROM {result_table} AS b LEFT JOIN __existing_ct AS e ON {join_be};")
                    insert_from = "__delta_final"
                    insert_sel = cols_with_audit
                else:
                    # 无 createtime 列（旧表降级）：staging 列已与目标结构对齐，直接合并
                    insert_from = stg_ref
                    insert_sel = cols_with_audit
                con.execute("BEGIN TRANSACTION;")
                con.execute(f"DELETE FROM {dst_ref} AS t WHERE EXISTS (SELECT 1 FROM {stg_ref} AS s WHERE {join_cond});")
                con.execute(f"INSERT INTO {dst_ref} ({cols_with_audit}) SELECT {insert_sel} FROM {insert_from};")
                phase = "commit"
                con.execute("COMMIT;")

            publication["state"] = "COMMITTED"
            _log(logs, f"[PUBLISH] 模型 `{key}` {mode} 发布完成 {full_dst} | {rows} 行")
            return rows

        except Exception:
            if phase == "commit":
                # COMMIT 执行中失败：提交状态未知，不能盲目重试（staging 保留供人工核对）
                publication["state"] = "COMMIT_UNKNOWN"
                _log(logs, f"[PUBLISH] 模型 `{key}` 提交状态未知（COMMIT_UNKNOWN），staging 表 {stg_name} 保留供核对", "ERROR")
                raise
            try:
                con.execute("ROLLBACK;")
            except Exception:
                pass
            raise
    finally:
        if publication["state"] == "COMMITTED":
            con.execute(f"DROP TABLE IF EXISTS {stg_ref};")


# ---------------------------------------------------------------------------
# 运行控制（超时 / 取消）
# ---------------------------------------------------------------------------

_active_lock = threading.Lock()
_active_runs: dict = {}   # run_id -> {"state": {...}, "con": duckdb 连接}


def cancel_run(run_id: int) -> bool:
    """请求取消运行：中断正在执行的语句（确认操作停止后释放资源）"""
    with _active_lock:
        entry = _active_runs.get(run_id)
    if not entry:
        return False
    entry["state"]["reason"] = "CANCELLED"
    try:
        entry["con"].interrupt()
    except Exception:
        pass
    return True


def _start_watchdog(con_getter, state: dict, seconds: int):
    def watchdog():
        t0 = time.time()
        while time.time() - t0 < seconds:
            if state["reason"] is not None:
                return
            time.sleep(1)
        if state["reason"] is None:
            state["reason"] = "TIMEOUT"
            try:
                con_getter().interrupt()
            except Exception:
                pass
    wk = threading.Thread(target=watchdog, daemon=True)
    wk.start()
    return wk


# ---------------------------------------------------------------------------
# 主入口：运行（多模型）
# ---------------------------------------------------------------------------

def run_transform(task_id: int, trigger_by: str = "API", _stack: list | None = None) -> dict:
    """执行转换任务：前置任务编排 → 冻结配置 → 注册输入 → 逐模型（计算 → 校验 → 主目标+附加目标发布）→ 记录。
    _stack = 前置递归调用链（防环），API 直接调用传 None。"""
    cfg = load_task_config(task_id)
    validate_config(cfg)
    task = cfg["task"]
    resources = _validate_resources(task.get("resources") or {})

    db = get_db()
    now_str = datetime.now().strftime("%Y-%m-%d %H:%M:%S")
    cur = db.execute(
        "INSERT INTO transform_runs (task_id, trigger_by, status, config_snapshot, started_at) "
        "VALUES (?, ?, 'RUNNING', ?, ?)",
        (task_id, trigger_by, json.dumps(cfg, ensure_ascii=False, default=str), now_str),
    )
    run_id = cur.lastrowid
    db.execute("UPDATE transform_tasks SET last_status = 'RUNNING', last_run_at = ? WHERE id = ?",
               (now_str, task_id))
    db.commit()
    db.close()

    logs = [f"[{now_str}] INFO  开始执行转换任务 #{task_id} ({task['name']})，触发方式: {trigger_by}，运行 ID: {run_id}"]
    model_runs = []
    start_total = time.time()
    total_rows = 0
    out_snaps = {}   # ducklake 目标发布后的快照映射 {"model_key": snapshot_id}（时间旅行定位）
    pub_state = {"state": ""}
    state = {"reason": None}
    temp_dir = os.path.join("data", "duckdb-temp", f"run-{run_id}")
    con_holder = {"con": None}
    con = None

    with _active_lock:
        _active_runs[run_id] = {"state": state, "con": None}
    _start_watchdog(lambda: con_holder["con"], state, resources["timeout_seconds"])

    ok_cnt, fail_info = 0, ""
    try:
        # ---- 前置任务编排（fail-fast：任一前置失败，本次模型计算不开始）----
        prereqs = task.get("prerequisites") or []
        if prereqs:
            _log(logs, f"配置了 {len(prereqs)} 个前置任务，开始按序执行…")
            _run_prerequisites(task_id, prereqs, logs, model_runs, _stack or [])
            _log(logs, "全部前置任务执行完成，开始模型计算")
        con = new_session(resources, temp_dir)
        con_holder["con"] = con
        with _active_lock:
            _active_runs[run_id]["con"] = con

        register_inputs(con, cfg, logs, perf_ctx={"run_id": run_id, "task_id": task_id})
        # 挂载全部模型目标库（含附加发布目标，发布用）后关闭外部访问：模型 SQL 无法再触达外部世界
        target_conns = {}
        for m in cfg["models"]:
            for did in [m["datasource_id"]] + [int(t["datasource_id"]) for t in _extra_targets(m)]:
                if did not in target_conns:
                    conn_row = resolve_conn(did)
                    if conn_row["type"] not in ("mssql", "postgres", "ducklake"):
                        raise ValueError(f"模型输出目标类型 {conn_row['type']} 不支持（仅 mssql / postgres / ducklake）")
                    alias = f"dst{did}"
                    _attach_target(con, conn_row, alias)
                    _log(logs, f"目标库挂载成功: {conn_row['name']} -> {alias}（发布模式）")
                    target_conns[did] = (conn_row, alias)
        lake_publish = any(row["type"] == "ducklake" for row, _ in target_conns.values())
        if lake_publish:
            # ducklake 发布需写 Parquet 文件，而 enable_external_access 是 DuckDB 单向开关
            # （禁用后同实例不可再开启），故本会话保持外部访问开启；
            # 安全防线 = SQL 语句白名单 + 危险函数黑名单（模型 SQL 无法绕过发布器写库/读文件）
            _log(logs, "模型输出含 DuckLake 目标（发布需写 Parquet 文件），会话外部访问保持开启，"
                       "安全防线为语句白名单 + 危险函数黑名单", "WARN")
        else:
            con.execute("SET enable_external_access = false;")
        _log(logs, f"DuckDB 会话就绪（threads={resources['threads']}, memory_limit={resources['memory_limit']}, "
                   f"timeout={resources['timeout_seconds']}s，"
                   f"{'外部访问开启（DuckLake 发布需要）' if lake_publish else '外部访问已禁用'}）")

        total = len(cfg["models"])
        for i, m in enumerate(cfg["models"]):
            key = m["model_key"]
            out_table = f"__model_out_{i}"
            try:
                _check_stop(state)
                result_cols, _rows = execute_model(con, m, out_table, logs, state, model_runs,
                                                   perf_ctx={"run_id": run_id, "task_id": task_id})
                check_result_schema(key, result_cols, logs)
                bassets.sync_model_columns(task_id, key, result_cols)   # MODEL 资产字典补齐列名/类型
                conn_row, alias = target_conns[m["datasource_id"]]
                sync_ts = datetime.now().strftime("%Y-%m-%d %H:%M:%S")
                t_pub = time.time()
                written = publish(con, out_table, m, conn_row, alias, logs, sync_ts, pub_state)
                if conn_row["type"] == "ducklake":
                    # 记录本次发布的快照号（时间旅行：运行历史可回看当时数据）
                    try:
                        snap = con.execute(
                            f"SELECT snapshot_id FROM ducklake_snapshots('{alias}') "
                            f"ORDER BY snapshot_id DESC LIMIT 1").fetchone()
                        if snap:
                            out_snaps[key] = int(snap[0])
                    except Exception:
                        pass
                perf_record(run_id, "TRANSFORM", task_id, "WRITE", "publish",
                            db_type=conn_row["type"], conn_id=m["datasource_id"],
                            object_name=key, rows_count=written, duration=time.time() - t_pub,
                            detail=f"主目标 {m['write_mode']}")
                model_runs.append({"step_key": key, "name": f"发布主目标 {_target_ref(m)}",
                                   "status": "SUCCESS", "row_count": written,
                                   "duration": round(time.time() - t_pub, 2), "error_msg": "",
                                   "phase": "PUBLISH", "target_ref": _target_ref(m)})
                total_rows += written
                # ---- 附加发布目标（主目标成功后逐个发布，如最终库；fail-fast 即止）----
                for tgt in _extra_targets(m):
                    tref = _target_ref(tgt)
                    e_conn, e_alias = target_conns[int(tgt["datasource_id"])]
                    t_model = {**m, **tgt}   # publish() 消费的字段形状
                    if not isinstance(t_model.get("key_columns"), str):
                        t_model["key_columns"] = json.dumps(t_model.get("key_columns") or [], ensure_ascii=False)
                    t0 = time.time()
                    try:
                        w2 = publish(con, out_table, t_model, e_conn, e_alias, logs, sync_ts, pub_state)
                    except Exception as e:
                        raise ValueError(f"附加目标 `{tref}` 发布失败（主目标已写入 {written} 行，"
                                         f"跨库无法回滚，修正后可 force 重跑）: {e}") from e
                    perf_record(run_id, "TRANSFORM", task_id, "WRITE", "publish",
                                db_type=e_conn["type"], conn_id=int(tgt["datasource_id"]),
                                object_name=f"{key}@{tref}", rows_count=w2,
                                duration=time.time() - t0,
                                detail=f"附加目标 {tgt.get('write_mode', 'OVERWRITE')}")
                    model_runs.append({"step_key": key, "name": f"发布附加目标 {tref}",
                                       "status": "SUCCESS", "row_count": w2,
                                       "duration": round(time.time() - t0, 2), "error_msg": "",
                                       "phase": "PUBLISH", "target_ref": tref})
                    total_rows += w2
                register_model_view(con, key, out_table)
                ok_cnt += 1
            except TransformCancelled:
                raise
            except Exception as e:
                fail_info = str(e)
                for nxt in cfg["models"][i + 1:]:
                    model_runs.append({"step_key": nxt["model_key"], "name": nxt.get("name") or "",
                                       "status": "SKIPPED", "row_count": 0, "duration": 0,
                                       "error_msg": "前置模型失败，跳过"})
                break

        if not fail_info:
            status = "SUCCESS"
        elif ok_cnt:
            status = "PARTIAL_FAILED"
            _log(logs, f"模型执行中断：{fail_info}", "ERROR")
        else:
            status = "FAILED"
            _log(logs, f"任务失败: {fail_info}", "ERROR")

    except TransformCancelled as e:
        status = "TIMEOUT" if str(e) == "TIMEOUT" else "CANCELLED"
        _log(logs, f"任务被{'超时中断' if status == 'TIMEOUT' else '取消'}，已停止执行", "WARN")
    except InterruptException:
        status = "TIMEOUT" if state.get("reason") == "TIMEOUT" else "CANCELLED"
        _log(logs, f"执行被中断（{status}）", "WARN")
    except Exception as e:
        status = "FAILED"
        fail_info = str(e)
        _log(logs, f"任务失败: {e}", "ERROR")
    finally:
        state["reason"] = state.get("reason") or ("END" if status == "SUCCESS" else "STOP")
        if con is not None:
            try:
                con.close()
            except Exception:
                pass
        shutil.rmtree(temp_dir, ignore_errors=True)
        with _active_lock:
            _active_runs.pop(run_id, None)

    total_dur = round(time.time() - start_total, 2)
    fin_str = datetime.now().strftime("%Y-%m-%d %H:%M:%S")
    _log(logs, f"[{fin_str}] INFO  任务结束，状态: {status}，共写入 {total_rows} 行，总耗时: {total_dur}s")

    db = get_db()
    db.execute(
        "UPDATE transform_runs SET status=?, finished_at=?, duration=?, rows_written=?, logs=?, publication_state=?, output_snapshots=? WHERE id=?",
        (status, fin_str, total_dur, total_rows, "\n".join(logs), pub_state.get("state", ""),
         json.dumps(out_snaps, ensure_ascii=False), run_id))
    seq_map = {m["model_key"]: m["seq"] for m in cfg["models"]}
    for sr in model_runs:
        db.execute(
            "INSERT INTO transform_step_runs (run_id, step_key, seq, name, status, row_count, duration, error_msg, phase, target_ref) "
            "VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?)",
            (run_id, sr["step_key"], sr.get("seq", seq_map.get(sr["step_key"], 0)), sr["name"], sr["status"],
             sr["row_count"], sr["duration"], sr["error_msg"],
             sr.get("phase", "MODEL"), sr.get("target_ref", "")))
    db.execute("UPDATE transform_tasks SET last_status=?, last_run_at=? WHERE id=?",
               (status, fin_str, task_id))
    db.commit()
    db.close()

    return {
        "run_id": run_id,
        "status": status,
        "rows_written": total_rows,
        "duration": total_dur,
        "publication_state": pub_state.get("state", ""),
        "error": fail_info,
        "models": model_runs,
    }


# ---------------------------------------------------------------------------
# 深度校验（语法/绑定预检，不拉源数据、不碰目标库）
# ---------------------------------------------------------------------------

def precheck_transform(cfg: dict) -> dict:
    """深度校验：结构校验 + 空数据会话真实执行全部模型。
    输入注册为 LIMIT 0 空视图（不拉源数据），模型执行零数据量但完整经过
    解析器/绑定器——语法错误、列/函数不存在、类型问题在此全部暴露。
    返回每个模型的输出列清单"""
    validate_config(cfg)
    logs, model_runs, state = [], [], {"reason": None}
    res = {"threads": 2, "memory_limit": "2GB", "timeout_seconds": 120,
           "max_temp_directory_size": "2GB"}
    temp_dir = os.path.join("data", "duckdb-temp", f"check-{int(time.time())}")
    con_holder = {"con": None}
    con = None

    _start_watchdog(lambda: con_holder["con"], state, res["timeout_seconds"])
    try:
        con = new_session(res, temp_dir)
        con_holder["con"] = con
        register_inputs(con, cfg, logs, precheck=True)
        con.execute("SET enable_external_access = false;")
        out = []
        for i, m in enumerate(cfg["models"]):
            out_table = f"__model_out_{i}"
            result_cols, _ = execute_model(con, m, out_table, logs, state, model_runs)
            check_result_schema(m["model_key"], result_cols, logs)
            register_model_view(con, m["model_key"], out_table)
            out.append({"model_key": m["model_key"],
                        "columns": [{"name": c, "type": t} for c, t in result_cols]})
        return {"models": out, "steps": model_runs, "logs": logs}
    except TransformCancelled:
        raise ValueError(f"校验超时/中断（限制 {res['timeout_seconds']}s）：SQL 在空数据下仍执行过久，请检查")
    except InterruptException:
        raise ValueError(f"校验超时/中断（限制 {res['timeout_seconds']}s）")
    finally:
        state["reason"] = state.get("reason") or "END"
        if con is not None:
            try:
                con.close()
            except Exception:
                pass
        shutil.rmtree(temp_dir, ignore_errors=True)


# ---------------------------------------------------------------------------
# 只读预览（绝不写目标库）
# ---------------------------------------------------------------------------

PREVIEW_RESOURCES = {
    "threads": 2,
    "memory_limit": "2GB",
    "timeout_seconds": 120,
    "max_temp_directory_size": "10GB",
}


def preview_transform(task_id: int, cfg: dict | None = None,
                      model_key: str = "", limit: int = 50) -> dict:
    """只读预览：注册输入 → 执行到指定模型 → 返回样例。
    上游模型正常执行并注册引用（不发布、不写目标库）；不指定模型则预览最后一个"""
    if cfg is None:
        cfg = load_task_config(task_id)
    validate_config(cfg)
    limit = max(1, min(int(limit or 50), 500))
    models = cfg["models"]
    target_idx = len(models) - 1
    if model_key:
        for i, m in enumerate(models):
            if m["model_key"] == model_key:
                target_idx = i
                break
        else:
            raise ValueError(f"模型 `{model_key}` 不存在")

    res = dict(PREVIEW_RESOURCES)
    user_res = _validate_resources(cfg["task"].get("resources") or {})
    res["timeout_seconds"] = min(res["timeout_seconds"], user_res["timeout_seconds"])
    state = {"reason": None}
    model_runs, logs = [], []
    temp_dir = os.path.join("data", "duckdb-temp", f"preview-{task_id}-{int(time.time())}")
    con_holder = {"con": None}
    con = None

    _start_watchdog(lambda: con_holder["con"], state, res["timeout_seconds"])
    try:
        con = new_session(res, temp_dir)
        con_holder["con"] = con
        register_inputs(con, cfg, logs)
        # 预览不挂载目标库；输入注册完成后关闭外部访问，SQL 只在会话内计算
        con.execute("SET enable_external_access = false;")

        out_table = f"__model_out_{target_idx}"
        for i, m in enumerate(models[:target_idx + 1]):
            _check_stop(state)
            ot = f"__model_out_{i}"
            execute_model(con, m, ot, logs, state, model_runs)
            register_model_view(con, m["model_key"], ot)

        target_model = models[target_idx]
        result_cols = _desc_types(con, out_table)
        check_result_schema(target_model["model_key"], result_cols)
        total = con.execute(f"SELECT COUNT(*) FROM {out_table};").fetchone()[0]
        rows = con.execute(f"SELECT * FROM {out_table} LIMIT {limit};").fetchall()
        return {
            "model_key": target_model["model_key"],
            "columns": [{"name": c, "type": t} for c, t in result_cols],
            "rows": [[_jsonable(v) for v in r] for r in rows],
            "total_rows": total,
            "preview_rows": len(rows),
            "steps": model_runs,
            "logs": logs,
        }
    except TransformCancelled as e:
        raise ValueError(f"预览{'超时' if str(e) == 'TIMEOUT' else '被中断'}（限制 {res['timeout_seconds']}s）")
    except InterruptException:
        raise ValueError(f"预览{'超时' if state.get('reason') == 'TIMEOUT' else '被中断'}（限制 {res['timeout_seconds']}s）")
    finally:
        state["reason"] = state.get("reason") or "END"
        if con is not None:
            try:
                con.close()
            except Exception:
                pass
        shutil.rmtree(temp_dir, ignore_errors=True)


def _jsonable(v):
    if isinstance(v, (datetime,)):
        return v.strftime("%Y-%m-%d %H:%M:%S.%f")[:-3] if v.microsecond else v.strftime("%Y-%m-%d %H:%M:%S")
    if isinstance(v, bytes):
        return v.hex()
    return v
