import json
from fastapi import FastAPI, BackgroundTasks, HTTPException, Request
from fastapi.responses import FileResponse, Response
from pydantic import BaseModel
from starlette.middleware.base import BaseHTTPMiddleware
from backend.models import init_db, get_db
from backend.engine import run_task
import time, duckdb
from backend.engine import render_env
import re
from dotenv import set_key, unset_key, load_dotenv


class PrettyJSONMiddleware(BaseHTTPMiddleware):
    """请求带 ?pretty 时把 JSON 响应缩进格式化（便于调度平台日志阅读），默认输出保持紧凑"""

    async def dispatch(self, request: Request, call_next):
        response = await call_next(request)
        if "pretty" not in request.query_params:
            return response
        if "application/json" not in response.headers.get("content-type", ""):
            return response
        body = b""
        async for chunk in response.body_iterator:
            body += chunk
        try:
            body = json.dumps(json.loads(body), indent=2, ensure_ascii=False).encode("utf-8")
        except Exception:
            pass
        headers = {
            k: v for k, v in response.headers.items()
            if k.lower() not in ("content-length", "content-type", "content-encoding")
        }
        return Response(content=body, status_code=response.status_code, headers=headers,
                        media_type="application/json")


app = FastAPI(title="DuckDB Sync Engine")
app.add_middleware(PrettyJSONMiddleware)

ENV_PATH = ".env"
ENV_VAR_PATTERN = re.compile(r"\$\{([A-Za-z0-9_]+?)(?::-[^}]*)?\}")


def infer_env_prefix(dsn: str) -> str:
    """从 DSN 占位符模板推断环境变量前缀（兼容旧数据）"""
    vars_found = ENV_VAR_PATTERN.findall(dsn or "")
    for v in vars_found:
        if v.endswith("_HOST"):
            return v[: -len("_HOST")]
    return vars_found[0].rsplit("_", 1)[0] if vars_found else ""


def safe_render(text: str) -> str:
    try:
        return render_env(text) if text else ""
    except EnvironmentError:
        return ""


def resolve_env_var(name: str) -> str:
    return safe_render(f"${{{name}:-}}")


def conn_display(row) -> dict:
    """解析连接的实际展示信息（不含密码与 DSN 模板）"""
    prefix = row["env_prefix"] or infer_env_prefix(row["dsn"])
    return {
        "env_prefix": prefix,
        "host": resolve_env_var(f"{prefix}_HOST"),
        "port": resolve_env_var(f"{prefix}_PORT"),
        "user": resolve_env_var(f"{prefix}_USER"),
        "database": resolve_env_var(f"{prefix}_DB"),
        "schema": safe_render(row["schema_name"]) or resolve_env_var(f"{prefix}_SCHEMA"),
    }


def conn_usage(db, conn_id: int) -> list:
    """查询引用了该连接的同步任务"""
    rows = db.execute(
        "SELECT id, name FROM tasks WHERE source_id = ? OR target_id = ?", (conn_id, conn_id)
    ).fetchall()
    return [{"id": r["id"], "name": r["name"]} for r in rows]


def build_dsn_template(db_type: str, prefix: str) -> str:
    """按数据库类型生成占位符 DSN 模板（不存明文密码）"""
    if db_type == "mysql":
        return (f"host=${{{prefix}_HOST}} port=${{{prefix}_PORT}} user=${{{prefix}_USER}} "
                f"password=${{{prefix}_PASSWORD}} database=${{{prefix}_DB}}")
    if db_type == "mssql":
        return (f"Server=${{{prefix}_HOST}},${{{prefix}_PORT}};Database=${{{prefix}_DB}};"
                f"User Id=${{{prefix}_USER}};Password=${{{prefix}_PASSWORD}};TrustServerCertificate=true;")
    if db_type == "postgres":
        return (f"host=${{{prefix}_HOST}} port=${{{prefix}_PORT}} user=${{{prefix}_USER}} "
                f"password=${{{prefix}_PASSWORD}} dbname=${{{prefix}_DB}}")
    raise HTTPException(status_code=400, detail=f"不支持的数据库类型: {db_type}")


def get_conn_row(conn_id: int):
    db = get_db()
    row = db.execute("SELECT * FROM connections WHERE id = ?", (conn_id,)).fetchone()
    db.close()
    if not row:
        raise HTTPException(status_code=404, detail="连接不存在")
    return row


def attach_probe(con: duckdb.DuckDBPyConnection, row, alias: str = "srcdb"):
    """挂载连接用于元数据探测（表/字段发现）"""
    dsn = render_env(row["dsn"])
    t = row["type"]
    if t == "mysql":
        con.execute("INSTALL mysql; LOAD mysql;")
        con.execute("SET mysql_tinyint1_as_boolean = false;")
        con.execute(f"ATTACH '{dsn}' AS {alias} (TYPE MYSQL, READ_ONLY);")
    elif t == "mssql":
        con.execute("INSTALL mssql FROM community; LOAD mssql;")
        con.execute(f"ATTACH '{dsn}' AS {alias} (TYPE mssql);")
    elif t == "postgres":
        con.execute("INSTALL postgres; LOAD postgres;")
        con.execute(f"ATTACH '{dsn}' AS {alias} (TYPE POSTGRES);")
    else:
        raise HTTPException(status_code=400, detail=f"不支持的数据库类型: {t}")


def default_schema(row) -> str:
    """连接的默认 schema（MySQL 为 DSN 中的 database）"""
    t = row["type"]
    dsn = render_env(row["dsn"])
    if t == "mysql":
        m = re.search(r"database=([^\s;]+)", dsn, re.IGNORECASE)
        return m.group(1) if m else ""
    return "public" if t == "postgres" else ("dbo" if t == "mssql" else "")

@app.on_event("startup")
def on_startup():
    init_db()

# 托管单文件前端页面
@app.get("/")
def index():
    return FileResponse("backend/static/index.html")

# --- 连接管理 API ---
@app.get("/api/connections")
def list_connections(enabled_only: bool = False):
    db = get_db()
    sql = "SELECT * FROM connections"
    if enabled_only:
        sql += " WHERE enabled = 1"
    rows = db.execute(sql).fetchall()
    out = []
    for r in rows:
        out.append({
            "id": r["id"],
            "name": r["name"],
            "role": r["role"],
            "type": r["type"],
            "enabled": bool(r["enabled"]),
            **conn_display(r),
            "usage": conn_usage(db, r["id"]),
        })
    db.close()
    return out

# --- 任务与表配置 API ---
@app.get("/api/tasks")
def list_tasks():
    db = get_db()
    tasks = [dict(r) for r in db.execute("SELECT * FROM tasks").fetchall()]
    for t in tasks:
        tbls = db.execute("SELECT * FROM task_tables WHERE task_id = ?", (t["id"],)).fetchall()
        t["tables"] = [
            {
                **dict(x),
                "pk": json.loads(x["pk_cols"]),
                "columns": json.loads(x["columns"]),
                "enabled": bool(x["enabled"]),
            }
            for x in tbls
        ]
    db.close()
    return tasks

# --- 触发同步 API（供 Rust 调度平台 & Web 手动触发） ---
@app.post("/api/tasks/{task_id}/run")
def trigger_task(task_id: int, background_tasks: BackgroundTasks, wait: bool = False, trigger: str = "API"):
    # 前置校验任务存在（两种触发模式统一）
    db = get_db()
    exists = db.execute("SELECT 1 FROM tasks WHERE id = ?", (task_id,)).fetchone()
    db.close()
    if not exists:
        raise HTTPException(status_code=404, detail=f"任务 ID={task_id} 不存在")

    if wait:
        # 阻塞模式：给 Rust 调度平台用
        res = run_task(task_id, trigger_by=trigger)
        if res["status"] != "SUCCESS":
            raise HTTPException(status_code=500, detail=res)
        return res
    else:
        # 异步模式：给 Web 页面点击“立即同步”用
        background_tasks.add_task(run_task, task_id, trigger_by="MANUAL")
        return {"message": f"Task #{task_id} started in background"}

# --- 历史日志查询 API ---
@app.get("/api/tasks/{task_id}/runs")
def list_runs(task_id: int, limit: int = 20):
    db = get_db()
    runs = [
        dict(r)
        for r in db.execute(
            "SELECT * FROM task_runs WHERE task_id = ? ORDER BY id DESC LIMIT ?", (task_id, limit)
        ).fetchall()
    ]
    for r in runs:
        details = db.execute("SELECT * FROM task_run_details WHERE run_id = ?", (r["id"],)).fetchall()
        r["details"] = [dict(d) for d in details]
    db.close()
    return runs

class CreateConnReq(BaseModel):
    name: str
    role: str            # 'source' | 'target'
    type: str            # 'mysql' | 'mssql' | 'postgres'
    env_prefix: str      # 例如: MYSQL_CRM, MSSQL_DW2
    host: str
    port: str
    user: str
    password: str
    database: str
    schema_name: str = ""

class ToggleConnReq(BaseModel):
    enabled: bool

class ToggleTableReq(BaseModel):
    enabled: bool

@app.patch("/api/task-tables/{table_id}")
def toggle_table(table_id: int, req: ToggleTableReq):
    db = get_db()
    db.execute("UPDATE task_tables SET enabled = ? WHERE id = ?", (1 if req.enabled else 0, table_id))
    db.commit()
    db.close()
    return {"id": table_id, "enabled": req.enabled}


@app.post("/api/connections")
def create_connection(req: CreateConnReq):
    prefix = req.env_prefix.strip().upper()
    if not re.match(r"^[A-Z][A-Z0-9_]*$", prefix):
        raise HTTPException(status_code=400, detail="环境变量前缀只能包含大写字母、数字和下划线，且以字母开头")

    # 1. 安全回写到 .env（quote_mode="always" 自动加单引号，防止密码里的 $ 被截断）
    if req.role == "target" and not req.schema_name.strip():
        raise HTTPException(status_code=400, detail="目标库连接必须填写 Schema")
    env_pairs = {
        f"{prefix}_HOST": req.host.strip(),
        f"{prefix}_PORT": req.port.strip(),
        f"{prefix}_USER": req.user.strip(),
        f"{prefix}_PASSWORD": req.password,
        f"{prefix}_DB": req.database.strip(),
    }
    if req.schema_name.strip():
        env_pairs[f"{prefix}_SCHEMA"] = req.schema_name.strip()

    for k, v in env_pairs.items():
        set_key(ENV_PATH, k, v, quote_mode="always")

    # 立即刷新当前进程内存中的环境变量
    load_dotenv(dotenv_path=ENV_PATH, override=True)

    # 2. 按数据库类型生成占位符 DSN 模板（不存明文密码）
    dsn = build_dsn_template(req.type, prefix)
    schema_tpl = f"${{{prefix}_SCHEMA}}" if req.schema_name.strip() else ""

    # 3. 写入 SQLite
    db = get_db()
    cur = db.execute(
        "INSERT INTO connections (name, role, type, dsn, schema_name, env_prefix, enabled) VALUES (?, ?, ?, ?, ?, ?, 1)",
        (req.name.strip(), req.role, req.type, dsn, schema_tpl, prefix),
    )
    new_id = cur.lastrowid
    db.commit()
    db.close()
    return {"id": new_id, "message": "连接已创建并回写至 .env"}


class UpdateConnReq(BaseModel):
    name: str
    type: str            # 'mysql' | 'mssql' | 'postgres'
    host: str
    port: str
    user: str
    password: str = ""   # 留空表示不修改原密码
    database: str
    schema_name: str = ""


@app.put("/api/connections/{conn_id}")
def update_connection(conn_id: int, req: UpdateConnReq):
    db = get_db()
    conn_row = db.execute("SELECT * FROM connections WHERE id = ?", (conn_id,)).fetchone()
    if not conn_row:
        db.close()
        raise HTTPException(status_code=404, detail="连接不存在")

    prefix = conn_row["env_prefix"] or infer_env_prefix(conn_row["dsn"])
    if not prefix:
        db.close()
        raise HTTPException(status_code=400, detail="该连接缺少环境变量前缀，无法编辑，请删除后重建")

    if conn_row["role"] == "target" and not req.schema_name.strip():
        db.close()
        raise HTTPException(status_code=400, detail="目标库连接必须填写 Schema")

    # 1. 回写 .env（密码留空则保持不变）
    env_pairs = {
        f"{prefix}_HOST": req.host.strip(),
        f"{prefix}_PORT": req.port.strip(),
        f"{prefix}_USER": req.user.strip(),
        f"{prefix}_DB": req.database.strip(),
    }
    if req.password != "":
        env_pairs[f"{prefix}_PASSWORD"] = req.password
    if req.schema_name.strip():
        env_pairs[f"{prefix}_SCHEMA"] = req.schema_name.strip()

    for k, v in env_pairs.items():
        set_key(ENV_PATH, k, v, quote_mode="always")
    if not req.schema_name.strip():
        try:
            unset_key(ENV_PATH, f"{prefix}_SCHEMA")
        except Exception:
            pass
    load_dotenv(dotenv_path=ENV_PATH, override=True)

    # 2. 重新生成 DSN 模板并更新 SQLite
    dsn = build_dsn_template(req.type, prefix)
    schema_tpl = f"${{{prefix}_SCHEMA}}" if req.schema_name.strip() else ""
    db.execute(
        "UPDATE connections SET name = ?, type = ?, dsn = ?, schema_name = ? WHERE id = ?",
        (req.name.strip(), req.type, dsn, schema_tpl, conn_id),
    )
    db.commit()
    usage = conn_usage(db, conn_id)
    db.close()
    return {"id": conn_id, "message": "连接已更新并回写至 .env", "usage": usage}


@app.delete("/api/connections/{conn_id}")
def delete_connection(conn_id: int, force: bool = False):
    db = get_db()
    conn_row = db.execute("SELECT * FROM connections WHERE id = ?", (conn_id,)).fetchone()
    if not conn_row:
        db.close()
        raise HTTPException(status_code=404, detail="连接不存在")

    # 1. 被同步任务引用时拦截（force=true 跳过拦截）
    usage = conn_usage(db, conn_id)
    if usage and not force:
        db.close()
        raise HTTPException(
            status_code=409,
            detail={
                "message": f"该连接正被 {len(usage)} 个同步任务使用，删除后相关任务将无法执行",
                "tasks": usage,
            },
        )

    # 2. 删除连接记录
    db.execute("DELETE FROM connections WHERE id = ?", (conn_id,))
    db.commit()

    # 3. 若环境变量前缀未被其他连接共享，则清理 .env 中的对应变量
    prefix = conn_row["env_prefix"] or infer_env_prefix(conn_row["dsn"])
    if prefix:
        others = db.execute("SELECT * FROM connections WHERE id != ?", (conn_id,)).fetchall()
        shared = any((o["env_prefix"] or infer_env_prefix(o["dsn"])) == prefix for o in others)
        if not shared:
            for suffix in ("HOST", "PORT", "USER", "PASSWORD", "DB", "SCHEMA"):
                try:
                    unset_key(ENV_PATH, f"{prefix}_{suffix}")
                except Exception:
                    pass
    db.close()
    return {"id": conn_id, "message": "连接已删除", "usage": usage}

@app.patch("/api/connections/{conn_id}")
def toggle_connection(conn_id: int, req: ToggleConnReq):
    db = get_db()
    db.execute("UPDATE connections SET enabled = ? WHERE id = ?", (1 if req.enabled else 0, conn_id))
    db.commit()
    db.close()
    return {"id": conn_id, "enabled": req.enabled}

@app.post("/api/connections/{conn_id}/test")
def test_connection(conn_id: int):
    db = get_db()
    conn_row = db.execute("SELECT * FROM connections WHERE id = ?", (conn_id,)).fetchone()
    db.close()
    if not conn_row:
        raise HTTPException(status_code=404, detail="连接不存在")

    start = time.time()
    con = duckdb.connect()
    try:
        dsn = render_env(conn_row["dsn"])
        c_type = conn_row["type"]
        if c_type == "mysql":
            con.execute("INSTALL mysql; LOAD mysql;")
            con.execute(f"ATTACH '{dsn}' AS test_db (TYPE MYSQL, READ_ONLY);")
        elif c_type == "mssql":
            con.execute("INSTALL mssql FROM community; LOAD mssql;")
            con.execute(f"ATTACH '{dsn}' AS test_db (TYPE mssql);")
        elif c_type == "postgres":
            con.execute("INSTALL postgres; LOAD postgres;")
            con.execute(f"ATTACH '{dsn}' AS test_db (TYPE POSTGRES);")
        ms = int((time.time() - start) * 1000)
        return {"ok": True, "message": f"连接正常 ({ms}ms)"}
    except Exception as e:
        return {"ok": False, "message": f"连接失败: {e}"}
    finally:
        con.close()


# --- 源库元数据发现 API（表/字段选择用） ---
@app.get("/api/connections/{conn_id}/tables")
def list_source_tables(conn_id: int):
    row = get_conn_row(conn_id)
    con = duckdb.connect()
    try:
        attach_probe(con, row)
        rows = con.execute(
            "SELECT schema_name, table_name FROM duckdb_tables() WHERE database_name = 'srcdb' ORDER BY schema_name, table_name"
        ).fetchall()
    except HTTPException:
        raise
    except Exception as e:
        raise HTTPException(status_code=500, detail=f"读取源库表失败: {e}")
    finally:
        con.close()

    ds = default_schema(row)
    out = []
    for schema, table in rows:
        if schema in ("information_schema", "pg_catalog"):
            continue
        out.append({
            "schema": schema,
            "table": table,
            "display": f"{schema}.{table}",
            # 默认 schema 内的表用裸表名（与同步引擎一致），其余用 schema.table 限定名
            "src_ref": table if schema == ds else f"{schema}.{table}",
        })
    return out


@app.get("/api/connections/{conn_id}/columns")
def list_source_columns(conn_id: int, table: str):
    row = get_conn_row(conn_id)
    schema = None
    tbl = table
    if "." in table:
        schema, tbl = table.split(".", 1)

    con = duckdb.connect()
    try:
        attach_probe(con, row)
        rows = con.execute(
            "SELECT schema_name, column_name FROM duckdb_columns() "
            "WHERE database_name = 'srcdb' AND table_name = ? ORDER BY schema_name, column_index",
            (tbl,),
        ).fetchall()
    except HTTPException:
        raise
    except Exception as e:
        raise HTTPException(status_code=500, detail=f"读取表字段失败: {e}")
    finally:
        con.close()

    by_schema: dict = {}
    for s, c in rows:
        by_schema.setdefault(s, []).append(c)

    if schema is not None:
        cols = by_schema.get(schema)
    elif len(by_schema) == 1:
        cols = next(iter(by_schema.values()))
    else:
        cols = by_schema.get(default_schema(row))

    if cols is None:
        raise HTTPException(status_code=404, detail=f"表不存在或名称不明确: {table}，请使用 schema.table 形式")
    return cols


# --- 任务与表配置 API ---
class CreateTaskReq(BaseModel):
    name: str
    source_id: int
    target_id: int
    description: str = ""


class UpdateTaskReq(BaseModel):
    name: str | None = None         # None 表示不修改
    description: str | None = None  # None 表示不修改


class TableConfigReq(BaseModel):
    src_table: str
    dst_table: str
    mode: str = "full"             # 'full' | 'incremental'
    pk: list[str] = []
    cursor_col: str = ""
    lookback_minutes: int = 10
    columns: list[str] = []
    description: str = ""


def validate_table_cfg(req: TableConfigReq):
    if not req.src_table.strip():
        raise HTTPException(status_code=400, detail="源表不能为空")
    if not req.dst_table.strip():
        raise HTTPException(status_code=400, detail="目标表名不能为空")
    if req.mode not in ("full", "incremental"):
        raise HTTPException(status_code=400, detail="同步模式只能是 full 或 incremental")
    if not req.columns:
        raise HTTPException(status_code=400, detail="同步字段不能为空")
    if req.mode == "incremental":
        if not req.pk:
            raise HTTPException(status_code=400, detail="增量同步必须选择主键字段")
        if not req.cursor_col.strip():
            raise HTTPException(status_code=400, detail="增量同步必须选择游标字段")


@app.post("/api/tasks")
def create_task(req: CreateTaskReq):
    if not req.name.strip():
        raise HTTPException(status_code=400, detail="任务名称不能为空")
    db = get_db()
    for cid, label in ((req.source_id, "源库"), (req.target_id, "目标库")):
        if not db.execute("SELECT 1 FROM connections WHERE id = ?", (cid,)).fetchone():
            db.close()
            raise HTTPException(status_code=400, detail=f"{label}连接不存在")
    cur = db.execute(
        "INSERT INTO tasks (name, description, source_id, target_id) VALUES (?, ?, ?, ?)",
        (req.name.strip(), req.description.strip(), req.source_id, req.target_id),
    )
    new_id = cur.lastrowid
    db.commit()
    db.close()
    return {"id": new_id, "message": "任务已创建"}


@app.patch("/api/tasks/{task_id}")
def update_task(task_id: int, req: UpdateTaskReq):
    sets, params = [], []
    if req.name is not None:
        if not req.name.strip():
            raise HTTPException(status_code=400, detail="任务名称不能为空")
        sets.append("name = ?")
        params.append(req.name.strip())
    if req.description is not None:
        sets.append("description = ?")
        params.append(req.description.strip())
    if not sets:
        raise HTTPException(status_code=400, detail="没有需要更新的字段")
    params.append(task_id)
    db = get_db()
    cur = db.execute(f"UPDATE tasks SET {', '.join(sets)} WHERE id = ?", params)
    db.commit()
    db.close()
    if cur.rowcount == 0:
        raise HTTPException(status_code=404, detail="任务不存在")
    return {"id": task_id, "message": "任务已更新"}


@app.post("/api/tasks/{task_id}/tables")
def add_task_table(task_id: int, req: TableConfigReq):
    validate_table_cfg(req)
    db = get_db()
    if not db.execute("SELECT 1 FROM tasks WHERE id = ?", (task_id,)).fetchone():
        db.close()
        raise HTTPException(status_code=404, detail="任务不存在")
    dup = db.execute(
        "SELECT 1 FROM task_tables WHERE task_id = ? AND src_table = ? AND dst_table = ?",
        (task_id, req.src_table.strip(), req.dst_table.strip()),
    ).fetchone()
    if dup:
        db.close()
        raise HTTPException(status_code=400, detail="该源表/目标表配置已存在于本任务中")
    cur = db.execute(
        """INSERT INTO task_tables
           (task_id, src_table, dst_table, mode, pk_cols, cursor_col, lookback_minutes, columns, description, enabled)
           VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, 1)""",
        (task_id, req.src_table.strip(), req.dst_table.strip(), req.mode,
         json.dumps(req.pk), req.cursor_col.strip(), req.lookback_minutes,
         json.dumps(req.columns), req.description.strip()),
    )
    new_id = cur.lastrowid
    db.commit()
    db.close()
    return {"id": new_id, "message": "表配置已添加"}


@app.put("/api/task-tables/{table_id}")
def update_task_table(table_id: int, req: TableConfigReq):
    validate_table_cfg(req)
    db = get_db()
    cur = db.execute(
        """UPDATE task_tables
           SET src_table = ?, dst_table = ?, mode = ?, pk_cols = ?, cursor_col = ?,
               lookback_minutes = ?, columns = ?, description = ?
           WHERE id = ?""",
        (req.src_table.strip(), req.dst_table.strip(), req.mode, json.dumps(req.pk),
         req.cursor_col.strip(), req.lookback_minutes, json.dumps(req.columns),
         req.description.strip(), table_id),
    )
    db.commit()
    db.close()
    if cur.rowcount == 0:
        raise HTTPException(status_code=404, detail="表配置不存在")
    return {"id": table_id, "message": "表配置已更新"}