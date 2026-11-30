import json
from fastapi import FastAPI, BackgroundTasks, HTTPException
from fastapi.responses import FileResponse
from pydantic import BaseModel
from backend.models import init_db, get_db
from backend.engine import run_task
import time, duckdb
from backend.engine import render_env
import re
from dotenv import set_key, unset_key, load_dotenv

app = FastAPI(title="DuckDB Sync Engine")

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