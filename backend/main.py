import json
from fastapi import FastAPI, BackgroundTasks, HTTPException
from fastapi.responses import FileResponse
from pydantic import BaseModel
from backend.models import init_db, get_db
from backend.engine import run_task
import time, duckdb
from backend.engine import render_env
import re
from dotenv import set_key, load_dotenv

app = FastAPI(title="DuckDB Sync Engine")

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
    db.close()
    return [{**dict(r), "enabled": bool(r["enabled"])} for r in rows]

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
    env_path = ".env"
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
        set_key(env_path, k, v, quote_mode="always")

    # 立即刷新当前进程内存中的环境变量
    load_dotenv(dotenv_path=env_path, override=True)

    # 2. 按数据库类型生成占位符 DSN 模板（不存明文密码）
    if req.type == "mysql":
        dsn = f"host=${{{prefix}_HOST}} port=${{{prefix}_PORT}} user=${{{prefix}_USER}} password=${{{prefix}_PASSWORD}} database=${{{prefix}_DB}}"
    elif req.type == "mssql":
        dsn = f"Server=${{{prefix}_HOST}},${{{prefix}_PORT}};Database=${{{prefix}_DB}};User Id=${{{prefix}_USER}};Password=${{{prefix}_PASSWORD}};TrustServerCertificate=true;"
    elif req.type == "postgres":
        dsn = f"host=${{{prefix}_HOST}} port=${{{prefix}_PORT}} user=${{{prefix}_USER}} password=${{{prefix}_PASSWORD}} dbname=${{{prefix}_DB}}"
    else:
        raise HTTPException(status_code=400, detail=f"不支持的数据库类型: {req.type}")

    schema_tpl = f"${{{prefix}_SCHEMA}}" if req.schema_name.strip() else ""

    # 3. 写入 SQLite
    db = get_db()
    cur = db.execute(
        "INSERT INTO connections (name, role, type, dsn, schema_name, enabled) VALUES (?, ?, ?, ?, ?, 1)",
        (req.name.strip(), req.role, req.type, dsn, schema_tpl),
    )
    new_id = cur.lastrowid
    db.commit()
    db.close()
    return {"id": new_id, "message": "连接已创建并回写至 .env"}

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