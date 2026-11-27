import json
from fastapi import FastAPI, BackgroundTasks, HTTPException
from fastapi.responses import FileResponse
from pydantic import BaseModel
from backend.models import init_db, get_db
from backend.engine import run_task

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
def list_connections():
    db = get_db()
    rows = db.execute("SELECT * FROM connections").fetchall()
    db.close()
    return [dict(r) for r in rows]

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