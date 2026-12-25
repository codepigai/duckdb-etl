import json
from fastapi import FastAPI, BackgroundTasks, Cookie, HTTPException, Query, Request, Response
from fastapi.responses import FileResponse, JSONResponse
from fastapi.staticfiles import StaticFiles
from pydantic import BaseModel
from starlette.middleware.base import BaseHTTPMiddleware
from backend.models import init_db, get_db, get_setting, set_setting
from backend.engine import run_task, run_reorg, attach_mssql_db, apply_mssql_settings
import hashlib, hmac, os, secrets, threading, time, duckdb
from datetime import datetime, timedelta
from backend.engine import render_env, qts, tsql_literal, split_src_name, norm_ident
import re
from dotenv import set_key, unset_key, load_dotenv, dotenv_values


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


@app.middleware("http")
async def admin_module_guard(request, call_next):
    """管理模块门禁：系统管理 / 湖仓管理 / 用户管理 / 血缘（数据资产）仅管理员可见。
    带 Cookie 的非管理员请求 403（页面隐藏之外的双保险）；
    无 Cookie（调度平台 / 外部脚本）保持既有行为不受影响"""
    path = request.url.path
    if (path.startswith(("/api/system", "/api/lake", "/api/lakes", "/api/users", "/api/transform/lineage"))
            and request.cookies.get(AUTH_COOKIE)):
        ident = session_identity(request.cookies.get(AUTH_COOKIE, ""))
        if not ident or not ident["is_admin"]:
            return JSONResponse({"detail": "需要管理员权限"}, status_code=403)
    return await call_next(request)
# 静态资源（前端 vendor 依赖：Vue / Tailwind，本地化后不依赖外网 CDN）
app.mount("/static", StaticFiles(directory="backend/static"), name="static")

# DuckDB SQL Transform 模块（转换任务 API）
from backend.transform_api import router as transform_router  # noqa: E402
app.include_router(transform_router)
from backend.workbench import router as workbench_router  # noqa: E402
app.include_router(workbench_router)
from backend.filesets import router as filesets_router  # noqa: E402
app.include_router(filesets_router)
from backend.lake import router as lake_router  # noqa: E402
app.include_router(lake_router)
from backend.diff_api import router as diff_router  # noqa: E402
app.include_router(diff_router)
from backend.lake_manager import router as lake_mgr_router  # noqa: E402
app.include_router(lake_mgr_router)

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
        # ducklake：Parquet 数据文件目录（目录元数据在 PostgreSQL）
        "data_path": (row["data_path"] or "") if row["type"] == "ducklake" else "",
        # DSN 模板中含 Encrypt=false 表示禁用 TLS（SQL Server 2008 及以下版本兼容模式）
        "encrypt": "encrypt=false" not in (row["dsn"] or "").lower(),
    }


def conn_usage(db, conn_id: int) -> list:
    """查询引用了该连接的同步任务"""
    rows = db.execute(
        "SELECT id, name FROM tasks WHERE source_id = ? OR target_id = ?", (conn_id, conn_id)
    ).fetchall()
    return [{"id": r["id"], "name": r["name"]} for r in rows]


def build_dsn_template(db_type: str, prefix: str, encrypt: bool = True) -> str:
    """按数据库类型生成占位符 DSN 模板（不存明文密码）

    encrypt=False 时写入 Encrypt=false（禁用 TLS）：
    SQL Server 2008 及以下版本仅支持旧 TLS 协议，现代客户端无法握手，需禁用加密传输。
    """
    if db_type == "mysql":
        return (f"host=${{{prefix}_HOST}} port=${{{prefix}_PORT}} user=${{{prefix}_USER}} "
                f"password=${{{prefix}_PASSWORD}} database=${{{prefix}_DB}}")
    if db_type == "mssql":
        enc = "" if encrypt else "Encrypt=false;"
        return (f"Server=${{{prefix}_HOST}},${{{prefix}_PORT}};Database=${{{prefix}_DB}};"
                f"User Id=${{{prefix}_USER}};Password=${{{prefix}_PASSWORD}};TrustServerCertificate=true;{enc}")
    if db_type == "postgres":
        return (f"host=${{{prefix}_HOST}} port=${{{prefix}_PORT}} user=${{{prefix}_USER}} "
                f"password=${{{prefix}_PASSWORD}} dbname=${{{prefix}_DB}}")
    if db_type == "ducklake":
        # DuckLake 目录库（PostgreSQL）连接串：数据文件目录另存 connections.data_path
        return (f"ducklake:postgres:dbname=${{{prefix}_DB}} host=${{{prefix}_HOST}} "
                f"port=${{{prefix}_PORT}} user=${{{prefix}_USER}} password=${{{prefix}_PASSWORD}}")
    if db_type == "file":
        # 文件数据集：无网络连接，文件存 data/filesets/{连接ID}/，DSN 仅占位标记
        return "file:dataset.duckdb"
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
        apply_mssql_settings(con)
        attach_mssql_db(con, dsn, alias)
    elif t == "postgres":
        con.execute("INSTALL postgres; LOAD postgres;")
        con.execute(f"ATTACH '{dsn}' AS {alias} (TYPE POSTGRES);")
    elif t == "ducklake":
        from backend.engine import attach_ducklake, lake_data_path
        attach_ducklake(con, dsn, lake_data_path(row), alias)
    elif t == "file":
        from backend.engine import attach_file_dataset
        attach_file_dataset(con, row, alias)
    else:
        raise HTTPException(status_code=400, detail=f"不支持的数据库类型: {t}")


def probe_tables(con: duckdb.DuckDBPyConnection, alias: str, database: str = "", db_type: str = "") -> list:
    """表清单 [(schema, table, type)]；duckdb_tables() 在 SQL Server 2008 失败时回退 INFORMATION_SCHEMA。
    database 非空时查同实例指定库（[{库}].INFORMATION_SCHEMA.TABLES，仅 mssql 源，含视图）"""
    if database:
        inner = (f"SELECT TABLE_SCHEMA, TABLE_NAME, TABLE_TYPE FROM {qts(database)}.INFORMATION_SCHEMA.TABLES "
                 "ORDER BY TABLE_SCHEMA, TABLE_NAME")
        return con.execute(
            f"SELECT TABLE_SCHEMA, TABLE_NAME, TABLE_TYPE FROM mssql_scan('{alias}', '{tsql_literal(inner)}')"
        ).fetchall()
    try:
        rows = con.execute(
            "SELECT schema_name, table_name, 'TABLE' FROM duckdb_tables() "
            "WHERE database_name = ? ORDER BY schema_name, table_name",
            (alias,),
        ).fetchall()
        # 空结果是合法状态（空库/空湖仓）；仅 mssql 走 INFORMATION_SCHEMA 回退兜底
        if rows or db_type != "mssql":
            return rows
    except Exception:
        if db_type != "mssql":
            raise
    return con.execute(
        f"SELECT TABLE_SCHEMA, TABLE_NAME, TABLE_TYPE FROM mssql_scan('{alias}', "
        f"'SELECT TABLE_SCHEMA, TABLE_NAME, TABLE_TYPE FROM INFORMATION_SCHEMA.TABLES "
        f"ORDER BY TABLE_SCHEMA, TABLE_NAME')"
    ).fetchall()


def probe_columns(con: duckdb.DuckDBPyConnection, alias: str, tbl: str,
                  schema: str = "", database: str = "", db_type: str = "") -> list:
    """字段清单 [(schema, column, data_type)]；duckdb_columns() 在 SQL Server 2008 失败时回退 INFORMATION_SCHEMA。
    schema/database 非空时按限定名精确过滤；跨库（database）只能走服务端 INFORMATION_SCHEMA"""
    schema_cond = f" AND TABLE_SCHEMA = '{schema}'" if schema else ""
    if database:
        inner = (f"SELECT TABLE_SCHEMA, COLUMN_NAME, DATA_TYPE FROM {qts(database)}.INFORMATION_SCHEMA.COLUMNS "
                 f"WHERE TABLE_NAME = '{tbl}'{schema_cond} ORDER BY ORDINAL_POSITION")
        return con.execute(
            f"SELECT TABLE_SCHEMA, COLUMN_NAME, DATA_TYPE FROM mssql_scan('{alias}', '{tsql_literal(inner)}')"
        ).fetchall()
    try:
        sql = ("SELECT schema_name, column_name, data_type FROM duckdb_columns() "
               "WHERE database_name = ? AND table_name = ?")
        params = [alias, tbl]
        if schema:
            sql += " AND schema_name = ?"
            params.append(schema)
        return con.execute(sql + " ORDER BY schema_name, column_index", params).fetchall()
    except Exception:
        if db_type != "mssql":
            raise
        inner = ("SELECT TABLE_SCHEMA, COLUMN_NAME, DATA_TYPE FROM INFORMATION_SCHEMA.COLUMNS "
                 f"WHERE TABLE_NAME = '{tbl}'{schema_cond} ORDER BY ORDINAL_POSITION")
        return con.execute(
            f"SELECT TABLE_SCHEMA, COLUMN_NAME, DATA_TYPE FROM mssql_scan('{alias}', '{tsql_literal(inner)}')"
        ).fetchall()


def probe_column_meta(con: duckdb.DuckDBPyConnection, row, tbl: str,
                      schema: str = "", database: str = "") -> dict:
    """字段元数据 {列名: (data_type, comment)}。
    注释以人工填写为准（任务配置里的字段说明，见 transform_sources.column_descriptions），
    这里仅透传数据库自带注释（若有），一般为空"""
    out: dict = {}
    try:
        sql = ("SELECT column_name, data_type, comment FROM duckdb_columns() "
               "WHERE database_name = 'srcdb' AND table_name = ?")
        params = [tbl]
        if schema:
            sql += " AND schema_name = ?"
            params.append(schema)
        for name, ty, cm in con.execute(sql + " ORDER BY column_index", params).fetchall():
            out[name] = (ty or "", cm or "")
    except Exception:
        pass
    return out


def default_schema(row) -> str:
    """连接的默认 schema（MySQL 为 DSN 中的 database）"""
    t = row["type"]
    dsn = render_env(row["dsn"])
    if t == "mysql":
        m = re.search(r"database=([^\s;]+)", dsn, re.IGNORECASE)
        return m.group(1) if m else ""
    if t == "ducklake":
        return "main"   # DuckLake 默认 schema
    if t == "file":
        return "main"   # 文件数据集默认 schema
    return "public" if t == "postgres" else ("dbo" if t == "mssql" else "")


def conn_default_db(row) -> str:
    """连接的默认数据库（{PREFIX}_DB 环境变量，跨库选表的默认值来源）"""
    prefix = row["env_prefix"] or infer_env_prefix(row["dsn"])
    return resolve_env_var(f"{prefix}_DB").strip()

@app.on_event("startup")
def on_startup():
    init_db()
    # 资产库迁移（幂等）：现有转换配置自动登记 SOURCE/MODEL 资产、字段说明上移
    from backend.assets import migrate_assets
    migrate_assets()
    # 湖仓维护定时清理（后台线程，按 lake_maint_schedule 每天 HH:MM 执行）
    from backend.lake import start_lake_scheduler
    start_lake_scheduler()
    # 比对作业启动清扫：遗留 RUNNING 标 INTERRUPTED + 过期产物回收
    from backend.diff_engine import mark_interrupted, purge_expired_artifacts
    mark_interrupted()
    purge_expired_artifacts()
    # 进程内存定期回收（每日定时，时刻可调）
    start_memory_cleaner()

# 托管单文件前端页面
@app.get("/")
def index():
    return FileResponse("backend/static/index.html")

# --- 登录认证 API（仅保护 Web 控制台页面，业务 API 保持无鉴权供外部调度平台调用） ---
# 认证/权限辅助（backend/authutil.py 为单一来源，transform_api / diff_api 等共用）
from backend.authutil import (   # noqa: E402
    AUTH_COOKIE, SESSION_TTL, PBKDF2_ITERATIONS, MIN_PWD_LEN,
    hash_password, verify_password, session_identity, session_user,
    api_identity, require_owner, require_admin, owner_fields,
)


def create_session(is_admin: bool = True, user_id: int | None = None) -> str:
    """创建登录会话，返回明文令牌（仅通过 HttpOnly Cookie 下发，库里只存哈希）"""
    token = secrets.token_urlsafe(32)
    now = int(time.time())
    db = get_db()
    db.execute("DELETE FROM auth_sessions WHERE expires_at <= ?", (now,))
    db.execute("INSERT INTO auth_sessions (token_hash, created_at, expires_at, user_id, is_admin) "
               "VALUES (?, ?, ?, ?, ?)",
               (hashlib.sha256(token.encode("utf-8")).hexdigest(), now, now + SESSION_TTL,
                user_id, 1 if is_admin else 0))
    db.commit()
    db.close()
    return token


def set_session_cookie(response: Response, token: str):
    response.set_cookie(AUTH_COOKIE, token, max_age=SESSION_TTL, httponly=True,
                        samesite="lax", path="/")


class SetupReq(BaseModel):
    username: str = "admin"
    password: str
    password_confirm: str = ""


class LoginReq(BaseModel):
    username: str
    password: str


class ChangePwdReq(BaseModel):
    old_password: str
    new_password: str


@app.get("/api/auth/status")
def auth_status(session: str = Cookie(default="", alias=AUTH_COOKIE)):
    """登录状态（前端启动时调用）：是否已初始化管理员、当前登录身份与权限"""
    db = get_db()
    admin = db.execute("SELECT username FROM admin_user WHERE id = 1").fetchone()
    db.close()
    ident = session_identity(session)
    return {
        "initialized": admin is not None,
        "logged_in": ident is not None,
        "username": (ident or {}).get("username") or (admin["username"] if admin else ""),
        "emp_no": (ident or {}).get("emp_no", ""),
        "is_admin": bool(ident["is_admin"]) if ident else True,
        "user_id": (ident or {}).get("user_id"),
        "must_change_password": bool((ident or {}).get("must_change_password")),
    }


@app.post("/api/auth/setup")
def auth_setup(req: SetupReq, response: Response):
    """首次登录初始化唯一管理员账号，并直接建立会话"""
    db = get_db()
    if db.execute("SELECT id FROM admin_user WHERE id = 1").fetchone():
        db.close()
        raise HTTPException(status_code=409, detail="管理员账号已初始化，请直接登录")
    username = (req.username or "").strip()
    if not username:
        db.close()
        raise HTTPException(status_code=400, detail="用户名不能为空")
    if len(req.password) < MIN_PWD_LEN:
        db.close()
        raise HTTPException(status_code=400, detail=f"密码至少 {MIN_PWD_LEN} 位")
    if req.password != req.password_confirm:
        db.close()
        raise HTTPException(status_code=400, detail="两次输入的密码不一致")
    now = time.strftime("%Y-%m-%d %H:%M:%S")
    db.execute("INSERT INTO admin_user (id, username, password_hash, created_at, updated_at) VALUES (1, ?, ?, ?, ?)",
               (username, hash_password(req.password), now, now))
    db.commit()
    db.close()
    set_session_cookie(response, create_session())
    return {"username": username}


@app.post("/api/auth/login")
def auth_login(req: LoginReq, response: Response):
    """登录：管理员用用户名，普通用户用工号（初始密码=工号）；成功后下发会话 Cookie"""
    db = get_db()
    admin = db.execute("SELECT username, password_hash FROM admin_user WHERE id = 1").fetchone()
    ident = None
    if (admin is not None
            and hmac.compare_digest(req.username.strip(), admin["username"])
            and verify_password(req.password, admin["password_hash"])):
        ident = {"username": admin["username"], "is_admin": True, "user_id": None}
    else:
        u = db.execute("SELECT id, emp_no, username, password_hash, enabled FROM app_users WHERE emp_no = ?",
                       (req.username.strip(),)).fetchone()
        if u and u["enabled"] and hmac.compare_digest(req.username.strip(), u["emp_no"]) \
                and verify_password(req.password, u["password_hash"]):
            ident = {"username": u["username"], "is_admin": False, "user_id": u["id"]}
    db.close()
    if not ident:
        time.sleep(0.5)  # 简单防暴力破解
        raise HTTPException(status_code=401, detail="工号/用户名或密码错误")
    set_session_cookie(response, create_session(is_admin=ident["is_admin"], user_id=ident["user_id"]))
    return {"username": ident["username"], "is_admin": ident["is_admin"]}


@app.post("/api/auth/logout")
def auth_logout(response: Response, session: str = Cookie(default="", alias=AUTH_COOKIE)):
    """退出登录，删除会话并清 Cookie"""
    if session:
        db = get_db()
        db.execute("DELETE FROM auth_sessions WHERE token_hash = ?",
                   (hashlib.sha256(session.encode("utf-8")).hexdigest(),))
        db.commit()
        db.close()
    response.delete_cookie(AUTH_COOKIE, path="/")
    return {"ok": True}


@app.post("/api/auth/password")
def auth_change_password(req: ChangePwdReq, session: str = Cookie(default="", alias=AUTH_COOKIE)):
    """修改密码（管理员/普通用户通用，需验证原密码），修改后其他会话全部失效"""
    ident = session_identity(session)
    if not ident:
        raise HTTPException(status_code=401, detail="未登录")
    if len(req.new_password) < MIN_PWD_LEN:
        raise HTTPException(status_code=400, detail=f"新密码至少 {MIN_PWD_LEN} 位")
    db = get_db()
    if ident["is_admin"]:
        row = db.execute("SELECT password_hash FROM admin_user WHERE id = 1").fetchone()
        if not row or not verify_password(req.old_password, row["password_hash"]):
            db.close()
            raise HTTPException(status_code=400, detail="原密码不正确")
        db.execute("UPDATE admin_user SET password_hash = ?, updated_at = ? WHERE id = 1",
                   (hash_password(req.new_password), time.strftime("%Y-%m-%d %H:%M:%S")))
    else:
        row = db.execute("SELECT password_hash FROM app_users WHERE id = ?", (ident["user_id"],)).fetchone()
        if not row or not verify_password(req.old_password, row["password_hash"]):
            db.close()
            raise HTTPException(status_code=400, detail="原密码不正确")
        db.execute("UPDATE app_users SET password_hash = ?, must_change_password = 0 WHERE id = ?",
                   (hash_password(req.new_password), ident["user_id"]))
    # 保留当前会话，其余会话作废
    cur_hash = hashlib.sha256(session.encode("utf-8")).hexdigest()
    db.execute("DELETE FROM auth_sessions WHERE token_hash != ?", (cur_hash,))
    db.commit()
    db.close()
    return {"ok": True}


# --- 用户管理 API（仅管理员：工号登录、初始密码=工号、首次登录强制改密） ---
class UserCreateReq(BaseModel):
    emp_no: str
    username: str
    password: str = ""          # 留空 = 初始密码=工号


class UserUpdateReq(BaseModel):
    username: str = ""
    enabled: bool = True


class UserResetPwdReq(BaseModel):
    password: str = ""          # 留空 = 重置为工号


@app.get("/api/users")
def list_users(session: str = Cookie(default="", alias=AUTH_COOKIE)):
    require_admin(api_identity(session))
    db = get_db()
    try:
        rows = db.execute("SELECT id, emp_no, username, enabled, must_change_password, created_at "
                          "FROM app_users ORDER BY id").fetchall()
        return [{**dict(r), "enabled": bool(r["enabled"]),
                 "must_change_password": bool(r["must_change_password"])} for r in rows]
    finally:
        db.close()


@app.post("/api/users")
def create_user(req: UserCreateReq, session: str = Cookie(default="", alias=AUTH_COOKIE)):
    require_admin(api_identity(session))
    emp_no = (req.emp_no or "").strip()
    username = (req.username or "").strip()
    if not emp_no or not username:
        raise HTTPException(status_code=400, detail="工号与用户名不能为空")
    pwd = req.password or emp_no      # 初始密码 = 工号（可短于最短长度；显式设置时才校验长度）
    if req.password and len(pwd) < MIN_PWD_LEN:
        raise HTTPException(status_code=400, detail=f"密码至少 {MIN_PWD_LEN} 位")
    db = get_db()
    try:
        if db.execute("SELECT id FROM app_users WHERE emp_no = ?", (emp_no,)).fetchone():
            raise HTTPException(status_code=409, detail=f"工号 {emp_no} 已存在")
        cur = db.execute(
            "INSERT INTO app_users (emp_no, username, password_hash, must_change_password, enabled, created_at) "
            "VALUES (?, ?, ?, 1, 1, ?)",
            (emp_no, username, hash_password(pwd), time.strftime("%Y-%m-%d %H:%M:%S")))
        db.commit()
        return {"id": cur.lastrowid, "message": f"用户 {emp_no}（{username}）创建成功，初始密码为{'工号' if not req.password else '所设密码'}"}
    finally:
        db.close()


@app.put("/api/users/{user_id}")
def update_user(user_id: int, req: UserUpdateReq, session: str = Cookie(default="", alias=AUTH_COOKIE)):
    require_admin(api_identity(session))
    db = get_db()
    try:
        u = db.execute("SELECT * FROM app_users WHERE id = ?", (user_id,)).fetchone()
        if not u:
            raise HTTPException(status_code=404, detail="用户不存在")
        db.execute("UPDATE app_users SET username = ?, enabled = ? WHERE id = ?",
                   ((req.username or "").strip() or u["username"], 1 if req.enabled else 0, user_id))
        if not req.enabled:   # 禁用即清会话
            db.execute("DELETE FROM auth_sessions WHERE user_id = ? AND is_admin = 0", (user_id,))
        db.commit()
        return {"id": user_id, "message": "用户已更新"}
    finally:
        db.close()


@app.post("/api/users/{user_id}/reset-password")
def reset_user_password(user_id: int, req: UserResetPwdReq, session: str = Cookie(default="", alias=AUTH_COOKIE)):
    require_admin(api_identity(session))
    db = get_db()
    try:
        u = db.execute("SELECT * FROM app_users WHERE id = ?", (user_id,)).fetchone()
        if not u:
            raise HTTPException(status_code=404, detail="用户不存在")
        pwd = req.password or u["emp_no"]
        if req.password and len(pwd) < MIN_PWD_LEN:
            raise HTTPException(status_code=400, detail=f"密码至少 {MIN_PWD_LEN} 位")
        db.execute("UPDATE app_users SET password_hash = ?, must_change_password = 1 WHERE id = ?",
                   (hash_password(pwd), user_id))
        db.execute("DELETE FROM auth_sessions WHERE user_id = ? AND is_admin = 0", (user_id,))
        db.commit()
        return {"message": f"用户 {u['emp_no']} 密码已重置" + ("" if req.password else "为工号")} 
    finally:
        db.close()


@app.delete("/api/users/{user_id}")
def delete_user(user_id: int, session: str = Cookie(default="", alias=AUTH_COOKIE)):
    """删除用户：其创建的连接/任务转公共（created_by 置 NULL），会话作废"""
    require_admin(api_identity(session))
    db = get_db()
    try:
        u = db.execute("SELECT * FROM app_users WHERE id = ?", (user_id,)).fetchone()
        if not u:
            raise HTTPException(status_code=404, detail="用户不存在")
        for tbl in ("connections", "tasks", "transform_tasks", "diff_definitions"):
            db.execute(f"UPDATE {tbl} SET created_by = NULL WHERE created_by = ?", (user_id,))
        db.execute("DELETE FROM auth_sessions WHERE user_id = ? AND is_admin = 0", (user_id,))
        db.execute("DELETE FROM app_users WHERE id = ?", (user_id,))
        db.commit()
        return {"message": f"用户 {u['emp_no']}（{u['username']}）已删除，其数据转为公共"}
    finally:
        db.close()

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
        item = {
            "id": r["id"],
            "name": r["name"],
            "role": r["role"],
            "type": r["type"],
            "enabled": bool(r["enabled"]),
            **conn_display(r),
            **owner_fields(r["created_by"]),
            "usage": conn_usage(db, r["id"]),
        }
        if r["type"] == "file":
            item["file_count"] = db.execute(
                "SELECT COUNT(*) FROM file_datasets WHERE conn_id = ?", (r["id"],)
            ).fetchone()[0]
        out.append(item)
    db.close()
    return out

# --- 任务与表配置 API ---
@app.get("/api/tasks")
def list_tasks():
    db = get_db()
    tasks = [dict(r) for r in db.execute("SELECT * FROM tasks").fetchall()]
    for t in tasks:
        t.update(owner_fields(t.get("created_by")))
        tbls = db.execute("SELECT * FROM task_tables WHERE task_id = ?", (t["id"],)).fetchall()
        t["tables"] = [
            {
                **dict(x),
                "pk": json.loads(x["pk_cols"]),
                "columns": json.loads(x["columns"]),
                "enabled": bool(x["enabled"]),
                "create_cci": bool(x["create_cci"]),
                "create_pk_index": bool(x["create_pk_index"]),
            }
            for x in tbls
        ]
    db.close()
    return tasks

# --- 触发限流 / 并发保护（防调度风暴） ---
# 规则：
#   1. 并发保护（始终生效，force 也不绕过）：同一任务同一时刻只允许一个运行实例，
#      防止多实例抢同一个 stg_ 中转表导致 CTAS 冲突（run / reorg 共用同一槽位）；
#   2. 冷却限流（force=true 可绕过）：上一次运行成功后 10 分钟内不允许再次触发，返回 429；
#      上一次运行失败则允许立即重试（不占用冷却额度）。
# 状态存内存（uvicorn 单进程），进程重启后自动清零。
TRIGGER_RATE_LIMIT_SECONDS = int(os.getenv("TRIGGER_RATE_LIMIT_SECONDS", "600"))

_trigger_lock = threading.Lock()
_trigger_state: dict = {}  # task_id -> {"in_flight": bool, "last_accept_ts": float, "last_outcome": str|None}


def _trigger_guard(task_id: int, force: bool):
    """触发前原子检查并占位；不满足条件抛 429。返回该任务的触发状态字典（供 _run_guarded 回写）。"""
    now = time.time()
    with _trigger_lock:
        st = _trigger_state.setdefault(
            task_id, {"in_flight": False, "last_accept_ts": 0.0, "last_outcome": None}
        )
        if st["in_flight"]:
            raise HTTPException(
                status_code=429,
                detail=f"任务 #{task_id} 正在执行中，同一任务不允许并发运行，请稍后再试",
            )
        if not force and st["last_outcome"] == "SUCCESS" and now - st["last_accept_ts"] < TRIGGER_RATE_LIMIT_SECONDS:
            wait_sec = int(TRIGGER_RATE_LIMIT_SECONDS - (now - st["last_accept_ts"])) + 1
            raise HTTPException(
                status_code=429,
                detail=f"触发过于频繁：任务 #{task_id} {TRIGGER_RATE_LIMIT_SECONDS // 60} 分钟内只允许触发一次，约 {wait_sec} 秒后可再次触发",
            )
        st["in_flight"] = True
        st["last_accept_ts"] = now
        st["last_outcome"] = None  # 运行中
        return st


def _run_guarded(func, task_id: int, st: dict, **kwargs):
    """执行运行函数并回写触发状态：成功 → 进入冷却；失败 → 允许立即重试"""
    outcome = "FAILED"
    try:
        res = func(task_id, **kwargs)
        outcome = "SUCCESS" if isinstance(res, dict) and res.get("status") == "SUCCESS" else "FAILED"
        return res
    finally:
        with _trigger_lock:
            st["in_flight"] = False
            st["last_outcome"] = outcome


# --- 触发同步 API（供 Rust 调度平台 & Web 手动触发） ---
@app.post("/api/tasks/{task_id}/run")
def trigger_task(task_id: int, background_tasks: BackgroundTasks, wait: bool = False, trigger: str = "API",
                 force: bool = False, table_id: int | None = None,
                 session: str = Cookie(default="", alias=AUTH_COOKIE)):
    # 前置校验任务存在（两种触发模式统一）；table_id 非空时校验表配置归属与启用状态
    db = get_db()
    exists = db.execute("SELECT created_by FROM tasks WHERE id = ?", (task_id,)).fetchone()
    require_owner(api_identity(session), exists["created_by"] if exists else None)
    if exists and table_id:
        tbl = db.execute(
            "SELECT enabled FROM task_tables WHERE id = ? AND task_id = ?", (table_id, task_id)
        ).fetchone()
        if not tbl:
            db.close()
            raise HTTPException(status_code=404, detail=f"表配置 ID={table_id} 不属于任务 #{task_id}")
        if not tbl["enabled"]:
            db.close()
            raise HTTPException(status_code=400, detail=f"表配置 ID={table_id} 已禁用，不能单独触发")
    db.close()
    if not exists:
        raise HTTPException(status_code=404, detail=f"任务 ID={task_id} 不存在")

    st = _trigger_guard(task_id, force)  # 限流检查 + 并发占位（原子）

    if wait:
        # 阻塞模式：给 Rust 调度平台用
        res = _run_guarded(run_task, task_id, st, trigger_by=trigger, table_id=table_id)
        if res["status"] != "SUCCESS":
            raise HTTPException(status_code=500, detail=res)
        return res
    else:
        # 异步模式：给 Web 页面点击“立即同步”用
        background_tasks.add_task(_run_guarded, run_task, task_id, st, trigger_by="MANUAL", table_id=table_id)
        return {"message": f"Task #{task_id} started in background"}


# --- CCI 索引重组子任务（仅 SQL Server 目标库，可单独调用 / 单独看日志） ---
@app.post("/api/tasks/{task_id}/reorg")
def trigger_reorg(task_id: int, background_tasks: BackgroundTasks,
                  wait: bool = False, trigger: str = "API", table_id: int | None = None, force: bool = False,
                  session: str = Cookie(default="", alias=AUTH_COOKIE)):
    db = get_db()
    row = db.execute(
        "SELECT c.type AS target_type, t.created_by FROM tasks t JOIN connections c ON c.id = t.target_id WHERE t.id = ?",
        (task_id,),
    ).fetchone()
    db.close()
    if not row:
        raise HTTPException(status_code=404, detail=f"任务 ID={task_id} 不存在")
    require_owner(api_identity(session), row["created_by"])
    if row["target_type"] != "mssql":
        raise HTTPException(status_code=400, detail="CCI 索引重组仅支持 SQL Server 目标库")

    st = _trigger_guard(task_id, force)  # 限流检查 + 并发占位（原子，与 run 共用槽位）

    if wait:
        # 阻塞模式：给 Rust 调度平台用
        try:
            res = _run_guarded(run_reorg, task_id, st, trigger_by=trigger, table_id=table_id)
        except ValueError as e:
            raise HTTPException(status_code=400, detail=str(e))
        if res["status"] != "SUCCESS":
            raise HTTPException(status_code=500, detail=res)
        return res
    else:
        # 异步模式：给 Web 页面“执行重组”按钮用
        background_tasks.add_task(_run_guarded, run_reorg, task_id, st, trigger_by="MANUAL", table_id=table_id)
        return {"message": f"Task #{task_id} CCI reorg started in background"}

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


@app.delete("/api/tasks/{task_id}/runs/{run_id}")
def delete_run(task_id: int, run_id: int):
    """删除单条同步历史（含单表明细），便于开发阶段清理测试日志"""
    db = get_db()
    row = db.execute("SELECT status FROM task_runs WHERE id = ? AND task_id = ?", (run_id, task_id)).fetchone()
    if not row:
        db.close()
        raise HTTPException(status_code=404, detail="同步历史不存在")
    if row["status"] == "RUNNING":
        db.close()
        raise HTTPException(status_code=409, detail="该批次正在执行中，无法删除")
    db.execute("DELETE FROM task_run_details WHERE run_id = ?", (run_id,))
    db.execute("DELETE FROM perf_timings WHERE run_id = ? AND kind != 'TRANSFORM'", (run_id,))
    db.execute("DELETE FROM task_runs WHERE id = ?", (run_id,))
    db.commit()
    db.close()
    return {"ok": True, "deleted": 1}


@app.delete("/api/tasks/{task_id}/runs")
def clear_runs(task_id: int):
    """清空任务的全部同步历史（正在执行中的批次保留）"""
    db = get_db()
    rows = db.execute("SELECT id FROM task_runs WHERE task_id = ? AND status != 'RUNNING'", (task_id,)).fetchall()
    ids = [r["id"] for r in rows]
    if ids:
        marks = ",".join("?" * len(ids))
        db.execute(f"DELETE FROM task_run_details WHERE run_id IN ({marks})", ids)
        db.execute(f"DELETE FROM perf_timings WHERE run_id IN ({marks}) AND kind != 'TRANSFORM'", ids)
        db.execute(f"DELETE FROM task_runs WHERE id IN ({marks})", ids)
    db.commit()
    db.close()
    return {"ok": True, "deleted": len(ids)}


@app.delete("/api/tasks/{task_id}")
def delete_task(task_id: int, session: str = Cookie(default="", alias=AUTH_COOKIE)):
    """删除同步任务：连带表配置与全部运行历史（不可恢复）。
    正在运行或被转换任务（前置任务 / 输入上游关联）引用时拒绝（409）"""
    db = get_db()
    try:
        task = db.execute("SELECT * FROM tasks WHERE id = ?", (task_id,)).fetchone()
        if not task:
            raise HTTPException(status_code=404, detail=f"任务 ID={task_id} 不存在")
        require_owner(api_identity(session), task["created_by"])
    finally:
        db.close()
    # 运行中禁止删除（与触发限流共用槽位状态）
    with _trigger_lock:
        st = _trigger_state.get(task_id)
        if st and st["in_flight"]:
            raise HTTPException(status_code=409, detail="任务正在执行中，不能删除")
    db = get_db()
    try:
        # 被转换任务引用保护（前置任务 / 输入上游血缘）
        refs = []
        for r in db.execute("SELECT id, name, prerequisites FROM transform_tasks").fetchall():
            for p in (json.loads(r["prerequisites"] or "[]") if r["prerequisites"] else []):
                if p.get("kind") == "sync" and int(p.get("task_id") or 0) == task_id:
                    refs.append(f"转换任务 #{r['id']} `{r['name']}`（前置任务）")
                    break
        for r in db.execute("SELECT task_id, alias, upstream_ref FROM transform_sources "
                            "WHERE upstream_kind = 'sync'").fetchall():
            if int((json.loads(r["upstream_ref"] or "{}")).get("task_id") or 0) == task_id:
                tname = db.execute("SELECT name FROM transform_tasks WHERE id = ?", (r["task_id"],)).fetchone()
                refs.append(f"转换任务 #{r['task_id']} `{tname['name'] if tname else ''}`（输入 `{r['alias']}` 上游）")
        if refs:
            raise HTTPException(status_code=409,
                                detail=f"任务被以下引用，不能删除：{'；'.join(refs)}（请先解除引用）")
        # 连带清理：运行明细 / 阶段耗时 / 运行批次 / 表配置 / 任务
        db.execute("DELETE FROM task_run_details WHERE run_id IN "
                   "(SELECT id FROM task_runs WHERE task_id = ?)", (task_id,))
        db.execute("DELETE FROM perf_timings WHERE task_id = ? AND kind IN ('SYNC', 'REORG')", (task_id,))
        db.execute("DELETE FROM task_runs WHERE task_id = ?", (task_id,))
        db.execute("DELETE FROM task_tables WHERE task_id = ?", (task_id,))
        db.execute("DELETE FROM tasks WHERE id = ?", (task_id,))
        db.commit()
    finally:
        db.close()
    return {"message": f"同步任务 #{task_id} `{task['name']}` 已删除（含表配置与全部运行历史）"}


class CreateConnReq(BaseModel):
    name: str
    role: str            # 'source' | 'target'
    type: str            # 'mysql' | 'mssql' | 'postgres' | 'ducklake'
    env_prefix: str      # 例如: MYSQL_CRM, MSSQL_DW2
    host: str
    port: str
    user: str
    password: str
    database: str
    schema_name: str = ""
    encrypt: bool = True # False 写入 Encrypt=false（SQL Server 2008 及以下版本）
    data_path: str = ""  # ducklake：Parquet 数据文件目录

class ToggleConnReq(BaseModel):
    enabled: bool

class ToggleTableReq(BaseModel):
    enabled: bool

@app.patch("/api/task-tables/{table_id}")
def toggle_table(table_id: int, req: ToggleTableReq, session: str = Cookie(default="", alias=AUTH_COOKIE)):
    db = get_db()
    owner = db.execute("SELECT t.created_by FROM task_tables tt JOIN tasks t ON t.id = tt.task_id "
                       "WHERE tt.id = ?", (table_id,)).fetchone()
    require_owner(api_identity(session), owner["created_by"] if owner else None)
    db.execute("UPDATE task_tables SET enabled = ? WHERE id = ?", (1 if req.enabled else 0, table_id))
    db.commit()
    db.close()
    return {"id": table_id, "enabled": req.enabled}


@app.delete("/api/task-tables/{table_id}")
def delete_task_table(table_id: int, session: str = Cookie(default="", alias=AUTH_COOKIE)):
    """删除表配置行：连带清理该表的运行日志明细（批次级日志保留）"""
    db = get_db()
    try:
        tbl = db.execute("SELECT * FROM task_tables WHERE id = ?", (table_id,)).fetchone()
        if not tbl:
            raise HTTPException(status_code=404, detail="表配置不存在")
        owner = db.execute("SELECT created_by FROM tasks WHERE id = ?", (tbl["task_id"],)).fetchone()
        require_owner(api_identity(session), owner["created_by"] if owner else None)
        # 运行日志明细按「源表 -> 目标表」标签记录（engine 写入时做过 norm_ident）
        label = f"{norm_ident(tbl['src_table'])} -> {norm_ident(tbl['dst_table'])}"
        n = db.execute(
            "DELETE FROM task_run_details WHERE table_name = ? AND run_id IN "
            "(SELECT id FROM task_runs WHERE task_id = ?)",
            (label, tbl["task_id"])).rowcount
        db.execute("DELETE FROM task_tables WHERE id = ?", (table_id,))
        db.commit()
        return {"id": table_id, "message": f"表配置已删除，连带清理 {n} 条运行日志"}
    finally:
        db.close()


@app.post("/api/connections")
def create_connection(req: CreateConnReq, session: str = Cookie(default="", alias=AUTH_COOKIE)):
    ident = api_identity(session)
    prefix = req.env_prefix.strip().upper()
    if req.type == "file":
        prefix = "FILESET"   # 文件数据集无 .env 凭据，固定前缀占位
    elif not re.match(r"^[A-Z][A-Z0-9_]*$", prefix):
        raise HTTPException(status_code=400, detail="环境变量前缀只能包含大写字母、数字和下划线，且以字母开头")

    # 1. 安全回写到 .env（quote_mode="always" 自动加单引号，防止密码里的 $ 被截断）
    if req.role == "target" and not req.schema_name.strip():
        raise HTTPException(status_code=400, detail="目标库连接必须填写 Schema")
    if req.type == "ducklake" and not req.data_path.strip():
        raise HTTPException(status_code=400, detail="DuckLake 连接必须填写 DATA_PATH（Parquet 数据目录）")
    if req.type != "file":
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
    dsn = build_dsn_template(req.type, prefix, encrypt=req.encrypt)
    schema_tpl = f"${{{prefix}_SCHEMA}}" if req.schema_name.strip() else ""

    # 3. 写入 SQLite
    db = get_db()
    cur = db.execute(
        "INSERT INTO connections (name, role, type, dsn, schema_name, env_prefix, data_path, enabled, created_by) "
        "VALUES (?, ?, ?, ?, ?, ?, ?, 1, ?)",
        (req.name.strip(), req.role, req.type, dsn, schema_tpl, prefix,
         req.data_path.strip() if req.type == "ducklake" else "",
         ident["user_id"] if ident and not ident["is_admin"] else None),
    )
    new_id = cur.lastrowid
    db.commit()
    db.close()
    return {"id": new_id, "message": "连接已创建并回写至 .env"}


class UpdateConnReq(BaseModel):
    name: str
    type: str            # 'mysql' | 'mssql' | 'postgres' | 'ducklake'
    host: str
    port: str
    user: str
    password: str = ""   # 留空表示不修改原密码
    database: str
    schema_name: str = ""
    encrypt: bool = True # False 写入 Encrypt=false（SQL Server 2008 及以下版本）
    data_path: str = ""  # ducklake：Parquet 数据文件目录


@app.put("/api/connections/{conn_id}")
def update_connection(conn_id: int, req: UpdateConnReq, session: str = Cookie(default="", alias=AUTH_COOKIE)):
    db = get_db()
    conn_row = db.execute("SELECT * FROM connections WHERE id = ?", (conn_id,)).fetchone()
    if not conn_row:
        db.close()
        raise HTTPException(status_code=404, detail="连接不存在")
    require_owner(api_identity(session), conn_row["created_by"])

    prefix = conn_row["env_prefix"] or infer_env_prefix(conn_row["dsn"])
    if not prefix:
        db.close()
        raise HTTPException(status_code=400, detail="该连接缺少环境变量前缀，无法编辑，请删除后重建")

    if conn_row["role"] == "target" and not req.schema_name.strip():
        db.close()
        raise HTTPException(status_code=400, detail="目标库连接必须填写 Schema")
    if req.type == "ducklake" and not req.data_path.strip():
        db.close()
        raise HTTPException(status_code=400, detail="DuckLake 连接必须填写 DATA_PATH（Parquet 数据目录）")

    # 1. 回写 .env（密码留空则保持不变；file 文件数据集无凭据不写）
    if req.type != "file":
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
    dsn = build_dsn_template(req.type, prefix, encrypt=req.encrypt)
    schema_tpl = f"${{{prefix}_SCHEMA}}" if req.schema_name.strip() else ""
    db.execute(
        "UPDATE connections SET name = ?, type = ?, dsn = ?, schema_name = ?, data_path = ? WHERE id = ?",
        (req.name.strip(), req.type, dsn, schema_tpl,
         req.data_path.strip() if req.type == "ducklake" else "", conn_id),
    )
    db.commit()
    usage = conn_usage(db, conn_id)
    db.close()
    return {"id": conn_id, "message": "连接已更新并回写至 .env", "usage": usage}


@app.delete("/api/connections/{conn_id}")
def delete_connection(conn_id: int, force: bool = False, session: str = Cookie(default="", alias=AUTH_COOKIE)):
    db = get_db()
    conn_row = db.execute("SELECT * FROM connections WHERE id = ?", (conn_id,)).fetchone()
    if not conn_row:
        db.close()
        raise HTTPException(status_code=404, detail="连接不存在")
    require_owner(api_identity(session), conn_row["created_by"])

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
def toggle_connection(conn_id: int, req: ToggleConnReq, session: str = Cookie(default="", alias=AUTH_COOKIE)):
    db = get_db()
    conn_row = db.execute("SELECT * FROM connections WHERE id = ?", (conn_id,)).fetchone()
    if not conn_row:
        db.close()
        raise HTTPException(status_code=404, detail="连接不存在")
    require_owner(api_identity(session), conn_row["created_by"])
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
            apply_mssql_settings(con)
            attach_mssql_db(con, dsn, "test_db")
        elif c_type == "postgres":
            con.execute("INSTALL postgres; LOAD postgres;")
            con.execute(f"ATTACH '{dsn}' AS test_db (TYPE POSTGRES);")
        elif c_type == "ducklake":
            from backend.engine import attach_ducklake, lake_data_path
            attach_ducklake(con, dsn, lake_data_path(conn_row), "test_db")
            # 目录连通 + 湖仓元数据可读（不写入）
            con.execute("SELECT * FROM ducklake_settings('test_db') LIMIT 1;")
        elif c_type == "file":
            from backend.engine import attach_file_dataset
            attach_file_dataset(con, conn_row, "test_db")
        ms = int((time.time() - start) * 1000)
        return {"ok": True, "message": f"连接正常 ({ms}ms)"}
    except Exception as e:
        return {"ok": False, "message": f"连接失败: {e}"}
    finally:
        con.close()


# --- 系统参数配置 API（系统管理 → 参数配置，需登录） ---

class SystemSettingsReq(BaseModel):
    mssql_query_timeout: int = 300       # mssql 扩展查询静默超时（秒），0=不限
    extract_retry_count: int = 2         # 源库抽取遇连接类错误的重抽次数，0=关闭
    extract_retry_interval: int = 30     # 重抽间隔（秒）
    memory_cleanup_at: str = "04:00"     # 内存回收时刻（HH:MM 每日一次，留空禁用）


@app.get("/api/system/settings")
def get_system_settings(session: str = Cookie(default="", alias=AUTH_COOKIE)):
    if not session_user(session):
        raise HTTPException(status_code=401, detail="请先登录")
    return {
        "mssql_query_timeout": int(get_setting("mssql_query_timeout", "300")),
        "extract_retry_count": int(get_setting("extract_retry_count", "2")),
        "extract_retry_interval": int(get_setting("extract_retry_interval", "30")),
        "memory_cleanup_at": get_setting("memory_cleanup_at", "04:00"),
    }


@app.put("/api/system/settings")
def set_system_settings(req: SystemSettingsReq, session: str = Cookie(default="", alias=AUTH_COOKIE)):
    if not session_user(session):
        raise HTTPException(status_code=401, detail="请先登录")
    if not (0 <= req.mssql_query_timeout <= 86400):
        raise HTTPException(status_code=400, detail="mssql 查询超时须在 0~86400 秒之间（0=不限）")
    if not (0 <= req.extract_retry_count <= 10):
        raise HTTPException(status_code=400, detail="抽取重试次数须在 0~10 之间（0=关闭重试）")
    if not (0 <= req.extract_retry_interval <= 3600):
        raise HTTPException(status_code=400, detail="抽取重试间隔须在 0~3600 秒之间")
    at = (req.memory_cleanup_at or "").strip()
    if at:
        import re as _re
        if not _re.match(r"^([01]?\d|2[0-3]):[0-5]\d$", at):
            raise HTTPException(status_code=400, detail="内存回收时刻须为 HH:MM（如 04:00），留空禁用")
    set_setting("mssql_query_timeout", req.mssql_query_timeout)
    set_setting("extract_retry_count", req.extract_retry_count)
    set_setting("extract_retry_interval", req.extract_retry_interval)
    set_setting("memory_cleanup_at", at)
    return {"message": "系统参数已保存（下次任务运行生效）"}


# --- 进程内存定期回收（每日定时，时刻可调；对运行中的任务/查询无影响） ---
def _rss_mb() -> float:
    try:
        for line in open("/proc/self/status"):
            if line.startswith("VmRSS:"):
                return int(line.split()[1]) / 1024
    except Exception:
        pass
    return 0.0


def run_memory_cleanup() -> dict:
    """内存回收：①回收空闲超时的工作台会话 ②gc ③malloc_trim 归还 glibc 空闲堆。
    安全性：gc 只回收无引用的垃圾对象（运行中的任务持有引用不受影响）；
    malloc_trim 只归还已释放的堆页；会话回收仅限空闲超时且非执行中的会话。
    长期运行的进程因 DuckDB 会话峰值 + glibc 碎片出现内存棘轮，本操作把水位拉回"""
    import gc as _gc
    import ctypes
    from backend.workbench import sweep_sessions
    before = _rss_mb()
    n_sessions = sweep_sessions()
    _gc.collect()
    trimmed = False
    try:
        ctypes.CDLL("libc.so.6").malloc_trim(0)
        trimmed = True
    except Exception:
        pass
    after = _rss_mb()
    return {"before_mb": round(before, 1), "after_mb": round(after, 1),
            "freed_mb": round(before - after, 1), "sessions_reaped": n_sessions, "trimmed": trimmed}


def start_memory_cleaner():
    """每日定时内存回收线程：时刻取 app_settings.memory_cleanup_at（HH:MM，留空禁用）。
    设置改动每个循环生效（无需重启）；同一天至多执行一次"""
    def loop():
        last_day = ""
        while True:
            try:
                at = (get_setting("memory_cleanup_at", "04:00") or "").strip()
                now = datetime.now()
                day = now.strftime("%Y-%m-%d")
                if at and now.strftime("%H:%M") == at and last_day != day:
                    last_day = day
                    r = run_memory_cleanup()
                    print(f"[{now.strftime('%Y-%m-%d %H:%M:%S')}] INFO  定时内存回收："
                          f"RSS {r['before_mb']}MB → {r['after_mb']}MB（释放 {r['freed_mb']}MB，"
                          f"回收空闲会话 {r['sessions_reaped']} 个）", flush=True)
            except Exception as e:
                print(f"定时内存回收失败: {e}", flush=True)
            time.sleep(20)
    threading.Thread(target=loop, daemon=True, name="memory-cleaner").start()


@app.post("/api/system/memory-cleanup")
def trigger_memory_cleanup(session: str = Cookie(default="", alias=AUTH_COOKIE)):
    """手动触发内存回收（系统管理页「立即回收」按钮），返回回收效果"""
    ident = api_identity(session)
    require_admin(ident)
    return run_memory_cleanup()


# --- 引擎管理 API（版本信息） ---
def _app_version() -> str:
    """应用版本号（VERSION 文件为单一来源，与 git tag 对应；仅用户要求时升版）"""
    try:
        with open(os.path.join(os.path.dirname(os.path.dirname(os.path.abspath(__file__))), "VERSION")) as f:
            return f.read().strip()
    except Exception:
        return ""


@app.get("/api/version")
def app_version():
    return {"version": _app_version()}


@app.get("/api/engine/info")
def engine_info():
    """引擎运行环境信息：DuckDB / 数据库扩展 / Python 依赖包版本"""
    import platform
    from importlib.metadata import version as pkg_version, PackageNotFoundError

    con = duckdb.connect()
    try:
        ext_rows = con.execute(
            "SELECT extension_name, extension_version, install_mode "
            "FROM duckdb_extensions() WHERE installed ORDER BY extension_name"
        ).fetchall()
    finally:
        con.close()

    packages = []
    for p in ("fastapi", "uvicorn", "duckdb", "python-dotenv", "pymssql", "pydantic"):
        try:
            packages.append({"name": p, "version": pkg_version(p)})
        except PackageNotFoundError:
            packages.append({"name": p, "version": "未安装"})

    return {
        "app_version": _app_version(),
        "duckdb_version": duckdb.__version__,
        "python_version": platform.python_version(),
        "os": f"{platform.system()} {platform.release()}",
        "extensions": [
            {"name": n, "version": v,
             "mode": "静态内置" if m == "STATICALLY_LINKED" else "仓库安装"}
            for n, v, m in ext_rows
        ],
        "packages": packages,
    }


@app.get("/api/engine/capabilities")
def engine_capabilities():
    """运行时能力探测（P0 基线）：实际版本组合与 ducklake 函数可用性，
    供 DuckLake Manager 按版本适配能力，禁止按官方最新文档硬编码 SQL"""
    import platform
    con = duckdb.connect()
    caps = {"ducklake_functions": [], "ducklake_loaded": False}
    try:
        con.execute("INSTALL ducklake; LOAD ducklake;")
        caps["ducklake_loaded"] = True
        caps["ducklake_functions"] = [
            r[0] for r in con.execute(
                "SELECT DISTINCT function_name FROM duckdb_functions() "
                "WHERE function_name LIKE 'ducklake%' ORDER BY 1").fetchall()]
    except Exception as e:
        caps["ducklake_error"] = str(e)[:200]
    finally:
        con.close()
    fns = set(caps["ducklake_functions"])
    try:
        from backend.diff_dataset import DATASET_KINDS
    except Exception:
        DATASET_KINDS = ["table", "sql", "file", "snapshot"]
    return {
        "app_version": _app_version(),
        "duckdb_version": duckdb.__version__,
        "python_version": platform.python_version(),
        "platform": "linux/amd64",
        "dataset_kinds": DATASET_KINDS,
        "ducklake": {
            **caps,
            "time_travel": "ducklake_scan" in fns,
            "change_feed": "ducklake_table_changes" in fns,
            "snapshots": "ducklake_snapshots" in fns,
            "maintenance": sorted(fns & {
                "ducklake_expire_snapshots", "ducklake_cleanup_old_files",
                "ducklake_delete_orphaned_files", "ducklake_merge_adjacent_files",
                "ducklake_rewrite_data_files", "ducklake_flush_inlined_data"}),
            "capacity": sorted(fns & {"ducklake_table_info", "ducklake_list_files",
                                      "ducklake_current_snapshot"}),
        },
    }


# --- 系统管理 API：配置备份 / 恢复（Web 登录会话鉴权，运行日志不随备份） ---
BACKUP_FORMAT = "duckdb-engine-backup"
BACKUP_VERSION = 1
ENV_SUFFIXES = ("HOST", "PORT", "USER", "PASSWORD", "DB", "SCHEMA")


def _require_session(session: str) -> str:
    """备份/恢复属管理操作，需管理员会话（业务调度 API 保持无鉴权不变）"""
    ident = api_identity(session)
    require_admin(ident)
    return ident["username"]


def _backup_conn_dict(r) -> dict:
    return {
        "id": r["id"], "name": r["name"], "role": r["role"], "type": r["type"],
        "dsn": r["dsn"], "schema_name": r["schema_name"] or "",
        "env_prefix": r["env_prefix"] or "", "enabled": int(r["enabled"] or 0),
        "data_path": r["data_path"] or "",
    }


def _backup_tf_source_dict(s) -> dict:
    return {
        "id": s["id"], "alias": s["alias"], "datasource_id": s["datasource_id"],
        "source_ref": s["source_ref"], "is_query": bool(s["is_query"]),
        "read_mode": s["read_mode"], "columns": json.loads(s["columns"] or "[]"),
        "filter_sql": s["filter_sql"] or "", "filter_note": s["filter_note"] if "filter_note" in s.keys() else "",
        "asset_id": s["asset_id"] if "asset_id" in s.keys() else None,
        "decode_columns": json.loads(s["decode_columns"] or "[]"),
        "column_descriptions": json.loads(s["column_descriptions"] or "{}"),
        "description": s["description"] or "",
    }


def _backup_tf_model_dict(m) -> dict:
    return {
        "id": m["id"], "seq": m["seq"], "model_key": m["model_key"], "name": m["name"] or "",
        "description": m["description"] or "", "sql_text": m["sql_text"],
        "datasource_id": m["datasource_id"], "schema_name": m["schema_name"] or "",
        "table_name": m["table_name"], "write_mode": m["write_mode"],
        "key_columns": json.loads(m["key_columns"] or "[]"),
        "allow_empty": bool(m["allow_empty"]), "with_audit": bool(m["with_audit"]),
    }


def _backup_asset_dict(a, columns: list) -> dict:
    return {
        "id": a["id"], "asset_type": a["asset_type"] or "SOURCE", "name": a["name"],
        "datasource_id": a["datasource_id"], "schema_name": a["schema_name"] or "",
        "source_ref": a["source_ref"], "is_query": bool(a["is_query"]),
        "description": a["description"] or "",
        "producer_task_id": a["producer_task_id"], "producer_model_key": a["producer_model_key"] or "",
        "columns": columns,
    }


def _backup_table_dict(t) -> dict:
    return {
        "id": t["id"], "src_table": t["src_table"], "dst_table": t["dst_table"],
        "mode": t["mode"], "pk_cols": json.loads(t["pk_cols"] or "[]"),
        "cursor_col": t["cursor_col"] or "", "lookback_minutes": int(t["lookback_minutes"] or 0),
        "columns": json.loads(t["columns"] or "[]"), "description": t["description"] or "",
        "create_cci": bool(t["create_cci"]), "create_pk_index": bool(t["create_pk_index"]),
        "enabled": bool(t["enabled"]),
    }


@app.get("/api/backup/export")
def backup_export(sources: bool = True, targets: bool = True, tasks: bool = True,
                  transform: bool = True, with_secrets: bool = True,
                  session: str = Cookie(default="", alias=AUTH_COOKIE)):
    """导出配置备份（JSON 文件下载）：可选源库/目标库/同步任务（含表配置）/转换任务（含输入与模型），
    运行日志与版本历史不随备份。with_secrets=true 时附带 .env 凭据（含明文密码，需妥善保管）"""
    _require_session(session)
    if not (sources or targets or tasks or transform):
        raise HTTPException(status_code=400, detail="请至少选择一个备份范围")

    db = get_db()
    conn_rows = []
    if sources or targets:
        roles = [r for r, on in (("source", sources), ("target", targets)) if on]
        marks = ",".join("?" * len(roles))
        conn_rows = db.execute(
            f"SELECT * FROM connections WHERE role IN ({marks}) ORDER BY role, id", roles
        ).fetchall()
    task_rows, table_rows = [], []
    if tasks:
        task_rows = db.execute("SELECT * FROM tasks ORDER BY id").fetchall()
        table_rows = db.execute("SELECT * FROM task_tables ORDER BY task_id, id").fetchall()
    tf_tasks, tf_sources, tf_models = [], [], []
    asset_rows, asset_cols = [], []
    if transform:
        tf_tasks = db.execute("SELECT * FROM transform_tasks ORDER BY id").fetchall()
        tf_sources = db.execute("SELECT * FROM transform_sources ORDER BY task_id, id").fetchall()
        tf_models = db.execute("SELECT * FROM transform_models ORDER BY task_id, seq, id").fetchall()
        asset_rows = db.execute("SELECT * FROM data_assets ORDER BY id").fetchall()
        asset_cols = db.execute("SELECT * FROM data_asset_columns ORDER BY asset_id, id").fetchall()
    db.close()

    tf_src_by_task, tf_model_by_task = {}, {}
    for s in tf_sources:
        tf_src_by_task.setdefault(s["task_id"], []).append(_backup_tf_source_dict(s))
    for m in tf_models:
        tf_model_by_task.setdefault(m["task_id"], []).append(_backup_tf_model_dict(m))
    cols_by_asset = {}
    for c in asset_cols:
        cols_by_asset.setdefault(c["asset_id"], []).append(
            {"column_name": c["column_name"], "data_type": c["data_type"] or "",
             "description": c["description"] or ""})

    tbls_by_task = {}
    for t in table_rows:
        tbls_by_task.setdefault(t["task_id"], []).append(_backup_table_dict(t))
    payload = {
        "format": BACKUP_FORMAT,
        "version": BACKUP_VERSION,
        "exported_at": time.strftime("%Y-%m-%d %H:%M:%S"),
        "scope": {"sources": sources, "targets": targets, "tasks": tasks, "transform": transform},
        "with_secrets": with_secrets,
        "connections": [_backup_conn_dict(r) for r in conn_rows],
        "tasks": [
            {
                "id": t["id"], "name": t["name"], "description": t["description"] or "",
                "source_id": t["source_id"], "target_id": t["target_id"],
                "dst_prefix": t["dst_prefix"] or "ods_",
                "tables": tbls_by_task.get(t["id"], []),
            }
            for t in task_rows
        ],
        "transform_tasks": [
            {
                "id": t["id"], "name": t["name"], "description": t["description"] or "",
                "enabled": bool(t["enabled"]), "resources": json.loads(t["resources"] or "{}"),
                "sources": tf_src_by_task.get(t["id"], []),
                "models": tf_model_by_task.get(t["id"], []),
            }
            for t in tf_tasks
        ],
        "data_assets": [_backup_asset_dict(a, cols_by_asset.get(a["id"], [])) for a in asset_rows],
    }
    if with_secrets and conn_rows:
        # 连接凭据只存于 .env：按各连接的环境变量前缀收集（备份文件将含明文密码）
        env_all = dotenv_values(ENV_PATH)
        env = {}
        for r in conn_rows:
            prefix = r["env_prefix"] or infer_env_prefix(r["dsn"])
            for k, v in env_all.items():
                if v is not None and prefix and k.startswith(f"{prefix}_"):
                    env[k] = v
        # Git 同步配置（.env 里的 GIT_*，随备份迁移）
        for k, v in env_all.items():
            if v is not None and k.startswith("GIT_"):
                env[k] = v
        payload["env"] = env

    fname = f"duckdb-engine-backup-{time.strftime('%Y%m%d-%H%M%S')}.json"
    return Response(
        content=json.dumps(payload, ensure_ascii=False, indent=2),
        media_type="application/json",
        headers={"Content-Disposition": f'attachment; filename="{fname}"'},
    )


@app.post("/api/backup/restore")
def backup_restore(payload: dict, session: str = Cookie(default="", alias=AUTH_COOKIE)):
    """恢复配置备份（整体覆盖）：备份文件里含的任务/连接类别将整体替换现有配置；
    运行日志不随备份，被删除任务的历史日志一并清理（保留任务的日志跟随 ID 保留）。
    校验不通过时整体拒绝、不做任何修改（all-or-nothing）"""
    _require_session(session)
    if not isinstance(payload, dict) or payload.get("format") != BACKUP_FORMAT:
        raise HTTPException(status_code=400, detail="不是有效的备份文件（format 标识不符）")
    if payload.get("version") != BACKUP_VERSION:
        raise HTTPException(status_code=400,
                            detail=f"备份版本 {payload.get('version')} 不受支持（当前支持 v{BACKUP_VERSION}）")

    conns = payload.get("connections") or []
    tasks_p = payload.get("tasks") or []
    tf_p = payload.get("transform_tasks") or []
    env_p = payload.get("env") or {}
    if not conns and not tasks_p and not tf_p:
        raise HTTPException(status_code=400, detail="备份文件不含可恢复的配置（连接、任务与转换任务均为空）")
    roles = {c.get("role") for c in conns}
    if not roles <= {"source", "target"}:
        raise HTTPException(status_code=400, detail="备份文件包含非法的连接角色")

    db = get_db()
    cur_conns = db.execute("SELECT * FROM connections").fetchall()
    cur_tasks = db.execute("SELECT * FROM tasks").fetchall()
    cur_tf = db.execute("SELECT * FROM transform_tasks").fetchall()
    cur_tf_srcs = db.execute("SELECT * FROM transform_sources").fetchall()
    cur_tf_models = db.execute("SELECT * FROM transform_models").fetchall()

    # --- 恢复前完整性校验（不通过则整体拒绝） ---
    replaced_roles = roles          # 将被备份内容整体替换的角色
    final_ids = {
        r: ({c["id"] for c in conns if c.get("role") == r} if r in replaced_roles
            else {c["id"] for c in cur_conns if c["role"] == r})
        for r in ("source", "target")
    }
    final_all = final_ids["source"] | final_ids["target"]

    def _tf_refs(t: dict) -> list:
        """转换任务引用的连接 ID（输入源 + 模型输出）"""
        out = [(f"输入「{s.get('alias')}」", s.get("datasource_id")) for s in (t.get("sources") or [])]
        out += [(f"模型「{m.get('model_key')}」输出", m.get("datasource_id")) for m in (t.get("models") or [])]
        return out

    problems = []
    if tasks_p:
        for t in tasks_p:
            if t.get("source_id") not in final_ids["source"]:
                problems.append(f"任务「{t.get('name')}」的源库连接 ID={t.get('source_id')} 不在恢复后的连接集合中")
            if t.get("target_id") not in final_ids["target"]:
                problems.append(f"任务「{t.get('name')}」的目标库连接 ID={t.get('target_id')} 不在恢复后的连接集合中")
    for tt in tf_p:
        for label, cid in _tf_refs(tt):
            if cid not in final_all:
                problems.append(f"转换任务「{tt.get('name')}」{label}引用的连接 ID={cid} 不在恢复后的连接集合中")
    if conns:
        # 只恢复连接不恢复任务/转换任务：现有配置不得引用将被删除的连接
        keep_ids = {c["id"] for c in conns}
        by_id = {c["id"]: c for c in cur_conns}
        if not tasks_p:
            for t in cur_tasks:
                for label, cid in (("源库", t["source_id"]), ("目标库", t["target_id"])):
                    row = by_id.get(cid)
                    if row and row["role"] in replaced_roles and cid not in keep_ids:
                        problems.append(f"现有任务「{t['name']}」引用的{label}连接 ID={cid} 将被删除（备份中不含任务，请连同任务一起恢复）")
        if not tf_p:
            srcs_by_task, models_by_task = {}, {}
            for s in cur_tf_srcs:
                srcs_by_task.setdefault(s["task_id"], []).append(s)
            for m in cur_tf_models:
                models_by_task.setdefault(m["task_id"], []).append(m)
            for tt in cur_tf:
                refs = [(f"输入「{s['alias']}」", s["datasource_id"]) for s in srcs_by_task.get(tt["id"], [])]
                refs += [(f"模型「{m['model_key']}」输出", m["datasource_id"]) for m in models_by_task.get(tt["id"], [])]
                for label, cid in refs:
                    row = by_id.get(cid)
                    if row and row["role"] in replaced_roles and cid not in keep_ids:
                        problems.append(f"现有转换任务「{tt['name']}」{label}引用的连接 ID={cid} 将被删除（备份中不含转换任务，请连同转换任务一起恢复）")
    if problems:
        db.close()
        raise HTTPException(status_code=400,
                            detail={"message": "恢复校验未通过，本次未做任何修改", "problems": problems})

    summary = {"connections": {"deleted": 0, "inserted": 0},
               "tasks": {"deleted": 0, "inserted": 0, "tables": 0},
               "transform": {"deleted": 0, "inserted": 0, "sources": 0, "models": 0, "assets": 0},
               "env_written": 0, "env_cleaned": 0}

    # --- 1. 任务整体替换（先任务后连接，引用不悬空；日志仅清理被删除任务的） ---
    if tasks_p:
        keep_task_ids = {t["id"] for t in tasks_p}
        del_ids = [t["id"] for t in cur_tasks if t["id"] not in keep_task_ids]
        if del_ids:
            marks = ",".join("?" * len(del_ids))
            db.execute(f"DELETE FROM task_run_details WHERE run_id IN "
                       f"(SELECT id FROM task_runs WHERE task_id IN ({marks}))", del_ids)
            db.execute(f"DELETE FROM perf_timings WHERE task_id IN ({marks}) AND kind != 'TRANSFORM'", del_ids)
            db.execute(f"DELETE FROM task_runs WHERE task_id IN ({marks})", del_ids)
        db.execute("DELETE FROM task_tables")
        db.execute("DELETE FROM tasks")
        summary["tasks"]["deleted"] = len(del_ids)
        for t in tasks_p:
            db.execute(
                "INSERT INTO tasks (id, name, description, source_id, target_id, dst_prefix, "
                "last_status, last_run_at) VALUES (?, ?, ?, ?, ?, ?, 'IDLE', '')",
                (t["id"], t["name"], t.get("description") or "", t["source_id"], t["target_id"],
                 t.get("dst_prefix") or "ods_"),
            )
            summary["tasks"]["inserted"] += 1
            for tb in t.get("tables") or []:
                db.execute(
                    "INSERT INTO task_tables (id, task_id, src_table, dst_table, mode, pk_cols, "
                    "cursor_col, lookback_minutes, columns, description, enabled, create_cci, "
                    "create_pk_index) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)",
                    (tb["id"], t["id"], tb["src_table"], tb["dst_table"], tb.get("mode") or "full",
                     json.dumps(tb.get("pk_cols") or []), tb.get("cursor_col") or "",
                     int(tb.get("lookback_minutes") or 0), json.dumps(tb.get("columns") or []),
                     tb.get("description") or "", 1 if tb.get("enabled", True) else 0,
                     1 if tb.get("create_cci", True) else 0, 1 if tb.get("create_pk_index", True) else 0),
                )
                summary["tasks"]["tables"] += 1

    # --- 1b. 转换任务整体替换（输入/模型随任务走；被删除任务的运行历史与版本一并清理） ---
    if tf_p:
        keep_tf_ids = {t["id"] for t in tf_p}
        del_tf_ids = [t["id"] for t in cur_tf if t["id"] not in keep_tf_ids]
        if del_tf_ids:
            marks = ",".join("?" * len(del_tf_ids))
            db.execute(f"DELETE FROM transform_step_runs WHERE run_id IN "
                       f"(SELECT id FROM transform_runs WHERE task_id IN ({marks}))", del_tf_ids)
            db.execute(f"DELETE FROM transform_runs WHERE task_id IN ({marks})", del_tf_ids)
            db.execute(f"DELETE FROM transform_task_versions WHERE task_id IN ({marks})", del_tf_ids)
        db.execute("DELETE FROM transform_models")
        db.execute("DELETE FROM transform_sources")
        db.execute("DELETE FROM transform_tasks")
        summary["transform"]["deleted"] = len(del_tf_ids)
        # 数据资产（字段字典随备份恢复，输入的 asset_id 引用保持有效）
        db.execute("DELETE FROM data_asset_columns")
        db.execute("DELETE FROM data_assets")
        for a in payload.get("data_assets") or []:
            db.execute(
                "INSERT INTO data_assets (id, asset_type, name, datasource_id, schema_name, source_ref, "
                "is_query, description, producer_task_id, producer_model_key, created_at, updated_at) "
                "VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)",
                (a["id"], a.get("asset_type") or "SOURCE", a["name"], a["datasource_id"],
                 a.get("schema_name") or "", a["source_ref"], 1 if a.get("is_query") else 0,
                 a.get("description") or "", a.get("producer_task_id"),
                 a.get("producer_model_key") or "", time.strftime("%Y-%m-%d %H:%M:%S"),
                 time.strftime("%Y-%m-%d %H:%M:%S")),
            )
            summary["transform"]["assets"] = summary["transform"].get("assets", 0) + 1
            for c in a.get("columns") or []:
                db.execute(
                    "INSERT INTO data_asset_columns (asset_id, column_name, data_type, description) "
                    "VALUES (?, ?, ?, ?)",
                    (a["id"], c["column_name"], c.get("data_type") or "", c.get("description") or ""))
        for t in tf_p:
            db.execute(
                "INSERT INTO transform_tasks (id, name, description, enabled, resources, "
                "last_status, last_run_at) VALUES (?, ?, ?, ?, ?, 'IDLE', '')",
                (t["id"], t["name"], t.get("description") or "", 1 if t.get("enabled", True) else 0,
                 json.dumps(t.get("resources") or {}, ensure_ascii=False)),
            )
            summary["transform"]["inserted"] += 1
            for s in t.get("sources") or []:
                db.execute(
                    "INSERT INTO transform_sources (id, task_id, alias, datasource_id, source_ref, is_query, "
                    "read_mode, columns, filter_sql, filter_note, decode_columns, column_descriptions, description, "
                    "asset_id) "
                    "VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)",
                    (s["id"], t["id"], s["alias"], s["datasource_id"], s["source_ref"],
                     1 if s.get("is_query") else 0, s.get("read_mode") or "materialize",
                     json.dumps(s.get("columns") or [], ensure_ascii=False), s.get("filter_sql") or "",
                     s.get("filter_note") or "",
                     json.dumps(s.get("decode_columns") or [], ensure_ascii=False),
                     json.dumps(s.get("column_descriptions") or {}, ensure_ascii=False),
                     s.get("description") or "", s.get("asset_id")),
                )
                summary["transform"]["sources"] += 1
            for m in t.get("models") or []:
                db.execute(
                    "INSERT INTO transform_models (id, task_id, seq, model_key, name, description, sql_text, "
                    "datasource_id, schema_name, table_name, write_mode, key_columns, allow_empty, with_audit) "
                    "VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)",
                    (m["id"], t["id"], m["seq"], m["model_key"], m.get("name") or "",
                     m.get("description") or "", m["sql_text"], m["datasource_id"],
                     m.get("schema_name") or "", m["table_name"], m.get("write_mode") or "OVERWRITE",
                     json.dumps(m.get("key_columns") or [], ensure_ascii=False),
                     1 if m.get("allow_empty") else 0, 1 if m.get("with_audit", True) else 0),
                )
                summary["transform"]["models"] += 1

    # --- 2. 连接按角色整体替换 ---
    del_conns = []
    if conns:
        keep_ids = {c["id"] for c in conns}
        del_conns = [c for c in cur_conns if c["role"] in replaced_roles and c["id"] not in keep_ids]
        for r in replaced_roles:
            db.execute("DELETE FROM connections WHERE role = ?", (r,))
        summary["connections"]["deleted"] = len(del_conns)
        for c in conns:
            db.execute(
                "INSERT INTO connections (id, name, role, type, dsn, schema_name, env_prefix, data_path, enabled) "
                "VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)",
                (c["id"], c["name"], c["role"], c["type"], c["dsn"],
                 c.get("schema_name") or "", c.get("env_prefix") or "", c.get("data_path") or "",
                 int(c.get("enabled", 1))),
            )
            summary["connections"]["inserted"] += 1

    # --- 3. .env：清理消失连接的变量 + 写入备份凭据 ---
    if del_conns:
        kept_prefixes = set()
        for r in db.execute("SELECT env_prefix, dsn FROM connections").fetchall():
            p = r["env_prefix"] or infer_env_prefix(r["dsn"])
            if p:
                kept_prefixes.add(p)
        for c in del_conns:
            prefix = c["env_prefix"] or infer_env_prefix(c["dsn"])
            if prefix and prefix not in kept_prefixes:
                for suffix in ENV_SUFFIXES:
                    try:
                        unset_key(ENV_PATH, f"{prefix}_{suffix}")
                        summary["env_cleaned"] += 1
                    except Exception:
                        pass
    if env_p:
        for k, v in env_p.items():
            set_key(ENV_PATH, str(k), str(v))
            summary["env_written"] += 1
        load_dotenv(dotenv_path=ENV_PATH, override=True)

    db.commit()
    db.close()
    summary["message"] = "恢复完成"
    return summary


# --- 运行看板 API（只读统计） ---
def _bucket_mode(mode: str):
    """批次明细的同步模式归桶：'incr' 增量 / 'full' 全量 / None 其他（REORG 等不计）"""
    m = (mode or "").upper()
    if "INCR" in m:
        return "incr"
    if "FULL" in m:
        return "full"
    return None


@app.get("/api/dashboard/overview")
def dashboard_overview(date: str = "", session: str = Cookie(default="", alias=AUTH_COOKIE)):
    """运行看板：当日运行统计 + 累计总览 + 处理量趋势 + 资产概览。
    同步（SYNC/REORG）与转换（TRANSFORM）分别统计，总览数字为两者合计。
    普通用户（带 Cookie）只统计自己的任务；管理员 / 无 Cookie（调度）全量"""
    day = (date or "").strip() or time.strftime("%Y-%m-%d")
    db = get_db()
    ident = api_identity(session)
    _own_sync = _own_tf = None
    if ident and not ident["is_admin"]:
        _own_sync = [r[0] for r in db.execute(
            "SELECT id FROM tasks WHERE created_by = ?", (ident["user_id"],)).fetchall()] or [-1]
        _own_tf = [r[0] for r in db.execute(
            "SELECT id FROM transform_tasks WHERE created_by = ?", (ident["user_id"],)).fetchall()] or [-1]

    def _in(col: str, ids):
        if ids is None:
            return "", []
        return f" AND {col} IN ({','.join('?' * len(ids))})", list(ids)

    _ss, _sp = _in("r.task_id", _own_sync)
    _ts, _tp = _in("r.task_id", _own_tf)
    _hs, _hsp = _in("task_id", _own_sync)
    _ht, _htp = _in("task_id", _own_tf)

    def _bucket_status(s: str) -> str:
        return {"SUCCESS": "success", "FAILED": "failed", "PARTIAL_FAILED": "partial",
                "CANCELLED": "failed", "TIMEOUT": "failed"}.get(s, "running")

    sync_runs = db.execute(
        "SELECT r.*, t.name AS task_name FROM task_runs r "
        "LEFT JOIN tasks t ON t.id = r.task_id "
        "WHERE substr(r.started_at, 1, 10) = ?" + _ss + " ORDER BY r.id",
        [day] + _sp,
    ).fetchall()
    tf_runs = db.execute(
        "SELECT r.*, t.name AS task_name FROM transform_runs r "
        "LEFT JOIN transform_tasks t ON t.id = r.task_id "
        "WHERE substr(r.started_at, 1, 10) = ?" + _ts + " ORDER BY r.id",
        [day] + _tp,
    ).fetchall()

    today = {
        "runs_total": len(sync_runs) + len(tf_runs),
        "running": 0, "success": 0, "failed": 0, "partial": 0,
        "incr": {"rows": 0, "duration": 0.0, "tables": 0},
        "full": {"rows": 0, "duration": 0.0, "tables": 0},
        "sync": {"runs": len(sync_runs), "success": 0, "failed": 0, "partial": 0, "running": 0},
        "transform": {"runs": len(tf_runs), "success": 0, "failed": 0, "partial": 0, "running": 0,
                      "rows": 0, "duration": 0.0, "models": 0},
    }
    for r in sync_runs:
        today[_bucket_status(r["status"])] += 1
        today["sync"][_bucket_status(r["status"])] += 1
    for r in tf_runs:
        b = _bucket_status(r["status"])
        today[b] += 1
        today["transform"][b] += 1
        today["transform"]["rows"] += int(r["rows_written"] or 0)
        today["transform"]["duration"] += round(float(r["duration"] or 0), 1)

    # 同步：增量/全量处理量（按批次明细的同步模式聚合，REORG 等不计）
    run_ids = [r["id"] for r in sync_runs]
    if run_ids:
        marks = ",".join("?" * len(run_ids))
        for mode, cnt, srows, sdur in db.execute(
            f"SELECT mode, COUNT(*), COALESCE(SUM(rows_count), 0), COALESCE(SUM(duration), 0) "
            f"FROM task_run_details WHERE run_id IN ({marks}) GROUP BY mode", run_ids
        ).fetchall():
            bucket = _bucket_mode(mode)
            if not bucket:
                continue
            b = today[bucket]
            b["tables"] += cnt
            b["rows"] += int(srows or 0)
            b["duration"] += round(float(sdur or 0), 1)

    # 转换：当日模型执行次数（相当于同步的表次）
    tf_ids = [r["id"] for r in tf_runs]
    if tf_ids:
        marks = ",".join("?" * len(tf_ids))
        today["transform"]["models"] = db.execute(
            f"SELECT COUNT(*) FROM transform_step_runs WHERE run_id IN ({marks}) AND status = 'SUCCESS'",
            tf_ids).fetchone()[0]

    # 耗时最长的运行 TOP5（同步 + 转换合并排序）
    pool = ([{"run_id": r["id"], "task_id": r["task_id"], "task_name": r["task_name"] or f"任务 #{r['task_id']}",
              "kind": r["kind"] or "SYNC", "trigger_by": r["trigger_by"], "status": r["status"],
              "started_at": r["started_at"], "duration": round(float(r["duration"] or 0), 1),
              "total_rows": int(r["total_rows"] or 0)} for r in sync_runs]
            + [{"run_id": r["id"], "task_id": r["task_id"], "task_name": r["task_name"] or f"转换 #{r['task_id']}",
                "kind": "TRANSFORM", "trigger_by": r["trigger_by"], "status": r["status"],
                "started_at": r["started_at"], "duration": round(float(r["duration"] or 0), 1),
                "total_rows": int(r["rows_written"] or 0)} for r in tf_runs])
    today["top_slow"] = sorted(pool, key=lambda x: x["duration"], reverse=True)[:5]

    # --- 累计总览（首次运行至今）：同步 + 转换 ---
    history = {
        "first_run_at": "", "days": 0,
        "runs_total": 0, "success": 0, "failed": 0, "partial": 0, "running": 0,
        "incr": {"rows": 0, "duration": 0.0}, "full": {"rows": 0, "duration": 0.0},
        "sync": {"runs": 0, "success": 0, "failed": 0, "partial": 0, "running": 0, "rows": 0, "duration": 0.0},
        "transform": {"runs": 0, "success": 0, "failed": 0, "partial": 0, "running": 0,
                      "rows": 0, "duration": 0.0, "models": 0},
    }
    firsts = [db.execute("SELECT MIN(started_at) FROM task_runs WHERE 1=1" + _hs, _hsp).fetchone()[0],
              db.execute("SELECT MIN(started_at) FROM transform_runs WHERE 1=1" + _ht, _htp).fetchone()[0]]
    history["first_run_at"] = min([f for f in firsts if f], default="") or ""
    history["days"] = db.execute(
        "SELECT COUNT(*) FROM (SELECT DISTINCT substr(started_at, 1, 10) d FROM task_runs WHERE 1=1" + _hs +
        " UNION SELECT DISTINCT substr(started_at, 1, 10) FROM transform_runs WHERE 1=1" + _ht + ")",
        _hsp + _htp).fetchone()[0]

    for s, n in db.execute("SELECT status, COUNT(*) FROM task_runs WHERE 1=1" + _hs + " GROUP BY status", _hsp).fetchall():
        b = _bucket_status(s)
        history[b] += n
        history["runs_total"] += n
        history["sync"][b] += n
        history["sync"]["runs"] += n
    for s, n in db.execute("SELECT status, COUNT(*) FROM transform_runs WHERE 1=1" + _ht + " GROUP BY status", _htp).fetchall():
        b = _bucket_status(s)
        history[b] += n
        history["runs_total"] += n
        history["transform"][b] += n
        history["transform"]["runs"] += n
    for mode, cnt, srows, sdur in db.execute(
        "SELECT mode, COUNT(*), COALESCE(SUM(rows_count), 0), COALESCE(SUM(duration), 0) "
        "FROM task_run_details WHERE run_id IN (SELECT id FROM task_runs WHERE 1=1" + _hs + ") GROUP BY mode",
        _hsp
    ).fetchall():
        bucket = _bucket_mode(mode)
        if not bucket:
            continue
        b = history[bucket]
        b["rows"] += int(srows or 0)
        b["duration"] += round(float(sdur or 0), 1)
    for rows_w, dur in db.execute(
        "SELECT COALESCE(SUM(rows_written), 0), COALESCE(SUM(duration), 0) FROM transform_runs WHERE 1=1" + _ht,
        _htp
    ).fetchall():
        history["transform"]["rows"] += int(rows_w or 0)
        history["transform"]["duration"] += round(float(dur or 0), 1)
    history["transform"]["models"] = db.execute(
        "SELECT COUNT(*) FROM transform_step_runs WHERE status = 'SUCCESS' AND run_id IN "
        "(SELECT id FROM transform_runs WHERE 1=1" + _ht + ")", _htp).fetchone()[0]
    history["sync"]["rows"] = history["incr"]["rows"] + history["full"]["rows"]
    history["sync"]["duration"] = round(history["incr"]["duration"] + history["full"]["duration"], 1)

    # --- 处理量趋势：近 30 天 / 近 12 月（同步/转换拆分，零值补齐） ---
    day_dt = datetime.strptime(day, "%Y-%m-%d")

    def _trend(group_expr: str, keys: list, start_key: str) -> list:
        def fetch(table, row_col, _suf, _par):
            return db.execute(
                f"SELECT {group_expr} g, COUNT(*), COALESCE(SUM({row_col}), 0), COALESCE(SUM(duration), 0), "
                f"COALESCE(SUM(CASE WHEN status != 'SUCCESS' THEN 1 ELSE 0 END), 0) "
                f"FROM {table} WHERE {group_expr} >= ?{_suf} GROUP BY g", [start_key] + _par
            ).fetchall()
        sync_by = {r[0]: r for r in fetch("task_runs", "total_rows", _hs, _hsp)}
        tf_by = {r[0]: r for r in fetch("transform_runs", "rows_written", _ht, _htp)}
        out = []
        for k in keys:
            s, t = sync_by.get(k), tf_by.get(k)
            out.append({
                "key": k,
                "runs": (int(s[1]) if s else 0) + (int(t[1]) if t else 0),
                "rows": (int(s[2] or 0) if s else 0) + (int(t[2] or 0) if t else 0),
                "duration": round((float(s[3] or 0) if s else 0) + (float(t[3] or 0) if t else 0), 1),
                "failed": (int(s[4] or 0) if s else 0) + (int(t[4] or 0) if t else 0),
                "rows_sync": int(s[2] or 0) if s else 0,
                "rows_transform": int(t[2] or 0) if t else 0,
                "runs_sync": int(s[1]) if s else 0,
                "runs_transform": int(t[1]) if t else 0,
            })
        return out

    d0 = day_dt - timedelta(days=29)
    day_keys = [(d0 + timedelta(days=i)).strftime("%Y-%m-%d") for i in range(30)]
    trend_daily = _trend("substr(started_at, 1, 10)", day_keys, day_keys[0])

    months = []
    y, m = day_dt.year, day_dt.month
    for _ in range(12):
        months.append(f"{y:04d}-{m:02d}")
        m -= 1
        if m == 0:
            m, y = 12, y - 1
    months.reverse()
    trend_monthly = _trend("substr(started_at, 1, 7)", months, months[0])

    def type_counts(role: str) -> dict:
        return {t: n for t, n in db.execute(
            "SELECT type, COUNT(*) FROM connections WHERE role = ? GROUP BY type", (role,)
        ).fetchall()}

    assets = {
        "sources": db.execute("SELECT COUNT(*) FROM connections WHERE role='source'").fetchone()[0],
        "targets": db.execute("SELECT COUNT(*) FROM connections WHERE role='target'").fetchone()[0],
        "tasks": db.execute("SELECT COUNT(*) FROM tasks").fetchone()[0],
        "tables": db.execute("SELECT COUNT(*) FROM task_tables").fetchone()[0],
        "tables_enabled": db.execute("SELECT COUNT(*) FROM task_tables WHERE enabled = 1").fetchone()[0],
        "transform_tasks": db.execute("SELECT COUNT(*) FROM transform_tasks").fetchone()[0],
        "transform_models": db.execute("SELECT COUNT(*) FROM transform_models").fetchone()[0],
        "transform_targets": db.execute("SELECT COUNT(DISTINCT task_id || '|' || table_name) FROM transform_models").fetchone()[0],
        "source_types": type_counts("source"),
        "target_types": type_counts("target"),
        "table_modes": {m: n for m, n in db.execute(
            "SELECT mode, COUNT(*) FROM task_tables GROUP BY mode"
        ).fetchall()},
    }
    # --- 当日失败任务明细（看板快速定位；含任务级初始化失败，错误从运行日志提取） ---
    def _log_error(logs: str) -> str:
        for line in (logs or "").splitlines():
            if "FATAL" in line or "ERROR" in line:
                s = re.sub(r"^\[[^\]]+\]\s*", "", line.strip())
                s = re.sub(r"^\d{2}:\d{2}:\d{2}\s*", "", s)
                return s[:300]
        return "（错误详见运行日志）"

    failures = []
    for r in sync_runs:
        if _bucket_status(r["status"]) not in ("failed", "partial"):
            continue
        base = {"type": "sync", "run_id": r["id"], "task_id": r["task_id"], "kind": r["kind"] or "SYNC",
                "task_name": r["task_name"] or f"任务 #{r['task_id']}",
                "status": r["status"], "started_at": r["started_at"], "finished_at": r["finished_at"] or ""}
        dets = [d for d in db.execute(
            "SELECT table_name, status, error_msg FROM task_run_details WHERE run_id = ? ORDER BY id",
            (r["id"],)).fetchall() if (d["status"] or "").upper() != "SUCCESS"]
        if dets:
            for d in dets[:5]:
                failures.append({**base, "table_name": d["table_name"] or "",
                                 "error": (d["error_msg"] or "")[:300]})
        else:
            failures.append({**base, "table_name": "", "error": _log_error(r["logs"])})
    for r in tf_runs:
        if _bucket_status(r["status"]) not in ("failed", "partial"):
            continue
        base = {"type": "transform", "run_id": r["id"], "task_id": r["task_id"], "kind": "TRANSFORM",
                "task_name": r["task_name"] or f"转换 #{r['task_id']}",
                "status": r["status"], "started_at": r["started_at"], "finished_at": r["finished_at"] or ""}
        dets = [d for d in db.execute(
            "SELECT step_key, name, status, error_msg FROM transform_step_runs WHERE run_id = ? ORDER BY seq",
            (r["id"],)).fetchall() if (d["status"] or "").upper() != "SUCCESS"]
        if dets:
            for d in dets[:5]:
                failures.append({**base, "table_name": (d["name"] or d["step_key"] or ""),
                                 "error": (d["error_msg"] or "")[:300]})
        else:
            failures.append({**base, "table_name": "", "error": _log_error(r["logs"])})
    failures.sort(key=lambda x: x["started_at"], reverse=True)
    failures = failures[:12]
    db.close()

    return {"date": day, "today": today, "history": history,
            "trend_daily": trend_daily, "trend_monthly": trend_monthly, "assets": assets,
            "failures": failures}


# --- 性能统计（抽取/计算/写入三阶段耗时） ---
@app.get("/api/dashboard/performance")
def dashboard_performance(range_key: str = Query(default="30d", alias="range")):
    """性能统计：抽取 / 计算 / 写入 三阶段耗时与行速（perf_timings 事件流聚合）。
    range=day|7d|30d 影响汇总窗口；趋势固定近 30 天"""
    rng_days = {"day": 1, "7d": 7}.get(range_key, 30)
    since = (datetime.now() - timedelta(days=rng_days - 1)).strftime("%Y-%m-%d")
    db = get_db()
    try:
        rows = [dict(r) for r in db.execute(
            "SELECT * FROM perf_timings WHERE substr(created_at, 1, 10) >= ?", (since,))]
        first_at = db.execute("SELECT MIN(created_at) FROM perf_timings").fetchone()[0] or ""
        conn_names = {r["id"]: r["name"] for r in db.execute("SELECT id, name FROM connections")}
        task_names = {r["id"]: r["name"] for r in db.execute("SELECT id, name FROM tasks")}
        task_names.update({r["id"]: r["name"] for r in db.execute("SELECT id, name FROM transform_tasks")})
        trend_rows = [dict(r) for r in db.execute(
            "SELECT substr(created_at, 1, 10) d, phase, step, SUM(duration) dur, SUM(rows_count) rows "
            "FROM perf_timings GROUP BY d, phase, step")]
    finally:
        db.close()

    def _agg(events, row_events=None):
        # row_events：行数统计口径（WRITE 阶段索引事件的 rows 与写入重复，不计行）
        return {"rows": sum(e["rows_count"] or 0 for e in (row_events if row_events is not None else events)),
                "duration": round(sum(e["duration"] or 0 for e in events), 1),
                "events": len(events)}

    write_events = [e for e in rows if e["phase"] == "WRITE"]
    phases = {
        "extract": _agg([e for e in rows if e["phase"] == "EXTRACT"]),
        "compute": _agg([e for e in rows if e["phase"] == "COMPUTE"]),
        "write": _agg(write_events,
                      row_events=[e for e in write_events if e["step"] not in ("index_build", "index_reorg")]),
    }

    def _top_task(events):
        """该阶段耗时最长的任务（按任务聚合 duration）"""
        agg = {}
        for e in events:
            a = agg.setdefault(e["task_id"], {"task_id": e["task_id"], "duration": 0.0, "rows": 0})
            a["duration"] += e["duration"] or 0
            if e["step"] not in ("index_build", "index_reorg"):
                a["rows"] += e["rows_count"] or 0
        if not agg:
            return None
        best = max(agg.values(), key=lambda a: a["duration"])
        return {"task_id": best["task_id"],
                "task_name": task_names.get(best["task_id"], f"任务 #{best['task_id']}"),
                "duration": round(best["duration"], 1), "rows": best["rows"]}

    phases["extract"]["top"] = _top_task([e for e in rows if e["phase"] == "EXTRACT"])
    phases["compute"]["top"] = _top_task([e for e in rows if e["phase"] == "COMPUTE"])
    phases["write"]["top"] = _top_task(write_events)
    total_dur = sum(p["duration"] for p in phases.values()) or 1
    for p in phases.values():
        p["share"] = round(p["duration"] / total_dur * 100)

    def _by_type(events, with_index=False):
        agg = {}
        for e in events:
            t = agg.setdefault(e["db_type"] or "unknown",
                               {"db_type": e["db_type"] or "unknown", "rows": 0, "duration": 0.0,
                                "batches": 0, "index_duration": 0.0, "conns": {}})
            is_idx = e["step"] in ("index_build", "index_reorg")
            if with_index and is_idx:
                t["index_duration"] += e["duration"] or 0
            else:
                t["rows"] += e["rows_count"] or 0
                t["duration"] += e["duration"] or 0
                t["batches"] += 1
            c = t["conns"].setdefault(e["conn_id"], {"conn_id": e["conn_id"],
                                                     "conn_name": conn_names.get(e["conn_id"], f"连接 #{e['conn_id']}"),
                                                     "rows": 0, "duration": 0.0, "batches": 0})
            if not (with_index and is_idx):
                c["rows"] += e["rows_count"] or 0
                c["duration"] += e["duration"] or 0
                c["batches"] += 1
        out = []
        for t in agg.values():
            t["duration"] = round(t["duration"], 1)
            t["index_duration"] = round(t["index_duration"], 1)
            t["rows_per_sec"] = round(t["rows"] / t["duration"]) if t["duration"] > 0 else 0
            t["avg_duration"] = round(t["duration"] / t["batches"], 2) if t["batches"] else 0
            conns = []
            for c in t["conns"].values():
                c["duration"] = round(c["duration"], 1)
                c["rows_per_sec"] = round(c["rows"] / c["duration"]) if c["duration"] > 0 else 0
                conns.append(c)
            t["conns"] = sorted(conns, key=lambda x: x["duration"], reverse=True)
            out.append(t)
        return sorted(out, key=lambda x: x["duration"], reverse=True)

    extract_by_type = _by_type([e for e in rows if e["phase"] == "EXTRACT"])
    write_by_type = _by_type([e for e in rows if e["phase"] == "WRITE"], with_index=True)

    compute_top = sorted((e for e in rows if e["phase"] == "COMPUTE"),
                         key=lambda e: e["duration"] or 0, reverse=True)[:10]
    compute_top = [{"created_at": e["created_at"], "task_name": task_names.get(e["task_id"], f"任务 #{e['task_id']}"),
                    "object_name": e["object_name"], "rows_count": e["rows_count"],
                    "duration": e["duration"], "detail": e["detail"]} for e in compute_top]

    d0 = datetime.now() - timedelta(days=29)
    keys = [(d0 + timedelta(days=i)).strftime("%Y-%m-%d") for i in range(30)]
    by_day = {}
    for r in trend_rows:
        if r["d"] >= keys[0]:
            d = by_day.setdefault(r["d"], {"extract": 0.0, "compute": 0.0, "write": 0.0, "rows": 0})
            key = r["phase"].lower()
            if key in d:
                d[key] += float(r["dur"] or 0)
            if r["step"] not in ("index_build", "index_reorg"):
                d["rows"] += int(r["rows"] or 0)
    trend_daily = [{"key": k, **{kk: round(vv, 1) if isinstance(vv, float) else vv
                                 for kk, vv in by_day.get(k, {"extract": 0.0, "compute": 0.0, "write": 0.0, "rows": 0}).items()}}
                   for k in keys]

    return {"range": {"key": range_key, "since": since, "first_at": first_at},
            "phases": phases, "extract_by_type": extract_by_type,
            "write_by_type": write_by_type, "compute_top": compute_top,
            "trend_daily": trend_daily}


# --- 源库元数据发现 API（表/字段选择用） ---
@app.get("/api/connections/{conn_id}/databases")
def list_source_databases(conn_id: int):
    """源库数据库清单（mssql 同实例跨库选表用）；非 mssql 源只返回连接默认库"""
    row = get_conn_row(conn_id)
    default_db = conn_default_db(row)
    if row["type"] != "mssql":
        return {"default": default_db, "databases": [default_db] if default_db else []}
    con = duckdb.connect()
    try:
        attach_probe(con, row)
        inner = ("SELECT name FROM sys.databases WHERE state = 0 "
                 "AND name NOT IN ('master', 'model', 'msdb', 'tempdb') ORDER BY name")
        rows = con.execute(
            f"SELECT name FROM mssql_scan('srcdb', '{tsql_literal(inner)}')"
        ).fetchall()
    except HTTPException:
        raise
    except Exception as e:
        raise HTTPException(status_code=500, detail=f"读取数据库清单失败: {e}")
    finally:
        con.close()
    return {"default": default_db, "databases": [r[0] for r in rows]}


@app.get("/api/connections/{conn_id}/tables")
def list_source_tables(conn_id: int, database: str = ""):
    row = get_conn_row(conn_id)
    database = database.strip()
    if database and row["type"] != "mssql":
        raise HTTPException(status_code=400, detail="指定源数据库仅支持 SQL Server 源连接")
    if row["type"] == "file":
        # 文件数据集：表清单来自上传记录（免挂载，且视图不进 duckdb_tables）
        ds = default_schema(row)
        db = get_db()
        try:
            recs = db.execute(
                "SELECT table_name FROM file_datasets WHERE conn_id = ? ORDER BY id DESC",
                (conn_id,)).fetchall()
        finally:
            db.close()
        return [{"database": "", "schema": ds, "table": r["table_name"],
                 "display": r["table_name"], "src_ref": r["table_name"]} for r in recs]
    con = duckdb.connect()
    try:
        attach_probe(con, row)
        rows = probe_tables(con, "srcdb", database=database, db_type=row["type"])
    except HTTPException:
        raise
    except Exception as e:
        raise HTTPException(status_code=500, detail=f"读取源库表失败: {e}")
    finally:
        con.close()

    ds = default_schema(row)
    default_db = conn_default_db(row)
    cross_db = bool(database) and database.lower() != default_db.lower()
    out = []
    for schema, table, *_ in rows:
        if schema in ("information_schema", "pg_catalog"):
            continue
        # 默认 schema 内的表用裸表名（与同步引擎一致），其余用 schema.table 限定名；
        # 跨库（同实例其他库）必须三段名 库.schema.表（schema 显式化）
        if cross_db:
            ref = f"{database}.{schema}.{table}"
            display = ref
        else:
            ref = table if schema == ds else f"{schema}.{table}"
            display = f"{schema}.{table}"
        out.append({
            "database": database or default_db,
            "schema": schema,
            "table": table,
            "display": display,
            "src_ref": ref,
        })
    return out


@app.get("/api/connections/{conn_id}/columns")
def list_source_columns(conn_id: int, table: str, database: str = "", verbose: bool = False):
    row = get_conn_row(conn_id)
    # 表名限定名解析：三段 = 库.schema.表（仅 mssql 源）；两段 = schema.表；一段 = 表
    schema = None
    tbl = table
    db = database.strip()
    parts = table.split(".")
    if len(parts) > 3:
        raise HTTPException(status_code=400, detail=f"表名不支持超过三段的限定名: {table}")
    if len(parts) == 3:
        if row["type"] != "mssql":
            raise HTTPException(status_code=400, detail="三段限定名（库.schema.表）仅支持 SQL Server 源连接")
        db, schema, tbl = parts
    elif len(parts) == 2:
        schema, tbl = parts
    if db and row["type"] != "mssql":
        raise HTTPException(status_code=400, detail="指定源数据库仅支持 SQL Server 源连接")

    if row["type"] == "file":
        # 文件数据集：字段清单来自上传记录（免挂载）
        db0 = get_db()
        try:
            recs = db0.execute(
                "SELECT table_name, columns FROM file_datasets WHERE conn_id = ?",
                (conn_id,)).fetchall()
        finally:
            db0.close()
        short = tbl.split(".")[-1]
        for r in recs:
            if r["table_name"] == tbl or r["table_name"] == short:
                cols = json.loads(r["columns"] or "[]")
                if not verbose:
                    return [c["name"] for c in cols]
                return [{"name": c["name"], "type": c.get("type") or "", "comment": ""}
                        for c in cols]
        raise HTTPException(status_code=404, detail=f"文件表不存在: {tbl}")

    con = duckdb.connect()
    try:
        attach_probe(con, row)
        rows = probe_columns(con, "srcdb", tbl, schema=schema or "", database=db, db_type=row["type"])

        by_schema: dict = {}
        for s, c, *_ in rows:
            by_schema.setdefault(s, []).append(c)

        if schema is not None:
            cols = by_schema.get(schema)
        elif len(by_schema) == 1:
            cols = next(iter(by_schema.values()))
        else:
            cols = by_schema.get(default_schema(row))

        if cols is None:
            raise HTTPException(status_code=404, detail=f"表不存在或名称不明确: {table}，请使用 schema.table 形式")
        if not verbose:
            return cols
        # verbose：附带类型与注释（source.yml 式元数据，供字段勾选器与 Git 导出）
        meta = probe_column_meta(con, row, tbl, schema=schema or "", database=db)
        type_by_name = {c: t for s, c, t, *rest in
                        [(r[0], r[1], r[2]) for r in rows]}
        return [
            {"name": c,
             "type": meta.get(c, (type_by_name.get(c, ""), ""))[0],
             "comment": meta.get(c, ("", ""))[1]}
            for c in cols
        ]
    except HTTPException:
        raise
    except Exception as e:
        raise HTTPException(status_code=500, detail=f"读取表字段失败: {e}")
    finally:
        con.close()


# --- 任务与表配置 API ---
class CreateTaskReq(BaseModel):
    name: str
    source_id: int
    target_id: int
    description: str = ""
    dst_prefix: str = "ods_"       # 目标表名前缀（后续添加表时自动拼接）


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
    create_cci: bool = True        # SQL Server: 建聚集列存储索引（PG 目标库忽略）
    create_pk_index: bool = True   # SQL Server: 建主键唯一非聚集索引（PG 目标库忽略）


def validate_table_cfg(req: TableConfigReq, src_type: str = ""):
    if not req.src_table.strip():
        raise HTTPException(status_code=400, detail="源表不能为空")
    if not req.dst_table.strip():
        raise HTTPException(status_code=400, detail="目标表名不能为空")
    seg = req.src_table.strip().split(".")
    if len(seg) > 3:
        raise HTTPException(status_code=400, detail="源表名不支持超过三段的限定名（库.schema.表）")
    if len(seg) == 3 and src_type and src_type != "mssql":
        raise HTTPException(status_code=400, detail="三段限定名（库.schema.表）仅支持 SQL Server 源连接")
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
def create_task(req: CreateTaskReq, session: str = Cookie(default="", alias=AUTH_COOKIE)):
    ident = api_identity(session)
    if not req.name.strip():
        raise HTTPException(status_code=400, detail="任务名称不能为空")
    db = get_db()
    for cid, label in ((req.source_id, "源库"), (req.target_id, "目标库")):
        if not db.execute("SELECT 1 FROM connections WHERE id = ?", (cid,)).fetchone():
            db.close()
            raise HTTPException(status_code=400, detail=f"{label}连接不存在")
    cur = db.execute(
        "INSERT INTO tasks (name, description, source_id, target_id, dst_prefix, created_by) VALUES (?, ?, ?, ?, ?, ?)",
        (req.name.strip(), req.description.strip(), req.source_id, req.target_id,
         req.dst_prefix.strip() or "ods_",
         ident["user_id"] if ident and not ident["is_admin"] else None),
    )
    new_id = cur.lastrowid
    db.commit()
    db.close()
    return {"id": new_id, "message": "任务已创建"}


@app.patch("/api/tasks/{task_id}")
def update_task(task_id: int, req: UpdateTaskReq, session: str = Cookie(default="", alias=AUTH_COOKIE)):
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
    owner = db.execute("SELECT created_by FROM tasks WHERE id = ?", (task_id,)).fetchone()
    require_owner(api_identity(session), owner["created_by"] if owner else None)
    cur = db.execute(f"UPDATE tasks SET {', '.join(sets)} WHERE id = ?", params)
    db.commit()
    db.close()
    if cur.rowcount == 0:
        raise HTTPException(status_code=404, detail="任务不存在")
    return {"id": task_id, "message": "任务已更新"}


@app.post("/api/tasks/{task_id}/tables")
def add_task_table(task_id: int, req: TableConfigReq, session: str = Cookie(default="", alias=AUTH_COOKIE)):
    db = get_db()
    row = db.execute(
        "SELECT c.type, t.created_by FROM tasks t JOIN connections c ON c.id = t.source_id WHERE t.id = ?",
        (task_id,),
    ).fetchone()
    if not row:
        db.close()
        raise HTTPException(status_code=404, detail="任务不存在")
    require_owner(api_identity(session), row["created_by"])
    validate_table_cfg(req, src_type=row["type"])
    dup = db.execute(
        "SELECT 1 FROM task_tables WHERE task_id = ? AND src_table = ? AND dst_table = ?",
        (task_id, req.src_table.strip(), req.dst_table.strip()),
    ).fetchone()
    if dup:
        db.close()
        raise HTTPException(status_code=400, detail="该源表/目标表配置已存在于本任务中")
    cur = db.execute(
        """INSERT INTO task_tables
           (task_id, src_table, dst_table, mode, pk_cols, cursor_col, lookback_minutes, columns, description,
            create_cci, create_pk_index, enabled)
           VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, 1)""",
        (task_id, req.src_table.strip(), req.dst_table.strip(), req.mode,
         json.dumps(req.pk), req.cursor_col.strip(), req.lookback_minutes,
         json.dumps(req.columns), req.description.strip(),
         1 if req.create_cci else 0, 1 if req.create_pk_index else 0),
    )
    new_id = cur.lastrowid
    db.commit()
    db.close()
    return {"id": new_id, "message": "表配置已添加"}


@app.put("/api/task-tables/{table_id}")
def update_task_table(table_id: int, req: TableConfigReq, session: str = Cookie(default="", alias=AUTH_COOKIE)):
    db = get_db()
    row = db.execute(
        "SELECT c.type, t.created_by FROM task_tables tt JOIN tasks t ON t.id = tt.task_id "
        "JOIN connections c ON c.id = t.source_id WHERE tt.id = ?",
        (table_id,),
    ).fetchone()
    if not row:
        db.close()
        raise HTTPException(status_code=404, detail="表配置不存在")
    require_owner(api_identity(session), row["created_by"])
    validate_table_cfg(req, src_type=row["type"])
    cur = db.execute(
        """UPDATE task_tables
           SET src_table = ?, dst_table = ?, mode = ?, pk_cols = ?, cursor_col = ?,
               lookback_minutes = ?, columns = ?, description = ?,
               create_cci = ?, create_pk_index = ?
           WHERE id = ?""",
        (req.src_table.strip(), req.dst_table.strip(), req.mode, json.dumps(req.pk),
         req.cursor_col.strip(), req.lookback_minutes, json.dumps(req.columns),
         req.description.strip(),
         1 if req.create_cci else 0, 1 if req.create_pk_index else 0, table_id),
    )
    db.commit()
    db.close()
    if cur.rowcount == 0:
        raise HTTPException(status_code=404, detail="表配置不存在")
    return {"id": table_id, "message": "表配置已更新"}