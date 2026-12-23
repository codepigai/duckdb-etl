"""登录认证与用户权限辅助（main / transform_api / diff_api 共用）。

权限模型：
- 管理员（admin_user）：最高权限，管理用户；
- 普通用户（app_users，工号登录）：按 created_by 归属操作自己的数据，他人数据只读；
- 无 Cookie 请求（调度平台 / 外部脚本）：保持既有全量行为，不校验归属。
"""
import hashlib
import hmac
import secrets
import time

from fastapi import HTTPException

from backend.models import get_db

AUTH_COOKIE = "duckdb_engine_session"
SESSION_TTL = 7 * 24 * 3600      # 会话有效期 7 天
PBKDF2_ITERATIONS = 120_000
MIN_PWD_LEN = 6


def hash_password(password: str) -> str:
    salt = secrets.token_hex(16)
    digest = hashlib.pbkdf2_hmac("sha256", password.encode("utf-8"), bytes.fromhex(salt), PBKDF2_ITERATIONS)
    return f"pbkdf2_sha256${PBKDF2_ITERATIONS}${salt}${digest.hex()}"


def verify_password(password: str, stored: str) -> bool:
    try:
        algo, iters, salt, digest = stored.split("$")
        if algo != "pbkdf2_sha256":
            return False
        calc = hashlib.pbkdf2_hmac("sha256", password.encode("utf-8"), bytes.fromhex(salt), int(iters))
        return hmac.compare_digest(calc.hex(), digest)
    except Exception:
        return False


def session_identity(token: str) -> dict | None:
    """校验会话令牌，返回身份 {username, emp_no, is_admin, user_id, must_change_password} 或 None"""
    if not token:
        return None
    token_hash = hashlib.sha256(token.encode("utf-8")).hexdigest()
    db = get_db()
    row = db.execute("SELECT expires_at, user_id, is_admin FROM auth_sessions WHERE token_hash = ?",
                     (token_hash,)).fetchone()
    if not row or row["expires_at"] <= int(time.time()):
        if row:
            db.execute("DELETE FROM auth_sessions WHERE token_hash = ?", (token_hash,))
            db.commit()
        db.close()
        return None
    if row["is_admin"]:
        admin = db.execute("SELECT username FROM admin_user WHERE id = 1").fetchone()
        db.close()
        return ({"username": admin["username"], "emp_no": "", "is_admin": True,
                 "user_id": None, "must_change_password": False} if admin else None)
    u = db.execute("SELECT id, emp_no, username, must_change_password, enabled FROM app_users WHERE id = ?",
                   (row["user_id"],)).fetchone()
    db.close()
    if not u or not u["enabled"]:
        return None
    return {"username": u["username"], "emp_no": u["emp_no"], "is_admin": False,
            "user_id": u["id"], "must_change_password": bool(u["must_change_password"])}


def session_user(token: str) -> str | None:
    ident = session_identity(token)
    return ident["username"] if ident else None


def api_identity(session: str) -> dict | None:
    """业务接口的可选身份：无 Cookie = 调度平台/外部调用（保持既有全量行为，不校验归属）；
    带 Cookie = 该用户（按身份校验归属）；Cookie 无效/过期直接 401（不享受调度豁免，防绕过归属）"""
    if not session:
        return None
    ident = session_identity(session)
    if ident is None:
        raise HTTPException(status_code=401, detail="会话已过期或无效，请重新登录")
    return ident


def require_owner(ident, created_by) -> None:
    """写操作归属校验：管理员 / 无 Cookie（调度）放行；普通用户仅可操作自己的数据。
    created_by 为 NULL 的存量数据=公共，普通用户不可改（只读）"""
    if ident is None or ident["is_admin"]:
        return
    if created_by is not None and created_by == ident["user_id"]:
        return
    raise HTTPException(status_code=403, detail="没有权限：只能操作自己的数据")


def require_admin(ident) -> None:
    """管理接口：必须管理员会话（无 Cookie 也不放行）"""
    if not ident or not ident["is_admin"]:
        raise HTTPException(status_code=403, detail="需要管理员权限")


def owner_fields(created_by) -> dict:
    """列表项的归属展示字段（owner_emp_no/owner_name；NULL=公共）"""
    if created_by is None:
        return {"created_by": None, "owner_emp_no": "", "owner_name": "公共"}
    db = get_db()
    try:
        u = db.execute("SELECT emp_no, username FROM app_users WHERE id = ?", (created_by,)).fetchone()
    finally:
        db.close()
    return {"created_by": created_by,
            "owner_emp_no": u["emp_no"] if u else "",
            "owner_name": (u["username"] if u else "") or "已删除用户"}
