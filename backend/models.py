import os
import sqlite3

DB_PATH = os.path.join("data", "meta.db")

def get_db():
    os.makedirs("data", exist_ok=True)
    conn = sqlite3.connect(DB_PATH, check_same_thread=False)
    conn.row_factory = sqlite3.Row
    return conn

def init_db():
    conn = get_db()
    cur = conn.cursor()
    cur.executescript("""
    -- 1. 数据库连接表
    CREATE TABLE IF NOT EXISTS connections (
        id INTEGER PRIMARY KEY AUTOINCREMENT,
        name TEXT NOT NULL,
        role TEXT NOT NULL,          -- 'source' | 'target'
        type TEXT NOT NULL,          -- 'mysql' | 'mssql' | 'postgres'
        dsn TEXT NOT NULL,           -- 支持 ${ENV_VAR} 占位符
        schema_name TEXT DEFAULT '',
        env_prefix TEXT DEFAULT ''   -- 环境变量前缀，如 MYSQL / MSSQL_DW2
    );

    -- 2. 同步任务表（一个任务绑定 1 个源库 + 1 个目标库）
    CREATE TABLE IF NOT EXISTS tasks (
        id INTEGER PRIMARY KEY AUTOINCREMENT,
        name TEXT NOT NULL,
        description TEXT DEFAULT '',  -- 任务描述
        source_id INTEGER NOT NULL,
        target_id INTEGER NOT NULL,
        dst_prefix TEXT DEFAULT 'ods_', -- 目标表名前缀（添加表时自动拼接）
        last_status TEXT DEFAULT 'IDLE',
        last_run_at TEXT DEFAULT ''
    );

    -- 3. 任务包含的多张表配置
    CREATE TABLE IF NOT EXISTS task_tables (
        id INTEGER PRIMARY KEY AUTOINCREMENT,
        task_id INTEGER NOT NULL,
        src_table TEXT NOT NULL,
        dst_table TEXT NOT NULL,
        mode TEXT DEFAULT 'full',    -- 'full' | 'incremental'
        pk_cols TEXT DEFAULT '[]',   -- JSON 数组，如 '["id"]'
        cursor_col TEXT DEFAULT '',
        lookback_minutes INTEGER DEFAULT 10,
        columns TEXT NOT NULL,       -- JSON 数组，如 '["id","amount","updated_at"]'
        description TEXT DEFAULT '', -- 表的中文描述
        enabled INTEGER DEFAULT 1,
        create_cci INTEGER DEFAULT 1,       -- SQL Server: 建聚集列存储索引 cci_{dst_table}
        create_pk_index INTEGER DEFAULT 1   -- SQL Server: 建主键唯一非聚集索引 ix_{dst_table}_id
    );

    -- 4. 任务执行批次记录
    CREATE TABLE IF NOT EXISTS task_runs (
        id INTEGER PRIMARY KEY AUTOINCREMENT,
        task_id INTEGER NOT NULL,
        kind TEXT DEFAULT 'SYNC',    -- 'SYNC' 同步 | 'REORG' CCI 索引重组子任务
        trigger_by TEXT NOT NULL,    -- 'API' | 'MANUAL'
        status TEXT NOT NULL,        -- 'RUNNING' | 'SUCCESS' | 'PARTIAL_FAILED' | 'FAILED'
        started_at TEXT NOT NULL,
        finished_at TEXT DEFAULT '',
        duration REAL DEFAULT 0,
        total_rows INTEGER DEFAULT 0,
        logs TEXT DEFAULT ''
    );

    -- 5. 单表执行明细日志
    CREATE TABLE IF NOT EXISTS task_run_details (
        id INTEGER PRIMARY KEY AUTOINCREMENT,
        run_id INTEGER NOT NULL,
        table_name TEXT NOT NULL,
        mode TEXT NOT NULL,
        watermark TEXT DEFAULT '',
        rows_count INTEGER DEFAULT 0,
        duration REAL DEFAULT 0,
        status TEXT NOT NULL,
        error_msg TEXT DEFAULT ''
    );

    -- 6. 管理员账号（唯一一行，首次登录时初始化）
    CREATE TABLE IF NOT EXISTS admin_user (
        id INTEGER PRIMARY KEY CHECK (id = 1),
        username TEXT NOT NULL,
        password_hash TEXT NOT NULL,   -- pbkdf2_sha256$迭代次数$salt$hash
        created_at TEXT NOT NULL,
        updated_at TEXT NOT NULL
    );

    -- 7. 登录会话（Web 控制台使用，不影响业务 API）
    CREATE TABLE IF NOT EXISTS auth_sessions (
        token_hash TEXT PRIMARY KEY,   -- 会话令牌的 SHA-256（不存明文）
        created_at INTEGER NOT NULL,
        expires_at INTEGER NOT NULL
    );
    """)
    for ddl in (
        "ALTER TABLE connections ADD COLUMN enabled INTEGER DEFAULT 1",
        "ALTER TABLE connections ADD COLUMN env_prefix TEXT DEFAULT ''",
        "ALTER TABLE task_tables ADD COLUMN description TEXT DEFAULT ''",
        "ALTER TABLE tasks ADD COLUMN description TEXT DEFAULT ''",
        "ALTER TABLE task_tables ADD COLUMN create_cci INTEGER DEFAULT 1",
        "ALTER TABLE task_tables ADD COLUMN create_pk_index INTEGER DEFAULT 1",
        "ALTER TABLE task_runs ADD COLUMN kind TEXT DEFAULT 'SYNC'",
        "ALTER TABLE tasks ADD COLUMN dst_prefix TEXT DEFAULT 'ods_'",
    ):
        try:
            cur.execute(ddl)
        except sqlite3.OperationalError:
            pass  # 字段已存在时直接跳过
    conn.commit()
    conn.close()