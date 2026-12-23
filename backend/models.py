import os
import sqlite3
from datetime import datetime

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
        type TEXT NOT NULL,          -- 'mysql' | 'mssql' | 'postgres' | 'ducklake'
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
        expires_at INTEGER NOT NULL,
        user_id INTEGER,               -- app_users.id（NULL = 管理员会话）
        is_admin INTEGER DEFAULT 1
    );

    -- 7b. 普通用户（用户管理：工号登录、初始密码=工号、首次登录强制改密）
    CREATE TABLE IF NOT EXISTS app_users (
        id INTEGER PRIMARY KEY AUTOINCREMENT,
        emp_no TEXT NOT NULL UNIQUE,        -- 工号（登录名）
        username TEXT NOT NULL,             -- 用户名（显示名）
        password_hash TEXT NOT NULL,        -- pbkdf2_sha256$迭代次数$salt$hash（同 admin 规格）
        must_change_password INTEGER DEFAULT 1,  -- 首次登录强制改密
        enabled INTEGER DEFAULT 1,
        created_at TEXT NOT NULL
    );

    -- 8. 转换任务（DuckDB SQL Transform）
    CREATE TABLE IF NOT EXISTS transform_tasks (
        id INTEGER PRIMARY KEY AUTOINCREMENT,
        name TEXT NOT NULL,
        description TEXT DEFAULT '',
        enabled INTEGER DEFAULT 1,
        resources TEXT DEFAULT '{}',   -- JSON: threads/memory_limit/timeout_seconds/max_temp_directory_size
        last_status TEXT DEFAULT 'IDLE',
        last_run_at TEXT DEFAULT ''
    );

    -- 9. 转换任务输入源（注册为 DuckDB 可查询对象）
    CREATE TABLE IF NOT EXISTS transform_sources (
        id INTEGER PRIMARY KEY AUTOINCREMENT,
        task_id INTEGER NOT NULL,
        alias TEXT NOT NULL,             -- DuckDB 中的别名（SQL 步骤里引用）
        datasource_id INTEGER NOT NULL,  -- connections.id（复用连接配置，不重复存凭据）
        source_ref TEXT NOT NULL,        -- [库.]schema.表 或 源查询 SQL
        is_query INTEGER DEFAULT 0,      -- 1 = source_ref 为查询（mssql 用 T-SQL，mysql/pg 用 DuckDB 方言）
        read_mode TEXT DEFAULT 'materialize',  -- 'scan' 远程扫描 | 'materialize' 本地物化
        columns TEXT DEFAULT '[]',       -- JSON 数组（空 = 全部列）
        filter_sql TEXT DEFAULT '',      -- 不含 WHERE 关键字的过滤条件（仅表模式）
        filter_note TEXT DEFAULT '',     -- 过滤条件的业务说明（人工填写，导出 Git 的 sources.yml）
        decode_columns TEXT DEFAULT '[]',-- JSON 数组：需 GBK 解码的列（空 = 表模式自动识别）
        allow_missing INTEGER DEFAULT 0,      -- 1 = 可选输入（源表不存在时按占位列定义建空表，如增量模型自引用）
        placeholder_columns TEXT DEFAULT '',  -- 占位列定义：'year VARCHAR, month VARCHAR'（可选输入首跑用）
        description TEXT DEFAULT ''
    );

    -- 10. 转换 SQL 步骤（同一任务同一 DuckDB 会话内串行执行）
    CREATE TABLE IF NOT EXISTS transform_steps (
        id INTEGER PRIMARY KEY AUTOINCREMENT,
        task_id INTEGER NOT NULL,
        seq INTEGER NOT NULL,
        step_key TEXT NOT NULL,          -- 步骤 ID（如 monthly）
        name TEXT DEFAULT '',
        sql_text TEXT NOT NULL,          -- DuckDB 方言 SQL
        is_result INTEGER DEFAULT 0      -- 1 = 结果步骤（须为返回结果集的 SELECT）
    );

    -- 11. 转换输出目标（第一版单目标输出）
    CREATE TABLE IF NOT EXISTS transform_targets (
        id INTEGER PRIMARY KEY AUTOINCREMENT,
        task_id INTEGER NOT NULL,
        datasource_id INTEGER NOT NULL,
        schema_name TEXT DEFAULT '',
        table_name TEXT NOT NULL,
        write_mode TEXT DEFAULT 'OVERWRITE',  -- 'APPEND' | 'OVERWRITE' | 'UPSERT'
        key_columns TEXT DEFAULT '[]',   -- UPSERT 唯一键
        allow_empty INTEGER DEFAULT 0,   -- 1 = 允许空结果全量覆盖
        with_audit INTEGER DEFAULT 1     -- 1 = 附带 duckengine_createtime/updatetime 审计字段
    );

    -- 12. 转换运行批次（含配置快照，可追溯每次运行的配置版本）
    CREATE TABLE IF NOT EXISTS transform_runs (
        id INTEGER PRIMARY KEY AUTOINCREMENT,
        task_id INTEGER NOT NULL,
        trigger_by TEXT NOT NULL,        -- 'API' | 'MANUAL' | 'SCHED'
        status TEXT NOT NULL,            -- 'RUNNING'|'SUCCESS'|'FAILED'|'CANCELLED'|'TIMEOUT'
        config_snapshot TEXT DEFAULT '', -- 运行时冻结的任务配置 JSON
        publication_state TEXT DEFAULT '',-- '' | 'COMMITTED' | 'ABORTED' | 'COMMIT_UNKNOWN'
        rows_written INTEGER DEFAULT 0,
        started_at TEXT NOT NULL,
        finished_at TEXT DEFAULT '',
        duration REAL DEFAULT 0,
        logs TEXT DEFAULT ''
    );

    -- 13. 转换步骤执行明细
    CREATE TABLE IF NOT EXISTS transform_step_runs (
        id INTEGER PRIMARY KEY AUTOINCREMENT,
        run_id INTEGER NOT NULL,
        step_key TEXT NOT NULL,
        seq INTEGER NOT NULL,
        name TEXT DEFAULT '',
        status TEXT NOT NULL,            -- 'SUCCESS' | 'FAILED' | 'SKIPPED'
        row_count INTEGER DEFAULT 0,
        duration REAL DEFAULT 0,
        error_msg TEXT DEFAULT ''
    );

    -- 14. 转换任务版本历史（每次保存留快照，Git 之外的本地回滚兜底）
    CREATE TABLE IF NOT EXISTS transform_task_versions (
        id INTEGER PRIMARY KEY AUTOINCREMENT,
        task_id INTEGER NOT NULL,
        version INTEGER NOT NULL,        -- 任务内递增版本号
        saved_at TEXT NOT NULL,
        summary TEXT DEFAULT '',         -- 与上一版本的变更摘要
        snapshot TEXT NOT NULL           -- 完整配置 JSON（{task, sources, steps, target}）
    );

    -- 15. 转换数据模型（DBT models 式：一个任务多个模型，模型间可调用，每模型写一张表）
    CREATE TABLE IF NOT EXISTS transform_models (
        id INTEGER PRIMARY KEY AUTOINCREMENT,
        task_id INTEGER NOT NULL,
        seq INTEGER NOT NULL,
        model_key TEXT NOT NULL,            -- 下游模型引用名（SQL 里 FROM model_key）
        name TEXT DEFAULT '',
        description TEXT DEFAULT '',        -- 模型业务说明（导出 Git 的 models 文档）
        sql_text TEXT NOT NULL,             -- DuckDB SQL（可多语句，最后一句 SELECT 为输出）
        datasource_id INTEGER NOT NULL,
        schema_name TEXT DEFAULT '',
        table_name TEXT NOT NULL,
        write_mode TEXT DEFAULT 'OVERWRITE',-- 'APPEND' | 'OVERWRITE' | 'UPSERT'
        key_columns TEXT DEFAULT '[]',
        allow_empty INTEGER DEFAULT 0,
        with_audit INTEGER DEFAULT 1
    );

    -- 16. 数据资产（跨任务共享的表：源头表/视图 + 转换模型产出表，统一字段字典）
    CREATE TABLE IF NOT EXISTS data_assets (
        id INTEGER PRIMARY KEY AUTOINCREMENT,
        asset_type TEXT DEFAULT 'SOURCE',   -- 'SOURCE' 源头表/视图 | 'MODEL' 转换模型产出表
        name TEXT NOT NULL,                 -- 展示名（默认表名）
        datasource_id INTEGER NOT NULL,     -- connections.id（SOURCE=源库连接；MODEL=输出目标连接）
        schema_name TEXT DEFAULT '',
        source_ref TEXT NOT NULL,           -- SOURCE: [库.]schema.表 | MODEL: 表名
        is_query INTEGER DEFAULT 0,         -- 查询输入不登记资产（任务私有）
        description TEXT DEFAULT '',        -- 业务说明（人工维护）
        producer_task_id INTEGER,           -- MODEL: 产出任务（SOURCE 为空）
        producer_model_key TEXT DEFAULT '', -- MODEL: 产出模型
        created_at TEXT DEFAULT '',
        updated_at TEXT DEFAULT ''
    );

    -- 17. 资产字段字典（列业务说明：任务侧共享联动，任务级覆盖优先）
    CREATE TABLE IF NOT EXISTS data_asset_columns (
        id INTEGER PRIMARY KEY AUTOINCREMENT,
        asset_id INTEGER NOT NULL,
        column_name TEXT NOT NULL,
        data_type TEXT DEFAULT '',
        description TEXT DEFAULT ''
    );

    -- 18. 阶段耗时明细（抽取/计算/写入 三阶段，性能统计看板用；按事件流记录）
    CREATE TABLE IF NOT EXISTS perf_timings (
        id INTEGER PRIMARY KEY AUTOINCREMENT,
        run_id INTEGER NOT NULL,           -- task_runs.id 或 transform_runs.id（kind 区分）
        kind TEXT DEFAULT 'SYNC',          -- 'SYNC' | 'REORG' | 'TRANSFORM'
        task_id INTEGER NOT NULL,
        phase TEXT NOT NULL,               -- 'EXTRACT' 抽取 | 'COMPUTE' 计算 | 'WRITE' 写入
        step TEXT DEFAULT '',              -- source_extract/input_extract/sql_stmt/target_write/index_build/publish
        db_type TEXT DEFAULT '',           -- 涉及库类型 mysql/mssql/postgres（抽取=源、写入=目标）
        conn_id INTEGER DEFAULT NULL,
        object_name TEXT DEFAULT '',       -- 表名/输入别名/模型 ID
        rows_count INTEGER DEFAULT 0,
        duration REAL DEFAULT 0,
        detail TEXT DEFAULT '',
        created_at TEXT DEFAULT ''
    );

    -- 19. SQL 工作台查询历史
    CREATE TABLE IF NOT EXISTS workbench_history (
        id INTEGER PRIMARY KEY AUTOINCREMENT,
        created_at TEXT NOT NULL,
        conn_ids TEXT DEFAULT '[]',   -- 会话挂载的连接 ID（JSON）
        sql_text TEXT NOT NULL,
        status TEXT NOT NULL,         -- 'SUCCESS' | 'FAILED' | 'TIMEOUT' | 'CANCELLED'
        row_count INTEGER DEFAULT 0,
        duration REAL DEFAULT 0,
        error_msg TEXT DEFAULT ''
    );

    -- 20. 文件数据集（type='file' 连接下上传的文件记录，一文件=一表）
    CREATE TABLE IF NOT EXISTS file_datasets (
        id INTEGER PRIMARY KEY AUTOINCREMENT,
        conn_id INTEGER NOT NULL,        -- connections.id（type='file'）
        table_name TEXT NOT NULL,        -- dataset.duckdb main schema 下的表名
        original_name TEXT DEFAULT '',   -- 原始文件名（留存可下载）
        stored_name TEXT DEFAULT '',     -- 服务器留存文件名（uploads/ 下）
        description TEXT DEFAULT '',
        row_count INTEGER DEFAULT 0,
        columns TEXT DEFAULT '[]',       -- [{"name","type"}]
        file_size INTEGER DEFAULT 0,
        created_at TEXT NOT NULL
    );

    -- 21. 湖仓维护定时配置（DuckLake 快照保留期清理，每连接一行）
    CREATE TABLE IF NOT EXISTS lake_maint_schedule (
        id INTEGER PRIMARY KEY AUTOINCREMENT,
        conn_id INTEGER NOT NULL,
        keep_days INTEGER DEFAULT 90,
        run_at TEXT DEFAULT '03:00',      -- 每天执行时刻 HH:MM
        enabled INTEGER DEFAULT 0
    );

    -- 22. 湖仓维护执行记录（定时/手动清理留存）
    CREATE TABLE IF NOT EXISTS lake_maint_runs (
        id INTEGER PRIMARY KEY AUTOINCREMENT,
        conn_id INTEGER NOT NULL,
        started_at TEXT NOT NULL,
        keep_days INTEGER DEFAULT 90,
        status TEXT DEFAULT 'SUCCESS',
        message TEXT DEFAULT '',
        steps TEXT DEFAULT '[]',
        duration REAL DEFAULT 0
    );

    -- 23. SQL 工作台保存的 SQL 文件（备查 / 复用）
    CREATE TABLE IF NOT EXISTS workbench_sql_files (
        id INTEGER PRIMARY KEY AUTOINCREMENT,
        name TEXT NOT NULL,
        sql_text TEXT NOT NULL,
        created_at TEXT NOT NULL,
        updated_at TEXT NOT NULL
    );

    -- 24. 系统参数（key/value，系统管理页可调：mssql_query_timeout / 抽取重试策略等）
    CREATE TABLE IF NOT EXISTS app_settings (
        key TEXT PRIMARY KEY,
        value TEXT NOT NULL,
        updated_at TEXT NOT NULL
    );

    -- 25. 数据比对定义（公共 Data Diff，可复用的比对配置）
    CREATE TABLE IF NOT EXISTS diff_definitions (
        id INTEGER PRIMARY KEY AUTOINCREMENT,
        name TEXT NOT NULL,
        left_ref_json TEXT NOT NULL,
        right_ref_json TEXT NOT NULL,
        rules_json TEXT NOT NULL DEFAULT '{}',
        group_by_json TEXT NOT NULL DEFAULT '[]',
        owner TEXT DEFAULT '',
        revision INTEGER DEFAULT 1,
        created_at TEXT NOT NULL,
        updated_at TEXT NOT NULL
    );

    -- 26. 数据比对运行（异步作业；大结果存 diff_artifacts 指向的 Parquet 文件）
    CREATE TABLE IF NOT EXISTS diff_runs (
        id INTEGER PRIMARY KEY AUTOINCREMENT,
        definition_id INTEGER,
        definition_revision INTEGER DEFAULT 0,
        name TEXT DEFAULT '',
        left_ref_json TEXT NOT NULL,
        right_ref_json TEXT NOT NULL,
        rules_json TEXT NOT NULL DEFAULT '{}',
        group_by_json TEXT NOT NULL DEFAULT '[]',
        status TEXT DEFAULT 'RUNNING',
        resolved_versions TEXT DEFAULT '{}',
        consistency TEXT DEFAULT '',
        summary_json TEXT DEFAULT '{}',
        error TEXT DEFAULT '',
        artifact_rows INTEGER DEFAULT 0,
        duration REAL DEFAULT 0,
        started_at TEXT NOT NULL,
        finished_at TEXT
    );

    -- 27. 比对产物（明细行 Parquet / 导出文件；大结果不进 SQLite）
    CREATE TABLE IF NOT EXISTS diff_artifacts (
        id INTEGER PRIMARY KEY AUTOINCREMENT,
        run_id INTEGER NOT NULL,
        kind TEXT NOT NULL,
        path TEXT NOT NULL,
        checksum TEXT DEFAULT '',
        rows INTEGER DEFAULT 0,
        size INTEGER DEFAULT 0,
        created_at TEXT NOT NULL,
        expires_at TEXT
    );

    -- 28. 湖仓操作审计（维护/备份/恢复，actor + 参数 + 结果）
    CREATE TABLE IF NOT EXISTS lake_operations (
        id INTEGER PRIMARY KEY AUTOINCREMENT,
        catalog_connection_id INTEGER NOT NULL,
        operation TEXT NOT NULL,
        parameters TEXT DEFAULT '{}',
        dry_run INTEGER DEFAULT 0,
        actor TEXT DEFAULT '',
        status TEXT DEFAULT 'SUCCESS',
        audit TEXT DEFAULT '',
        duration REAL DEFAULT 0,
        created_at TEXT NOT NULL
    );

    -- 29. 湖仓备份清单（目录库快照版本 + 数据文件摘要 + 恢复演练状态）
    CREATE TABLE IF NOT EXISTS lake_backup_manifests (
        id INTEGER PRIMARY KEY AUTOINCREMENT,
        catalog_connection_id INTEGER NOT NULL,
        catalog_version INTEGER,
        backup_path TEXT NOT NULL,
        manifest_path TEXT NOT NULL,
        checksums TEXT DEFAULT '{}',
        file_count INTEGER DEFAULT 0,
        total_bytes INTEGER DEFAULT 0,
        restore_test_status TEXT DEFAULT 'UNTESTED',
        restore_test_note TEXT DEFAULT '',
        rpo_note TEXT DEFAULT '',
        created_at TEXT NOT NULL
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
        "ALTER TABLE transform_sources ADD COLUMN column_descriptions TEXT DEFAULT '{}'",
        "ALTER TABLE transform_sources ADD COLUMN filter_note TEXT DEFAULT ''",
        "ALTER TABLE transform_sources ADD COLUMN asset_id INTEGER DEFAULT NULL",
        "ALTER TABLE transform_task_versions ADD COLUMN change_note TEXT DEFAULT ''",
        "ALTER TABLE connections ADD COLUMN data_path TEXT DEFAULT ''",  # ducklake: Parquet 数据文件目录
        "ALTER TABLE transform_sources ADD COLUMN allow_missing INTEGER DEFAULT 0",
        "ALTER TABLE transform_sources ADD COLUMN placeholder_columns TEXT DEFAULT ''",
        "ALTER TABLE file_datasets ADD COLUMN stored_name TEXT DEFAULT ''",
        "ALTER TABLE transform_tasks ADD COLUMN doc_text TEXT DEFAULT ''",   # 任务文档（markdown，随 Git 导出 overview.md）
        "ALTER TABLE transform_runs ADD COLUMN output_snapshots TEXT DEFAULT '{}'",  # 运行产出快照映射 {"model_key": snapshot_id}（ducklake 时间旅行定位）
        "ALTER TABLE transform_sources ADD COLUMN upstream_kind TEXT DEFAULT ''",    # 上游关联（血缘声明）：''|'sync'|'transform'
        "ALTER TABLE transform_sources ADD COLUMN upstream_ref TEXT DEFAULT '{}'",   # JSON: sync:{task_id,table_id} | transform:{task_id,model_key}
        "ALTER TABLE transform_models ADD COLUMN extra_targets TEXT DEFAULT '[]'",   # JSON 数组：附加发布目标（主目标之后发布，如最终库）
        "ALTER TABLE transform_tasks ADD COLUMN prerequisites TEXT DEFAULT '[]'",    # JSON 数组：前置任务 [{kind:'sync'|'transform',task_id,table_id?}]
        "ALTER TABLE transform_step_runs ADD COLUMN phase TEXT DEFAULT ''",          # 执行阶段：PREREQ|MODEL|PUBLISH
        "ALTER TABLE transform_step_runs ADD COLUMN target_ref TEXT DEFAULT ''",     # 发布目标标识（多目标发布明细区分）
        "ALTER TABLE workbench_sql_files ADD COLUMN conn_ids TEXT DEFAULT '[]'",     # SQL 文件关联的查询连接 [{conn_id,alias}]（打开时直接开窗口复用）
        "ALTER TABLE auth_sessions ADD COLUMN user_id INTEGER DEFAULT NULL",        # app_users.id（NULL=管理员会话）
        "ALTER TABLE auth_sessions ADD COLUMN is_admin INTEGER DEFAULT 1",
        "ALTER TABLE connections ADD COLUMN created_by INTEGER DEFAULT NULL",       # 归属（app_users.id；NULL=公共/管理员/调度平台创建）
        "ALTER TABLE tasks ADD COLUMN created_by INTEGER DEFAULT NULL",
        "ALTER TABLE transform_tasks ADD COLUMN created_by INTEGER DEFAULT NULL",
        "ALTER TABLE diff_definitions ADD COLUMN created_by INTEGER DEFAULT NULL",
    ):
        try:
            cur.execute(ddl)
        except sqlite3.OperationalError:
            pass  # 字段已存在时直接跳过

    # 一次性迁移：旧「步骤 + 单目标」→「多模型」（模型表为空且旧目标表有数据时执行）
    has_models = cur.execute("SELECT COUNT(*) FROM transform_models").fetchone()[0]
    has_targets = cur.execute("SELECT COUNT(*) FROM transform_targets").fetchone()[0]
    if not has_models and has_targets:
        for tgt in cur.execute("SELECT * FROM transform_targets ORDER BY task_id").fetchall():
            steps = cur.execute(
                "SELECT * FROM transform_steps WHERE task_id = ? ORDER BY seq, id",
                (tgt["task_id"],)).fetchall()
            if not steps:
                continue
            result_step = [s for s in steps if s["is_result"]]
            key = (result_step[-1]["step_key"] if result_step else steps[-1]["step_key"]) or "model1"
            name = ((result_step[-1]["name"] if result_step else steps[-1]["name"]) or "")
            sql_text = "\n\n".join(s["sql_text"].rstrip().rstrip(";") for s in steps)
            cur.execute(
                "INSERT INTO transform_models (task_id, seq, model_key, name, description, sql_text, "
                "datasource_id, schema_name, table_name, write_mode, key_columns, allow_empty, with_audit) "
                "VALUES (?, 1, ?, ?, '', ?, ?, ?, ?, ?, ?, ?, ?)",
                (tgt["task_id"], key, name, sql_text, tgt["datasource_id"], tgt["schema_name"],
                 tgt["table_name"], tgt["write_mode"], tgt["key_columns"], tgt["allow_empty"],
                 tgt["with_audit"]))
    conn.commit()
    conn.close()


# --- 系统参数（app_settings）：系统管理页可调，运行时读取 ---

# 参数默认值（秒）：
# - mssql_query_timeout：mssql 扩展查询静默超时（0=不限）。扩展默认仅 30 秒，
#   源库走 linked server 视图等慢查询会在此超时被断连（报 "Connection closed while waiting for COLMETADATA"）
# - extract_retry_count / extract_retry_interval：源库抽取遇连接类瞬时错误的重抽次数 / 间隔
SETTING_DEFAULTS = {
    "mssql_query_timeout": "300",
    "extract_retry_count": "2",
    "extract_retry_interval": "30",
}


def get_setting(key: str, default: str = "") -> str:
    """读取系统参数；未配置时用 SETTING_DEFAULTS，再兜底 default。"""
    if key in SETTING_DEFAULTS:
        default = SETTING_DEFAULTS[key]
    try:
        conn = get_db()
        row = conn.execute("SELECT value FROM app_settings WHERE key = ?", (key,)).fetchone()
        conn.close()
        return row["value"] if row and row["value"] not in (None, "") else default
    except Exception:
        return default


def set_setting(key: str, value):
    """写入系统参数（upsert）。"""
    conn = get_db()
    conn.execute(
        "INSERT INTO app_settings (key, value, updated_at) VALUES (?, ?, ?) "
        "ON CONFLICT(key) DO UPDATE SET value = excluded.value, updated_at = excluded.updated_at",
        (key, str(value), datetime.now().strftime("%Y-%m-%d %H:%M:%S")))
    conn.commit()
    conn.close()


def perf_record(run_id, kind, task_id, phase, step="", db_type="", conn_id=None,
                object_name="", rows_count=0, duration=0.0, detail=""):
    """记录一条阶段耗时（抽取/计算/写入）。统计失败不影响主流程。"""
    try:
        conn = get_db()
        conn.execute(
            "INSERT INTO perf_timings (run_id, kind, task_id, phase, step, db_type, conn_id, "
            "object_name, rows_count, duration, detail, created_at) VALUES (?,?,?,?,?,?,?,?,?,?,?,?)",
            (run_id, kind, task_id, phase, step, db_type, conn_id,
             object_name, int(rows_count or 0), round(float(duration or 0), 3), detail or "",
             datetime.now().strftime("%Y-%m-%d %H:%M:%S")))
        conn.commit()
        conn.close()
    except Exception:
        pass