"""SQL Server DDL 直连工具（仅目标库为 mssql 时使用）

DuckDB 的 mssql 扩展只能做建表 / 增删改查，无法表达
CREATE ... INDEX / ALTER INDEX ... REORGANIZE 这类 T-SQL DDL，
因此索引维护、干净删表等操作通过 pymssql 直连目标库执行。

索引命名规范（与建表脚本保持一致）：
  - 聚集列存储索引：      cci_{dst_table}
  - 主键唯一非聚集索引：  ix_{dst_table}_{pk1_pk2...}   （默认 pk=id 时即 ix_{dst_table}_id）

键列类型说明：
  DuckDB 建表默认把字符串列建成 NVARCHAR(MAX)，而 SQL Server 不允许 MAX 类型
  作索引键列。因此建唯一非聚集索引前需把键列收窄为有限长度（450 字符上限，
  复合主键均分）。注意：在"带 CCI + 大数据量"的表上原地 ALTER COLUMN 会触发
  列存储 secondary dictionary 上限（错误 35357），故流程必须是
  「空表灌数前归一化」或「删 CCI → 改列 → 重建 CCI」。
"""
import time

import pymssql


# ---------------------------------------------------------------------------
# 连接
# ---------------------------------------------------------------------------
def parse_mssql_dsn(dsn: str) -> dict:
    """解析 ODBC 风格 DSN：Server=host,port;Database=db;User Id=u;Password=p;...

    支持 Password={xxx} 花括号写法（密码含特殊字符时的转义形式）。
    """
    kv = {}
    for part in dsn.split(";"):
        part = part.strip()
        if not part or "=" not in part:
            continue
        k, v = part.split("=", 1)
        v = v.strip()
        if v.startswith("{") and v.endswith("}"):
            v = v[1:-1]
        kv[k.strip().lower()] = v

    server = (kv.get("server") or kv.get("data source") or kv.get("addr")
              or kv.get("address") or kv.get("host") or "")
    host, port = server, "1433"
    if "," in server:
        host, port = server.rsplit(",", 1)
    elif ":" in server:
        host, port = server.rsplit(":", 1)
    return {
        "server": host.strip(),
        "port": int(port.strip() or 1433),
        "user": kv.get("user id") or kv.get("uid") or kv.get("user") or "",
        "password": kv.get("password") or kv.get("pwd") or "",
        "database": kv.get("database") or kv.get("initial catalog") or "",
    }


def ddl_connect(dsn: str):
    """按渲染后的 mssql DSN 建立 pymssql 直连（autocommit，DDL 即时生效）"""
    p = parse_mssql_dsn(dsn)
    return pymssql.connect(
        server=p["server"], port=p["port"],
        user=p["user"], password=p["password"], database=p["database"],
        autocommit=True, login_timeout=10,
    )


# ---------------------------------------------------------------------------
# 标识符与命名
# ---------------------------------------------------------------------------
def quote_ident(name: str) -> str:
    """T-SQL 方括号安全引用标识符"""
    return "[" + name.replace("]", "]]") + "]"


def cci_name(dst_table: str) -> str:
    return f"cci_{dst_table}"


def pk_index_name(dst_table: str, pk_cols: list) -> str:
    return f"ix_{dst_table}_" + "_".join(pk_cols)


def resolve_pk_cols(cols: list, pk_cols: list) -> list:
    """索引键列解析：优先配置的主键；未配置时回退取 id 列；都没有则为空"""
    pk = list(pk_cols) if pk_cols else []
    if not pk and "id" in cols:
        pk = ["id"]
    return pk


# ---------------------------------------------------------------------------
# 元数据查询
# ---------------------------------------------------------------------------
def mssql_table_exists(conn, schema: str, table: str) -> bool:
    cur = conn.cursor()
    try:
        cur.execute(
            "SELECT 1 FROM sys.tables t JOIN sys.schemas s ON s.schema_id = t.schema_id "
            "WHERE s.name = %s AND t.name = %s",
            (schema, table),
        )
        return cur.fetchone() is not None
    finally:
        cur.close()


def index_exists(conn, schema: str, table: str, index_name: str) -> bool:
    cur = conn.cursor()
    try:
        cur.execute(
            "SELECT 1 FROM sys.indexes i "
            "JOIN sys.objects o ON o.object_id = i.object_id "
            "JOIN sys.schemas s ON s.schema_id = o.schema_id "
            "WHERE s.name = %s AND o.name = %s AND i.name = %s",
            (schema, table, index_name),
        )
        return cur.fetchone() is not None
    finally:
        cur.close()


def key_column_types(conn, schema: str, table: str, pk_cols: list) -> list:
    """查询键列当前类型，返回 [(name, type_name, max_length, is_nullable)]"""
    if not pk_cols:
        return []
    cur = conn.cursor()
    try:
        marks = ", ".join(["%s"] * len(pk_cols))
        cur.execute(
            "SELECT c.name, ty.name, c.max_length, c.is_nullable FROM sys.columns c "
            "JOIN sys.types ty ON ty.user_type_id = c.user_type_id "
            f"WHERE c.object_id = OBJECT_ID(%s) AND c.name IN ({marks})",
            [f"{schema}.{table}"] + list(pk_cols),
        )
        return cur.fetchall()
    finally:
        cur.close()


def need_key_normalize(conn, schema: str, table: str, pk_cols: list) -> bool:
    """键列中是否存在不可作索引键列的 MAX 类型（nvarchar/varchar(max)）"""
    for _, ty_name, max_length, _ in key_column_types(conn, schema, table, pk_cols):
        if ty_name in ("nvarchar", "varchar", "nchar", "char") and max_length == -1:
            return True
    return False


# ---------------------------------------------------------------------------
# DDL 操作
# ---------------------------------------------------------------------------
def narrow_varchar_columns(conn, schema: str, table: str, lengths: dict, log=None) -> int:
    """按源列定义长度把 varchar/nvarchar(max) 收窄为 NVARCHAR(len)（LOB 行外存储 → 行内，
    SELECT * / 大结果查询大幅提速）。lengths: {列名小写: 源字符数}，仅收窄 1<=len<=4000 的列。

    应在「空表」状态下、建 CCI 之前调用（与 normalize_index_key_columns 同约束）；
    表已有数据时不做（逐列 ALTER 触发表重写，交给 scripts/narrow_mssql_columns.py 整表重建）。
    返回收窄列数。"""
    if not lengths:
        return 0
    cur = conn.cursor()
    n = 0
    try:
        cur.execute(
            "SELECT c.name, ty.name, c.is_nullable FROM sys.columns c "
            "JOIN sys.types ty ON ty.user_type_id = c.user_type_id "
            "JOIN sys.tables t ON t.object_id = c.object_id "
            "JOIN sys.schemas s ON s.schema_id = t.schema_id "
            "WHERE s.name = %s AND t.name = %s AND c.max_length = -1 "
            "AND ty.name IN (N'nvarchar', N'varchar')",
            (schema, table))
        targets = cur.fetchall()
        for name, ty_name, is_nullable in targets:
            ln = lengths.get(str(name).lower())
            if not ln:
                continue
            ln = int(ln)
            if not (1 <= ln <= 4000):
                continue
            null_sql = "NULL" if is_nullable else "NOT NULL"
            try:
                cur.execute(
                    f"ALTER TABLE {quote_ident(schema)}.{quote_ident(table)} "
                    f"ALTER COLUMN {quote_ident(name)} NVARCHAR({ln}) {null_sql}")
            except Exception as e:
                raise RuntimeError(f"列收窄失败 [{name}]: {e}") from e
            n += 1
            if log:
                log("INFO", f"列收窄: [{name}] {ty_name}(max) → NVARCHAR({ln})（按源定义，行内存储）")
        conn.commit()
    finally:
        cur.close()
    return n


def normalize_index_key_columns(conn, schema: str, table: str, pk_cols: list, log=None) -> list:
    """索引键列类型归一化：nvarchar/varchar(max) → 有限长度（复合主键均分 450 字符上限）。

    仅做 ALTER COLUMN，不处理索引。应在「空表」或「已删 CCI」状态下调用——
    在带 CCI 的大表上原地 ALTER 会触发列存储字典上限（错误 35357）。
    返回 [(级别, 消息)] 日志行，并通过 log(level, msg) 即时流式输出。
    """
    logs = []
    if not pk_cols:
        return logs
    per = max(10, 450 // len(pk_cols))

    def emit(level, msg):
        logs.append((level, msg))
        if log:
            log(level, msg)

    for name, ty_name, max_length, is_nullable in key_column_types(conn, schema, table, pk_cols):
        if ty_name in ("nvarchar", "varchar", "nchar", "char") and max_length == -1:
            family = "NVARCHAR" if ty_name in ("nvarchar", "nchar") else "VARCHAR"
            null_sql = "NULL" if is_nullable else "NOT NULL"
            cur = conn.cursor()
            try:
                cur.execute(
                    f"ALTER TABLE {quote_ident(schema)}.{quote_ident(table)} "
                    f"ALTER COLUMN {quote_ident(name)} {family}({per}) {null_sql}"
                )
            except Exception as e:
                raise RuntimeError(f"键列类型归一化失败 [{name}]: {e}") from e
            finally:
                cur.close()
            emit("INFO", f"键列类型归一化: [{name}] {ty_name}(max) → {family}({per})（使其可作索引键列）")
    return logs


def ensure_indexes(conn, schema: str, dst_table: str, cols: list,
                   create_cci: bool, create_pk_index: bool, pk_cols: list, log=None) -> list:
    """确保表的 CCI / 主键唯一非聚集索引存在（幂等），返回 [(级别, 消息)] 日志行。

    执行顺序：
      ① 键列类型归一化（若需改列且表上已有 CCI：先删 CCI，改完由 ②/兜底重建）
      ② CCI 缺失则创建
      ③ 主键唯一非聚集索引缺失则创建

    - 缺失则创建，已存在则跳过（每次同步检查，覆盖存量表补建场景）
    - pk_cols 为空时回退取 id 列；两者都没有则跳过非聚集索引并 WARN
    - 索引创建失败抛 RuntimeError（调用方将该表标记为 FAILED）
    """
    logs = []

    def emit(level, msg):
        logs.append((level, msg))
        if log:
            log(level, msg)

    cci = cci_name(dst_table)
    pk = resolve_pk_cols(cols, pk_cols)

    # ① 键列类型归一化（在建 CCI 之前处理，避免大表列存储字典问题）
    dropped_cci = False
    if create_pk_index and pk and need_key_normalize(conn, schema, dst_table, pk):
        if index_exists(conn, schema, dst_table, cci):
            cur = conn.cursor()
            try:
                cur.execute(f"DROP INDEX {quote_ident(cci)} ON {quote_ident(schema)}.{quote_ident(dst_table)}")
            finally:
                cur.close()
            dropped_cci = True
            emit("INFO", f"键列类型归一化需改列，先删除列存储索引 {cci}，归一化后重建（规避列存储字典上限）")
        normalize_index_key_columns(conn, schema, dst_table, pk, log=log)
        if dropped_cci and not create_cci:
            # 配置未启用 CCI 管理，但表上原本有 CCI：恢复原状
            cur = conn.cursor()
            try:
                cur.execute(
                    f"CREATE CLUSTERED COLUMNSTORE INDEX {quote_ident(cci)} "
                    f"ON {quote_ident(schema)}.{quote_ident(dst_table)}"
                )
            finally:
                cur.close()
            emit("INFO", f"重建列存储索引 {cci}（恢复归一化前的索引状态）")

    # ② CCI
    if create_cci:
        if index_exists(conn, schema, dst_table, cci):
            emit("INFO", f"索引检查: 聚集列存储索引 {cci} 已存在，跳过")
        else:
            t0 = time.time()
            cur = conn.cursor()
            try:
                cur.execute(
                    f"CREATE CLUSTERED COLUMNSTORE INDEX {quote_ident(cci)} "
                    f"ON {quote_ident(schema)}.{quote_ident(dst_table)}"
                )
            except Exception as e:
                raise RuntimeError(f"创建聚集列存储索引 {cci} 失败: {e}") from e
            finally:
                cur.close()
            emit("INFO",
                 f"创建{'（重建）' if dropped_cci else ''}聚集列存储索引 {cci} ({round(time.time() - t0, 2)}s)")
    else:
        emit("INFO", "索引策略: 未启用 CCI，跳过")

    # ③ 主键唯一非聚集索引
    if create_pk_index:
        if not pk:
            emit("WARN", "未配置主键且表中无 id 列，跳过非聚集索引")
        else:
            ix = pk_index_name(dst_table, pk)
            on_cols = ", ".join(quote_ident(c) for c in pk)
            if index_exists(conn, schema, dst_table, ix):
                emit("INFO", f"索引检查: 非聚集索引 {ix} 已存在，跳过")
            else:
                t0 = time.time()
                cur = conn.cursor()
                try:
                    cur.execute(
                        f"CREATE UNIQUE NONCLUSTERED INDEX {quote_ident(ix)} "
                        f"ON {quote_ident(schema)}.{quote_ident(dst_table)} ({on_cols})"
                    )
                except Exception as e:
                    raise RuntimeError(
                        f"创建唯一非聚集索引 {ix} ON ({on_cols}) 失败"
                        f"（请检查主键数据是否唯一）: {e}"
                    ) from e
                finally:
                    cur.close()
                emit("INFO", f"创建唯一非聚集索引 {ix} ON ({on_cols}) ({round(time.time() - t0, 2)}s)")
    else:
        emit("INFO", "索引策略: 未启用主键非聚集索引，跳过")

    return logs


def drop_table_clean(conn, schema: str, table: str):
    """干净删表：连同其上全部索引一起删除，数据页立即回收（不留残留、不占空间）"""
    cur = conn.cursor()
    try:
        cur.execute(
            f"IF OBJECT_ID(N'{schema}.{table}', N'U') IS NOT NULL "
            f"DROP TABLE {quote_ident(schema)}.{quote_ident(table)}"
        )
    finally:
        cur.close()


def reorganize_cci(conn, schema: str, table: str, index_name: str):
    """重组 CCI：合并增量 DELETE 产生的 delta store / 删除标记碎片"""
    cur = conn.cursor()
    try:
        cur.execute(
            f"ALTER INDEX {quote_ident(index_name)} "
            f"ON {quote_ident(schema)}.{quote_ident(table)} REORGANIZE"
        )
    finally:
        cur.close()
