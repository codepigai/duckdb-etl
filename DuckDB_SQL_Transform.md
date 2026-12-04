# DuckDB SQL Transform 模块开发方案

版本：v0.1（设计草案） | 日期：2026-12-04

## 1. 背景与目标

现有应用使用 DuckDB 实现数据同步，通过 Docker Compose 部署；数仓使用 SQL Server 2019 和 PostgreSQL 17（含 pgvector）。现有 dbt 项目在 Gitea 管理并稳定运行，本阶段不接管、不迁移 dbt，先开发 DuckDB SQL Transform。

目标：实现可配置、可调度、可重复执行的 SQL 转换任务，验证多次聚合、跨库关联及本地中间结果复用的价值。

原则：
- 复用现有数据源、连接器、批量读取/写入、调度、任务历史、权限、日志与告警。
- 不重写现有同步引擎；SQL Transform 作为新的任务类型。
- SQL 负责计算，应用负责输入注册、输出发布、资源控制及恢复。
- 不预设现有项目的后端语言、前端框架或数据库结构。
- 源库默认只读，生产写入通过显式配置。
- 不在本阶段实现 dbt Agent、Jinja 编译器、字段级血缘或分布式集群。

## 2. 整体架构

```mermaid
flowchart TD
    UI["统一管理界面"] --> API["现有应用后端"]
    API --> SCH["任务调度"]
    API --> DS["数据源管理"]
    SCH --> SYNC["DuckDB Sync"]
    SCH --> TRANS["DuckDB SQL Transform"]
    DS --> SYNC
    DS --> TRANS
    TRANS --> R["输入读取与注册"]
    R --> Q["DuckDB 多步骤计算"]
    Q --> V["结果校验"]
    V --> W["目标库写入组件"]
    SYNC --> DW[("SQL Server / PostgreSQL")]
    W --> DW
    DBT["既有 dbt 独立运行"] --> DW
    DW --> BI["Superset"]
```

| 模块 | 职责 | 实施方式 |
|---|---|---|
| 数据源管理 | 连接配置、凭据、连通性 | 复用 |
| 输入注册器 | 将远程表或查询注册为 DuckDB 可查询对象 | 复用并扩展 |
| SQL 执行器 | 会话、参数、多步骤执行及结果流 | 新增 |
| 发布器 | 类型映射、批量写入、事务及校验 | 复用并扩展 |
| 任务调度 | 手动、定时、依赖触发及队列 | 复用 |
| 运行管理 | 状态、取消、超时、日志及指标 | 复用并扩展 |
| 前端 | 任务配置、SQL 编辑器、预览及历史 | 新增 |

## 3. 数据读取及计算模式

| 模式 | 说明 |
|---|---|
| 远程扫描 | 使用连接器按需读取远程表，适合单次扫描 |
| 本地物化 | 将必要字段或过滤后的数据落到临时表，多步骤复用 |
| 源库计算 | 发送源库原生 SQL，进行过滤或预聚合 |
| 持久化缓存 | DuckDB 文件或 Parquet 跨任务共享，后续扩展 |

多层聚合优先采用本地物化，避免每个步骤都将数据写回数仓再重新读取。不同连接器的 SQL 下推能力不同，不假定 WHERE、GROUP BY、JOIN 都能自动下推。PostgreSQL 可使用 postgres 扩展；SQL Server 接入方式以现有同步连接器为准，不假定支持相同 ATTACH 语法。涉及 pgvector 字段时单独验证类型映射。

## 4. 任务定义

任务配置包括名称、启用状态、版本、输入源、SQL 步骤、输出目标、计算资源及调度引用。运行时冻结配置快照。

### 4.1 输入

- 数据源 ID、别名、schema/table 或源查询。
- 可选字段、过滤条件、读取模式。
- 连接信息引用现有数据源配置，不重复保存密码。
- 源查询使用源数据库方言，转换 SQL 使用 DuckDB 方言。

### 4.2 SQL 步骤

- 每个步骤包含 ID、名称、顺序及 SQL。
- 第一版串行执行，同一任务的步骤共享同一个 DuckDB 会话。
- 支持临时表、临时视图及最终 SELECT，不在每步写回远端。
- 默认失败即停止；不得简单按分号拆分 SQL，使用引擎解析或独立步骤提交。
- 指定最终结果步骤，第一版单目标输出。

### 4.3 输出策略

| 策略 | 语义 | 优先级 |
|---|---|---|
| APPEND | 追加数据 | P0 |
| OVERWRITE | 全量覆盖，尽量保留既有表结构及权限 | P0 |
| UPSERT | 根据唯一键更新或插入 | P0 |
| DELETE_INSERT | 删除明确范围再重算 | P1 |
| CUSTOM | 受权限控制的自定义发布逻辑 | P2 |

### 4.4 JSON 配置示例（逻辑协议，不代表现有 API）

```json
{
  "name": "客户月度销售汇总",
  "engine": "DUCKDB_SQL",
  "sources": [
    {
      "datasource_id": "dw_pg",
      "alias": "sales_input",
      "schema": "ods",
      "table": "sales_order",
      "read_mode": "materialize",
      "columns": ["customer_id", "order_date", "amount"]
    }
  ],
  "steps": [
    {
      "id": "monthly",
      "sql": "CREATE TEMP TABLE monthly AS SELECT customer_id, CAST(date_trunc('month', order_date) AS DATE) AS month, SUM(amount) AS total_amount FROM sales_input GROUP BY 1, 2"
    },
    {
      "id": "output",
      "sql": "SELECT customer_id, month, total_amount FROM monthly"
    }
  ],
  "target": {
    "datasource_id": "dw_pg",
    "schema": "dws",
    "table": "sales_month",
    "result_step": "output",
    "write_mode": "UPSERT",
    "key_columns": ["customer_id", "month"]
  },
  "resources": {
    "threads": 4,
    "memory_limit": "4GB",
    "timeout_seconds": 1800,
    "max_temp_directory_size": "50GB"
  }
}
```

UPSERT 仅更新输入中出现的键，不自动清除源端已消失的分组。需要快照一致性时采用 OVERWRITE 或按范围 DELETE_INSERT。

## 5. 运行流程

```mermaid
flowchart TD
    A["手动 / 调度触发"] --> B["冻结配置 / 获取目标锁"]
    B --> C["创建独立 DuckDB 会话"]
    C --> D["注册输入数据"]
    D --> E["顺序执行 SQL"]
    E --> F["暂存结果 / 校验"]
    F --> G{"校验通过？"}
    G -->|是| H["目标库事务发布"]
    G -->|否| I["记录失败与清理"]
    H --> J["记录成功 / 释放资源"]
    E -->|失败或取消| I
    H -->|失败| I
```

1. 创建 run_id，保存配置版本、触发来源，获取目标表级互斥锁。
2. 创建独立会话及临时目录，初始化资源预算。
3. 使用现有读取组件注册输入；需要一致性时采用固定水位或源库快照。
4. 按顺序执行 SQL，记录每个步骤的执行耗时及错误。
5. 校验最终结果字段、类型、唯一键、空结果。
6. 批量写入目标库 staging 表，校验通过后在目标库事务中发布。
7. 记录读取量、输出量、耗时、执行状态及日志。
8. 清理临时目录、连接、锁与 staging；重启时检查遗留任务，不能盲目重试未知提交。

### 5.1 多步骤 SQL 示例

```sql
-- Step 1: 输入已注册为 sales_input
CREATE TEMP TABLE stg_sales AS
SELECT customer_id, order_date, amount
FROM sales_input
WHERE order_date IS NOT NULL;

-- Step 2: 客户月度汇总
CREATE TEMP TABLE dws_sales AS
SELECT customer_id,
       CAST(date_trunc('month', order_date) AS DATE) AS month,
       SUM(amount) AS total_amount
FROM stg_sales
GROUP BY 1, 2;

-- Step 3: 月度经营指标，仅输出最终结果
SELECT month,
       COUNT(*) AS customer_count,
       SUM(total_amount) AS sales_amount,
       AVG(total_amount) AS avg_customer_sales
FROM dws_sales
GROUP BY month;
```

避免 SELECT * 拉取不必要字段；中间结果在同一会话复用。

## 6. 生产写入与一致性

- OVERWRITE：先写 staging，校验后在目标库事务中清理及写入，不先清空生产表再跨网络传输。根据目标库锁及依赖选择 TRUNCATE、DELETE 等策略。
- UPSERT：目标需具备唯一约束，校验重复键、空键；PostgreSQL 使用 ON CONFLICT，SQL Server 2019 复用经验证的 UPDATE + INSERT 或 MERGE 实现。
- APPEND：使用业务批次键或发布记录实现幂等；未知提交状态不能直接重试。
- 空结果默认阻止全量覆盖，可显式授权。
- 明确字段映射、NULL、DECIMAL 精度、日期及时区、字符串长度，禁止静默截断。
- 记录提交成功、失败、提交未知；条件允许时发布账本与目标数据放在同一事务。
- 跨库多目标不具备天然分布式原子性，后续扩展时分别记录状态。

## 7. 管理数据结构（逻辑模型）

优先复用现有任务及日志表，而非另建一套调度系统。

| 实体 | 建议字段 |
|---|---|
| transform_task | id, name, enabled, version, engine, resources |
| transform_task_source | task_id, datasource_id, alias, source_query/table, read_mode |
| transform_task_step | id, task_id, sequence, name, sql_text |
| transform_task_target | task_id, datasource_id, schema, table, mode, key_columns, result_step |
| task_run（复用） | run_id, task_id, config_snapshot, trigger, status, start/end, error |
| transform_step_run | run_id, step_id, status, duration, row_count, error |
| publication_record | run_id, target_id, state, rows_written, committed_at |

任务状态：QUEUED、RUNNING、SUCCESS、FAILED、CANCELLED、TIMEOUT；发布阶段额外记录 COMMIT_UNKNOWN。防止迟到回调覆盖最终状态。关系表或 JSON 存储由现有项目决定。

## 8. API 与前端设计

| Method | API 草案 | 功能 |
|---|---|---|
| GET/POST | /transform/tasks | 列表、创建 |
| GET/PUT | /transform/tasks/{id} | 详情、更新 |
| POST | /transform/tasks/{id}/validate | 校验 |
| POST | /transform/tasks/{id}/preview | 只读预览 |
| POST | /transform/tasks/{id}/runs | 创建运行 |
| GET | /transform/runs/{run_id} | 执行详情 |
| GET | /transform/runs/{run_id}/logs | 日志 |
| POST | /transform/runs/{run_id}/cancel | 取消 |

实际 API 遵循现有项目约定。

界面：
- 任务列表：名称、目标、最近运行状态、耗时、下次运行时间。
- 任务编辑：输入别名、SQL 步骤、输出、资源和调度配置。
- SQL 编辑器：复用现有组件或 Monaco/CodeMirror，语法高亮、字段提示及预览。
- 执行详情：步骤状态、日志、读/计算/写入耗时及行数。
- 预览禁止发布目标库，LIMIT 不保证源表扫描成本低，仍须限制时间和资源。

## 9. Docker Compose 及资源控制

优先复用现有应用中的 DuckDB 引擎。计算影响同步稳定性时拆分独立 Transform Worker；当前不新增 dbt Runner。

```sql
-- 示例值，按机器容量和版本设置
SET threads = 4;
SET memory_limit = '4GB';
SET temp_directory = '/data/duckdb-temp/run-example';
SET max_temp_directory_size = '50GB';
```

- 每个任务独立会话和目录，避免跨进程同时写同一 DuckDB 文件。
- 临时目录挂载 SSD，限制空间和清理周期。
- 全局限制并发，容器内存上限为应用、驱动和活跃计算预留空间。
- memory_limit 并不是进程硬内存上限，监控 RSS、磁盘及 OOM。
- 取消任务后确认数据库操作停止再释放锁。
- 日志脱敏；源库只读、目标库最小权限写入。

安全要求：任意 DuckDB SQL 不等于安全沙箱。限制外部访问、文件读写、扩展安装、ATTACH、COPY 等能力；仅授权开发者编辑 SQL。不信任的 SQL 应使用隔离 Worker，而非仅靠关键字黑名单。

## 10. 开发阶段

| 阶段 | 范围 |
|---|---|
| P0-A | 阅读现有仓库，确认可复用读写、调度、数据源及运行接口 |
| P0-B | 输入注册、SQL 执行器、多步骤、只读预览 |
| P0-C | Append、Overwrite、Upsert、暂存与事务发布 |
| P0-D | 调度、取消、超时、日志、界面、资源限制 |
| P1 | 同步后触发、任务依赖、按范围重算、性能统计 |
| P2 | 参数与水位、数据质量、模型级血缘、Gitea SQL 版本管理、持久化缓存 |
| 后续 | Native SQL、dbt Agent，按实际收益选择 |

## 11. 性能基准和验收

使用独立测试 schema，不能直接覆盖生产 dbt 模型输出。

测试场景：
- 千万行 GROUP BY，对照原库执行。
- 多表 JOIN、窗口函数、连续三层聚合。
- SQL Server 和 PostgreSQL 跨库关联。
- 增量插入、更新、删除及重复键。
- 连接失败、写入失败、取消、超时和容器重启。

固定数据快照、字段范围及资源配置，多次运行区分冷/热缓存。记录读取/计算/写入/总耗时、网络传输量、CPU、峰值内存、临时磁盘、数据库端负载和计算结果一致性。重点比较端到端耗时，不仅比较聚合 SQL。

### 验收清单

- [ ] 原有同步任务回归测试通过。
- [ ] SQL Server、PostgreSQL 输入及输出按现有连接器能力验证。
- [ ] 多输入别名及多步骤临时表正常。
- [ ] 行数、业务汇总、主键、NULL 和金额精度与基准一致。
- [ ] 三种写入策略通过测试。
- [ ] 空结果、空键、重复键和类型冲突有明确错误。
- [ ] 失败、取消、超时不留下部分发布；未知提交可识别。
- [ ] 同目标并发受控。
- [ ] 预览无生产写入、日志不泄露凭据。
- [ ] 临时目录及资源占用受控。
- [ ] 运行历史及各步骤耗时可追踪。
- [ ] 完成至少一组与既有 dbt SQL 的真实性能对比。

## 12. 集成前待确认

1. 后端语言、DuckDB 版本、绑定库及前端组件。
2. 现有 SQL Server/PostgreSQL/MySQL 连接机制：扩展、驱动、Arrow、文件等。
3. 当前写入器是否支持 staging、事务、UPSERT、取消及批量流式写入。
4. 调度器是否支持任务依赖、锁、重试以及重启恢复。
5. 当前任务结构、运行历史、Docker Compose 资源及存储映射。
6. 数据源权限和 SQL 安全控制。
7. 已有 dbt 模型可用作对照测试的 SQL。

实施前先检查现有仓库 README、开发规范、代码结构及测试，再确定实际改动范围。不直接执行本方案中的示例迁移，保持原 API 向后兼容。

## 13. 参考资料

- https://duckdb.org/docs/current/core_extensions/postgres
- https://duckdb.org/docs/current/core_extensions/mysql
- https://duckdb.org/docs/current/guides/performance/how_to_tune_workloads
- https://duckdb.org/2024/07/09/memory-management
- https://docs.docker.com/compose/how-tos/networking

具体功能与语法以项目锁定的 DuckDB、数据库和驱动版本为准。
