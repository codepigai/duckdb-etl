# AGENTS.md — 长期规范与设定（架构 / 机制 / API / 纪律）

> **定位**：本文件只放**长期的规范与设定**（项目架构、核心机制、API 参考、开发流程、提交纪律）。
> **项目状态**（功能现状 / 待办 / 最近变化）在 [`handoff.md`](handoff.md)。
> **接手开发**：读本文件（规范与设定）→ 读 `handoff.md`（项目状态）→ `git log --oneline` 看演进 → `docker ps` 确认服务在跑。
> **更新纪律**：规范/设定变化才更新本文件；状态变化更新 `handoff.md`。

## 1. 项目简介

基于 **DuckDB** 的轻量级 ETL / 数据同步服务：
用 DuckDB 联邦查询（ATTACH 外部数据库）把 **MySQL 源库**同步到 **MSSQL / PostgreSQL 目标数仓**，
也支持 **DuckLake 湖仓**（目录元数据存 PostgreSQL、数据文件 Parquet）作为同步目标 / 转换输入输出；
提供 FastAPI 管理 API + 单页 Web 控制台，支持外部 **Rust 调度平台**通过 HTTP 触发同步。

## 2. 技术栈

- Python 3.11 + FastAPI + Uvicorn（`--reload` 热重载）
- DuckDB（扩展：mysql_scanner / postgres_scanner / mssql，预置于 `extensions/`，挂载到容器 `~/.duckdb/extensions`）
- SQLite 元数据库 `data/meta.db`（连接/任务/表配置/运行历史）
- 前端：单文件 Vue3 + Tailwind CDN（`backend/static/index.html`，无构建）
- 部署：docker-compose 单容器 `duckdb-engine`，端口 **8111**，代码目录整体挂载（改代码即生效）

## 3. 目录结构

| 文件 | 说明 |
|---|---|
| `backend/main.py` | FastAPI 全部接口 + PrettyJSON 中间件 |
| `backend/engine.py` | 核心同步引擎 `run_task()` |
| `backend/transform_engine.py` | **转换引擎**（DuckDB SQL Transform：输入注册/步骤执行/结果校验/事务发布/深度校验） |
| `backend/transform_api.py` | 转换任务 REST API（`/api/transform/*`，APIRouter） |
| `backend/transform_git.py` | 转换任务 SQL 资产 Git 导出（dulwich，对接内网 Gitea） |
| `backend/diff_dataset.py` | **数据比对**：DatasetRef 解析（表/SQL/文件/快照 → 会话内临时视图，一致性标记） |
| `backend/diff_engine.py` | **数据比对**：比较引擎（键预检/行级分类/字段差异/分组汇总）+ 异步作业/产物管理 |
| `backend/diff_api.py` | 数据比对 REST API（`/api/diff/*`） |
| `backend/lake_manager.py` | **湖仓管理**（快照/历史查询/变更 Feed/容量/维护/备份恢复，`/api/lakes/*`） |
| `backend/workbench.py` | **SQL 工作台**（跨库只读查询：会话管理 / 查询执行 / 查询历史） |
| `backend/filesets.py` | **文件数据集**（Excel/CSV 上传解析 → Parquet，文件记录 / 下载 / 预览） |
| `backend/models.py` | SQLite 元数据模型（含轻量 ALTER 迁移，启动自动执行） |
| `backend/mssql_ddl.py` | SQL Server DDL/DML 直连（pymssql） |
| `backend/static/index.html` | Web 控制台（任务管理 / 源库·目标库管理 / 转换任务 / 弹窗表单） |
| `backend/static/vendor/` | 本地化前端依赖（Vue / Tailwind / **CodeMirror 5** SQL 编辑器） |
| `.env` | 连接凭据（gitignore，由 API 创建连接时自动回写；**root 所有**） |
| `extensions/` | 预编译 DuckDB 扩展（mysql_scanner / postgres_scanner / mssql / **ducklake**，避免容器重建重复下载） |

## 4. 核心同步机制（engine.py）

1. DuckDB `ATTACH` 源库（只读）与目标库，全部在内存联邦查询
2. 目标表自动建表，附审计字段 `duckengine_createtime` / `duckengine_updatetime`；
   **建表即列宽收窄（2026-12）**：mssql 目标按源列定义长度把 varchar/nvarchar(max) 收窄为
   NVARCHAR(源长度)（`source_varchar_lengths` 探测 mysql/pg 的 information_schema、mssql 的
   INFORMATION_SCHEMA，`mssql_ddl.narrow_varchar_columns` 空表时 ALTER，建 CCI 之前）——
   LOB 行外存储转行内，SELECT * 提速数倍、列可作索引键；查不到源长度保持 max；
   存量表用 `scripts/narrow_mssql_columns.py` 整表重建收窄（dry-run 出清单，CAST 超长即失败停，
   旧表改名核对行数后删、索引按原名重建）
3. **full** 模式：mssql 目标库为 DROP 干净删表 → 重建 → 写全量 → 建索引；PG 仍是事务内 TRUNCATE + INSERT
4. **incremental** 模式：目标表 `MAX(cursor_col)` 水位线 − 回溯分钟 → 抽增量到临时表 →
   写目标库 `stg_` 中转表 → 事务内 DELETE + INSERT（Upsert，保留原 createtime）
5. 首次建表（两种模式相同）：建表 → 写初始全量 → 建索引，逐步日志
6. mssql 目标库每次同步幂等检查索引并补建（含键列 nvarchar(max) → NVARCHAR(450) 归一化），
   DDL 经 pymssql 直连执行（backend/mssql_ddl.py），DML 仍走 DuckDB 联邦
7. **mssql 源的字符编码通道（重要）**：mssql 扩展对非 UTF-8 排序规则（GBK/Chinese_PRC）的
   varchar 列在"字节模式"下按 Latin-1 展开字节（可逆乱码），在"解码模式"（WHERE 含 varchar
   列谓词）下对非法字节行报提供程序 7339。故引擎锁死字节模式取数 → DuckDB 还原原始字节
   （string_split + ord + unhex）→ 目标库 stg_bin 字节暂存 → 服务端
   TRY_CONVERT(NVARCHAR, CAST(b AS VARCHAR)) 解码入库（坏行优雅 NULL/'?'）。
   增量路径经 stg_txt 解码暂存再进 Upsert 合并。详见 engine.py 的 mojibake_blob_expr。
   **解码是数据相关而非列相关的（2026-12 实测）**：老库 GBK 列读回乱码（Ìì½òº£…），
   引擎写入的数仓表读回干净中文——同列类型下两种形态并存，故 ducklake 目标 / transform 输入
   的解码用 **gbk_decode_expr 值级守卫**（值含 Latin-1 区 0x80-0xFF 才解码，干净文本原样通过）；
   mssql→mssql 的服务端 TRY_CONVERT 通道仍是列级（读老库场景），读数仓表做源时慎用
8. **DuckLake 目标（湖仓表格式，2026-12 新增）**：连接类型 `ducklake` = PostgreSQL 目录库
   （ATTACH `'ducklake:postgres:...'` + `DATA_PATH`，见 engine.py 的 attach_ducklake / lake_data_path）；
   **一个目录库绑定唯一 DATA_PATH**（存于目录元数据，换路径报错，可用 OVERRIDE_DATA_PATH 强制）。
   full = 事务内 DELETE+INSERT 保留表（旧快照可时间旅行）；incremental 用**会话临时表**做 Upsert
   键中转（不写 stg_ 湖仓表）；mssql 源 GBK 乱码列在 ducklake 目标走 **gbk_decode UDF** 引擎内解码
   （与服务端 TRY_CONVERT 字节等价）。时间旅行语法 `lake.main.t AT (VERSION => n)`（不是 SNAPSHOT）；
   维护函数 ducklake_expire_snapshots / ducklake_cleanup_old_files / ducklake_delete_orphaned_files /
   ducklake_merge_adjacent_files / ducklake_table_changes（P1 计划封装维护 API）
9. **SQL Server 2008 兼容（连接串加 Encrypt=false）**：2008 仅支持 TLS 1.0，扩展内置
   OpenSSL 3.x 拒绝握手 → 连接配置勾选"Encrypt 加密传输"取消（DSN 写 Encrypt=false）；
   2008 元数据查询含 THROW 语法（2012+）→ duckdb_columns/duckdb_tables 失败时引擎回退
   INFORMATION_SCHEMA（attach_mssql_db 自动降级 lazy_validation）；2008 无 TRY_CONVERT
   但解码发生在目标库（2019）不受影响。已验证 InvData_view_For_IIIM 全量 27.9 万行解码正确
10. 每次运行写 `task_runs`（批次，kind='SYNC'|'REORG'）+ `task_run_details`（单表明细）
11. 源表引用：默认 schema（MySQL DSN 的 database）内用裸表名 `src.表名`，
   其他 schema 用限定名 `schema.表名`（引擎自动转三段名）；目标表写 `dst.{schema}.{表}`。
   **mssql 源支持同实例跨库**：三段限定名 `库.schema.表`（如 `FSDBA1.dbo.视图`），取数走
   `mssql_scan` 内层 T-SQL 三段名 `[库].[schema].[表]`（无需额外 ATTACH），跨库元数据查
   `[{库}].INFORMATION_SCHEMA`，GBK 解码管线跨库同样生效（三段名仅 mssql 源，保存配置时校验段数）。
   **引擎拼 SQL 时所有标识符（表/列/游标/主键）统一双引号引用**（engine.py 的 qid/qname），
   兼容 `group`/`type`/`user` 等保留字列名；配置里历史遗留的 MySQL 反引号包裹名
   （如 `` `position` ``）由 norm_ident 自动剥除，语义不变
   **转换输入的过滤条件/查询可用输入别名限定列**（如 `pir.fbk11='1'`，源关系注册为
   `... AS 输入别名`；mysql/pg 走 DuckDB 方言、mssql 过滤在 T-SQL 服务端执行）；
   未定义别名报错带友好提示（transform_engine.register_inputs）

## 5. 环境与注意事项（重要）

- 服务跑在 Docker 容器 `duckdb-engine` 里（`docker ps` 可见），uvicorn `--reload`，**改代码无需重启**
- 容器内进程是 root，`data/meta.db`、`.env` 归 root 所有：
  **宿主机 python 写不了 meta.db**，清理测试数据要 `docker exec -i duckdb-engine python3 -c "..."`
- 系统 python3 没装 fastapi/duckdb，本地调试后端逻辑用 `docker exec`
- `.env` 已 gitignore，不要提交；连接密码只存 .env，SQLite 里只有 `${PREFIX_XXX}` 占位符模板
- 前端页面默认 110% 显示比例（`html { font-size: 17.5px }`，Tailwind 全 rem 布局）
- 测试后记得清理测试任务/连接（meta.db 有残留会污染界面）；连接删除 API 会自动清理 .env 变量
- **全新部署**（meta.db 无需手工初始化）：`git clone → cp .env.example .env → docker compose up -d → 浏览器访问配置`；
  meta.db 由启动时 `init_db()` 自动建表+迁移（`data/` 目录已由 .gitkeep 保证存在），
  首次打开页面引导设置管理员，连接/任务在 Web 控制台配置（连接保存自动回写 .env）
  （compose 不再使用 env_file（兼容旧版 Compose）：连接凭据由应用直接读 /app/.env（engine.render_env
  显式定位仓库根 .env），缺 .env 不阻断启动，TRIGGER_RATE_LIMIT_SECONDS 经 compose 插值透传；
  构建网络排障见 README「构建网络排障」：Dockerfile 支持
  `--build-arg BASE_IMAGE / APT_MIRROR / PIP_INDEX_URL` 换可达镜像源；
  离线/内网机器可免构建：装 Release 镜像包 `docker load` 后 `docker compose up -d`，
  镜像由 scripts/release.sh 随版本号发到 Gitea Release 附件，见 README「离线安装」）
- **duckdb 版本锁定（重要）**：requirements.txt 中 `duckdb==2.0.1` 与预置扩展 `extensions/v2.0.1`
  目录严格对齐——升级 DuckDB 必须同步替换预置扩展（路径含版本号），否则扩展加载失败/运行时联网下载
- **DuckDB 同进程库文件「句柄独占」（重要）**：同一 duckdb 库文件在同一进程内只能有一个
  可写句柄（attach 或直连），或任意多个只读句柄；混用报 `Unique file handle conflict`。
  文件数据集因此弃用单 duckdb 文件方案、改 **Parquet-per-file + 内存视图**（filesets.py /
  engine.attach_file_dataset），上传/删除/多查询会话天然并发
- 新增 pip 依赖（openpyxl/python-multipart）要 `docker exec pip install` + 记录 requirements.txt，
  pip 安装**不触发 uvicorn 热重载**，需 touch 任一 py 文件让服务恢复

## 6. 元数据库表（meta.db）

- `connections`：连接（role=source/target、type、dsn 占位符模板、schema_name、env_prefix、enabled）
- `app_users` / `auth_sessions`：**用户管理**（工号登录、初始密码=工号、首次强制改密；
  会话带 user_id/is_admin）；归属列 `created_by` 散布于 connections/tasks/transform_tasks/
  diff_definitions（NULL=公共，普通用户只读）——权限逻辑集中在 **backend/authutil.py**
  （api_identity：无 Cookie=调度豁免、坏 Cookie=401；require_owner/require_admin/owner_fields），
  管理模块（/api/system、/api/lake*、/api/users、/api/transform/lineage）由 main 的中间件按
  Cookie 身份拦截（非管理员 403）；`/api/backup/*`、Git 配置/全量同步、资产删除为管理员专属；
  看板 /api/dashboard/overview 普通用户只统计自己的任务（performance 仍全局）
- `tasks`：任务（name、description、source_id、target_id、last_status、last_run_at）
- `task_tables`：表配置（src/dst_table、mode、pk_cols JSON、cursor_col、lookback_minutes、columns JSON、description、enabled）
- `task_runs` / `task_run_details`：运行批次与单表明细（含日志、水位线、行数、耗时、错误）
- `admin_user` / `auth_sessions`：登录认证（唯一管理员 PBKDF2 哈希、会话令牌哈希），见 API 一览"登录认证"
- **转换任务（DuckDB SQL Transform）**：
  `transform_tasks`（name、description、resources JSON、enabled、last_status）、
  `transform_sources`（alias、datasource_id、source_ref 表/查询、is_query、read_mode scan|materialize、
  columns/decode_columns JSON、**column_descriptions JSON 人工字段说明**、**filter_note 过滤条件业务说明**、filter_sql）、
  `transform_models`（**多模型**：seq、model_key 下游引用名、name/description、sql_text 多语句末句 SELECT 为输出、
  每模型独立输出 datasource_id/schema/table、write_mode APPEND|OVERWRITE|UPSERT、key_columns、
  allow_empty、with_audit、**extra_targets JSON 附加发布目标**（主目标成功后逐个发布，如最终库））、
  `transform_runs`（config_snapshot 配置快照、status、publication_state COMMITTED|ABORTED|COMMIT_UNKNOWN、
  rows_written、logs）、`transform_step_runs`（按模型记录状态/行数/耗时/错误，
  **phase PREREQ|MODEL|PUBLISH + target_ref 发布目标标识**）、
  `transform_task_versions`（version、summary、change_note 业务变更说明、snapshot）
  （旧 `transform_steps`/`transform_targets` 保留兼容，启动时一次性迁移到 transform_models）；
  **任务编排**：`transform_tasks.prerequisites JSON`（前置任务 [{kind:sync|transform,task_id,table_id?}]，
  运行时先按序执行、转换前置递归（防环+深度≤5）、fail-fast）；
  `transform_sources.upstream_kind/upstream_ref`（输入上游关联：sync{task_id,table_id} |
  transform{task_id,model_key}，血缘声明不自动执行）
- **数据资产（跨任务共享）**：`data_assets`（asset_type SOURCE 源头表/视图 | MODEL 模型产出表、
  name、datasource_id、schema_name、source_ref、description、producer_task_id/producer_model_key）、
  `data_asset_columns`（字段字典：column_name、data_type、description）；
  `transform_sources.asset_id` 引用资产（NULL=任务私有输入）；
  说明合并=资产字典+任务覆盖（覆盖优先），启动时 migrate_assets 幂等迁移存量配置
- **阶段耗时明细**：`perf_timings`（run_id+kind 定位批次、phase EXTRACT/COMPUTE/WRITE、step 细分、
  db_type、conn_id、object_name、rows_count、duration、detail）——抽取/计算/写入三阶段事件流，
  性能统计看板聚合用；删除运行历史时按 run_id/task_id 级联清理
- **SQL 工作台**：`workbench_history`（created_at、conn_ids JSON、sql_text、status、
  row_count、duration、error_msg）——查询执行历史；查询**会话本身是内存态**（空闲 30 分钟
  回收、进程重启失效），每个标签一个独立 DuckDB 会话
- **系统参数**：`app_settings`（key/value）——系统管理「参数配置」页可调：`mssql_query_timeout`、
  `extract_retry_count`、`extract_retry_interval`（默认 300/2/30，见 API 一览"系统参数"）
- **文件数据集**：`file_datasets`（conn_id、table_name、original_name、stored_name 留存文件名、
  description、row_count、columns JSON、file_size、created_at）——type='file' 连接下的上传文件记录，
  一文件=一表；数据存 `data/filesets/{conn}/files/{id}.parquet`，原文件留存 `uploads/` 可下载
- **数据比对（公共 Data Diff）**：`diff_definitions`（name、left/right_ref_json、rules_json、
  group_by_json、revision）、`diff_runs`（status、resolved_versions、consistency、summary_json、
  artifact_rows）、`diff_artifacts`（产物 Parquet 路径/checksum/rows/expires_at）；
  明细大结果存 `data/diff/runs/{run_id}/rows.parquet` 不进 SQLite，保留 30 天启动清扫回收
- **湖仓管理**：`lake_operations`（维护/备份/恢复操作审计 actor/audit）、
  `lake_backup_manifests`（catalog_version、backup_path、checksums、restore_test_status、rpo_note）

## 7. API 一览

**连接**：GET `/api/connections`（含解析后展示信息 + 关联任务）、POST（新建，回写 .env）、
PUT `/api/connections/{id}`（编辑）、DELETE（被任务引用 409 拦截，force 强删，清理 .env）、
PATCH（启用/禁用）、POST `/{id}/test`（测试连接）；
类型 `mysql/mssql/postgres/ducklake`——ducklake 额外填 `data_path`（Parquet 数据目录，相对路径按 /app 解析），
host/port/user/password/database 存**目录库（PostgreSQL）**连接信息
**元数据发现**：GET `/api/connections/{id}/tables`、GET `/api/connections/{id}/columns?table=`、
GET `/api/connections/{id}/databases`（源库数据库清单，mssql 查 sys.databases）；
`/tables`、`/columns` 均支持 `database=` 参数跨库选表（仅 mssql 源），`columns` 的 `table` 参数收三段名 `库.schema.表`
**任务**：GET `/api/tasks`、POST（新建）、PATCH `/api/tasks/{id}`（局部更新 name/description）、
DELETE `/api/tasks/{id}`（删除任务，连带表配置与全部运行历史；运行中 409、被转换任务前置/上游引用 409 保护）、
POST `/api/tasks/{id}/run?wait=true`（同步执行，返回逐表行数/耗时/水位线/错误）；
可选 `table_id=` 表级触发（只跑指定表，供分时调度；不带则跑全部启用表，向后兼容，
表配置不属于该任务 404、已禁用 400）
**CCI 重组子任务**：POST `/api/tasks/{id}/reorg?wait=true&table_id=`（仅 mssql 目标库；独立 kind='REORG' 批次与日志）
**触发限流（防调度风暴）**：`/run` 与 `/reorg` 共用每任务触发槽位——同一任务同时刻只允许 1 个运行实例
（`force` 也不绕过，返回 429，防 stg_ 中转表并发冲突）；上次运行**成功**后 10 分钟内重复触发返回 429
（冷却秒数可用环境变量 `TRIGGER_RATE_LIMIT_SECONDS` 调整，默认 600）；上次运行**失败**允许立即重试；
`?force=true` 绕过冷却（Web 手动触发默认携带；调度平台 curl 模板**不带**，保持严格限流）。限流状态存内存，进程重启清零
**表配置**：POST `/api/tasks/{id}/tables`、PUT `/api/task-tables/{id}`、PATCH `/api/task-tables/{id}`（启用开关）
**转换任务（DuckDB SQL Transform，`/api/transform/*`）**：GET/POST `/tasks`（列表/创建，整体保存 sources+**models**+**prerequisites**，
含 change_note 业务变更说明）、GET/PUT/DELETE `/tasks/{id}`（删除有前置/上游引用时 409 拦截）、POST `/tasks/{id}/validate`（**深度校验**：结构+SQL 安全+
空数据预执行——输入注册为 LIMIT 0 空视图真实跑全部模型，语法/列/函数/类型错误在校验阶段全部暴露，返回各模型输出列清单；
不拉源数据、不碰目标库）、
POST `/tasks/{id}/preview`（只读预览 LIMIT 样例，**model_key 指定模型**（缺省最后一个，上游模型计算但不发布），
独立小资源会话不挂载目标库；body 可带未保存 config）、
POST `/tasks/{id}/run?wait=&force=&trigger=`（触发运行，限流/并发/目标表互斥与同步一致，429+force 逃生口）、
GET `/tasks/{id}/run`（**GET 触发入口**：供 Superset 等看板 markdown `<a href=".../run?wait=true">` 点击更新数据；
浏览器 Accept:text/html 返回可视化结果页（状态/行数/模型明细/日志尾部+重新获取按钮），其余客户端返回与 POST 相同 JSON）、
GET `/tasks/{id}/runs`、GET `/runs/{run_id}`（含 config_snapshot 与逐步骤）、GET `/runs/{run_id}/logs`、
POST `/runs/{run_id}/cancel`（超时同理由看门狗 interrupt）、DELETE `/runs/{run_id}`、DELETE `/tasks/{id}/runs`
**数据资产/血缘（`/api/transform/*`）**：GET `/assets`（列表含引用数/说明完备度）、GET `/assets/{id}`
（字段字典+引用明细+差异提示）、POST `/assets`（登记公共资产）、PUT `/assets/{id}`（改字典，引用任务联动）、
DELETE（被引用/模型产出拒绝）、GET `/lineage`（资产→任务输入→模型含依赖→产出资产）；
模型产出表保存任务时自动登记 MODEL 资产，运行后自动补字典列名/类型
**转换任务版本/Git（`/api/transform/*`）**：GET `/tasks/{id}/versions`、GET `/tasks/{id}/versions/{v}`（快照+模型 SQL）、
POST `/tasks/{id}/versions/{v}/restore`（回滚为新版本，历史不丢失）；GET/PUT `/git/config`（GIT_REPO_URL/GIT_TOKEN/
GIT_USERNAME/GIT_BRANCH 写 .env，令牌留空保持）、POST `/tasks/{id}/git-sync`、POST `/git/sync-all`（手动触发：
导出 transforms/task_xxx/{task.json,sources.yml,models/*.sql} → commit → push，提交信息可编辑且预填变更说明，
失败不覆盖已保存配置）；认证支持**两种**：https+令牌（GIT_TOKEN）或 **SSH 密钥**（仓库地址 ssh:// 或 git@ 时
自动启用，私钥在 `data/git-ssh/id_ed25519`，公钥经 GET `/git/config` 的 ssh_public_key 展示于系统管理页，
需注册到 Gitea「设置 → SSH 密钥」；容器需 openssh-client，Dockerfile 已含）
**SQL 工作台（`/api/workbench/*`，严格只读跨库查询）**：POST `/sessions`（创建查询会话：
conn_ids 挂载数据源 + 可自定义别名（缺省 `db{id}`），每会话独立 DuckDB 连接）、
GET `/sessions`、DELETE `/sessions/{sid}`、POST `/sessions/{sid}/query`（多语句逐条执行
末句出结果集，max_rows≤50 万、超时可调默认 300s）、POST `/sessions/{sid}/cancel`（中断）、
GET/DELETE `/history`（查询历史，支持 q 搜索）；只读白名单 SELECT/WITH/SHOW/DESCRIBE/
SUMMARIZE/EXPLAIN + 危险函数黑名单（禁 mssql_scan/read_parquet 等绕过挂载的通道），
工作台页：左数据源树（懒加载，双击插入 `别名.schema.表`）+ 多标签独立会话 + CodeMirror
补全 + 结果表格（分页 200/页）+ CSV/Excel 导出（前端 SheetJS，vendor 本地化）+ 历史抽屉
**文件数据集（`/api/filesets/*`，type='file' 连接的文件池）**：GET `/{conn_id}/files`、
POST `/{conn_id}/upload`（multipart：file + table_name + description + all_varchar，≤100MB，
.csv/.xlsx；CSV 走 read_csv_auto（编码 utf-8-sig→gbk→latin-1 转码兜底）、Excel 走 openpyxl
首个非空 sheet 按单元格类型推断；同名表自动加序号留痕；失败回滚不留记录/文件）、
DELETE `/files/{id}`、GET `/files/{id}/download`（原文件）、GET `/files/{id}/preview`。
挂载（attach_file_dataset）= ATTACH ':memory:' + `alias.main.表` 视图 read_parquet——
**Parquet 只读天然并发**，规避 DuckDB 同进程同库文件「句柄独占」限制（详见注意事项）
**登录认证**（仅门禁 Web 控制台，业务 API 不加验证）：GET `/api/auth/status`、POST `/api/auth/setup`（首次初始化管理员）、
POST `/api/auth/login`、POST `/api/auth/logout`、POST `/api/auth/password`；会话走 HttpOnly Cookie `duckdb_engine_session`（7 天）
**系统参数（需登录会话）**：GET/PUT `/api/system/settings`（mssql_query_timeout 查询静默超时秒数 0=不限、
extract_retry_count 抽取重试次数、extract_retry_interval 重试间隔秒；**memory_cleanup_at** 内存回收时刻
HH:MM 每日一次留空禁用，保存后下次任务运行生效）；POST `/api/system/memory-cleanup` 手动回收（管理员）——
回收空闲工作台会话 + gc + malloc_trim，对运行中任务无影响；同步/工作台/转换 DuckDB 会话均设
memory_limit + temp 溢出落盘（防进程内存棘轮）
**能力探测**：GET `/api/engine/capabilities`（DuckDB/扩展/ducklake 函数运行时探测，湖仓能力按实际版本适配）
**数据比对（公共 Data Diff，`/api/diff/*`）**：POST `/validate`（结构+键预检，重复/空键带样本拒绝）、
POST `/runs`（202 异步作业，可挂 definition_id）、GET `/runs`、GET `/runs/{id}`、
GET `/runs/{id}/rows`（稳定排序分页）、GET `/runs/{id}/export?format=csv|json`（流式、CSV 防公式注入）、
POST `/runs/{id}/cancel`、DELETE `/runs/{id}`、GET/POST/PUT/DELETE `/definitions`（可复用定义，revision 递增）；
错误码：invalid_ref / invalid_rules / duplicate_key / null_key / unsupported_capability / not_found
**湖仓管理（DuckLake Manager，`/api/lakes/*`）**：GET `/{conn_id}/capabilities`、`/snapshots`（含任务关联）、
`/tables`、`/storage`（活跃 vs 磁盘口径注明）；POST `/{conn_id}/history-query`（version/as_of → 固定版本
AT (VERSION => n)，过期版本报 expired_snapshot 不回退）、`/{conn_id}/changes`（原生 Feed 原始事件 +
区间/rowid/preimage 语义标注）、`/{conn_id}/snapshot-diff`（两个快照状态调公共 Diff，consistency=exact）、
`/{conn_id}/maintenance/preview|runs`（expire/cleanup/orphan/merge/rewrite/flush_inlined 两段式）、
`/{conn_id}/backups`（pg_dump 目录库 + 数据文件 SHA256 清单，无运行中任务才允许，force 可越过）、
GET `/backups`、POST `/backups/{id}/restore-test`（隔离演练：摘要+Parquet 可读性）、GET `/operations`（审计）
**系统管理（备份/恢复，需登录会话）**：GET `/api/backup/export?sources=&targets=&tasks=&with_secrets=`
（JSON 附件下载，可选源库/目标库/同步任务（含表配置），运行日志不随备份；with_secrets 默认 true 附带 .env 凭据）；
POST `/api/backup/restore`（整体覆盖恢复：备份里含的类别整体替换现有配置，先校验后执行、校验不通过整体拒绝，
被删除任务的运行日志一并清理、保留任务日志跟随 ID 保留）
**湖仓维护（`/api/lake/*`，DuckLake）**：GET `/overview?conn_id=`（快照数/时间范围/表行数）、
POST `/expire` {conn_id, keep_days, dry_run}（快照保留期清理：expire_snapshots + cleanup_old_files +
delete_orphaned_files，dry_run 预览；实际执行留存记录）、GET/POST `/schedule`（每连接定时清理配置：
HH:MM + 保留天数 + 启用，后台线程每天执行、当天去重、启动自动恢复）、GET/DELETE `/runs`（执行记录）、
POST `/drop-table`（受控删表）与 POST `/delete-rows`（受控删行：WHERE 安全扫描 + 预览影响行数/样本 +
confirm 执行）——两者均返回 **recovery_sql**（删除前快照版本的恢复 SQL，删错粘到工作台即找回，
快照保留期内有效）并留存记录；界面在系统管理「湖仓维护」（工作台保持严格只读，删除走受控入口）
**SQL 工作台 SQL 文件**：GET/POST/PUT/DELETE `/api/workbench/sql-files`（保存备查/打开/覆盖/删除，
落库 workbench_sql_files）；编辑器支持括号配对高亮（matchbrackets）+ 自动闭合 + 报错自动方言提示
（23 条 MySQL/SQL Server/PG→DuckDB 规则）+「方言速查」（含时间旅行语法）
**表配置删除**：DELETE `/api/task-tables/{id}`（删除表配置行并连带清理该表的运行日志明细，
批次日志保留）——停用后可删（前端任务详情表行 🗑 按钮）
**运行看板**：GET `/api/dashboard/overview?date=`（只读统计：当日批次成败、增量/全量处理行数与耗时、
耗时 TOP5、资产概览含类型分布、**当日失败任务明细** failures（含任务级初始化失败，错误从日志提取）；date 缺省当天）
**性能统计**：GET `/api/dashboard/performance?range=day|7d|30d`（三阶段耗时/行数/行速、
抽取与写入按库类型+连接明细、SQL 逐语句计算 TOP10、近 30 天阶段耗时趋势；数据自上线起采集）
**通用**：任意接口带 `?pretty=true` → JSON 缩进格式化输出（调度平台日志可读），默认紧凑

> 注意：DELETE tasks / task-tables 接口均已提供（2026-12）；任务删除带引用保护与连带清理。

## 8. 开发与验证流程

1. 改代码 → 容器热重载 → `curl` 冒烟接口（如 `curl -s localhost:8111/api/tasks?pretty=true`）
2. 前端改动用浏览器实测：任务列表 / 配置 / 连接管理 / 各弹窗（注意窄窗口与全屏差异）
3. 涉及真实同步的验证用 `POST /api/tasks/1/run?wait=true&pretty=true`（增量同步，幂等 upsert）
4. 测试产生的临时任务/连接清理：`docker exec -i duckdb-engine python3 -c "import sqlite3; ..."`
5. 提交前 `git status` 确认无测试残留（meta.db 里的临时行也要清）

## 9. Git 提交规范（前缀清单，必读）

> **提交前必评估 README.md**：新增功能（含功能特性 / API / 界面变化）必须同步更新 README
> （功能特性清单、界面预览截图按需）；纯修复 / 重构 / 样式微调可不动。截图更新用脱敏脚本
> （无头 Chromium + fetch 拦截替换连接/任务/表/字段名，见 docs/screenshots 生成方式）。
> **版本纪律（同提交纪律）**：不自行升版、不自行打标签；仅用户明确要求时升版。
> 版本以 git tag 标记（当前 **v1.0**，tag: `v1.0`，注释含版本特性摘要），推送标签到远程。

| 前缀 | 适用场景 |
|---|---|
| `[init]` | 初始化项目：项目创建、结构搭建或引入初始依赖 |
| `[feat]` | 引入新的功能或特性 |
| `[fix]` | 修复 bug 或问题 |
| `[refactor]` | 重构代码，不改变功能 |
| `[style]` | 调整代码格式、样式 |
| `[docs]` | 更新或添加文档 |
| `[chore]` | 常规的工作或任务，如构建、版本控制、配置文件等 |
| `[test]` | 添加、更新或修复测试代码 |
| `[optimize]` | 优化代码性能、效率 |
| `[revert]` | 撤销之前的提交 |
| `[merge]` | 合并分支或解决冲突 |
| `[release]` | 发布一个版本 |
| `[hotfix]` | 发布紧急修补补丁 |
| `[build]` | 构建过程或工具相关的更改 |
| `[ci]` | 与持续集成（CI）相关的更改 |
| `[config]` | 配置文件的更改 |
| `[data]` | 与数据相关的更改，如数据库操作、数据结构等 |
| `[migration]` | 数据库迁移或数据迁移相关的更改 |
| `[perf]` | 性能优化相关的更改 |
| `[security]` | 与安全性相关的更改 |
| `[i18n]` | 国际化（i18n）相关的更改 |
| `[log]` | 日志相关的更改 |
| `[restyle]` | 调整样式或外观相关的更改 |
| `[vendor]` | 更新或修改依赖的第三方库或模块 |

- 提交信息格式：`[前缀] 主题描述`，正文分模块写清改动点（中文）
- 远程：`Duckdb-ETL`（Gitea http://192.168.152.171:3000/BigData/Duckdb-ETL.git）
- ⚠ **不要自动 git commit / push**：一次开发内容可能不止一处，只有用户明确提出提交时才执行提交与推送
