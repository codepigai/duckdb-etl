# AGENTS.md — 项目开发备忘（续接上下文用）

> 供 AI 会话 / 开发者快速恢复上下文。最近一次状态快照：2026-12-04（DuckDB SQL Transform 全量落地：多模型建模 / 编排界面 / Git 管理 / 看板集成，详见 git log）。
> 新会话续接开发时：先读本文件 → `git log --oneline` 看演进 → `docker ps` 确认服务在跑。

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
extract_retry_count 抽取重试次数、extract_retry_interval 重试间隔秒；保存后下次任务运行生效）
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

## 8. 功能现状（已完成）

- **连接管理**：源库/目标库分列按行对齐、折叠卡片（基本信息/展开全量）、新建/编辑/删除（带关联任务提醒）、
  启用开关、连接测试、标题旁任务数徽标
- **同步任务**：列表 Task ID 列、名称/描述内联编辑、表描述列、同步字段行内折叠（2 个 + 展开）、
  新增表 / 编辑表（模式/主键/游标/回溯/字段/描述）、新建任务全流程（源库→源表搜索→同步规则→目标库→表名前缀）、
  字段选择器搜索式懒加载（同步字段默认"全部字段"态）
- **mssql 源同实例跨库取表**：表配置弹窗"源库数据库"输入（datalist 下拉库清单），切换库重载表清单，
  选中自动拼「库.schema.表」三段名；全量/增量、GBK 解码管线跨库已实测（FSDBA1 15 万行视图验证）
- **执行**：手动/调度触发（wait 阻塞给 Rust 平台）、运行历史（kind 徽标区分同步/重组）、逐表结果返回、`?pretty` 格式化；
  触发限流/并发保护（429 + force 逃生口，见 API 一览"触发限流"）
- **表级触发 / 分时调度**：run 接口支持 `table_id=` 只跑指定表（不带跑全部，向后兼容）；
  表配置行「▶ 同步」单表手动触发、「📋」复制表级调度命令（带 table_id），同一任务的表可配不同 cron 分时调度
- **SQL Server 索引策略（2026-12 新增，仅 mssql 目标库）**：
  表配置可选「聚集列存储索引 CCI」+「主键唯一非聚集索引 IX」（默认全开，PG 目标库自动隐藏/忽略）；
  首次同步顺序 建表 → 写初始全量 → 建索引（逐步日志）；全量同步 DROP 干净删表重建（页回收不留残留）；
  每次同步幂等检查并补建缺失索引（存量表迁移）；建 IX 前自动把 nvarchar(max) 键列归一化为 NVARCHAR(450)。
  索引命名 `cci_{dst_table}` / `ix_{dst_table}_{pk用_连接}`，DDL 走 pymssql 直连（backend/mssql_ddl.py）。
- **CCI 重组子任务**：`POST /api/tasks/{id}/reorg`（`?wait=true&table_id=`），task_runs.kind='REORG' 独立批次与日志，
  界面"维护子任务"Tab 单独触发/复制调度命令/看记录；定期重组由 Rust 调度平台按周期调用
- **登录**：默认需登录才能进控制台，唯一管理员账号密码在首次登录时设置（≥6 位，PBKDF2 加盐存储），
  支持登出与修改密码（改密后其他会话失效）；仅门禁页面，业务 API 保持无鉴权供调度平台调用
- **系统管理（配置备份/恢复）**：导航新增"系统管理"页——导出可选源库/目标库/同步任务（含表配置）、
  可选携带 .env 凭据（默认带，容灾直连）；恢复为整体覆盖（先校验引用完整性后执行，不通过零修改），
  界面恢复前展示备份摘要与覆盖警告；备份/恢复接口需登录会话
- **系统参数配置 + 抽取自动重抽（2026-12 新增）**：系统管理「参数配置」页可调三项引擎参数
  （mssql_query_timeout / extract_retry_count / extract_retry_interval，存 app_settings，运行时生效）；
  同步引擎源库抽取遇**连接类瞬时错误**自动重抽（重试次数/间隔可配，SQL 语义错误不重试）。
  **关键背景**：mssql 扩展 `mssql_query_timeout` 默认仅 30 秒（查询静默超时即断连接，报
  `IO Error: Connection closed while waiting for COLMETADATA` 有误导性）——linked server 慢视图
  （如 CHG-ERP 的 DB_His_MORV_Static_View）夜间 ETL 窗口首行回包超 30s 必被误杀，调大后解决；
  另：抽取中断会留暂存表空表壳，且**被杀连接的服务端语句成孤儿仍在写表**（DROP TABLE IF EXISTS
  被 mssql 扩展静默跳过），故重抽每次换独立暂存表名（stg_bin_x_r1…）避让，事后 drop_stg_variants 清理
- **运行看板**：导航顶部"运行看板"页——当日批次/成败/运行中 KPI、增量与全量处理行数·耗时·表次
  （迷你对比条）、**累计总览**（首次运行至今：批次成败、处理行数、耗时、运行天数）、
  **处理量趋势**（近 30 天每日 / 近 12 月每月柱状图，黄色柱=含失败批次，悬停看明细）、
  耗时 TOP5 批次表格、资产概览（源库/目标库/任务/表 + 类型与表模式分布条）、
  **当日失败任务卡片**（有失败时显示）：失败/部分失败 · 同步/重组/转换 · 任务 · 失败表/模型 ·
  时间 · 错误摘要（表级取明细错误，任务级初始化失败从运行日志提取 FATAL/ERROR 行），
  「查看任务」一键跳转对应任务运行历史定位；
- **性能统计看板（2026-12 新增）**：看板内子 Tab「运行总览｜⏱ 性能统计」——三阶段 KPI
  （抽取/计算/写入：耗时·行数·行速·占比条）、抽取与写入性能表（按库类型汇总、点击展开连接明细、
  写入含索引构建单列）、SQL 计算耗时 TOP10（转换任务逐语句摘要）、近 30 天阶段耗时堆叠趋势。
  埋点：引擎在抽取（源→DuckDB，全量路径已改本地暂存分相）/计算（转换逐语句）/写入
  （Upsert+索引构建/发布）处记 perf_timings 事件；同步内部合并算写入阶段
  纯 CSS 可视化无图表依赖，数据来自 GET /api/dashboard/overview（支持 ?date= 查历史日）
- **DuckLake 湖仓表格式（2026-12 新增）**：连接类型 `ducklake`（PG 目录库 + Parquet 数据目录），
  同步任务可写 DuckLake（full=事务覆盖、增量=事务 Upsert 临时表键中转、mssql GBK 列 UDF 引擎内解码），
  转换任务可读写 DuckLake（输入自动本地物化、输出走发布器），审计字段保留、每事务留快照可时间旅行；
  已实测：mssql 源 14.5 万行跨库全量 + 增量 Upsert + 转换 UPSERT 发布；连接测试/表字段发现复用现有探针
- **任务编排：前置任务 · 多目标发布 · 输入血缘（2026-12 新增）**：转换任务「基本信息 → 前置任务」
  配置执行前先跑的关联任务（同步任务可指定表 / 转换任务**递归执行其前置**，环检测+深度上限 5，
  fail-fast：任一失败本次模型计算不开始，PREREQ 明细入运行记录）；模型卡片「附加发布目标」
  ——主目标（湖仓）成功后逐个发布（如再写 CHG-BIGDATA 最终库），每目标独立 write_mode/key_columns，
  复用发布器 staging→校验→事务，失败即停并注明「主目标已写入 N 行（跨库无法回滚）」；
  输入卡片「上游关联」血缘声明（同步任务[+表] / 转换任务[+模型]）+「＋ 加入前置执行」一键联动，
  被前置/上游引用的任务删除 409 保护；附加目标同样进发布互斥锁；Git 导出 task.json/sources.yml/
  models 头注释带 prerequisites/upstream/extra_targets。实测：递归前置、双目标发布、fail-fast、
  环检测（400）全链路通过（ducklake 测试表验证后清理）
- **明细版本化链路（2026-12）**：开票明细 源→DuckLake（任务21 full）→分发数仓（任务22 full，
  BI 表名 ods_invdb_invdata_view_for_iiim 不变；旧任务8的表已禁用防双写）；物料分类→湖仓（任务23）；
  转换任务 #10 输入 invdata/fit 改读湖仓（marketqty 保持 PG）——指标可回溯"当时明细"：
  指标发布快照是全库版本锚点，明细表 AT (VERSION => 锚点) 即同期明细；运行历史「⏱ 当时数据」
  弹窗支持**选表**（产出/输入，DuckLake 表才有历史）+ 版本切换 + 完整 SQL 复制；
  湖仓维护（/api/lake/*，系统管理页）：快照保留期清理（expire + cleanup + orphaned，dry_run 预览）
- **可选输入 allow_missing（2026-12 新增）**：transform_sources.allow_missing + placeholder_columns
  （占位列定义 `year VARCHAR, month VARCHAR`）——源表不存在时按占位列定义建空表注册，
  支撑增量模型自引用输出表（dbt {{this}}）首跑场景；界面输入卡片有开关（「可选输入」）。
  已落地实例：转换任务 #10「乘用车市场份额·月度」（dbt 迁移，hist 自引用 + UPSERT 写 DuckLake）
- **SQL 工作台（2026-12 新增）**：侧栏「SQL 工作台」页——左侧数据源树（连接→schema→表→字段
  懒加载，双击插入 `别名.schema.表`），右侧**多标签查询窗口（每标签独立 DuckDB 会话**，
  手动勾选挂载数据源、别名可自定义），**跨库 SQL 自由 JOIN**（mysql/mssql/postgres/ducklake），
  CodeMirror 编辑器 Ctrl+Space 补全（关键字/函数/别名/表/字段）、Ctrl+Enter 运行、
  **严格只读**（语句白名单+危险函数黑名单）、结果表格（列头带类型、200/页分页、行数耗时）、
  **导出 CSV/Excel**（前端 SheetJS）、**查询历史**（SQLite 持久化，回填/删除/清空）；
  会话空闲 30 分钟自动回收。实测：ducklake×mssql 跨库 JOIN、只读拦截、Excel 导出文件落地
- **文件数据集 file dataset（2026-12 新增）**：连接类型 `file`（源库角色，无连接信息）——
  一个源=一个文件池，「文件管理」弹窗上传 Excel/CSV（表名默认=文件名、同名自动加序号留痕、
  「全部文本」可选、原文件留存可下载、抽样预览、行数/列/大小清单）；每文件=一表
  （Parquet 存储），可参与**转换任务**（选源→选文件表）与**工作台跨库查询**；
  CSV 编码 utf-8/gbk 自动兜底、类型推断（数字/日期转真类型）；实测 GBK CSV 前导零保文本、
  会话占用中上传/删除并发无冲突
- **转换任务（DuckDB SQL Transform，2026-12 新增）**：**多模型建模（dbt models 式）**——一个任务多个模型按序执行，
  每模型写一张表，下游模型 SQL 可 `FROM 上游模型ID` 引用其结果（内存复用，不重复读库）；
  多源输入注册（每源一 ATTACH 别名 cdb{id}，表/查询两种模式，scan 远程视图 / materialize 本地物化，
  mysql/pg 查询模式自动设 search_path 支持未限定表名）→ 模型 SQL 多语句执行（duckdb.extract_statements
  引擎级切分，最后一句 SELECT 为模型输出；语句白名单 + 危险函数黑名单 + enable_external_access=false
  纵深防御）→ 结果校验（复杂类型/重复列名/UPSERT 空键重复键/空结果保护）→ staging 暂存 → 目标库事务发布
  （APPEND / OVERWRITE DELETE+INSERT / UPSERT 键级 Upsert 保留 createtime，COMMIT_UNKNOWN 可识别，
  staging 留存供核对）；运行冻结 config_snapshot、按模型记录耗时、超时看门狗与取消（con.interrupt）、
  资源预算（threads/memory_limit/temp_directory/max_temp_directory_size）、触发限流+目标表互斥锁；
  **mssql 源 GBK 列在输入注册处解码**（mojibake_blob_expr 还原字节 + Python UDF gbk_decode，
  字节语义与同步引擎服务端 TRY_CONVERT 等价已实测；坏字节行优雅 NULL），解码列自动识别
  （表模式 INFORMATION_SCHEMA / 查询模式 DESCRIBE 启发式，可 decode_columns 手动指定）
- **转换任务 Web 编排界面（2026-12 重构）**：任务=建模项目，编辑弹窗分「基本信息 / 数据输入 / 数据模型」三区，
  输入与模型均为**折叠卡片**（收起态摘要：别名/表/字段数/说明数缺 n/过滤徽标含"缺说明"提醒）；
  字段**折叠勾选**（默认收起，全部字段态/已选 n/m、搜索、**✔ 全选 / ✖ 全不选 / 全选匹配**批量操作、
  懒加载列元数据带类型；「全部字段」=空清单跟随源表，全不选后只勾需要的字段，0 字段保存被拦截）；
  **字段说明列表**（勾选区下方自动按勾选字段逐行列出「字段名+类型+说明输入框」，缺说明行黄框高亮 +
  已填 n/m 计数；另有「＋ 其他字段说明」手工行；保存/校验仅提示不阻断）；
  过滤「简单构建器（列/运算符/值行式拼接，实时 WHERE 预览）+ 高级文本」双模式（切换保护手写条件）+
  **过滤说明**（filter_note，过滤条件的业务含义，与字段说明一起导出 Git 的 sources.yml）；模型卡片（模型 ID/名称/业务说明/SQL/独立输出配置/写入策略/键列）；
  SQL CodeMirror 5 编辑器（本地化 vendor，大编辑器右侧抽屉 ⛶、Ctrl+Space 自动补全含模型 ID 引用、
  格式化、方言提示 16 组非阻断）；底部**变更说明**（记入版本历史，Git 提交信息自动预填）
- **转换任务版本历史 + Git 管理**：每次保存自动存配置快照到 `transform_task_versions`（变更摘要 /
  change_note 业务说明、⏪ 回滚为新版本）；「同步到 Git」模态手动推送 SQL 资产到内网 Gitea（dbt 式布局
  transforms/task_xxx/task.json + sources.yml + models/NN_key.sql，dulwich 克隆/提交/推送，中文目录名 OK，
  提交信息可编辑）；Git 凭据配置在系统管理页写 .env
- **转换任务列表布局（2026-12 优化）**：行高一致——输入源收起只显示前 2 个（+N 展开全部/▲ 收起，
  截断带 title）；最近运行只显示时间单行（耗时/行数进 title）；操作按钮 nowrap 不换行；
  表格 min-w 1080px + 容器 overflow-x-auto（窄窗口横向滚动不裁切）
- **TIMESTAMPTZ 时区语义（2026-12）**：模型输出 TIMESTAMPTZ（如 `now()`）落库 datetimeoffset
  且按 UTC 存储，显示会差 8 小时；要本地墙钟时间写 `CAST(now() AS TIMESTAMP)`（落 datetime2）。
  结果校验对 TIMESTAMPTZ 输出列自动 WARN 提示（transform_engine.check_result_schema）
- **数据资产与血缘（2026-12 新增）**：侧栏「数据资产」页统一管理跨任务共享的表——SOURCE（源头表/视图，
  **显式共享**：任务里「存为公共资产」/「从资产库选」才成为资产）与 MODEL（模型产出表，保存任务自动登记、
  运行后补字典列名）。字段字典一处维护、引用任务联动生效，任务级说明为覆盖层（编辑器标「共享/覆盖」徽标）；
  资产**删除 = 取消与任务的关联**（字典说明回写任务级不丢失）；详情页含引用明细与差异警示，
  「血缘视图」显示**全部输入表**（连接+表去重，📚=资产）→ 任务 → 产出表（模型间依赖、跨任务下游消费），
  **图谱/表格双视图**：图谱为 force-graph 散点（vendor 本地化 force-graph.min.js），单击节点聚焦
  上下游链路（无关节点淡化 12%）、只看上游/下游、搜索定位、类型/任务/仅资产筛选（仅资产保留
  相连任务节点；过滤后自动取景）、拖拽/缩放/hover 详情，资产详情「🔗 在图谱中查看」跳转聚焦；
  布局约定：输入/资产表聚左、任务聚右、产出表最右（种子+自定义列向约束力）；复位=清聚焦+重新取景。
  **点击选中为自实现**（pointerdown/up 位移<6px + 几何拾取）——该构建 force-graph 的 pointermove
  门控会把按下后的轻微移动判成拖拽、吃掉 onNodeClick；图谱配色跟随暗色模式（背景/节点色
  随主题切换重绘、不重排不取景）；**小图力模拟到不了稳态会持续漂移**——
  过滤/聚焦视图固定节点坐标（fx/fy 沿用全图布局）保证稳定，全图首渲染自然布局后取景（引擎停止+延时兜底）。
  备份/恢复含资产库。同步任务的表设计兼容、暂未接入
- **转换编辑器性能（2026-12 修复）**：① CodeMirror 实例改为注册表统一销毁（折叠卡片 v-if 卸载后
  DOM 查找回收不到，旧实现每次开关泄漏实例→越用越慢）；② 远程元数据（/tables /columns 打源库）
  改**缓存 + 懒加载**（展开输入卡片才拉，同连接去重、结果按会话缓存）——修复"点编辑没响应"：
  旧实现每次开编辑器发 22 个远程元数据请求，塞满浏览器每域名 6 并发连接池，后续点击排队 8 秒+
- **数据比对 Data Diff（2026-12 新增，P1）**：侧栏「数据比对」页——左右 DatasetRef（连接表/只读 SQL/
  文件/快照）+ 比较规则（复合键/字段映射/浮点双容差/时间精度/NULL≠空串/NFC/大小写/空白）+
  键预检（重复/空键拒绝带样本）→ 异步作业（202、取消、看门狗超时、资源限额、temp 受控落盘）→
  结果（增删改相同计数、字段差异、Schema 差异、分组汇总、明细 Parquet 分页、CSV/JSON 导出防注入）；
  一致性语义 exact/best_effort 随运行固化；验收样本 tests/samples + 自测 scripts/run_diff_selftest.py
  （13 项断言全绿）。无键只做多重集/汇总不伪造 UPDATE；明细行产物保留 30 天自动回收
- **湖仓管理 DuckLake Manager（2026-12 新增，P2）**：侧栏「湖仓管理」页——快照（目录级提交+任务关联+
  选两快照走公共 Diff）、历史查询（时间/版本→固定 AT (VERSION => n)，过期版本 expired_snapshot 不回退）、
  变更 Feed（ducklake_table_changes 原始事件+语义标注：区间两端包含/rowid 非业务键/preimage 不猜）、
  容量（active vs 磁盘口径注明）、维护两段式（预览→执行，6 种操作，lake_operations 审计）、
  备份恢复（暂停写入检查→pg_dump 目录库→数据文件 SHA256 清单→隔离恢复演练，如实标注未演练项）；
  能力按 /api/engine/capabilities 运行时探测适配（ducklake_table_info 单参、list_files 双参等以实测为准）
- **发布基线与合规文档（2026-12 新增，P3 文档部分）**：docs/baseline（scripts/gen_baseline.py 生成：
  pip freeze 依赖锁 + extensions 逐文件 SHA256 + 版本组合）；docs/THIRD_PARTY_LICENSES.md（证据制审计表，
  13 项「未核实」发布前须确认，不推定扩展沿用 DuckDB 许可）；CHANGELOG.md（Keep a Changelog）；
  README.en.md；SECURITY.md / CONTRIBUTING.md。LICENSE 待作者决策，CI/镜像发布见「镜像发布与离线安装」
- **镜像发布与离线安装（2026-12 新增）**：docker-compose.yaml 固定 `image: duckdb-engine`
  （不随目录名变化）；`scripts/release.sh v1.1`（构建→tag v1.1+latest→docker save tar.gz→
  Gitea API 创建 Release 上传附件，`--no-upload`/`--no-build` 调试，BUILD_ARGS 透传换源构建）；
  离线机器 `docker load` 后 `docker compose up -d` 免构建（tar 含双 tag 免手工 tag）；
  代码挂载进容器，日常更新 git pull 即可、Dockerfile/requirements 变更才需发新镜像。
  **Gitea API 兼容**：令牌按 Basic 认证（令牌作用户名、密码空，部分作用域令牌不认
  Authorization: token 头）；Release 附件字段旧版 Gitea 用 attachment（新版 file，脚本自动回退）；
  仓库名解析须剥 .git 后缀（POSIX sed 无非贪婪语法，`${url%.git}` 显式剥）
- **湖仓管理接入引导（2026-12 新增）**：无 ducklake 连接时「湖仓管理」整页替换为接入引导卡
  （扩展/连接实时检测 + 三步指引 + 去目标库管理/刷新按钮），侧栏挂「未接入」徽标、接入后自动消失；
  页头「❓ 接入说明」弹窗含安装（Docker 预置/手动下载/离线拷贝 extensions/）与连接配置
  （目录库 PG + schema=main + DATA_PATH 绑定唯一）详细说明；前端 lakeReady computed +
  checkLakeReady() 调 /api/engine/capabilities 探测 ducklake_loaded

## 9. 已知技术债 / 待办

0. **Data Diff / Lake Manager 后续（2026-12 P0-P2 已交付）**：
   ① P1.5 安全基线**未做**——新 API（/api/diff、/api/lakes）暂与业务 API 一样无鉴权，
   角色分权/服务令牌/旧 API 迁移按需求文档 P1.5 另期实施；② 大表按主键区间分块比较未做
   （当前单趟 FULL OUTER JOIN + temp 落盘，需求文档把大规模优化列 P3）；
   ③ 恢复演练目前为文件摘要+Parquet 可读性校验，目录库 pg_restore 到隔离库的完整切换演练
   待发布镜像带 postgresql-client 后补（Dockerfile 已加，重建生效）；④ 无键多重集比较仅计数/汇总，
   未实现多重集逐值配对；⑤ Change-driven Transform 未启动（按需求文档仅预留契约）；
   ⑥ CI、GHCR、LICENSE 决策未做（LICENSE 待作者确认）；镜像发布**已做**（scripts/release.sh
   → Gitea Release 附件，见功能现状「镜像发布与离线安装」）

1. ~~`sync.py` 与 `engine.py` 双实现并存~~ 已清理（2026-12 删除 sync.py / init_from_yaml.py / config.yaml，
   配置统一走 Web 控制台；三者在 git 历史中可找回）
2. ~~表名/列名全部 f-string 拼 SQL，无标识符引号~~ **已修复（2026-12）**：标识符统一双引号引用
   （qid/qname + norm_ident），保留字列名（group/type/user 等）不再炸解析器；
   剩余：字面量值（时间戳、水位线数值）仍 f-string 拼接，无注入防护（内部系统风险低）
3. 增量水位线取目标表 MAX(cursor)，非严格 CDC，依赖 lookback 兜底；迟到数据极端情况可能丢
4. 并发无锁：~~同任务并发~~ 已由 API 触发限流/并发保护挡住（2026-12，见 API 一览"触发限流"）；
   剩余风险：**两任务**同时跑写同一目标表仍可能冲突（stg 表按目标表名固定）
5. DuckDB 扩展 INSTALL 未锁版本；`mssql` 扩展来自 community 仓库
6. ~~任务/表配置无删除接口~~ 已补（2026-12）：DELETE `/api/tasks/{id}`（引用保护 + 连带清理）与
   DELETE `/api/task-tables/{id}` 均已提供，界面列表行/详情页均有删除按钮
7. 前端无单元测试；改动后靠浏览器实测（见下）
8. **跨库类型映射体系（待做）**：mysql/mssql/pgsql 互转时的字段类型、字符集、长度语义
   对应关系需系统梳理（varchar(n) 字节语义 vs nvarchar(n) 字符语义、GBK/UTF-8、
   非法字节行策略等）；当前 mssql 源非 Unicode 列仅支持 mssql 目标库（服务端解码依赖）。
   **核心事实：mssql 扩展字节模式的乱码 = 原始字节按 CP1252 展开**（0x94→U+201D、
   0x8E→U+017D 等 23 个特殊映射），严格双射可逆——还原必须走 CP1252 逆映射
   （见 engine.py 的 _CP1252_INV），按码点直接拆字节会损坏 GBK1 区生僻字（如 數/庫）。
   已知取数通道缺陷实例：DrawingDB_MO_ORDER_CHECK_View_For_Rate 的 MO_text
   MO_ID 298697 尾字节在字节模式取数时丢失（末字缺 1 字节，18 万行仅此 1 行）
9. **转换模块技术债**：① 步骤 SQL 安全 = 白名单+黑名单+禁外部访问，非完整沙箱
   （恶意 SQL 应走独立 Worker，当前仅防误用；目标库在会话初始化时挂载，靠语句白名单
   防绕过发布器写入）；② mssql 查询模式的解码列识别是 DESCRIBE 启发式（表达式列
   VARCHAR 一律视为乱码列，查询里字符串字面量/表达式建议显式 CAST 成 nvarchar 或用
   decode_columns 指定）；③ mysql/pg 源查询用 DuckDB 方言在联邦层执行（非源库方言，
   mssql 源查询才是 T-SQL 下推），跨库同名表时 search_path 先匹配先生效；
   ④ 转换模块 GBK 解码走 Python UDF（与同步引擎服务端解码字节等价但路径不同），
   大行数解码有 CPU 开销（27.9 万行约 8s）；⑤ 并发锁/限流状态在内存（uvicorn 单进程），
   进程重启清零；⑥ 转换任务无定时调度（沿用外部 Rust 平台 HTTP 触发），任务依赖/同步后触发 P1；
   ⑦ Git 导出是**单向**（系统→Gitea），Gitea 上的修改不会回流（回流导入 P1）；提交者身份固定
   duckdb-engine；转换任务的备份/恢复暂未纳入 `/api/backup`（版本历史在 meta.db 里随库走）。
   （已改进：校验=深度预执行可抓语法/引用错误，错误信息按 语法/引用/类型/执行 归类并带行号，
   见 transform_engine.classify_sql_error / precheck_transform）
10. **DuckLake 待办**：① 维护 API 未封装（P1：快照过期/小文件合并/孤儿文件清理，
    函数已确认可用：ducklake_expire_snapshots / ducklake_cleanup_old_files /
    ducklake_delete_orphaned_files / ducklake_merge_adjacent_files）；② 时间旅行查询界面未做
    （语法 `lake.main.t AT (VERSION => n)`，可挂运行历史）；③ **转换会话含 ducklake 输出时
    外部访问保持开启**（enable_external_access 是 DuckDB 单向开关，禁后同实例无法再开，
    发布写 Parquet 必须开）——安全防线降级为语句白名单+危险函数黑名单（transform_engine
    的 lake_publish 分支，有 WARN 日志）；ducklake 输入则强制本地物化维持沙箱；
    ④ 转换任务的备份/恢复、Git 导出已含 ducklake 连接引用但 DATA_PATH 随连接记录走；
    ⑤ ducklake 输出目标的发布互斥锁 `_target_inflight` 粒度沿用 conn|schema|table，够用

## 10. 开发与验证流程

1. 改代码 → 容器热重载 → `curl` 冒烟接口（如 `curl -s localhost:8111/api/tasks?pretty=true`）
2. 前端改动用浏览器实测：任务列表 / 配置 / 连接管理 / 各弹窗（注意窄窗口与全屏差异）
3. 涉及真实同步的验证用 `POST /api/tasks/1/run?wait=true&pretty=true`（增量同步，幂等 upsert）
4. 测试产生的临时任务/连接清理：`docker exec -i duckdb-engine python3 -c "import sqlite3; ..."`
5. 提交前 `git status` 确认无测试残留（meta.db 里的临时行也要清）

## 11. Git 提交规范（前缀清单，必读）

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
