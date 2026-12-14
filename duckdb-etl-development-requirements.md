# duckdb-etl 开发需求方案

核查日期：2026-12-13。状态：需求草案，可进入技术评审；不代表许可证决定或已实施功能。

## 1. 核查依据与边界

本方案结合原讨论与仓库公开 README、根目录列表及 DuckLake 官方文档。未修改远端仓库。部分源码、依赖文件与扩展目录读取失败，因此“README 声明支持”不等于完成代码审计或运行验证。实施前须固定 main 的 commit SHA、VERSION、依赖锁与扩展校验和；不得把目录名称当作实际运行版本。

来源：
- [项目仓库与 README](https://github.com/codepigai/duckdb-etl)
- [依赖清单待逐项核查](https://github.com/codepigai/duckdb-etl/blob/main/requirements.txt)
- [Dockerfile 待核查](https://github.com/codepigai/duckdb-etl/blob/main/Dockerfile)
- [快照](https://ducklake.select/docs/stable/duckdb/usage/snapshots)
- [时间旅行](https://ducklake.select/docs/stable/duckdb/usage/time_travel)
- [Change Feed 官方说明](https://ducklake.select/ducklake-docs.pdf)
- [维护与 CHECKPOINT](https://ducklake.select/docs/stable/duckdb/maintenance/checkpoint)
- [配置](https://ducklake.select/docs/stable/duckdb/usage/configuration)

官方 stable 为滚动文档；本文核查到的页面显示 1.1。必须为项目实际 DuckDB/DuckLake 组合另行验证能力，不能直接复制最新 SQL 到现有部署。

## 2. 当前能力与新增范围

| 范围 | 公开内容核查结论 | 本期新增 |
|---|---|---|
| 数据访问 | README 声明具备多库连接、文件输入、SQL 工作台 | 统一 DatasetRef 与一致性说明 |
| ETL | 声明支持水位线与回溯 Upsert、SQL Transform | 复用，不重写调度和转换引擎 |
| DuckLake | 声明 PostgreSQL 目录、本地 Parquet、事务发布与历史查询 | Manager、公共 Diff 集成、Change Feed 浏览 |
| 资产 | 声明资产字典、血缘、日志、性能统计 | 关联比较任务与快照 |
| 备份 | 声明连接和任务 JSON 导出恢复 | 湖仓目录与数据的一致性备份和恢复演练 |
| 安全 | README 明示 Web 登录而业务 API 无鉴权 | 新接口权限、审计与维护隔离；旧 API 迁移方案 |
| 发布 | 根目录可见 README、VERSION、Dockerfile、预编译扩展目录 | 许可审计、双语文档、Release/CI/镜像规范 |

根目录展示未见 LICENSE/NOTICE、英文 README、CHANGELOG；本次不能据此断言所有子目录均无相关文件。发布前须完整树核查。

## 3. 目标、范围与开发顺序

保持 Python/FastAPI、DuckDB、SQLite 元数据、Vue 控制台与 Docker Compose 的轻量架构。先建设公共 Data Diff，再由 DuckLake Manager 复用；开源合规并行启动。

- P0：版本与权限基线、连接复用、DatasetRef、比较语义与测试样本。
- P1 / 建议 v1.1：公共 Diff，跨库/SQL/文件，Schema、主键行级、字段和分组汇总、异步作业与导出。
- P2 / 建议 v1.2：Manager 快照、历史查询、Diff 集成、原生 Feed；容量与手动维护、备份恢复。
- P3：自动维护策略和更大规模优化，按测试结果开放。
- 后续：Change-driven Transform。仅预留 Provider/检查点契约，不纳入 MVP。

原有“本月指标 + 上月累计”继续有效。本期只识别历史更正；不会自动修正历史月份、推导 SQL 影响范围、传播重算或消费 Feed 写目标库。表级血缘不足以推断任意 JOIN、窗口、去重及非可加指标的增量算法。

## 4. 公共 Data Diff

### 4.1 数据集与比较输入

支持已有连接的 MySQL、SQL Server、PostgreSQL、DuckLake 表；已上传 CSV/Excel；只读 SQL 结果；DuckLake 指定版本。任意支持类型可配对，Parquet 适配作为后续或已有连接器能力开放。不得允许用户任意读取服务器文件路径。

DatasetRef 建议字段：kind、connection_id/file_id、schema、table、sql、parameters、snapshot_version、projection、filter、asset_id。文件固定内容摘要，快照固定版本，远端表记录事务/水位或抽取时间窗口。无法跨系统取得同一时点时，标记 best_effort，不能宣称严格一致。

### 4.2 规则

1. A 为基准、B 为比较目标：仅 B 存在为 INSERT，仅 A 为 DELETE，同键非键字段变化为 UPDATE。
2. 支持复合键和左右字段映射；预检键唯一性与 NULL。默认拒绝重复键/空键并返回样本，不静默去重；无键仅开放结构、汇总或明确标记的多重集比较，不伪造 UPDATE。
3. 输出新增、删除、修改、相同行数，字段差异数、Schema 差异及分组指标。结构不兼容时明确中止或由显式转换规则解决。
4. NULL 与空串不同；浮点绝对/相对容差、Decimal 精确比较、时区统一、时间精度、大小写/空白、二进制和特殊值规则可配置且随运行保存。默认不修剪文本或丢失 Decimal 精度。
5. 字段比较使用 NULL 安全判断；复合键直接按类型关联，不能用简单字符串拼接。主键变化在净差异中表现为 DELETE+INSERT。
6. 汇总支持 COUNT/SUM/MIN/MAX、分组与指标容差；AVG 要明确权重。摘要一致不证明明细一致。

### 4.3 性能与结果

先投影过滤与源端下推，再在 DuckDB 执行比较；大表分区/主键区间分块、受控落盘、流式导出，禁止一次 fetchall。哈希用于筛选候选块，不作为无碰撞的最终相等证明；抽样输出必须标记 incomplete。

每作业独立会话、并发队列、内存/临时磁盘/行数/超时限额、取消与过期回收。结果分页使用稳定键或结果序号，摘要与完整结果分别标记 exact、sampled、truncated；保留规则与敏感字段脱敏可配置。导出 CSV 防公式注入，JSON 保留类型，下载接口检查权限。

性能验收建议基线：固定容器 4 CPU/8 GiB、本地 SSD、100 万行×20 列、1% 变化，记录数据分布与实际耗时/峰值内存/磁盘。试点后签署 SLA，不能在未测量前承诺秒级。必须验证受限内存下落盘和取消后资源释放。

## 5. DuckLake Manager

### 5.1 资产、快照和历史查询

按 Catalog/Schema/Table 浏览；显示接入配置、运行版本与能力。Catalog 是连接所指的湖仓目录，不另建一套凭据库。优先只读资产导航；DDL 创建、改名、删除不属于 MVP。

快照列表展示版本、时间、Schema 版本、变更摘要与任务关联。快照属于目录提交，可能涉及多表，不能建模成各表独立版本。配置变化不一定受快照版本化保护。

通过官方 snapshots() 与 AT (VERSION => n)/时间旅行适配读取；将时间条件解析成固定版本供复现。历史查询限定行数、超时与只读权限。不存在或已过期版本给出明确错误，不自动替换为当前表。

### 5.2 快照比较与 Change Feed

“比较两个状态”直接构造两个 snapshot DatasetRef 调用公共 Diff。另设“提交变更”页读取原生 table_changes，不能把 Feed 行数当净差异数。

官方接口区间两端包含；消费检查点 last_processed 时应查询 last_processed+1 至固定 end，而非再次包含已处理版本。提供版本/时间筛选与原始事件查看。更新可能表现为 preimage/postimage；rowid 是内部标识，不能作为跨库业务主键。适配器验证配对能力，无法配对时保留原始事件并说明原因，不能猜测 UPDATE。

Feed 受历史保留与 Schema 演进约束，不是独立持久 CDC 日志或 exactly-once 服务；端点 Diff 也不能还原中间提交。必须测试同键多次更新、插入后删除、改键及列增删。

### 5.3 容量统计

显示当前逻辑行数、活跃文件数/字节、历史仍引用文件、待删文件、目录库容量、磁盘实际占用及小文件分布；注明统计时间与估算方式。共享文件不得跨快照重复计入物理占用；估算可回收空间不等于立即可释放空间。容量 API 经版本适配后选用官方元数据函数，禁止依赖未经验证的内部表布局。

### 5.4 维护

支持小文件合并、必要时重写、快照保留、过期文件与孤儿文件清理。各动作分别显示目标、参数、预览和风险；MVP 手动触发，默认关闭自动破坏性清理。

过期快照与物理删除是两个阶段。保护备份任务、长查询及保留窗口；应用保护规则无法约束外部直接 SQL，须运维协同。维护与同步冲突采用锁/串行窗口和有限重试。不可把 CHECKPOINT 标注为无害操作：当前文档说明其可能执行多种清理步骤，须按实际版本和配置审查。

### 5.5 备份恢复

既有 JSON 配置导出不等于湖仓备份。备份范围包括 PostgreSQL catalog、一致版本对应的数据文件、应用 SQLite、配置与单独管理的秘密引用。元数据可能含内联数据，不能只备份 Parquet。

MVP 采用暂停写入与维护、确认任务退出、建立一致目录备份、复制对应数据、生成版本/文件摘要清单、验证后恢复服务的流程。大规模在线备份作为后续。恢复到隔离目录/数据库，校验路径、Schema、快照可读、行数/汇总与样本 Diff，再切换；禁止直接覆盖生产进行演练。定义并实测 RPO/RTO，记录缺失文件与恢复失败处理。

### 5.6 安全

新 API 必须统一服务端鉴权：查看者、比较操作者、维护管理员分权；维护/恢复采用明确确认与审计。现有无鉴权调度入口应给出兼容迁移期、服务令牌和弃用时间，不能只在前端隐藏按钮。

使用最小权限只读连接；限制 SQL 外部访问、扩展加载与路径；参数绑定值、白名单并正确引用标识符。SQL 字符串白名单不能单独充当安全边界。日志不记录密码、完整敏感数据；限制结果访问和保留期。维护连接与查询连接隔离。

## 6. 技术与持久化建议

建议新增服务模块：dataset_resolver、diff_engine、change_providers、ducklake_adapter、maintenance_service；名称仅为设计建议，实施前对照实际代码调整。复用现有连接工厂、文件注册、作业取消、日志、资产与权限，不共享跨作业可变 DuckDB 会话。

SQLite 建议表：

| 表 | 核心字段 |
|---|---|
| diff_definitions | id、name、left/right_ref_json、rules_json、owner、revision |
| diff_runs | id、definition_revision、status、resolved_versions、consistency、summary_json、error、started/finished |
| diff_artifacts | run_id、kind、path、checksum、rows、expires_at |
| lake_operations | id、catalog_connection_id、operation、parameters、dry_run、actor、status、audit |
| lake_backup_manifests | id、catalog_version、manifest_path、checksums、restore_test_status |

大结果存受控文件而非逐行塞入 SQLite；迁移可回滚、索引覆盖查询状态与时间，重启将遗留 running 标记 interrupted。

建议 API，均为新增契约而非当前接口：
- POST /api/diff/validate；POST /api/diff/runs（202 + run_id）。
- GET /api/diff/runs/{id}、/rows、/export；POST /api/diff/runs/{id}/cancel。
- GET /api/lakes/{connection_id}/capabilities、/snapshots、/tables、/storage。
- POST /api/lakes/{id}/history-query、/snapshot-diff、/changes。
- POST /api/lakes/{id}/maintenance/preview、/maintenance/runs、/backups；恢复独立管理员接口。

写操作使用幂等请求键；分页、错误码、权限与审计一致。错误区分 unsupported_capability、expired_snapshot、duplicate_key、inconsistent_source、resource_limit、permission_denied。

统一 Change Provider 输出建议：provider、semantics(net_state/commit_events)、source_ref、from/to_version、snapshot_id、event_id、operation、key、before、after、changed_columns、schema_version、complete、consistency。金额/时间采用带类型值；未知 before 不得伪装为 NULL。

接口提供 describe_capabilities、validate_range、read_changes(cursor, limit)，游标绑定来源、范围、规则与 Schema。预留检查点但本期不启动自动消费者。将来检查点提交须与结果发布的幂等机制联动，不能在本期宣称 exactly-once。

## 7. 开源发布规范

### 7.1 项目许可待确认

公开仓库不等于自动取得开源使用授权。项目作者确认权利来源、贡献者授权和商业目标后选择许可；本方案不写入 LICENSE、不替项目决定。

可供评审：MIT（宽松、简洁）、Apache-2.0（含明确专利条款及相关要求）、GPL/AGPL（互惠范围不同，须核查组合与网络服务场景）。选型比较仅供决策，不代表当前项目采用任一许可证。确认后将精确 SPDX 标识、年份和权利人同步到 LICENSE、README、包和镜像元数据。

### 7.2 第三方审计清单

以下是待核清单，不是已完成的许可证审计：

| 组件/类别 | 当前证据 | 发布要求 |
|---|---|---|
| DuckDB | README 明示使用 | 核对精确版本源码许可、wheel 与捆绑组件 |
| ducklake | README 明示预置扩展 | 核对扩展源码提交、二进制来源、许可与传递依赖 |
| mysql_scanner | README 明示 | 同上，核查实际加载扩展名称及来源 |
| postgres_scanner | README 明示 | 同上，不能按名称推定许可 |
| mssql | README 明示 | 区分社区实现、ODBC 驱动及系统库各自条款 |
| FastAPI/Uvicorn 与全部 Python 依赖 | README/requirements 待完整读取 | 直接与传递依赖、锁定版本、SPDX、文本 |
| Vue/Tailwind/CodeMirror 等本地前端资源 | README 明示本地化 | 版本、原文件头、字体/图标与其他资源授权 |
| 基础镜像、系统包、数据库驱动 | Dockerfile 待完整读取 | 镜像 digest、系统包 SBOM、再分发条款 |
| extensions/v2.0.1/linux_amd64 | 根目录可见路径 | 逐文件 SHA256、平台、来源、构建记录；目录名不证明兼容性 |

不得声称所有扩展都沿用 DuckDB 许可。清单应包含组件、版本、来源 URL、源码提交、SPDX/原始条款、修改情况、直接/间接依赖、分发渠道、版权/NOTICE、义务、负责人、核查日期与结论。

二进制许可证不明则阻止进入源码包、Release 和镜像；可以先排除该构件并说明功能缺失。改为运行时下载也不免除对实际取得、使用和分发方式的核查。若条款要求提供源码、修改说明或书面要约，按实际许可证落实；不得用统一 NOTICE 代替组件义务。

### 7.3 文件与文档

- LICENSE：仅在作者确认后添加选定项目许可证全文。
- NOTICE：按所选许可与组件要求保留通知；不机械声称所有许可证强制要求此文件。
- THIRD_PARTY_LICENSES.md 与 licenses/：完整依赖表、许可文本、来源与再分发说明；SBOM 随构件发布。
- README.md 中文、README.en.md 英文互链并保持能力/限制一致；包含安装、平台矩阵、配置、安全边界、API、DuckLake 数据路径、备份、升级/回滚、许可与第三方扩展说明。不得把规划写成已实现。
- CHANGELOG.md：Keep a Changelog 风格，Added/Changed/Fixed/Security/Breaking；VERSION、Git tag、镜像标签一致，采用 SemVer。
- CONTRIBUTING.md、SECURITY.md、Issue/PR 模板：贡献要求、测试方法、漏洞报告与兼容政策。

### 7.4 CI、Release 与镜像

PR 执行静态检查、核心 Diff 单元与集成测试、SQLite 迁移、DuckLake 固定版本矩阵、接口鉴权、依赖与秘密扫描、许可门禁。数据库集成可用隔离服务；SQL Server 2008 等遗留环境单列实测范围，不伪造全面兼容。

发布由人工确认版本后触发：干净检出 tag → 锁定依赖和扩展 → 测试 → 构建 → SBOM/许可校验 → 生成摘要与来源证明 → Release。Release 包含变更、破坏性变化、升级/备份说明、已知限制、校验和与兼容矩阵。

建议 GHCR：发布 vX.Y.Z、X.Y 与提交标签，提供不可变 digest；latest 仅指稳定版。最小权限令牌、避免 PR 获取发布凭据；扫描基础镜像，非 root 运行并验证数据目录权限。仅对完成扩展和驱动实测的平台发布多架构镜像，不能将 linux_amd64 二进制装入 ARM 镜像。发布失败不得移动既有版本标签覆盖构件。

## 8. 验收清单

### Data Diff 验收
- [ ] 跨库、SQL、文件、快照组合均有确定样本；新增/删除/修改/相同计数可人工核对。
- [ ] 复合键、重复/空键、字段映射、Schema 不兼容均按规则处理。
- [ ] Decimal、NULL、Unicode、时区/精度、浮点容差与特殊值测试通过。
- [ ] 分组汇总相同而明细不同的样例不会误判完全一致。
- [ ] 并发、取消、超时、落盘、磁盘不足、服务重启与结果过期可恢复且不泄漏。
- [ ] 完整结果与抽样/截断明确区分，导出权限与摘要一致。

### DuckLake Manager 验收
- [ ] 目录级多表快照、版本/时间历史查询正确，过期版本不回退当前值。
- [ ] 快照 Diff 与公共引擎结果一致；Feed 区间、更新前后像、改键和多次提交可核对。
- [ ] 统计口径明确，共享文件不重复累计；维护预览与实际影响一致。
- [ ] 快照过期后历史可用性变化明确；清理不会越过保护规则和受控路径。
- [ ] 隔离恢复演练包含内联数据与文件摘要，记录实测 RPO/RTO。
- [ ] 未授权查看/导出/维护均拒绝；审计无密码和敏感明文。

### 开源发布验收
- [ ] 作者明确确认项目许可证；权利来源与第三方例外完成核查。
- [ ] 每个实际分发依赖、扩展、驱动、前端资源和镜像包均有许可结论，无未知项绕过门禁。
- [ ] 中英文 README、LICENSE/必要 NOTICE、第三方文本、CHANGELOG 与实际构件一致。
- [ ] CI、升级与回滚、固定版本安装、Release 下载和镜像 digest 拉取验证通过。

## 9. 风险与评审决策

最高风险是把最新官方能力当作当前扩展能力、把移动中的源表当一致快照、把原生 Feed 当可靠业务 CDC、只备份目录或只备份文件，以及未经核查分发预编译扩展。分别由能力探测、固定输入、语义标签、隔离恢复演练和许可证门禁控制。

进入开发前需评审确认：实际版本组合与源码基线、Diff 默认键/容差、资源配额与结果保留、维护窗口和保留策略、备份目标及 RPO/RTO、旧 API 鉴权迁移、首批支持平台。项目许可证保持待作者确认，不阻塞只读需求设计；未确认前不进行正式开源发行声明。
