# handoff.md — 项目状态交接（新会话 / 新模型接手看这里）

> **定位**：`AGENTS.md` = 长期规范与设定；本文件 = **项目状态**（做到哪了 / 待办 / 最近变化）。
> **接手三步**：① 读 `AGENTS.md`（规范与设定）② 读本文件（状态）③ `git log --oneline` + `docker ps` → 进入开发。
> **更新纪律**：每次功能落地或阶段性变化，更新下方「状态快照」（日期 + 一句话），并同步增删「功能现状」「技术债」。

## 状态快照（2026-12-25）

- **版本**：v1.2（git tag 与 VERSION 文件同源）；分支 `main`；远程 `Duckdb-ETL`（内网 Gitea）
- **服务**：docker compose 单容器 `duckdb-engine`（端口 8111，代码挂载热重载）；
  `data/meta.db` 启动自动建表 + 迁移，无需手工初始化
- **最近一轮落地**（v1.1 → 至今）：DuckLake 湖仓与湖仓管理、转换任务编排（前置任务 / 多目标发布 /
  血缘链路）、用户管理与多用户权限（工号登录 / 归属管控）、SQL 工作台增强（50 万行 / SQL 文件 /
  Tab 补全 / 值列表转换）、数据比对（分组汇总修复）、mssql 列宽收窄、同步任务删除与维护模式、
  镜像 Release 发布（scripts/release.sh）、**进程内存定期回收**（每日定时 gc + 归还系统内存 +
  空闲会话回收，时刻可调，系统管理页可手动触发；会话内存限额 + temp 溢出落盘）
- **下一步候选**：见「已知技术债 / 待办」的 P1 项（任务依赖触发、Git 导出回流、跨库类型映射体系、
  安全基线 P1.5 等）

## 快速进入开发（接手指南）

1. `docker ps` 确认 `duckdb-engine` 在跑；没有则 `cp .env.example .env && docker compose up -d`；
2. 改代码即热重载（后端 uvicorn --reload，前端单文件）；依赖变更才需要重建镜像；
3. 测试套路：接口 `curl` 冒烟 + 边界（403/409/失败路径）→ 浏览器实测截图 → **测试数据即用即清** →
   `git status` 确认零残留；详细流程见 AGENTS「开发与验证流程」；
4. 提交等指令（不自动 commit）、版本纪律、危险操作确认——见 AGENTS「Git 提交规范」；
5. 涉及表结构的改动走 `models.py` 轻量 ALTER 迁移（幂等），启动自动执行。

## 功能现状（已完成）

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


## 已知技术债 / 待办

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

