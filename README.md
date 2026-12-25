# DuckDB Sync Engine

> 基于 DuckDB 联邦查询的轻量级 ETL / 数据同步服务

**简体中文** | [English](README.en.md)

## 简介

把 **MySQL / SQL Server / PostgreSQL** 源库的数据，通过 DuckDB 联邦查询（ATTACH 外部数据库）同步到
**SQL Server / PostgreSQL** 目标数仓。提供 Web 控制台管理连接、任务与表配置，支持外部调度平台
（如 Rust 调度器）通过 HTTP 触发同步，支持全量与增量两种同步模式，单容器部署、开箱即用。

## 开发工具
全程使用opencode+mimo-2.5进行代码开发，部分需求方案由Codex生成。


## 功能特性

- **连接管理**：源库 / 目标库分页管理，连接测试、启用开关；密码只存 `.env` 环境变量，配置里仅占位符
- **同步任务**：一个任务多张表，每表独立配置全量 / 增量模式、主键 / 游标 / 回溯分钟、字段裁剪
- **表级触发**：同一任务的表可按不同 cron 分时调度（`run` 接口 `table_id` 参数）
- **增量同步**：目标表水位线（`MAX(cursor)`）+ 回溯兜底，幂等 Upsert；全量支持干净删表重建
- **SQL Server 深度支持**：GBK 中文乱码解码管线、SQL Server 2008 兼容、CCI / IX 索引策略与重组子任务
- **DuckLake 湖仓表格式**：同步任务 / 转换任务可把 DuckLake 表作为**目标或输入**——目录元数据存
  PostgreSQL（连接里填目录库 + Parquet 数据目录），数据文件为本地 Parquet；ACID 事务原子提交
  （全量 = 事务覆盖、增量 = 事务 Upsert，免中转表），每表保留历史快照，可按版本时间旅行回查
- **SQL 工作台**：左侧数据源树 + 多标签查询窗口（每标签独立会话），**跨库 SQL 查询**
  （mysql/mssql/postgres/ducklake 自由 JOIN）、SQL 自动补全、结果表格、**导出 CSV/Excel**、
  **查询历史**；严格只读（语句白名单 + 危险函数黑名单），供管理员自助取数
- **文件数据集**：上传 Excel / CSV 作为数据源（一个源=一个文件池，文件有记录可管理），
  自动类型推断（可选全部文本）、GBK/UTF-8 编码兜底、原始文件留存可下载，
  上传的文件表可参与**转换任务**与**跨库 SQL 查询**
- **同实例跨库取表**：mssql 源支持 `库.schema.表` 三段限定名，无需额外配置连接
- **可靠性**：触发限流 / 并发保护（防调度风暴）、运行日志逐表记录（行数 / 耗时 / 水位线 / 错误）；
  **源库抽取自动重抽**——连接类瞬时错误（断连 / 超时）自动换独立暂存表重抽，不重复写入不影响幂等
- **系统参数配置**：系统管理页可调引擎运行参数——MSSQL 查询静默超时（`mssql_query_timeout`，
  扩展默认仅 30 秒，linked server 慢视图易被误杀断连，建议 ≥300）、抽取重试次数 / 重试间隔、
  内存回收时刻（`memory_cleanup_at`，HH:MM 每日一次）
- **进程内存定期回收**：长期运行后进程内存因查询峰值与内存碎片逐步抬高（实测 80M→800M 棘轮效应），
  每日定时（时刻可调）执行 gc + 归还系统空闲内存 + 清理空闲查询会话，把水位保持在合理区间；
  系统管理页可「立即回收」查看效果；同步 / 工作台 / 转换的 DuckDB 会话均设内存上限与溢出落盘；
  对运行中的任务 / 查询无影响
- **数据比对（Data Diff）**：任意两侧数据集（连接表 / 只读 SQL / 文件数据集 / DuckLake 快照）
  按复合主键逐行比对——新增 / 删除 / 修改 / 相同分类、字段差异数、Schema 差异、分组汇总；
  NULL 与空串不等价、浮点双容差、Decimal 精确、时间精度截断、Unicode NFC 归一等规则可配并随运行固化；
  键预检拒绝重复 / 空键（带样本）；异步作业（取消 / 资源限额 / 受控落盘）、明细 Parquet 分页、
  CSV（防公式注入）/ JSON 导出；一致性语义标记（快照/文件 exact、活表 best_effort）
- **湖仓管理（DuckLake Manager）**：快照浏览（目录级提交 + 任务关联）、历史查询
  （`AT (VERSION => n)` 固定版本可复现，过期版本明确报错不回退）、提交变更 Feed（原生事件 +
  语义约束标注）、容量统计（活跃 vs 磁盘口径注明）、维护两段式（预览 → 执行 + 操作审计：
  快照清理 / 小文件合并 / 重写 / 内联落盘 / 孤儿清理）、备份与隔离恢复演练
  （pg_dump 目录库 + 数据文件 SHA256 清单 + 摘要/可读性校验，实测 RPO 记录）
- **运行看板**：当日与累计运行统计、每日 / 每月处理量趋势图、耗时 TOP5、资产概览；
  **当日失败任务卡片**（含任务级初始化失败）一键跳转定位到具体失败批次；默认首页即看板
- **性能统计**：看板内「性能统计」子页——抽取（源库→DuckDB）/ 计算（DuckDB SQL）/ 写入
  （DuckDB→目标库）三阶段耗时、行数与行速（行/秒），按库类型汇总并可展开连接明细，
  转换 SQL 逐语句耗时 TOP10，近 30 天阶段耗时堆叠趋势（图例可开关阶段、坐标轴联动）
- **数据资产与血缘**：跨任务共享的表配置与字段字典统一管理（源头表 / 模型产出表两类资产，
  说明共享联动 + 任务级覆盖），资产删除即取消关联；血缘图谱（散点聚焦上下游链路、
  只看上游/下游、筛选器、暗色模式适配）+ 表格双视图
- **转换任务（DuckDB SQL Transform）**：多源输入注册（别名引用，支持表 / 查询两种模式）→ 多步骤 SQL
  计算（共享 DuckDB 会话，支持临时表 / 视图）→ 结果校验 → 目标库事务发布（APPEND / OVERWRITE / UPSERT），
  只读预览、超时 / 取消、逐步骤耗时与运行历史；GBK 乱码列自动解码（mssql 源）；
  字段勾选 / 过滤构建器 / 字段说明（联动共享资产）/ SQL 大编辑器 / 自动补全与方言提示；
  配置版本历史可回滚，SQL 资产一键同步内网 Gitea（git 管理变更）
- **任务编排（前置任务 · 多目标发布 · 输入血缘）**：转换任务可配置**前置任务**
  （同步任务可指定表 / 转换任务递归执行其前置，环检测 + 深度上限 5，任一失败 fail-fast 本次不开始），
  运行时先按序执行前置刷新上游数据再计算；模型输出除主目标（通常为湖仓）外可配置**附加发布目标**
  ——主目标成功后逐个发布（如再同步到 CHG-BIGDATA 最终库，每目标独立写入策略 / 唯一键，
  跨库无法回滚、失败即停并注明主目标已写入）；输入可**关联上游同步 / 转换任务**（血缘声明 +
  一键「加入前置执行」），被前置 / 上游引用的任务删除受保护
- **外部触发**：POST / GET 双入口（wait 阻塞模式供调度平台）；GET 入口支持 Superset 等看板
  用 markdown `<a href>` 按钮直接触发更新并展示可视化结果页
- **备份恢复**：连接 / 任务 / 表配置导出 JSON（可选携带凭据），一键覆盖恢复（先校验后执行）
- **登录认证**：Web 控制台门禁（业务 API 保持无鉴权，供调度平台调用）
- **用户管理（多用户权限）**：管理员最高权限并管理用户；普通用户**工号登录**（初始密码=工号、
  首次登录强制改密），按归属操作自己的连接/任务/比对定义（他人与公共数据只读），
  系统管理 / 湖仓管理 / 数据资产不可见；SQL 工作台 / 数据比对全数据源可用；
  运行看板只看自己任务（性能统计仍全局）；无 Cookie 的调度调用不受影响
- **开源合规文档**：第三方许可审计表（`docs/THIRD_PARTY_LICENSES.md`，证据不足一律「未核实」）、
  发布基线（`docs/baseline/`：依赖锁 + 扩展 SHA256 + 版本组合）、CHANGELOG、README.en、
  SECURITY / CONTRIBUTING（项目 LICENSE 待作者确认后添加）

## 界面预览

> 截图中的连接、表与任务名称已脱敏为示例名称。

**运行看板**——当日 / 累计运行统计、失败任务快速定位、处理量趋势与资产概览

![运行看板](docs/screenshots/dashboard.png)

**性能统计**——抽取 / 计算 / 写入三阶段耗时与行速、趋势图

![性能统计](docs/screenshots/performance.png)

**同步任务**——任务级配置、表映射与运行状态

![同步任务](docs/screenshots/tasks.png)

**转换任务编辑器**——多源输入、字段说明、共享资产联动与 SQL 编辑

![转换任务编辑器](docs/screenshots/transform-editor.png)

**SQL 工作台**——数据源树、多标签跨库查询、结果展示与导出

![SQL 工作台](docs/screenshots/workbench.png)

**数据资产与血缘图谱**——共享表配置、字段字典统一管理，图谱聚焦上下游链路

![血缘图谱](docs/screenshots/lineage-graph.png)

![数据资产](docs/screenshots/assets.png)

## 技术栈

- Python 3.11 + FastAPI + Uvicorn
- DuckDB（mysql_scanner / postgres_scanner / mssql / ducklake 扩展，预置于 `extensions/`）
- SQLite 元数据库（`data/meta.db`，启动自动建表与迁移）
- 前端：单文件 Vue 3 + Tailwind（依赖本地化，无构建步骤）
- 部署：Docker Compose 单容器

## 快速部署

### 环境要求

- Docker 与 Docker Compose
- 服务器能访问源库与目标库网络

### 部署步骤

```bash
# 1. 获取代码
git clone <仓库地址>
cd Duckdb-ETL

# 2. 准备环境变量文件（连接密码由控制台保存时自动回写，初始可为空模板）
cp .env.example .env

# 3. 构建并启动
docker compose up -d --build

# 4. 打开控制台（默认端口 8111）
#    http://<服务器IP>:8111
```

首次访问按引导**设置管理员账号**，然后在控制台中：

1. **源库管理 / 目标库管理**：新建连接（保存时凭据自动写入 `.env`）
2. **同步任务**：新建任务 → 添加同步表（选表 / 模式 / 主键 / 游标 / 字段）
3. **（可选）调度接入**：任务页「复制 Rust 调度命令」或表配置行 📋 复制表级命令，
   配置到外部调度平台的 cron 即可

> **说明**
> - `data/meta.db` 由应用启动时自动初始化，无需手工建库；`data/` 目录已含 `.gitkeep`
> - `.env` 与 `data/` 均已 gitignore，不会进入版本库
> - `.env` 由应用直接读取（缺失不阻断启动，首次保存连接时自动创建回写）；
>   `TRIGGER_RATE_LIMIT_SECONDS` 等调参可在 `.env` 中设置
> - `extensions/` 预置 DuckDB 扩展，避免容器重建时重复下载
> - `requirements.txt` 中 `duckdb` 精确锁版本（与预置扩展目录 `extensions/v2.0.1` 对齐），
>   升级 DuckDB 须同步替换预置扩展；完全复现构建可用 `docs/baseline/requirements.lock.txt`

### 构建网络排障（拉不到基础镜像 / apt / pip 超时）

构建需要三处网络：**基础镜像**（Docker Hub）、**apt**（Debian 源）、**pip**（PyPI）。
若报类似错误（`failed to resolve source metadata for docker.io/library/python:3.11-slim`
或 `connection reset by peer`），说明构建环境到镜像仓库的链路不通，常见于
镜像加速器失效或本机代理（fake-IP 段如 `198.18.x.x`）拦截了 Docker 守护进程流量。解法任选其一：

```bash
# ① 用可达的镜像源构建（无需改 Dockerfile）
docker compose build \
  --build-arg BASE_IMAGE=<可达registry>/python:3.11-slim \
  --build-arg APT_MIRROR=mirrors.aliyun.com \
  --build-arg PIP_INDEX_URL=https://pypi.tuna.tsinghua.edu.cn/simple

# ② 修复 Docker 守护进程网络：检查 /etc/docker/daemon.json 的 registry-mirrors，
#    或为 docker 服务配置代理（systemd drop-in 设置 HTTP_PROXY/HTTPS_PROXY）后重启 docker

# ③ 离线传递基础镜像（在有网机器上）
docker pull python:3.11-slim && docker save python:3.11-slim -o python311-slim.tar
#    拷到目标机器后：docker load -i python311-slim.tar

# ④ 本地已有可用镜像时，可先尝试不重建启动（注意：新功能依赖重建镜像）
docker compose up -d
```

### 离线安装（Release 镜像）

内网 / 离线机器**无需构建**，直接安装随版本发布的镜像包：

```bash
# 1. 从仓库 Release 页下载对应版本镜像包，如 duckdb-engine-v1.1-linux-amd64.tar.gz
# 2. 导入镜像（包含 latest 标签，compose 直接可用，无需手工 tag）
docker load -i duckdb-engine-v1.1-linux-amd64.tar.gz

# 3. 获取代码并启动（不带 --build，直接用导入的镜像）
git clone <仓库地址>
cd Duckdb-ETL
cp .env.example .env
docker compose up -d
```

> - 代码是挂载进容器的，日常更新只需 `git pull`，**不需要**重新下载镜像；
>   只有 `Dockerfile` / `requirements.txt` 变更才需要安装新版本镜像
> - 镜像包内含 `duckdb-engine:<版本>` 与 `duckdb-engine:latest` 两个标签

### 发布新版本镜像（维护者）

```bash
# 在有 Docker 与网络的构建机上执行
export GITEA_TOKEN=<Gitea 访问令牌>
scripts/release.sh v1.1                    # 构建 → 打包 → 创建 Release 并上传镜像附件

# 可选：
scripts/release.sh v1.1 --no-upload        # 仅本地构建打包验证，不发 Release
scripts/release.sh v1.1 --no-build         # 跳过构建，用本地已有镜像打包
BUILD_ARGS="--build-arg APT_MIRROR=mirrors.aliyun.com" scripts/release.sh v1.1   # 受限网络构建
```

脚本自动解析 Gitea 远程地址创建 Release（tag = 版本号），镜像包挂为 Release 附件，
用户侧按上面「离线安装」步骤安装。

### 不用 Docker 手动运行

```bash
pip install -r requirements.txt
cp .env.example .env
uvicorn backend.main:app --host 0.0.0.0 --port 8111
```

> 完全复现线上依赖版本可改用 `pip install -r docs/baseline/requirements.lock.txt`。
>
> **DuckDB 扩展**：Docker 部署由 `./extensions` 挂载预置扩展（免联网）；手动运行时首次用到
> mysql/mssql/postgres/ducklake 会自动联网下载一次到 `~/.duckdb/extensions`，离线环境可将
> 仓库 `extensions/` 整目录拷贝到 `~/.duckdb/extensions`（目录含版本号，与 `duckdb==2.0.1` 对齐）。

## 调度接入（API 示例）

```bash
# 同步任务全部启用表（阻塞至执行完，返回逐表结果）
curl -X POST "http://<host>:8111/api/tasks/1/run?wait=true&pretty=true"

# 只同步指定表（按表分时调度）
curl -X POST "http://<host>:8111/api/tasks/1/run?wait=true&table_id=3"

# CCI 索引重组子任务（仅 SQL Server 目标库）
curl -X POST "http://<host>:8111/api/tasks/1/reorg?wait=true"

# 转换任务触发（DuckDB SQL Transform，wait 阻塞返回逐步骤结果）
curl -X POST "http://<host>:8111/api/transform/tasks/1/run?wait=true"

# 转换任务只读预览（LIMIT 样例，不写目标库）
curl -X POST "http://<host>:8111/api/transform/tasks/1/preview" -H 'Content-Type: application/json' -d '{"limit": 50}'
```

- 不带 `table_id` = 跑全部启用表（向后兼容）；`wait=true` 阻塞返回，适合调度平台
- 同一任务 10 分钟内只允许触发一次（防调度风暴），手动触发可带 `?force=true` 绕过冷却
- 任意接口支持 `?pretty=true` 格式化 JSON 输出

## 目录结构

```
├── backend/
│   ├── main.py            # FastAPI 接口 + 中间件
│   ├── engine.py          # 同步引擎（ATTACH / 抽取 / 写入 / 索引）
│   ├── transform_engine.py # 转换引擎（SQL Transform：输入注册 / 步骤执行 / 事务发布）
│   ├── transform_api.py   # 转换任务 REST API
│   ├── models.py          # SQLite 元数据模型（启动自动迁移）
│   ├── mssql_ddl.py       # SQL Server DDL 通道（索引 / 干净删表）
│   └── static/            # Web 控制台（单文件 Vue3 + Tailwind + CodeMirror，依赖本地化）
├── extensions/            # 预编译 DuckDB 扩展
├── data/                  # 运行元数据（meta.db，gitignore）
├── docker-compose.yaml
├── Dockerfile
└── requirements.txt
```

## 注意事项

- **SQL Server 2008**：连接配置需禁用 TLS（取消勾选「Encrypt 加密传输」，DSN 带 `Encrypt=false`）
- **备份文件**：选择「包含连接凭据」时备份 JSON 含明文密码，请妥善保管
- **运行日志**不随备份导出；恢复为整体覆盖操作，执行前界面会展示摘要并二次确认
