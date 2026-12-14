# 第三方组件许可审计表（Third-Party License Audit）

> **声明**：项目自身 `LICENSE` 待作者确认后添加；本文件仅为第三方组件许可的**事实收集与待核清单**，
> 不代表项目已做出最终许可决定，也不构成法律意见。
>
> **审计原则**：所有许可结论均取自可查证的证据（Python 包元数据 `License-Expression` / `License` /
> `Classifier` 字段、静态文件内嵌声明、扩展 `.info` 元数据）。**查不到确凿证据一律记「未核实（发布前须确认）」，
> 不做任何推定**。
>
> 审计日期：2026-12-14 ｜ 审计环境：运行中容器 `duckdb-engine`（`pip list` / `pip show`）+
> 仓库内 `extensions/`、`backend/static/vendor/` 目录实物 + `Dockerfile` / `docker-compose.yaml` / `requirements.txt`。

---

## 1. Python 运行时依赖（PyPI，容器内实测）

来源统一为 PyPI；分发渠道统一为「PyPI wheel → Docker 镜像」。
「直/间」= 直接依赖（`requirements.txt` 明列）或间接依赖（传递引入）。

| 组件 | 版本 | 来源 | 许可 | 直/间 | 分发渠道 | 备注 |
|---|---|---|---|---|---|---|
| fastapi | 0.165.0 | PyPI | MIT | 直接 | PyPI wheel | 元数据 License-Expression |
| uvicorn | 0.55.0 | PyPI | BSD-3-Clause | 直接 | PyPI wheel | 元数据 License-Expression |
| duckdb | 2.0.1 | PyPI | MIT | 直接 | PyPI wheel | 元数据 Classifier「MIT License」（无 License-Expression） |
| python-dotenv | 1.2.4 | PyPI | BSD-3-Clause | 直接 | PyPI wheel | 元数据 License 字段 |
| pymssql | 2.4.6 | PyPI | LGPL-2.1（元数据载 GNU LGPL v2.1 全文；精确 SPDX 标识待发布前确认） | 直接 | PyPI wheel | **LGPL 义务待评估**（链接/衍生分发义务）；wheel 内可能捆绑 FreeTDS 等原生库，见 §5 |
| numpy | 2.4.6 | PyPI | BSD-3-Clause AND 0BSD AND MIT AND Zlib AND CC0-1.0 | 直接 | PyPI wheel | 元数据 License-Expression（多许可组合，含捆绑组件） |
| dulwich | 1.2.22 | PyPI | Apache-2.0 OR GPL-2.0-or-later | 直接 | PyPI wheel | 元数据 License-Expression（双许可，可选 Apache） |
| openpyxl | 3.1.5 | PyPI | MIT | 直接 | PyPI wheel | 元数据 License 字段 |
| python-multipart | 0.0.34 | PyPI | Apache-2.0 | 直接 | PyPI wheel | 元数据 License-Expression |
| starlette | 1.10.0 | PyPI | BSD-3-Clause | 间接 | PyPI wheel | fastapi 依赖 |
| pydantic | 2.14.4 | PyPI | MIT | 间接 | PyPI wheel | fastapi 依赖 |
| pydantic_core | 2.50.5 | PyPI | MIT | 间接 | PyPI wheel | pydantic 依赖 |
| annotated-types | 0.8.0 | PyPI | MIT | 间接 | PyPI wheel | pydantic 依赖 |
| annotated-doc | 0.0.7 | PyPI | MIT | 间接 | PyPI wheel | fastapi 依赖 |
| typing-inspection | 0.4.5 | PyPI | MIT | 间接 | PyPI wheel | pydantic 依赖 |
| typing_extensions | 4.16.0 | PyPI | PSF-2.0 | 间接 | PyPI wheel | 多包共用 |
| anyio | 4.16.0 | PyPI | MIT | 间接 | PyPI wheel | starlette 依赖 |
| h11 | 0.16.0 | PyPI | MIT | 间接 | PyPI wheel | uvicorn 依赖 |
| click | 8.5.1 | PyPI | BSD-3-Clause | 间接 | PyPI wheel | uvicorn 依赖 |
| httptools | 0.9.0 | PyPI | MIT | 间接 | PyPI wheel | uvicorn[standard] 依赖 |
| uvloop | 0.23.0 | PyPI | MIT / Apache-2.0（Classifier 双声明，无 License-Expression；SPDX 表达式待确认） | 间接 | PyPI wheel | uvicorn[standard] 依赖 |
| watchfiles | 1.3.0 | PyPI | MIT | 间接 | PyPI wheel | uvicorn[standard] 依赖（--reload） |
| websockets | 17.4 | PyPI | BSD-3-Clause | 间接 | PyPI wheel | uvicorn[standard] 依赖 |
| idna | 3.20 | PyPI | BSD-3-Clause | 间接 | PyPI wheel | 传递依赖 |
| urllib3 | 2.8.0 | PyPI | MIT | 间接 | PyPI wheel | dulwich HTTP 通道 |
| et_xmlfile | 2.0.0 | PyPI | MIT | 间接 | PyPI wheel | openpyxl 依赖 |
| greenlet | 3.5.6 | PyPI | MIT AND PSF-2.0 | 间接 | PyPI wheel | 传递依赖 |
| opentelemetry-api | 1.45.2 | PyPI | Apache-2.0 | 间接 | PyPI wheel | fastapi 可观测依赖 |
| packaging | 26.4 | PyPI | Apache-2.0 OR BSD-2-Clause | 间接 | PyPI wheel | 传递依赖 |
| pip | 24.0 | PyPI | MIT | 工具链 | PyPI wheel | 容器内包管理器 |
| setuptools | 79.0.1 | PyPI | **未核实（发布前须确认）** | 工具链 | PyPI wheel | 元数据无 License 表达式 / Classifier，须查 sdist/wheel 内 LICENSE 文件 |
| wheel | 0.46.3 | PyPI | MIT | 工具链 | PyPI wheel | 元数据 License-Expression |

**容器内额外安装（不在 `requirements.txt`，不随 Dockerfile 构建复现，属开发/工具用途）**：

| 组件 | 版本 | 来源 | 许可 | 直/间 | 分发渠道 | 备注 |
|---|---|---|---|---|---|---|
| playwright | 1.65.3 | PyPI | Apache-2.0 | 开发工具 | PyPI wheel | 疑用于界面截图/实测（AGENTS.md 提及无头浏览器截图），随附下载的浏览器二进制另有许可，见 §5 |
| pillow | 13.0.0 | PyPI | MIT-CMU | 开发工具 | PyPI wheel | 图像处理（截图链路） |

> 说明：以上版本为 2026-12-14 容器内实测 `pip list` 快照；`requirements.txt` 采用 `>=` 下限约束，
> 重建镜像时实际解析版本可能漂移，发布时应以锁文件（待补）或镜像内实测为准。

## 2. 前端本地化静态资源（`backend/static/vendor/`，随仓库分发）

分发渠道统一为「随仓库源码/镜像静态文件分发」；「直/间」均为直接（手工 vendored）。

| 组件 | 版本 | 来源 | 许可 | 直/间 | 分发渠道 | 备注 |
|---|---|---|---|---|---|---|
| Vue 3（vue.global.prod.js） | 3.5.46 | Vue 官方发行构建 | MIT | 直接 | 随仓库静态文件 | 文件头自带声明：`vue v3.5.46 … @license MIT` |
| Tailwind CSS 浏览器构建（tailwind.js） | 3.4.17 | Tailwind CSS（浏览器/Play 构建） | MIT | 直接 | 随仓库静态文件 | 文件内嵌横幅注释：`! tailwindcss v3.4.17 | MIT License | https://tailwindcss.com` |
| CodeMirror 5（codemirror.min.js/.css、sql.min.js、comment / matchbrackets / closebrackets / show-hint、material-darker 主题、show-hint.min.css） | 5.65.16 | jsDelivr 对 `npm/codemirror@5.65.16` 的 minify 构建（文件头可见源路径） | **未核实（发布前须确认）** | 直接 | 随仓库静态文件 | 压缩产物内**无许可声明**（仅 jsDelivr minify 横幅）；上游仓库许可须按 npm 包 LICENSE 核实后回填，不得凭印象填写 |
| sql-formatter（sql-formatter.min.js） | **未核实** | 未核实（压缩产物无版本/来源横幅） | **未核实（发布前须确认）** | 直接 | 随仓库静态文件 | 版本与许可均无证据，须按取得来源核实 |
| SheetJS xlsx（xlsx.full.min.js） | **未核实** | SheetJS（文件头：`xlsx.js (C) 2013-present SheetJS -- http://sheetjs.com`） | **未核实（发布前须确认）** | 直接 | 随仓库静态文件 | 文件头仅版权声明，无许可声明、无 xlsx 版本号（文件内 `cptable 1.15.0` 为代码页子组件版本，非主版本） |
| force-graph（force-graph.min.js） | 1.47.0 | github.com/vasturiano/force-graph（文件头注释含地址） | **未核实（发布前须确认）** | 直接 | 随仓库静态文件 | 文件头含版本与仓库地址，无许可声明；须按上游仓库 LICENSE 核实 |

## 3. DuckDB 预编译扩展（`extensions/v2.0.1/linux_amd64/`，随仓库分发）

> **详见 §4 专项说明：不得沿用 DuckDB 主体（MIT）许可推定各扩展许可。**

| 组件 | 版本 | 来源（`.info` 元数据实测） | 许可 | 直/间 | 分发渠道 | SHA-256（`sha256sum` 实测） |
|---|---|---|---|---|---|---|
| icu | v2.0.1 | http://extensions.duckdb.org（core 通道） | **未核实（发布前须确认）** | 直接 | 随仓库预编译二进制 | `8cbc52e96677837aa91d014e4a5dd8de216ca374a3ac41c88c044b800ee6adf3` |
| mysql_scanner | v2.0.1（渠道构建） | http://extensions.duckdb.org（core 通道） | **未核实（发布前须确认）** | 直接 | 随仓库预编译二进制 | `30db5c168dfdce3094ea11a3c44c876dc19dc85dea0d9c00e21e06b67ad85d32` |
| postgres_scanner | v2.0.1（渠道构建） | http://extensions.duckdb.org（core 通道） | **未核实（发布前须确认）** | 直接 | 随仓库预编译二进制 | `fc02378900c0a1bafcc6c4d4cf4ab59f0b7dcbe4c87022792dc8cde97a5256bf` |
| ducklake | v2.0.1（渠道构建） | http://extensions.duckdb.org（core 通道） | **未核实（发布前须确认）** | 直接 | 随仓库预编译二进制 | `7a406c72e7783a1b862f7536b5553df978453bd5e2215274e0044ffcc2ca988d` |
| mssql | v0.3.0 | http://community-extensions.duckdb.org（**community 通道**） | **未核实（发布前须确认，重点）** | 直接 | 随仓库预编译二进制 | `c07b3b12782c7302aa0b8ef46c327b7f44ad1aabf6725216e66e26b5ad73b9a1` |

附 `.info` 元数据文件（记录下载源 URL 与构建标识，供溯源）：

| 文件 | SHA-256 |
|---|---|
| icu.duckdb_extension.info | `902028c2b76a53c5000c2bf0104e3edc236b40daad2a782b06eab3819fad8663` |
| mysql_scanner.duckdb_extension.info | `406269650f9dc13cf0e73efdf082335584765241f0852d6ee6a9f793bc9dc62a` |
| postgres_scanner.duckdb_extension.info | `c90cdbcfd29bb47efde424af230d7a47fa6a49e82893fcb6a7446a62eabe4957` |
| ducklake.duckdb_extension.info | `b09c4815c63daec5d748104512f6f789e7b414c8156e2e12400b851a842d4362` |
| mssql.duckdb_extension.info | `3b2b61abcd00da19637273b227d29303b67b82c3e9f30aea8ff2a81e80c14506` |

> 备注：core 通道四个扩展的 `.info` 中 `sha256:a319de1f…9a3a35e5ff97a69dc12` 为渠道侧签名/平台标识
> （多个扩展共用同一值），与上表文件内容哈希不同，二者并存供交叉溯源。

## 4. DuckDB 扩展许可专项说明（重要）

- **预编译二进制无随附许可文本**：`extensions/` 目录内仅有 `.duckdb_extension` 二进制与 `.info`
  元数据（下载源 URL / 构建标识 / 渠道标记），**不含 LICENSE 文件**，因此本表全部记为「未核实」。
- **不得沿用 DuckDB 主体许可推定**：DuckDB 主库为 MIT，但扩展是独立构建、独立发布的构件，
  可能包含各自的第三方代码与许可条件（例如 ICU 类扩展常含 ICU 数据/代码，另有独立许可条款）。
  **每个扩展（含 core 通道的 icu / mysql_scanner / postgres_scanner / ducklake）都必须逐一回到
  其源码仓库与发布制品核实许可**，核实前一律视为许可不明。
- **mssql 社区扩展单独把关**：`mssql` 来自 community-extensions 仓库（`.info` 中 `community` 标记，
  扩展版本 v0.3.0），其维护者、许可与所链接的客户端库（如 FreeTDS 类实现）与 DuckDB 官方 core
  通道无关，**必须单独取得许可结论**，且注意其二进制内可能静态链接其他许可的代码。
- **发布门禁原则**：**许可证不明的构件不进 Release / 镜像**。任一构件维持「未核实」状态时，
  只能以源码内开发用途形式存在，不得随发布制品分发；如需发布，先补许可证据
  （上游 LICENSE / NOTICE / 许可声明存档），或替换为许可明确的替代件。

## 5. 基础镜像与系统级组件

| 组件 | 版本 | 来源 | 许可 | 直/间 | 分发渠道 | 备注 |
|---|---|---|---|---|---|---|
| python:3.11-slim 基础镜像 | 3.11-slim（**digest 未固定**） | Docker Hub 官方 `python` 镜像 | **需按 digest 核查（发布前须确认）** | 直接 | Docker 基础镜像 | `Dockerfile` 为 `FROM python:3.11-slim` 浮动标签；发布前须固定 digest 并按镜像 SBOM/许可清单核查（镜像内含 Debian 系统库、CPython 等多组件，各随其许可） |
| openssh-client | Debian 仓库版本（随镜像 apt 安装） | Debian 官方源（`apt-get install openssh-client`） | **未核实（发布前须确认）** | 直接 | Docker 镜像层 | Dockerfile 为 Git SSH 通道安装；属镜像内系统包，须按镜像许可清单一并核查 |
| FreeTDS 等 pymssql 关联原生库 | **未核实** | 随 pymssql wheel / 镜像系统库 | **未核实（发布前须确认）** | 间接 | PyPI wheel / 镜像层 | pymssql 为 C 扩展，wheel 是否捆绑或动态链接 FreeTDS 及其许可义务须解包核实 |
| Playwright 浏览器二进制 | 随 playwright 1.65.3 下载 | Playwright 官方 CDN | **未核实（发布前须确认）** | 开发工具 | 仅开发容器（不随 Dockerfile 构建） | Chromium 等浏览器含大量第三方组件；仅开发用途，不得随发布镜像分发 |

## 6. 「未核实」项清单（发布前须逐项确认）

共 **13** 项：

1. setuptools 79.0.1 —— pip 元数据无任何许可声明
2. python:3.11-slim 基础镜像 —— digest 未固定，镜像整体许可清单未核
3. openssh-client（Debian 系统包，镜像内）
4. DuckDB 扩展 icu —— 预编译二进制无许可文本，待核
5. DuckDB 扩展 mysql_scanner —— 同上
6. DuckDB 扩展 postgres_scanner —— 同上
7. DuckDB 扩展 ducklake —— 同上
8. DuckDB 社区扩展 mssql v0.3.0 —— 同上且须单独把关（community 仓库）
9. CodeMirror 5.65.16 全套本地化文件 —— minify 产物无许可声明
10. sql-formatter.min.js —— 版本与许可均无证据
11. SheetJS xlsx.full.min.js —— 仅版权声明，无许可声明
12. force-graph.min.js 1.47.0 —— 无许可声明
13. pymssql 关联原生库（FreeTDS 等）及 Playwright 浏览器二进制 —— 随附第三方构件未逐件核查

> 处置要求：以上任一项在取得可存档的许可证据前，**不得进入 Release / 发布镜像**；
> 核实后回填本表「许可」列（写明 SPDX 标识与证据出处），并将本节计数同步更新。

---

*本文件随依赖变更同步维护；证据获取方式：`pip show <pkg>` / 包元数据 Classifier、静态文件头注释、
`extensions/**/*.info` 元数据、`sha256sum` 校验和。*
