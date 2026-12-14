# 贡献指南（Contributing）

感谢关注 DuckDB Sync Engine！提交贡献前请阅读以下须知。

## 开发环境

```bash
# 1. 准备环境变量并启动（单容器，代码目录整体挂载）
cp .env.example .env
docker compose up -d

# 2. 修改代码即热重载（uvicorn --reload），无需重启容器
#    容器内进程为 root，data/meta.db、.env 归 root 所有：
#    宿主机 python 无法直接写 meta.db，清理测试数据请用
#    docker exec -i duckdb-engine python3 -c "..."
```

- 后端入口：`backend/main.py`（FastAPI）；核心引擎：`backend/engine.py`（同步）、
  `backend/transform_engine.py`（转换）
- 前端为单文件 Vue3 + Tailwind（`backend/static/index.html`，依赖本地化在
  `backend/static/vendor/`，无构建步骤）
- 项目上下文备忘见 `AGENTS.md`（新会话续接开发先读它）

## 测试方法

- **后端接口冒烟**：改代码 → 容器热重载 → `curl` 验证，如
  `curl -s localhost:8111/api/tasks?pretty=true`
- **真实同步验证**：`POST /api/tasks/1/run?wait=true&pretty=true`（增量同步，幂等 upsert）
- **前端改动**：浏览器实测任务列表 / 配置 / 连接管理 / 各弹窗（注意窄窗口与全屏差异）
- **测试残留清理**：临时任务 / 连接要清干净（`data/meta.db` 残留会污染界面），
  提交前 `git status` 确认无测试残留

## 提交信息规范

格式：`[前缀] 主题描述`，正文分模块写清改动点（中文）。前缀清单：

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

## PR 要求

1. **提交前评估 README**：新增功能（功能特性 / API / 界面变化）必须同步更新 `README.md`
   （必要时同步 `README.en.md`）；纯修复 / 重构 / 样式微调可不动
2. **变更说明**：PR 描述写清动机、改动点与验证方式（贴 `curl` 冒烟 / 浏览器实测结果）
3. **无残留**：不提交 `.env`、`data/meta.db`、测试任务 / 连接等敏感或临时内容；
   新增第三方依赖要更新 `requirements.txt` 并评估许可（见 `docs/THIRD_PARTY_LICENSES.md`，
   许可证不明的构件不进 Release / 镜像）
4. **版本纪律**：不自行升版、不自行打标签，仅在明确要求时升版
5. **提交与推送**：不要擅自 `git commit / push`，由维护者统一执行
