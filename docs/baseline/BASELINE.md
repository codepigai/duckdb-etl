# 发布基线（Release Baseline）

生成时间：2026-12-14 14:23:39（容器内 `python3 scripts/gen_baseline.py` 生成，随版本发布刷新）

| 项 | 值 |
|---|---|
| 应用版本（VERSION 文件） | 1.0 |
| DuckDB | 2.0.1 |
| Python | 3.11.18 |
| 平台 | linux/amd64（x86 Docker Compose 部署为唯一支持平台） |
| 依赖锁 | `requirements.lock.txt`（pip freeze，含传递依赖） |
| 扩展校验和 | `extensions.sha256`（逐文件 SHA256，发布前逐项核对来源与许可） |

注意事项：
- 目录名（如 `extensions/v2.0.1/`）不证明运行版本，以本表实测值为准。
- 预编译扩展的许可证核查见 `docs/THIRD_PARTY_LICENSES.md`，未核实构件不进 Release/镜像。
- 依赖锁与校验和在依赖或扩展变更后须重新生成并复核。
