#!/usr/bin/env python3
"""生成发布基线（P0）：依赖锁、DuckDB 扩展校验和、版本组合记录。

用法（容器内执行，保证与运行环境一致）：
    docker exec -i duckdb-engine python3 scripts/gen_baseline.py

输出 docs/baseline/：
    BASELINE.md               版本组合与生成时间
    requirements.lock.txt     pip freeze 依赖锁（含传递依赖）
    extensions.sha256         extensions/ 目录逐文件 SHA256
"""
import hashlib
import os
import platform
import subprocess
import sys
from datetime import datetime

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
OUT = os.path.join(ROOT, "docs", "baseline")


def sha256_file(path: str) -> str:
    h = hashlib.sha256()
    with open(path, "rb") as f:
        for chunk in iter(lambda: f.read(1 << 20), b""):
            h.update(chunk)
    return h.hexdigest()


def main():
    os.makedirs(OUT, exist_ok=True)
    now = datetime.now().strftime("%Y-%m-%d %H:%M:%S")

    # 1. 应用版本（VERSION 文件为单一来源）
    try:
        with open(os.path.join(ROOT, "VERSION")) as f:
            app_version = f.read().strip()
    except Exception:
        app_version = "(无 VERSION 文件)"

    # 2. 运行时版本组合（在容器内执行时即为真实运行环境）
    try:
        import duckdb
        duckdb_version = duckdb.__version__
    except Exception:
        duckdb_version = "未安装"
    py_version = platform.python_version()

    # 3. 依赖锁（pip freeze，含传递依赖）
    try:
        freeze = subprocess.run([sys.executable, "-m", "pip", "freeze"],
                                capture_output=True, text=True, check=True).stdout
    except Exception as e:
        freeze = f"# pip freeze 失败: {e}\n"
    with open(os.path.join(OUT, "requirements.lock.txt"), "w") as f:
        f.write(f"# 生成时间 {now}（python {py_version}）\n")
        f.write(freeze)

    # 4. DuckDB 预编译扩展逐文件 SHA256（发布门禁：不明来源/校验和的构件不进 Release）
    ext_dir = os.path.join(ROOT, "extensions")
    lines = []
    if os.path.isdir(ext_dir):
        for dirpath, _, filenames in sorted(os.walk(ext_dir)):
            for fn in sorted(filenames):
                p = os.path.join(dirpath, fn)
                rel = os.path.relpath(p, ROOT)
                lines.append(f"{sha256_file(p)}  {rel}")
    with open(os.path.join(OUT, "extensions.sha256"), "w") as f:
        f.write("\n".join(lines) + ("\n" if lines else ""))

    # 5. BASELINE.md
    with open(os.path.join(OUT, "BASELINE.md"), "w") as f:
        f.write(f"""# 发布基线（Release Baseline）

生成时间：{now}（容器内 `python3 scripts/gen_baseline.py` 生成，随版本发布刷新）

| 项 | 值 |
|---|---|
| 应用版本（VERSION 文件） | {app_version} |
| DuckDB | {duckdb_version} |
| Python | {py_version} |
| 平台 | linux/amd64（x86 Docker Compose 部署为唯一支持平台） |
| 依赖锁 | `requirements.lock.txt`（pip freeze，含传递依赖） |
| 扩展校验和 | `extensions.sha256`（逐文件 SHA256，发布前逐项核对来源与许可） |

注意事项：
- 目录名（如 `extensions/v2.0.1/`）不证明运行版本，以本表实测值为准。
- 预编译扩展的许可证核查见 `docs/THIRD_PARTY_LICENSES.md`，未核实构件不进 Release/镜像。
- 依赖锁与校验和在依赖或扩展变更后须重新生成并复核。
""")

    print(f"基线已生成到 docs/baseline/：")
    print(f"  app={app_version} duckdb={duckdb_version} python={py_version}")
    print(f"  依赖 {len([l for l in freeze.splitlines() if l and not l.startswith('#')])} 条，"
          f"扩展文件 {len(lines)} 个")


if __name__ == "__main__":
    main()
