FROM python:3.11-slim

WORKDIR /app

# openssh-client：转换任务 Git 同步的 SSH 密钥通道（dulwich SubprocessSSHVendor 依赖 ssh 命令）
# postgresql-client：DuckLake 目录库备份（pg_dump，湖仓备份恢复功能）
RUN apt-get update && apt-get install -y --no-install-recommends openssh-client postgresql-client \
    && rm -rf /var/lib/apt/lists/*

COPY requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt

# 启动时开启 --reload，挂载代码后修改立即生效
CMD ["uvicorn", "backend.main:app", "--host", "0.0.0.0", "--port", "8111", "--reload"]