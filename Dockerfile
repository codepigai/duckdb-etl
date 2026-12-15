# BASE_IMAGE 可替换为任意可达的 python:3.11-slim 镜像（受限网络环境构建用）
#   docker build --build-arg BASE_IMAGE=<registry>/python:3.11-slim .
ARG BASE_IMAGE=python:3.11-slim
FROM ${BASE_IMAGE}

WORKDIR /app

# 构建网络参数（默认留空走官方源；受限网络可 --build-arg 指定可达镜像源）
#   APT_MIRROR     如 mirrors.aliyun.com（替换 deb.debian.org）
#   PIP_INDEX_URL  如 https://pypi.tuna.tsinghua.edu.cn/simple
ARG APT_MIRROR=
ARG PIP_INDEX_URL=

# apt 源替换（可选）：新版本 Debian 用 deb822 的 debian.sources，旧版本用 sources.list
RUN if [ -n "$APT_MIRROR" ]; then \
      sed -i "s|deb.debian.org|${APT_MIRROR}|g" /etc/apt/sources.list.d/debian.sources 2>/dev/null || true; \
      sed -i "s|deb.debian.org|${APT_MIRROR}|g" /etc/apt/sources.list 2>/dev/null || true; \
    fi

# openssh-client：转换任务 Git 同步的 SSH 密钥通道（dulwich SubprocessSSHVendor 依赖 ssh 命令）
# postgresql-client：DuckLake 目录库备份（pg_dump，湖仓备份恢复功能）
RUN apt-get update && apt-get install -y --no-install-recommends openssh-client postgresql-client \
    && rm -rf /var/lib/apt/lists/*

COPY requirements.txt .
RUN if [ -n "$PIP_INDEX_URL" ]; then \
      pip install --no-cache-dir -i "$PIP_INDEX_URL" -r requirements.txt; \
    else \
      pip install --no-cache-dir -r requirements.txt; \
    fi

# 启动时开启 --reload，挂载代码后修改立即生效
CMD ["uvicorn", "backend.main:app", "--host", "0.0.0.0", "--port", "8111", "--reload"]
