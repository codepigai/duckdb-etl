#!/usr/bin/env bash
# 发布脚本：构建镜像并随 Gitea Release 附件发布（离线安装用）
#
# 用法（在有 Docker 与网络的构建机上执行）：
#   scripts/release.sh v1.1                  # 构建 → 打 tag → save tar.gz → 创建 Release 并上传附件
#   scripts/release.sh v1.1 --no-upload      # 只构建与打包，不创建 Release（本地验证用）
#   scripts/release.sh v1.1 --no-build       # 跳过构建，用本地已有镜像打包
#
# 环境变量：
#   GITEA_TOKEN   Gitea 访问令牌（上传 Release 附件必需，--no-upload 时可省）
#   GITEA_REMOTE  仓库远程名（默认 Duckdb-ETL）
#   BUILD_ARGS    附加 docker compose build 参数（如受限网络的换源 --build-arg，原样透传）
#
# 用户侧安装（Release 附件）：
#   docker load -i duckdb-engine-<版本>-linux-amd64.tar.gz
#   git clone/pull 代码 → cp .env.example .env → docker compose up -d
set -euo pipefail

VERSION="${1:-}"
REMOTE_NAME="${GITEA_REMOTE:-Duckdb-ETL}"
NO_UPLOAD=0
NO_BUILD=0
shift || true
for arg in "$@"; do
  case "$arg" in
    --no-upload) NO_UPLOAD=1 ;;
    --no-build)  NO_BUILD=1 ;;
    *) echo "未知参数: $arg" >&2; exit 2 ;;
  esac
done

if [[ ! "$VERSION" =~ ^v[0-9]+\.[0-9]+(\.[0-9]+)?$ ]]; then
  echo "用法: scripts/release.sh v1.1 [--no-upload|--no-build]（版本号须形如 v1.1 / v1.1.0）" >&2
  exit 2
fi

cd "$(dirname "$0")/.."

IMAGE="duckdb-engine"
TARBALL="${IMAGE}-${VERSION}-linux-amd64.tar.gz"

# ---- 解析 Gitea 远程地址 → API base / owner / repo ----
REMOTE_URL="$(git remote get-url "$REMOTE_NAME")"
REMOTE_URL="${REMOTE_URL%.git}"   # 剥 .git 后缀（sed 非贪婪在 POSIX ERE 不生效，显式剥）
# 形如 http://192.168.152.171:3000/BigData/Duckdb-ETL
BASE_URL="$(sed -E 's#(https?://[^/]+).*#\1#' <<<"$REMOTE_URL")"
OWNER_REPO="$(sed -E 's#.*/([^/]+)/([^/]+)$#\1/\2#' <<<"$REMOTE_URL")"
OWNER="${OWNER_REPO%%/*}"
REPO="${OWNER_REPO##*/}"

echo "==> 版本: $VERSION   镜像: $IMAGE:$VERSION + :latest"
echo "==> 发布目标: $BASE_URL/$OWNER/$REPO (Release 附件)"

# ---- 1. 构建镜像 ----
if [[ "$NO_BUILD" -eq 0 ]]; then
  echo "==> 构建镜像（BUILD_ARGS 可透传换源参数）..."
  # shellcheck disable=SC2086
  docker compose build ${BUILD_ARGS:-}
fi

# ---- 2. 打 tag（compose 已固定 image: duckdb-engine；兜底兼容旧构建产物 <项目>-duckdb-engine）----
echo "==> 打标签 $IMAGE:$VERSION / $IMAGE:latest"
if ! docker image inspect "$IMAGE:latest" >/dev/null 2>&1; then
  docker tag "duckdb-engine-duckdb-engine:latest" "$IMAGE:latest" 2>/dev/null || {
    echo "找不到镜像 $IMAGE:latest，请先构建（去掉 --no-build）" >&2; exit 1; }
fi
docker tag "$IMAGE:latest" "$IMAGE:$VERSION"

# ---- 3. 打包（两个 tag 一起 save，load 后 compose 直接可用，无需手工 tag）----
echo "==> 导出 $TARBALL ..."
docker save "$IMAGE:$VERSION" "$IMAGE:latest" | gzip > "$TARBALL"
ls -lh "$TARBALL"

if [[ "$NO_UPLOAD" -eq 1 ]]; then
  echo "==> --no-upload：跳过 Release 创建。本地产物：$TARBALL"
  exit 0
fi

# ---- 4. 创建 Release 并上传附件 ----
: "${GITEA_TOKEN:?需要环境变量 GITEA_TOKEN（Gitea 访问令牌）}"

echo "==> 创建 Release $VERSION ..."
# Gitea 认证：令牌按 Basic 认证（令牌作用户名、密码留空）——部分作用域令牌不认 Authorization: token 头
RELEASE_JSON=$(curl -sSf -u "$GITEA_TOKEN:" \
  -H "Content-Type: application/json" \
  -d "{\"tag_name\":\"$VERSION\",\"name\":\"$VERSION\",\"body\":\"DuckDB ETL $VERSION 镜像发布\\n\\n安装：docker load -i $TARBALL 后 git pull 代码、docker compose up -d\"}" \
  "$BASE_URL/api/v1/repos/$OWNER/$REPO/releases")

RELEASE_ID=$(python3 -c "import json,sys; print(json.load(sys.stdin)['id'])" <<<"$RELEASE_JSON")

echo "==> 上传附件 $TARBALL (release id=$RELEASE_ID) ..."
# 附件字段名兼容：新版 Gitea 用 file，旧版用 attachment，前者失败回退后者
if ! curl -sSf -u "$GITEA_TOKEN:" \
  -F "file=@$TARBALL" \
  "$BASE_URL/api/v1/repos/$OWNER/$REPO/releases/$RELEASE_ID/assets?name=$TARBALL" >/dev/null; then
  echo "==> file 字段上传失败，回退 attachment 字段（旧版 Gitea）..."
  curl -sSf -u "$GITEA_TOKEN:" \
    -F "attachment=@$TARBALL" \
    "$BASE_URL/api/v1/repos/$OWNER/$REPO/releases/$RELEASE_ID/assets?name=$TARBALL" >/dev/null
fi

echo "==> 完成：$BASE_URL/$OWNER/$REPO/releases/tag/$VERSION"
echo "    用户侧安装：docker load -i $TARBALL && git pull && docker compose up -d"
