"""转换任务 SQL 资产的 Git 导出（对接内网 Gitea）。

dbt 式文件布局（单向导出：系统 -> Git），SQL 变更可在 Gitea 里看 diff / 评审：
    transforms/
      task_004_开票数据报表/
        task.json          # 任务配置（输入 / 输出 / 写入策略 / 资源）
      overview.md        # 任务文档（业务计算规则说明，markdown）
        01_step1.sql       # 每步骤一个 SQL 文件（头部注释：step_key / 名称 / 是否结果步骤）

凭据沿用 .env 模式：GIT_REPO_URL / GIT_TOKEN / GIT_USERNAME / GIT_BRANCH。
git 操作用 dulwich（纯 Python，免装 git）；导出失败不阻断主流程由调用方决定。
"""
import os
import re
import json
import shutil
from datetime import datetime
from dotenv import dotenv_values

EXPORT_ROOT = os.path.join("data", "git-export")
DEFAULT_BRANCH = "main"


def git_config() -> dict:
    """Git 同步配置以 .env 文件为准（直读文件，避免进程环境变量缓存导致
    修改/清空配置不生效——load_dotenv 的删除不会从 os.environ 移除）"""
    vals = dotenv_values(".env")
    pick = lambda k, d: (str(vals.get(k) or "").strip() or d)  # noqa: E731
    return {
        "repo_url": pick("GIT_REPO_URL", ""),
        "username": pick("GIT_USERNAME", "token"),
        "token": pick("GIT_TOKEN", ""),
        "branch": pick("GIT_BRANCH", DEFAULT_BRANCH),
        "ssh_key": pick("GIT_SSH_KEY", DEFAULT_SSH_KEY),
    }


DEFAULT_SSH_KEY = os.path.join("data", "git-ssh", "id_ed25519")
# SSH 客户端参数：密钥认证（BatchMode 禁交互）、首次连接自动接受主机指纹（内网 Gitea）
DEFAULT_SSH_COMMAND = "ssh -o StrictHostKeyChecking=accept-new -o BatchMode=yes"


def is_ssh_url(url: str) -> bool:
    return url.startswith("ssh://") or url.startswith("git@")


def ssh_public_key(cfg: dict | None = None) -> str:
    """本机 SSH 公钥（供用户复制到 Gitea 注册）"""
    key = (cfg or git_config()).get("ssh_key") or DEFAULT_SSH_KEY
    try:
        with open(key + ".pub", encoding="utf-8") as f:
            return f.read().strip()
    except OSError:
        return ""


def _install_ssh_vendor(cfg: dict):
    """把 dulwich 的 SSH 通道换成「指定私钥」的 SubprocessSSHVendor（需 openssh-client）"""
    import dulwich.client as dc
    key_path = cfg.get("ssh_key") or DEFAULT_SSH_KEY
    if not os.path.exists(key_path):
        raise ValueError(f"SSH 私钥不存在: {key_path}（系统管理页可查看公钥，私钥留存在 data/git-ssh/）")
    ssh_cmd = str(_env_pick("GIT_SSH_COMMAND") or DEFAULT_SSH_COMMAND)

    class _KeyedSSHVendor(dc.SubprocessSSHVendor):
        def run_command(self, host, command, username=None, port=None, password=None,
                        key_filename=None, ssh_command=None, protocol_version=None):
            return super().run_command(
                host, command, username=username, port=port, password=password,
                key_filename=(key_filename or key_path),
                ssh_command=(ssh_command or ssh_cmd), protocol_version=protocol_version)

    dc.get_ssh_vendor = _KeyedSSHVendor


def _env_pick(key: str) -> str:
    return str(dotenv_values(".env").get(key) or "").strip()


def _friendly_git_error(e: Exception, cfg: dict) -> str:
    """常见认证/连接错误翻译成可操作的提示"""
    msg = str(e)
    low = msg.lower()
    if "permission denied (publickey" in low or "permission denied, please try again" in low:
        tip = (
            "服务器拒绝了本机公钥。排查：\n"
            "① 核对 Gitea 里密钥指纹是否为 SHA256:7aS23gnKoO1/QHi5HZQhUeASDUGsQyhqP2NOrNVmvME（系统管理页可复制公钥）；\n"
            "② 若指纹一致：Gitea 用的是系统 SSH 透传（banner 为 OpenSSH 而非 Go），网页添加的密钥需写入 git 用户的 "
            "~/.ssh/authorized_keys 才生效——请管理员在服务器执行 `gitea admin auth-keys rewrite`（或检查 Gitea 的 "
            "SSH_START_SERVER / SSH_DOMAIN 配置）；\n"
            "③ 快速替代：改用 https 地址 + 访问令牌（Gitea → 设置 → 应用 → 生成令牌，勾选 repo 权限）")
        return f"{msg}\n{tip}"
    if "connection closed" in low and ("port 3000" in msg or ":3000" in cfg.get("repo_url", "")):
        return f"{msg}\n提示：3000 是 Gitea 网页端口，SSH 地址请用 ssh://git@主机[:22]/组织/仓库.git"
    if "repository not found" in low or "does not appear to be a git repository" in low:
        return f"{msg}\n提示：请确认仓库路径大小写与组织名正确，且仓库已在 Gitea 创建"
    return msg


def _slug(name: str) -> str:
    s = re.sub(r"[^\w\u4e00-\u9fa5-]+", "_", str(name)).strip("_")
    return (s or "task")[:40]


def task_dir_rel(cfg: dict) -> str:
    t = cfg["task"]
    return f"transforms/task_{int(t['id']):03d}_{_slug(t['name'])}"


def export_task_files(cfg: dict) -> str:
    """把任务配置写成 git 仓库文件布局（EXPORT_ROOT 下），返回任务目录相对路径。
    目录整体重建：不再存在的模型文件会被移除，git 侧能正确记录删除。

    布局（dbt 风格）：
      task.json      任务配置（输入/模型元信息/资源）
      overview.md    任务文档（业务计算规则说明，markdown）
      sources.yml    输入与字段人工说明（source.yml 式文档）
      models/NN_key.sql  每模型一个 SQL 文件"""
    task = cfg["task"]
    rel = task_dir_rel(cfg)
    out_dir = os.path.join(EXPORT_ROOT, rel)
    if os.path.isdir(out_dir):
        shutil.rmtree(out_dir)
    os.makedirs(os.path.join(out_dir, "models"))

    # task.json：配置全集（模型只留元信息，SQL 正文在 models/*.sql 便于 diff）
    meta = {
        "name": task["name"],
        "description": task.get("description") or "",
        "enabled": bool(task.get("enabled", 1)),
        "resources": task.get("resources") or {},
        "prerequisites": task.get("prerequisites") or [],   # 前置任务（执行前先按序跑）
        "sources": [
            {"alias": s["alias"], "datasource_id": s["datasource_id"], "source_ref": s["source_ref"],
             "is_query": bool(s["is_query"]), "read_mode": s["read_mode"],
             "columns": json.loads(s.get("columns") or "[]"),
             "filter_sql": s.get("filter_sql") or "",
             "filter_note": s.get("filter_note") or "",
             "decode_columns": json.loads(s.get("decode_columns") or "[]"),
             "upstream": ({"kind": s.get("upstream_kind"),
                           **json.loads(s.get("upstream_ref") or "{}")}
                          if s.get("upstream_kind") else None),
             "description": s.get("description") or ""}
            for s in cfg["sources"]
        ],
        "models": [
            {"seq": m["seq"], "model_key": m["model_key"], "name": m.get("name") or "",
             "description": m.get("description") or "",
             "datasource_id": m["datasource_id"], "schema_name": m.get("schema_name") or "",
             "table_name": m["table_name"], "write_mode": m["write_mode"],
             "key_columns": json.loads(m.get("key_columns") or "[]"),
             "allow_empty": bool(m.get("allow_empty", 0)),
             "with_audit": bool(m.get("with_audit", 1)),
             "extra_targets": [{"datasource_id": t["datasource_id"],
                                "schema_name": t.get("schema_name") or "",
                                "table_name": t["table_name"],
                                "write_mode": t.get("write_mode") or "OVERWRITE",
                                "key_columns": t.get("key_columns") or []}
                               for t in (m.get("extra_targets") if isinstance(m.get("extra_targets"), list)
                                         else json.loads(m.get("extra_targets") or "[]"))],
             "file": f"models/{m['seq']:02d}_{m['model_key']}.sql"}
            for m in cfg["models"]
        ],
    }
    with open(os.path.join(out_dir, "task.json"), "w", encoding="utf-8") as f:
        json.dump(meta, f, ensure_ascii=False, indent=2)

    # overview.md：任务文档（业务计算规则说明，类 dbt overview.md，随 Git 供业务侧阅读）
    doc = (task.get("doc_text") or "").strip()
    if not doc:
        doc = f"# {task['name']}\n\n> 任务文档未填写（在转换任务编辑器「基本信息 → 任务文档」中维护）\n"
    with open(os.path.join(out_dir, "overview.md"), "w", encoding="utf-8") as f:
        f.write(doc + "\n")

    # sources.yml：输入与字段人工说明（source.yml 式文档，供业务侧阅读）
    def yq(v: str) -> str:
        s = str(v or "")
        return '"' + s.replace("\\", "\\\\").replace('"', '\\"') + '"' if (s != s.strip() or any(c in s for c in ':#"\'\n')) else (s or '""')
    lines = [f"# {task['name']} — 数据输入与字段说明", ""]
    if task.get("description"):
        lines += [f"task_description: {yq(task['description'])}", ""]
    lines.append("sources:")
    for s in cfg["sources"]:
        descs = json.loads(s.get("column_descriptions") or "{}")
        cols = json.loads(s.get("columns") or "[]")
        lines.append(f"  - alias: {s['alias']}")
        lines.append(f"    source: {s['source_ref']}")
        lines.append(f"    mode: {s['read_mode']}{'（查询模式）' if s.get('is_query') else ''}")
        if s.get("upstream_kind"):
            uref = json.loads(s.get("upstream_ref") or "{}")
            lines.append(f"    upstream: {s['upstream_kind']} #{uref.get('task_id')}"
                         + (f" 表#{uref.get('table_id')}" if uref.get("table_id") else "")
                         + (f" 模型 {uref.get('model_key')}" if uref.get("model_key") else ""))
        if s.get("description"):
            lines.append(f"    description: {yq(s['description'])}")
        if s.get("filter_sql"):
            lines.append(f"    filter: {yq(s['filter_sql'])}")
            if s.get("filter_note"):
                lines.append(f"    filter_note: {yq(s['filter_note'])}")
        if cols:
            lines.append(f"    columns: [{', '.join(cols)}]")
        if descs:
            lines.append("    column_descriptions:")
            for c in list(cols) + [c for c in descs if c not in cols]:
                if c in descs:
                    lines.append(f"      {c}: {yq(descs[c])}")
        lines.append("")
    with open(os.path.join(out_dir, "sources.yml"), "w", encoding="utf-8") as f:
        f.write("\n".join(lines).rstrip() + "\n")

    # 每模型一个 .sql 文件（头部注释：模型说明 / 输出）
    for m in cfg["models"]:
        header = (
            f"-- model: {m['model_key']}{'（' + m['name'] + '）' if m.get('name') else ''}\n"
            f"-- task: {task['name']} (#{task['id']})\n"
            f"-- output: {m.get('schema_name') or '默认schema'}.{m['table_name']} [{m['write_mode']}]\n"
        )
        for t in (m.get("extra_targets") if isinstance(m.get("extra_targets"), list)
                  else json.loads(m.get("extra_targets") or "[]")):
            header += (f"-- output(extra): {t.get('schema_name') or '默认schema'}.{t['table_name']} "
                       f"[{t.get('write_mode') or 'OVERWRITE'}]\n")
        if m.get("description"):
            header += f"-- description: {m['description']}\n"
        header += "-- 引用上游模型：FROM model_key（模型结果内存复用）\n\n"
        path = os.path.join(out_dir, "models", f"{m['seq']:02d}_{m['model_key']}.sql")
        with open(path, "w", encoding="utf-8") as f:
            f.write(header + (m["sql_text"] or "").rstrip() + "\n")
    return rel


def _list_files(base: str) -> set:
    out = set()
    for root, _dirs, files in os.walk(base):
        for fn in files:
            out.add(os.path.relpath(os.path.join(root, fn), EXPORT_ROOT))
    return out


def sync_tasks_to_git(cfgs: list, message: str = "", author: str = "") -> dict:
    """导出任务配置到 git 仓库并 commit + push。
    cfgs: load_task_config 结构的列表（单任务同步传一个元素）。
    返回 {committed: n, files: [...], commit: sha, pushed: bool, note: str}"""
    cfg = git_config()
    if not cfg["repo_url"]:
        raise ValueError("未配置 GIT_REPO_URL：请到「系统管理 → Git 同步」配置仓库地址与令牌")
    try:
        from dulwich import porcelain
        from dulwich.repo import Repo
    except ImportError:
        raise ValueError("缺少 dulwich 依赖（pip install dulwich），请重建容器或在容器内安装")

    # 认证方式：ssh:// 或 git@ 地址走密钥（本机私钥，公钥注册到 Gitea），https 走令牌
    is_ssh = is_ssh_url(cfg["repo_url"])
    if is_ssh:
        _install_ssh_vendor(cfg)
        auth: dict = {}
    else:
        auth = {"username": cfg["username"], "password": cfg["token"]}

    # 工作副本：无则克隆，有则直接使用（单向导出、单一写入方，冲突时推送前重试拉取）
    if not os.path.isdir(os.path.join(EXPORT_ROOT, ".git")):
        if os.path.isdir(EXPORT_ROOT):
            shutil.rmtree(EXPORT_ROOT)     # 清掉克隆失败留下的残缺目录
        os.makedirs(os.path.dirname(EXPORT_ROOT) or ".", exist_ok=True)
        try:
            porcelain.clone(cfg["repo_url"], EXPORT_ROOT, **auth)
        except Exception as e:
            shutil.rmtree(EXPORT_ROOT, ignore_errors=True)
            raise ValueError(f"克隆仓库失败（{cfg['repo_url']}）: {_friendly_git_error(e, cfg)}")
    repo = Repo(EXPORT_ROOT)

    before = _list_files(os.path.join(EXPORT_ROOT, "transforms")) if os.path.isdir(
        os.path.join(EXPORT_ROOT, "transforms")) else set()
    rels = [export_task_files(c) for c in cfgs]
    after = _list_files(os.path.join(EXPORT_ROOT, "transforms"))
    removed = before - after

    paths = [r.encode() if isinstance(r, str) else r for r in rels]
    if removed:
        for r in sorted(removed):
            porcelain.remove(repo, paths=[r.encode()])
    for rel in rels:
        porcelain.add(repo, paths=[rel.encode()])

    # 工作分支归位：空远端克隆后本地 HEAD 落在 master（unborn），提交会建在 master 上；
    # 推送按配置分支（如 main），必须先把 HEAD 指向 refs/heads/{branch}，提交才落在正确分支
    branch_ref = f"refs/heads/{cfg['branch']}".encode()
    try:
        repo.refs.set_symbolic_ref(b"HEAD", branch_ref)
    except Exception:
        pass

    ts = datetime.now().strftime("%Y-%m-%d %H:%M:%S")
    names = "、".join(f"#{c['task']['id']} {c['task']['name']}" for c in cfgs)
    msg = message.strip() or f"transform: 更新 {names}"
    who = author.strip() or "duckdb-engine"
    commit = porcelain.commit(
        repo,
        message=msg.encode(),
        author=f"{who} <{who}@duckdb-engine>".encode(),
        committer=f"{who} <{who}@duckdb-engine>".encode(),
    )
    # 防御：历史导出目录里提交可能落在 master，把分支指针归位到本次提交（单一写入方，本地为准）
    try:
        if (branch_ref not in repo.refs) or (repo.refs[branch_ref] != commit):
            repo.refs[branch_ref] = commit
    except Exception:
        pass

    pushed, note = False, ""
    try:
        porcelain.push(repo, cfg["repo_url"], refspecs=[branch_ref], **auth)
        pushed = True
    except Exception as e1:
        try:
            porcelain.pull(repo, remote_location=cfg["repo_url"], **auth)
        except Exception:
            pass  # 远端为空/不可拉取时忽略拉取失败，直接重试推送
        try:
            porcelain.push(repo, cfg["repo_url"], refspecs=[branch_ref], **auth)
            pushed = True
            note = "首次推送被拒，拉取远端后重试成功"
        except Exception as e2:
            note = (f"commit 成功但 push 失败: {_friendly_git_error(e2, cfg)}"
                    f"（首次推送错误: {e1}；本地 {EXPORT_ROOT} 保留，可排查后重试）")
            raise ValueError(note) from e2

    return {
        "committed": len(cfgs),
        "files": rels,
        "commit": commit.decode() if isinstance(commit, bytes) else str(commit),
        "pushed": pushed,
        "note": note or f"已推送到 {cfg['branch']}",
    }
