import json
import yaml
from backend.models import init_db, get_db

def import_yaml(yaml_path="config.yaml"):
    init_db()
    with open(yaml_path, "r", encoding="utf-8") as f:
        cfg = yaml.safe_load(f)

    db = get_db()
    cur = db.cursor()

    # 1. 导入源库连接
    src = cfg["source"]
    cur.execute(
        "SELECT id FROM connections WHERE role='source' AND dsn=?",
        (src["dsn"],),
    )
    row = cur.fetchone()
    if row:
        src_id = row["id"]
    else:
        cur.execute(
            "INSERT INTO connections (name, role, type, dsn, schema_name) VALUES (?, 'source', ?, ?, '')",
            (f"源库 ({src['type'].upper()})", src["type"], src["dsn"]),
        )
        src_id = cur.lastrowid

    # 2. 导入目标库连接
    target_ids = {}
    for name, t_cfg in cfg["targets"].items():
        cur.execute(
            "SELECT id FROM connections WHERE role='target' AND name=?",
            (f"目标库 ({name})",),
        )
        row = cur.fetchone()
        if row:
            target_ids[name] = row["id"]
        else:
            cur.execute(
                "INSERT INTO connections (name, role, type, dsn, schema_name) VALUES (?, 'target', ?, ?, ?)",
                (f"目标库 ({name})", t_cfg["type"], t_cfg["dsn"], t_cfg.get("schema", "")),
            )
            target_ids[name] = cur.lastrowid

    # 3. 按目标库分组创建任务，并导入表配置
    task_map = {}
    for tbl in cfg["tables"]:
        t_name = tbl["target"]
        if t_name not in task_map:
            task_title = f"MySQL -> {t_name.upper()} 同步任务"
            cur.execute("SELECT id FROM tasks WHERE name=?", (task_title,))
            row = cur.fetchone()
            if row:
                task_map[t_name] = row["id"]
            else:
                cur.execute(
                    "INSERT INTO tasks (name, source_id, target_id) VALUES (?, ?, ?)",
                    (task_title, src_id, target_ids[t_name]),
                )
                task_map[t_name] = cur.lastrowid

        task_id = task_map[t_name]
        cur.execute(
            "SELECT id FROM task_tables WHERE task_id=? AND src_table=? AND dst_table=?",
            (task_id, tbl["src_table"], tbl["dst_table"]),
        )
        if not cur.fetchone():
            cur.execute(
                """INSERT INTO task_tables
                   (task_id, src_table, dst_table, mode, pk_cols, cursor_col, lookback_minutes, columns, enabled)
                   VALUES (?, ?, ?, ?, ?, ?, ?, ?, 1)""",
                (
                    task_id,
                    tbl["src_table"],
                    tbl["dst_table"],
                    tbl.get("mode", "full"),
                    json.dumps(tbl.get("pk", [])),
                    tbl.get("cursor_col", ""),
                    tbl.get("lookback_minutes", 10),
                    json.dumps(tbl["columns"]),
                ),
            )

    db.commit()
    db.close()
    print("config.yaml 导入 SQLite (data/meta.db) 完成！")

if __name__ == "__main__":
    import_yaml()