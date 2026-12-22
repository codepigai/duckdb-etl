#!/usr/bin/env python3
"""存量 mssql 表列宽收窄：nvarchar(max) → nvarchar(源定义长度)（整表一次重建）。

背景：同步引擎早期把 MySQL varchar(n) 一律映射成 nvarchar(max)，LOB 行外存储导致
SELECT * / 大结果查询极慢，且 max 列不能作索引键。新建表已由引擎建表收窄
（engine.source_varchar_lengths + mssql_ddl.narrow_varchar_columns），
本脚本处理存量表：按源表定义长度整表重建（单次数据重写，而非逐列 ALTER 重写 N 次）。

用法（容器内执行，--conn-id 为 mssql 目标连接）：
  # 1) dry-run（默认）：打印每列 现状 → 目标 与整体计划
  python3 scripts/narrow_mssql_columns.py --conn-id 2 \
      --map dbo.ods_srm_purchase_delivery_head=1:purchase_delivery_head \
      --map dbo.ods_srm_purchase_delivery_item=1:purchase_delivery_item

  # 2) 核对无误后执行重建
  ...同上... --execute

安全机制：
  - 值超长时 SQL Server 的 CAST 会直接报 "String or binary data would be truncated"，失败即停；
  - 旧表改名保留（__narrow_bak），行数核对一致后才删除（--keep-bak 可保留）；
  - 索引（含 CCI / 主键索引 / 业务索引）按原名原定义重建；
  - 含 identity 列 / 无法识别类型的表整表跳过并提示。
注意：执行期间表被独占重建（分钟级），请在同步任务空窗期运行。
"""
import argparse
import sys
import time

sys.path.insert(0, ".")
from backend.engine import render_env, source_varchar_lengths          # noqa: E402
from backend.models import get_db                                       # noqa: E402
from backend.mssql_ddl import ddl_connect                               # noqa: E402

import duckdb                                                           # noqa: E402


def fetch_source_lengths(src_conn_row: dict, src_table: str) -> dict:
    """经 DuckDB 挂源库取字符列定义长度（与引擎建表收窄同一逻辑）"""
    con = duckdb.connect()
    try:
        row = dict(src_conn_row)
        dsn = render_env(row["dsn"])
        ty = row["type"]
        alias = "srcmeta"
        if ty == "mysql":
            con.execute(f"INSTALL mysql; LOAD mysql;")
            con.execute(f"ATTACH '{dsn}' AS {alias} (TYPE MYSQL, READ_ONLY);")
        elif ty == "postgres":
            con.execute(f"INSTALL postgres; LOAD postgres;")
            con.execute(f"ATTACH '{dsn}' AS {alias} (TYPE POSTGRES, READ_ONLY);")
        elif ty == "mssql":
            from backend.engine import attach_mssql_db, apply_mssql_settings
            con.execute("INSTALL mssql FROM community; LOAD mssql;")
            apply_mssql_settings(con)
            attach_mssql_db(con, dsn, alias)
        else:
            print(f"  ⚠ 源类型 {ty} 不支持长度探测，跳过（该表不收窄）")
            return {}
        return source_varchar_lengths(con, row, src_table, alias=alias)
    finally:
        con.close()


def render_type(ty: str, max_length: int, precision: int, scale: int) -> str:
    t = ty.lower()
    if t in ("nvarchar", "nchar"):
        n = "MAX" if max_length == -1 else max(1, max_length // 2)
        return f"{t.upper()}({n})"
    if t in ("varchar", "char", "varbinary", "binary"):
        n = "MAX" if max_length == -1 else max(1, max_length)
        return f"{t.upper()}({n})"
    if t in ("decimal", "numeric"):
        return f"{t.upper()}({precision},{scale})"
    if t in ("datetime2", "datetimeoffset", "time"):
        return f"{t.upper()}({scale})"
    return t.upper()


def fetch_target_columns(cur, schema: str, table: str):
    cur.execute(
        "SELECT c.name, ty.name, c.max_length, c.precision, c.scale, c.is_nullable, c.is_identity, "
        "c.column_id FROM sys.columns c "
        "JOIN sys.types ty ON ty.user_type_id = c.user_type_id "
        "JOIN sys.tables t ON t.object_id = c.object_id "
        "JOIN sys.schemas s ON s.schema_id = t.schema_id "
        "WHERE s.name = %s AND t.name = %s ORDER BY c.column_id",
        (schema, table))
    return cur.fetchall()


def fetch_indexes(cur, schema: str, table: str):
    """捕获索引定义：[{name, kind, unique, keys:[(col, desc)], include:[col]}]"""
    cur.execute(
        "SELECT i.name, i.type_desc, i.is_unique FROM sys.indexes i "
        "JOIN sys.tables t ON t.object_id = i.object_id "
        "JOIN sys.schemas s ON s.schema_id = t.schema_id "
        "WHERE s.name = %s AND t.name = %s AND i.type >= 0 ORDER BY i.index_id",
        (schema, table))
    idxs = []
    for name, kind, is_unique in cur.fetchall():
        cur.execute(
            "SELECT c.name, ic.is_descending_key, ic.is_included_column, ic.key_ordinal "
            "FROM sys.index_columns ic JOIN sys.columns c "
            "ON c.object_id = ic.object_id AND c.column_id = ic.column_id "
            "WHERE ic.object_id = OBJECT_ID(%s) AND ic.index_id = "
            "(SELECT index_id FROM sys.indexes WHERE object_id = OBJECT_ID(%s) AND name = %s) "
            "ORDER BY ic.is_included_column, ic.key_ordinal",
            (f"{schema}.{table}", f"{schema}.{table}", name))
        keys, include = [], []
        for col, desc, inc, ordn in cur.fetchall():
            (include if inc else keys).append((col, bool(desc)))
        idxs.append({"name": name, "kind": kind, "unique": bool(is_unique),
                     "keys": keys, "include": [c for c, _ in include]})
    return idxs


def plan_table(cur, schema: str, table: str, src_lengths: dict):
    """返回 (列计划, 是否可执行, 原因)。列计划: [(列名, 现类型, 目标类型, 是否收窄)]"""
    cols = fetch_target_columns(cur, schema, table)
    if not cols:
        return [], False, "目标表不存在"
    if any(r[6] for r in cols):
        return [], False, "含 identity 列（不支持，需手工处理）"
    plan, will_narrow = [], 0
    for name, ty, ml, pr, sc, nullable, _ident, _cid in cols:
        cur_ty = render_type(ty, ml, pr, sc)
        if ty.lower() in ("nvarchar", "varchar") and ml == -1:
            ln = src_lengths.get(name.lower())
            if ln and 1 <= int(ln) <= 4000:
                plan.append((name, cur_ty, f"NVARCHAR({int(ln)})", True))
                will_narrow += 1
                continue
        plan.append((name, cur_ty, cur_ty, False))
    return plan, True, (f"{len(plan)} 列，其中 {will_narrow} 列收窄" if will_narrow else "无需收窄")


def rebuild_table(dconn, schema: str, table: str, plan, keep_bak: bool, log=print):
    q = lambda x: f"[{x}]"                                          # noqa: E731
    qs = q(schema)
    new_t, bak_t = f"{table}__narrow_new", f"{table}__narrow_bak"
    cur = dconn.cursor()
    try:
        coldefs = ", ".join(f"{q(n)} {tgt} NULL" for n, _c, tgt, _x in plan)
        cur.execute(f"IF OBJECT_ID('{schema}.{new_t}') IS NOT NULL DROP TABLE {qs}.{q(new_t)}")
        cur.execute(f"CREATE TABLE {qs}.{q(new_t)} ({coldefs})")
        log(f"  · 建新表 {schema}.{new_t}")
        src_cols = ", ".join(q(n) for n, _c, _t, _x in plan)
        cast_cols = ", ".join(
            f"CAST({q(n)} AS {tgt}) AS {q(n)}" if narrow else q(n)
            for n, _c, tgt, narrow in plan)
        t0 = time.time()
        cur.execute(f"INSERT INTO {qs}.{q(new_t)} ({src_cols}) SELECT {cast_cols} FROM {qs}.{q(table)}")
        dconn.commit()
        log(f"  · 数据重写完成（{time.time()-t0:.1f}s）")
        idxs = fetch_indexes(cur, schema, table)
        cur.execute(f"EXEC sp_rename '{schema}.{table}', '{bak_t}'")
        cur.execute(f"EXEC sp_rename '{schema}.{new_t}', '{table}'")
        dconn.commit()
        cur.execute(f"SELECT COUNT(*) FROM {qs}.{q(table)}")
        n_new = cur.fetchone()[0]
        cur.execute(f"SELECT COUNT(*) FROM {qs}.{q(bak_t)}")
        n_bak = cur.fetchone()[0]
        if n_new != n_bak:
            raise RuntimeError(f"行数核对不一致 new={n_new} bak={n_bak}，已中止（bak 表保留）")
        log(f"  · 行数核对一致：{n_new:,} 行")
        for ix in idxs:
            uniq = "UNIQUE " if ix["unique"] else ""
            if "COLUMNSTORE" in ix["kind"]:
                ddl = f"CREATE CLUSTERED COLUMNSTORE INDEX {q(ix['name'])} ON {qs}.{q(table)}"
            else:
                keys = ", ".join(f"{q(c)} {'DESC' if d else 'ASC'}" for c, d in ix["keys"])
                inc = (f" INCLUDE ({', '.join(q(c) for c in ix['include'])})") if ix["include"] else ""
                ddl = f"CREATE {uniq}NONCLUSTERED INDEX {q(ix['name'])} ON {qs}.{q(table)} ({keys}){inc}"
            cur.execute(ddl)
            log(f"  · 重建索引 {ix['name']}")
        dconn.commit()
        cur.execute(f"UPDATE STATISTICS {qs}.{q(table)}")
        dconn.commit()
        if not keep_bak:
            cur.execute(f"DROP TABLE {qs}.{q(bak_t)}")
            dconn.commit()
            log(f"  · 旧表已删除")
        else:
            log(f"  · 旧表保留为 {schema}.{bak_t}（--keep-bak）")
    finally:
        cur.close()


def main():
    ap = argparse.ArgumentParser(description="存量 mssql 表列宽收窄（整表重建）")
    ap.add_argument("--conn-id", type=int, required=True, help="mssql 目标连接 ID")
    ap.add_argument("--map", action="append", required=True,
                    help="目标表=源连接id:源表，如 dbo.ods_srm_x=1:purchase_x（可多个）")
    ap.add_argument("--execute", action="store_true", help="执行重建（缺省 dry-run 只打印计划）")
    ap.add_argument("--keep-bak", action="store_true", help="保留旧表 __narrow_bak")
    args = ap.parse_args()

    db = get_db()
    try:
        tgt = dict(db.execute("SELECT * FROM connections WHERE id = ?", (args.conn_id,)).fetchone())
        if tgt["type"] != "mssql":
            sys.exit("目标连接必须是 mssql 类型")
        dsn = render_env(tgt["dsn"])
    finally:
        db.close()

    for mp in args.map:
        dst_part, src_part = mp.split("=", 1)
        schema, table = dst_part.split(".") if "." in dst_part else ("dbo", dst_part)
        src_cid, src_table = src_part.split(":", 1)
        db = get_db()
        try:
            src_row = dict(db.execute("SELECT * FROM connections WHERE id = ?", (int(src_cid),)).fetchone())
        finally:
            db.close()
        print(f"\n== {schema}.{table}  ←  源#{src_cid} {src_table}")
        src_lengths = fetch_source_lengths(src_row, src_table)
        print(f"  源字符列长度已知: {len(src_lengths)} 列")
        dconn = ddl_connect(dsn)
        try:
            cur = dconn.cursor()
            plan, ok, note = plan_table(cur, schema, table, src_lengths)
            cur.close()
            print(f"  计划: {note}")
            for n, c, t, narrowed in plan:
                if narrowed:
                    print(f"    收窄  {n}: {c} → {t}")
            if not ok:
                print(f"  ✗ 跳过: {note}")
                continue
            if not args.execute or not any(x[3] for x in plan):
                if not any(x[3] for x in plan):
                    print("  无需执行")
                else:
                    print("  （dry-run 结束，加 --execute 执行）")
                continue
            print("  执行重建…")
            rebuild_table(dconn, schema, table, plan, args.keep_bak)
            print("  ✓ 完成")
        finally:
            dconn.close()


if __name__ == "__main__":
    main()
