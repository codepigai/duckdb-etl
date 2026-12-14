#!/usr/bin/env python3
"""公共 Data Diff 自测（P1 验收样本回归）。

用法：
    docker exec -i duckdb-engine python3 scripts/run_diff_selftest.py

覆盖（对应需求验收清单）：
    1. basic   增/删/改/相同 四类计数人工可核对
    2. types   NULL≠空串、浮点容差、时间精度、Unicode NFC 开关
    3. bad_keys 重复键/空键预检拒绝并返回样本
    4. no_keys 无键只做多重集/汇总，不伪造 UPDATE
    5. 明细分页 / CSV 导出（防公式注入路径）冒烟
结束后清理全部测试数据。
"""
import json
import os
import runpy
import shutil
import sys
import time

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
sys.path.insert(0, ROOT)

import duckdb  # noqa: E402
from backend.models import get_db  # noqa: E402
from backend import diff_engine as de  # noqa: E402
from backend.diff_dataset import DiffError  # noqa: E402
from backend.filesets import fileset_parquet_path  # noqa: E402

SAMPLES = os.path.join(ROOT, "tests", "samples")
FAILED = []


def check(name, cond, detail=""):
    print(f"  [{'PASS' if cond else 'FAIL'}] {name}" + (f"  {detail}" if detail else ""))
    if not cond:
        FAILED.append(name)


def wait_run(run_id, timeout=120):
    db = get_db()
    try:
        t0 = time.time()
        while time.time() - t0 < timeout:
            row = db.execute("SELECT status, summary_json, error FROM diff_runs WHERE id = ?",
                             (run_id,)).fetchone()
            if row and row[0] != "RUNNING":
                return row[0], json.loads(row[1] or "{}"), row[2] or ""
            time.sleep(0.3)
    finally:
        db.close()
    return "TIMEOUT", {}, "selftest wait timeout"


def run_case(name, cfg):
    run_id = de.start_diff_run(cfg, name=f"__selftest_{name}")
    status, summary, err = wait_run(run_id)
    return run_id, status, summary, err


def main():
    runpy.run_path(os.path.join(ROOT, "scripts", "make_diff_samples.py"),
                   run_name="__main__")

    db = get_db()
    cur = db.execute(
        "INSERT INTO connections (name, role, type, dsn, schema_name, env_prefix) "
        "VALUES ('__diff_selftest__', 'source', 'file', 'file:dataset.duckdb', 'main', '')")
    conn_id = cur.lastrowid
    db.commit()

    def add_file(table, csv_name, n_rows, nullstr=None):
        cur = db.execute(
            "INSERT INTO file_datasets (conn_id, table_name, original_name, stored_name, "
            "description, row_count, columns, file_size, created_at) "
            "VALUES (?, ?, '', '', '', ?, '[]', 0, '')",
            (conn_id, table, n_rows))
        fid = cur.lastrowid
        db.commit()
        p = fileset_parquet_path(conn_id, fid)
        os.makedirs(os.path.dirname(p), exist_ok=True)
        null_opt = f", nullstr='{nullstr}'" if nullstr else ""
        duckdb.sql(
            f"COPY (SELECT * FROM read_csv_auto('{os.path.join(SAMPLES, csv_name)}'"
            f"{null_opt})) TO '{p}' (FORMAT PARQUET)")
        return fid

    f_basic_l = add_file("basic_left", "basic_left.csv", 12)
    f_basic_r = add_file("basic_right", "basic_right.csv", 12)
    f_types_l = add_file("types_left", "types_left.csv", 7, nullstr="__NULL__")
    f_types_r = add_file("types_right", "types_right.csv", 7, nullstr="__NULL__")
    f_bad = add_file("bad_keys", "bad_keys.csv", 4)
    f_nk_l = add_file("no_keys_left", "no_keys_left.csv", 3)
    f_nk_r = add_file("no_keys_right", "no_keys_right.csv", 3)

    def fref(fid):
        return {"kind": "file", "file_id": fid}

    try:
        # ---- 1. basic 四类计数 ----
        print("case 1: basic 增删改相同")
        run_id, status, summary, err = run_case("basic", {
            "left_ref": fref(f_basic_l), "right_ref": fref(f_basic_r),
            "rules": {"key_columns": ["id"]}})
        c = summary.get("counts", {})
        check("status SUCCESS", status == "SUCCESS", err)
        check("counts", (c.get("insert"), c.get("delete"), c.get("update"), c.get("same"))
              == (2, 2, 2, 8), str(c))
        check("consistency exact(文件)", summary.get("consistency") == "exact")

        # ---- 2. types 值语义 ----
        print("case 2: types 默认规则（NULL≠空串/容差/秒精度）")
        run_id2, status2, s2, err2 = run_case("types", {
            "left_ref": fref(f_types_l), "right_ref": fref(f_types_r),
            "rules": {"key_columns": ["id"], "float_abs_tol": 1e-6,
                      "float_rel_tol": 1e-6, "time_precision": "second"}})
        check("status SUCCESS", status2 == "SUCCESS", err2)
        page = de.rows_page(run_id2, "UPDATE")
        ki = page["columns"].index("key_id")
        upd = sorted(int(r[ki]) for r in page["rows"])
        check("UPDATE 行 [2,4,5,7]", upd == [2, 4, 5, 7], str(upd))

        print("case 3: types unicode_normalize=true（NFC 归一）")
        run_id3, status3, s3, err3 = run_case("types-nfc", {
            "left_ref": fref(f_types_l), "right_ref": fref(f_types_r),
            "rules": {"key_columns": ["id"], "float_abs_tol": 1e-6,
                      "float_rel_tol": 1e-6, "time_precision": "second",
                      "unicode_normalize": True}})
        check("status SUCCESS", status3 == "SUCCESS", err3)
        page3 = de.rows_page(run_id3, "UPDATE")
        ki3 = page3["columns"].index("key_id")
        upd3 = sorted(int(r[ki3]) for r in page3["rows"])
        check("UPDATE 行 [2,4,7]（k5 归一后相同）", upd3 == [2, 4, 7], str(upd3))

        # ---- 3. bad_keys 预检拒绝 ----
        print("case 4: bad_keys 重复/空键拒绝 + 样本")
        try:
            de.validate_diff({"left_ref": fref(f_bad), "right_ref": fref(f_basic_r),
                              "rules": {"key_columns": ["id"]}})
            check("预检应拒绝", False)
        except DiffError as e:
            check("预检拒绝", e.code in ("duplicate_key", "null_key"), f"code={e.code}")
            check("返回违规样本", len(e.samples) > 0, str(e.samples[:2]))

        # ---- 4. no_keys 多重集 ----
        print("case 5: no_keys 仅多重集/汇总")
        _, status5, s5, err5 = run_case("nokeys", {
            "left_ref": fref(f_nk_l), "right_ref": fref(f_nk_r), "rules": {}})
        check("status SUCCESS", status5 == "SUCCESS", err5)
        check("mode=multiset", s5.get("mode") == "multiset")
        check("不伪造行级分类", not s5.get("counts"))

        # ---- 5. 分页 / 导出冒烟 ----
        print("case 6: 分页与导出")
        pg = de.rows_page(run_id, "INSERT", 0, 10)
        check("分页 total=2", pg["total"] == 2 and len(pg["rows"]) == 2, str(pg["total"]))
        path = de.export_rows(run_id, "csv")
        check("CSV 导出落盘", os.path.getsize(path) > 0, path)
        pathj = de.export_rows(run_id, "json")
        check("JSON 导出落盘", os.path.getsize(pathj) > 0, pathj)
    finally:
        # ---- 清理全部测试数据 ----
        for fid in (f_basic_l, f_basic_r, f_types_l, f_types_r, f_bad, f_nk_l, f_nk_r):
            try:
                os.remove(fileset_parquet_path(conn_id, fid))
            except Exception:
                pass
        run_ids = [r[0] for r in db.execute(
            "SELECT id FROM diff_runs WHERE name LIKE '__selftest_%'").fetchall()]
        for rid in run_ids:
            for (p,) in db.execute("SELECT path FROM diff_artifacts WHERE run_id = ?", (rid,)).fetchall():
                try:
                    if os.path.isfile(p):
                        os.remove(p)
                except Exception:
                    pass
            db.execute("DELETE FROM diff_artifacts WHERE run_id = ?", (rid,))
            db.execute("DELETE FROM diff_runs WHERE id = ?", (rid,))
            shutil.rmtree(os.path.join(de.RUNS_ROOT, str(rid)), ignore_errors=True)
        db.execute("DELETE FROM file_datasets WHERE conn_id = ?", (conn_id,))
        db.execute("DELETE FROM connections WHERE id = ?", (conn_id,))
        db.commit()
        db.close()

    print()
    if FAILED:
        print(f"自测失败 {len(FAILED)} 项: {FAILED}")
        sys.exit(1)
    print("自测全部通过 ✅（测试数据已清理）")


if __name__ == "__main__":
    main()
