#!/usr/bin/env python3
"""生成公共 Data Diff 的验收样本数据集（确定样本，人工可核对）。

用法：
    docker exec -i duckdb-engine python3 scripts/make_diff_samples.py

输出 tests/samples/：
    basic_left.csv / basic_right.csv       增删改相同四类行（复合键可选）
    types_left.csv / types_right.csv       Decimal/NULL vs 空串/浮点容差/Unicode/时间精度
    bad_keys.csv                           重复键 + 空键（预检拒绝样本）
    no_keys_left.csv / no_keys_right.csv   无键多重集比较样本
    expected.json                          每组样本的期望结果（自测断言依据）
"""
import csv
import json
import os

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
OUT = os.path.join(ROOT, "tests", "samples")


def write_csv(name, header, rows, quote_all=False):
    with open(os.path.join(OUT, name), "w", newline="", encoding="utf-8") as f:
        w = csv.writer(f, quoting=csv.QUOTE_ALL if quote_all else csv.QUOTE_MINIMAL)
        w.writerow(header)
        w.writerows(rows)


def main():
    os.makedirs(OUT, exist_ok=True)

    # ---- 1. basic：A 为基准、B 为比较目标 ----
    # key 1,3,4,5,6,7,8,10 相同；key 2,9 值修改(UPDATE)；key 11,12 仅 B(INSTRT)；key 13,14 仅 A(DELETE)
    header = ["id", "name", "amount", "flag"]
    left = [[1, "甲", "10.00", "1"], [2, "乙", "20.00", "1"], [3, "丙", "30.00", "0"],
            [4, "丁", "40.00", "1"], [5, "戊", "50.00", "0"], [6, "己", "60.00", "1"],
            [7, "庚", "70.00", "0"], [8, "辛", "80.00", "1"], [9, "壬", "90.00", "0"],
            [10, "癸", "100.00", "1"], [13, "坤", "130.00", "0"], [14, "乾", "140.00", "1"]]
    right = [[1, "甲", "10.00", "1"], [2, "乙", "20.50", "1"], [3, "丙", "30.00", "0"],
             [4, "丁", "40.00", "1"], [5, "戊", "50.00", "0"], [6, "己", "60.00", "1"],
             [7, "庚", "70.00", "0"], [8, "辛", "80.00", "1"], [9, "壬", "90.00", "1"],
             [10, "癸", "100.00", "1"], [11, "离", "110.00", "0"], [12, "坎", "120.00", "1"]]
    write_csv("basic_left.csv", header, left)
    write_csv("basic_right.csv", header, right)

    # ---- 2. types：值语义边界 ----
    # k=1 Decimal/数值（1.0 vs 1.00 → 相同）
    # k=2 NULL vs 空串（不同！应判 UPDATE）
    # k=3 浮点差 1e-9（abs 容差 1e-6 内 → 相同）；k=4 浮点差 0.1（→ UPDATE）
    # k=5 Unicode NFC（"café" 组合字符 vs "café" 分解字符：unicode_normalize=true 时相同）
    # k=6 时间精度（.123 vs .999 截断到秒 → 相同）；k=7 差 2 秒（→ UPDATE）
    th = ["id", "dec_val", "txt", "flt", "uni", "ts"]
    cafe_nfc = "caf\u00e9"      # e + 组合重音（预组合）
    cafe_nfd = "cafe\u0301"     # e + 组合重音（分解）
    NULL_MARK = "__NULL__"      # CSV 里 NULL 的显式标记（读取时 nullstr 还原，'' 保持空串）
    tleft = [[1, "1.0", "a", "1.0", cafe_nfc, "2026-01-01 10:00:00.123"],
             [2, "2.0", NULL_MARK, "2.0", "甲", "2026-01-02 10:00:00"],
             [3, "3.0", "c", "3.000000001", "乙", "2026-01-03 10:00:00"],
             [4, "4.0", "d", "4.0", "丙", "2026-01-04 10:00:00"],
             [5, "5.0", "e", "5.0", cafe_nfc, "2026-01-05 10:00:00"],
             [6, "6.0", "f", "6.0", "丁", "2026-01-06 10:00:00.123"],
             [7, "7.0", "g", "7.0", "戊", "2026-01-07 10:00:00"]]
    tright = [[1, "1.00", "a", "1.0", cafe_nfc, "2026-01-01 10:00:00.123"],
              [2, "2.0", "", "2.0", "甲", "2026-01-02 10:00:00"],
              [3, "3.0", "c", "3.0", "乙", "2026-01-03 10:00:00"],
              [4, "4.0", "d", "4.1", "丙", "2026-01-04 10:00:00"],
              [5, "5.0", "e", "5.0", cafe_nfd, "2026-01-05 10:00:00"],
              [6, "6.0", "f", "6.0", "丁", "2026-01-06 10:00:00.999"],
              [7, "7.0", "g", "7.0", "戊", "2026-01-07 10:00:02"]]
    write_csv("types_left.csv", th, tleft, quote_all=True)    # 全引号 + __NULL__ 标记：NULL 与空串可区分
    write_csv("types_right.csv", th, tright, quote_all=True)

    # ---- 3. bad_keys：重复键 + 空键（预检必须拒绝并返回样本） ----
    write_csv("bad_keys.csv", ["id", "v"], [[1, "a"], [1, "b"], [None, "c"], [3, "d"]])

    # ---- 4. no_keys：无键多重集（只允许结构/汇总/多重集比较） ----
    write_csv("no_keys_left.csv", ["v"], [["a"], ["a"], ["b"]])
    write_csv("no_keys_right.csv", ["v"], [["a"], ["b"], ["b"]])

    expected = {
        "basic": {
            "key": ["id"],
            "insert": 2, "delete": 2, "update": 2, "same": 8,
            "note": "A=left 为基准；仅 right 为 INSERT(id 11,12)，仅 left 为 DELETE(id 13,14)，"
                    "id 2(amount)、id 9(flag) 为 UPDATE，其余 8 行相同",
        },
        "types": {
            "key": ["id"],
            "rules": {"float_abs_tol": 1e-6, "float_rel_tol": 1e-6, "time_precision": "second",
                      "decimal_exact": True, "null_equals_empty": False},
            "update": [2, 4, 5, 7], "same": [1, 3, 6],
            "update_unicode_normalized": [2, 4, 7], "same_unicode_normalized": [1, 3, 5, 6],
            "note": "k2 NULL≠空串、k4 浮点超容差、k5 NFC 组合/分解字符、k7 时间差 2 秒 → UPDATE；"
                    "k1 数值等值、k3 浮点容差内、k6 秒精度截断 → 相同；"
                    "unicode_normalize=true 时 k5 归一后相同",
        },
        "bad_keys": {"expect_error": "duplicate_key / null_key", "sample_rows": True},
        "no_keys": {"mode": "multiset", "note": "仅多重集/汇总比较，不产出 UPDATE"},
    }
    with open(os.path.join(OUT, "expected.json"), "w", encoding="utf-8") as f:
        json.dump(expected, f, ensure_ascii=False, indent=2)
    print(f"样本已生成到 tests/samples/（basic / types / bad_keys / no_keys + expected.json）")


if __name__ == "__main__":
    main()
