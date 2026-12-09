"""文件数据集（file dataset）：上传 Excel / CSV 作为数据源。

- 一个 type='file' 连接 = 一个文件池：每次上传解析成**一个 Parquet 文件**
  （data/filesets/{conn}/files/{记录id}.parquet，一文件=一表）
- 原始文件留存 data/filesets/{conn}/uploads/（可下载留痕）
- 挂载（attach_file_dataset）按记录建内存视图 alias.main.表 = read_parquet(...)：
  Parquet 只读天然并发，规避 DuckDB 同进程同库文件「句柄独占」限制
  （多个查询会话 / 上传 / 删除 可同时进行）
- 同名文件重复上传 → 新表留痕（表名自动加序号）
- 解析规则：CSV 走 DuckDB read_csv_auto（编码统一转码 UTF-8 兜底 GBK）；
  Excel 走 openpyxl（第一个非空 sheet，按单元格类型推断列类型）；
  均支持 all_varchar（全部列按文本导入，防工号/前导零被吃）
"""
import os
import re
import json
import uuid
import duckdb
from datetime import datetime, date
from fastapi import APIRouter, HTTPException, UploadFile, Form
from fastapi.responses import FileResponse
from backend.models import get_db
from backend.engine import qid, fileset_dir, fileset_parquet_path

router = APIRouter(prefix="/api/filesets", tags=["filesets"])

UPLOAD_ROOT = "uploads"
FILES_ROOT = "files"
MAX_UPLOAD_BYTES = 100 * 1024 * 1024      # 单文件上限 100MB
ALLOWED_EXT = {".csv": "csv", ".xlsx": "xlsx"}


def _now() -> str:
    return datetime.now().strftime("%Y-%m-%d %H:%M:%S")


def _json_val(v):
    if v is None or isinstance(v, (bool, int, float, str)):
        return v
    if isinstance(v, (datetime, date)):
        return v.isoformat()
    return str(v)


def fileset_upload_path(conn_id: int, stored_name: str) -> str:
    """留存的原始文件路径"""
    return os.path.join(fileset_dir(conn_id), UPLOAD_ROOT, stored_name or "")


def _sanitize_filename(name: str) -> str:
    """原始文件名防路径注入（仅保留文件名部分）"""
    base = os.path.basename(name or "upload")
    return re.sub(r"[^\w\u4e00-\u9fa5.\-() ]+", "_", base) or "upload"


def _sanitize_table(name: str) -> str:
    """表名（仅中英文/数字/下划线，首字符非数字）"""
    s = re.sub(r"[^\w\u4e00-\u9fa5]+", "_", (name or "").strip()).strip("_")
    if not s:
        s = "table"
    if s[0].isdigit():
        s = "t_" + s
    return s


def _unique_table_name(db, conn_id: int, base: str) -> str:
    """表名冲突自动加序号（新表留痕，不覆盖）"""
    name = base
    n = 1
    while db.execute("SELECT 1 FROM file_datasets WHERE conn_id = ? AND table_name = ?",
                     (conn_id, name)).fetchone():
        n += 1
        name = f"{base}_{n}"
    return name


def _get_file_conn(conn_id: int):
    db = get_db()
    try:
        row = db.execute("SELECT * FROM connections WHERE id = ?", (conn_id,)).fetchone()
        if not row:
            raise HTTPException(status_code=404, detail="连接不存在")
        if row["type"] != "file":
            raise HTTPException(status_code=400, detail="该连接不是文件数据集（type=file）")
        return dict(row)
    finally:
        db.close()


def _describe(con, table: str) -> list:
    return [{"name": r[0], "type": r[1]}
            for r in con.execute(f"DESCRIBE {qid(table)}").fetchall()]


# ---------------------------------------------------------------------------
# 解析（内存 DuckDB → Parquet）
# ---------------------------------------------------------------------------

def _transcode_csv(src_path: str, dst_path: str):
    """CSV 编码统一转码 UTF-8（utf-8-sig → gbk → latin-1 兜底）"""
    raw = open(src_path, "rb").read()
    for enc in ("utf-8-sig", "gbk", "latin-1"):
        try:
            text = raw.decode(enc)
            break
        except (UnicodeDecodeError, LookupError):
            continue
    else:
        raise HTTPException(status_code=400, detail="CSV 编码无法识别（支持 UTF-8 / GBK）")
    with open(dst_path, "w", encoding="utf-8", newline="") as f:
        f.write(text)


def _load_csv(con, src_path: str, table: str, all_varchar: bool):
    """CSV → 内存表：DuckDB read_csv_auto（类型推断/标准引号转义）"""
    tmp = src_path + ".utf8.tmp"
    try:
        _transcode_csv(src_path, tmp)
        con.execute(
            f"CREATE TABLE {qid(table)} AS SELECT * FROM "
            f"read_csv_auto('{tmp}', all_varchar={'true' if all_varchar else 'false'})")
    finally:
        if os.path.exists(tmp):
            os.remove(tmp)


def _infer_col_types(rows: list, ncols: int) -> list:
    """Excel 列类型推断：全 int→BIGINT，含 float/日期→DOUBLE/TIMESTAMP，其余 VARCHAR"""
    kinds = ["int"] * ncols
    for row in rows:
        for i in range(ncols):
            v = row[i] if i < len(row) else None
            if v is None or v == "":
                continue
            if kinds[i] == "int":
                if isinstance(v, bool):
                    kinds[i] = "varchar"
                elif isinstance(v, int):
                    pass
                elif isinstance(v, float):
                    kinds[i] = "double"
                elif isinstance(v, (datetime, date)):
                    kinds[i] = "timestamp"
                else:
                    kinds[i] = "varchar"
            elif kinds[i] == "double":
                if not isinstance(v, (int, float)) or isinstance(v, bool):
                    kinds[i] = "varchar"
            elif kinds[i] == "timestamp":
                if not isinstance(v, (datetime, date)):
                    kinds[i] = "varchar"
    return [{"int": "BIGINT", "double": "DOUBLE", "timestamp": "TIMESTAMP",
             "varchar": "VARCHAR"}[k] for k in kinds]


def _load_xlsx(con, src_path: str, table: str, all_varchar: bool):
    """Excel → 内存表：openpyxl 第一个非空 sheet，按单元格类型建列"""
    import openpyxl
    wb = openpyxl.load_workbook(src_path, read_only=True, data_only=True)
    try:
        ws = None
        for name in wb.sheetnames:
            sheet = wb[name]
            if sheet.max_row and sheet.max_row > 0 and any(
                    any(c is not None and c != "" for c in row)
                    for row in sheet.iter_rows(max_row=5, values_only=True)):
                ws = sheet
                break
        if ws is None:
            raise HTTPException(status_code=400, detail="Excel 没有非空工作表")
        rows_iter = ws.iter_rows(values_only=True)
        header = next(rows_iter, None)
        while header is not None and not any(c is not None and c != "" for c in header):
            header = next(rows_iter, None)   # 跳过表头前的空行
        if header is None:
            raise HTTPException(status_code=400, detail="工作表为空")
        cols = [f"col_{i+1}" if (c is None or str(c).strip() == "") else str(c).strip()
                for i, c in enumerate(header)]
        # 列名去重（不区分大小写）
        seen, uniq = set(), []
        for c in cols:
            base, n = c, 1
            while c.lower() in seen:
                n += 1
                c = f"{base}_{n}"
            seen.add(c.lower())
            uniq.append(c)
        cols = uniq
        data = [list(r) for r in rows_iter if any(v is not None and v != "" for v in r)]
        types = ["VARCHAR"] * len(cols) if all_varchar else _infer_col_types(data, len(cols))
        col_ddl = ", ".join(f"{qid(c)} {t}" for c, t in zip(cols, types))
        con.execute(f"CREATE TABLE {qid(table)} ({col_ddl})")
        if data:
            ph = ", ".join("?" * len(cols))
            con.executemany(
                f"INSERT INTO {qid(table)} VALUES ({ph})",
                [list(r[:len(cols)]) + [None] * max(0, len(cols) - len(r)) for r in data])
    finally:
        wb.close()


# ---------------------------------------------------------------------------
# API
# ---------------------------------------------------------------------------

@router.get("/{conn_id}/files")
def list_files(conn_id: int):
    _get_file_conn(conn_id)
    db = get_db()
    try:
        rows = db.execute(
            "SELECT * FROM file_datasets WHERE conn_id = ? ORDER BY id DESC", (conn_id,)
        ).fetchall()
        out = []
        for r in rows:
            item = dict(r)
            item["columns"] = json.loads(r["columns"] or "[]")
            out.append(item)
        return out
    finally:
        db.close()


@router.post("/{conn_id}/upload")
def upload_file(conn_id: int, file: UploadFile,
                table_name: str = Form(""), description: str = Form(""),
                all_varchar: bool = Form(False)):
    _get_file_conn(conn_id)
    orig = file.filename or "upload"
    ext = os.path.splitext(orig)[1].lower()
    kind = ALLOWED_EXT.get(ext)
    if not kind:
        raise HTTPException(status_code=400, detail="仅支持 .csv / .xlsx 文件")

    updir = os.path.join(fileset_dir(conn_id), UPLOAD_ROOT)
    os.makedirs(updir, exist_ok=True)
    stored_name = f"{datetime.now().strftime('%Y%m%d%H%M%S')}_{uuid.uuid4().hex[:6]}_{_sanitize_filename(orig)}"
    stored_path = os.path.join(updir, stored_name)
    size = 0
    with open(stored_path, "wb") as f:
        while True:
            chunk = file.file.read(1024 * 1024)
            if not chunk:
                break
            size += len(chunk)
            if size > MAX_UPLOAD_BYTES:
                f.close()
                os.remove(stored_path)
                raise HTTPException(status_code=413, detail="文件超过 100MB 上限")
            f.write(chunk)
    if size == 0:
        os.remove(stored_path)
        raise HTTPException(status_code=400, detail="文件为空")

    fid = None
    parquet_path = None
    try:
        # 1. 解析到内存表
        con = duckdb.connect()
        try:
            tmp_tbl = "src_" + uuid.uuid4().hex[:8]
            if kind == "csv":
                _load_csv(con, stored_path, tmp_tbl, all_varchar)
            else:
                _load_xlsx(con, stored_path, tmp_tbl, all_varchar)
            cols = _describe(con, tmp_tbl)
            rows_cnt = con.execute(f"SELECT COUNT(*) FROM {qid(tmp_tbl)}").fetchone()[0]
            preview = [[_json_val(v) for v in r] for r in con.execute(
                f"SELECT * FROM {qid(tmp_tbl)} LIMIT 20").fetchall()]

            # 2. 记录落库（表名冲突加序号，新表留痕）
            db = get_db()
            try:
                base = _sanitize_table(table_name.strip() or os.path.splitext(orig)[0])
                table = _unique_table_name(db, conn_id, base)
                cur = db.execute(
                    "INSERT INTO file_datasets (conn_id, table_name, original_name, stored_name, description, "
                    "row_count, columns, file_size, created_at) VALUES (?,?,?,?,?,?,?,?,?)",
                    (conn_id, table, orig, stored_name, description.strip(), rows_cnt,
                     json.dumps(cols, ensure_ascii=False), size, _now()))
                db.commit()
                fid = cur.lastrowid
            finally:
                db.close()

            # 3. 写 Parquet（一文件=一表）
            parquet_path = fileset_parquet_path(conn_id, fid)
            os.makedirs(os.path.dirname(parquet_path), exist_ok=True)
            con.execute(
                f"COPY {qid(tmp_tbl)} TO '{parquet_path}' (FORMAT PARQUET, COMPRESSION ZSTD)")
        finally:
            con.close()
    except HTTPException:
        _cleanup_failed(conn_id, fid, stored_path, parquet_path)
        raise
    except Exception as e:
        _cleanup_failed(conn_id, fid, stored_path, parquet_path)
        raise HTTPException(status_code=400, detail=f"解析入库失败: {e}")

    return {"id": fid, "table_name": table, "original_name": orig,
            "row_count": rows_cnt, "columns": cols, "file_size": size,
            "description": description.strip(), "created_at": _now(),
            "preview": {"columns": [c["name"] for c in cols], "rows": preview}}


def _cleanup_failed(conn_id: int, fid, stored_path: str, parquet_path: str):
    """上传失败回滚：记录 / Parquet / 留存文件都不留垃圾"""
    if fid:
        try:
            db = get_db()
            db.execute("DELETE FROM file_datasets WHERE id = ?", (fid,))
            db.commit()
            db.close()
        except Exception:
            pass
    for p in (stored_path, parquet_path):
        if p and os.path.exists(p):
            try:
                os.remove(p)
            except OSError:
                pass


@router.delete("/files/{fid}")
def delete_file(fid: int):
    db = get_db()
    try:
        row = db.execute("SELECT * FROM file_datasets WHERE id = ?", (fid,)).fetchone()
        if not row:
            raise HTTPException(status_code=404, detail="文件记录不存在")
        row = dict(row)
        db.execute("DELETE FROM file_datasets WHERE id = ?", (fid,))
        db.commit()
    finally:
        db.close()
    # 删数据文件与留存原文件（数据库外，尽力而为）
    for p in (fileset_parquet_path(row["conn_id"], fid),
              fileset_upload_path(row["conn_id"], row.get("stored_name") or "")):
        if p and os.path.exists(p):
            try:
                os.remove(p)
            except OSError:
                pass
    return {"ok": True, "deleted": 1}


@router.get("/files/{fid}/download")
def download_file(fid: int):
    db = get_db()
    try:
        row = db.execute("SELECT * FROM file_datasets WHERE id = ?", (fid,)).fetchone()
    finally:
        db.close()
    if not row:
        raise HTTPException(status_code=404, detail="文件记录不存在")
    path = fileset_upload_path(row["conn_id"], row["stored_name"] or "")
    if not row["stored_name"] or not os.path.exists(path):
        raise HTTPException(status_code=404, detail="原始文件已不存在")
    return FileResponse(path, filename=row["original_name"] or os.path.basename(path))


@router.get("/files/{fid}/preview")
def preview_file(fid: int, limit: int = 50):
    db = get_db()
    try:
        row = db.execute("SELECT * FROM file_datasets WHERE id = ?", (fid,)).fetchone()
    finally:
        db.close()
    if not row:
        raise HTTPException(status_code=404, detail="文件记录不存在")
    limit = max(1, min(int(limit), 500))
    parquet_path = fileset_parquet_path(row["conn_id"], row["id"])
    if not os.path.exists(parquet_path):
        raise HTTPException(status_code=404, detail="数据文件已不存在")
    con = duckdb.connect()
    try:
        cols = [{"name": r[0], "type": r[1]} for r in con.execute(
            f"DESCRIBE SELECT * FROM read_parquet('{parquet_path}')").fetchall()]
        rows = [[_json_val(v) for v in r] for r in con.execute(
            f"SELECT * FROM read_parquet('{parquet_path}') LIMIT {limit}").fetchall()]
        return {"columns": cols, "rows": rows}
    finally:
        con.close()
