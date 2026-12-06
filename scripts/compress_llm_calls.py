"""停机后将 llm_calls 历史报文转换为 GZIP 二进制数据。

用法: python3 scripts/compress_llm_calls.py [config.yaml]
转换在一个事务中完成；失败时回滚，成功后才能启动新版服务。
"""
import sqlite3
import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent.parent))

from src.config import load_config
from src.storage import BODY_FIELDS, compress_body, decompress_body


BATCH_SIZE = 100


def _compress_values(values):
    compressed = []
    for value in values:
        if isinstance(value, memoryview):
            value = value.tobytes()
        if isinstance(value, bytes):
            value = value.decode("utf-8")
        encoded = compress_body(value)
        if decompress_body(encoded) != value:
            raise ValueError("报文压缩校验失败")
        compressed.append(encoded)
    return compressed


def migrate_postgresql(conn):
    """在单个事务中转换字段类型和全部历史报文。"""
    with conn.cursor() as cur:
        cur.execute("SET LOCAL lock_timeout = '5s'")
        cur.execute("LOCK TABLE llm_calls IN ACCESS EXCLUSIVE MODE")
        cur.execute(
            "SELECT attname, format_type(atttypid, atttypmod) "
            "FROM pg_attribute WHERE attrelid = 'llm_calls'::regclass "
            "AND attname = ANY(%s) AND NOT attisdropped",
            (list(BODY_FIELDS),),
        )
        types = dict(cur.fetchall())
        if types == {field: "bytea" for field in BODY_FIELDS}:
            raise RuntimeError("报文字段已是 BYTEA，拒绝重复转换")
        if types != {field: "text" for field in BODY_FIELDS}:
            raise RuntimeError(f"报文字段类型不符合预期: {types}")

        alterations = ", ".join(
            f"ALTER COLUMN {field} TYPE BYTEA USING convert_to({field}, 'UTF8')"
            for field in BODY_FIELDS
        )
        cur.execute(f"ALTER TABLE llm_calls {alterations}")
        last_id = None
        total = 0
        while True:
            if last_id is None:
                cur.execute(
                    f"SELECT id, {', '.join(BODY_FIELDS)} FROM llm_calls ORDER BY id LIMIT %s",
                    (BATCH_SIZE,),
                )
            else:
                cur.execute(
                    f"SELECT id, {', '.join(BODY_FIELDS)} FROM llm_calls "
                    "WHERE id > %s ORDER BY id LIMIT %s",
                    (last_id, BATCH_SIZE),
                )
            rows = cur.fetchall()
            if not rows:
                break
            for row in rows:
                values = _compress_values(row[1:])
                cur.execute(
                    "UPDATE llm_calls SET request_body = %s, response_body = %s, "
                    "final_responses_body = %s, full_context = %s WHERE id = %s",
                    (*values, row[0]),
                )
            last_id = rows[-1][0]
            total += len(rows)
            print(f"已转换 {total} 条记录（事务尚未提交）", flush=True)
    return total


def migrate_sqlite(conn):
    """SQLite 可直接在原字段中存放 BLOB，原有字段名和表结构不变。"""
    conn.execute("BEGIN EXCLUSIVE")
    last_id = None
    total = 0
    while True:
        if last_id is None:
            rows = conn.execute(
                f"SELECT id, {', '.join(BODY_FIELDS)} FROM llm_calls ORDER BY id LIMIT ?",
                (BATCH_SIZE,),
            ).fetchall()
        else:
            rows = conn.execute(
                f"SELECT id, {', '.join(BODY_FIELDS)} FROM llm_calls "
                "WHERE id > ? ORDER BY id LIMIT ?",
                (last_id, BATCH_SIZE),
            ).fetchall()
        if not rows:
            break
        for row in rows:
            if any(isinstance(value, bytes) for value in row[1:]):
                raise RuntimeError("发现二进制报文，拒绝重复转换")
            values = _compress_values(row[1:])
            conn.execute(
                "UPDATE llm_calls SET request_body = ?, response_body = ?, "
                "final_responses_body = ?, full_context = ? WHERE id = ?",
                (*values, row[0]),
            )
        last_id = rows[-1][0]
        total += len(rows)
        print(f"已转换 {total} 条记录（事务尚未提交）", flush=True)
    return total


def main():
    config = load_config(sys.argv[1] if len(sys.argv) > 1 else "config.yaml")
    pg = config.database.postgresql
    if pg:
        import psycopg2
        conn = psycopg2.connect(
            host=pg.host, port=pg.port, user=pg.user,
            password=pg.password, database=pg.dbname,
        )
    else:
        conn = sqlite3.connect(config.database.path)
    try:
        total = migrate_postgresql(conn) if pg else migrate_sqlite(conn)
        conn.commit()
        print(f"转换完成并提交，共 {total} 条记录")
    except Exception:
        conn.rollback()
        print("转换失败，事务已回滚", file=sys.stderr)
        raise
    finally:
        conn.close()


if __name__ == "__main__":
    main()
