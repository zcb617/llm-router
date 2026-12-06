import gzip
import sqlite3

import pytest

from scripts.compress_llm_calls import migrate_sqlite
from scripts.init_database import SQLITE_TABLES
from src.storage import BODY_FIELDS, CallStorage, compress_body, decompress_body


def _create_calls(path, legacy=False):
    sql = dict(SQLITE_TABLES)["llm_calls"]
    if legacy:
        for field in BODY_FIELDS:
            sql = sql.replace(f"{field} BLOB", f"{field} TEXT")
    with sqlite3.connect(path) as conn:
        conn.execute(sql)


def test_saved_bodies_are_gzip_and_history_remains_text(tmp_path):
    path = tmp_path / "calls.db"
    _create_calls(path)
    storage = CallStorage(str(path))
    values = {
        "call_id": "call-1", "timestamp": "2026-12-01 10:00:00",
        "url": "/v1/responses", "method": "POST", "request_headers": {},
        "request_body": '{"input":"你好"}', "response_headers": {},
        "response_body": "data: 原始响应\n\n", "final_responses_body": '{"output":[]}',
        "full_context": "[]", "duration_ms": 42, "tokens_input": 10,
        "tokens_output": 4, "cached_hit_tokens": 2, "cache_miss_tokens": 8,
        "token_source": "api", "call_status": "success", "user_id": 3,
        "api_key_id": 7, "original_model": "test-model",
    }
    storage.save_call_with_user(**values)
    with sqlite3.connect(path) as conn:
        row = conn.execute(
            "SELECT request_body, response_body, final_responses_body, full_context FROM llm_calls"
        ).fetchone()
    for field, value in zip(BODY_FIELDS, row):
        assert gzip.decompress(value).decode("utf-8") == values[field]
    assert storage.get_call_history("call-1", 7) == {field: values[field] for field in BODY_FIELDS}
    assert storage.get_call_history("call-1", 8) is None
    assert storage.import_token_usage_history("2026-12-01") == 1
    with sqlite3.connect(path) as conn:
        assert conn.execute(
            "SELECT call_count, cache_miss_tokens, cached_hit_tokens, tokens_output FROM token_usage_history"
        ).fetchone() == (1, 8, 2, 4)
    storage.close()


def test_stream_start_and_finalize_store_compressed_bodies(tmp_path):
    path = tmp_path / "calls.db"
    _create_calls(path)
    storage = CallStorage(str(path))
    common = dict(call_id="stream-1", timestamp="2026-12-01 10:00:00",
                  url="/v1/responses", method="POST", request_headers={},
                  request_body="请求", stream_type="stream", original_model="m",
                  overridden_model="m")
    storage.start_call_with_user(**common, user_id=1, api_key_id=2,
                                 previous_response_id=None, last_activity_at=None)
    assert storage.get_call_history("stream-1", 2)["response_body"] == ""
    storage.finalize_call_with_user(**common, response_headers={}, response_body="响应",
                                    duration_ms=3, tokens_input=1, tokens_output=2,
                                    token_source="api", user_id=1, api_key_id=2,
                                    full_context="上下文")
    assert storage.get_call_history("stream-1", 2) == {
        "request_body": "请求", "response_body": "响应",
        "final_responses_body": None, "full_context": "上下文",
    }
    storage.close()


def test_offline_sqlite_conversion_preserves_values_and_usage(tmp_path):
    path = tmp_path / "legacy.db"
    _create_calls(path, legacy=True)
    with sqlite3.connect(path) as conn:
        conn.execute(
            "INSERT INTO llm_calls (call_id, timestamp, url, request_body, response_body, "
            "final_responses_body, full_context, user_id, api_key_id, original_model, "
            "call_status, cache_miss_tokens, cached_hit_tokens, tokens_output) "
            "VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)",
            ("old", "2026-12-01 10:00:00", "/", "中文", "", None, "上下文", 1, 2, "m", "success", 5, 3, 2),
        )
    storage = CallStorage(str(path))
    assert storage.import_token_usage_history("2026-12-01") == 1
    with sqlite3.connect(path) as conn:
        before = conn.execute("SELECT call_count, cache_miss_tokens, cached_hit_tokens, tokens_output FROM token_usage_history").fetchall()
        assert migrate_sqlite(conn) == 1
        conn.commit()
    assert storage.get_call_history("old", 2) == {
        "request_body": "中文", "response_body": "", "final_responses_body": None, "full_context": "上下文",
    }
    assert storage.import_token_usage_history("2026-12-01") == 0
    with sqlite3.connect(path) as conn:
        assert conn.execute("SELECT call_count, cache_miss_tokens, cached_hit_tokens, tokens_output FROM token_usage_history").fetchall() == before
    storage.close()


def test_offline_conversion_rolls_back_on_unexpected_binary(tmp_path):
    path = tmp_path / "legacy.db"
    _create_calls(path, legacy=True)
    conn = sqlite3.connect(path)
    conn.executemany(
        "INSERT INTO llm_calls (call_id, timestamp, url, request_body) VALUES (?, ?, ?, ?)",
        [("one", "2026-12-01", "/", "保持原文"), ("two", "2026-12-01", "/", b"unexpected")],
    )
    conn.commit()
    with pytest.raises(RuntimeError, match="二进制报文"):
        migrate_sqlite(conn)
    conn.rollback()
    assert conn.execute("SELECT request_body FROM llm_calls WHERE call_id = 'one'").fetchone()[0] == "保持原文"
    conn.close()


def test_gzip_null_empty_and_memoryview():
    assert compress_body(None) is None
    assert decompress_body(None) is None
    assert decompress_body(memoryview(compress_body(""))) == ""
    assert decompress_body(compress_body("中文\n")) == "中文\n"
