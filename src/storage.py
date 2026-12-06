"""
SQLite/PostgreSQL存储模块 - 异步写入调用记录
"""
import gzip
import json
import threading
from pathlib import Path
from typing import Optional
from datetime import date, timedelta

from src.config import PostgreSQLConfig


BODY_FIELDS = ("request_body", "response_body", "final_responses_body", "full_context")


def compress_body(body: Optional[str]) -> Optional[bytes]:
    """将报文文本压缩成可存入二进制字段的数据。"""
    return gzip.compress(body.encode("utf-8"), compresslevel=6) if body is not None else None


def decompress_body(body) -> Optional[str]:
    """将数据库中的压缩报文还原为文本。"""
    return gzip.decompress(bytes(body)).decode("utf-8") if body is not None else None


class CallStorage:
    """LLM调用记录存储"""

    def __init__(self, db_path: str = "./data/llm_calls.db", postgresql: PostgreSQLConfig = None):
        self.db_path = db_path
        self.postgresql = postgresql
        self._initialized = False
        self._use_postgres = postgresql is not None
        self._pg_pool = None
        self._index_ready = False
        self._index_lock = threading.Lock()
        self._llm_calls_schema_ready = False
        self._llm_calls_schema_lock = threading.Lock()
        self._prompt_cache_affinity_schema_ready = False
        self._prompt_cache_affinity_schema_lock = threading.Lock()
        self._token_usage_history_schema_ready = False  # 历史 Token 使用表是否已确认存在
        self._token_usage_history_schema_lock = threading.Lock()  # 历史 Token 使用表建表并发锁

        if self._use_postgres:
            import psycopg2.pool
            self._pg_pool = psycopg2.pool.ThreadedConnectionPool(
                minconn=1,
                maxconn=20,
                host=self.postgresql.host,
                port=self.postgresql.port,
                user=self.postgresql.user,
                password=self.postgresql.password,
                database=self.postgresql.dbname,
            )

    # ========== PostgreSQL 辅助方法 ==========

    def _pg_conn(self):
        """获取 PostgreSQL 连接，返回 (conn, cur)"""
        if self._pg_pool is not None:
            conn = self._pg_pool.getconn()
        else:
            import psycopg2
            conn = psycopg2.connect(
                host=self.postgresql.host, port=self.postgresql.port,
                user=self.postgresql.user, password=self.postgresql.password,
                database=self.postgresql.dbname
            )
        return conn, conn.cursor()

    def _pg_close(self, conn, cur, commit: bool = False):
        """关闭 PostgreSQL 连接"""
        discard = False
        try:
            if commit:
                try:
                    conn.commit()
                except Exception:
                    discard = True
            elif self._pg_pool is not None:
                try:
                    conn.rollback()
                except Exception:
                    discard = True
        finally:
            try:
                cur.close()
            except Exception:
                discard = True
            if self._pg_pool is not None:
                self._pg_pool.putconn(
                    conn,
                    close=discard or bool(getattr(conn, "closed", 0)),
                )
            else:
                conn.close()

    def _ensure_hot_path_indexes(self):
        """为高频查询/写入路径补齐索引（存在即跳过）。"""
        if self._index_ready:
            return

        with self._index_lock:
            if self._index_ready:
                return

            conn, cur = self._pg_conn() if self.postgresql else self._sqlite_conn()
            try:
                if self.postgresql:
                    cur.execute("CREATE INDEX IF NOT EXISTS idx_api_keys_lookup ON api_keys (key, is_active, expires_at)")
                    cur.execute("CREATE INDEX IF NOT EXISTS idx_llm_calls_call_id_api_key ON llm_calls (call_id, api_key_id)")
                    cur.execute("CREATE INDEX IF NOT EXISTS idx_llm_calls_user_ts ON llm_calls (user_id, timestamp DESC)")
                    cur.execute("CREATE INDEX IF NOT EXISTS idx_llm_calls_models_ts ON llm_calls (original_model, overridden_model, timestamp DESC)")
                else:
                    cur.execute("CREATE INDEX IF NOT EXISTS idx_api_keys_lookup ON api_keys (key, is_active, expires_at)")
                    cur.execute("CREATE INDEX IF NOT EXISTS idx_llm_calls_call_id_api_key ON llm_calls (call_id, api_key_id)")
                    cur.execute("CREATE INDEX IF NOT EXISTS idx_llm_calls_user_ts ON llm_calls (user_id, timestamp DESC)")
                    cur.execute("CREATE INDEX IF NOT EXISTS idx_llm_calls_models_ts ON llm_calls (original_model, overridden_model, timestamp DESC)")

                if self.postgresql:
                    conn.commit()
                else:
                    conn.commit()
                self._index_ready = True
            except Exception:
                # 表可能尚未初始化，后续请求会重试补索引。
                try:
                    conn.rollback()
                except Exception:
                    pass
            finally:
                if self.postgresql:
                    self._pg_close(conn, cur)
                else:
                    self._sqlite_close(conn, cur)

    def _ensure_llm_calls_schema_extensions(self):
        """确保 llm_calls 扩展字段存在（存在即跳过）。"""
        if self._llm_calls_schema_ready:
            return

        with self._llm_calls_schema_lock:
            if self._llm_calls_schema_ready:
                return

            conn, cur = self._pg_conn() if self.postgresql else self._sqlite_conn()
            try:
                if self.postgresql:
                    cur.execute("ALTER TABLE llm_calls ADD COLUMN IF NOT EXISTS final_responses_body BYTEA")
                    cur.execute("ALTER TABLE llm_calls ADD COLUMN IF NOT EXISTS cached_hit_tokens INTEGER")
                    cur.execute("ALTER TABLE llm_calls ADD COLUMN IF NOT EXISTS cache_miss_tokens INTEGER")
                    cur.execute("ALTER TABLE llm_calls ADD COLUMN IF NOT EXISTS tokens_per_second REAL")
                    cur.execute("ALTER TABLE llm_calls ADD COLUMN IF NOT EXISTS call_status TEXT")
                    cur.execute("ALTER TABLE llm_calls ADD COLUMN IF NOT EXISTS last_activity_at TEXT")
                    cur.execute("ALTER TABLE llm_calls ADD COLUMN IF NOT EXISTS user_id INTEGER")
                    cur.execute("ALTER TABLE llm_calls ADD COLUMN IF NOT EXISTS api_key_id INTEGER")
                    cur.execute("ALTER TABLE llm_calls ADD COLUMN IF NOT EXISTS previous_response_id TEXT")
                    cur.execute("ALTER TABLE llm_calls ADD COLUMN IF NOT EXISTS full_context BYTEA")
                    cur.execute("ALTER TABLE llm_calls ADD COLUMN IF NOT EXISTS outbound_diagnostics JSON")
                    cur.execute("ALTER TABLE llm_calls ADD COLUMN IF NOT EXISTS is_internal_relay INTEGER NOT NULL DEFAULT 0")
                    cur.execute("ALTER TABLE llm_calls ADD COLUMN IF NOT EXISTS transport_status TEXT")
                    cur.execute("ALTER TABLE llm_calls ADD COLUMN IF NOT EXISTS transport_error TEXT")
                    cur.execute("ALTER TABLE llm_calls ADD COLUMN IF NOT EXISTS business_status TEXT")
                    cur.execute("ALTER TABLE llm_calls ADD COLUMN IF NOT EXISTS business_error TEXT")
                else:
                    cur.execute("PRAGMA table_info(llm_calls)")
                    existing_columns = {row[1] for row in cur.fetchall()}
                    if "final_responses_body" not in existing_columns:
                        cur.execute("ALTER TABLE llm_calls ADD COLUMN final_responses_body BLOB")
                    if "cached_hit_tokens" not in existing_columns:
                        cur.execute("ALTER TABLE llm_calls ADD COLUMN cached_hit_tokens INTEGER")
                    if "cache_miss_tokens" not in existing_columns:
                        cur.execute("ALTER TABLE llm_calls ADD COLUMN cache_miss_tokens INTEGER")
                    if "tokens_per_second" not in existing_columns:
                        cur.execute("ALTER TABLE llm_calls ADD COLUMN tokens_per_second REAL")
                    if "call_status" not in existing_columns:
                        cur.execute("ALTER TABLE llm_calls ADD COLUMN call_status TEXT")
                    if "last_activity_at" not in existing_columns:
                        cur.execute("ALTER TABLE llm_calls ADD COLUMN last_activity_at TEXT")
                    if "user_id" not in existing_columns:
                        cur.execute("ALTER TABLE llm_calls ADD COLUMN user_id INTEGER")
                    if "api_key_id" not in existing_columns:
                        cur.execute("ALTER TABLE llm_calls ADD COLUMN api_key_id INTEGER")
                    if "previous_response_id" not in existing_columns:
                        cur.execute("ALTER TABLE llm_calls ADD COLUMN previous_response_id TEXT")
                    if "full_context" not in existing_columns:
                        cur.execute("ALTER TABLE llm_calls ADD COLUMN full_context BLOB")
                    if "outbound_diagnostics" not in existing_columns:
                        cur.execute("ALTER TABLE llm_calls ADD COLUMN outbound_diagnostics TEXT")
                    if "is_internal_relay" not in existing_columns:
                        cur.execute("ALTER TABLE llm_calls ADD COLUMN is_internal_relay INTEGER NOT NULL DEFAULT 0")
                    if "transport_status" not in existing_columns:
                        cur.execute("ALTER TABLE llm_calls ADD COLUMN transport_status TEXT")
                    if "transport_error" not in existing_columns:
                        cur.execute("ALTER TABLE llm_calls ADD COLUMN transport_error TEXT")
                    if "business_status" not in existing_columns:
                        cur.execute("ALTER TABLE llm_calls ADD COLUMN business_status TEXT")
                    if "business_error" not in existing_columns:
                        cur.execute("ALTER TABLE llm_calls ADD COLUMN business_error TEXT")

                conn.commit()
                self._llm_calls_schema_ready = True
            except Exception:
                try:
                    conn.rollback()
                except Exception:
                    pass
            finally:
                if self.postgresql:
                    self._pg_close(conn, cur)
                else:
                    self._sqlite_close(conn, cur)

    def _sqlite_conn(self, row_factory: bool = False):
        """获取 SQLite 连接，返回 (conn, cur)"""
        import sqlite3
        conn = sqlite3.connect(self.db_path)
        if row_factory:
            conn.row_factory = sqlite3.Row
        return conn, conn.cursor()

    def _sqlite_close(self, conn, cur, commit: bool = False):
        """关闭 SQLite 连接"""
        try:
            if commit:
                conn.commit()
        finally:
            try:
                cur.close()
            except Exception:
                pass
            conn.close()

    def _ensure_prompt_cache_affinity_table(self):
        """确保 Codex prompt cache 亲和关系表存在。"""
        if self._prompt_cache_affinity_schema_ready:
            return

        with self._prompt_cache_affinity_schema_lock:
            if self._prompt_cache_affinity_schema_ready:
                return

            conn, cur = self._pg_conn() if self.postgresql else self._sqlite_conn()
            try:
                if self.postgresql:
                    cur.execute("""
                        CREATE TABLE IF NOT EXISTS codex_prompt_cache_affinity (
                            account_id TEXT NOT NULL DEFAULT '',
                            prompt_cache_key TEXT NOT NULL,
                            session_id TEXT NOT NULL,
                            thread_id TEXT NOT NULL,
                            last_used_at DOUBLE PRECISION NOT NULL,
                            created_at TIMESTAMPTZ NOT NULL DEFAULT CURRENT_TIMESTAMP,
                            PRIMARY KEY (account_id, prompt_cache_key)
                        )
                    """)
                    cur.execute("""
                        CREATE INDEX IF NOT EXISTS
                        idx_codex_prompt_cache_affinity_last_used
                        ON codex_prompt_cache_affinity (last_used_at)
                    """)
                    conn.commit()
                else:
                    cur.execute("""
                        CREATE TABLE IF NOT EXISTS codex_prompt_cache_affinity (
                            account_id TEXT NOT NULL DEFAULT '',
                            prompt_cache_key TEXT NOT NULL,
                            session_id TEXT NOT NULL,
                            thread_id TEXT NOT NULL,
                            last_used_at REAL NOT NULL,
                            created_at TEXT NOT NULL DEFAULT CURRENT_TIMESTAMP,
                            PRIMARY KEY (account_id, prompt_cache_key)
                        )
                    """)
                    cur.execute("""
                        CREATE INDEX IF NOT EXISTS
                        idx_codex_prompt_cache_affinity_last_used
                        ON codex_prompt_cache_affinity (last_used_at)
                    """)
                    conn.commit()
                self._prompt_cache_affinity_schema_ready = True
            finally:
                if self.postgresql:
                    self._pg_close(conn, cur)
                else:
                    self._sqlite_close(conn, cur)

    def load_prompt_cache_affinity(self, min_last_used_at: float) -> list[dict]:
        """启动时读取仍在 TTL 内的 Codex prompt cache 亲和关系。"""
        self._ensure_prompt_cache_affinity_table()
        conn, cur = self._pg_conn() if self.postgresql else self._sqlite_conn()
        try:
            if self.postgresql:
                cur.execute("""
                    SELECT account_id, prompt_cache_key, session_id, thread_id, last_used_at
                    FROM codex_prompt_cache_affinity
                    WHERE last_used_at >= %s
                    ORDER BY last_used_at DESC
                """, (float(min_last_used_at),))
            else:
                cur.execute("""
                    SELECT account_id, prompt_cache_key, session_id, thread_id, last_used_at
                    FROM codex_prompt_cache_affinity
                    WHERE last_used_at >= ?
                    ORDER BY last_used_at DESC
                """, (float(min_last_used_at),))
            rows = cur.fetchall()
            return [
                {
                    "account_id": row[0],
                    "prompt_cache_key": row[1],
                    "session_id": row[2],
                    "thread_id": row[3],
                    "last_used_at": float(row[4]),
                }
                for row in rows
            ]
        finally:
            if self.postgresql:
                self._pg_close(conn, cur)
            else:
                self._sqlite_close(conn, cur)

    def _ensure_token_usage_history_table(self):
        """确保历史 Token 使用表存在，供每日汇总任务写入历史用量。"""
        if self._token_usage_history_schema_ready:
            return

        with self._token_usage_history_schema_lock:
            if self._token_usage_history_schema_ready:
                return

            conn, cur = self._pg_conn() if self.postgresql else self._sqlite_conn()
            try:
                if self.postgresql:
                    cur.execute("""
                        CREATE TABLE IF NOT EXISTS token_usage_history (
                            id SERIAL PRIMARY KEY,
                            usage_day DATE NOT NULL,
                            user_id INTEGER NOT NULL,
                            model TEXT NOT NULL,
                            call_count INTEGER NOT NULL,
                            cache_miss_tokens BIGINT NOT NULL,
                            cached_hit_tokens BIGINT NOT NULL,
                            tokens_output BIGINT NOT NULL
                        )
                    """)
                    cur.execute(
                        "CREATE UNIQUE INDEX IF NOT EXISTS "
                        "idx_token_usage_history_usage_day_user_model "
                        "ON token_usage_history (usage_day, user_id, model)"
                    )
                    conn.commit()
                else:
                    cur.execute("""
                        CREATE TABLE IF NOT EXISTS token_usage_history (
                            id INTEGER PRIMARY KEY AUTOINCREMENT,
                            usage_day TEXT NOT NULL,
                            user_id INTEGER NOT NULL,
                            model TEXT NOT NULL,
                            call_count INTEGER NOT NULL,
                            cache_miss_tokens INTEGER NOT NULL,
                            cached_hit_tokens INTEGER NOT NULL,
                            tokens_output INTEGER NOT NULL
                        )
                    """)
                    cur.execute(
                        "CREATE UNIQUE INDEX IF NOT EXISTS "
                        "idx_token_usage_history_usage_day_user_model "
                        "ON token_usage_history (usage_day, user_id, model)"
                    )
                    conn.commit()
                self._token_usage_history_schema_ready = True
            except Exception:
                try:
                    conn.rollback()
                except Exception:
                    pass
                raise
            finally:
                if self.postgresql:
                    self._pg_close(conn, cur)
                else:
                    self._sqlite_close(conn, cur)

    def upsert_prompt_cache_affinity(
        self,
        account_id: str,
        prompt_cache_key: str,
        session_id: str,
        thread_id: str,
        last_used_at: float,
    ):
        """异步同步一条新的或已替换的 Codex prompt cache 亲和关系。"""
        self._ensure_prompt_cache_affinity_table()
        conn, cur = self._pg_conn() if self.postgresql else self._sqlite_conn()
        try:
            if self.postgresql:
                cur.execute("""
                    INSERT INTO codex_prompt_cache_affinity (
                        account_id, prompt_cache_key, session_id, thread_id, last_used_at
                    ) VALUES (%s, %s, %s, %s, %s)
                    ON CONFLICT (account_id, prompt_cache_key)
                    DO UPDATE SET
                        session_id = EXCLUDED.session_id,
                        thread_id = EXCLUDED.thread_id,
                        last_used_at = EXCLUDED.last_used_at
                """, (
                    account_id, prompt_cache_key, session_id, thread_id, float(last_used_at)
                ))
            else:
                cur.execute("""
                    INSERT INTO codex_prompt_cache_affinity (
                        account_id, prompt_cache_key, session_id, thread_id, last_used_at
                    ) VALUES (?, ?, ?, ?, ?)
                    ON CONFLICT (account_id, prompt_cache_key)
                    DO UPDATE SET
                        session_id = excluded.session_id,
                        thread_id = excluded.thread_id,
                        last_used_at = excluded.last_used_at
                """, (
                    account_id, prompt_cache_key, session_id, thread_id, float(last_used_at)
                ))
        finally:
            if self.postgresql:
                self._pg_close(conn, cur, commit=True)
            else:
                self._sqlite_close(conn, cur, commit=True)

    def touch_prompt_cache_affinity(
        self,
        account_id: str,
        prompt_cache_key: str,
        last_used_at: float,
    ):
        """异步更新内存中仍在使用的亲和关系最后使用时间。"""
        self._ensure_prompt_cache_affinity_table()
        conn, cur = self._pg_conn() if self.postgresql else self._sqlite_conn()
        try:
            sql = (
                "UPDATE codex_prompt_cache_affinity SET last_used_at = %s "
                "WHERE account_id = %s AND prompt_cache_key = %s"
                if self.postgresql
                else
                "UPDATE codex_prompt_cache_affinity SET last_used_at = ? "
                "WHERE account_id = ? AND prompt_cache_key = ?"
            )
            cur.execute(sql, (float(last_used_at), account_id, prompt_cache_key))
        finally:
            if self.postgresql:
                self._pg_close(conn, cur, commit=True)
            else:
                self._sqlite_close(conn, cur, commit=True)

    def import_token_usage_history(self, usage_day: str) -> int:
        """按指定日期幂等重建历史 Token 使用汇总，避免空日志覆盖已有汇总。"""
        self._ensure_token_usage_history_table()
        usage_date = date.fromisoformat(usage_day)
        next_day = usage_date + timedelta(days=1)
        start_timestamp = f"{usage_date.isoformat()} 00:00:00"
        end_timestamp = f"{next_day.isoformat()} 00:00:00"

        conn, cur = self._pg_conn() if self.postgresql else self._sqlite_conn()
        try:
            if self.postgresql:
                cur.execute(
                    "SELECT pg_advisory_xact_lock(hashtext(%s))",
                    (f"token_usage_history:{usage_day}",),
                )
                cur.execute(
                    "SELECT user_id, original_model, COUNT(*), "
                    "COALESCE(SUM(cache_miss_tokens), 0), "
                    "COALESCE(SUM(cached_hit_tokens), 0), "
                    "COALESCE(SUM(tokens_output), 0) "
                    "FROM llm_calls "
                    "WHERE timestamp >= %s AND timestamp < %s "
                    "AND call_status <> 'failed' "
                    "AND user_id IS NOT NULL "
                    "GROUP BY user_id, original_model",
                    (start_timestamp, end_timestamp),
                )
                grouped_rows = cur.fetchall()
                cur.execute(
                    "SELECT usage_day, user_id, model, "
                    "SUM(call_count), SUM(cache_miss_tokens), "
                    "SUM(cached_hit_tokens), SUM(tokens_output) "
                    "FROM token_usage_history "
                    "WHERE usage_day = %s "
                    "GROUP BY usage_day, user_id, model",
                    (usage_day,),
                )
                history_rows = cur.fetchall()
            else:
                cur.execute("BEGIN IMMEDIATE")
                cur.execute(
                    "SELECT user_id, original_model, COUNT(*), "
                    "COALESCE(SUM(cache_miss_tokens), 0), "
                    "COALESCE(SUM(cached_hit_tokens), 0), "
                    "COALESCE(SUM(tokens_output), 0) "
                    "FROM llm_calls "
                    "WHERE timestamp >= ? AND timestamp < ? "
                    "AND call_status <> 'failed' "
                    "AND user_id IS NOT NULL "
                    "GROUP BY user_id, original_model",
                    (start_timestamp, end_timestamp),
                )
                grouped_rows = cur.fetchall()
                cur.execute(
                    "SELECT usage_day, user_id, model, "
                    "SUM(call_count), SUM(cache_miss_tokens), "
                    "SUM(cached_hit_tokens), SUM(tokens_output) "
                    "FROM token_usage_history "
                    "WHERE usage_day = ? "
                    "GROUP BY usage_day, user_id, model",
                    (usage_day,),
                )
                history_rows = cur.fetchall()

            source_values = sorted((
                row[0],
                row[1],
                row[2],
                row[3],
                row[4],
                row[5],
            ) for row in grouped_rows)
            history_values = sorted((
                row[1],
                row[2],
                row[3],
                row[4],
                row[5],
                row[6],
            ) for row in history_rows)

            if not source_values or source_values == history_values:
                conn.commit()
                return 0

            if self.postgresql:
                cur.execute(
                    "DELETE FROM token_usage_history WHERE usage_day = %s",
                    (usage_day,),
                )
                cur.executemany(
                    "INSERT INTO token_usage_history "
                    "(usage_day, user_id, model, call_count, cache_miss_tokens, cached_hit_tokens, tokens_output) "
                    "VALUES (%s, %s, %s, %s, %s, %s, %s)",
                    [(
                        usage_day,
                        row[0],
                        row[1],
                        row[2],
                        row[3],
                        row[4],
                        row[5],
                    ) for row in grouped_rows],
                )
            else:
                cur.execute(
                    "DELETE FROM token_usage_history WHERE usage_day = ?",
                    (usage_day,),
                )
                cur.executemany(
                    "INSERT INTO token_usage_history "
                    "(usage_day, user_id, model, call_count, cache_miss_tokens, cached_hit_tokens, tokens_output) "
                    "VALUES (?, ?, ?, ?, ?, ?, ?)",
                    [(
                        usage_day,
                        row[0],
                        row[1],
                        row[2],
                        row[3],
                        row[4],
                        row[5],
                    ) for row in grouped_rows],
                )

            conn.commit()
            return len(grouped_rows)
        except Exception:
            conn.rollback()
            raise
        finally:
            if self.postgresql:
                self._pg_close(conn, cur)
            else:
                self._sqlite_close(conn, cur)

    def close(self):
        """释放底层连接资源。"""
        if self._pg_pool is not None:
            self._pg_pool.closeall()

    # ========== 异步方法 ==========

    async def _get_pg_conn(self):
        """获取PostgreSQL连接"""
        import asyncpg
        return await asyncpg.connect(
            host=self.postgresql.host,
            port=self.postgresql.port,
            user=self.postgresql.user,
            password=self.postgresql.password,
            database=self.postgresql.dbname
        )

    async def initialize(self):
        """初始化数据库表"""
        if self._initialized:
            return

        if self._use_postgres:
            conn = await self._get_pg_conn()
            try:
                await conn.execute("""
                    CREATE TABLE IF NOT EXISTS llm_calls (
                        id SERIAL PRIMARY KEY,
                        call_id TEXT NOT NULL UNIQUE,
                        timestamp TEXT NOT NULL,
                        url TEXT NOT NULL,
                        is_internal_relay INTEGER NOT NULL DEFAULT 0,
                        method TEXT,
                        -- 业务传输类型区分 HTTP 与 WebSocket；历史记录迁移后保持 NULL。
                        transport_type TEXT,
                        request_headers JSON,
                        request_body BYTEA,
                        -- 最终发往上游模型的请求体大小，使用十进制 MB。
                        upstream_request_size_mb REAL,
                        response_headers JSON,
                        response_body BYTEA,
                        final_responses_body BYTEA,
                        call_status TEXT,
                        last_activity_at TEXT,
                        duration_ms INTEGER,
                        tokens_input INTEGER,
                        tokens_output INTEGER,
                        token_source TEXT,
                        stream_type TEXT,
                        first_token_ms INTEGER,
                        original_model TEXT,
                        overridden_model TEXT,
                        user_id INTEGER,
                        api_key_id INTEGER,
                        previous_response_id TEXT,
                        full_context BYTEA,
                        outbound_diagnostics JSON
                    )
                """)
                await conn.execute("""
                    CREATE TABLE IF NOT EXISTS token_usage_history (
                        id SERIAL PRIMARY KEY,
                        usage_day DATE NOT NULL,
                        user_id INTEGER NOT NULL,
                        model TEXT NOT NULL,
                        call_count INTEGER NOT NULL,
                        cache_miss_tokens BIGINT NOT NULL,
                        cached_hit_tokens BIGINT NOT NULL,
                        tokens_output BIGINT NOT NULL
                    )
                """)
            finally:
                await conn.close()
        else:
            import aiosqlite
            db_dir = Path(self.db_path).parent
            if str(db_dir) != "." and not db_dir.exists():
                db_dir.mkdir(parents=True, exist_ok=True)
            async with aiosqlite.connect(self.db_path) as db:
                await db.execute("""
                    CREATE TABLE IF NOT EXISTS llm_calls (
                        id INTEGER PRIMARY KEY AUTOINCREMENT,
                        call_id TEXT NOT NULL UNIQUE,
                        timestamp TEXT NOT NULL,
                        url TEXT NOT NULL,
                        is_internal_relay INTEGER NOT NULL DEFAULT 0,
                        method TEXT,
                        -- 业务传输类型区分 HTTP 与 WebSocket；历史记录迁移后保持 NULL。
                        transport_type TEXT,
                        request_headers TEXT,
                        request_body BLOB,
                        -- 最终发往上游模型的请求体大小，使用十进制 MB。
                        upstream_request_size_mb REAL,
                        response_headers TEXT,
                        response_body BLOB,
                        final_responses_body BLOB,
                        call_status TEXT,
                        last_activity_at TEXT,
                        duration_ms INTEGER,
                        tokens_input INTEGER,
                        tokens_output INTEGER,
                        token_source TEXT,
                        stream_type TEXT,
                        first_token_ms INTEGER,
                        original_model TEXT,
                        overridden_model TEXT,
                        user_id INTEGER,
                        api_key_id INTEGER,
                        previous_response_id TEXT,
                        full_context BLOB,
                        outbound_diagnostics TEXT
                    )
                """)
                await db.execute("""
                    CREATE TABLE IF NOT EXISTS token_usage_history (
                        id INTEGER PRIMARY KEY AUTOINCREMENT,
                        usage_day TEXT NOT NULL,
                        user_id INTEGER NOT NULL,
                        model TEXT NOT NULL,
                        call_count INTEGER NOT NULL,
                        cache_miss_tokens INTEGER NOT NULL,
                        cached_hit_tokens INTEGER NOT NULL,
                        tokens_output INTEGER NOT NULL
                    )
                """)
                await db.commit()

        self._initialized = True

    async def save_call(
        self,
        call_id: str,
        timestamp: str,
        url: str,
        method: str,
        request_headers: dict,
        request_body: str,
        response_headers: dict,
        response_body: str,
        duration_ms: int,
        tokens_input: int,
        tokens_output: int,
        token_source: str,
        stream_type: str = "non_stream",
        first_token_ms: Optional[int] = None,
        original_model: str = None,
        overridden_model: str = None,
        final_responses_body: Optional[str] = None,
        call_status: Optional[str] = None,
        cached_hit_tokens: Optional[int] = None,
        cache_miss_tokens: Optional[int] = None,
        tokens_per_second: Optional[float] = None,
        outbound_diagnostics: Optional[dict] = None,
        is_internal_relay: int = 0,
    ):
        """保存一次LLM调用记录"""
        await self.initialize()
        self._ensure_llm_calls_schema_extensions()

        if self._use_postgres:
            conn = await self._get_pg_conn()
            try:
                await conn.execute("""
                    INSERT INTO llm_calls (
                        call_id, timestamp, url, method,
                        request_headers, request_body,
                        response_headers, response_body, final_responses_body, call_status,
                        duration_ms, tokens_input, tokens_output, cached_hit_tokens, cache_miss_tokens, tokens_per_second, token_source,
                        stream_type, first_token_ms,
                        original_model, overridden_model, outbound_diagnostics, is_internal_relay
                    ) VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11, $12, $13, $14, $15, $16, $17, $18, $19, $20, $21, $22, $23)
                """,
                    call_id, timestamp, url, method,
                    json.dumps(request_headers, ensure_ascii=False),
                    compress_body(request_body),
                    json.dumps(response_headers, ensure_ascii=False),
                    compress_body(response_body),
                    compress_body(final_responses_body),
                    call_status,
                    duration_ms, tokens_input, tokens_output, cached_hit_tokens, cache_miss_tokens, tokens_per_second, token_source,
                    stream_type, first_token_ms,
                    original_model, overridden_model,
                    json.dumps(outbound_diagnostics, ensure_ascii=False)
                    if outbound_diagnostics is not None else None,
                    is_internal_relay,
                )
            finally:
                await conn.close()
        else:
            import aiosqlite
            async with aiosqlite.connect(self.db_path) as db:
                await db.execute("""
                    INSERT INTO llm_calls (
                        call_id, timestamp, url, method,
                        request_headers, request_body,
                        response_headers, response_body, final_responses_body, call_status,
                        duration_ms, tokens_input, tokens_output, cached_hit_tokens, cache_miss_tokens, tokens_per_second, token_source,
                        stream_type, first_token_ms,
                        original_model, overridden_model, outbound_diagnostics, is_internal_relay
                    ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
                """, (
                    call_id, timestamp, url, method,
                    json.dumps(request_headers, ensure_ascii=False),
                    compress_body(request_body),
                    json.dumps(response_headers, ensure_ascii=False),
                    compress_body(response_body),
                    compress_body(final_responses_body),
                    call_status,
                    duration_ms, tokens_input, tokens_output, cached_hit_tokens, cache_miss_tokens, tokens_per_second, token_source,
                    stream_type, first_token_ms,
                    original_model, overridden_model,
                    json.dumps(outbound_diagnostics, ensure_ascii=False)
                    if outbound_diagnostics is not None else None,
                    is_internal_relay,
                ))
                await db.commit()

    @staticmethod
    def _decode_call(row: dict) -> dict:
        for field in BODY_FIELDS:
            if field in row:
                row[field] = decompress_body(row[field])
        return row

    async def get_calls(self, limit: int = 100, offset: int = 0) -> list:
        """查询调用记录"""
        await self.initialize()
        self._ensure_llm_calls_schema_extensions()

        if self._use_postgres:
            conn = await self._get_pg_conn()
            try:
                rows = await conn.fetch("""
                    SELECT * FROM llm_calls
                    WHERE is_internal_relay = 0
                    ORDER BY timestamp DESC
                    LIMIT $1 OFFSET $2
                """, limit, offset)
                return [self._decode_call(dict(r)) for r in rows]
            finally:
                await conn.close()
        else:
            import aiosqlite
            async with aiosqlite.connect(self.db_path) as db:
                db.row_factory = aiosqlite.Row
                async with db.execute("""
                    SELECT * FROM llm_calls
                    WHERE is_internal_relay = 0
                    ORDER BY timestamp DESC
                    LIMIT ? OFFSET ?
                """, (limit, offset)) as cursor:
                    rows = await cursor.fetchall()
                    return [self._decode_call(dict(row)) for row in rows]

    async def get_call_count(self) -> int:
        """获取总调用次数"""
        await self.initialize()
        self._ensure_llm_calls_schema_extensions()

        if self._use_postgres:
            conn = await self._get_pg_conn()
            try:
                row = await conn.fetchrow("SELECT COUNT(*) FROM llm_calls WHERE is_internal_relay = 0")
                return row["count"] if row else 0
            finally:
                await conn.close()
        else:
            import aiosqlite
            async with aiosqlite.connect(self.db_path) as db:
                async with db.execute("SELECT COUNT(*) FROM llm_calls WHERE is_internal_relay = 0") as cursor:
                    row = await cursor.fetchone()
                    return row[0] if row else 0

    # ========== 认证相关方法（同步，供 proxy 和 console_api 调用） ==========

    def init_auth_tables(self, is_pg: bool = False, cur=None, conn=None):
        """初始化认证表（同步，启动时调用）"""
        # users 表
        if is_pg:
            cur.execute("""
                CREATE TABLE IF NOT EXISTS users (
                    id SERIAL PRIMARY KEY,
                    email VARCHAR(255) UNIQUE NOT NULL,
                    password_hash VARCHAR(255) NOT NULL,
                    created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
                    last_login_at TIMESTAMP
                )
            """)
            cur.execute("""
                CREATE TABLE IF NOT EXISTS api_keys (
                    id SERIAL PRIMARY KEY,
                    user_id INTEGER NOT NULL REFERENCES users(id),
                    name VARCHAR(100) NOT NULL,
                    key VARCHAR(64) UNIQUE NOT NULL,
                    expires_at DATE NOT NULL,
                    created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
                    is_active BOOLEAN DEFAULT true
                )
            """)
            # llm_calls 表增加 user_id 和 api_key_id 字段
            try:
                cur.execute("ALTER TABLE llm_calls ADD COLUMN user_id INTEGER")
            except Exception:
                pass  # 字段已存在
            try:
                cur.execute("ALTER TABLE llm_calls ADD COLUMN api_key_id INTEGER")
            except Exception:
                pass
            try:
                cur.execute("ALTER TABLE llm_calls ADD COLUMN final_responses_body BYTEA")
            except Exception:
                pass
            try:
                cur.execute("ALTER TABLE llm_calls ADD COLUMN call_status TEXT")
            except Exception:
                pass
            conn.commit()
        else:
            import sqlite3
            # 用默认连接创建
            db_conn = sqlite3.connect(self.db_path)
            db_cur = db_conn.cursor()
            db_cur.execute("""
                CREATE TABLE IF NOT EXISTS users (
                    id INTEGER PRIMARY KEY AUTOINCREMENT,
                    email TEXT UNIQUE NOT NULL,
                    password_hash TEXT NOT NULL,
                    created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
                    last_login_at TIMESTAMP
                )
            """)
            db_cur.execute("""
                CREATE TABLE IF NOT EXISTS api_keys (
                    id INTEGER PRIMARY KEY AUTOINCREMENT,
                    user_id INTEGER NOT NULL REFERENCES users(id),
                    name TEXT NOT NULL,
                    key TEXT UNIQUE NOT NULL,
                    expires_at DATE NOT NULL,
                    created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
                    is_active INTEGER DEFAULT 1
                )
            """)
            try:
                db_cur.execute("ALTER TABLE llm_calls ADD COLUMN user_id INTEGER")
            except Exception:
                pass
            try:
                db_cur.execute("ALTER TABLE llm_calls ADD COLUMN api_key_id INTEGER")
            except Exception:
                pass
            try:
                db_cur.execute("ALTER TABLE llm_calls ADD COLUMN final_responses_body BLOB")
            except Exception:
                pass
            try:
                db_cur.execute("ALTER TABLE llm_calls ADD COLUMN call_status TEXT")
            except Exception:
                pass
            db_conn.commit()
            db_conn.close()

    def create_user(self, email: str, password_hash: str) -> int:
        """创建用户，返回用户ID"""
        if self.postgresql:
            conn, cur = self._pg_conn()
            try:
                cur.execute("INSERT INTO users (email, password_hash) VALUES (%s, %s) RETURNING id",
                           (email, password_hash))
                return cur.fetchone()[0]
            finally:
                self._pg_close(conn, cur, commit=True)
        else:
            conn, cur = self._sqlite_conn()
            try:
                cur.execute("INSERT INTO users (email, password_hash) VALUES (?, ?)",
                           (email, password_hash))
                return cur.lastrowid
            finally:
                self._sqlite_close(conn, cur, commit=True)

    def find_user_by_email(self, email: str) -> Optional[dict]:
        """根据邮箱查找用户"""
        if self.postgresql:
            conn, cur = self._pg_conn()
            try:
                cur.execute("SELECT id, email, password_hash, created_at, last_login_at FROM users WHERE email = %s", (email,))
                row = cur.fetchone()
                if row:
                    return {"id": row[0], "email": row[1], "password_hash": row[2],
                            "created_at": row[3], "last_login_at": row[4]}
                return None
            finally:
                self._pg_close(conn, cur)
        else:
            conn, cur = self._sqlite_conn(row_factory=True)
            try:
                cur.execute("SELECT * FROM users WHERE email = ?", (email,))
                row = cur.fetchone()
                return dict(row) if row else None
            finally:
                self._sqlite_close(conn, cur)

    def update_last_login(self, user_id: int):
        """更新最后登录时间"""
        from datetime import datetime
        now = datetime.now()
        if self.postgresql:
            conn, cur = self._pg_conn()
            try:
                cur.execute("UPDATE users SET last_login_at = %s WHERE id = %s", (now, user_id))
            finally:
                self._pg_close(conn, cur, commit=True)
        else:
            conn, cur = self._sqlite_conn()
            try:
                cur.execute("UPDATE users SET last_login_at = ? WHERE id = ?", (now.isoformat(), user_id))
            finally:
                self._sqlite_close(conn, cur, commit=True)

    def update_user_password(self, user_id: int, password_hash: str) -> bool:
        """更新用户密码，返回是否更新成功"""
        if self.postgresql:
            conn, cur = self._pg_conn()
            try:
                cur.execute("UPDATE users SET password_hash = %s WHERE id = %s", (password_hash, user_id))
                return cur.rowcount > 0
            finally:
                self._pg_close(conn, cur, commit=True)
        else:
            conn, cur = self._sqlite_conn()
            try:
                cur.execute("UPDATE users SET password_hash = ? WHERE id = ?", (password_hash, user_id))
                return cur.rowcount > 0
            finally:
                self._sqlite_close(conn, cur, commit=True)

    def get_user_count(self) -> int:
        """获取用户总数"""
        if self.postgresql:
            conn, cur = self._pg_conn()
            try:
                cur.execute("SELECT COUNT(*) FROM users")
                return cur.fetchone()[0]
            finally:
                self._pg_close(conn, cur)
        else:
            conn, cur = self._sqlite_conn()
            try:
                cur.execute("SELECT COUNT(*) FROM users")
                return cur.fetchone()[0]
            finally:
                self._sqlite_close(conn, cur)

    def create_api_key(self, user_id: int, name: str, key: str, expires_at: date) -> int:
        """创建 API Key，返回 Key ID"""
        if self.postgresql:
            conn, cur = self._pg_conn()
            try:
                cur.execute(
                    "INSERT INTO api_keys (user_id, name, key, expires_at) VALUES (%s, %s, %s, %s) RETURNING id",
                    (user_id, name, key, expires_at)
                )
                return cur.fetchone()[0]
            finally:
                self._pg_close(conn, cur, commit=True)
        else:
            conn, cur = self._sqlite_conn()
            try:
                cur.execute(
                    "INSERT INTO api_keys (user_id, name, key, expires_at) VALUES (?, ?, ?, ?)",
                    (user_id, name, key, expires_at.isoformat())
                )
                return cur.lastrowid
            finally:
                self._sqlite_close(conn, cur, commit=True)

    def get_api_keys_by_user(self, user_id: int) -> list:
        """获取用户的 API Key 列表"""
        if self.postgresql:
            conn, cur = self._pg_conn()
            try:
                cur.execute(
                    "SELECT id, name, key, expires_at, created_at, is_active "
                    "FROM api_keys WHERE user_id = %s ORDER BY created_at DESC",
                    (user_id,)
                )
                rows = cur.fetchall()
                return [
                    {"id": r[0], "name": r[1], "key": r[2],
                     "expires_at": r[3].isoformat() if r[3] else None,
                     "created_at": r[4].isoformat() if r[4] else None,
                     "is_active": r[5]}
                    for r in rows
                ]
            finally:
                self._pg_close(conn, cur)
        else:
            conn, cur = self._sqlite_conn(row_factory=True)
            try:
                cur.execute(
                    "SELECT id, name, key, expires_at, created_at, is_active "
                    "FROM api_keys WHERE user_id = ? ORDER BY created_at DESC",
                    (user_id,)
                )
                return [dict(r) for r in cur.fetchall()]
            finally:
                self._sqlite_close(conn, cur)

    def update_api_key(
        self,
        user_id: int,
        key_id: int,
        name: str = None,
        expires_at: date = None,
        is_active: bool = None,
    ) -> bool:
        """更新 API Key 基础属性（名称/过期时间/启用状态）。"""
        fields = []
        params = []

        if name is not None:
            fields.append("name = %s" if self.postgresql else "name = ?")
            params.append(name)
        if expires_at is not None:
            fields.append("expires_at = %s" if self.postgresql else "expires_at = ?")
            params.append(expires_at if self.postgresql else expires_at.isoformat())
        if is_active is not None:
            fields.append("is_active = %s" if self.postgresql else "is_active = ?")
            params.append(is_active if self.postgresql else int(is_active))

        if not fields:
            return False

        sql = (
            f"UPDATE api_keys SET {', '.join(fields)} WHERE id = %s AND user_id = %s"
            if self.postgresql
            else f"UPDATE api_keys SET {', '.join(fields)} WHERE id = ? AND user_id = ?"
        )
        params.extend([key_id, user_id])

        if self.postgresql:
            conn, cur = self._pg_conn()
            try:
                cur.execute(sql, tuple(params))
                return cur.rowcount > 0
            finally:
                self._pg_close(conn, cur, commit=True)
        else:
            conn, cur = self._sqlite_conn()
            try:
                cur.execute(sql, tuple(params))
                return cur.rowcount > 0
            finally:
                self._sqlite_close(conn, cur, commit=True)

    def verify_api_key(self, key: str) -> Optional[dict]:
        """验证 API Key，返回 {id, user_id} 或 None"""
        from datetime import date
        self._ensure_hot_path_indexes()
        today = date.today().isoformat()
        if self.postgresql:
            conn, cur = self._pg_conn()
            try:
                cur.execute(
                    "SELECT id, user_id FROM api_keys "
                    "WHERE key = %s AND is_active = true AND expires_at >= %s",
                    (key, today)
                )
                row = cur.fetchone()
                return {"id": row[0], "user_id": row[1]} if row else None
            finally:
                self._pg_close(conn, cur)
        else:
            conn, cur = self._sqlite_conn()
            try:
                cur.execute(
                    "SELECT id, user_id FROM api_keys "
                    "WHERE key = ? AND is_active = 1 AND expires_at >= ?",
                    (key, today)
                )
                row = cur.fetchone()
                return {"id": row[0], "user_id": row[1]} if row else None
            finally:
                self._sqlite_close(conn, cur)

    def delete_api_key(self, user_id: int, key_id: int) -> bool:
        """删除 API Key"""
        if self.postgresql:
            conn, cur = self._pg_conn()
            try:
                cur.execute("DELETE FROM api_keys WHERE id = %s AND user_id = %s", (key_id, user_id))
                return cur.rowcount > 0
            finally:
                self._pg_close(conn, cur, commit=True)
        else:
            conn, cur = self._sqlite_conn()
            try:
                cur.execute("DELETE FROM api_keys WHERE id = ? AND user_id = ?", (key_id, user_id))
                return cur.rowcount > 0
            finally:
                self._sqlite_close(conn, cur, commit=True)

    def save_call_with_user(
        self,
        call_id: str, timestamp: str, url: str, method: str,
        request_headers: dict, request_body: str,
        response_headers: dict, response_body: str,
        duration_ms: int, tokens_input: int, tokens_output: int, token_source: str,
        stream_type: str = "non_stream", first_token_ms: Optional[int] = None,
        original_model: str = None, overridden_model: str = None,
        user_id: Optional[int] = None, api_key_id: Optional[int] = None,
        previous_response_id: Optional[str] = None, full_context: Optional[str] = None,
        final_responses_body: Optional[str] = None,
        call_status: Optional[str] = None,
        cached_hit_tokens: Optional[int] = None,
        cache_miss_tokens: Optional[int] = None,
        tokens_per_second: Optional[float] = None,
        upstream_request_size_mb: Optional[float] = None,
        outbound_diagnostics: Optional[dict] = None,
        is_internal_relay: int = 0,
        last_activity_at: Optional[str] = None,
        transport_status: Optional[str] = None,
        transport_error: Optional[str] = None,
        business_status: Optional[str] = None,
        business_error: Optional[str] = None,
        transport_type: Optional[str] = "http",
    ):
        """保存带用户和 API Key 关联的调用记录，并记录 HTTP 或 WebSocket 传输方式。"""
        self._ensure_llm_calls_schema_extensions()
        self._ensure_hot_path_indexes()
        args = (
            call_id, timestamp, url, method, transport_type,
            json.dumps(request_headers, ensure_ascii=False),
            compress_body(request_body),
            json.dumps(response_headers, ensure_ascii=False),
            compress_body(response_body),
            compress_body(final_responses_body),
            call_status,
            duration_ms, tokens_input, tokens_output, cached_hit_tokens, cache_miss_tokens, tokens_per_second, upstream_request_size_mb, token_source,
            stream_type, first_token_ms,
            original_model, overridden_model, user_id, api_key_id,
            previous_response_id, compress_body(full_context),
            json.dumps(outbound_diagnostics, ensure_ascii=False)
            if outbound_diagnostics is not None else None,
            is_internal_relay,
            last_activity_at,
            transport_status, transport_error, business_status, business_error,
        )
        if self.postgresql:
            conn, cur = self._pg_conn()
            try:
                cur.execute("""
                    INSERT INTO llm_calls (
                        call_id, timestamp, url, method, transport_type,
                        request_headers, request_body,
                        response_headers, response_body, final_responses_body, call_status,
                        duration_ms, tokens_input, tokens_output, cached_hit_tokens, cache_miss_tokens, tokens_per_second, upstream_request_size_mb, token_source,
                        stream_type, first_token_ms,
                        original_model, overridden_model, user_id, api_key_id,
                        previous_response_id, full_context, outbound_diagnostics, is_internal_relay, last_activity_at,
                        transport_status, transport_error, business_status, business_error
                    ) VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s)
                """, args)
            finally:
                self._pg_close(conn, cur, commit=True)
        else:
            conn, cur = self._sqlite_conn()
            try:
                cur.execute("""
                    INSERT INTO llm_calls (
                        call_id, timestamp, url, method, transport_type,
                        request_headers, request_body,
                        response_headers, response_body, final_responses_body, call_status,
                        duration_ms, tokens_input, tokens_output, cached_hit_tokens, cache_miss_tokens, tokens_per_second, upstream_request_size_mb, token_source,
                        stream_type, first_token_ms,
                        original_model, overridden_model, user_id, api_key_id,
                        previous_response_id, full_context, outbound_diagnostics, is_internal_relay, last_activity_at,
                        transport_status, transport_error, business_status, business_error
                    ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
                """, args)
            finally:
                self._sqlite_close(conn, cur, commit=True)

    def start_call_with_user(
        self,
        call_id: str, timestamp: str, url: str, method: str,
        request_headers: dict, request_body: str, stream_type: str,
        original_model: str, overridden_model: str,
        user_id: Optional[int], api_key_id: Optional[int],
        previous_response_id: Optional[str], last_activity_at: Optional[str],
        is_internal_relay: int = 0,
        transport_type: str = "http",
        upstream_request_size_mb: Optional[float] = None,
    ):
        """创建进行中调用记录，并保存请求的 HTTP 或 WebSocket 传输方式。"""
        self._ensure_llm_calls_schema_extensions()
        self._ensure_hot_path_indexes()
        args = (
            call_id, timestamp, url, method, transport_type,
            json.dumps(request_headers, ensure_ascii=False), compress_body(request_body),
            json.dumps({}, ensure_ascii=False), compress_body(""), None, "in_progress",
            0, None, None, None, None, None, None,
            stream_type, None, original_model, overridden_model,
            user_id, api_key_id, previous_response_id, None, None,
            is_internal_relay, last_activity_at, upstream_request_size_mb,
        )
        if self.postgresql:
            conn, cur = self._pg_conn()
            try:
                cur.execute("""
                    INSERT INTO llm_calls (
                        call_id, timestamp, url, method, transport_type,
                        request_headers, request_body,
                        response_headers, response_body, final_responses_body, call_status,
                        duration_ms, tokens_input, tokens_output, cached_hit_tokens, cache_miss_tokens, tokens_per_second, token_source,
                        stream_type, first_token_ms,
                        original_model, overridden_model, user_id, api_key_id,
                        previous_response_id, full_context, outbound_diagnostics,
                        is_internal_relay, last_activity_at, upstream_request_size_mb
                    ) VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s)
                    ON CONFLICT (call_id) DO NOTHING
                """, args)
            finally:
                self._pg_close(conn, cur, commit=True)
        else:
            conn, cur = self._sqlite_conn()
            try:
                cur.execute("""
                    INSERT OR IGNORE INTO llm_calls (
                        call_id, timestamp, url, method, transport_type,
                        request_headers, request_body,
                        response_headers, response_body, final_responses_body, call_status,
                        duration_ms, tokens_input, tokens_output, cached_hit_tokens, cache_miss_tokens, tokens_per_second, token_source,
                        stream_type, first_token_ms,
                        original_model, overridden_model, user_id, api_key_id,
                        previous_response_id, full_context, outbound_diagnostics,
                        is_internal_relay, last_activity_at, upstream_request_size_mb
                    ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
                """, args)
            finally:
                self._sqlite_close(conn, cur, commit=True)

    def update_call_fields(self, call_id: str, fields: dict) -> bool:
        """按允许字段更新仍在进行中的 LLM 调用活动记录。"""
        allowed_fields = {"duration_ms", "last_activity_at", "first_token_ms"}
        unknown_fields = set(fields) - allowed_fields
        if unknown_fields:
            raise ValueError("Unsupported llm_calls fields")

        update_fields = {
            field_name: field_value
            for field_name, field_value in fields.items()
            if field_value is not None
        }
        if not update_fields:
            return False

        field_names = tuple(update_fields)
        field_values = tuple(update_fields.values())
        if self.postgresql:
            conn, cur = self._pg_conn()
            try:
                set_clause = ", ".join(
                    f"{field_name} = %s" for field_name in field_names
                )
                cur.execute(
                    f"UPDATE llm_calls SET {set_clause} "
                    "WHERE call_id = %s AND call_status = 'in_progress'",
                    field_values + (call_id,),
                )
                return cur.rowcount > 0
            finally:
                self._pg_close(conn, cur, commit=True)
        else:
            conn, cur = self._sqlite_conn()
            try:
                set_clause = ", ".join(
                    f"{field_name} = ?" for field_name in field_names
                )
                cur.execute(
                    f"UPDATE llm_calls SET {set_clause} "
                    "WHERE call_id = ? AND call_status = 'in_progress'",
                    field_values + (call_id,),
                )
                return cur.rowcount > 0
            finally:
                self._sqlite_close(conn, cur, commit=True)

    def update_call_activity(
        self,
        call_id: str,
        duration_ms: int,
        last_activity_at: str,
        first_token_ms: Optional[int] = None,
    ) -> bool:
        """更新进行中流式调用的运行耗时、最近活动时间和可用首字耗时。"""
        fields = {
            "duration_ms": duration_ms,
            "last_activity_at": last_activity_at,
            "first_token_ms": first_token_ms,
        }
        return self.update_call_fields(call_id, fields)

    def update_call_request_size(self, call_id: str, upstream_request_size_mb: Optional[float]):
        """更新 WebSocket 调用最终发往上游的数据帧大小。"""
        if self.postgresql:
            conn, cur = self._pg_conn()
            try:
                cur.execute(
                    "UPDATE llm_calls SET upstream_request_size_mb = %s WHERE call_id = %s",
                    (upstream_request_size_mb, call_id),
                )
            finally:
                self._pg_close(conn, cur, commit=True)
        else:
            conn, cur = self._sqlite_conn()
            try:
                cur.execute(
                    "UPDATE llm_calls SET upstream_request_size_mb = ? WHERE call_id = ?",
                    (upstream_request_size_mb, call_id),
                )
            finally:
                self._sqlite_close(conn, cur, commit=True)

    def finalize_in_progress_call(
        self,
        call_id: str,
        duration_ms: int,
        last_activity_at: str,
        call_status: str,
        transport_status: str,
        transport_error: str,
        business_status: str,
        business_error: str,
    ) -> bool:
        """将指定且仍在进行中的调用记录同步更新为最终状态。"""
        if self.postgresql:
            conn, cur = self._pg_conn()
            try:
                cur.execute(
                    "UPDATE llm_calls SET duration_ms = %s, last_activity_at = %s, "
                    "call_status = %s, transport_status = %s, transport_error = %s, "
                    "business_status = %s, business_error = %s "
                    "WHERE call_id = %s AND call_status = 'in_progress'",
                    (
                        duration_ms,
                        last_activity_at,
                        call_status,
                        transport_status,
                        transport_error,
                        business_status,
                        business_error,
                        call_id,
                    ),
                )
                return cur.rowcount > 0
            finally:
                self._pg_close(conn, cur, commit=True)
        conn, cur = self._sqlite_conn()
        try:
            cur.execute(
                "UPDATE llm_calls SET duration_ms = ?, last_activity_at = ?, "
                "call_status = ?, transport_status = ?, transport_error = ?, "
                "business_status = ?, business_error = ? "
                "WHERE call_id = ? AND call_status = 'in_progress'",
                (
                    duration_ms,
                    last_activity_at,
                    call_status,
                    transport_status,
                    transport_error,
                    business_status,
                    business_error,
                    call_id,
                ),
            )
            return cur.rowcount > 0
        finally:
            self._sqlite_close(conn, cur, commit=True)

    def finalize_call_with_user(
        self,
        call_id: str, timestamp: str, url: str, method: str,
        request_headers: dict, request_body: str,
        response_headers: dict, response_body: str,
        duration_ms: int, tokens_input: int, tokens_output: int, token_source: str,
        stream_type: str = "non_stream", first_token_ms: Optional[int] = None,
        original_model: str = None, overridden_model: str = None,
        user_id: Optional[int] = None, api_key_id: Optional[int] = None,
        previous_response_id: Optional[str] = None, full_context: Optional[str] = None,
        final_responses_body: Optional[str] = None,
        call_status: Optional[str] = None,
        cached_hit_tokens: Optional[int] = None,
        cache_miss_tokens: Optional[int] = None,
        tokens_per_second: Optional[float] = None,
        outbound_diagnostics: Optional[dict] = None,
        is_internal_relay: int = 0,
        last_activity_at: Optional[str] = None,
        transport_status: Optional[str] = None,
        transport_error: Optional[str] = None,
        business_status: Optional[str] = None,
        business_error: Optional[str] = None,
        transport_type: Optional[str] = "http",
        upstream_request_size_mb: Optional[float] = None,
    ):
        """按 call_id 完成调用记录并保存传输方式，开始记录不存在时回退插入最终记录。"""
        self._ensure_llm_calls_schema_extensions()
        self._ensure_hot_path_indexes()
        args = (
            url, method,
            json.dumps(request_headers, ensure_ascii=False), compress_body(request_body),
            json.dumps(response_headers, ensure_ascii=False), compress_body(response_body),
            compress_body(final_responses_body), call_status, duration_ms,
            tokens_input, tokens_output, cached_hit_tokens, cache_miss_tokens,
            tokens_per_second, token_source, stream_type, first_token_ms,
            original_model, overridden_model, user_id, api_key_id,
            previous_response_id, compress_body(full_context),
            json.dumps(outbound_diagnostics, ensure_ascii=False)
            if outbound_diagnostics is not None else None,
            is_internal_relay, last_activity_at,
            transport_status, transport_error, business_status, business_error,
            transport_type, upstream_request_size_mb,
            call_id,
        )
        updated = False
        if self.postgresql:
            conn, cur = self._pg_conn()
            try:
                cur.execute("""
                    UPDATE llm_calls SET
                        url = %s, method = %s, request_headers = %s, request_body = %s,
                        response_headers = %s, response_body = %s, final_responses_body = %s,
                        call_status = %s, duration_ms = %s, tokens_input = %s, tokens_output = %s,
                        cached_hit_tokens = %s, cache_miss_tokens = %s, tokens_per_second = %s,
                        token_source = %s, stream_type = %s, first_token_ms = %s,
                        original_model = %s, overridden_model = %s, user_id = %s, api_key_id = %s,
                        previous_response_id = %s, full_context = %s, outbound_diagnostics = %s,
                        is_internal_relay = %s, last_activity_at = %s,
                        transport_status = %s, transport_error = %s,
                        business_status = %s, business_error = %s,
                        transport_type = %s, upstream_request_size_mb = %s
                    WHERE call_id = %s
                """, args)
                updated = cur.rowcount > 0
            finally:
                self._pg_close(conn, cur, commit=True)
        else:
            conn, cur = self._sqlite_conn()
            try:
                cur.execute("""
                    UPDATE llm_calls SET
                        url = ?, method = ?, request_headers = ?, request_body = ?,
                        response_headers = ?, response_body = ?, final_responses_body = ?,
                        call_status = ?, duration_ms = ?, tokens_input = ?, tokens_output = ?,
                        cached_hit_tokens = ?, cache_miss_tokens = ?, tokens_per_second = ?,
                        token_source = ?, stream_type = ?, first_token_ms = ?,
                        original_model = ?, overridden_model = ?, user_id = ?, api_key_id = ?,
                        previous_response_id = ?, full_context = ?, outbound_diagnostics = ?,
                        is_internal_relay = ?, last_activity_at = ?,
                        transport_status = ?, transport_error = ?,
                        business_status = ?, business_error = ?,
                        transport_type = ?, upstream_request_size_mb = ?
                    WHERE call_id = ?
                """, args)
                updated = cur.rowcount > 0
            finally:
                self._sqlite_close(conn, cur, commit=True)

        if not updated:
            self.save_call_with_user(
                call_id=call_id,
                timestamp=timestamp,
                url=url,
                method=method,
                request_headers=request_headers,
                request_body=request_body,
                response_headers=response_headers,
                response_body=response_body,
                duration_ms=duration_ms,
                tokens_input=tokens_input,
                tokens_output=tokens_output,
                token_source=token_source,
                stream_type=stream_type,
                first_token_ms=first_token_ms,
                original_model=original_model,
                overridden_model=overridden_model,
                user_id=user_id,
                api_key_id=api_key_id,
                previous_response_id=previous_response_id,
                full_context=full_context,
                final_responses_body=final_responses_body,
                call_status=call_status,
                cached_hit_tokens=cached_hit_tokens,
                cache_miss_tokens=cache_miss_tokens,
                tokens_per_second=tokens_per_second,
                outbound_diagnostics=outbound_diagnostics,
                is_internal_relay=is_internal_relay,
                last_activity_at=last_activity_at,
                transport_status=transport_status,
                transport_error=transport_error,
                business_status=business_status,
                business_error=business_error,
                transport_type=transport_type,
                upstream_request_size_mb=upstream_request_size_mb,
            )

    def get_call_history(self, call_id: str, api_key_id: int) -> Optional[dict]:
        """查询历史调用记录，按 api_key_id 隔离。

        返回 llm_calls 记录（包含 request_body/response_body/final_responses_body），
        如果找不到或不属于该 api_key_id，返回 None。
        """
        self._ensure_hot_path_indexes()
        sql = (
            "SELECT request_body, response_body, final_responses_body, full_context FROM llm_calls "
            "WHERE call_id = %s AND api_key_id = %s"
        ) if self.postgresql else (
            "SELECT request_body, response_body, final_responses_body, full_context FROM llm_calls "
            "WHERE call_id = ? AND api_key_id = ?"
        )
        if self.postgresql:
            conn, cur = self._pg_conn()
            try:
                cur.execute(sql, (call_id, api_key_id))
                row = cur.fetchone()
                if row:
                    return self._decode_call(dict(zip(BODY_FIELDS, row)))
                return None
            finally:
                self._pg_close(conn, cur)
        else:
            conn, cur = self._sqlite_conn(row_factory=True)
            try:
                cur.execute(sql, (call_id, api_key_id))
                row = cur.fetchone()
                if row:
                    return self._decode_call(dict(row))
                return None
            finally:
                self._sqlite_close(conn, cur)

    # ========== RBAC 相关方法（同步） ==========

    def create_role(self, name: str, description: str = "") -> int:
        """创建角色，返回角色 ID"""
        if self.postgresql:
            conn, cur = self._pg_conn()
            try:
                cur.execute("INSERT INTO roles (name, description) VALUES (%s, %s) RETURNING id", (name, description))
                return cur.fetchone()[0]
            finally:
                self._pg_close(conn, cur, commit=True)
        else:
            conn, cur = self._sqlite_conn()
            try:
                cur.execute("INSERT INTO roles (name, description) VALUES (?, ?)", (name, description))
                return cur.lastrowid
            finally:
                self._sqlite_close(conn, cur, commit=True)

    def find_role_by_name(self, name: str) -> Optional[dict]:
        """按名称查找角色"""
        sql = "SELECT id, name, description FROM roles WHERE name = %s" if self.postgresql else "SELECT * FROM roles WHERE name = ?"
        if self.postgresql:
            conn, cur = self._pg_conn()
            try:
                cur.execute(sql, (name,))
                row = cur.fetchone()
                return {"id": row[0], "name": row[1], "description": row[2]} if row else None
            finally:
                self._pg_close(conn, cur)
        else:
            conn, cur = self._sqlite_conn(row_factory=True)
            try:
                cur.execute(sql, (name,))
                row = cur.fetchone()
                return dict(row) if row else None
            finally:
                self._sqlite_close(conn, cur)

    def create_menu(self, code: str, name: str, icon: str = "", sort_order: int = 0) -> int:
        """创建菜单，返回菜单 ID"""
        if self.postgresql:
            conn, cur = self._pg_conn()
            try:
                cur.execute(
                    "INSERT INTO menus (code, name, icon, sort_order) VALUES (%s, %s, %s, %s) RETURNING id",
                    (code, name, icon, sort_order)
                )
                return cur.fetchone()[0]
            finally:
                self._pg_close(conn, cur, commit=True)
        else:
            conn, cur = self._sqlite_conn()
            try:
                cur.execute(
                    "INSERT INTO menus (code, name, icon, sort_order) VALUES (?, ?, ?, ?)",
                    (code, name, icon, sort_order)
                )
                return cur.lastrowid
            finally:
                self._sqlite_close(conn, cur, commit=True)

    def find_menu_by_code(self, code: str) -> Optional[dict]:
        """按标识查找菜单"""
        sql = "SELECT id, code, name, icon, sort_order FROM menus WHERE code = %s" if self.postgresql else "SELECT * FROM menus WHERE code = ?"
        if self.postgresql:
            conn, cur = self._pg_conn()
            try:
                cur.execute(sql, (code,))
                row = cur.fetchone()
                return {"id": row[0], "code": row[1], "name": row[2], "icon": row[3], "sort_order": row[4]} if row else None
            finally:
                self._pg_close(conn, cur)
        else:
            conn, cur = self._sqlite_conn(row_factory=True)
            try:
                cur.execute(sql, (code,))
                row = cur.fetchone()
                return dict(row) if row else None
            finally:
                self._sqlite_close(conn, cur)

    def assign_menu_to_role(self, role_id: int, menu_id: int):
        """为角色分配菜单权限"""
        if self.postgresql:
            conn, cur = self._pg_conn()
            try:
                cur.execute(
                    "INSERT INTO role_menus (role_id, menu_id) VALUES (%s, %s) ON CONFLICT DO NOTHING",
                    (role_id, menu_id)
                )
            finally:
                self._pg_close(conn, cur, commit=True)
        else:
            conn, cur = self._sqlite_conn()
            try:
                cur.execute(
                    "INSERT OR IGNORE INTO role_menus (role_id, menu_id) VALUES (?, ?)",
                    (role_id, menu_id)
                )
            finally:
                self._sqlite_close(conn, cur, commit=True)

    def get_user_role(self, user_id: int) -> Optional[dict]:
        """获取用户的角色信息"""
        sql = ("SELECT r.id, r.name, r.description FROM roles r "
               "JOIN users u ON u.role_id = r.id WHERE u.id = %s") if self.postgresql else \
              ("SELECT r.id, r.name, r.description FROM roles r "
               "JOIN users u ON u.role_id = r.id WHERE u.id = ?")
        if self.postgresql:
            conn, cur = self._pg_conn()
            try:
                cur.execute(sql, (user_id,))
                row = cur.fetchone()
                return {"id": row[0], "name": row[1], "description": row[2]} if row else None
            finally:
                self._pg_close(conn, cur)
        else:
            conn, cur = self._sqlite_conn(row_factory=True)
            try:
                cur.execute(sql, (user_id,))
                row = cur.fetchone()
                return dict(row) if row else None
            finally:
                self._sqlite_close(conn, cur)

    def get_user_menus(self, user_id: int) -> list:
        """获取用户有权访问的菜单列表，按 sort_order 排序"""
        sql = ("SELECT m.id, m.code, m.name, m.icon, m.sort_order FROM menus m "
               "JOIN role_menus rm ON rm.menu_id = m.id "
               "JOIN users u ON u.role_id = rm.role_id "
               "WHERE u.id = %s ORDER BY m.sort_order") if self.postgresql else \
              ("SELECT m.id, m.code, m.name, m.icon, m.sort_order FROM menus m "
               "JOIN role_menus rm ON rm.menu_id = m.id "
               "JOIN users u ON u.role_id = rm.role_id "
               "WHERE u.id = ? ORDER BY m.sort_order")
        if self.postgresql:
            conn, cur = self._pg_conn()
            try:
                cur.execute(sql, (user_id,))
                rows = cur.fetchall()
                return [
                    {"id": r[0], "code": r[1], "name": r[2], "icon": r[3], "sort_order": r[4]}
                    for r in rows
                ]
            finally:
                self._pg_close(conn, cur)
        else:
            conn, cur = self._sqlite_conn(row_factory=True)
            try:
                cur.execute(sql, (user_id,))
                return [dict(r) for r in cur.fetchall()]
            finally:
                self._sqlite_close(conn, cur)

    def set_user_role(self, user_id: int, role_id: int):
        """设置用户的角色"""
        if self.postgresql:
            conn, cur = self._pg_conn()
            try:
                cur.execute("UPDATE users SET role_id = %s WHERE id = %s", (role_id, user_id))
            finally:
                self._pg_close(conn, cur, commit=True)
        else:
            conn, cur = self._sqlite_conn()
            try:
                cur.execute("UPDATE users SET role_id = ? WHERE id = ?", (role_id, user_id))
            finally:
                self._sqlite_close(conn, cur, commit=True)

    def get_all_menus(self) -> list:
        """获取所有菜单"""
        if self.postgresql:
            conn, cur = self._pg_conn()
            try:
                cur.execute("SELECT id, code, name, icon, sort_order FROM menus ORDER BY sort_order")
                rows = cur.fetchall()
                return [
                    {"id": r[0], "code": r[1], "name": r[2], "icon": r[3], "sort_order": r[4]}
                    for r in rows
                ]
            finally:
                self._pg_close(conn, cur)
        else:
            conn, cur = self._sqlite_conn(row_factory=True)
            try:
                cur.execute("SELECT * FROM menus ORDER BY sort_order")
                return [dict(r) for r in cur.fetchall()]
            finally:
                self._sqlite_close(conn, cur)

    # ========== 认证文件 CRUD（同步） ==========

    def get_all_auth_files(self, auth_type: str = None) -> list:
        """获取认证文件列表，可选按认证类型过滤。"""
        if self.postgresql:
            sql = (
                "SELECT id, name, path, auth_type, created_at, updated_at "
                "FROM auth_files"
            )
            params = []
            if auth_type:
                sql += " WHERE auth_type = %s"
                params.append(auth_type)
            sql += " ORDER BY name"
            conn, cur = self._pg_conn()
            try:
                cur.execute(sql, params)
                return [
                    {
                        "id": r[0],
                        "name": r[1],
                        "path": r[2],
                        "auth_type": r[3],
                        "created_at": r[4].isoformat() if r[4] else None,
                        "updated_at": r[5].isoformat() if r[5] else None,
                    }
                    for r in cur.fetchall()
                ]
            finally:
                self._pg_close(conn, cur)
        else:
            sql = "SELECT id, name, path, auth_type, created_at, updated_at FROM auth_files"
            params = []
            if auth_type:
                sql += " WHERE auth_type = ?"
                params.append(auth_type)
            sql += " ORDER BY name"
            conn, cur = self._sqlite_conn(row_factory=True)
            try:
                cur.execute(sql, params)
                return [dict(r) for r in cur.fetchall()]
            finally:
                self._sqlite_close(conn, cur)

    def get_auth_file(self, auth_file_id: int) -> Optional[dict]:
        """按 ID 获取认证文件。"""
        if self.postgresql:
            sql = (
                "SELECT id, name, path, auth_type, created_at, updated_at "
                "FROM auth_files WHERE id = %s"
            )
            conn, cur = self._pg_conn()
            try:
                cur.execute(sql, (auth_file_id,))
                row = cur.fetchone()
                if not row:
                    return None
                return {
                    "id": row[0],
                    "name": row[1],
                    "path": row[2],
                    "auth_type": row[3],
                    "created_at": row[4].isoformat() if row[4] else None,
                    "updated_at": row[5].isoformat() if row[5] else None,
                }
            finally:
                self._pg_close(conn, cur)
        else:
            sql = (
                "SELECT id, name, path, auth_type, created_at, updated_at "
                "FROM auth_files WHERE id = ?"
            )
            conn, cur = self._sqlite_conn(row_factory=True)
            try:
                cur.execute(sql, (auth_file_id,))
                row = cur.fetchone()
                return dict(row) if row else None
            finally:
                self._sqlite_close(conn, cur)

    def create_auth_file(self, name: str, path: str, auth_type: str) -> int:
        """创建认证文件，返回 ID。"""
        if self.postgresql:
            conn, cur = self._pg_conn()
            try:
                cur.execute(
                    "INSERT INTO auth_files (name, path, auth_type) VALUES (%s, %s, %s) RETURNING id",
                    (name, path, auth_type),
                )
                return cur.fetchone()[0]
            finally:
                self._pg_close(conn, cur, commit=True)
        else:
            conn, cur = self._sqlite_conn()
            try:
                cur.execute(
                    "INSERT INTO auth_files (name, path, auth_type) VALUES (?, ?, ?)",
                    (name, path, auth_type),
                )
                return cur.lastrowid
            finally:
                self._sqlite_close(conn, cur, commit=True)

    def update_auth_file(self, auth_file_id: int, name: str = None, path: str = None,
                         auth_type: str = None) -> bool:
        """更新认证文件；路径变更时同步已绑定上游的 token 目录。"""
        fields, params = [], []
        if name is not None:
            fields.append("name = %s" if self.postgresql else "name = ?")
            params.append(name)
        if path is not None:
            fields.append("path = %s" if self.postgresql else "path = ?")
            params.append(path)
        if auth_type is not None:
            fields.append("auth_type = %s" if self.postgresql else "auth_type = ?")
            params.append(auth_type)
        if not fields:
            return False
        fields.append("updated_at = CURRENT_TIMESTAMP" if self.postgresql else "updated_at = datetime('now')")
        params.append(auth_file_id)
        sql = f"UPDATE auth_files SET {', '.join(fields)} WHERE id = %s" if self.postgresql else \
              f"UPDATE auth_files SET {', '.join(fields)} WHERE id = ?"
        if self.postgresql:
            conn, cur = self._pg_conn()
            try:
                cur.execute(sql, params)
                updated = cur.rowcount > 0
                if updated and path is not None:
                    cur.execute(
                        "UPDATE upstreams SET oauth_home = %s WHERE auth_file_id = %s",
                        (path, auth_file_id),
                    )
                return updated
            finally:
                self._pg_close(conn, cur, commit=True)
        else:
            conn, cur = self._sqlite_conn()
            try:
                cur.execute(sql, params)
                updated = cur.rowcount > 0
                if updated and path is not None:
                    cur.execute(
                        "UPDATE upstreams SET oauth_home = ? WHERE auth_file_id = ?",
                        (path, auth_file_id),
                    )
                return updated
            finally:
                self._sqlite_close(conn, cur, commit=True)

    def count_upstreams_for_auth_file(self, auth_file_id: int) -> int:
        """统计引用该认证文件的上游数量。"""
        sql = "SELECT COUNT(*) FROM upstreams WHERE auth_file_id = %s" if self.postgresql else \
              "SELECT COUNT(*) FROM upstreams WHERE auth_file_id = ?"
        if self.postgresql:
            conn, cur = self._pg_conn()
            try:
                cur.execute(sql, (auth_file_id,))
                row = cur.fetchone()
                return int(row[0] if row else 0)
            finally:
                self._pg_close(conn, cur)
        else:
            conn, cur = self._sqlite_conn()
            try:
                cur.execute(sql, (auth_file_id,))
                row = cur.fetchone()
                return int(row[0] if row else 0)
            finally:
                self._sqlite_close(conn, cur)

    def delete_auth_file(self, auth_file_id: int) -> bool:
        """删除认证文件记录。"""
        sql = "DELETE FROM auth_files WHERE id = %s" if self.postgresql else "DELETE FROM auth_files WHERE id = ?"
        if self.postgresql:
            conn, cur = self._pg_conn()
            try:
                cur.execute(sql, (auth_file_id,))
                return cur.rowcount > 0
            finally:
                self._pg_close(conn, cur, commit=True)
        else:
            conn, cur = self._sqlite_conn()
            try:
                cur.execute(sql, (auth_file_id,))
                return cur.rowcount > 0
            finally:
                self._sqlite_close(conn, cur, commit=True)

    # ========== 上游管理 CRUD（同步） ==========

    def get_all_upstreams(self) -> list:
        """获取所有上游列表"""
        sql = (
            "SELECT id, name, target_base_url, api_key, auth_mode, oauth_key, oauth_host, oauth_home, auth_file_id, "
            "is_active, description, use_claude_features, use_roo_features, "
            "health_status, consecutive_failures, created_at, updated_at "
            "FROM upstreams ORDER BY name"
        )
        if self.postgresql:
            conn, cur = self._pg_conn()
            try:
                cur.execute(sql)
                return [
                    {
                        "id": r[0], "name": r[1], "target_base_url": r[2],
                        "api_key": r[3], "auth_mode": r[4] or "api_key",
                        "oauth_key": r[5] or "oauth/kimi-code",
                        "oauth_host": r[6] or "https://auth.kimi.com",
                        "oauth_home": r[7] or "",
                        "auth_file_id": r[8],
                        "is_active": r[9], "description": r[10],
                        "use_claude_features": r[11], "use_roo_features": r[12],
                        "health_status": r[13] or 'healthy',
                        "consecutive_failures": r[14] or 0,
                        "created_at": r[15].isoformat() if r[15] else None,
                        "updated_at": r[16].isoformat() if r[16] else None,
                    }
                    for r in cur.fetchall()
                ]
            finally:
                self._pg_close(conn, cur)
        else:
            conn, cur = self._sqlite_conn(row_factory=True)
            try:
                cur.execute(sql)
                return [dict(r) for r in cur.fetchall()]
            finally:
                self._sqlite_close(conn, cur)

    def get_upstream(self, upstream_id: int) -> Optional[dict]:
        """按 ID 获取上游"""
        sql = (
            "SELECT id, name, target_base_url, api_key, auth_mode, oauth_key, oauth_host, oauth_home, auth_file_id, "
            "is_active, description, use_claude_features, use_roo_features, "
            "health_status, consecutive_failures, created_at, updated_at "
            "FROM upstreams WHERE id = %s"
        ) if self.postgresql else (
            "SELECT id, name, target_base_url, api_key, auth_mode, oauth_key, oauth_host, oauth_home, auth_file_id, "
            "is_active, description, use_claude_features, use_roo_features, "
            "health_status, consecutive_failures, created_at, updated_at "
            "FROM upstreams WHERE id = ?"
        )
        if self.postgresql:
            conn, cur = self._pg_conn()
            try:
                cur.execute(sql, (upstream_id,))
                row = cur.fetchone()
                if row:
                    return {
                        "id": row[0], "name": row[1], "target_base_url": row[2],
                        "api_key": row[3], "auth_mode": row[4] or "api_key",
                        "oauth_key": row[5] or "oauth/kimi-code",
                        "oauth_host": row[6] or "https://auth.kimi.com",
                        "oauth_home": row[7] or "",
                        "auth_file_id": row[8],
                        "is_active": row[9], "description": row[10],
                        "use_claude_features": row[11], "use_roo_features": row[12],
                        "health_status": row[13] or 'healthy',
                        "consecutive_failures": row[14] or 0,
                        "created_at": row[15].isoformat() if row[15] else None,
                        "updated_at": row[16].isoformat() if row[16] else None,
                    }
                return None
            finally:
                self._pg_close(conn, cur)
        else:
            conn, cur = self._sqlite_conn(row_factory=True)
            try:
                cur.execute(sql, (upstream_id,))
                row = cur.fetchone()
                return dict(row) if row else None
            finally:
                self._sqlite_close(conn, cur)

    def get_upstream_by_name(self, name: str) -> Optional[dict]:
        """按名称获取上游"""
        sql = "SELECT id, name, target_base_url, api_key, auth_mode, oauth_key, oauth_host, oauth_home, auth_file_id, is_active, description FROM upstreams WHERE name = %s" if self.postgresql else \
              "SELECT * FROM upstreams WHERE name = ?"
        if self.postgresql:
            conn, cur = self._pg_conn()
            try:
                cur.execute(sql, (name,))
                row = cur.fetchone()
                if row:
                    return {"id": row[0], "name": row[1], "target_base_url": row[2],
                            "api_key": row[3], "auth_mode": row[4] or "api_key",
                            "oauth_key": row[5] or "oauth/kimi-code",
                            "oauth_host": row[6] or "https://auth.kimi.com",
                            "oauth_home": row[7] or "",
                            "auth_file_id": row[8],
                            "is_active": row[9], "description": row[10]}
                return None
            finally:
                self._pg_close(conn, cur)
        else:
            conn, cur = self._sqlite_conn(row_factory=True)
            try:
                cur.execute(sql, (name,))
                row = cur.fetchone()
                return dict(row) if row else None
            finally:
                self._sqlite_close(conn, cur)

    def get_upstream_by_url(self, target_base_url: str) -> Optional[dict]:
        """按 URL 获取上游（用于迁移场景）"""
        sql = "SELECT id, name, target_base_url, api_key, auth_mode, oauth_key, oauth_host, oauth_home, is_active, description FROM upstreams WHERE target_base_url = %s" if self.postgresql else \
              "SELECT * FROM upstreams WHERE target_base_url = ?"
        if self.postgresql:
            conn, cur = self._pg_conn()
            try:
                cur.execute(sql, (target_base_url,))
                row = cur.fetchone()
                if row:
                    return {"id": row[0], "name": row[1], "target_base_url": row[2],
                            "api_key": row[3], "auth_mode": row[4] or "api_key",
                            "oauth_key": row[5] or "oauth/kimi-code",
                            "oauth_host": row[6] or "https://auth.kimi.com",
                            "oauth_home": row[7] or "",
                            "is_active": row[8], "description": row[9]}
                return None
            finally:
                self._pg_close(conn, cur)
        else:
            conn, cur = self._sqlite_conn(row_factory=True)
            try:
                cur.execute(sql, (target_base_url,))
                row = cur.fetchone()
                return dict(row) if row else None
            finally:
                self._sqlite_close(conn, cur)

    def create_upstream(self, name: str, target_base_url: str, api_key: str = "",
                        description: str = "", is_active: bool = True,
                        use_claude_features: bool = False, use_roo_features: bool = False,
                        auth_mode: str = "api_key", oauth_key: str = "oauth/kimi-code",
                        oauth_host: str = "https://auth.kimi.com", oauth_home: str = "",
                        auth_file_id: int = None) -> int:
        """创建上游，返回 ID"""
        if self.postgresql:
            conn, cur = self._pg_conn()
            try:
                cur.execute(
                    "INSERT INTO upstreams (name, target_base_url, api_key, auth_mode, oauth_key, oauth_host, oauth_home, auth_file_id, description, is_active, use_claude_features, use_roo_features) "
                    "VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s) RETURNING id",
                    (
                        name, target_base_url, api_key, auth_mode, oauth_key, oauth_host, oauth_home, auth_file_id,
                        description, is_active, use_claude_features, use_roo_features,
                    )
                )
                return cur.fetchone()[0]
            finally:
                self._pg_close(conn, cur, commit=True)
        else:
            conn, cur = self._sqlite_conn()
            try:
                cur.execute(
                    "INSERT INTO upstreams (name, target_base_url, api_key, auth_mode, oauth_key, oauth_host, oauth_home, auth_file_id, description, is_active, use_claude_features, use_roo_features) "
                    "VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)",
                    (
                        name, target_base_url, api_key, auth_mode, oauth_key, oauth_host, oauth_home, auth_file_id,
                        description, int(is_active), int(use_claude_features), int(use_roo_features),
                    )
                )
                return cur.lastrowid
            finally:
                self._sqlite_close(conn, cur, commit=True)

    def update_upstream(self, upstream_id: int, name: str = None, target_base_url: str = None,
                        api_key: str = None, description: str = None, is_active: bool = None,
                        use_claude_features: bool = None, use_roo_features: bool = None,
                        auth_mode: str = None, oauth_key: str = None, oauth_host: str = None,
                        oauth_home: str = None, auth_file_id: int = None,
                        update_auth_file_id: bool = False,
                        health_status: str = None, consecutive_failures: int = None) -> bool:
        """更新上游"""
        fields, params = [], []
        if name is not None:
            fields.append("name = %s" if self.postgresql else "name = ?")
            params.append(name)
        if target_base_url is not None:
            fields.append("target_base_url = %s" if self.postgresql else "target_base_url = ?")
            params.append(target_base_url)
        if api_key is not None:
            fields.append("api_key = %s" if self.postgresql else "api_key = ?")
            params.append(api_key)
        if description is not None:
            fields.append("description = %s" if self.postgresql else "description = ?")
            params.append(description)
        if is_active is not None:
            fields.append("is_active = %s" if self.postgresql else "is_active = ?")
            params.append(is_active)
        if use_claude_features is not None:
            fields.append("use_claude_features = %s" if self.postgresql else "use_claude_features = ?")
            params.append(use_claude_features)
        if use_roo_features is not None:
            fields.append("use_roo_features = %s" if self.postgresql else "use_roo_features = ?")
            params.append(use_roo_features)
        if auth_mode is not None:
            fields.append("auth_mode = %s" if self.postgresql else "auth_mode = ?")
            params.append(auth_mode)
        if oauth_key is not None:
            fields.append("oauth_key = %s" if self.postgresql else "oauth_key = ?")
            params.append(oauth_key)
        if oauth_host is not None:
            fields.append("oauth_host = %s" if self.postgresql else "oauth_host = ?")
            params.append(oauth_host)
        if oauth_home is not None:
            fields.append("oauth_home = %s" if self.postgresql else "oauth_home = ?")
            params.append(oauth_home)
        if update_auth_file_id:
            fields.append("auth_file_id = %s" if self.postgresql else "auth_file_id = ?")
            params.append(auth_file_id)
        if health_status is not None:
            fields.append("health_status = %s" if self.postgresql else "health_status = ?")
            params.append(health_status)
        if consecutive_failures is not None:
            fields.append("consecutive_failures = %s" if self.postgresql else "consecutive_failures = ?")
            params.append(consecutive_failures)
        if not fields:
            return False
        fields.append("updated_at = CURRENT_TIMESTAMP" if self.postgresql else "updated_at = datetime('now')")
        params.append(upstream_id)
        sql = f"UPDATE upstreams SET {', '.join(fields)} WHERE id = %s" if self.postgresql else \
              f"UPDATE upstreams SET {', '.join(fields)} WHERE id = ?"
        if self.postgresql:
            conn, cur = self._pg_conn()
            try:
                cur.execute(sql, params)
                return cur.rowcount > 0
            finally:
                self._pg_close(conn, cur, commit=True)
        else:
            conn, cur = self._sqlite_conn()
            try:
                cur.execute(sql, params)
                return cur.rowcount > 0
            finally:
                self._sqlite_close(conn, cur, commit=True)

    def delete_upstream(self, upstream_id: int) -> bool:
        """删除上游"""
        sql = "DELETE FROM upstreams WHERE id = %s" if self.postgresql else "DELETE FROM upstreams WHERE id = ?"
        if self.postgresql:
            conn, cur = self._pg_conn()
            try:
                cur.execute(sql, (upstream_id,))
                return cur.rowcount > 0
            finally:
                self._pg_close(conn, cur, commit=True)
        else:
            conn, cur = self._sqlite_conn()
            try:
                cur.execute(sql, (upstream_id,))
                return cur.rowcount > 0
            finally:
                self._sqlite_close(conn, cur, commit=True)

    def link_model_to_upstream(self, model_id: int, upstream_id: int):
        """将模型配置关联到上游"""
        sql = "UPDATE model_configs SET upstream_id = %s WHERE id = %s" if self.postgresql else \
              "UPDATE model_configs SET upstream_id = ? WHERE id = ?"
        if self.postgresql:
            conn, cur = self._pg_conn()
            try:
                cur.execute(sql, (upstream_id, model_id))
            finally:
                self._pg_close(conn, cur, commit=True)
        else:
            conn, cur = self._sqlite_conn()
            try:
                cur.execute(sql, (upstream_id, model_id))
            finally:
                self._sqlite_close(conn, cur, commit=True)

    # ========== 模型配置 CRUD（同步） ==========

    def get_all_model_configs(self) -> list:
        """获取所有模型配置（JOIN upstreams 获取上游信息）"""
        def _parse_row(r, is_pg):
            if is_pg:
                d = {
                    "id": r[0], "model_key": r[1], "upstream_id": r[2],
                    "target_base_url": r[3], "api_key": r[4],
                    "auth_mode": r[5] or "api_key",
                    "oauth_key": r[6] or "oauth/kimi-code",
                    "oauth_host": r[7] or "https://auth.kimi.com",
                    "oauth_home": r[8] or "",
                    "model_overrides": r[9],
                    "forward_model": r[10],
                    "is_active": r[11], "is_default": r[12],
                    "use_multi_upstream": bool(r[13]) if r[13] is not None else False,
                    "protocol_converter": r[14] or None,
                    "created_at": r[15].isoformat() if r[15] else None,
                    "updated_at": r[16].isoformat() if r[16] else None,
                }
                if len(r) > 17 and r[17] is not None:
                    d["upstream_name"] = r[17]
                if len(r) > 18 and r[18] is not None:
                    d["use_claude_features"] = bool(r[18])
                if len(r) > 19 and r[19] is not None:
                    d["use_roo_features"] = bool(r[19])
                if len(r) > 20 and r[20] is not None:
                    d["upstream_is_active"] = bool(r[20])
                return d
            else:
                d = dict(r)
                d["is_active"] = bool(d["is_active"])
                d["is_default"] = bool(d["is_default"])
                d["use_multi_upstream"] = bool(d.get("use_multi_upstream", False))
                if "use_claude_features" in d:
                    d["use_claude_features"] = bool(d["use_claude_features"])
                if "use_roo_features" in d:
                    d["use_roo_features"] = bool(d["use_roo_features"])
                if "upstream_is_active" in d and d["upstream_is_active"] is not None:
                    d["upstream_is_active"] = bool(d["upstream_is_active"])
                if d.get("protocol_converter") == "":
                    d["protocol_converter"] = None
                if d.get("created_at") and not isinstance(d["created_at"], str):
                    d["created_at"] = d["created_at"].isoformat()
                if d.get("updated_at") and not isinstance(d["updated_at"], str):
                    d["updated_at"] = d["updated_at"].isoformat()
                return d

        sql = (
            "SELECT mc.id, mc.model_key, mc.upstream_id, "
            "u.target_base_url, u.api_key, u.auth_mode, u.oauth_key, u.oauth_host, u.oauth_home, "
            "mc.model_overrides, mc.forward_model, mc.is_active, mc.is_default, mc.use_multi_upstream, mc.protocol_converter, mc.created_at, mc.updated_at, "
            "u.name as upstream_name, u.use_claude_features, u.use_roo_features, u.is_active as upstream_is_active "
            "FROM model_configs mc LEFT JOIN upstreams u ON mc.upstream_id = u.id "
            "ORDER BY mc.model_key"
        ) if self.postgresql else (
            "SELECT mc.id, mc.model_key, mc.upstream_id, "
            "u.target_base_url, u.api_key, u.auth_mode, u.oauth_key, u.oauth_host, u.oauth_home, "
            "mc.model_overrides, mc.forward_model, mc.is_active, mc.is_default, mc.use_multi_upstream, mc.protocol_converter, mc.created_at, mc.updated_at, "
            "u.name as upstream_name, u.use_claude_features, u.use_roo_features, u.is_active as upstream_is_active FROM model_configs mc "
            "LEFT JOIN upstreams u ON mc.upstream_id = u.id ORDER BY mc.model_key"
        )
        if self.postgresql:
            conn, cur = self._pg_conn()
            try:
                cur.execute(sql)
                return [_parse_row(r, True) for r in cur.fetchall()]
            finally:
                self._pg_close(conn, cur)
        else:
            conn, cur = self._sqlite_conn(row_factory=True)
            try:
                cur.execute(sql)
                return [_parse_row(r, False) for r in cur.fetchall()]
            finally:
                self._sqlite_close(conn, cur)

    def get_model_config(self, model_key: str) -> Optional[dict]:
        """按 model_key 获取单个配置"""
        sql = (
            "SELECT mc.id, mc.model_key, mc.upstream_id, "
            "u.target_base_url, u.api_key, "
            "mc.model_overrides, mc.forward_model, mc.is_active, mc.is_default, mc.use_multi_upstream, mc.protocol_converter, mc.created_at, mc.updated_at, "
            "u.name as upstream_name "
            "FROM model_configs mc LEFT JOIN upstreams u ON mc.upstream_id = u.id "
            "WHERE mc.model_key = %s"
        ) if self.postgresql else (
            "SELECT mc.id, mc.model_key, mc.upstream_id, "
            "u.target_base_url, u.api_key, "
            "mc.model_overrides, mc.forward_model, mc.is_active, mc.is_default, mc.use_multi_upstream, mc.protocol_converter, mc.created_at, mc.updated_at, "
            "u.name as upstream_name FROM model_configs mc "
            "LEFT JOIN upstreams u ON mc.upstream_id = u.id WHERE mc.model_key = ?"
        )
        if self.postgresql:
            conn, cur = self._pg_conn()
            try:
                cur.execute(sql, (model_key,))
                row = cur.fetchone()
                if row:
                    d = {
                        "id": row[0], "model_key": row[1], "upstream_id": row[2],
                        "target_base_url": row[3], "api_key": row[4], "model_overrides": row[5],
                        "forward_model": row[6],
                        "is_active": row[7], "is_default": row[8], "use_multi_upstream": bool(row[9]) if row[9] is not None else False,
                        "protocol_converter": row[10] or None,
                        "created_at": row[11].isoformat() if row[11] else None,
                        "updated_at": row[12].isoformat() if row[12] else None,
                    }
                    if row[13] is not None:
                        d["upstream_name"] = row[13]
                    return d
                return None
            finally:
                self._pg_close(conn, cur)
        else:
            conn, cur = self._sqlite_conn(row_factory=True)
            try:
                cur.execute(sql, (model_key,))
                row = cur.fetchone()
                if row:
                    d = dict(row)
                    d["is_active"] = bool(d["is_active"])
                    d["is_default"] = bool(d["is_default"])
                    d["use_multi_upstream"] = bool(d.get("use_multi_upstream", False))
                    if d.get("protocol_converter") == "":
                        d["protocol_converter"] = None
                    return d
                return None
            finally:
                self._sqlite_close(conn, cur)

    def get_model_config_by_id(self, config_id: int) -> Optional[dict]:
        """按 ID 获取模型配置"""
        sql = (
            "SELECT mc.id, mc.model_key, mc.upstream_id, "
            "u.target_base_url, u.api_key, "
            "mc.model_overrides, mc.forward_model, mc.is_active, mc.is_default, mc.use_multi_upstream, mc.protocol_converter, mc.created_at, mc.updated_at, "
            "u.name as upstream_name "
            "FROM model_configs mc LEFT JOIN upstreams u ON mc.upstream_id = u.id "
            "WHERE mc.id = %s"
        ) if self.postgresql else (
            "SELECT mc.id, mc.model_key, mc.upstream_id, "
            "u.target_base_url, u.api_key, "
            "mc.model_overrides, mc.forward_model, mc.is_active, mc.is_default, mc.use_multi_upstream, mc.protocol_converter, mc.created_at, mc.updated_at, "
            "u.name as upstream_name FROM model_configs mc "
            "LEFT JOIN upstreams u ON mc.upstream_id = u.id WHERE mc.id = ?"
        )
        if self.postgresql:
            conn, cur = self._pg_conn()
            try:
                cur.execute(sql, (config_id,))
                row = cur.fetchone()
                if row:
                    d = {
                        "id": row[0], "model_key": row[1], "upstream_id": row[2],
                        "target_base_url": row[3], "api_key": row[4], "model_overrides": row[5],
                        "forward_model": row[6],
                        "is_active": row[7], "is_default": row[8], "use_multi_upstream": bool(row[9]) if row[9] is not None else False,
                        "protocol_converter": row[10] or None,
                        "created_at": row[11].isoformat() if row[11] else None,
                        "updated_at": row[12].isoformat() if row[12] else None,
                    }
                    if row[13] is not None:
                        d["upstream_name"] = row[13]
                    return d
                return None
            finally:
                self._pg_close(conn, cur)
        else:
            conn, cur = self._sqlite_conn(row_factory=True)
            try:
                cur.execute(sql, (config_id,))
                row = cur.fetchone()
                if row:
                    d = dict(row)
                    d["is_active"] = bool(d["is_active"])
                    d["is_default"] = bool(d["is_default"])
                    d["use_multi_upstream"] = bool(d.get("use_multi_upstream", False))
                    if d.get("protocol_converter") == "":
                        d["protocol_converter"] = None
                    return d
                return None
            finally:
                self._sqlite_close(conn, cur)

    def create_model_config(
        self, model_key: str, target_base_url: str = "", api_key: str = "",
        model_overrides: str = "{}", forward_model: str = "", is_active: bool = True, is_default: bool = False,
        upstream_id: int = None, use_multi_upstream: bool = False, protocol_converter: str = None
    ) -> int:
        """创建模型配置，返回 ID"""
        if self.postgresql:
            conn, cur = self._pg_conn()
            try:
                if is_default:
                    cur.execute("UPDATE model_configs SET is_default = false")
                cur.execute(
                    "INSERT INTO model_configs (model_key, upstream_id, target_base_url, api_key, model_overrides, forward_model, is_active, is_default, use_multi_upstream, protocol_converter) "
                    "VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s, %s) RETURNING id",
                    (model_key, upstream_id, target_base_url, api_key, model_overrides, forward_model, is_active, is_default, use_multi_upstream, protocol_converter)
                )
                return cur.fetchone()[0]
            finally:
                self._pg_close(conn, cur, commit=True)
        else:
            conn, cur = self._sqlite_conn()
            try:
                if is_default:
                    cur.execute("UPDATE model_configs SET is_default = 0")
                cur.execute(
                    "INSERT INTO model_configs (model_key, upstream_id, target_base_url, api_key, model_overrides, forward_model, is_active, is_default, use_multi_upstream, protocol_converter) "
                    "VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?)",
                    (model_key, upstream_id, target_base_url, api_key, model_overrides, forward_model, int(is_active), int(is_default), int(use_multi_upstream), protocol_converter)
                )
                return cur.lastrowid
            finally:
                self._sqlite_close(conn, cur, commit=True)

    def create_model_config_with_routes(
        self, model_key: str, target_base_url: str = "", api_key: str = "",
        model_overrides: str = "{}", forward_model: str = "", is_active: bool = True, is_default: bool = False,
        upstream_id: int = None, use_multi_upstream: bool = False, protocol_converter: str = None, routes: list = None
    ) -> int:
        """创建模型配置，并在同一事务内写入多上游路由。"""
        routes = routes or []
        if self.postgresql:
            conn, cur = self._pg_conn()
            try:
                if is_default:
                    cur.execute("UPDATE model_configs SET is_default = false")
                cur.execute(
                    "INSERT INTO model_configs (model_key, upstream_id, target_base_url, api_key, model_overrides, forward_model, is_active, is_default, use_multi_upstream, protocol_converter) "
                    "VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s, %s) RETURNING id",
                    (model_key, upstream_id, target_base_url, api_key, model_overrides, forward_model, is_active, is_default, use_multi_upstream, protocol_converter)
                )
                config_id = cur.fetchone()[0]
                if use_multi_upstream:
                    self._replace_model_routes_in_cursor(cur, config_id, routes)
                conn.commit()
                return config_id
            except Exception:
                conn.rollback()
                raise
            finally:
                self._pg_close(conn, cur)
        else:
            conn, cur = self._sqlite_conn()
            try:
                if is_default:
                    cur.execute("UPDATE model_configs SET is_default = 0")
                cur.execute(
                    "INSERT INTO model_configs (model_key, upstream_id, target_base_url, api_key, model_overrides, forward_model, is_active, is_default, use_multi_upstream, protocol_converter) "
                    "VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?)",
                    (model_key, upstream_id, target_base_url, api_key, model_overrides, forward_model, int(is_active), int(is_default), int(use_multi_upstream), protocol_converter)
                )
                config_id = cur.lastrowid
                if use_multi_upstream:
                    self._replace_model_routes_in_cursor(cur, config_id, routes)
                conn.commit()
                return config_id
            except Exception:
                conn.rollback()
                raise
            finally:
                self._sqlite_close(conn, cur)

    def update_model_config(
        self, config_id: int, model_key: str = None, target_base_url: str = None,
        api_key: str = None, model_overrides: str = None, forward_model: str = None, is_active: bool = None,
        is_default: bool = None, upstream_id: int = None, use_multi_upstream: bool = None,
        protocol_converter: str = None
    ) -> bool:
        """更新模型配置"""
        fields, params = [], []
        for fmt_pg, fmt_sqlite, v in [
            ("model_key = %s", "model_key = ?", model_key),
            ("upstream_id = %s", "upstream_id = ?", upstream_id),
            ("target_base_url = %s", "target_base_url = ?", target_base_url),
            ("api_key = %s", "api_key = ?", api_key),
            ("model_overrides = %s", "model_overrides = ?", model_overrides),
            ("forward_model = %s", "forward_model = ?", forward_model),
            ("is_active = %s", "is_active = ?", is_active),
            ("use_multi_upstream = %s", "use_multi_upstream = ?", use_multi_upstream),
            ("protocol_converter = %s", "protocol_converter = ?", protocol_converter),
        ]:
            if v is not None:
                fields.append(fmt_pg if self.postgresql else fmt_sqlite)
                params.append(v)
        if is_default is not None:
            if is_default:
                if self.postgresql:
                    conn, cur = self._pg_conn()
                    try:
                        cur.execute("UPDATE model_configs SET is_default = false")
                    finally:
                        self._pg_close(conn, cur, commit=True)
                else:
                    conn, cur = self._sqlite_conn()
                    try:
                        cur.execute("UPDATE model_configs SET is_default = 0")
                    finally:
                        self._sqlite_close(conn, cur, commit=True)
            fields.append("is_default = %s" if self.postgresql else "is_default = ?")
            params.append(is_default)
        fields.append("updated_at = CURRENT_TIMESTAMP" if self.postgresql else "updated_at = datetime('now')")
        params.append(config_id)
        sql = f"UPDATE model_configs SET {', '.join(fields)} WHERE id = %s" if self.postgresql else \
              f"UPDATE model_configs SET {', '.join(fields)} WHERE id = ?"
        if self.postgresql:
            conn, cur = self._pg_conn()
            try:
                cur.execute(sql, params)
                return cur.rowcount > 0
            finally:
                self._pg_close(conn, cur, commit=True)
        else:
            conn, cur = self._sqlite_conn()
            try:
                cur.execute(sql, params)
                return cur.rowcount > 0
            finally:
                self._sqlite_close(conn, cur, commit=True)

    def update_model_config_with_routes(
        self, config_id: int, model_key: str = None, target_base_url: str = None,
        api_key: str = None, model_overrides: str = None, forward_model: str = None, is_active: bool = None,
        is_default: bool = None, upstream_id: int = None, use_multi_upstream: bool = None,
        protocol_converter: str = None, routes: list = None
    ) -> bool:
        """更新模型配置，并在同一事务内替换多上游路由。"""
        if self.postgresql:
            conn, cur = self._pg_conn()
            try:
                if is_default:
                    cur.execute("UPDATE model_configs SET is_default = false")
                fields = [
                    "model_key = %s",
                    "upstream_id = %s",
                    "target_base_url = %s",
                    "api_key = %s",
                    "forward_model = %s",
                    "is_active = %s",
                    "is_default = %s",
                    "use_multi_upstream = %s",
                    "protocol_converter = %s",
                    "updated_at = CURRENT_TIMESTAMP",
                ]
                params = [model_key, upstream_id, target_base_url, api_key, forward_model, is_active, is_default, use_multi_upstream, protocol_converter, config_id]
                cur.execute(f"UPDATE model_configs SET {', '.join(fields)} WHERE id = %s", params)
                if cur.rowcount == 0:
                    conn.rollback()
                    return False
                if routes is not None or not use_multi_upstream:
                    self._replace_model_routes_in_cursor(cur, config_id, routes if use_multi_upstream else [])
                conn.commit()
                return True
            except Exception:
                conn.rollback()
                raise
            finally:
                self._pg_close(conn, cur)
        else:
            conn, cur = self._sqlite_conn()
            try:
                if is_default:
                    cur.execute("UPDATE model_configs SET is_default = 0")
                fields = [
                    "model_key = ?",
                    "upstream_id = ?",
                    "target_base_url = ?",
                    "api_key = ?",
                    "forward_model = ?",
                    "is_active = ?",
                    "is_default = ?",
                    "use_multi_upstream = ?",
                    "protocol_converter = ?",
                    "updated_at = datetime('now')",
                ]
                params = [
                    model_key, upstream_id, target_base_url, api_key, forward_model,
                    int(is_active), int(is_default), int(use_multi_upstream), protocol_converter, config_id
                ]
                cur.execute(f"UPDATE model_configs SET {', '.join(fields)} WHERE id = ?", params)
                if cur.rowcount == 0:
                    conn.rollback()
                    return False
                if routes is not None or not use_multi_upstream:
                    self._replace_model_routes_in_cursor(cur, config_id, routes if use_multi_upstream else [])
                conn.commit()
                return True
            except Exception:
                conn.rollback()
                raise
            finally:
                self._sqlite_close(conn, cur)

    def delete_model_config(self, config_id: int) -> bool:
        """删除模型配置"""
        sql = "DELETE FROM model_configs WHERE id = %s" if self.postgresql else "DELETE FROM model_configs WHERE id = ?"
        if self.postgresql:
            conn, cur = self._pg_conn()
            try:
                cur.execute(sql, (config_id,))
                return cur.rowcount > 0
            finally:
                self._pg_close(conn, cur, commit=True)
        else:
            conn, cur = self._sqlite_conn()
            try:
                cur.execute(sql, (config_id,))
                return cur.rowcount > 0
            finally:
                self._sqlite_close(conn, cur, commit=True)

    # ========== 用户管理 CRUD（同步） ==========

    def get_all_users(self) -> list:
        """获取所有用户列表"""
        sql = ("SELECT u.id, u.email, u.created_at, u.last_login_at, r.id as role_id, r.name as role_name "
               "FROM users u LEFT JOIN roles r ON u.role_id = r.id ORDER BY u.created_at DESC")
        if self.postgresql:
            conn, cur = self._pg_conn()
            try:
                cur.execute(sql)
                return [
                    {"id": r[0], "email": r[1],
                     "created_at": r[2].isoformat() if r[2] else None,
                     "last_login_at": r[3].isoformat() if r[3] else None,
                     "role_id": r[4], "role_name": r[5]}
                    for r in cur.fetchall()
                ]
            finally:
                self._pg_close(conn, cur)
        else:
            conn, cur = self._sqlite_conn(row_factory=True)
            try:
                cur.execute(sql)
                return [dict(r) for r in cur.fetchall()]
            finally:
                self._sqlite_close(conn, cur)

    def delete_user(self, user_id: int) -> bool:
        """删除用户"""
        sql = "DELETE FROM users WHERE id = %s" if self.postgresql else "DELETE FROM users WHERE id = ?"
        if self.postgresql:
            conn, cur = self._pg_conn()
            try:
                cur.execute(sql, (user_id,))
                return cur.rowcount > 0
            finally:
                self._pg_close(conn, cur, commit=True)
        else:
            conn, cur = self._sqlite_conn()
            try:
                cur.execute(sql, (user_id,))
                return cur.rowcount > 0
            finally:
                self._sqlite_close(conn, cur, commit=True)

    # ========== 角色管理 CRUD（同步） ==========

    def get_role_menus(self, role_id: int) -> list:
        """获取角色已关联的菜单 ID 列表"""
        sql = "SELECT menu_id FROM role_menus WHERE role_id = %s" if self.postgresql else "SELECT menu_id FROM role_menus WHERE role_id = ?"
        if self.postgresql:
            conn, cur = self._pg_conn()
            try:
                cur.execute(sql, (role_id,))
                return [r[0] for r in cur.fetchall()]
            finally:
                self._pg_close(conn, cur)
        else:
            conn, cur = self._sqlite_conn()
            try:
                cur.execute(sql, (role_id,))
                return [r[0] for r in cur.fetchall()]
            finally:
                self._sqlite_close(conn, cur)

    def update_role_menus(self, role_id: int, menu_ids: list):
        """更新角色的菜单（先清空再批量插入）"""
        if self.postgresql:
            conn, cur = self._pg_conn()
            try:
                cur.execute("DELETE FROM role_menus WHERE role_id = %s", (role_id,))
                for menu_id in menu_ids:
                    cur.execute(
                        "INSERT INTO role_menus (role_id, menu_id) VALUES (%s, %s) ON CONFLICT DO NOTHING",
                        (role_id, menu_id)
                    )
            finally:
                self._pg_close(conn, cur, commit=True)
        else:
            conn, cur = self._sqlite_conn()
            try:
                cur.execute("DELETE FROM role_menus WHERE role_id = ?", (role_id,))
                for menu_id in menu_ids:
                    cur.execute(
                        "INSERT OR IGNORE INTO role_menus (role_id, menu_id) VALUES (?, ?)",
                        (role_id, menu_id)
                    )
            finally:
                self._sqlite_close(conn, cur, commit=True)

    def get_all_roles(self) -> list:
        """获取所有角色列表"""
        sql = "SELECT id, name, description, created_at FROM roles ORDER BY id" if self.postgresql else "SELECT * FROM roles ORDER BY id"
        if self.postgresql:
            conn, cur = self._pg_conn()
            try:
                cur.execute(sql)
                return [
                    {"id": r[0], "name": r[1], "description": r[2],
                     "created_at": r[3].isoformat() if r[3] else None}
                    for r in cur.fetchall()
                ]
            finally:
                self._pg_close(conn, cur)
        else:
            conn, cur = self._sqlite_conn(row_factory=True)
            try:
                cur.execute(sql)
                return [dict(r) for r in cur.fetchall()]
            finally:
                self._sqlite_close(conn, cur)

    def update_role(self, role_id: int, name: str = None, description: str = None) -> bool:
        """更新角色"""
        fields, params = [], []
        if name is not None:
            fields.append("name = %s" if self.postgresql else "name = ?")
            params.append(name)
        if description is not None:
            fields.append("description = %s" if self.postgresql else "description = ?")
            params.append(description)
        if not fields:
            return False
        params.append(role_id)
        sql = f"UPDATE roles SET {', '.join(fields)} WHERE id = %s" if self.postgresql else \
              f"UPDATE roles SET {', '.join(fields)} WHERE id = ?"
        if self.postgresql:
            conn, cur = self._pg_conn()
            try:
                cur.execute(sql, params)
                return cur.rowcount > 0
            finally:
                self._pg_close(conn, cur, commit=True)
        else:
            conn, cur = self._sqlite_conn()
            try:
                cur.execute(sql, params)
                return cur.rowcount > 0
            finally:
                self._sqlite_close(conn, cur, commit=True)

    def delete_role(self, role_id: int) -> bool:
        """删除角色（同时删除 role_menus 关联）"""
        if self.postgresql:
            conn, cur = self._pg_conn()
            try:
                cur.execute("DELETE FROM role_menus WHERE role_id = %s", (role_id,))
                cur.execute("DELETE FROM roles WHERE id = %s", (role_id,))
                return cur.rowcount > 0
            finally:
                self._pg_close(conn, cur, commit=True)
        else:
            conn, cur = self._sqlite_conn()
            try:
                cur.execute("DELETE FROM role_menus WHERE role_id = ?", (role_id,))
                cur.execute("DELETE FROM roles WHERE id = ?", (role_id,))
                return cur.rowcount > 0
            finally:
                self._sqlite_close(conn, cur, commit=True)

    # ========== 模型路由管理 CRUD（多上游） ==========

    def _replace_model_routes_in_cursor(self, cur, model_config_id: int, routes: list):
        """在当前事务中替换模型路由。调用方负责提交或回滚事务。"""
        delete_sql = "DELETE FROM model_upstream_routes WHERE model_config_id = %s" if self.postgresql else \
                     "DELETE FROM model_upstream_routes WHERE model_config_id = ?"
        insert_sql = (
            "INSERT INTO model_upstream_routes (model_config_id, upstream_id, forward_model, protocol_converter, sort_order) "
            "VALUES (%s, %s, %s, %s, %s)"
        ) if self.postgresql else (
            "INSERT INTO model_upstream_routes (model_config_id, upstream_id, forward_model, protocol_converter, sort_order) "
            "VALUES (?, ?, ?, ?, ?)"
        )
        cur.execute(delete_sql, (model_config_id,))
        for route in routes or []:
            cur.execute(
                insert_sql,
                (
                    model_config_id,
                    route["upstream_id"],
                    route.get("forward_model", "") or "",
                    route.get("protocol_converter") or None,
                    route.get("sort_order", 0),
                )
            )

    def get_model_routes(self, model_config_id: int) -> list:
        """获取某个模型配置的所有路由（按 sort_order 排序）"""
        sql = (
            "SELECT mur.id, mur.model_config_id, mur.upstream_id, mur.forward_model, mur.protocol_converter, "
            "mur.sort_order, mur.is_active, mur.created_at, mur.updated_at, "
            "u.name as upstream_name, u.target_base_url, u.api_key, u.auth_mode, u.oauth_key, u.oauth_host, u.oauth_home, u.use_claude_features, u.use_roo_features, "
            "u.health_status "
            "FROM model_upstream_routes mur "
            "JOIN upstreams u ON mur.upstream_id = u.id "
            "WHERE mur.model_config_id = %s ORDER BY mur.sort_order"
        ) if self.postgresql else (
            "SELECT mur.id, mur.model_config_id, mur.upstream_id, mur.forward_model, mur.protocol_converter, "
            "mur.sort_order, mur.is_active, mur.created_at, mur.updated_at, "
            "u.name as upstream_name, u.target_base_url, u.api_key, u.auth_mode, u.oauth_key, u.oauth_host, u.oauth_home, u.use_claude_features, u.use_roo_features, "
            "u.health_status "
            "FROM model_upstream_routes mur "
            "JOIN upstreams u ON mur.upstream_id = u.id "
            "WHERE mur.model_config_id = ? ORDER BY mur.sort_order"
        )
        if self.postgresql:
            conn, cur = self._pg_conn()
            try:
                cur.execute(sql, (model_config_id,))
                return [
                    {
                        "id": r[0], "model_config_id": r[1], "upstream_id": r[2],
                        "forward_model": r[3] or "", "protocol_converter": r[4] or None,
                        "sort_order": r[5],
                        "is_active": r[6],
                        "created_at": r[7].isoformat() if r[7] else None,
                        "updated_at": r[8].isoformat() if r[8] else None,
                        "upstream_name": r[9], "target_base_url": r[10],
                        "api_key": r[11] or "",
                        "auth_mode": r[12] or "api_key",
                        "oauth_key": r[13] or "oauth/kimi-code",
                        "oauth_host": r[14] or "https://auth.kimi.com",
                        "oauth_home": r[15] or "",
                        "use_claude_features": bool(r[16]) if r[16] is not None else False,
                        "use_roo_features": bool(r[17]) if r[17] is not None else False,
                        "health_status": r[18] or 'healthy',
                    }
                    for r in cur.fetchall()
                ]
            finally:
                self._pg_close(conn, cur)
        else:
            conn, cur = self._sqlite_conn(row_factory=True)
            try:
                cur.execute(sql, (model_config_id,))
                return [dict(r) for r in cur.fetchall()]
            finally:
                self._sqlite_close(conn, cur)

    def get_all_model_routes(self) -> list:
        """获取所有多上游路由（用于 proxy 缓存加载）"""
        sql = (
            "SELECT mur.model_config_id, mur.upstream_id, mur.forward_model, mur.protocol_converter, mur.sort_order, "
            "u.target_base_url, u.api_key, u.auth_mode, u.oauth_key, u.oauth_host, u.oauth_home, u.use_claude_features, u.use_roo_features, "
            "u.health_status, mc.model_key "
            "FROM model_upstream_routes mur "
            "JOIN upstreams u ON mur.upstream_id = u.id "
            "JOIN model_configs mc ON mur.model_config_id = mc.id "
            "WHERE u.is_active = true AND mur.is_active = true AND mc.is_active = true AND mc.use_multi_upstream = true "
            "ORDER BY mc.model_key, mur.sort_order"
        ) if self.postgresql else (
            "SELECT mur.model_config_id, mur.upstream_id, mur.forward_model, mur.protocol_converter, mur.sort_order, "
            "u.target_base_url, u.api_key, u.auth_mode, u.oauth_key, u.oauth_host, u.oauth_home, u.use_claude_features, u.use_roo_features, "
            "u.health_status, mc.model_key "
            "FROM model_upstream_routes mur "
            "JOIN upstreams u ON mur.upstream_id = u.id "
            "JOIN model_configs mc ON mur.model_config_id = mc.id "
            "WHERE u.is_active = 1 AND mur.is_active = 1 AND mc.is_active = 1 AND mc.use_multi_upstream = 1 "
            "ORDER BY mc.model_key, mur.sort_order"
        )
        if self.postgresql:
            conn, cur = self._pg_conn()
            try:
                cur.execute(sql)
                return [
                    {
                        "model_config_id": r[0], "upstream_id": r[1],
                        "forward_model": r[2] or "", "protocol_converter": r[3] or None,
                        "sort_order": r[4],
                        "target_base_url": r[5], "api_key": r[6] or "",
                        "auth_mode": r[7] or "api_key",
                        "oauth_key": r[8] or "oauth/kimi-code",
                        "oauth_host": r[9] or "https://auth.kimi.com",
                        "oauth_home": r[10] or "",
                        "use_claude_features": bool(r[11]) if r[11] is not None else False,
                        "use_roo_features": bool(r[12]) if r[12] is not None else False,
                        "health_status": r[13] or 'healthy',
                        "model_key": r[14],
                    }
                    for r in cur.fetchall()
                ]
            finally:
                self._pg_close(conn, cur)
        else:
            conn, cur = self._sqlite_conn(row_factory=True)
            try:
                cur.execute(sql)
                return [dict(r) for r in cur.fetchall()]
            finally:
                self._sqlite_close(conn, cur)

    def create_model_route(self, model_config_id: int, upstream_id: int,
                           forward_model: str = "", protocol_converter: str = None, sort_order: int = 0) -> int:
        """创建模型路由"""
        if self.postgresql:
            conn, cur = self._pg_conn()
            try:
                cur.execute(
                    "INSERT INTO model_upstream_routes (model_config_id, upstream_id, forward_model, protocol_converter, sort_order) "
                    "VALUES (%s, %s, %s, %s, %s) RETURNING id",
                    (model_config_id, upstream_id, forward_model or "", protocol_converter, sort_order)
                )
                return cur.fetchone()[0]
            finally:
                self._pg_close(conn, cur, commit=True)
        else:
            conn, cur = self._sqlite_conn()
            try:
                cur.execute(
                    "INSERT INTO model_upstream_routes (model_config_id, upstream_id, forward_model, protocol_converter, sort_order) "
                    "VALUES (?, ?, ?, ?, ?)",
                    (model_config_id, upstream_id, forward_model or "", protocol_converter, sort_order)
                )
                return cur.lastrowid
            finally:
                self._sqlite_close(conn, cur, commit=True)

    def update_model_route(self, route_id: int, upstream_id: int = None,
                           forward_model: str = None, protocol_converter: str = None,
                           sort_order: int = None, is_active: bool = None) -> bool:
        """更新模型路由"""
        fields, params = [], []
        if upstream_id is not None:
            fields.append("upstream_id = %s" if self.postgresql else "upstream_id = ?")
            params.append(upstream_id)
        if forward_model is not None:
            fields.append("forward_model = %s" if self.postgresql else "forward_model = ?")
            params.append(forward_model)
        if protocol_converter is not None:
            fields.append("protocol_converter = %s" if self.postgresql else "protocol_converter = ?")
            params.append(protocol_converter)
        if sort_order is not None:
            fields.append("sort_order = %s" if self.postgresql else "sort_order = ?")
            params.append(sort_order)
        if is_active is not None:
            fields.append("is_active = %s" if self.postgresql else "is_active = ?")
            params.append(is_active)
        if not fields:
            return False
        fields.append("updated_at = CURRENT_TIMESTAMP" if self.postgresql else "updated_at = datetime('now')")
        params.append(route_id)
        sql = f"UPDATE model_upstream_routes SET {', '.join(fields)} WHERE id = %s" if self.postgresql else \
              f"UPDATE model_upstream_routes SET {', '.join(fields)} WHERE id = ?"
        if self.postgresql:
            conn, cur = self._pg_conn()
            try:
                cur.execute(sql, params)
                return cur.rowcount > 0
            finally:
                self._pg_close(conn, cur, commit=True)
        else:
            conn, cur = self._sqlite_conn()
            try:
                cur.execute(sql, params)
                return cur.rowcount > 0
            finally:
                self._sqlite_close(conn, cur, commit=True)

    def delete_model_route(self, route_id: int) -> bool:
        """删除模型路由"""
        sql = "DELETE FROM model_upstream_routes WHERE id = %s" if self.postgresql else "DELETE FROM model_upstream_routes WHERE id = ?"
        if self.postgresql:
            conn, cur = self._pg_conn()
            try:
                cur.execute(sql, (route_id,))
                return cur.rowcount > 0
            finally:
                self._pg_close(conn, cur, commit=True)
        else:
            conn, cur = self._sqlite_conn()
            try:
                cur.execute(sql, (route_id,))
                return cur.rowcount > 0
            finally:
                self._sqlite_close(conn, cur, commit=True)

    # ========== 上游健康检查方法 ==========

    def get_unhealthy_upstreams(self) -> list:
        """获取所有被标记为 unhealthy 的上游"""
        sql = "SELECT id, name, target_base_url FROM upstreams WHERE is_active = true AND health_status = 'unhealthy'"
        if self.postgresql:
            conn, cur = self._pg_conn()
            try:
                cur.execute(sql)
                return [{"id": r[0], "name": r[1], "target_base_url": r[2]} for r in cur.fetchall()]
            finally:
                self._pg_close(conn, cur)
        else:
            conn, cur = self._sqlite_conn(row_factory=True)
            try:
                cur.execute(sql)
                return [dict(r) for r in cur.fetchall()]
            finally:
                self._sqlite_close(conn, cur)

    def get_random_model_for_upstream(self, upstream_id: int) -> Optional[dict]:
        """随机获取上游关联的一个模型（优先多上游路由，否则 model_configs），用于健康检查"""
        # 先从多上游路由找
        sql = (
            "SELECT mur.forward_model, mc.model_key, u.api_key, u.auth_mode, u.oauth_key, u.oauth_host, u.oauth_home, u.use_claude_features, u.use_roo_features "
            "FROM model_upstream_routes mur "
            "JOIN model_configs mc ON mur.model_config_id = mc.id "
            "JOIN upstreams u ON mur.upstream_id = u.id "
            "WHERE mur.upstream_id = %s AND mur.is_active = true AND mc.is_active = true "
            "ORDER BY RANDOM() LIMIT 1"
        ) if self.postgresql else (
            "SELECT mur.forward_model, mc.model_key, u.api_key, u.auth_mode, u.oauth_key, u.oauth_host, u.oauth_home, u.use_claude_features, u.use_roo_features "
            "FROM model_upstream_routes mur "
            "JOIN model_configs mc ON mur.model_config_id = mc.id "
            "JOIN upstreams u ON mur.upstream_id = u.id "
            "WHERE mur.upstream_id = ? AND mur.is_active = 1 AND mc.is_active = 1 "
            "ORDER BY RANDOM() LIMIT 1"
        )
        if self.postgresql:
            conn, cur = self._pg_conn()
            try:
                cur.execute(sql, (upstream_id,))
                row = cur.fetchone()
                if row:
                    return {
                        "forward_model": row[0] or "",
                        "model_key": row[1],
                        "api_key": row[2] or "",
                        "auth_mode": row[3] or "api_key",
                        "oauth_key": row[4] or "oauth/kimi-code",
                        "oauth_host": row[5] or "https://auth.kimi.com",
                        "oauth_home": row[6] or "",
                        "use_claude_features": bool(row[7]) if row[7] is not None else False,
                        "use_roo_features": bool(row[8]) if row[8] is not None else False,
                    }
            finally:
                self._pg_close(conn, cur)
        else:
            conn, cur = self._sqlite_conn(row_factory=True)
            try:
                cur.execute(sql, (upstream_id,))
                row = cur.fetchone()
                if row:
                    return {
                        "forward_model": row[0] or "",
                        "model_key": row[1],
                        "api_key": row[2] or "",
                        "auth_mode": row[3] or "api_key",
                        "oauth_key": row[4] or "oauth/kimi-code",
                        "oauth_host": row[5] or "https://auth.kimi.com",
                        "oauth_home": row[6] or "",
                        "use_claude_features": bool(row[7]) if row[7] is not None else False,
                        "use_roo_features": bool(row[8]) if row[8] is not None else False,
                    }
            finally:
                self._sqlite_close(conn, cur)

        # 回退：从 model_configs 单上游模式找
        sql2 = (
            "SELECT mc.model_key, mc.forward_model, u.api_key, u.auth_mode, u.oauth_key, u.oauth_host, u.oauth_home, u.use_claude_features, u.use_roo_features "
            "FROM model_configs mc "
            "JOIN upstreams u ON mc.upstream_id = u.id "
            "WHERE mc.upstream_id = %s AND mc.is_active = true AND mc.use_multi_upstream = false "
            "ORDER BY RANDOM() LIMIT 1"
        ) if self.postgresql else (
            "SELECT mc.model_key, mc.forward_model, u.api_key, u.auth_mode, u.oauth_key, u.oauth_host, u.oauth_home, u.use_claude_features, u.use_roo_features "
            "FROM model_configs mc "
            "JOIN upstreams u ON mc.upstream_id = u.id "
            "WHERE mc.upstream_id = ? AND mc.is_active = 1 AND mc.use_multi_upstream = 0 "
            "ORDER BY RANDOM() LIMIT 1"
        )
        if self.postgresql:
            conn, cur = self._pg_conn()
            try:
                cur.execute(sql2, (upstream_id,))
                row = cur.fetchone()
                if row:
                    return {
                        "model_key": row[0],
                        "forward_model": row[1] or "",
                        "api_key": row[2] or "",
                        "auth_mode": row[3] or "api_key",
                        "oauth_key": row[4] or "oauth/kimi-code",
                        "oauth_host": row[5] or "https://auth.kimi.com",
                        "oauth_home": row[6] or "",
                        "use_claude_features": bool(row[7]) if row[7] is not None else False,
                        "use_roo_features": bool(row[8]) if row[8] is not None else False,
                    }
            finally:
                self._pg_close(conn, cur)
        else:
            conn, cur = self._sqlite_conn(row_factory=True)
            try:
                cur.execute(sql2, (upstream_id,))
                row = cur.fetchone()
                if row:
                    return {
                        "model_key": row[0],
                        "forward_model": row[1] or "",
                        "api_key": row[2] or "",
                        "auth_mode": row[3] or "api_key",
                        "oauth_key": row[4] or "oauth/kimi-code",
                        "oauth_host": row[5] or "https://auth.kimi.com",
                        "oauth_home": row[6] or "",
                        "use_claude_features": bool(row[7]) if row[7] is not None else False,
                        "use_roo_features": bool(row[8]) if row[8] is not None else False,
                    }
            finally:
                self._sqlite_close(conn, cur)

        return None

    def reset_upstream_health(self, upstream_id: int):
        """将上游标记为 healthy，重置连续失败计数"""
        self.update_upstream(upstream_id, health_status='healthy', consecutive_failures=0 if self.postgresql else 0)

    def get_user_usage_stats(self, user_id: int) -> dict:
        """获取用户用量统计：今日、本周、本月，以及各模型的明细。"""
        from datetime import datetime, date, timedelta

        self._ensure_token_usage_history_table()

        today = date.today()
        today_start = datetime.combine(today, datetime.min.time()).isoformat()
        tomorrow_start = datetime.combine(today + timedelta(days=1), datetime.min.time()).isoformat()

        # 本周一
        weekday = today.weekday()
        week_start_date = today - timedelta(days=weekday)

        # 本月1日
        month_start_date = date(today.year, today.month, 1)

        def _make_result(calls, cached_hit, cache_miss, tokens_output):
            """组装统计周期结果，统一计算命中、未命中和输出 Token 总量。"""
            total = (cached_hit or 0) + (cache_miss or 0) + (tokens_output or 0)
            return {
                "calls": calls or 0,
                "cached_hit_tokens": cached_hit or 0,
                "cache_miss_tokens": cache_miss or 0,
                "tokens_output": tokens_output or 0,
                "total_tokens": total,
            }

        if self.postgresql:
            conn, cur = self._pg_conn()
        else:
            conn, cur = self._sqlite_conn()

        try:
            # 当天统计只读取当前用户当天的成功调用，避免失败调用进入任何当天结果。
            if self.postgresql:
                cur.execute("""
                    SELECT
                        COUNT(*) AS calls,
                        COALESCE(SUM(cached_hit_tokens), 0) AS cached_hit,
                        COALESCE(SUM(cache_miss_tokens), 0) AS cache_miss,
                        COALESCE(SUM(tokens_output), 0) AS tokens_output
                    FROM llm_calls
                    WHERE user_id = %s
                      AND timestamp >= %s
                      AND timestamp < %s
                      AND call_status <> 'failed'
                """, (user_id, today_start, tomorrow_start))
            else:
                cur.execute("""
                    SELECT
                        COUNT(*) AS calls,
                        COALESCE(SUM(cached_hit_tokens), 0) AS cached_hit,
                        COALESCE(SUM(cache_miss_tokens), 0) AS cache_miss,
                        COALESCE(SUM(tokens_output), 0) AS tokens_output
                    FROM llm_calls
                    WHERE user_id = ?
                      AND timestamp >= ?
                      AND timestamp < ?
                      AND call_status <> 'failed'
                """, (user_id, today_start, tomorrow_start))
            row = cur.fetchone()
            day = _make_result(row[0], row[1], row[2], row[3])

            # 当天模型统计按日志原始模型聚合，并沿用未知模型名称处理。
            if self.postgresql:
                cur.execute("""
                    SELECT
                        original_model,
                        COUNT(*) AS calls,
                        COALESCE(SUM(cached_hit_tokens), 0) AS cached_hit,
                        COALESCE(SUM(cache_miss_tokens), 0) AS cache_miss,
                        COALESCE(SUM(tokens_output), 0) AS tokens_output
                    FROM llm_calls
                    WHERE user_id = %s
                      AND timestamp >= %s
                      AND timestamp < %s
                      AND call_status <> 'failed'
                    GROUP BY original_model
                    ORDER BY calls DESC
                """, (user_id, today_start, tomorrow_start))
            else:
                cur.execute("""
                    SELECT
                        original_model,
                        COUNT(*) AS calls,
                        COALESCE(SUM(cached_hit_tokens), 0) AS cached_hit,
                        COALESCE(SUM(cache_miss_tokens), 0) AS cache_miss,
                        COALESCE(SUM(tokens_output), 0) AS tokens_output
                    FROM llm_calls
                    WHERE user_id = ?
                      AND timestamp >= ?
                      AND timestamp < ?
                      AND call_status <> 'failed'
                    GROUP BY original_model
                    ORDER BY calls DESC
                """, (user_id, today_start, tomorrow_start))
            day_models = []
            for row in cur.fetchall():
                day_models.append({
                    "original_model": row[0] or "unknown",
                    "calls": row[1] or 0,
                    "cached_hit_tokens": row[2] or 0,
                    "cache_miss_tokens": row[3] or 0,
                    "tokens_output": row[4] or 0,
                })

            # 历史统计只读取今天以前的汇总行，重复行按现有数据直接累加。
            if self.postgresql:
                cur.execute("""
                    SELECT usage_day, model, call_count,
                           cache_miss_tokens, cached_hit_tokens, tokens_output
                    FROM token_usage_history
                    WHERE user_id = %s AND usage_day < %s
                """, (user_id, today))
            else:
                cur.execute("""
                    SELECT usage_day, model, call_count,
                           cache_miss_tokens, cached_hit_tokens, tokens_output
                    FROM token_usage_history
                    WHERE user_id = ? AND usage_day < ?
                """, (user_id, today.isoformat()))

            history_by_date_model = {}
            for row in cur.fetchall():
                raw_date = row[0]
                try:
                    if isinstance(raw_date, datetime):
                        usage_date = raw_date.date()
                    elif isinstance(raw_date, date):
                        usage_date = raw_date
                    else:
                        usage_date = date.fromisoformat(str(raw_date))
                except (TypeError, ValueError):
                    continue

                model_name = row[1] or "unknown"
                model_key = (usage_date, model_name)
                totals = history_by_date_model.setdefault(model_key, {
                    "calls": 0,
                    "cached_hit_tokens": 0,
                    "cache_miss_tokens": 0,
                    "tokens_output": 0,
                })
                totals["calls"] += row[2] or 0
                totals["cached_hit_tokens"] += row[4] or 0
                totals["cache_miss_tokens"] += row[3] or 0
                totals["tokens_output"] += row[5] or 0

            history_by_date = {}
            history_week = {
                "calls": 0,
                "cached_hit_tokens": 0,
                "cache_miss_tokens": 0,
                "tokens_output": 0,
            }
            history_month = {
                "calls": 0,
                "cached_hit_tokens": 0,
                "cache_miss_tokens": 0,
                "tokens_output": 0,
            }
            history_week_models = {}
            history_month_models = {}
            for (usage_date, model_name), totals in history_by_date_model.items():
                history_by_date[usage_date] = history_by_date.get(usage_date, 0) + (
                    totals["cached_hit_tokens"]
                    + totals["cache_miss_tokens"]
                    + totals["tokens_output"]
                )

                if usage_date >= week_start_date:
                    history_week["calls"] += totals["calls"]
                    history_week["cached_hit_tokens"] += totals["cached_hit_tokens"]
                    history_week["cache_miss_tokens"] += totals["cache_miss_tokens"]
                    history_week["tokens_output"] += totals["tokens_output"]
                    model_totals = history_week_models.setdefault(model_name, {
                        "original_model": model_name,
                        "calls": 0,
                        "cached_hit_tokens": 0,
                        "cache_miss_tokens": 0,
                        "tokens_output": 0,
                    })
                    model_totals["calls"] += totals["calls"]
                    model_totals["cached_hit_tokens"] += totals["cached_hit_tokens"]
                    model_totals["cache_miss_tokens"] += totals["cache_miss_tokens"]
                    model_totals["tokens_output"] += totals["tokens_output"]

                if usage_date >= month_start_date:
                    history_month["calls"] += totals["calls"]
                    history_month["cached_hit_tokens"] += totals["cached_hit_tokens"]
                    history_month["cache_miss_tokens"] += totals["cache_miss_tokens"]
                    history_month["tokens_output"] += totals["tokens_output"]
                    model_totals = history_month_models.setdefault(model_name, {
                        "original_model": model_name,
                        "calls": 0,
                        "cached_hit_tokens": 0,
                        "cache_miss_tokens": 0,
                        "tokens_output": 0,
                    })
                    model_totals["calls"] += totals["calls"]
                    model_totals["cached_hit_tokens"] += totals["cached_hit_tokens"]
                    model_totals["cache_miss_tokens"] += totals["cache_miss_tokens"]
                    model_totals["tokens_output"] += totals["tokens_output"]

            week = _make_result(
                history_week["calls"] + day["calls"],
                history_week["cached_hit_tokens"] + day["cached_hit_tokens"],
                history_week["cache_miss_tokens"] + day["cache_miss_tokens"],
                history_week["tokens_output"] + day["tokens_output"],
            )
            month = _make_result(
                history_month["calls"] + day["calls"],
                history_month["cached_hit_tokens"] + day["cached_hit_tokens"],
                history_month["cache_miss_tokens"] + day["cache_miss_tokens"],
                history_month["tokens_output"] + day["tokens_output"],
            )

            # 合并三个周期的模型数据，同一模型的当天结果加入周/月结果。
            day_model_map = {m["original_model"]: m for m in day_models}
            model_names = set(day_model_map) | set(history_week_models) | set(history_month_models)
            models = []
            for name in sorted(model_names):
                day_model = day_model_map.get(name, {
                    "calls": 0,
                    "cached_hit_tokens": 0,
                    "cache_miss_tokens": 0,
                    "tokens_output": 0,
                })
                week_model = history_week_models.get(name, {
                    "calls": 0,
                    "cached_hit_tokens": 0,
                    "cache_miss_tokens": 0,
                    "tokens_output": 0,
                })
                month_model = history_month_models.get(name, {
                    "calls": 0,
                    "cached_hit_tokens": 0,
                    "cache_miss_tokens": 0,
                    "tokens_output": 0,
                })
                week_has_data = name in history_week_models or name in day_model_map
                month_has_data = name in history_month_models or name in day_model_map
                week_result = {
                    "calls": week_model["calls"] + day_model["calls"],
                    "cached_hit_tokens": week_model["cached_hit_tokens"] + day_model["cached_hit_tokens"],
                    "cache_miss_tokens": week_model["cache_miss_tokens"] + day_model["cache_miss_tokens"],
                    "tokens_output": week_model["tokens_output"] + day_model["tokens_output"],
                }
                if week_has_data:
                    week_result = {
                        "original_model": name,
                        **week_result,
                    }
                month_result = {
                    "calls": month_model["calls"] + day_model["calls"],
                    "cached_hit_tokens": month_model["cached_hit_tokens"] + day_model["cached_hit_tokens"],
                    "cache_miss_tokens": month_model["cache_miss_tokens"] + day_model["cache_miss_tokens"],
                    "tokens_output": month_model["tokens_output"] + day_model["tokens_output"],
                }
                if month_has_data:
                    month_result = {
                        "original_model": name,
                        **month_result,
                    }
                models.append({
                    "original_model": name,
                    "day": day_model,
                    "week": week_result,
                    "month": month_result,
                })

            # 今天只有存在成功调用时才进入活动日，历史日期全部来自汇总表。
            usage_by_date = dict(history_by_date)
            if day["calls"] > 0:
                usage_by_date[today] = day["total_tokens"]

            total_tokens = 0
            peak_daily_tokens = 0
            for daily_tokens in usage_by_date.values():
                total_tokens += daily_tokens
                peak_daily_tokens = max(peak_daily_tokens, daily_tokens)

            current_streak_days = 0
            streak_date = today
            while streak_date in usage_by_date:
                current_streak_days += 1
                streak_date -= timedelta(days=1)

            longest_streak_days = 0
            streak_length = 0
            previous_date = None
            for usage_date in sorted(usage_by_date):
                if previous_date is not None and usage_date == previous_date + timedelta(days=1):
                    streak_length += 1
                else:
                    streak_length = 1
                longest_streak_days = max(longest_streak_days, streak_length)
                previous_date = usage_date

            activity_days = []
            first_activity_date = today - timedelta(days=364)
            for day_offset in range(365):
                activity_date = first_activity_date + timedelta(days=day_offset)
                activity_days.append({
                    # 热力图自然日日期。
                    "date": activity_date.isoformat(),
                    # 当前用户该自然日的 Token 消耗。
                    "total_tokens": int(usage_by_date.get(activity_date, 0)),
                })

            usage_activity = {
                # 当前用户全历史 Token 消耗总量。
                "total_tokens": total_tokens,
                # 当前用户单个自然日的最大 Token 消耗。
                "peak_daily_tokens": peak_daily_tokens,
                # 从服务器本地今天向前连续有调用记录的天数。
                "current_streak_days": current_streak_days,
                # 当前用户全部活跃自然日中的最长连续天数。
                "longest_streak_days": longest_streak_days,
                # 最近 365 个自然日的每日 Token 消耗。
                "days": activity_days,
            }

            return {
                "day": day,
                "week": week,
                "month": month,
                "models": models,
                "usage_activity": usage_activity,
            }
        finally:
            if self.postgresql:
                self._pg_close(conn, cur)
            else:
                self._sqlite_close(conn, cur)


    def increment_upstream_failures(self, upstream_id: int, max_failures: int = 3) -> bool:
        """递增上游连续失败计数，返回本次是否达到 unhealthy 阈值。"""
        reached_threshold = False
        if self.postgresql:
            conn, cur = self._pg_conn()
            try:
                cur.execute(
                    "UPDATE upstreams SET consecutive_failures = consecutive_failures + 1, "
                    "updated_at = CURRENT_TIMESTAMP WHERE id = %s RETURNING consecutive_failures",
                    (upstream_id,)
                )
                row = cur.fetchone()
                new_count = row[0] if row else 0
                if new_count >= max_failures:
                    reached_threshold = True
                    cur.execute(
                        "UPDATE upstreams SET health_status = 'unhealthy', consecutive_failures = 0, "
                        "updated_at = CURRENT_TIMESTAMP WHERE id = %s", (upstream_id,)
                    )
            finally:
                self._pg_close(conn, cur, commit=True)
        else:
            conn, cur = self._sqlite_conn()
            try:
                cur.execute(
                    "UPDATE upstreams SET consecutive_failures = consecutive_failures + 1, "
                    "updated_at = datetime('now') WHERE id = ?",
                    (upstream_id,)
                )
                conn.commit()
                cur.execute("SELECT consecutive_failures FROM upstreams WHERE id = ?", (upstream_id,))
                row = cur.fetchone()
                new_count = row[0] if row else 0
                if new_count >= max_failures:
                    reached_threshold = True
                    cur.execute(
                        "UPDATE upstreams SET health_status = 'unhealthy', consecutive_failures = 0, "
                        "updated_at = datetime('now') WHERE id = ?", (upstream_id,)
                    )
            finally:
                self._sqlite_close(conn, cur, commit=True)

        return reached_threshold
