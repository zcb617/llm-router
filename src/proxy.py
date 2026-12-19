"""
代理核心模块 - mitmproxy addon，URL前缀匹配+重写+透明转发
"""
from mitmproxy import http
from mitmproxy.addonmanager import Loader
from mitmproxy.net.server_spec import parse as parse_server_spec

import logging
import json
import hashlib
import asyncio
import uuid
import threading
import time
import queue
from datetime import datetime, timedelta
from pathlib import Path
from typing import Optional
from urllib.parse import parse_qs, unquote, urlparse

from src.protocol_converter_registry import get_protocol_converter
from src.final_response import build_final_response
from src.asr_logging import asr_response_details, capture_asr_request
from src.asr_service import ASR_UPSTREAM_URL
from src.chat_completion_cache_tokens import chat_completion_cache_tokens_parser
from src.kimi_cli_auth import KIMI_CLI_OAUTH_BASE_URL, KimiCliAuthManager
from src.codex_cli_auth import (
    CodexCliAuthManager,
    CODEX_PROMPT_CACHE_AFFINITY_TTL_SECONDS,
    CodexResponsesChatStreamConverter,
    convert_codex_responses_to_chat,
    ensure_usage_in_upstream_response,
    host_from_url,
    is_chat_completions_path,
    is_codex_search_path,
    prepare_codex_responses_body,
    resolve_codex_base_url,
    resolve_codex_outbound_url,
)
from src.codex_image_compression import (
    compress_codex_image_data_uris,
    compress_codex_image_json_body,
)
from src.codex_outbound_client import (
    CodexOutboundError,
    build_outbound_diagnostics,
    send_via_codex_outbound,
    start_codex_connect_tunnel,
    start_codex_http_stream,
    stop_codex_connect_tunnel,
    stop_codex_http_stream,
)
from src.responses_cache_tokens import responses_cache_tokens_parser
from src.stream_relay import (
    FAILURE_RECORDED_HEADER,
    RELAY_TOKEN_HEADER,
    SELECTED_UPSTREAM_HEADER,
    SELECTED_URL_HEADER,
    SELECTED_FORWARD_MODEL_HEADER,
    SELECTED_REQUEST_SIZE_HEADER,
    StreamRelayServer,
)

logger = logging.getLogger(__name__)
_CODEX_WS_UPSTREAM_IDLE_TIMEOUT_SECONDS = 60.0
_CODEX_WS_CAPACITY_RETRY_DELAY_SECONDS = 8.0
_CODEX_WS_CAPACITY_MAX_RETRIES = 3


class LLMRouterException(Exception):
    """路由调用异常共同根类，用于区分网络异常与业务异常。"""


class NetworkException(LLMRouterException):
    """网络异常父类，用于统一承载客户端断开和通用网络错误。"""


class BusinessException(LLMRouterException):
    """业务处理异常父类，用于统一判断协议业务状态。"""


class ResponseInterruptedException(BusinessException):
    """Codex Responses 明确报告调用被中断时使用的业务异常类型。"""


class ClientDisconnectedException(NetworkException):
    """客户端主动断开连接时使用的网络异常类型。"""


class GeneralNetworkException(NetworkException):
    """除客户端主动断开之外的通用网络异常类型。"""


class LLMRouterAddon:
    """
    mitmproxy addon，实现LLM路由和记录
    """
    _UPSTREAM_STRIPPED_HEADERS = {
        "host",
        "connection",
        "proxy-connection",
        "keep-alive",
        "transfer-encoding",
        "te",
        "trailer",
        "upgrade",
        "content-length",
        "authorization",
        "x-api-key",
    }

    
    def __init__(self, config=None, storage=None, codex_bridge_url=None, codex_bridge_token=None, asr_service=None):
        self._external_storage = storage  # 从外部传入的 storage（已初始化数据库表）
        # 延迟导入避免循环依赖
        if config is None:
            # 从配置文件加载
            config_file = Path(".llm_router_config.json")
            if config_file.exists():
                with open(config_file) as f:
                    raw_config = json.load(f)
                from src.config import Config, ProxyConfig, DatabaseConfig, PostgreSQLConfig

                # 解析数据库配置
                db_config = raw_config.get("database", {})
                postgresql = None
                if db_config.get("postgresql"):
                    pg = db_config["postgresql"]
                    postgresql = PostgreSQLConfig(
                        host=pg.get("host", "localhost"),
                        port=pg.get("port", 5432),
                        user=pg.get("user", ""),
                        password=pg.get("password", ""),
                        dbname=pg.get("dbname", "llm_router")
                    )

                config = Config(
                    proxy=ProxyConfig(
                        listen_port=raw_config["proxy"]["listen_port"],
                        model_mappings={},  # 不再从配置文件读取
                        default_model=raw_config["proxy"].get("default_model"),
                        auto_retry_max_attempts=int(raw_config["proxy"].get("auto_retry_max_attempts", 1)),
                        codex_ws_upstream_idle_timeout_seconds=float(
                            raw_config["proxy"].get("codex_ws_upstream_idle_timeout_seconds")
                            if raw_config["proxy"].get("codex_ws_upstream_idle_timeout_seconds") is not None else 60.0
                        ),
                    ),
                    database=DatabaseConfig(
                        path=db_config.get("path", "./data/llm_calls.db"),
                        postgresql=postgresql
                    )
                )

        if config is None:
            from src.config import Config, ProxyConfig, DatabaseConfig
            config = Config(
                proxy=ProxyConfig(listen_port=38888, model_mappings={}, default_model=None),
                database=DatabaseConfig(path="./data/llm_calls.db", postgresql=None),
            )

        self.config = config
        self._asr_service = asr_service  # 可选的本机 ASR 转发服务
        self._codex_bridge_url = (codex_bridge_url or "").rstrip("/")
        self._codex_bridge_token = codex_bridge_token or ""

        # 模型配置缓存（从数据库加载）
        self._model_cache = {}  # model_key -> {target_base_url, api_key, forward_model}  or {multi_upstream: True, routes: [...]}
        self._default_model_key = None  # 默认模型的 key
        self._upstream_health_lock = threading.RLock()  # 上游健康状态与模型缓存发布的并发保护锁

        # 延迟初始化组件
        self._capturer = None
        self._storage = None
        self._pending_requests = {}  # flow_id -> CapturedRequest
        self._pending_requests_lock = threading.Lock()
        self._codex_http_stream_processes = set()  # 正在为 HTTP 流式调用工作的 Rust 子进程集合。
        self._codex_ws_flows = {}  # 活动 Codex WS flow，供代理退出时完成调用记录。
        self._codex_ws_idle_timers = {}  # 活动 Codex WS 调用的上游业务空闲计时器，按 call_id 索引。
        self._codex_ws_capacity_retry_timers = {}  # 等待上游容量恢复的 Codex WS 重试计时器，按 call_id 索引。

        # 健康检查定时器
        self._health_check_timer = None
        self._health_check_interval = 60  # 秒
        self._health_check_started = False
        self._token_usage_history_started = False  # 历史 Token 使用每日调度线程是否已启动

        # API key 校验缓存
        self._api_key_cache = {}
        self._api_key_cache_lock = threading.Lock()
        self._api_key_cache_ttl = getattr(self.config.proxy, "api_key_cache_ttl_seconds", 60)
        self._api_key_negative_ttl = getattr(self.config.proxy, "api_key_negative_cache_ttl_seconds", 10)
        self._auto_retry_max_attempts = max(0, int(getattr(self.config.proxy, "auto_retry_max_attempts", 1)))

        # 调用记录异步落库队列（避免阻塞请求主循环）
        self._save_queue = queue.Queue(maxsize=max(100, getattr(self.config.proxy, "call_save_queue_size", 5000)))
        self._save_worker_count = max(1, getattr(self.config.proxy, "call_save_workers", 2))
        self._save_workers_started = False

        # Codex prompt cache 亲和关系异步同步队列。单 worker 保证同一 key 的
        # upsert/touch 顺序，不影响请求热路径。
        self._prompt_cache_affinity_sync_queue = queue.Queue(
            maxsize=max(100, getattr(self.config.proxy, "call_save_queue_size", 5000))
        )
        self._prompt_cache_affinity_sync_worker_started = False

        # 上游连接复用客户端（多上游同步转发 + 健康检查）
        self._http_client = None
        self._http_client_lock = threading.Lock()
        self._kimi_cli_auth = KimiCliAuthManager(Path(__file__).resolve().parent.parent)
        self._codex_cli_auth = CodexCliAuthManager()

        self._stream_relay = StreamRelayServer(
            self._record_upstream_failure,
            connect_timeout=10.0,
        )
    
    @property
    def capturer(self):
        if self._capturer is None:
            from src.capture import DataCapturer
            self._capturer = DataCapturer()
        return self._capturer

    @property
    def storage(self):
        if self._storage is None:
            if self._external_storage is not None:
                # 使用从外部传入的 storage（已由 start.py 完成表初始化）
                self._storage = self._external_storage
            else:
                from src.storage import CallStorage
                self._storage = CallStorage(
                    self.config.database.path,
                    self.config.database.postgresql
                )
        return self._storage

    def clear_api_key_cache(self):
        """清空 API key 缓存（在密钥增删改后调用）。"""
        with self._api_key_cache_lock:
            self._api_key_cache.clear()

    def _verify_api_key_cached(self, user_api_key: str) -> Optional[dict]:
        """带 TTL 的 API key 缓存校验。"""
        now = time.time()
        with self._api_key_cache_lock:
            cached = self._api_key_cache.get(user_api_key)
            if cached and cached["expires_at"] > now:
                return cached["value"]

        from src.console_api import verify_api_key
        key_info = verify_api_key(user_api_key, self.storage)
        ttl = self._api_key_cache_ttl if key_info else self._api_key_negative_ttl
        expires_at = now + max(1, ttl)

        with self._api_key_cache_lock:
            if len(self._api_key_cache) > 10000:
                self._api_key_cache = {
                    k: v for k, v in self._api_key_cache.items() if v["expires_at"] > now
                }
            self._api_key_cache[user_api_key] = {
                "value": key_info,
                "expires_at": expires_at,
            }

        return key_info

    def _get_http_client(self):
        if self._http_client is not None:
            return self._http_client

        with self._http_client_lock:
            if self._http_client is not None:
                return self._http_client

            import httpx
            self._http_client = httpx.Client(
                timeout=httpx.Timeout(connect=10.0, read=300.0, write=30.0, pool=10.0),
                limits=httpx.Limits(max_connections=256, max_keepalive_connections=64),
                follow_redirects=False,
                http2=False,
            )
            return self._http_client

    def _is_kimi_cli_auth(self, cfg: dict) -> bool:
        return self._kimi_cli_auth.is_kimi_cli_auth(cfg or {})

    @staticmethod
    def _is_codex_cli_oauth(cfg: dict) -> bool:
        return CodexCliAuthManager.is_codex_cli_oauth(cfg or {})

    @staticmethod
    def _is_codex_auth(cfg: dict) -> bool:
        return (cfg or {}).get("auth_mode") == "codex"

    def _resolve_target_base_url(self, cfg: dict) -> str:
        if self._is_kimi_cli_auth(cfg):
            return cfg.get("target_base_url") or KIMI_CLI_OAUTH_BASE_URL
        if self._is_codex_cli_oauth(cfg):
            # Prefer 指定 oauth_home 的 config.toml openai_base_url; fallback to Codex default.
            return cfg.get("target_base_url") or resolve_codex_base_url(oauth_home=cfg.get("oauth_home") or None)
        return cfg.get("target_base_url", "")

    @staticmethod
    def _normalize_path_for_base(target_base_url: str, path: str) -> str:
        normalized_path = path if path.startswith("/") else f"/{path}"
        base = (target_base_url or "").rstrip("/")
        if normalized_path.startswith("/v1/") and base.lower().endswith("/v1"):
            return normalized_path[len("/v1"):]
        return normalized_path

    def _build_kimi_cli_headers(self, full_url: str, cfg: dict) -> list[tuple[str, str]]:
        auth_mode = (cfg.get("auth_mode") or "api_key")
        if auth_mode != "kimi_cli_oauth":
            raise RuntimeError(f"Invalid auth_mode for kimi header builder: {auth_mode}")
        access_token = self._kimi_cli_auth.resolve_access_token(
            auth_mode=auth_mode,
            api_key="",
            oauth_key=cfg.get("oauth_key") or "oauth/kimi-code",
            oauth_host=cfg.get("oauth_host") or "https://auth.kimi.com",
            oauth_home=cfg.get("oauth_home") or None,
        )
        if not access_token:
            raise RuntimeError("No access token available for kimi_cli_oauth upstream")

        parsed = urlparse(full_url)
        host = parsed.netloc
        if not host:
            raise RuntimeError(f"Invalid upstream url: {full_url}")
        return self._kimi_cli_auth.build_full_headers(host=host, access_token=access_token)

    @staticmethod
    def _send_ordered_request(client, method: str, full_url: str, req_data: bytes, req_headers: list[tuple[str, str]]):
        req = client.build_request(method, full_url, headers=req_headers, content=req_data)
        return client.send(req)

    @staticmethod
    def _apply_ordered_headers_to_flow(flow, headers: list[tuple[str, str]]) -> None:
        flow.request.headers.clear()
        for key, value in headers:
            flow.request.headers[key] = value

    @staticmethod
    def _infer_call_status(response_status: Optional[int], response_body: Optional[str]) -> str:
        """根据响应状态码和响应体判定调用结果。"""
        if response_status is not None and not (200 <= response_status < 300):
            return "failed"

        body = response_body or ""
        body_lower = body.lower()
        if (
            "event:error" in body_lower
            or "event: error" in body_lower
            or '"type":"error"' in body_lower
            or '"type": "error"' in body_lower
            or "response.failed" in body_lower
            or '"type":"api_error"' in body_lower
            or '"type": "api_error"' in body_lower
            or "the server had an error while processing your request" in body_lower
        ):
            return "failed"

        stripped = body.lstrip()
        if stripped.startswith("{") and '"error"' in body_lower:
            return "failed"

        return "success"

    @staticmethod
    def _detect_business_protocol(flow) -> Optional[str]:
        """识别业务协议类型：anthropic / responses / chat。

        复用现有识别依据：codex_response_protocol、入口路径、protocol_converter。
        """
        proto = flow.metadata.get("codex_response_protocol")
        if proto == "responses":
            return "responses"
        if proto == "chat_completions":
            return "chat"
        path = (
            flow.metadata.get("multi_upstream_original_path")
            or getattr(flow.request, "path", "")
            or ""
        )
        path = path.split("?", 1)[0]
        if path.endswith("/v1/messages") or path.endswith("/messages"):
            return "anthropic"
        if path.endswith("/v1/responses") or path.endswith("/responses"):
            return "responses"
        if path.endswith("/v1/chat/completions") or path.endswith("/chat/completions"):
            return "chat"
        return None

    @staticmethod
    def _judge_business(
        flow,
        body: Optional[str],
        stream_type: str,
        *,
        default_status: str = "failed",
    ) -> tuple[str, Optional[str]]:
        """业务判断：拿完整数据包，按协议看整个数据包完不完整。

        完整 → ("success", None)；不完整 → (default_status, 原因)。
        未识别协议按通用规则回退；业务完成标记优先于网络异常默认状态。
        """
        if not body:
            return default_status, "empty_body"
        if flow.metadata.get("codex_endpoint_kind") == "search":
            response = getattr(flow, "response", None)
            status_code = getattr(response, "status_code", None)
            if status_code is None:
                return default_status, "missing_http_status"
            if not 200 <= status_code < 300:
                return default_status, "upstream_http_error"
            try:
                search_response = json.loads(body)
            except (TypeError, ValueError):
                return default_status, "invalid_search_response_json"
            if not isinstance(search_response, dict):
                return default_status, "invalid_search_response_json"
            if search_response.get("error") or search_response.get("detail"):
                return default_status, "upstream_error"
            if not isinstance(search_response.get("output"), str):
                return default_status, "missing_search_output"
            search_results = search_response.get("results")
            if search_results is not None and not isinstance(search_results, list):
                return default_status, "invalid_search_results"
            encrypted_output = search_response.get("encrypted_output")
            if encrypted_output is not None and not isinstance(encrypted_output, str):
                return default_status, "invalid_search_encrypted_output"
            return "success", None
        if flow.metadata.get("codex_endpoint_kind") == "image":
            response = getattr(flow, "response", None)
            status_code = getattr(response, "status_code", None)
            if status_code is None:
                return default_status, "missing_http_status"
            if not 200 <= status_code < 300:
                return default_status, "upstream_http_error"
            try:
                image_response = json.loads(body)
            except (TypeError, ValueError):
                return default_status, "invalid_image_response_json"
            if not isinstance(image_response, dict):
                return default_status, "missing_image_data"
            if image_response.get("error") is not None:
                return default_status, "upstream_error"
            image_items = image_response.get("data")
            if not isinstance(image_items, list) or not image_items:
                return default_status, "missing_image_data"
            has_image_result = any(
                isinstance(item, dict)
                and any(
                    isinstance(item.get(field), str) and item[field].strip()
                    for field in ("b64_json", "url")
                )
                for item in image_items
            )
            if not has_image_result:
                return default_status, "missing_image_data"
            return "success", None
        protocol = LLMRouterAddon._detect_business_protocol(flow)
        if protocol == "anthropic":
            # 流式看 message_stop 事件；非流式完整 JSON 看 stop_reason 字段
            if '"message_stop"' in body or '"type":"message_stop"' in body:
                return "success", None
            if stream_type != "stream" and '"stop_reason"' in body:
                return "success", None
            return default_status, "missing_message_stop"
        if protocol == "responses":
            # 流式看 response.completed 事件；非流式完整 JSON 看 status=completed
            if "response.completed" in body:
                return "success", None
            if stream_type != "stream" and '"status":"completed"' in body.replace(" ", ""):
                return "success", None
            return default_status, "missing_response_completed"
        if protocol == "chat":
            # 流式看 finish_reason + [DONE]；非流式完整 JSON 看 finish_reason 字段
            if stream_type == "stream":
                if '"finish_reason"' in body and "[DONE]" in body:
                    return "success", None
                return default_status, "missing_finish_reason_or_done"
            if '"finish_reason"' in body:
                return "success", None
            return default_status, "missing_finish_reason"
        # 未识别协议：无法按协议校验，回退到通用错误关键字判定
        return LLMRouterAddon._infer_call_status(None, body), None

    @staticmethod
    def _raise_if_codex_websocket_response_interrupted(response_frame: str):
        """识别 Codex WS 的 interrupted incomplete 事件并转换为业务取消异常。"""
        try:
            event = json.loads(response_frame)
        except (TypeError, ValueError):
            return
        if not isinstance(event, dict) or event.get("type") != "response.incomplete":
            return

        response = event.get("response")
        if isinstance(response, dict):
            incomplete_details = response.get("incomplete_details")
        else:
            incomplete_details = event.get("incomplete_details")
        if (
            isinstance(incomplete_details, dict)
            and incomplete_details.get("reason") == "interrupted"
        ):
            raise ResponseInterruptedException("response_interrupted")

    def _judge_codex_websocket_business(
        self,
        flow,
        response_frames: list[str],
        *,
        default_status: str,
    ) -> tuple[str, Optional[str]]:
        """按 Codex WS 协议标记判断业务状态，并将业务异常映射为调用状态。"""
        response_body = "\n".join(response_frames)
        if not response_body:
            return default_status, "no_response"

        business_status, business_error = self._judge_business(
            flow,
            response_body,
            "stream",
            default_status=default_status,
        )
        if business_status == "success":
            return business_status, business_error

        try:
            for response_frame in response_frames:
                self._raise_if_codex_websocket_response_interrupted(response_frame)
        except BusinessException as exception:
            if isinstance(exception, ResponseInterruptedException):
                return "cancelled", "response_interrupted"
            return "failed", str(exception) or "business_error"

        return business_status, business_error

    @staticmethod
    def _record_protocol_downstream_return(
        flow: http.HTTPFlow,
        event_payloads: list[str],
        returned_bytes: int,
    ) -> dict:
        """记录转换回调交还给 mitmproxy 的事件；不代表客户端已经收到。"""
        diagnostics = flow.metadata.setdefault(
            "protocol_downstream_diagnostics",
            {
                "returned_chunks": 0,
                "returned_events": 0,
                "returned_bytes": 0,
                "response_completed_returned": False,
                "last_sequence_number": None,
                "tail_events": [],
                "eof_seen": False,
                "last_return_at": None,
            },
        )
        if returned_bytes > 0:
            diagnostics["returned_chunks"] += 1
            diagnostics["last_return_at"] = time.time()
        diagnostics["returned_events"] += len(event_payloads)
        diagnostics["returned_bytes"] += returned_bytes

        tail_events = list(diagnostics.get("tail_events") or [])
        for payload in event_payloads:
            try:
                event = json.loads(payload)
            except (TypeError, ValueError):
                event = {}

            event_type = event.get("type") or "invalid_json"
            sequence_number = event.get("sequence_number")
            if isinstance(sequence_number, int):
                diagnostics["last_sequence_number"] = sequence_number
            if event_type == "response.completed":
                diagnostics["response_completed_returned"] = True

            tail_events.append(
                {
                    "type": event_type,
                    "sequence_number": sequence_number,
                    "item_id": event.get("item_id"),
                    "output_index": event.get("output_index"),
                }
            )

        diagnostics["tail_events"] = tail_events[-8:]
        return diagnostics

    @staticmethod
    def _stream_connection_timeline(flow: http.HTTPFlow) -> str:
        """生成流异常时间线；所有时间均相对当前 flow 创建时间。"""
        origin = flow.timestamp_created

        def elapsed_ms(timestamp):
            if timestamp is None:
                return None
            return round((timestamp - origin) * 1000, 3)

        client = flow.client_conn
        server = flow.server_conn
        upstream = flow.metadata.get("protocol_upstream_diagnostics") or {}
        downstream = flow.metadata.get("protocol_downstream_diagnostics") or {}
        response = flow.response
        error = flow.error

        timeline = {
            "error_at_ms": elapsed_ms(getattr(error, "timestamp", None)),
            "upstream_headers_at_ms": elapsed_ms(upstream.get("headers_at")),
            "upstream_first_chunk_at_ms": elapsed_ms(upstream.get("first_chunk_at")),
            "upstream_last_chunk_at_ms": elapsed_ms(upstream.get("last_chunk_at")),
            "upstream_clean_eof_at_ms": elapsed_ms(upstream.get("clean_eof_at")),
            "downstream_last_return_at_ms": elapsed_ms(downstream.get("last_return_at")),
            "response_end_at_ms": elapsed_ms(getattr(response, "timestamp_end", None)),
            "client_conn_start_at_ms": elapsed_ms(getattr(client, "timestamp_start", None)),
            "client_conn_end_at_ms": elapsed_ms(getattr(client, "timestamp_end", None)),
            "server_conn_start_at_ms": elapsed_ms(getattr(server, "timestamp_start", None)),
            "server_conn_end_at_ms": elapsed_ms(getattr(server, "timestamp_end", None)),
            "upstream_chunks": upstream.get("chunks", 0),
            "upstream_bytes": upstream.get("bytes", 0),
            "client_peer": getattr(client, "peername", None),
            "client_sock": getattr(client, "sockname", None),
            "client_state": str(getattr(client, "state", None)),
            "server_peer": getattr(server, "peername", None),
            "server_sock": getattr(server, "sockname", None),
            "server_state": str(getattr(server, "state", None)),
            "server_error": getattr(server, "error", None),
        }
        return json.dumps(timeline, ensure_ascii=False, separators=(",", ":"), default=str)

    @staticmethod
    def _is_invalid_encrypted_content_response(response_body: Optional[str | bytes]) -> bool:
        """识别 Codex OAuth 返回的确定性 encrypted content 解密错误。"""
        if response_body is None:
            return False
        body_text = (
            response_body.decode("utf-8", errors="replace")
            if isinstance(response_body, (bytes, bytearray))
            else str(response_body)
        )
        payloads = []
        if body_text.strip():
            try:
                payloads.append(json.loads(body_text))
            except (TypeError, ValueError):
                pass
        for line in body_text.splitlines():
            if not line.startswith("data:"):
                continue
            data = line[5:].strip()
            if not data or data == "[DONE]":
                continue
            try:
                payloads.append(json.loads(data))
            except (TypeError, ValueError):
                continue

        pending = list(payloads)
        while pending:
            payload = pending.pop()
            if isinstance(payload, dict):
                error = payload.get("error")
                if isinstance(error, dict) and error.get("code") == "invalid_encrypted_content":
                    return True
                if payload.get("type") == "error" and payload.get("code") == "invalid_encrypted_content":
                    return True
                pending.extend(value for value in payload.values() if isinstance(value, (dict, list)))
            elif isinstance(payload, list):
                pending.extend(payload)
        return False

    @staticmethod
    def _is_retryable_api_error(response_status: Optional[int], response_body: Optional[str]) -> bool:
        """仅识别可自动重试的 server-internal api_error 场景。"""
        if LLMRouterAddon._is_invalid_encrypted_content_response(response_body):
            return False
        if response_status is None or not (200 <= response_status < 300):
            return False
        body_lower = (response_body or "").lower()
        return (
            '"type":"api_error"' in body_lower
            or '"type": "api_error"' in body_lower
        ) and "the server had an error while processing your request" in body_lower

    def _retry_upstream_once(self, flow: http.HTTPFlow, captured_req) -> Optional[tuple[int, dict, str]]:
        """对同一上游请求执行一次补偿重试，返回 (status_code, headers, body)。"""
        req_body = captured_req.body
        req_data = req_body.encode("utf-8") if isinstance(req_body, str) else req_body
        # 保留原先注入后的上游请求头，去掉由客户端库自动管理的头。
        req_headers = {
            k: v for k, v in dict(flow.request.headers).items()
            if k.lower() not in self._UPSTREAM_STRIPPED_HEADERS
        }
        auth_header = flow.request.headers.get("Authorization")
        if auth_header:
            req_headers["Authorization"] = auth_header

        client = self._get_http_client()
        resp = client.request(
            captured_req.method,
            captured_req.url,
            content=req_data,
            headers=req_headers,
        )
        resp_body = resp.content.decode("utf-8", errors="replace") if resp.content else ""
        return resp.status_code, dict(resp.headers), resp_body

    def _start_save_workers(self):
        if self._save_workers_started:
            return
        self._save_workers_started = True
        for idx in range(self._save_worker_count):
            threading.Thread(
                target=self._save_worker_loop,
                name=f"llm-router-save-worker-{idx + 1}",
                daemon=True,
            ).start()
        logger.info(f"Call save workers started: {self._save_worker_count}")

    def _enqueue_call_save(self, payload: dict):
        try:
            self._save_queue.put_nowait(payload)
        except queue.Full:
            logger.warning("Call save queue is full, dropping one record")

    def _is_postgresql_connection_error(self, exc):
        """判断调用记录保存异常是否属于可重试的 PostgreSQL 连接级异常。"""
        try:
            import psycopg2
        except ImportError:
            return False
        return isinstance(exc, (psycopg2.OperationalError, psycopg2.InterfaceError))

    def _save_worker_loop(self):
        while True:
            payload = self._save_queue.get()
            try:
                operation = payload.pop("_call_save_operation", None)
                if operation != "activity" and not payload.get("final_responses_body"):
                    try:
                        payload["final_responses_body"] = build_final_response(
                            payload.get("response_body")
                        )
                    except Exception:
                        logger.warning(
                            "Failed to parse final response for call_id=%s",
                            payload.get("call_id"),
                            exc_info=True,
                        )
                retry_delays = (0.5, 1.0)
                for attempt in range(3):
                    try:
                        if operation == "activity":
                            self.storage.update_call_activity(**payload)
                        elif operation == "finalize":
                            self.storage.finalize_call_with_user(**payload)
                        else:
                            self.storage.save_call_with_user(**payload)
                        break
                    except Exception as exc:
                        if not self._is_postgresql_connection_error(exc) or attempt == 2:
                            raise
                        delay = retry_delays[attempt]
                        logger.warning(
                            "Retrying call record save: operation=%s attempt=%s/3 "
                            "delay=%.1fs error=%s",
                            operation,
                            attempt + 2,
                            delay,
                            exc,
                        )
                        time.sleep(delay)
            except Exception as e:
                logger.error(f"Failed to save call record in worker: {e}", exc_info=True)
            finally:
                self._save_queue.task_done()

    def _start_prompt_cache_affinity_sync_worker(self):
        if self._prompt_cache_affinity_sync_worker_started:
            return
        self._prompt_cache_affinity_sync_worker_started = True
        threading.Thread(
            target=self._prompt_cache_affinity_sync_worker_loop,
            name="llm-router-prompt-cache-affinity-worker",
            daemon=True,
        ).start()
        logger.info("Prompt cache affinity sync worker started")

    def _enqueue_prompt_cache_affinity_sync(self, event: dict) -> bool:
        try:
            self._prompt_cache_affinity_sync_queue.put_nowait(event)
            return True
        except queue.Full:
            logger.warning("Prompt cache affinity sync queue is full, dropping one event")
            return False

    def _prompt_cache_affinity_sync_worker_loop(self):
        while True:
            event = self._prompt_cache_affinity_sync_queue.get()
            try:
                operation = event.get("operation")
                if operation == "upsert":
                    self.storage.upsert_prompt_cache_affinity(
                        account_id=event["account_id"],
                        prompt_cache_key=event["prompt_cache_key"],
                        session_id=event["session_id"],
                        thread_id=event["thread_id"],
                        last_used_at=event["last_used_at"],
                    )
                elif operation == "touch":
                    self.storage.touch_prompt_cache_affinity(
                        account_id=event["account_id"],
                        prompt_cache_key=event["prompt_cache_key"],
                        last_used_at=event["last_used_at"],
                    )
                else:
                    logger.warning("Unknown prompt cache affinity sync operation: %r", operation)
            except Exception as exc:
                attempts = int(event.get("_attempts", 0))
                if attempts < 2:
                    retry_event = dict(event)
                    retry_event["_attempts"] = attempts + 1
                    try:
                        time.sleep(min(0.25 * (2 ** attempts), 1.0))
                        self._prompt_cache_affinity_sync_queue.put_nowait(retry_event)
                    except queue.Full:
                        logger.error(
                            "Failed to retry prompt cache affinity sync: %s",
                            exc,
                            exc_info=True,
                        )
                else:
                    logger.error(
                        "Failed to sync prompt cache affinity after retries: %s",
                        exc,
                        exc_info=True,
                    )
            finally:
                self._prompt_cache_affinity_sync_queue.task_done()

    def _restore_prompt_cache_affinity(self):
        """启动时一次性恢复仍在 TTL 内的 Codex prompt cache 亲和关系。"""
        try:
            records = self.storage.load_prompt_cache_affinity(
                time.time() - CODEX_PROMPT_CACHE_AFFINITY_TTL_SECONDS
            )
            restored = self._codex_cli_auth.restore_prompt_cache_affinity(records)
            logger.info("Restored %s prompt cache affinity records from database", restored)
        except Exception as exc:
            # 恢复失败不阻断代理启动；后续请求仍可按原有内存流程生成映射，
            # 异步同步 worker 会继续尝试写入持久化层。
            logger.warning("Failed to restore prompt cache affinity from database: %s", exc)

    def _load_model_configs(self):
        """从数据库加载模型配置到内存缓存"""
        try:
            configs = self.storage.get_all_model_configs()
            routes = self.storage.get_all_model_routes()
            model_cache = {}
            default_model_key = None

            # 按 model_key 分组多上游路由
            routes_by_model = {}
            for r in routes:
                mk = r["model_key"]
                if mk not in routes_by_model:
                    routes_by_model[mk] = []
                auth_mode = r.get("auth_mode") or "api_key"
                if auth_mode == "kimi_cli_oauth":
                    target_base_url = r.get("target_base_url") or KIMI_CLI_OAUTH_BASE_URL
                elif auth_mode == "codex_cli_oauth":
                    target_base_url = r.get("target_base_url") or resolve_codex_base_url(oauth_home=r.get("oauth_home") or None)
                else:
                    target_base_url = r["target_base_url"]
                routes_by_model[mk].append({
                    "upstream_id": r["upstream_id"],
                    "target_base_url": target_base_url,
                    "api_key": r.get("api_key", ""),
                    "auth_mode": auth_mode,
                    "oauth_key": r.get("oauth_key") or "oauth/kimi-code",
                    "oauth_host": r.get("oauth_host") or "https://auth.kimi.com",
                    "oauth_home": r.get("oauth_home") or "",
                    "forward_model": r.get("forward_model", ""),
                    "use_claude_features": r.get("use_claude_features", False),
                    "use_roo_features": r.get("use_roo_features", False),
                    "protocol_converter": r.get("protocol_converter") or None,
                    "health_status": r.get("health_status", "healthy"),
                    "sort_order": r.get("sort_order", 0),
                })

            for cfg in configs:
                if cfg["is_active"]:
                    mk = cfg["model_key"]
                    if cfg.get("upstream_id") is not None and cfg.get("upstream_is_active") is False:
                        logger.info(
                            "Skipping model %s because upstream %s is inactive",
                            mk,
                            cfg.get("upstream_id"),
                        )
                        continue

                    if cfg.get("use_multi_upstream") and mk in routes_by_model:
                        # 多上游模式
                        model_cache[mk] = {
                            "multi_upstream": True,
                            "routes": routes_by_model[mk],
                            "protocol_converter": cfg.get("protocol_converter") or None,
                        }
                    else:
                        # 单上游模式（原有逻辑）
                        target_base_url = cfg.get("target_base_url", "")
                        api_key = cfg.get("api_key", "")
                        auth_mode = cfg.get("auth_mode") or "api_key"
                        forward_model = (cfg.get("forward_model") or "").strip()

                        if auth_mode == "kimi_cli_oauth":
                            target_base_url = target_base_url or KIMI_CLI_OAUTH_BASE_URL
                        elif auth_mode == "codex_cli_oauth":
                            target_base_url = target_base_url or resolve_codex_base_url(oauth_home=cfg.get("oauth_home") or None)
                        elif not target_base_url:
                            continue

                        model_cache[mk] = {
                            "upstream_id": cfg.get("upstream_id"),
                            "target_base_url": target_base_url,
                            "api_key": api_key,
                            "auth_mode": auth_mode,
                            "oauth_key": cfg.get("oauth_key") or "oauth/kimi-code",
                            "oauth_host": cfg.get("oauth_host") or "https://auth.kimi.com",
                            "oauth_home": cfg.get("oauth_home") or "",
                            "forward_model": forward_model,
                            "use_claude_features": bool(cfg.get("use_claude_features", False)),
                            "use_roo_features": bool(cfg.get("use_roo_features", False)),
                            "protocol_converter": cfg.get("protocol_converter") or None,
                        }

                    if cfg["is_default"]:
                        default_model_key = mk

            self._model_cache = model_cache
            self._default_model_key = default_model_key
            multi_count = sum(1 for v in model_cache.values() if v.get("multi_upstream"))
            logger.info(f"Loaded {len(model_cache)} model configs from database ({multi_count} multi-upstream)")
            if default_model_key:
                logger.info(f"Default model: {default_model_key}")
        except Exception as e:
            logger.error(f"Failed to load model configs from database: {e}")
            self._model_cache = {}
            self._default_model_key = None

    def reload_model_configs(self):
        """重新加载模型配置（供 API 调用）"""
        with self._upstream_health_lock:
            self._load_model_configs()
            logger.info("Model configs reloaded from database")

    def _match_model(self, model_name: str) -> tuple[dict | None, bool]:
        """匹配模型名称到数据库缓存配置
        
        Returns:
            tuple: (config_dict, is_default)
                - config_dict: 匹配的模型配置，无匹配且无默认时返回 None
                - is_default: 是否使用了默认模型
        """
        # 精确匹配
        if model_name in self._model_cache:
            return self._model_cache[model_name], False
        
        # 精确匹配失败，尝试使用默认模型
        if self._default_model_key and self._default_model_key in self._model_cache:
            return self._model_cache[self._default_model_key], True
        
        return None, False

    def _build_models_response(self) -> dict:
        """构建 OpenAI 兼容的模型列表响应。"""
        data = [
            {
                "id": model_key,
                "object": "model",
                "created": 0,
                "owned_by": "llm-router",
                "permission": [],
                "root": model_key,
                "parent": None,
            }
            for model_key in sorted(self._model_cache)
        ]
        return {"object": "list", "data": data}
    
    def load(self, loader: Loader):
        """加载addon"""
        logger.info(f"LLM Router addon loaded, listening on port {self.config.proxy.listen_port}")

        # 从数据库加载模型配置到内存缓存
        self._load_model_configs()

        # 只在启动时读取一次持久化亲和关系，之后请求仍只访问内存。
        self._start_prompt_cache_affinity_sync_worker()
        self._codex_cli_auth.set_prompt_cache_affinity_sync(
            self._enqueue_prompt_cache_affinity_sync
        )
        self._restore_prompt_cache_affinity()

        # 启动异步落库 worker
        self._start_save_workers()

        # 启动健康检查定时器
        self._start_health_check_timer()

        # 启动历史 Token 使用每日导入定时器
        self._start_token_usage_history_timer()

    @staticmethod
    def _extract_url_api_key(request) -> str | None:
        """提取并剥离兼容路径前缀中的 URL API Key，供统一鉴权流程使用。"""
        parsed = urlparse(request.url)
        parts = parsed.path.split("/", 2)
        if len(parts) < 2 or not parts[1]:
            return None

        first = parts[1]
        reserved_paths = {
            "v1",
            "api",
            "web",
            "health",
            "favicon.ico",
            "responses",
            "messages",
            "chat",
            "completions",
            "embeddings",
            "models",
            "images",
            "audio",
            "files",
            "batches",
            "fine_tuning",
        }
        if first in reserved_paths or (parsed.path == "/codex/responses" and request.method == "GET"):
            return None

        remaining = "/" + parts[2] if len(parts) == 3 else "/"
        if not (
            remaining == "/"
            or remaining == "/v1"
            or remaining.startswith("/v1/")
            or (remaining == "/codex/responses" and request.method == "GET")
            or remaining == "/responses"
            or remaining == "/messages"
            or remaining == "/chat/completions"
            or remaining == "/completions"
            or remaining == "/embeddings"
            or remaining == "/models"
            or remaining.startswith("/images/")
            or remaining.startswith("/audio/")
        ):
            return None

        candidate = unquote(first)
        request.url = parsed._replace(path=remaining).geturl()
        return candidate

    def _record_codex_ws_ingress_fallback(
        self, flow: http.HTTPFlow, model: str, missing_headers: list[str]
    ) -> bytes:
        """记录入口握手头缺失导致的 Codex WebSocket 本地 426 回退调用。"""
        call_id = str(uuid.uuid4())
        timestamp = datetime.now().isoformat()
        missing_header_text = ",".join(missing_headers)
        error_message = (
            "Codex Responses WebSocket ingress header stripped; "
            "upstream not attempted. Missing headers: "
            f"{missing_header_text}"
        )
        response_body = json.dumps(
            {
                "error": error_message,
                "status": 426,
                "missing_headers": missing_headers,
            },
            ensure_ascii=False,
        )
        flow.metadata["call_id"] = call_id

        logger.warning(
            "[CODEX_WS_INGRESS_FALLBACK] call_id=%s model=%s missing_headers=%s "
            "status=426 upstream_attempted=false",
            call_id,
            model,
            missing_header_text,
        )
        self._enqueue_call_save(
            {
                "call_id": call_id,
                "timestamp": timestamp,
                "url": "/v1/responses",
                "method": "GET",
                # 单独标记识别到的 WebSocket 握手意图，method 保留真实 GET。
                "transport_type": "websocket",
                "request_headers": {},
                "request_body": "",
                "response_headers": {
                    "Content-Type": "application/json; charset=utf-8",
                },
                "response_body": response_body,
                "final_responses_body": None,
                "call_status": "failed",
                "transport_status": "failed",
                "transport_error": error_message,
                "business_status": "failed",
                "business_error": error_message,
                "duration_ms": 0,
                "tokens_input": 0,
                "tokens_output": 0,
                "cached_hit_tokens": 0,
                "cache_miss_tokens": 0,
                "tokens_per_second": None,
                "token_source": None,
                "stream_type": "non_stream",
                "first_token_ms": None,
                "original_model": model,
                "overridden_model": model,
                "is_internal_relay": 0,
                "user_id": flow.metadata.get("user_id"),
                "api_key_id": flow.metadata.get("api_key_id"),
                "previous_response_id": None,
                "full_context": None,
                "outbound_diagnostics": {
                    "transport": "responses_websocket",
                    "phase": "ingress",
                    "missing_headers": missing_headers,
                    "response_status": 426,
                    "upstream_attempted": False,
                },
            }
        )
        return response_body.encode("utf-8")

    def _record_asr_call(self, flow: http.HTTPFlow, transport_error=None):
        """将一次 ASR 调用写入现有调用记录，并保留脱敏服务日志。"""
        captured = flow.metadata.get("asr_logging")
        if captured is None or flow.metadata.get("asr_logged"):
            return
        flow.metadata["asr_logged"] = True
        try:
            status, response_headers, response_body = asr_response_details(flow.response)
            client_address = getattr(getattr(flow, "client_conn", None), "address", None)
            transport_status = "failed" if transport_error else "success"
            business_status = None if transport_error else ("success" if status and 200 <= status < 300 else "failed")
            payload = {
                "call_id": captured["call_id"],
                "timestamp": captured["timestamp"],
                "url": getattr(self._asr_service, "endpoint", ASR_UPSTREAM_URL),
                "method": captured["method"],
                "transport_type": "http",
                "request_headers": captured["request_headers"],
                "request_body": captured["request_body"],
                "response_headers": response_headers,
                "response_body": response_body,
                "duration_ms": max(0, int((time.monotonic() - captured["started_at"]) * 1000)),
                "upstream_request_size_mb": (
                    captured["request_size_bytes"] / 1_000_000
                    if flow.metadata.get("asr_forward") and captured.get("request_size_bytes") is not None
                    else None
                ),
                "tokens_input": None,
                "tokens_output": None,
                "token_source": None,
                "stream_type": "non_stream",
                "original_model": captured["model"],
                "overridden_model": captured["model"],
                "user_id": flow.metadata.get("user_id"),
                "api_key_id": flow.metadata.get("api_key_id"),
                "call_status": "failed" if transport_error else business_status,
                "transport_status": transport_status,
                "transport_error": transport_error,
                "business_status": business_status,
                "business_error": response_body if business_status == "failed" else None,
                "outbound_diagnostics": {
                    "service": "codex-asr",
                    "response_status": status,
                    "upstream_attempted": bool(flow.metadata.get("asr_forward")),
                    "client_address": str(client_address) if client_address is not None else None,
                },
            }
            # 未认证请求没有 user_id，用户控制台不可见；服务日志仍可完整排查。
            logger.info("[ASR_CALL] %s", json.dumps(payload, ensure_ascii=False, default=str))
            self._enqueue_call_save(payload)
        except Exception:
            logger.exception("Failed to record ASR call: call_id=%s", captured.get("call_id"))

    async def request(self, flow: http.HTTPFlow):
        """拦截并处理请求"""
        url_api_key = self._extract_url_api_key(flow.request)
        is_asr_transcription_request = (
            flow.request.method == "POST"
            and urlparse(flow.request.url).path
            in {"/v1/audio/transcriptions", "/audio/transcriptions"}
        )
        if is_asr_transcription_request:
            try:
                flow.metadata["asr_logging"] = capture_asr_request(flow.request)
            except Exception as exc:
                logger.warning("ASR request metadata capture failed: %s", type(exc).__name__)
                flow.metadata["asr_logging"] = {
                    "call_id": str(uuid.uuid4()),
                    "timestamp": datetime.now().isoformat(),
                    "started_at": time.monotonic(),
                    "method": str(flow.request.method),
                    "request_headers": {},
                    "request_body": '{"parse_error":"ASR request metadata capture failed"}',
                    "model": None,
                }
        key_info = None
        if url_api_key is not None:
            key_info = self._verify_api_key_cached(url_api_key)
            if key_info is None:
                flow.response = http.Response.make(
                    403,
                    json.dumps({"error": "Invalid or expired API key"}, ensure_ascii=False).encode("utf-8"),
                    {"Content-Type": "application/json"}
                )
                flow.metadata["local_response"] = True
                if is_asr_transcription_request:
                    self._record_asr_call(flow)
                return

            flow.metadata["user_id"] = key_info["user_id"]
            flow.metadata["api_key_id"] = key_info["id"]

        path = flow.request.path

        # 处理本地Web UI和控制台API（优先级最高）
        if path.startswith("/web") or path.startswith("/api/") or path == "/health" or path == "/favicon.ico" or path == "/":
            await asyncio.to_thread(self._handle_local_api, flow)
            return

        # === OpenAI 兼容模型列表接口（公开访问） ===
        request_url = urlparse(flow.request.url)
        request_path = request_url.path
        if flow.request.method == "GET" and request_path in {"/v1/models", "/models"}:
            if (
                url_api_key is not None
                and "client_version" in parse_qs(request_url.query, keep_blank_values=True)
            ):
                flow.request.url = f"https://chatgpt.com/backend-api/codex/models?{request_url.query}"
                flow.request.scheme = "https"
                flow.request.headers["Host"] = "chatgpt.com"
                flow.metadata["codex_models_passthrough"] = True
                return
            flow.response = http.Response.make(
                200,
                json.dumps(self._build_models_response(), ensure_ascii=False).encode("utf-8"),
                {"Content-Type": "application/json; charset=utf-8"},
            )
            flow.metadata["local_response"] = True
            return

        # 临时记录脱敏后的入站数据包特征，用于区分 Codex 直连请求与普通请求。
        try:
            sensitive_header_names = {
                "authorization",
                "proxy-authorization",
                "x-api-key",
                "cookie",
                "set-cookie",
            }
            diagnostic_headers = {}
            for header_name, header_value in flow.request.headers.items():
                header_name_text = str(header_name).lower()
                header_value_text = str(header_value)
                if header_name_text in sensitive_header_names:
                    sensitive_header = {
                        # 标记敏感 Header 已出现，不暴露其原文。
                        "present": True,
                        # 记录敏感 Header 原文长度，用于区分请求包。
                        "length": len(header_value_text),
                        # 记录敏感 Header 原文摘要，用于区分请求包且不可还原原文。
                        "sha256_12": hashlib.sha256(header_value_text.encode("utf-8")).hexdigest()[:12],
                    }
                    if header_name_text == "authorization":
                        # 仅记录 Authorization 的认证方案，不记录 Token 内容。
                        sensitive_header["scheme"] = header_value_text.split(None, 1)[0] if header_value_text else None
                    diagnostic_headers[header_name_text] = sensitive_header
                else:
                    # 普通 Header 仅记录名称和最多 200 个字符的值。
                    diagnostic_headers[header_name_text] = header_value_text[:200]

            request_content = flow.request.content or b""
            diagnostic_body = {
                # 记录请求体字节长度，不记录请求体正文。
                "length": len(request_content),
                # 记录 JSON 顶层字段名称，不记录 Prompt 内容。
                "keys": [],
            }
            if is_asr_transcription_request:
                request_json = None
            else:
                try:
                    request_json = json.loads(request_content)
                except (TypeError, ValueError):
                    request_json = None
            if isinstance(request_json, dict):
                diagnostic_body["keys"] = sorted(str(key) for key in request_json.keys())
                if "model" in request_json:
                    # 记录请求使用的模型名称，帮助区分请求类型。
                    diagnostic_body["model"] = request_json["model"]
                client_metadata = request_json.get("client_metadata")
                if isinstance(client_metadata, dict):
                    # 仅记录 client_metadata 的字段名称，不记录字段值。
                    diagnostic_body["client_metadata_keys"] = sorted(
                        str(key) for key in client_metadata.keys()
                    )

            client_connection = getattr(flow, "client_conn", None)
            client_address = getattr(client_connection, "address", None)
            client = str(client_address) if client_address is not None else None
            packet_diagnostic = {
                # 记录入站请求方法。
                "method": str(flow.request.method),
                # 记录入站请求路径。
                "path": str(flow.request.path),
                # 记录客户端地址；地址不可用时记录 null。
                "client": client,
                # 记录脱敏后的入站请求头。
                "headers": diagnostic_headers,
                # 记录不含正文的请求体特征。
                "body": diagnostic_body,
            }
            if not is_asr_transcription_request:
                logger.info(
                    "[PACKET_DIAG] %s",
                    json.dumps(packet_diagnostic, ensure_ascii=False, sort_keys=True, default=str),
                )
        except Exception:
            logger.warning("[PACKET_DIAG] diagnostic logging failed; continuing request flow")

        routing_hint = flow.request.headers.get("x-codex-routing-hint", "")
        handshake_model = next(
            (
                part.strip()[len("model=") :].strip()
                for part in routing_hint.split(";")
                if part.strip().lower().startswith("model=")
            ),
            "",
        )
        if (
            not handshake_model
            and flow.request.headers.get("x-codex-guardian", "").strip().lower() in ("reviewer", "classifier")
        ):
            handshake_model = "codex-auto-review"
        has_codex_responses_websocket_intent = (
            flow.request.method == "GET"
            and request_path in {"/v1/responses", "/v1/codex/responses", "/codex/responses"}
            and (
                handshake_model.lower().startswith("gpt")
                or handshake_model.lower() == "codex-auto-review"
            )
        )
        connection_tokens = {
            token.strip().lower()
            for token in flow.request.headers.get("connection", "").split(",")
            if token.strip()
        }
        missing_websocket_headers = []
        if has_codex_responses_websocket_intent:
            if not str(flow.request.headers.get("sec-websocket-key", "")).strip():
                missing_websocket_headers.append("Sec-WebSocket-Key")
            if flow.request.headers.get("upgrade", "").strip().lower() != "websocket":
                missing_websocket_headers.append("Upgrade")
            if "upgrade" not in connection_tokens:
                missing_websocket_headers.append("Connection")
        is_codex_responses_websocket = (
            has_codex_responses_websocket_intent and not missing_websocket_headers
        )

        # === LLM 转发请求：验证 API Key ===
        request_body = (
            ""
            if is_asr_transcription_request
            else (flow.request.content or b"").decode("utf-8", errors="replace")
        )
        request_model = (
            handshake_model
            if has_codex_responses_websocket_intent
            else self._extract_model(request_body)
        )
        codex_passthrough = (
            bool(flow.request.headers.get("chatgpt-account-id"))
            and isinstance(request_model, str)
            and request_model.lower().startswith("gpt")
        )
        flow.metadata["codex_passthrough"] = codex_passthrough
        auth_header = flow.request.headers.get("Authorization", "")
        anthropic_api_key = flow.request.headers.get("X-Api-Key", "")
        if key_info is None and not codex_passthrough:
            if auth_header.startswith("Bearer "):
                user_api_key = auth_header[7:]
            elif anthropic_api_key:
                user_api_key = anthropic_api_key
            else:
                # 无 API Key，返回 401
                flow.response = http.Response.make(
                    401,
                    json.dumps({"error": "Unauthorized: missing API key"}, ensure_ascii=False).encode("utf-8"),
                    {"Content-Type": "application/json"}
                )
                if is_asr_transcription_request:
                    self._record_asr_call(flow)
                return

            # 验证 API Key
            key_info = self._verify_api_key_cached(user_api_key)
            if key_info is None:
                flow.response = http.Response.make(
                    403,
                    json.dumps({"error": "Invalid or expired API key"}, ensure_ascii=False).encode("utf-8"),
                    {"Content-Type": "application/json"}
                )
                if is_asr_transcription_request:
                    self._record_asr_call(flow)
                return

            # 存储用户信息到 flow.metadata，供 response() 使用
            flow.metadata["user_id"] = key_info["user_id"]
            flow.metadata["api_key_id"] = key_info["id"]

        if is_asr_transcription_request:
            if self._asr_service is None or not self._asr_service.is_running():
                flow.response = http.Response.make(
                    503,
                    b'{"error":"ASR service unavailable"}',
                    {"Content-Type": "application/json"},
                )
                flow.metadata["local_response"] = True
                self._record_asr_call(flow)
                return
            credentials_available = await asyncio.to_thread(
                self._asr_service.refresh_credentials,
                self._codex_cli_auth,
            )
            if not credentials_available:
                flow.response = http.Response.make(
                    503,
                    b'{"error":"Codex OAuth credentials unavailable"}',
                    {"Content-Type": "application/json"},
                )
                flow.metadata["local_response"] = True
                self._record_asr_call(flow)
                return

            audio_path = urlparse(flow.request.url).path
            asr_port = int(self.config.asr.port)
            self._pop_header(flow.request.headers, "Authorization")
            self._pop_header(flow.request.headers, "X-Api-Key")
            self._pop_header(flow.request.headers, "Proxy-Authorization")
            flow.request.url = f"http://127.0.0.1:{asr_port}{audio_path}"
            flow.request.scheme = "http"
            flow.request.headers["Host"] = f"127.0.0.1:{asr_port}"
            flow.metadata["asr_forward"] = True
            return

        if has_codex_responses_websocket_intent and missing_websocket_headers:
            response_body = self._record_codex_ws_ingress_fallback(
                flow, handshake_model, missing_websocket_headers
            )
            flow.response = http.Response.make(
                426,
                response_body,
                {
                    # 向 Codex 声明本地回退响应采用 JSON 格式。
                    "Content-Type": "application/json; charset=utf-8",
                },
            )
            flow.metadata["local_response"] = True
            return

        if is_codex_responses_websocket:
            mapping, is_default = self._match_model(handshake_model)
            if mapping is None:
                flow.response = http.Response.make(
                    404,
                    json.dumps({"error": f"No model mapping for '{handshake_model}'"}, ensure_ascii=False).encode("utf-8"),
                    {"Content-Type": "application/json; charset=utf-8"},
                )
                flow.metadata["local_response"] = True
                return
            if not codex_passthrough and not self._is_codex_cli_oauth(mapping):
                flow.response = http.Response.make(
                    501,
                    json.dumps({"error": "Codex Responses WebSocket requires a Codex CLI OAuth model route"}, ensure_ascii=False).encode("utf-8"),
                    {"Content-Type": "application/json; charset=utf-8"},
                )
                flow.metadata["local_response"] = True
                return

            if is_default:
                logger.info(
                    "No exact match for Codex WebSocket model '%s', using default model: %s",
                    handshake_model,
                    self.config.proxy.default_model,
                )
            target_url = resolve_codex_outbound_url(self._resolve_target_base_url(mapping))
            target_host = host_from_url(target_url)
            flow.metadata["codex_responses_websocket"] = True
            flow.metadata["codex_ws_route"] = "passthrough" if codex_passthrough else "oauth"
            flow.metadata["codex_ws_target_url"] = target_url
            flow.metadata["codex_ws_original_model"] = handshake_model
            flow.metadata["codex_ws_forward_model"] = (mapping.get("forward_model") or handshake_model).strip()
            flow.metadata["codex_response_protocol"] = "responses"
            flow.metadata["codex_cli_oauth"] = True
            flow.metadata["model_mapping"] = mapping
            flow.metadata["original_model"] = handshake_model
            flow.metadata["overridden_model"] = mapping.get("forward_model", "") or handshake_model
            flow.metadata["codex_ws_client_headers"] = dict(flow.request.headers)
            flow.metadata["codex_ws_response_headers"] = {}
            flow.metadata["codex_ws_calls"] = []

            if codex_passthrough:
                flow.request.url = target_url
                flow.request.scheme = urlparse(target_url).scheme
                flow.request.headers["Host"] = target_host
                logger.info(
                    "[CODEX_WS_ROUTE] passthrough handshake model=%s target=%s",
                    handshake_model,
                    target_url,
                )
                return

            snapshot = await asyncio.to_thread(
                self._codex_cli_auth.resolve_snapshot,
                refresh_if_needed=True,
                oauth_home=mapping.get("oauth_home") or None,
            )
            if not snapshot or not snapshot.access_token:
                flow.response = http.Response.make(
                    502,
                    json.dumps({"error": "No Codex CLI OAuth token available"}, ensure_ascii=False).encode("utf-8"),
                    {"Content-Type": "application/json; charset=utf-8"},
                )
                flow.metadata["local_response"] = True
                return

            session_id = flow.request.headers.get("session-id", "")
            thread_id = flow.request.headers.get("thread-id", "")
            request_id = flow.request.headers.get("x-client-request-id") or str(uuid.uuid4())
            oauth_headers = self._codex_cli_auth.build_full_headers(
                host=target_host,
                access_token=snapshot.access_token,
                account_id=snapshot.account_id or "",
                is_fedramp_account=snapshot.is_fedramp_account,
                session_id=session_id,
                thread_id=thread_id,
                request_id=request_id,
                stream=True,
            )
            oauth_header_names = {
                "host",
                "authorization",
                "chatgpt-account-id",
                "x-openai-fedramp",
                "originator",
                "user-agent",
                "version",
                "session-id",
                "thread-id",
                "x-client-request-id",
            }
            for header_name, header_value in oauth_headers:
                if header_name.lower() in oauth_header_names:
                    flow.request.headers[header_name] = header_value
            for client_auth_header in ("x-api-key", "proxy-authorization", "cookie"):
                if client_auth_header in flow.request.headers:
                    del flow.request.headers[client_auth_header]
            if not snapshot.account_id and "chatgpt-account-id" in flow.request.headers:
                del flow.request.headers["chatgpt-account-id"]
            if not snapshot.is_fedramp_account and "x-openai-fedramp" in flow.request.headers:
                del flow.request.headers["x-openai-fedramp"]
            parsed_target = urlparse(target_url)
            if parsed_target.scheme.lower() != "https":
                flow.response = http.Response.make(
                    502,
                    json.dumps(
                        {"error": "Codex Responses WebSocket requires an HTTPS upstream"},
                        ensure_ascii=False,
                    ).encode("utf-8"),
                    {"Content-Type": "application/json; charset=utf-8"},
                )
                flow.metadata["local_response"] = True
                logger.error(
                    "[CODEX_WS_EGRESS] egress=rust_connect status=unsupported_scheme model=%s target=%s",
                    handshake_model,
                    target_url,
                )
                return
            try:
                tunnel_host = parsed_target.hostname
                tunnel_port = parsed_target.port or 443
            except ValueError:
                tunnel_host = None
                tunnel_port = None
            if not tunnel_host or not tunnel_port:
                flow.response = http.Response.make(
                    502,
                    json.dumps(
                        {"error": "Invalid Codex Responses WebSocket upstream URL"},
                        ensure_ascii=False,
                    ).encode("utf-8"),
                    {"Content-Type": "application/json; charset=utf-8"},
                )
                flow.metadata["local_response"] = True
                logger.error(
                    "[CODEX_WS_EGRESS] egress=rust_connect status=invalid_target model=%s target=%s",
                    handshake_model,
                    target_url,
                )
                return
            try:
                tunnel_process, local_host, local_port = await start_codex_connect_tunnel(
                    tunnel_host, tunnel_port
                )
            except CodexOutboundError as exc:
                flow.response = http.Response.make(
                    502,
                    json.dumps(
                        {"error": "Codex Responses WebSocket outbound tunnel unavailable"},
                        ensure_ascii=False,
                    ).encode("utf-8"),
                    {"Content-Type": "application/json; charset=utf-8"},
                )
                flow.metadata["local_response"] = True
                logger.error(
                    "[CODEX_WS_EGRESS] egress=rust_connect status=start_failed model=%s target=%s error=%s",
                    handshake_model,
                    target_url,
                    exc,
                )
                return
            flow.metadata["codex_ws_outbound_process"] = tunnel_process
            try:
                flow.request.url = target_url
                flow.request.scheme = urlparse(target_url).scheme
                flow.request.headers["Host"] = target_host
                flow.server_conn.via = parse_server_spec(
                    f"http://{local_host}:{local_port}", "http"
                )
                flow.metadata["codex_ws_oauth_account_id"] = snapshot.account_id or ""
                flow.metadata["codex_ws_session_id"] = session_id
                flow.metadata["codex_ws_thread_id"] = thread_id
            except Exception as exc:
                self._stop_codex_ws_outbound_process(flow)
                logger.error(
                    "[CODEX_WS_EGRESS] egress=rust_connect status=route_config_failed model=%s target=%s error_type=%s",
                    handshake_model,
                    target_url,
                    type(exc).__name__,
                )
                raise CodexOutboundError(
                    "failed to configure Codex Responses WebSocket Rust CONNECT route"
                ) from exc
            logger.info(
                "[CODEX_WS_ROUTE] OAuth handshake egress=rust_connect model=%s target=%s",
                handshake_model,
                target_url,
            )
            return

        # 捕获请求数据
        captured_req = self.capturer.capture_request(flow)
        flow.metadata["request_body_for_stream"] = captured_req.body

        # 解析路径
        parsed = urlparse(captured_req.url)
        path = parsed.path

        logger.debug(f"Intercepted request: {captured_req.method} {path}")

        # 从请求 body 提取 model 参数
        model_name = self._extract_model(captured_req.body)
        if not model_name:
            # 无 model 参数的请求，可能是探活
            logger.debug(f"No model in body, returning 200 OK for probe")
            flow.response = http.Response.make(
                200,
                b'{"status":"ok"}',
                {"Content-Type": "application/json"}
            )
            flow.metadata["local_response"] = True
            return

        logger.debug(f"Model from body: {model_name}")

        # 匹配 model 映射（从数据库缓存）
        mapping, is_default = self._match_model(model_name)
        if mapping is None:
            logger.warning(f"No model mapping matched for: {model_name}")
            flow.response = http.Response.make(
                404,
                json.dumps({"error": f"No model mapping for '{model_name}'"}, ensure_ascii=False).encode("utf-8"),
                {"Content-Type": "application/json"}
            )
            # 标记为本地响应，避免 responseheaders() 误记录为“上游 404”。
            flow.metadata["local_response"] = True
            return

        if is_default:
            logger.info(f"No exact match for '{model_name}', using default model: {self.config.proxy.default_model}")

        # 保存模型映射信息到 flow.metadata，供 response() 使用
        flow.metadata["model_mapping"] = mapping
        flow.metadata["original_model"] = model_name
        flow.metadata["overridden_model"] = mapping.get("forward_model", "") or model_name
        self._set_claude_code_feature_flag(flow, flow.request.headers)

        # Codex App Server 使用独立的 loopback HTTP bridge。先于 Responses API
        # 转换和普通 HTTP URL 改写分流，避免把 ws:// 地址交给 mitmproxy HTTP
        # 上游处理器。
        if self._is_codex_auth(mapping):
            self._apply_codex_route(flow, mapping, captured_req, model_name, path)
            return

        # Codex CLI OAuth：走 Rust 出站 + ChatGPT codex responses 专用通道。
        if self._is_codex_cli_oauth(mapping):
            if flow.metadata.get("codex_passthrough"):
                await asyncio.to_thread(
                    self._forward_codex_passthrough,
                    flow,
                    mapping,
                    captured_req,
                    model_name,
                )
                return
            await asyncio.to_thread(
                self._forward_codex_cli_oauth,
                flow,
                mapping,
                captured_req,
                model_name,
                path,
            )
            if flow.metadata.get("codex_http_stream_request"):
                await self._start_codex_http_stream(flow)
            return

        # 判断是否为 Responses API 请求（支持 /v1/responses 和 /responses）
        is_responses_api = path == "/v1/responses" or path == "/responses"
        protocol_converter = mapping.get("protocol_converter")
        needs_conversion = is_responses_api and protocol_converter

        if needs_conversion:
            logger.info(f"Protocol conversion enabled: {protocol_converter} for Responses API request (path={path})")
            try:
                body_dict = json.loads(captured_req.body)
                # 处理 previous_response_id
                previous_id = body_dict.get("previous_response_id")
                if previous_id:
                    history = self.storage.get_call_history(previous_id, key_info["id"])
                    if history is None:
                        flow.response = http.Response.make(
                            400,
                            json.dumps({
                                "error": {
                                    "type": "invalid_request_error",
                                    "code": "invalid_id",
                                    "message": "Previous response not found"
                                }
                            }, ensure_ascii=False).encode("utf-8"),
                            {"Content-Type": "application/json"}
                        )
                        flow.metadata["local_response"] = True
                        return
                    body_dict = self._inject_history_into_input(body_dict, previous_id, key_info["id"])
                flow.metadata["resolved_input_context"] = self._normalize_context_input(body_dict.get("input", ""))
                # 路由层选择独立转换器；模型差异不进入转换器内部。
                converter_module = get_protocol_converter(protocol_converter)
                converted_body = converter_module.convert_request(body_dict)
                converted_json = json.dumps(converted_body, ensure_ascii=False)
                logger.debug(f"[ProtocolConvert] Request converted. Original roles: {[m.get('role') for m in body_dict.get('input', [])]}")
                logger.debug(f"[ProtocolConvert] Converted roles: {[m.get('role') for m in converted_body.get('messages', [])]}")
                logger.debug(f"[ProtocolConvert] Converted content types: {[type(m.get('content')).__name__ for m in converted_body.get('messages', [])]}")
                # 保存原始请求体（responses API 格式）到 metadata，供 response() 保存到数据库
                flow.metadata["original_request_body"] = captured_req.body
                captured_req.body = converted_json
                flow.request.content = captured_req.body.encode("utf-8")
                flow.metadata["needs_protocol_conversion"] = True
                flow.metadata["protocol_converter"] = protocol_converter
                flow.metadata["previous_response_id"] = previous_id
                # 重写 path 为 chat.completions（无论原始 path 是 /v1/responses 还是 /responses）
                path = "/v1/chat/completions"
            except (KeyError, TypeError, ValueError) as e:
                logger.warning(f"Request conversion failed: {e}")
                flow.response = http.Response.make(
                    400,
                    json.dumps({
                        "error": {
                            "type": "invalid_request_error",
                            "message": f"Invalid request format: {e}"
                        }
                    }, ensure_ascii=False).encode("utf-8"),
                    {"Content-Type": "application/json"}
                )
                flow.metadata["local_response"] = True
                return

        # 多上游模式：带重试和故障转移的转发
        if mapping.get("multi_upstream"):
            if self._is_stream_request(captured_req.body):
                await self._route_multi_upstream_streaming(
                    flow, mapping["routes"], captured_req, model_name, path
                )
                return

            await asyncio.to_thread(
                self._forward_multi_upstream,
                flow,
                mapping["routes"],
                captured_req,
                model_name,
                path
            )
            return

        # === 单上游模式（原有逻辑） ===
        target_base_url = self._resolve_target_base_url(mapping)
        logger.info(f"Model mapping: {model_name} -> {target_base_url}")

        # kimi-cli auth 专用通道：流式请求走原生转发，非流式请求走专用同步通道。
        if self._is_kimi_cli_auth(mapping):
            if self._is_stream_request(captured_req.body):
                self._apply_single_upstream_kimi_cli_route(flow, mapping, captured_req, model_name, path)
                return
            await asyncio.to_thread(
                self._forward_single_upstream_kimi_cli,
                flow,
                mapping,
                captured_req,
                model_name,
                path,
            )
            return

        # 替换 API key
        if mapping["api_key"]:
            logger.info("Replacing API key")
            flow.request.headers["Authorization"] = f"Bearer {mapping['api_key']}"

        # 如果有转发模型名称，替换 body 中的 model 值
        forward_model = mapping.get("forward_model", "")
        if forward_model:
            logger.info(f"Model override: {model_name} -> {forward_model}")
        prepared_body = self._prepare_forward_body(captured_req.body, forward_model, path)
        if prepared_body != captured_req.body:
            flow.request.content = prepared_body.encode("utf-8")
        captured_req.body = prepared_body
        captured_req.original_model = model_name
        captured_req.overridden_model = forward_model or model_name

        # 根据上游配置决定是否注入客户端特征 headers；已由对应客户端发出的请求保持原样。
        if mapping.get("use_claude_features"):
            if self._apply_claude_feature_headers(flow.request.headers, flow):
                logger.info(f"Injecting Claude Code headers (upstream: {target_base_url})")
            else:
                logger.info(f"Preserving incoming Claude Code headers (upstream: {target_base_url})")
        elif mapping.get("use_roo_features"):
            if self._apply_roo_feature_headers(flow.request.headers, flow):
                logger.info(f"Injecting Roo Code headers (upstream: {target_base_url})")
            else:
                logger.info(f"Preserving incoming Roo Code headers (upstream: {target_base_url})")
        self._set_claude_code_feature_flag(flow, flow.request.headers)

        # 重写URL
        new_url = self.capturer.rewrite_url(flow, target_base_url, path)
        logger.debug(f"Rewritten URL: {new_url}")

        # 更新捕获请求的URL为转发后的真实地址
        captured_req.url = new_url
        # 生成唯一调用ID
        captured_req.call_id = str(uuid.uuid4())
        flow.metadata["call_id"] = captured_req.call_id

        # 存储捕获的请求，等待响应处理
        self._store_pending_request(flow, captured_req)

    @staticmethod
    def _normalized_headers(headers) -> dict:
        """把请求头转成小写 key，便于兼容 dict 和 mitmproxy Headers。"""
        return {str(k).lower(): str(v) for k, v in dict(headers or {}).items()}

    @staticmethod
    def _pop_header(headers, header_name: str):
        """按大小写不敏感方式删除请求头。"""
        target = header_name.lower()
        for key in list(dict(headers or {}).keys()):
            if str(key).lower() == target:
                headers.pop(key, None)

    @classmethod
    def _has_claude_client_features(cls, headers) -> bool:
        """判断入站请求是否已经带有 Claude Code 客户端特征。"""
        normalized = cls._normalized_headers(headers)
        user_agent = normalized.get("user-agent", "").lower()
        anthropic_beta = normalized.get("anthropic-beta", "").lower()
        return (
            "claude-cli/" in user_agent
            or "claude-code" in user_agent
            or bool(normalized.get("x-claude-code-session-id"))
            or "claude-code-" in anthropic_beta
        )

    @classmethod
    def _has_roo_client_features(cls, headers) -> bool:
        """判断入站请求是否已经带有 Roo Code 客户端特征。"""
        normalized = cls._normalized_headers(headers)
        user_agent = normalized.get("user-agent", "").lower()
        title = normalized.get("x-title", "").strip().lower()
        referer = (
            normalized.get("http-referer", "")
            or normalized.get("referer", "")
        ).lower()
        return (
            "roocode/" in user_agent
            or "roo code" in user_agent
            or title == "roo code"
            or "roo-cline" in referer
            or "roo-code" in referer
            or "roovetgit" in referer
        )

    def _apply_claude_feature_headers(self, headers, flow) -> bool:
        """按需应用 Claude Code 特征 headers，返回是否发生注入。"""
        if self._has_claude_client_features(headers):
            return False
        for h, v in self._get_claude_headers(flow).items():
            headers[h] = v
        return True

    def _apply_roo_feature_headers(self, headers, flow) -> bool:
        """按需应用 Roo Code 特征 headers，返回是否发生注入。"""
        if self._has_roo_client_features(headers):
            return False
        for h in ["X-Claude-Code-Session-Id", "anthropic-beta",
                  "anthropic-dangerous-direct-browser-access",
                  "anthropic-version", "x-app", "X-Stainless-Timeout"]:
            self._pop_header(headers, h)
        for h, v in self._get_roo_headers(flow).items():
            headers[h] = v
        return True

    @classmethod
    def _set_claude_code_feature_flag(cls, flow, headers) -> None:
        """记录当前请求是否具备 Claude Code 特征（透传或注入）。"""
        flow.metadata["claude_code_feature_request"] = cls._has_claude_client_features(headers)

    def _inject_claude_headers(self, flow: http.HTTPFlow):
        """注入 Claude Code 特征 headers，让上游 LLM 认为请求来自 Claude Code 客户端

        注意：只修改 flow.request.headers（转发给上游），不修改 captured_req.headers
        （数据库记录保持原始客户端信息，用于审计）。
        """
        for h, v in self._get_claude_headers(flow).items():
            flow.request.headers[h] = v

    def _inject_roo_headers(self, flow: http.HTTPFlow):
        """注入 Roo Code 特征 headers，让上游 LLM 认为请求来自 Roo Code 客户端

        删除 Claude Code 特有的 headers，替换为 Roo Code 的全套特征。
        """
        # 删除 Claude Code 特有 headers
        for h in ["X-Claude-Code-Session-Id", "anthropic-beta",
                  "anthropic-dangerous-direct-browser-access",
                  "anthropic-version", "x-app", "X-Stainless-Timeout"]:
            self._pop_header(flow.request.headers, h)

        # 设置 Roo Code 特征 headers
        for h, v in self._get_roo_headers(flow).items():
            flow.request.headers[h] = v

    async def _route_multi_upstream_streaming(self, flow, routes, captured_req, model_name, path):
        """多上游流式转发：首字节前失败时在本地中继内切换上游。"""
        candidate_routes = self._get_candidate_routes(routes, model_name)
        if not candidate_routes:
            last_error = "no upstream routes configured"
            logger.error(f"All upstreams failed for model {model_name}: {last_error}")
            flow.response = http.Response.make(
                502,
                json.dumps(
                    {"error": f"All upstreams unavailable: {last_error}"},
                    ensure_ascii=False,
                ).encode("utf-8"),
                {"Content-Type": "application/json"},
            )
            flow.metadata["local_response"] = True
            return

        try:
            relay_base_url = await self._stream_relay.ensure_started()
        except Exception as exc:
            logger.exception("Failed to start stream relay")
            flow.response = http.Response.make(
                503,
                json.dumps({"error": f"Stream relay unavailable: {exc}"}, ensure_ascii=False).encode("utf-8"),
                {"Content-Type": "application/json"},
            )
            flow.metadata["local_response"] = True
            return

        original_url = flow.request.url
        original_query = urlparse(original_url).query
        captured_req.call_id = str(uuid.uuid4())
        flow.metadata["call_id"] = captured_req.call_id
        diagnostics = {
            "transport": "stream_relay",
            "connect_timeout_s": 10.0,
            "attempts": [],
        }
        flow.metadata["stream_relay_diagnostics"] = diagnostics
        relay_attempts = []
        last_error = "pre-connect failed"

        for route in candidate_routes:
            upstream_id = route.get("upstream_id")
            if self._is_codex_auth(route) or self._is_codex_cli_oauth(route):
                logger.warning(
                    "Codex/codex_cli_oauth upstream %s is not supported in multi-upstream mode; skipping",
                    upstream_id,
                )
                continue

            target_base_url = self._resolve_target_base_url(route)

            try:
                normalized_path = (
                    self._normalize_path_for_base(target_base_url, path)
                    if self._is_kimi_cli_auth(route)
                    else path
                )
                target_url = f"{target_base_url.rstrip('/')}{normalized_path}"
                if original_query:
                    target_url = f"{target_url}?{original_query}"

                req_body = self._prepare_forward_body(
                    captured_req.body,
                    route.get("forward_model", ""),
                    path,
                )
                if self._is_kimi_cli_auth(route):
                    relay_headers = dict(self._build_kimi_cli_headers(target_url, route))
                else:
                    relay_headers = self._build_upstream_headers(
                        flow.request.headers,
                        route.get("api_key", ""),
                    )
                    if route.get("use_claude_features"):
                        self._apply_claude_feature_headers(relay_headers, flow)
                    elif route.get("use_roo_features"):
                        self._apply_roo_feature_headers(relay_headers, flow)

                relay_attempts.append(
                    {
                        "call_id": captured_req.call_id,
                        "diagnostics": diagnostics,
                        "upstream_id": upstream_id,
                        "url": target_url,
                        "body": req_body.encode("utf-8") if isinstance(req_body, str) else req_body,
                        "headers": relay_headers,
                        "forward_model": route.get("forward_model", ""),
                    }
                )
            except Exception as exc:
                last_error = f"{upstream_id}: {exc}"
                diagnostics["attempts"].append(
                    {
                        "upstream_id": upstream_id,
                        "url": target_base_url,
                        "http_status": None,
                        "stage": "prepare",
                        "outcome": "failed",
                        "error_type": type(exc).__name__,
                        "error": str(exc) or repr(exc),
                        "elapsed_ms": 0,
                    }
                )
                logger.warning(
                    "Streaming upstream request preparation failed: call_id=%s upstream_id=%s "
                    "url=%s error_type=%s error=%r, trying next",
                    captured_req.call_id,
                    upstream_id,
                    target_base_url,
                    type(exc).__name__,
                    repr(exc),
                )
                if upstream_id is not None:
                    self._record_upstream_failure(upstream_id)

        if not relay_attempts:
            flow.response = http.Response.make(
                502,
                json.dumps(
                    {"error": f"All upstreams unavailable: {last_error}"},
                    ensure_ascii=False,
                ).encode("utf-8"),
                {"Content-Type": "application/json"},
            )
            flow.metadata["local_response"] = True
            return

        token = uuid.uuid4().hex
        self._stream_relay.register(token, relay_attempts)
        flow.request.url = f"{relay_base_url}/stream"
        flow.request.headers.clear()
        # mitmproxy does not recreate Host after an explicit header clear.  The
        # relay is an ordinary HTTP/1.1 server and rejects requests without it.
        flow.request.headers["Host"] = urlparse(relay_base_url).netloc
        flow.request.headers[RELAY_TOKEN_HEADER] = token
        flow.request.headers["Content-Type"] = "application/json"
        flow.request.content = (
            captured_req.body.encode("utf-8")
            if isinstance(captured_req.body, str)
            else (captured_req.body or b"")
        )

        captured_req.original_model = model_name
        captured_req.overridden_model = model_name
        captured_req.url = flow.request.url
        flow.metadata["multi_upstream_native"] = True
        flow.metadata["multi_upstream_stream_relay"] = True
        flow.metadata["multi_upstream_original_path"] = path
        self._store_pending_request(flow, captured_req)

    def _apply_single_upstream_kimi_cli_route(self, flow, mapping, captured_req, model_name, path):
        """单上游 kimi-cli auth 流式通道：走 mitmproxy 原生转发，但使用专用头模板。"""
        try:
            target_url = self._resolve_target_base_url(mapping)
            forward_model = mapping.get("forward_model", "")
            req_body = self._prepare_forward_body(captured_req.body, forward_model, path)

            normalized_path = self._normalize_path_for_base(target_url, path)
            new_url = self.capturer.rewrite_url(flow, target_url, normalized_path)
            req_headers = self._build_kimi_cli_headers(new_url, mapping)
            self._apply_ordered_headers_to_flow(flow, req_headers)
            self._set_claude_code_feature_flag(flow, req_headers)

            if req_body is not None:
                flow.request.content = req_body.encode("utf-8") if isinstance(req_body, str) else req_body

            captured_req.body = req_body
            captured_req.original_model = model_name
            captured_req.overridden_model = forward_model or model_name
            captured_req.url = new_url
            captured_req.call_id = str(uuid.uuid4())
            flow.metadata["call_id"] = captured_req.call_id
            self._store_pending_request(flow, captured_req)
        except Exception as e:
            logger.error(f"Kimi streaming upstream setup failed: {e}")
            flow.response = http.Response.make(
                502,
                json.dumps({"error": f"Kimi streaming upstream failed: {e}"}, ensure_ascii=False).encode("utf-8"),
                {"Content-Type": "application/json"}
            )
            flow.metadata["local_response"] = True

    def _forward_codex_passthrough(self, flow, mapping, captured_req, model_name):
        """处理带 chatgpt-account-id 的 Codex 直连请求，并按入站路径转发搜索、Responses 或图片请求。"""
        try:
            inbound_path = urlparse(captured_req.url or "").path.rstrip("/").lower()
            if is_codex_search_path(inbound_path):
                selected_path = "/alpha/search"
            elif inbound_path in ("/v1/images/generations", "/images/generations"):
                selected_path = "/images/generations"
            elif inbound_path in ("/v1/images/edits", "/images/edits"):
                selected_path = "/images/edits"
            else:
                selected_path = "/v1/responses"
            if selected_path == "/alpha/search":
                flow.metadata["codex_endpoint_kind"] = "search"
            elif selected_path in ("/images/generations", "/images/edits"):
                flow.metadata["codex_endpoint_kind"] = "image"
            else:
                flow.metadata["codex_endpoint_kind"] = "responses"
            full_url = resolve_codex_outbound_url(
                self._resolve_target_base_url(mapping), selected_path
            )

            def build_packet_diagnostic(label, method, url, headers, raw_body, decoded_body):
                """构造 Codex 直连请求的脱敏包特征，供入站和出站日志对比使用。"""
                normalized_headers = {
                    str(name).lower(): value
                    for name, value in (headers or {}).items()
                }
                sensitive_headers = {}
                for header_name in ("authorization", "cookie", "x-api-key"):
                    if header_name in normalized_headers:
                        sensitive_value = str(normalized_headers[header_name])
                        sensitive_headers[header_name] = {
                            "present": True,
                            "length": len(sensitive_value),
                            "sha256_12": hashlib.sha256(
                                sensitive_value.encode("utf-8")
                            ).hexdigest()[:12],
                        }
                return {
                    "label": label,
                    "method": method,
                    "url": url,
                    "headers": {
                        "host": normalized_headers.get("host"),
                        "content-encoding": normalized_headers.get("content-encoding"),
                        "content-length": normalized_headers.get("content-length"),
                        "transfer-encoding": normalized_headers.get("transfer-encoding"),
                        "connection": normalized_headers.get("connection"),
                        "content-type": normalized_headers.get("content-type"),
                        "accept": normalized_headers.get("accept"),
                        **sensitive_headers,
                    },
                    "header_names": sorted(normalized_headers),
                    "body": {
                        "raw_length": len(raw_body),
                        "raw_sha256": hashlib.sha256(raw_body).hexdigest(),
                        "decoded_length": len(decoded_body),
                        "decoded_sha256": hashlib.sha256(decoded_body).hexdigest(),
                    },
                }

            try:
                inbound_raw_body = flow.request.raw_content or b""
                inbound_decoded_body = flow.request.content or b""
                inbound_diagnostic = build_packet_diagnostic(
                    "[CODEX_PASSTHROUGH_INBOUND]",
                    captured_req.method,
                    captured_req.url,
                    captured_req.headers,
                    inbound_raw_body,
                    inbound_decoded_body,
                )
                logger.info(
                    "[CODEX_PASSTHROUGH_INBOUND] %s",
                    json.dumps(inbound_diagnostic, ensure_ascii=False, sort_keys=True, default=str),
                )
            except Exception as exc:
                logger.warning(
                    "[CODEX_PASSTHROUGH_INBOUND] diagnostic logging failed; continuing request flow: %s",
                    exc,
                )

            flow.request.url = full_url
            flow.request.scheme = urlparse(full_url).scheme
            flow.request.headers["Host"] = host_from_url(full_url)

            captured_req.call_id = str(uuid.uuid4())
            if selected_path == "/v1/responses":
                compressed_body, compression_stats = compress_codex_image_json_body(
                    flow.request.content or b"",
                    route="codex-http-passthrough",
                    call_id=captured_req.call_id,
                )
                if compression_stats["compressed_count"]:
                    flow.request.content = compressed_body

            try:
                outbound_raw_body = flow.request.raw_content or b""
                outbound_decoded_body = flow.request.content or b""
                outbound_diagnostic = build_packet_diagnostic(
                    "[CODEX_PASSTHROUGH_OUTBOUND]",
                    flow.request.method,
                    flow.request.url,
                    flow.request.headers,
                    outbound_raw_body,
                    outbound_decoded_body,
                )
                logger.info(
                    "[CODEX_PASSTHROUGH_OUTBOUND] %s",
                    json.dumps(outbound_diagnostic, ensure_ascii=False, sort_keys=True, default=str),
                )
            except Exception as exc:
                logger.warning(
                    "[CODEX_PASSTHROUGH_OUTBOUND] diagnostic logging failed; continuing request flow: %s",
                    exc,
                )

            captured_req.original_model = model_name
            captured_req.overridden_model = mapping.get("forward_model") or model_name
            captured_req.url = full_url
            flow.metadata["call_id"] = captured_req.call_id
            client_request_id = flow.request.headers.get("x-client-request-id") or "-"
            flow.request.headers["X-Llm-Router-Call-Id"] = captured_req.call_id
            flow.metadata["codex_client_request_id"] = client_request_id
            logger.info(
                "[CODEX_PASSTHROUGH_CORRELATION] client_request_id=%s llm_router_call_id=%s target_url=%s",
                client_request_id,
                captured_req.call_id,
                full_url,
            )
            flow.metadata["codex_response_protocol"] = (
                "search" if selected_path == "/alpha/search" else "responses"
            )
            flow.metadata["codex_cli_oauth"] = True
            flow.metadata["codex_cli_oauth_first_body_at_ms"] = None
            self._store_pending_request(flow, captured_req)
        except Exception as e:
            logger.error(f"Codex passthrough setup failed: {e}")
            flow.response = http.Response.make(
                502,
                json.dumps({"error": f"Codex passthrough setup failed: {e}"}, ensure_ascii=False).encode("utf-8"),
                {"Content-Type": "application/json"},
            )
            flow.metadata["local_response"] = True

    def _forward_codex_cli_oauth(self, flow, mapping, captured_req, model_name, path):
        """Codex CLI OAuth 专用通道：Rust 出站 + 严格 Codex CLI 请求头/地址。"""
        forward_model = (mapping.get("forward_model") or model_name or "").strip()
        try:
            snap = self._codex_cli_auth.resolve_snapshot(refresh_if_needed=True, oauth_home=mapping.get("oauth_home") or None)
            if not snap or not snap.access_token:
                raise RuntimeError(
                    "No Codex CLI OAuth token available. Sign in with `codex login` "
                    "so ~/.codex/auth.json contains ChatGPT tokens."
                )

            try:
                request_payload = json.loads(captured_req.body)
            except (TypeError, ValueError):
                request_payload = {}
            prompt_cache_key = (
                request_payload.get("prompt_cache_key")
                if isinstance(request_payload, dict)
                else None
            )
            if not isinstance(prompt_cache_key, str) or not prompt_cache_key:
                prompt_cache_key = None
            session_id, thread_id = self._codex_cli_auth.get_or_create_session_thread(
                account_id=snap.account_id or "",
                prompt_cache_key=prompt_cache_key,
            )
            captured_req.call_id = str(uuid.uuid4())
            incoming_client_metadata = (
                request_payload.get("client_metadata")
                if isinstance(request_payload, dict)
                and isinstance(request_payload.get("client_metadata"), dict)
                else None
            )
            client_metadata = self._codex_cli_auth.build_client_metadata(
                session_id=session_id,
                thread_id=thread_id,
                incoming_client_metadata=incoming_client_metadata,
                fallback_turn_id=captured_req.call_id,
            )
            search_request = is_codex_search_path(path)
            if search_request:
                flow.metadata["codex_endpoint_kind"] = "search"
            prepared = None
            legacy_chat = is_chat_completions_path(path)
            if search_request:
                if not isinstance(request_payload, dict):
                    raise ValueError("Codex search request body must be a JSON object")
                request_payload = dict(json.loads(captured_req.body))
                request_payload["model"] = forward_model
                req_body = json.dumps(request_payload, ensure_ascii=False)
                stream = False
                outbound_source = "codex_cli_oauth:search"
            else:
                outbound_source = (
                    "codex_cli_oauth:chat_completions"
                    if legacy_chat
                    else "codex_cli_oauth:responses"
                )
                compressed_body, _ = compress_codex_image_json_body(
                    captured_req.body,
                    route="codex-http-oauth",
                    call_id=captured_req.call_id,
                )
                prepared = prepare_codex_responses_body(
                    compressed_body,
                    forward_model=forward_model,
                    session_id=session_id,
                    thread_id=thread_id,
                    client_metadata=client_metadata,
                )
                # Unmappable fields: structured report + decision B (warn, do not invent mapping).
                for warning in prepared.warning_messages():
                    logger.warning(warning)
                stream = prepared.stream
                req_body = prepared.body_json
            full_url = resolve_codex_outbound_url(
                self._resolve_target_base_url(mapping),
                "/alpha/search" if search_request else "/v1/responses",
            )
            host = host_from_url(full_url)
            req_headers = self._codex_cli_auth.build_full_headers(
                host=host,
                access_token=snap.access_token,
                account_id=snap.account_id or "",
                is_fedramp_account=snap.is_fedramp_account,
                session_id=session_id,
                thread_id=thread_id,
                request_id=thread_id,
                stream=stream,
                forward_model=forward_model,
                turn_id=str(client_metadata.get("turn_id") or ""),
                include_responses_headers=not search_request,
                include_turn_metadata=True,
            )
            req_data = req_body.encode("utf-8")
            self._apply_ordered_headers_to_flow(flow, req_headers)
            flow.request.content = req_data
            # Force method/path bookkeeping for capture; actual send is via Rust outbound.
            flow.request.method = "POST"

            if stream and not search_request:
                protocol = "chat_completions" if legacy_chat else "responses"
                stream_request = {
                    "method": "POST",
                    "url": full_url,
                    "headers": req_headers,
                    "body": req_data,
                    "timeout_ms": 600_000,
                    "request_id": captured_req.call_id,
                    "source": outbound_source,
                }
                flow.metadata["codex_http_stream_request"] = dict(stream_request)
                flow.metadata["codex_http_stream_request_details"] = dict(stream_request)
                flow.metadata["codex_http_stream_context"] = {
                    "model": forward_model,
                    "protocol": protocol,
                    "prompt_cache_key": prompt_cache_key,
                    "session_id": session_id,
                    "thread_id": thread_id,
                }
                flow.metadata["codex_http_raw_chunks"] = []
                flow.metadata["codex_http_stream_finalized"] = False
                flow.metadata["call_id"] = captured_req.call_id
                flow.metadata["codex_cli_oauth"] = True
                flow.metadata["codex_cli_oauth_first_body_at_ms"] = None
                flow.metadata["codex_response_protocol"] = protocol
                flow.metadata["codex_include_usage"] = prepared.include_usage
                flow.metadata["codex_unmappable"] = [
                    {
                        "field": u.field,
                        "decision": u.decision,
                        "reason": u.reason,
                    }
                    for u in prepared.unmappable
                ]
                captured_req.body = req_body
                captured_req.original_model = model_name
                captured_req.overridden_model = forward_model or model_name
                captured_req.url = full_url
                self._store_pending_request(flow, captured_req)
                logger.info(
                    "[CODEX_HTTP_STREAM_ROUTE] call_id=%s mode=rust_http_stream",
                    captured_req.call_id,
                )
                return

            status, resp_headers, resp_body, first_body_at_ms = send_via_codex_outbound(
                method="POST",
                url=full_url,
                headers=req_headers,
                body=req_data,
                timeout_ms=600_000,
                request_id=captured_req.call_id,
                source=outbound_source,
            )
            flow.metadata["codex_outbound_diagnostics"] = build_outbound_diagnostics(
                method="POST",
                url=full_url,
                headers=req_headers,
                body=req_data,
                request_id=captured_req.call_id,
                source=outbound_source,
                status=status,
                response_headers=resp_headers,
                response_body=resp_body,
                first_body_at_ms=first_body_at_ms,
                context={
                    "model": forward_model,
                    "protocol": (
                        "search"
                        if search_request
                        else "chat_completions" if legacy_chat else "responses"
                    ),
                    "prompt_cache_key": prompt_cache_key,
                    "session_id": session_id,
                    "thread_id": thread_id,
                },
            )
            if not search_request and self._is_invalid_encrypted_content_response(resp_body):
                status = 400
                resp_body = json.dumps(
                    {
                        "error": {
                            "type": "invalid_request_error",
                            "code": "invalid_encrypted_content",
                            "message": (
                                "Upstream cannot decrypt encrypted content; do not retry the same request; "
                                "use plaintext/input_text or valid ciphertext from the same provider."
                            ),
                            "retryable": False,
                            "param": None,
                        }
                    },
                    ensure_ascii=False,
                ).encode("utf-8")
                resp_headers = [
                    (key, value)
                    for key, value in resp_headers
                    if key.lower()
                    not in {
                        "content-length",
                        "content-encoding",
                        "transfer-encoding",
                        "content-type",
                    }
                ]
                resp_headers.append(("Content-Type", "application/json"))
            if not search_request:
                # include_usage decision B: ensure response carries usage (Responses completed/body.usage).
                resp_body, usage_warnings = ensure_usage_in_upstream_response(
                    resp_body,
                    include_usage=prepared.include_usage,
                    stream=stream,
                )
                for warning in usage_warnings:
                    logger.warning(warning)
            if not search_request and legacy_chat and 200 <= status < 300:
                resp_body = convert_codex_responses_to_chat(
                    resp_body,
                    stream=stream,
                    fallback_model=forward_model,
                    include_usage=prepared.include_usage,
                )
                resp_headers = [
                    (key, value)
                    for key, value in resp_headers
                    if key.lower() not in {
                        "content-encoding",
                        "content-length",
                        "content-type",
                        "transfer-encoding",
                    }
                ]
                resp_headers.append(
                    (
                        "Content-Type",
                        "text/event-stream" if stream else "application/json",
                    )
                )
            flow.response = http.Response.make(
                status,
                resp_body,
                dict(resp_headers),
            )
            # 不设 local_response：成功路径需走 response() 写入调用记录（与 kimi 专用通道一致）。

            captured_req.body = req_body
            captured_req.original_model = model_name
            captured_req.overridden_model = forward_model or model_name
            captured_req.url = full_url
            flow.metadata["call_id"] = captured_req.call_id
            flow.metadata["codex_cli_oauth"] = True
            flow.metadata["codex_cli_oauth_first_body_at_ms"] = first_body_at_ms
            flow.metadata["codex_response_protocol"] = (
                "search"
                if search_request
                else "chat_completions" if legacy_chat else "responses"
            )
            flow.metadata["codex_include_usage"] = (
                prepared.include_usage if prepared else False
            )
            flow.metadata["codex_unmappable"] = [
                {
                    "field": u.field,
                    "decision": u.decision,
                    "reason": u.reason,
                }
                for u in (prepared.unmappable if prepared else [])
            ]
            self._store_pending_request(flow, captured_req)
        except CodexOutboundError as e:
            flow.metadata.pop("codex_http_stream_request", None)
            if flow.metadata.get("codex_http_stream_context"):
                self._pop_pending_request(flow)
            logger.error(f"Codex CLI OAuth outbound failed: {e}")
            flow.response = http.Response.make(
                502,
                json.dumps({"error": f"Codex CLI OAuth outbound failed: {e}"}, ensure_ascii=False).encode("utf-8"),
                {"Content-Type": "application/json"},
            )
            flow.metadata["local_response"] = True
        except Exception as e:
            flow.metadata.pop("codex_http_stream_request", None)
            if flow.metadata.get("codex_http_stream_context"):
                self._pop_pending_request(flow)
            logger.error(f"Codex CLI OAuth upstream request failed: {e}")
            flow.response = http.Response.make(
                502,
                json.dumps({"error": f"Codex CLI OAuth upstream failed: {e}"}, ensure_ascii=False).encode("utf-8"),
                {"Content-Type": "application/json"},
            )
            flow.metadata["local_response"] = True

    async def _start_codex_http_stream(self, flow):
        """启动 Codex OAuth Rust HTTP 中继，并将当前 flow 定向到本机监听端口。"""
        request_kwargs = flow.metadata.pop("codex_http_stream_request", None)
        if not isinstance(request_kwargs, dict):
            return
        client_conn = getattr(flow, "client_conn", None)
        if getattr(client_conn, "timestamp_end", None) is not None:
            self._finish_codex_http_stream(flow)
            return

        process = None
        try:
            process, host, port = await start_codex_http_stream(**request_kwargs)
            self._codex_http_stream_processes.add(process)
            flow.metadata["codex_http_stream_process"] = process
            if getattr(client_conn, "timestamp_end", None) is not None:
                flow.metadata.pop("codex_http_stream_process", None)
                self._codex_http_stream_processes.discard(process)
                await stop_codex_http_stream(process)
                self._finish_codex_http_stream(flow)
                return

            flow.request.url = f"http://{host}:{port}/stream"
            flow.request.method = "POST"
            flow.request.headers.clear()
            flow.request.headers["Host"] = f"{host}:{port}"
            flow.request.headers["Content-Length"] = "0"
            flow.request.content = b""
            flow.server_conn.via = None
        except asyncio.CancelledError:
            if process is not None:
                flow.metadata.pop("codex_http_stream_process", None)
                self._codex_http_stream_processes.discard(process)
                await asyncio.shield(stop_codex_http_stream(process))
            self._finish_codex_http_stream(flow)
            raise
        except Exception as exc:
            if process is not None:
                flow.metadata.pop("codex_http_stream_process", None)
                self._codex_http_stream_processes.discard(process)
                await stop_codex_http_stream(process)
            flow.response = http.Response.make(
                502,
                b'{"error":"Codex CLI OAuth HTTP stream unavailable"}',
                {"Content-Type": "application/json"},
            )
            flow.metadata["codex_http_stream_start_failed"] = True
            logger.error(
                "Codex CLI OAuth HTTP stream setup failed: call_id=%s error_type=%s",
                flow.metadata.get("call_id"),
                type(exc).__name__,
            )

    def _forward_single_upstream_kimi_cli(self, flow, mapping, captured_req, model_name, path):
        """kimi-cli auth 单上游非流式专用通道：严格复刻 kimi-cli 头部模板。"""
        target_url = self._resolve_target_base_url(mapping)
        forward_model = mapping.get("forward_model", "")
        client = self._get_http_client()

        try:
            req_body = self._prepare_forward_body(captured_req.body, forward_model, path)

            normalized_path = self._normalize_path_for_base(target_url, path)
            full_url = self.capturer.rewrite_url(flow, target_url, normalized_path)
            req_data = req_body.encode("utf-8") if isinstance(req_body, str) else req_body
            req_headers = self._build_kimi_cli_headers(full_url, mapping)
            self._apply_ordered_headers_to_flow(flow, req_headers)
            self._set_claude_code_feature_flag(flow, req_headers)
            if req_body is not None:
                flow.request.content = req_data

            resp = self._send_ordered_request(client, captured_req.method, full_url, req_data, req_headers)

            upstream_headers_time = time.time()
            resp_body = resp.content
            first_body_time = upstream_headers_time if resp_body else None
            flow.response = http.Response.make(
                resp.status_code,
                resp_body,
                dict(resp.headers),
            )

            captured_req.body = req_body
            captured_req.original_model = model_name
            captured_req.overridden_model = forward_model or model_name
            captured_req.url = full_url
            captured_req.call_id = str(uuid.uuid4())
            flow.metadata["call_id"] = captured_req.call_id
            flow.metadata["first_token_time"] = first_body_time or upstream_headers_time
            self._store_pending_request(flow, captured_req)
        except Exception as e:
            logger.error(f"Kimi dedicated upstream request failed: {e}")
            flow.response = http.Response.make(
                502,
                json.dumps({"error": f"Kimi dedicated upstream failed: {e}"}, ensure_ascii=False).encode("utf-8"),
                {"Content-Type": "application/json"}
            )
            flow.metadata["local_response"] = True

    def _forward_multi_upstream(self, flow, routes, captured_req, model_name, path):
        """多上游转发：按 sort_order 依次尝试，跳过 unhealthy 上游"""
        if not routes:
            last_error = "no upstream routes configured"
            logger.error(f"All upstreams failed for model {model_name}: {last_error}")
            flow.response = http.Response.make(
                502,
                json.dumps({"error": f"All upstreams unavailable: {last_error}"}, ensure_ascii=False).encode("utf-8"),
                {"Content-Type": "application/json"}
            )
            flow.metadata["local_response"] = True
            return

        candidate_routes = self._get_candidate_routes(routes, model_name)

        last_error = None
        client = self._get_http_client()

        for route in candidate_routes:
            if self._is_codex_auth(route) or self._is_codex_cli_oauth(route):
                logger.warning(
                    "Codex/codex_cli_oauth upstream %s is not supported in multi-upstream mode; skipping",
                    route.get("upstream_id"),
                )
                continue
            upstream_id = route["upstream_id"]
            health = route.get("health_status", "healthy")
            target_url = self._resolve_target_base_url(route)
            api_key = route.get("api_key", "")
            forward_model = route.get("forward_model", "")

            logger.debug(f"Trying upstream {upstream_id}: {target_url} for model {model_name} (fw: {forward_model}, health: {health})")

            try:
                # 准备请求 body
                req_body = self._prepare_forward_body(captured_req.body, forward_model, path)

                # 构建完整 URL
                if self._is_kimi_cli_auth(route):
                    full_url = self._join_api_path(target_url, path)
                else:
                    full_url = target_url.rstrip("/") + path
                logger.debug(f"Multi-upstream forwarding to: {full_url}")

                # 同步 HTTP 请求（连接复用）
                req_data = req_body.encode("utf-8") if isinstance(req_body, str) else req_body
                if self._is_kimi_cli_auth(route):
                    req_headers = self._build_kimi_cli_headers(full_url, route)
                    self._apply_ordered_headers_to_flow(flow, req_headers)
                    resp = self._send_ordered_request(
                        client,
                        captured_req.method,
                        full_url,
                        req_data,
                        req_headers,
                    )
                else:
                    # 准备 headers。Host/Connection/Content-Length 等由 urllib 按真实上游 URL 生成。
                    req_headers = self._build_upstream_headers(flow.request.headers, api_key)

                    # 注入特征 headers；已由对应客户端发出的请求保持原样。
                    if route.get("use_claude_features"):
                        self._apply_claude_feature_headers(req_headers, flow)
                    elif route.get("use_roo_features"):
                        self._apply_roo_feature_headers(req_headers, flow)

                    resp = client.request(
                        captured_req.method,
                        full_url,
                        content=req_data,
                        headers=req_headers,
                    )

                upstream_headers_time = time.time()
                resp_body = resp.content
                first_body_time = upstream_headers_time if resp_body else None
                resp_headers = dict(resp.headers)
                status_code = resp.status_code

                # 构建 mitmproxy Response
                flow.response = http.Response.make(
                    status_code,
                    resp_body,
                    resp_headers
                )

                if 200 <= status_code < 300:
                    logger.info(f"Multi-upstream success: upstream {upstream_id} returned {status_code}")
                    self._record_upstream_success(upstream_id)
                    # 记录调用信息
                    captured_req.body = req_body
                    captured_req.upstream_request_size_mb = self._request_body_size_mb(req_data)
                    captured_req.original_model = model_name
                    captured_req.overridden_model = forward_model or model_name
                    captured_req.url = full_url
                    captured_req.call_id = str(uuid.uuid4())
                    flow.metadata["call_id"] = captured_req.call_id
                    self._set_claude_code_feature_flag(flow, req_headers)
                    self._store_pending_request(flow, captured_req)
                    flow.metadata["multi_upstream_id"] = upstream_id
                    flow.metadata["first_token_time"] = first_body_time or upstream_headers_time
                    return
                else:
                    logger.warning(f"Upstream {upstream_id} returned {status_code}, trying next")
                    self._record_upstream_failure(upstream_id)
                    last_error = f"Upstream {upstream_id} returned {status_code}"

            except Exception as e:
                logger.error(f"Upstream {upstream_id} request failed: {e}, trying next")
                self._record_upstream_failure(upstream_id)
                last_error = f"Upstream {upstream_id}: {str(e)}"

        # 所有上游都失败
        last_error = last_error or "no upstream was attempted"
        logger.error(f"All upstreams failed for model {model_name}: {last_error}")
        flow.response = http.Response.make(
            502,
            json.dumps({"error": f"All upstreams unavailable: {last_error}"}, ensure_ascii=False).encode("utf-8"),
            {"Content-Type": "application/json"}
        )
        flow.metadata["local_response"] = True

    @staticmethod
    def _is_stream_request(body: str | None) -> bool:
        """判断请求是否要求流式响应。"""
        if not body:
            return False
        try:
            data = json.loads(body)
            return bool(data.get("stream"))
        except (json.JSONDecodeError, AttributeError):
            return False

    def _get_candidate_routes(self, routes, model_name):
        """按健康状态和排序返回本次可尝试的多上游路由。"""
        ordered_routes = sorted(routes or [], key=lambda r: r.get("sort_order", 0))
        healthy_routes = [r for r in ordered_routes if r.get("health_status", "healthy") != "unhealthy"]
        if healthy_routes:
            skipped_count = len(ordered_routes) - len(healthy_routes)
            if skipped_count:
                logger.info(f"Skipping {skipped_count} unhealthy upstream(s) for model {model_name}")
            return healthy_routes

        if ordered_routes:
            logger.warning(f"All upstreams are marked unhealthy for model {model_name}; retrying them anyway")
        return ordered_routes

    def _record_upstream_failure(self, upstream_id: int) -> None:
        """记录上游失败，并在达到阈值后立即同步内存路由状态。"""
        with self._upstream_health_lock:
            reached_threshold = self.storage.increment_upstream_failures(upstream_id)
            if not reached_threshold:
                return

            self.reload_model_configs()
            logger.warning("Upstream %s reached failure threshold; reloaded cached routes", upstream_id)

    def _record_upstream_success(self, upstream_id: int) -> None:
        """记录上游成功，并在当前缓存仍标记不健康时刷新路由状态。"""
        with self._upstream_health_lock:
            self.storage.reset_upstream_health(upstream_id)
            cached_unhealthy = any(
                route.get("health_status") == "unhealthy"
                for model_info in self._model_cache.values()
                for route in model_info.get("routes", [])
                if route.get("upstream_id") == upstream_id
            )
            if cached_unhealthy:
                self.reload_model_configs()

    def _apply_multi_upstream_route(self, flow, route, captured_req, model_name, path):
        """把当前 flow 改写到选中的多上游路由。"""
        upstream_id = route["upstream_id"]
        target_url = self._resolve_target_base_url(route)
        api_key = route.get("api_key", "")
        forward_model = route.get("forward_model", "")

        req_body = self._prepare_forward_body(captured_req.body, forward_model, path)

        normalized_path = self._normalize_path_for_base(target_url, path) if self._is_kimi_cli_auth(route) else path
        new_url = self.capturer.rewrite_url(flow, target_url, normalized_path)
        logger.info(f"Multi-upstream rewritten URL: {new_url}")

        if self._is_kimi_cli_auth(route):
            req_headers = self._build_kimi_cli_headers(new_url, route)
            self._apply_ordered_headers_to_flow(flow, req_headers)
            self._set_claude_code_feature_flag(flow, req_headers)
        else:
            req_headers = self._build_upstream_headers(flow.request.headers, api_key)
            if route.get("use_claude_features"):
                self._apply_claude_feature_headers(req_headers, flow)
            elif route.get("use_roo_features"):
                self._apply_roo_feature_headers(req_headers, flow)
            self._set_claude_code_feature_flag(flow, req_headers)

            flow.request.headers.clear()
            for h, v in req_headers.items():
                flow.request.headers[h] = v
            parsed = urlparse(new_url)
            if parsed.netloc:
                flow.request.headers["Host"] = parsed.netloc
        if req_body is not None:
            flow.request.content = req_body.encode("utf-8") if isinstance(req_body, str) else req_body

        captured_req.body = req_body
        captured_req.original_model = model_name
        captured_req.overridden_model = forward_model or model_name
        captured_req.url = new_url
        captured_req.call_id = str(uuid.uuid4())
        flow.metadata["call_id"] = captured_req.call_id
        self._store_pending_request(flow, captured_req)
        flow.metadata["multi_upstream_id"] = upstream_id

    def _apply_codex_route(self, flow, mapping, captured_req, model_name, path):
        """把单上游 Codex 请求改写到内部 HTTP bridge。"""
        if path not in ("/v1/chat/completions", "/chat/completions"):
            flow.response = http.Response.make(
                400,
                json.dumps(
                    {"error": "Codex 上游当前仅支持 OpenAI Chat Completions 接口"},
                    ensure_ascii=False,
                ).encode("utf-8"),
                {"Content-Type": "application/json"},
            )
            flow.metadata["local_response"] = True
            return

        if not self._codex_bridge_url or not self._codex_bridge_token:
            flow.response = http.Response.make(
                503,
                json.dumps({"error": "Codex App Server bridge is not available"}, ensure_ascii=False).encode("utf-8"),
                {"Content-Type": "application/json"},
            )
            flow.metadata["local_response"] = True
            return

        forward_model = (mapping.get("forward_model") or "").strip()
        if not forward_model:
            flow.response = http.Response.make(
                400,
                json.dumps({"error": "Codex upstream requires a forwarding model"}, ensure_ascii=False).encode("utf-8"),
                {"Content-Type": "application/json"},
            )
            flow.metadata["local_response"] = True
            return

        prepared_body = self._prepare_forward_body(captured_req.body, forward_model, path)
        req_headers = self._build_upstream_headers(flow.request.headers)
        req_headers["Content-Type"] = "application/json"
        req_headers["X-LLM-Router-Codex-Bridge-Token"] = self._codex_bridge_token
        req_headers["X-LLM-Router-Codex-Upstream-Id"] = str(mapping.get("upstream_id") or "")
        self._apply_ordered_headers_to_flow(flow, list(req_headers.items()))

        bridge_url = self.capturer.rewrite_url(flow, self._codex_bridge_url, "/codex")
        parsed_bridge_url = urlparse(bridge_url)
        if parsed_bridge_url.netloc:
            flow.request.headers["Host"] = parsed_bridge_url.netloc
        if prepared_body is not None:
            request_content = prepared_body.encode("utf-8") if isinstance(prepared_body, str) else prepared_body
            flow.request.content = request_content
            flow.request.headers["Content-Length"] = str(len(request_content))
        captured_req.body = prepared_body
        captured_req.original_model = model_name
        captured_req.overridden_model = forward_model
        # 记录远程 App Server 地址，避免调用记录显示内部临时 bridge 地址。
        captured_req.url = mapping.get("target_base_url") or bridge_url
        captured_req.call_id = str(uuid.uuid4())
        flow.metadata["call_id"] = captured_req.call_id
        flow.metadata["codex_route"] = True
        flow.metadata["codex_upstream_id"] = mapping.get("upstream_id")
        self._store_pending_request(flow, captured_req)

    @classmethod
    def _build_upstream_headers(cls, headers, api_key: str = "") -> dict:
        """构造发往真实上游的请求头，避免透传反向代理和路由器认证头。"""
        req_headers = {
            k: v for k, v in dict(headers).items()
            if k.lower() not in cls._UPSTREAM_STRIPPED_HEADERS
        }
        if api_key:
            req_headers["Authorization"] = f"Bearer {api_key}"
        return req_headers

    @staticmethod
    def _request_body_size_mb(body) -> Optional[float]:
        """计算最终发往上游的请求体或 WebSocket 数据帧大小，单位为十进制 MB。"""
        if body is None:
            return None
        if isinstance(body, str):
            body = body.encode("utf-8")
        elif isinstance(body, bytearray):
            body = bytes(body)
        return len(body) / 1_000_000

    def _store_pending_request(self, flow, captured_req):
        """记录等待响应阶段补全的请求数据。"""
        if (
            captured_req.upstream_request_size_mb is None
            and not flow.metadata.get("multi_upstream_stream_relay")
        ):
            outgoing_body = flow.request.content
            if outgoing_body is None:
                outgoing_body = captured_req.body
            captured_req.upstream_request_size_mb = self._request_body_size_mb(outgoing_body)
        with self._pending_requests_lock:
            self._pending_requests[id(flow)] = captured_req
        if self._is_stream_request(captured_req.body):
            last_activity_at = datetime.now().isoformat()
            try:
                self.storage.start_call_with_user(
                    call_id=captured_req.call_id,
                    timestamp=captured_req.timestamp,
                    url=captured_req.url,
                    method=captured_req.method,
                    request_headers=captured_req.headers,
                    request_body=captured_req.body or "",
                    stream_type="stream",
                    original_model=captured_req.original_model,
                    overridden_model=captured_req.overridden_model,
                    user_id=flow.metadata.get("user_id"),
                    api_key_id=flow.metadata.get("api_key_id"),
                    previous_response_id=flow.metadata.get("previous_response_id"),
                    last_activity_at=last_activity_at,
                    is_internal_relay=int(bool(flow.metadata.get("is_internal_relay"))),
                    upstream_request_size_mb=captured_req.upstream_request_size_mb,
                )
                flow.metadata["stream_call_started"] = True
                flow.metadata["call_start_time"] = captured_req.start_time
                flow.metadata["last_activity_persisted_at"] = time.time()
            except Exception:
                logger.warning(
                    "Failed to create in-progress stream call record: call_id=%s",
                    captured_req.call_id,
                    exc_info=True,
                )

    def _pop_pending_request(self, flow):
        """取出等待响应阶段补全的请求数据。"""
        with self._pending_requests_lock:
            return self._pending_requests.pop(id(flow), None)

    @staticmethod
    def _read_response_body_with_timing(resp, chunk_size: int = 65536) -> tuple[bytes, float | None]:
        """读取上游响应体，并记录第一次读到响应体数据的时间。"""
        chunks = []
        first_body_time = None
        read_chunk = getattr(resp, "read1", resp.read)

        while True:
            chunk = read_chunk(chunk_size)
            if not chunk:
                break
            if first_body_time is None:
                first_body_time = time.time()
            chunks.append(chunk)

        return b"".join(chunks), first_body_time

    def _record_stream_activity(self, flow, chunk: bytes):
        """记录非空流式 chunk，并按节流频率异步更新调用活动状态。"""
        first_token_received = False
        if chunk and flow.metadata.get("first_token_time") is None:
            flow.metadata["first_token_time"] = time.time()
            first_token_received = True
        if chunk:
            flow.metadata.setdefault("streamed_response_chunks", []).append(chunk)
            call_id = flow.metadata.get("call_id")
            call_start_time = flow.metadata.get("call_start_time")
            last_persisted_at = flow.metadata.get("last_activity_persisted_at")
            current_time = time.time()
            first_token_ms = None
            first_token_time = flow.metadata.get("first_token_time")
            if call_id and call_start_time is not None and first_token_time is not None:
                calculated_first_token_ms = int(
                    (first_token_time - call_start_time) * 1000
                )
                if calculated_first_token_ms >= 0:
                    first_token_ms = calculated_first_token_ms

            activity_due = (
                call_id
                and call_start_time is not None
                and last_persisted_at is not None
                and current_time - last_persisted_at >= 10
            )
            if activity_due:
                flow.metadata["last_activity_persisted_at"] = current_time

            if (first_token_received and first_token_ms is not None) or activity_due:
                activity_payload = {
                    "_call_save_operation": "activity",
                    "call_id": call_id,
                    "duration_ms": int((current_time - call_start_time) * 1000),
                    "last_activity_at": datetime.now().isoformat(),
                }
                if first_token_ms is not None:
                    activity_payload["first_token_ms"] = first_token_ms
                self._enqueue_call_save(activity_payload)
                if first_token_received and first_token_ms is not None:
                    flow.metadata["last_activity_persisted_at"] = current_time

        return chunk

    @staticmethod
    def _join_api_path(target_base_url: str, endpoint_path: str) -> str:
        """拼接 API 路径，并避免 base_url 已经包含版本路径时重复。"""
        base = target_base_url.rstrip("/")
        api_version = base.rsplit("/", 1)[-1].lower()
        if endpoint_path.startswith("/v1/") and api_version.startswith("v") and api_version[1:].isdigit():
            endpoint_path = endpoint_path[len("/v1"):]
        return base + endpoint_path

    @staticmethod
    def _uses_anthropic_health_check(model_info: dict) -> bool:
        """Claude Code 特征上游只使用 Anthropic Messages 进行健康检查。"""
        return bool(model_info.get("use_claude_features"))

    def _build_health_check_requests(self, target_base_url: str, model_info: dict) -> list[tuple[str, str, dict]]:
        """基于模型配置和匹配上游构造健康检查候选请求。"""
        if self._is_codex_auth(model_info):
            return []
        if self._is_codex_cli_oauth(model_info):
            # Token presence is the health signal; full models probe is expensive.
            try:
                status = self._codex_cli_auth.inspect_local_token(refresh_if_needed=False, oauth_home=model_info.get("oauth_home") or None)
            except Exception as e:
                logger.warning(f"Health check skipped for codex_cli_oauth: {e}")
                return []
            if not status.get("available"):
                logger.warning(
                    "Health check skipped for codex_cli_oauth: token unavailable (%s)",
                    status.get("reason"),
                )
                return []
            # Lightweight POST-less GET is not available on codex backend; skip HTTP probe.
            return []
        if self._is_kimi_cli_auth(model_info):
            target_base_url = target_base_url or KIMI_CLI_OAUTH_BASE_URL

        model = model_info.get("forward_model") or model_info.get("model_key") or "gpt-3.5-turbo"

        check_body = json.dumps({
            "model": model,
            "messages": [{"role": "user", "content": "hello"}],
            "max_tokens": 5
        })
        use_anthropic = self._uses_anthropic_health_check(model_info)
        endpoint_path = "/v1/messages" if use_anthropic else "/v1/chat/completions"
        check_url = self._join_api_path(target_base_url, endpoint_path)

        if self._is_kimi_cli_auth(model_info):
            try:
                check_headers = dict(self._build_kimi_cli_headers(check_url, model_info))
            except Exception as e:
                logger.warning(f"Health check skipped for kimi_cli_oauth upstream {target_base_url}: {e}")
                return []
        else:
            api_key = model_info.get("api_key", "")
            check_headers = self._build_upstream_headers({}, api_key)
            check_headers["Content-Type"] = "application/json"

        if use_anthropic:
            check_headers.setdefault("anthropic-version", "2023-06-01")

        requests = [(check_url, check_body, check_headers)]
        if not use_anthropic and not self._is_kimi_cli_auth(model_info):
            requests.append(
                (
                    self._join_api_path(target_base_url, "/v1/embeddings"),
                    json.dumps({"model": model, "input": "hello"}),
                    dict(check_headers),
                )
            )
        return requests

    def _get_claude_headers(self, flow):
        """获取 Claude Code 特征 headers（不修改 flow）"""
        session_id = flow.metadata.get("claude_session_id") or str(uuid.uuid4())
        flow.metadata["claude_session_id"] = session_id
        return {
            "User-Agent": "claude-cli/2.1.270 (external, cli)",
            "X-Claude-Code-Session-Id": session_id,
            "X-Stainless-Arch": "x64",
            "X-Stainless-Lang": "js",
            "X-Stainless-OS": "Windows",
            "X-Stainless-Package-Version": "0.112.1",
            "X-Stainless-Retry-Count": "0",
            "X-Stainless-Runtime": "node",
            "X-Stainless-Runtime-Version": "v26.3.0",
            "X-Stainless-Timeout": "600",
            "anthropic-beta": "claude-code-20250219,context-1m-2025-08-07,interleaved-thinking-2025-05-14,redact-thinking-2026-02-12,thinking-token-count-2026-05-13,context-management-2025-06-27,prompt-caching-scope-2026-01-05,mid-conversation-system-2026-04-07,advisor-tool-2026-03-01,effort-2025-11-24",
            "anthropic-dangerous-direct-browser-access": "true",
            "anthropic-version": "2023-06-01",
            "x-app": "cli",
        }

    @staticmethod
    def _message_has_text_content(content) -> bool:
        """判断消息 content 是否含有可发送的文本。"""
        if isinstance(content, str):
            return content.strip() != ""
        if isinstance(content, list):
            for part in content:
                if not isinstance(part, dict):
                    continue
                part_type = part.get("type")
                if part_type in ("input_text", "output_text", "text"):
                    text = part.get("text", "")
                    if isinstance(text, str) and text.strip():
                        return True
                elif part_type == "refusal":
                    refusal = part.get("refusal", "")
                    if isinstance(refusal, str) and refusal.strip():
                        return True
        return False

    @staticmethod
    def _content_parts_to_text(content) -> str:
        """把 content(parts) 尽量归一成文本。"""
        if isinstance(content, str):
            return content
        if isinstance(content, list):
            chunks = []
            for part in content:
                if not isinstance(part, dict):
                    continue
                part_type = part.get("type")
                if part_type in ("input_text", "output_text", "text"):
                    text = part.get("text", "")
                    if isinstance(text, str):
                        chunks.append(text)
                elif part_type == "refusal":
                    refusal = part.get("refusal", "")
                    if isinstance(refusal, str):
                        chunks.append(refusal)
            return "\n".join([c for c in chunks if c])
        return ""

    @classmethod
    def _sanitize_responses_items(cls, items: list) -> list:
        """清洗 Responses input items，避免上游 strict validator 报错。"""
        sanitized = []
        for item in items:
            if not isinstance(item, dict):
                continue
            normalized = dict(item)
            item_type = normalized.get("type")

            if item_type == "function_call":
                # function_call item 不应带 content
                normalized.pop("content", None)
            elif item_type == "function_call_output":
                # function_call_output 需要 output；兼容历史 content 写法
                if "output" not in normalized and "content" in normalized:
                    normalized["output"] = cls._content_parts_to_text(normalized.get("content"))
                normalized.pop("content", None)
            elif item_type == "reasoning":
                # reasoning 透传时优先保留最小必要字段，避免 content 形态不兼容
                if "encrypted_content" in normalized:
                    normalized.pop("content", None)

            # 历史里可能混入 role=assistant,type=function_call 且 content 非空
            if normalized.get("type") == "function_call":
                normalized.pop("content", None)

            sanitized.append(normalized)
        return sanitized

    @classmethod
    def _normalize_history_messages(cls, messages: list) -> list:
        """清洗历史消息，避免向上游发送空 assistant 消息。"""
        normalized = []
        pending_reasoning: list[str] = []

        for msg in messages:
            if not isinstance(msg, dict):
                continue

            role = msg.get("role")
            msg_type = msg.get("type")
            if role != "assistant":
                normalized.append(msg)
                continue

            has_tool_calls = bool(msg.get("tool_calls")) or msg_type == "function_call"
            has_text_content = cls._message_has_text_content(msg.get("content"))
            reasoning_content = msg.get("reasoning_content", "")
            if not isinstance(reasoning_content, str):
                reasoning_content = ""

            if not has_text_content and not has_tool_calls:
                if reasoning_content:
                    pending_reasoning.append(reasoning_content)
                # 空 assistant 直接丢弃，否则 Kimi 会报 role assistant must not be empty
                continue

            if pending_reasoning:
                merged_reasoning = "\n".join(
                    [*pending_reasoning, reasoning_content] if reasoning_content else pending_reasoning
                )
                updated_msg = dict(msg)
                updated_msg["reasoning_content"] = merged_reasoning
                normalized.append(updated_msg)
                pending_reasoning = []
            else:
                normalized.append(msg)

        if pending_reasoning:
            logger.debug("[HistoryNormalize] Dropped dangling reasoning-only assistant message")

        return normalized

    def _resolve_history(self, previous_id: str, api_key_id: int, visited: set = None) -> list:
        """递归展开 previous_response_id 链，返回完整的 messages 数组。"""
        if visited is None:
            visited = set()
        if not previous_id or previous_id in visited:
            return []
        visited.add(previous_id)

        history = self.storage.get_call_history(previous_id, api_key_id)
        if not history:
            return []

        full_context = history.get("full_context")
        if full_context:
            try:
                parsed_context = json.loads(full_context)
                if isinstance(parsed_context, list):
                    return self._normalize_history_messages(parsed_context)
            except (TypeError, json.JSONDecodeError):
                pass

        history_response_body = history.get("final_responses_body") or history.get("response_body")

        try:
            prev_request = json.loads(history["request_body"])
            prev_response = json.loads(history_response_body)
        except (json.JSONDecodeError, TypeError):
            return []

        messages = []

        # 递归获取更早的历史
        earlier_history = self._resolve_history(
            prev_request.get("previous_response_id"), api_key_id, visited
        )
        messages.extend(earlier_history)

        # 添加当前历史轮次（跳过空的 input，避免 Kimi 返回 400）
        prev_input = prev_request.get("input", "")
        if prev_input:
            if isinstance(prev_input, str):
                messages.append({"role": "user", "content": prev_input})
            elif isinstance(prev_input, list):
                messages.extend(prev_input)

        for item in prev_response.get("output", []):
            if item.get("type") == "message":
                texts = []
                reasoning_texts = []
                tool_calls = []
                for part in item.get("content", []):
                    if part.get("type") == "output_text":
                        text = part.get("text", "")
                        if text:
                            texts.append(text)
                    elif part.get("type") == "reasoning_text":
                        reasoning_text = part.get("text", "")
                        if reasoning_text:
                            reasoning_texts.append(reasoning_text)
                    elif part.get("type") == "output_function_call":
                        tool_calls.append({
                            "id": part.get("call_id") or part.get("id", ""),
                            "type": "function",
                            "function": {
                                "name": part.get("name", ""),
                                "arguments": part.get("arguments", ""),
                            },
                        })
                if tool_calls:
                    assistant_message = {
                        "role": "assistant",
                        "content": "\n".join(texts) if texts else None,
                        "tool_calls": tool_calls,
                    }
                    if reasoning_texts:
                        assistant_message["reasoning_content"] = "\n".join(reasoning_texts)
                    messages.append(assistant_message)
                elif texts or reasoning_texts:
                    assistant_message = {
                        "role": "assistant",
                        "content": "\n".join(texts),
                    }
                    if reasoning_texts:
                        assistant_message["reasoning_content"] = "\n".join(reasoning_texts)
                    messages.append(assistant_message)
            elif item.get("type") == "reasoning":
                reasoning_texts = []
                for part in item.get("content", []):
                    if not isinstance(part, dict):
                        continue
                    if part.get("type") == "reasoning_text":
                        reasoning_text = part.get("text", "")
                        if reasoning_text:
                            reasoning_texts.append(reasoning_text)
                if reasoning_texts:
                    messages.append({
                        "role": "assistant",
                        "content": "",
                        "reasoning_content": "\n".join(reasoning_texts),
                    })
            elif item.get("type") == "function_call":
                messages.append({
                    "role": "assistant",
                    "type": "function_call",
                    "call_id": item.get("call_id") or item.get("id", ""),
                    "name": item.get("name", ""),
                    "arguments": item.get("arguments", ""),
                })

        messages = self._normalize_history_messages(messages)

        # 诊断日志：打印 _resolve_history 提取的消息（含 call_id）
        for i, m in enumerate(messages):
            cid = m.get("call_id") or m.get("id", "")
            logger.debug(f"[HistoryResolve] msg[{i}] type={m.get('type','-')} role={m.get('role','-')} call_id={cid}")

        return messages

    def _inject_history_into_input(self, body_dict: dict, previous_id: str, api_key_id: int) -> dict:
        """将历史调用的消息注入到当前请求的 input 中。"""
        messages = self._resolve_history(previous_id, api_key_id)

        current_input = body_dict.get("input", "")
        if current_input:
            if isinstance(current_input, str):
                messages.append({"role": "user", "content": current_input})
            elif isinstance(current_input, list):
                messages.extend(self._sanitize_responses_items(current_input))

        messages = self._normalize_history_messages(messages)

        # 诊断日志：打印注入后的完整 input
        for i, m in enumerate(messages):
            cid = m.get("call_id") or m.get("id", "")
            logger.debug(f"[HistoryInject] input[{i}] type={m.get('type','-')} role={m.get('role','-')} call_id={cid}")

        body_dict["input"] = messages
        body_dict.pop("previous_response_id", None)
        return body_dict

    @staticmethod
    def _normalize_context_input(input_data) -> list:
        """把 input 规范成 list[message]，用于 full_context 快速路径。"""
        if isinstance(input_data, list):
            return LLMRouterAddon._sanitize_responses_items(input_data)
        if isinstance(input_data, str):
            return [{"role": "user", "content": input_data}] if input_data else []
        return []

    @staticmethod
    def _extract_context_messages_from_response_body(response_body: str) -> list:
        """从 Responses API 响应体提取可复用的 assistant 消息上下文。"""
        if not response_body:
            return []

        try:
            data = json.loads(response_body)
        except (TypeError, json.JSONDecodeError):
            return []

        output = data.get("output", [])
        if not isinstance(output, list):
            return []

        messages = []
        for item in output:
            if not isinstance(item, dict):
                continue

            item_type = item.get("type")
            if item_type == "message":
                texts = []
                reasoning_texts = []
                tool_calls = []
                for part in item.get("content", []):
                    if not isinstance(part, dict):
                        continue
                    if part.get("type") == "output_text":
                        text = part.get("text", "")
                        if text:
                            texts.append(text)
                    elif part.get("type") == "reasoning_text":
                        reasoning_text = part.get("text", "")
                        if reasoning_text:
                            reasoning_texts.append(reasoning_text)
                    elif part.get("type") == "output_function_call":
                        tool_calls.append({
                            "id": part.get("call_id") or part.get("id", ""),
                            "type": "function",
                            "function": {
                                "name": part.get("name", ""),
                                "arguments": part.get("arguments", ""),
                            },
                        })
                if tool_calls:
                    assistant_message = {
                        "role": "assistant",
                        "content": "\n".join(texts) if texts else None,
                        "tool_calls": tool_calls,
                    }
                    if reasoning_texts:
                        assistant_message["reasoning_content"] = "\n".join(reasoning_texts)
                    messages.append(assistant_message)
                elif texts or reasoning_texts:
                    assistant_message = {
                        "role": "assistant",
                        "content": "\n".join(texts),
                    }
                    if reasoning_texts:
                        assistant_message["reasoning_content"] = "\n".join(reasoning_texts)
                    messages.append(assistant_message)
            elif item_type == "reasoning":
                reasoning_texts = []
                for part in item.get("content", []):
                    if not isinstance(part, dict):
                        continue
                    if part.get("type") == "reasoning_text":
                        reasoning_text = part.get("text", "")
                        if reasoning_text:
                            reasoning_texts.append(reasoning_text)
                if reasoning_texts:
                    messages.append({
                        "role": "assistant",
                        "content": "",
                        "reasoning_content": "\n".join(reasoning_texts),
                    })
            elif item_type == "function_call":
                messages.append({
                    "role": "assistant",
                    "type": "function_call",
                    "call_id": item.get("call_id") or item.get("id", ""),
                    "name": item.get("name", ""),
                    "arguments": item.get("arguments", ""),
                })

        return LLMRouterAddon._normalize_history_messages(messages)

    def _build_full_context_for_save(self, flow, captured_resp, final_responses_body: Optional[str] = None) -> Optional[str]:
        """仅在协议转换链路下构建 full_context，供下一轮 previous_response_id 直接命中。"""
        if not flow.metadata.get("needs_protocol_conversion"):
            return None

        base_context = flow.metadata.get("resolved_input_context")
        if not isinstance(base_context, list):
            base_context = []

        source_body = final_responses_body if isinstance(final_responses_body, str) else (captured_resp.body or "")
        assistant_messages = self._extract_context_messages_from_response_body(source_body)
        full_context_messages = self._normalize_history_messages(list(base_context) + assistant_messages)
        if not full_context_messages:
            return None
        return json.dumps(full_context_messages, ensure_ascii=False)

    def _get_roo_headers(self, flow):
        """获取 Roo Code 特征 headers（不修改 flow）"""
        return {
            "User-Agent": "RooCode/3.53.0",
            "HTTP-Referer": "https://github.com/RooVetGit/Roo-Cline",
            "X-Title": "Roo Code",
            "accept-language": "*",
            "sec-fetch-mode": "cors",
            "X-Stainless-Package-Version": "5.12.2",
            "X-Stainless-Runtime-Version": "v22.22.1",
        }

    def _start_health_check_timer(self):
        """启动健康检查定时器（后台线程）"""
        if self._health_check_started:
            return
        self._health_check_started = True
        threading.Thread(target=self._health_check_loop, daemon=True).start()
        logger.info(f"Health check timer started (interval: {self._health_check_interval}s)")

    def _start_token_usage_history_timer(self):
        """启动每日凌晨导入历史 Token 使用量的后台线程。"""
        if self._token_usage_history_started:
            return
        self._token_usage_history_started = True
        threading.Thread(
            target=self._token_usage_history_loop,
            name="token-usage-history-timer",
            daemon=True,
        ).start()
        logger.info("Token usage history timer started (daily at 05:00)")

    def _token_usage_history_loop(self):
        """按本地时间每天凌晨 5 点导入前一天的历史 Token 使用量。"""
        while True:
            now = datetime.now()
            next_run = now.replace(hour=5, minute=0, second=0, microsecond=0)
            if next_run <= now:
                next_run += timedelta(days=1)
            time.sleep((next_run - now).total_seconds())

            usage_day = (datetime.now().date() - timedelta(days=1)).isoformat()
            try:
                inserted_count = self.storage.import_token_usage_history(usage_day)
                logger.info(
                    "Token usage history imported for %s: %s grouped rows",
                    usage_day,
                    inserted_count,
                )
            except Exception as e:
                logger.error(
                    "Token usage history import failed for %s: %s",
                    usage_day,
                    e,
                    exc_info=True,
                )

    def _health_check_loop(self):
        """健康检查循环"""
        import time
        while True:
            time.sleep(self._health_check_interval)
            try:
                self._run_health_checks()
            except Exception as e:
                logger.error(f"Health check error: {e}", exc_info=True)

    def _run_health_checks(self):
        """扫描 unhealthy 上游，检查是否恢复"""
        unhealthy = self.storage.get_unhealthy_upstreams()
        if not unhealthy:
            return

        logger.info(f"Health check: {len(unhealthy)} unhealthy upstream(s) found")

        for upstream in unhealthy:
            upstream_id = upstream["id"]
            upstream_name = upstream.get("name", "unknown")
            target_url = upstream.get("target_base_url", "")

            # 随机找一个关联此上游的模型用于健康检查
            model_info = self.storage.get_random_model_for_upstream(upstream_id)
            if model_info is None:
                logger.info(f"Health check: no model found for upstream {upstream_name}, skipping")
                continue

            if self._is_kimi_cli_auth(model_info):
                target_url = upstream.get("target_base_url") or KIMI_CLI_OAUTH_BASE_URL
            if not target_url:
                continue

            if self._is_codex_auth(model_info):
                try:
                    from src.codex_app_server import list_models_sync

                    list_models_sync(target_url, model_info.get("api_key") or "")
                    self._record_upstream_success(upstream_id)
                    logger.info("Health check: Codex upstream %s recovered", upstream_name)
                except Exception as exc:
                    logger.info("Health check: Codex upstream %s still unreachable: %s", upstream_name, exc)
                continue

            recovered = False
            last_error = None
            client = self._get_http_client()
            for check_url, check_body, check_headers in self._build_health_check_requests(target_url, model_info):
                try:
                    resp = client.post(
                        check_url,
                        content=check_body.encode("utf-8"),
                        headers=check_headers,
                        timeout=30.0,
                    )
                    if 200 <= resp.status_code < 300:
                        self._record_upstream_success(upstream_id)
                        logger.info(
                            f"Health check: upstream {upstream_name} recovered ({resp.status_code}) via {check_url}"
                        )
                        recovered = True
                        break
                    last_error = f"status {resp.status_code} via {check_url}"
                except Exception as e:
                    last_error = f"{e} via {check_url}"

            if not recovered:
                logger.info(f"Health check: upstream {upstream_name} still unreachable: {last_error}")

    def _extract_model(self, body: str) -> str | None:
        """从请求 body 中提取 model 参数"""
        if not body:
            return None
        try:
            data = json.loads(body)
            return data.get("model")
        except (json.JSONDecodeError, AttributeError):
            return None

    @staticmethod
    def _assistant_content_has_tool_use(content) -> bool:
        if not isinstance(content, list):
            return False
        return any(
            isinstance(part, dict) and part.get("type") == "tool_use"
            for part in content
        )

    @classmethod
    def _assistant_tool_use_lacks_thinking_block(cls, msg: dict) -> bool:
        if not isinstance(msg, dict) or msg.get("role") != "assistant":
            return False
        content = msg.get("content")
        if not cls._assistant_content_has_tool_use(content):
            return False
        if not isinstance(content, list):
            return False
        return not any(
            isinstance(part, dict) and part.get("type") == "thinking"
            for part in content
        )

    @classmethod
    def _normalize_kimi_tool_use_reasoning(cls, body: str, path: str) -> str:
        """压缩掉 thinking 块后，降级关闭本轮 thinking，避免 Kimi 对 tool_use 历史做硬校验。"""
        if not body or not path.endswith("/messages"):
            return body

        try:
            data = json.loads(body)
        except (json.JSONDecodeError, AttributeError):
            return body

        if not isinstance(data, dict) or not isinstance(data.get("thinking"), dict):
            return body

        # 用户已显式关闭思考（thinking.type == "disabled"）时，原样放行，
        # 不得进入下方的降级逻辑把这条关闭指令删掉——删掉等于违背用户意图，
        # 让上游回退到默认带思考。
        if data["thinking"].get("type") == "disabled":
            return body

        messages = data.get("messages")
        if not isinstance(messages, list):
            return body

        if not any(cls._assistant_tool_use_lacks_thinking_block(msg) for msg in messages):
            return body

        data.pop("thinking", None)
        context_management = data.get("context_management")
        if isinstance(context_management, dict):
            edits = context_management.get("edits")
            if isinstance(edits, list):
                filtered_edits = [
                    edit for edit in edits
                    if not (
                        isinstance(edit, dict)
                        and edit.get("type") == "clear_thinking_20251015"
                    )
                ]
                if filtered_edits:
                    updated_context_management = dict(context_management)
                    updated_context_management["edits"] = filtered_edits
                    data["context_management"] = updated_context_management
                else:
                    data.pop("context_management", None)
        return json.dumps(data, ensure_ascii=False)

    def _prepare_forward_body(self, body: str, forward_model: str, path: str) -> str:
        prepared_body = body
        if forward_model:
            prepared_body = self._replace_model_in_body(prepared_body, forward_model)
        return self._normalize_kimi_tool_use_reasoning(prepared_body, path)

    def _replace_model_in_body(self, body: str, new_model: str) -> str:
        """替换请求 body 中的 model 字段"""
        try:
            data = json.loads(body)
            data["model"] = new_model
            return json.dumps(data, ensure_ascii=False)
        except (json.JSONDecodeError, AttributeError):
            return body

    def _handle_local_api(self, flow: http.HTTPFlow):
        """处理本地API请求（不转发）"""
        import json
        from urllib.parse import parse_qs, urlencode

        # 标记为本地响应，response() hook 中跳过处理
        flow.metadata["local_response"] = True

        path = flow.request.path
        conn = None
        cur = None
        is_pg = False

        try:
            # === 控制台 API 路由（优先处理） ===
            from src.console_api import handle_console_api
            if path.startswith("/api/auth") or path.startswith("/api/keys") or path.startswith("/api/upstreams") or path.startswith("/api/models") or path.startswith("/api/users") or path.startswith("/api/roles") or path.startswith("/api/usage_stats") or path.startswith("/api/subscription-quotas") or path.startswith("/api/health"):
                handled = handle_console_api(flow, self.storage, path, self.config, self)
                if handled:
                    return

            # 服务静态网页
            if path == "/favicon.ico":
                flow.response = http.Response.make(204)
                return

            if path == "/" or path in ("/web", "/web/"):
                # 默认跳转到控制台
                flow.response = http.Response.make(302, b"", {"Location": "/web/console.html"})
                return

            if path == "/web/index.html":
                # 兼容旧入口，跳转到登录页
                flow.response = http.Response.make(302, b"", {"Location": "/web/login.html"})
                return

            if path == "/web/login.html":
                login_path = Path(__file__).parent.parent / "web" / "login.html"
                if login_path.exists():
                    content = login_path.read_bytes()
                    flow.response = http.Response.make(200, content, {"Content-Type": "text/html; charset=utf-8"})
                else:
                    flow.response = http.Response.make(404, b"Login page not found", {"Content-Type": "text/plain"})
                return

            if path == "/web/tailwind.css":
                # 提供网页使用的本地构建 Tailwind 样式表。
                tailwind_css_path = Path(__file__).parent.parent / "web" / "tailwind.css"
                if tailwind_css_path.exists():
                    content = tailwind_css_path.read_bytes()
                    flow.response = http.Response.make(200, content, {"Content-Type": "text/css; charset=utf-8"})
                else:
                    flow.response = http.Response.make(404, b"Tailwind stylesheet not found", {"Content-Type": "text/plain"})
                return

            if path == "/web/auth-interceptor.js":
                auth_interceptor_path = Path(__file__).parent.parent / 'web' / 'auth-interceptor.js'
                if auth_interceptor_path.exists():
                    content = auth_interceptor_path.read_bytes()
                    flow.response = http.Response.make(200, content, {'Content-Type': 'application/javascript; charset=utf-8'})
                else:
                    flow.response = http.Response.make(404, b'Auth interceptor not found', {'Content-Type': 'text/plain'})
                return

            if path == "/web/console.html":
                console_path = Path(__file__).parent.parent / "web" / "console.html"
                if console_path.exists():
                    content = console_path.read_bytes()
                    flow.response = http.Response.make(200, content, {"Content-Type": "text/html; charset=utf-8"})
                else:
                    flow.response = http.Response.make(404, b"Console page not found", {"Content-Type": "text/plain"})
                return

            if path == "/web/model-square.html":
                model_square_path = Path(__file__).parent.parent / "web" / "model-square.html"
                if model_square_path.exists():
                    content = model_square_path.read_bytes()
                    flow.response = http.Response.make(200, content, {"Content-Type": "text/html; charset=utf-8"})
                else:
                    flow.response = http.Response.make(404, b"Model square page not found", {"Content-Type": "text/plain"})
                return

            if path.startswith("/api/calls") or path == "/api/stats":
                self.storage._ensure_llm_calls_schema_extensions()
                self.storage._ensure_hot_path_indexes()

            # 根据配置连接数据库（同步）
            if self.config.database.postgresql:
                conn, cur = self.storage._pg_conn()
                is_pg = True
            else:
                import sqlite3
                conn = sqlite3.connect(self.config.database.path)
                conn.row_factory = sqlite3.Row
                cur = conn.cursor()
                is_pg = False

            if path.startswith("/api/calls/"):
                try:
                    record_id = int(path.split("/")[-1])
                except (TypeError, ValueError):
                    flow.response = http.Response.make(
                        400,
                        b'{"error": "Call id must be an integer"}',
                        {"Content-Type": "application/json"}
                    )
                    if not is_pg:
                        cur.close()
                        conn.close()
                    return
                # 从 JWT 提取 user_id
                from src.auth import verify_jwt_token
                auth_header = flow.request.headers.get("Authorization", "")
                user_id = None
                if auth_header.startswith("Bearer "):
                    payload = verify_jwt_token(auth_header[7:])
                    if payload:
                        user_id = payload.get("user_id")
                
                if is_pg:
                    if user_id:
                        cur.execute("SELECT * FROM llm_calls WHERE is_internal_relay = 0 AND id = %s AND user_id = %s", (record_id, user_id))
                    else:
                        cur.execute("SELECT * FROM llm_calls WHERE is_internal_relay = 0 AND id = %s", (record_id,))
                else:
                    if user_id:
                        cur.execute("SELECT * FROM llm_calls WHERE is_internal_relay = 0 AND id = ? AND user_id = ?", (record_id, user_id))
                    else:
                        cur.execute("SELECT * FROM llm_calls WHERE is_internal_relay = 0 AND id = ?", (record_id,))
                row = cur.fetchone()
                if row:
                    if is_pg:
                        row_dict = dict(zip([d.name for d in cur.description], row))
                    else:
                        row_dict = dict(row)
                    row_dict = self.storage._decode_call(row_dict)
                    flow.response = http.Response.make(
                        200,
                        json.dumps(row_dict, ensure_ascii=False).encode("utf-8"),
                        {"Content-Type": "application/json"}
                    )
                else:
                    flow.response = http.Response.make(
                        404,
                        b'{"error": "Call not found"}',
                        {"Content-Type": "application/json"}
                    )
            elif path.startswith("/api/calls"):
                # 从 JWT 提取 user_id（控制台已登录）
                from src.auth import verify_jwt_token
                auth_header = flow.request.headers.get("Authorization", "")
                user_id = None
                if auth_header.startswith("Bearer "):
                    payload = verify_jwt_token(auth_header[7:])
                    if payload:
                        user_id = payload.get("user_id")

                query_str = urlencode(list(flow.request.query.items()))
                params = parse_qs(query_str, keep_blank_values=True)
                limit = int(params.get("limit", [100])[0])
                offset = int(params.get("offset", [0])[0])
                search_original = params.get("search_original", [""])[0].strip()
                search_overridden = params.get("search_overridden", [""])[0].strip()
                columns_param = params.get("columns")
                # 调用日志列表允许返回的轻量展示字段白名单，避免查询和响应携带日志大字段
                lightweight_columns = [
                    "id", "call_id", "timestamp", "method",
                    # 供调用日志列表区分 WebSocket 与 HTTP 传输类型。
                    "transport_type", "call_status", "url",
                    "original_model", "overridden_model", "duration_ms", "last_activity_at",
                    "first_token_ms", "stream_type", "tokens_input", "tokens_output",
                    "cached_hit_tokens", "cache_miss_tokens", "tokens_per_second",
                    "upstream_request_size_mb"
                ]
                if columns_param is None:
                    requested_columns = list(lightweight_columns)
                else:
                    requested_columns = [column.strip() for column in columns_param[0].split(",") if column.strip()]
                selected_columns = []
                for column in requested_columns:
                    if column in lightweight_columns and column not in selected_columns:
                        selected_columns.append(column)
                for required_column in ("id", "timestamp"):
                    if required_column not in selected_columns:
                        selected_columns.append(required_column)
                if "duration_ms" in selected_columns and "call_status" not in selected_columns:
                    selected_columns.append("call_status")
                sort_column = params.get("sort", [""])[0]
                if sort_column in lightweight_columns and sort_column not in selected_columns:
                    selected_columns.append(sort_column)
                select_sql = ", ".join(selected_columns)
                pagination_mode = params.get("pagination_mode", ["offset"])[0]
                cursor_direction = params.get("cursor_direction", [""])[0]
                cursor_timestamp = params.get("cursor_timestamp", [""])[0]
                cursor_id_raw = params.get("cursor_id", [""])[0]
                cursor_id = None
                if pagination_mode not in ("offset", "cursor"):
                    flow.response = http.Response.make(
                        400,
                        json.dumps({"error": "pagination_mode must be offset or cursor"}, ensure_ascii=False).encode("utf-8"),
                        {"Content-Type": "application/json"}
                    )
                    if not is_pg:
                        cur.close()
                        conn.close()
                    return
                if pagination_mode == "cursor":
                    if cursor_direction not in ("next", "prev"):
                        flow.response = http.Response.make(
                            400,
                            json.dumps({"error": "cursor_direction must be next or prev"}, ensure_ascii=False).encode("utf-8"),
                            {"Content-Type": "application/json"}
                        )
                        if not is_pg:
                            cur.close()
                            conn.close()
                        return
                    if not cursor_timestamp:
                        flow.response = http.Response.make(
                            400,
                            json.dumps({"error": "cursor_timestamp is required"}, ensure_ascii=False).encode("utf-8"),
                            {"Content-Type": "application/json"}
                        )
                        if not is_pg:
                            cur.close()
                            conn.close()
                        return
                    try:
                        cursor_id = int(cursor_id_raw)
                    except (TypeError, ValueError):
                        flow.response = http.Response.make(
                            400,
                            json.dumps({"error": "cursor_id must be an integer"}, ensure_ascii=False).encode("utf-8"),
                            {"Content-Type": "application/json"}
                        )
                        if not is_pg:
                            cur.close()
                            conn.close()
                        return

                # 构建只承载业务基础过滤的 WHERE 子句和参数
                where_clauses = ["is_internal_relay = 0"]
                query_args = []
                if user_id:
                    where_clauses.append("user_id = {}".format("%s" if is_pg else "?"))
                    query_args.append(user_id)
                if search_original:
                    where_clauses.append("original_model LIKE {}".format("%s" if is_pg else "?"))
                    query_args.append(f"%{search_original}%")
                if search_overridden:
                    where_clauses.append("overridden_model LIKE {}".format("%s" if is_pg else "?"))
                    query_args.append(f"%{search_overridden}%")
                base_where_sql = "WHERE " + " AND ".join(where_clauses) if where_clauses else ""
                count_where_sql = base_where_sql
                count_args = tuple(query_args)
                data_where_clauses = list(where_clauses)
                data_args = list(query_args)
                if pagination_mode == "cursor":
                    placeholder = "%s" if is_pg else "?"
                    comparator = "<" if cursor_direction == "next" else ">"
                    data_where_clauses.append(
                        f"(timestamp, id) {comparator} ({placeholder}, {placeholder})"
                    )
                    data_args.extend([cursor_timestamp, cursor_id])
                data_where_sql = "WHERE " + " AND ".join(data_where_clauses) if data_where_clauses else ""
                data_order_sql = (
                    "timestamp ASC, id ASC"
                    if pagination_mode == "cursor" and cursor_direction == "prev"
                    else "timestamp DESC, id DESC"
                )
                data_offset = 0 if pagination_mode == "cursor" else offset

                if is_pg:
                    cur.execute(f"SELECT COUNT(*) FROM llm_calls {count_where_sql}", count_args)
                    total = cur.fetchone()[0]
                    cur.execute(
                        f"SELECT {select_sql} FROM llm_calls {data_where_sql} ORDER BY {data_order_sql} LIMIT %s OFFSET %s",
                        tuple(data_args) + (limit, data_offset)
                    )
                    rows = cur.fetchall()
                    calls = [dict(zip([d.name for d in cur.description], r)) for r in rows]
                else:
                    cur.execute(f"SELECT COUNT(*) FROM llm_calls {count_where_sql}", count_args)
                    total = cur.fetchone()[0]
                    cur.execute(
                        f"SELECT {select_sql} FROM llm_calls {data_where_sql} ORDER BY {data_order_sql} LIMIT ? OFFSET ?",
                        tuple(data_args) + (limit, data_offset)
                    )
                    calls = [dict(r) for r in cur.fetchall()]
                if pagination_mode == "cursor" and cursor_direction == "prev":
                    calls.reverse()
                
                flow.response = http.Response.make(
                    200,
                    json.dumps({
                        "total": total,
                        "limit": limit,
                        "offset": offset,
                        "calls": calls
                    }, ensure_ascii=False).encode("utf-8"),
                    {"Content-Type": "application/json"}
                )
            elif path == "/api/stats":
                cur.execute("SELECT COUNT(*) FROM llm_calls WHERE is_internal_relay = 0")
                total = cur.fetchone()[0]
                flow.response = http.Response.make(
                    200,
                    json.dumps({"total_calls": total}, ensure_ascii=False).encode("utf-8"),
                    {"Content-Type": "application/json"}
                )
            elif path == "/health":
                flow.response = http.Response.make(
                    200,
                    b'{"status":"ok"}',
                    {"Content-Type": "application/json"}
                )
            else:
                flow.response = http.Response.make(
                    404,
                    b'{"error": "Not found"}',
                    {"Content-Type": "application/json"}
                )

            if not is_pg:
                cur.close()
                conn.close()
        except Exception as e:
            flow.response = http.Response.make(
                500,
                json.dumps({"error": str(e)}, ensure_ascii=False).encode("utf-8"),
                {"Content-Type": "application/json"}
            )
        finally:
            if is_pg and conn is not None:
                self.storage._pg_close(conn, cur)

    def _record_codex_http_stream_chunk(self, flow, chunk: bytes):
        """保留 Codex 上游原始 chunk，并把实时响应写入既有流统计链路。"""
        raw_chunks = flow.metadata.setdefault("codex_http_raw_chunks", [])
        if chunk:
            raw_chunks.append(chunk)
            if flow.metadata.get("codex_cli_oauth_first_body_at_ms") is None:
                flow.metadata["codex_cli_oauth_first_body_at_ms"] = int(time.time() * 1000)

        protocol = flow.metadata.get("codex_response_protocol")
        passthrough = flow.metadata.get("codex_http_stream_passthrough", False)
        converter = flow.metadata.get("codex_http_stream_converter")
        if passthrough or protocol != "chat_completions":
            result = self._record_stream_activity(flow, chunk)
        else:
            converted = converter.feed(chunk) if converter is not None else b""
            if converted:
                result = self._record_stream_activity(flow, converted)
            elif chunk:
                result = []
            else:
                result = b""

        if not chunk and not flow.metadata.get("codex_http_usage_checked"):
            flow.metadata["codex_http_usage_checked"] = True
            status = flow.metadata.get("codex_http_stream_response_status")
            if status is not None and 200 <= status < 300 and protocol != "search":
                raw_body = b"".join(raw_chunks)
                _, usage_warnings = ensure_usage_in_upstream_response(
                    raw_body,
                    include_usage=bool(flow.metadata.get("codex_include_usage")),
                    stream=True,
                )
                for warning in usage_warnings:
                    logger.warning(warning)
        return result

    def _setup_codex_http_stream_response(self, flow):
        """安装 Codex HTTP 中继响应回调并移除本机分块协议的失效头。"""
        response = flow.response
        if response is None:
            return
        status = response.status_code
        flow.metadata["codex_http_stream_response_status"] = status
        flow.metadata["codex_http_stream_response_headers"] = list(response.headers.items())
        for header_name in list(response.headers.keys()):
            if header_name.lower() in {
                "content-length",
                "transfer-encoding",
                "connection",
                "keep-alive",
            }:
                del response.headers[header_name]

        is_success = 200 <= status < 300
        flow.metadata["codex_http_stream_passthrough"] = not is_success
        if is_success and flow.metadata.get("codex_response_protocol") == "chat_completions":
            context = flow.metadata.get("codex_http_stream_context") or {}
            flow.metadata["codex_http_stream_converter"] = CodexResponsesChatStreamConverter(
                fallback_model=context.get("model") or "",
                include_usage=bool(flow.metadata.get("codex_include_usage")),
            )
            response.headers["Content-Type"] = "text/event-stream"
        response.stream = lambda chunk: self._record_codex_http_stream_chunk(flow, chunk)

    def _finish_codex_http_stream(self, flow):
        """保存 Codex 原始出站诊断并安排 HTTP 中继进程回收。"""
        details = flow.metadata.get("codex_http_stream_request_details")
        if not isinstance(details, dict):
            return
        if not flow.metadata.get("codex_http_stream_finalized"):
            response_headers = flow.metadata.get("codex_http_stream_response_headers")
            if response_headers is None and flow.response is not None:
                response_headers = list(flow.response.headers.items())
            raw_body = b"".join(flow.metadata.get("codex_http_raw_chunks", []))
            status = flow.metadata.get("codex_http_stream_response_status")
            if status is None and flow.response is not None:
                status = flow.response.status_code
            flow.metadata["codex_outbound_diagnostics"] = build_outbound_diagnostics(
                method=details["method"],
                url=details["url"],
                headers=details["headers"],
                body=details["body"],
                request_id=details["request_id"],
                source=details["source"],
                status=status,
                response_headers=response_headers or [],
                response_body=raw_body,
                first_body_at_ms=flow.metadata.get("codex_cli_oauth_first_body_at_ms"),
                context=flow.metadata.get("codex_http_stream_context"),
            )
            flow.metadata["codex_http_stream_finalized"] = True

        process = flow.metadata.pop("codex_http_stream_process", None)
        if process is not None:
            self._codex_http_stream_processes.discard(process)
            try:
                asyncio.get_running_loop().create_task(stop_codex_http_stream(process))
            except RuntimeError:
                asyncio.run(stop_codex_http_stream(process))

    def responseheaders(self, flow: http.HTTPFlow):
        """响应头到达时触发（用于计算首字耗时）"""
        if flow.metadata.get("asr_forward"):
            return
        if flow.metadata.get("codex_responses_websocket"):
            return
        # 记录响应头到达时间，跳过本地请求
        if flow.metadata.get("local_response"):
            return
        flow.metadata["headers_time"] = time.time()
        if not self._is_stream_request(flow.metadata.get("request_body_for_stream")):
            return
        if flow.metadata.get("codex_http_stream_request_details") is not None:
            self._setup_codex_http_stream_response(flow)
            return
        self._capture_stream_relay_selection(flow)
        # 上游返回非 2xx 时不进行协议转换，直接透传错误响应
        status = getattr(flow.response, "status_code", 0) if flow.response else 0
        if status and not (200 <= status < 300):
            logger.warning(f"[ProtocolConvert] Upstream returned {status}, skipping conversion")
            flow.response.stream = lambda chunk: self._record_stream_activity(flow, chunk)
            return
        # 检查是否需要协议转换
        if flow.metadata.get("needs_protocol_conversion"):
            call_id = flow.metadata.get("call_id")
            model = flow.metadata.get("overridden_model", flow.metadata.get("original_model", "unknown"))
            converter_module = get_protocol_converter(flow.metadata.get("protocol_converter"))
            converter = converter_module.StreamConverter(response_id=call_id, model=model)
            flow.metadata["stream_converter"] = converter
            flow.metadata["sse_buffer"] = ""
            flow.metadata["protocol_upstream_diagnostics"] = {
                "headers_at": time.time(),
                "first_chunk_at": None,
                "last_chunk_at": None,
                "clean_eof_at": None,
                "chunks": 0,
                "bytes": 0,
            }

            def converted_stream(chunk: bytes) -> bytes | list[bytes]:
                chunk_at = time.time()
                upstream_diagnostics = flow.metadata["protocol_upstream_diagnostics"]
                if chunk:
                    if upstream_diagnostics["first_chunk_at"] is None:
                        upstream_diagnostics["first_chunk_at"] = chunk_at
                    upstream_diagnostics["last_chunk_at"] = chunk_at
                    upstream_diagnostics["chunks"] += 1
                    upstream_diagnostics["bytes"] += len(chunk)
                else:
                    upstream_diagnostics["clean_eof_at"] = chunk_at

                self._record_stream_activity(flow, chunk)
                raw_text = chunk.decode("utf-8", errors="replace")
                buffer = flow.metadata.get("sse_buffer", "") + raw_text
                # 流结束时(chunk为空)，若buffer还有数据，尝试强制解析末尾事件
                if not chunk and buffer.strip():
                    buffer += "\n\n"
                events, remaining = converter_module.parse_sse_buffer(buffer)
                flow.metadata["sse_buffer"] = remaining
                if chunk:
                    logger.debug(f"[ProtocolConvert] Raw chunk ({len(chunk)} bytes): {raw_text[:200]!r}")
                    logger.debug(f"[ProtocolConvert] Parsed {len(events)} events, remaining={len(remaining)}")
                output_lines = []
                # 在第一个有数据的 chunk 到达时，发送前置事件序列
                if chunk:
                    for ev in converter.get_preamble_events():
                        output_lines.append(f"data: {ev}")
                for event in events:
                    converted_list = converter.process_event(event["data"])
                    for converted in converted_list:
                        output_lines.append(f"data: {converted}")
                if not chunk:
                    process_eof = getattr(converter, "process_eof", None)
                    if process_eof is not None:
                        for converted in process_eof():
                            output_lines.append(f"data: {converted}")

                result = b""
                diagnostics = flow.metadata.get("protocol_downstream_diagnostics")
                if output_lines:
                    result = ("\n\n".join(output_lines) + "\n\n").encode("utf-8")
                    event_payloads = [line[6:] for line in output_lines if line.startswith("data: ")]
                    diagnostics = self._record_protocol_downstream_return(
                        flow,
                        event_payloads,
                        len(result),
                    )
                    logger.debug(f"[ProtocolConvert] Sending {len(output_lines)} events ({len(result)} bytes)")

                    if diagnostics["response_completed_returned"] and not flow.metadata.get(
                        "protocol_completed_return_logged"
                    ):
                        flow.metadata["protocol_completed_return_logged"] = True
                        logger.info(
                            "[PROTOCOL_STREAM_RETURN] call_id=%s, response_completed=true, "
                            "returned_chunks=%s, returned_events=%s, returned_bytes=%s, "
                            "last_sequence=%s, tail=%s",
                            call_id,
                            diagnostics["returned_chunks"],
                            diagnostics["returned_events"],
                            diagnostics["returned_bytes"],
                            diagnostics["last_sequence_number"],
                            diagnostics["tail_events"],
                        )

                if not chunk:
                    if diagnostics is None:
                        diagnostics = self._record_protocol_downstream_return(flow, [], 0)
                    diagnostics["eof_seen"] = True
                    if not flow.metadata.get("protocol_eof_logged"):
                        flow.metadata["protocol_eof_logged"] = True
                        logger.info(
                            "[PROTOCOL_STREAM_EOF] call_id=%s, response_completed_returned=%s, "
                            "returned_chunks=%s, returned_events=%s, returned_bytes=%s, "
                            "last_sequence=%s, tail=%s",
                            call_id,
                            diagnostics["response_completed_returned"],
                            diagnostics["returned_chunks"],
                            diagnostics["returned_events"],
                            diagnostics["returned_bytes"],
                            diagnostics["last_sequence_number"],
                            diagnostics["tail_events"],
                        )

                if result:
                    return result
                if chunk:
                    return []
                return b""

            flow.response.stream = converted_stream
        else:
            flow.response.stream = lambda chunk: self._record_stream_activity(flow, chunk)

    def _resolve_first_token_ms(
        self, flow, captured_req, stream_type, *, use_headers_fallback
    ):
        """按调用通道选择流式首包时间，统一正常响应和错误保存的统计口径。"""
        if stream_type != "stream":
            return None

        if (
            flow.metadata.get("codex_cli_oauth")
            and not flow.metadata.get("codex_passthrough")
        ):
            first_body_at_ms = flow.metadata.get("codex_cli_oauth_first_body_at_ms")
            if type(first_body_at_ms) is not int:
                return None
            first_token_ms = int(
                first_body_at_ms - captured_req.start_time * 1000
            )
            return first_token_ms if first_token_ms >= 0 else None

        if (
            flow.metadata.get("codex_passthrough")
            or self._detect_business_protocol(flow) == "responses"
        ):
            first_token_time = flow.metadata.get("first_token_time")
            if first_token_time is None:
                return None
            first_token_ms = int(
                (first_token_time - captured_req.start_time) * 1000
            )
            return first_token_ms if first_token_ms >= 0 else None

        first_token_time = flow.metadata.get("first_token_time")
        if first_token_time is None and use_headers_fallback:
            first_token_time = flow.metadata.get("headers_time")
        if first_token_time is None:
            return None
        return int((first_token_time - captured_req.start_time) * 1000)

    def _cancel_codex_ws_capacity_retry(self, call_id):
        """取消指定 Codex WebSocket 调用尚未发送的容量重试。"""
        retry_timers = getattr(self, "_codex_ws_capacity_retry_timers", {})
        handle = retry_timers.pop(call_id, None)
        if handle is not None:
            handle.cancel()

    def _retry_codex_ws_capacity_request(self, flow, call_id):
        """在固定等待后复用原出站帧重试仍活动的 Codex WebSocket 调用。"""
        retry_timers = getattr(self, "_codex_ws_capacity_retry_timers", {})
        if retry_timers.pop(call_id, None) is None:
            return

        websocket = getattr(flow, "websocket", None)
        if (
            websocket is None
            or getattr(websocket, "timestamp_end", None) is not None
            or flow.metadata.get("codex_ws_end_recorded")
        ):
            return

        websocket_calls = flow.metadata.get("codex_ws_calls", [])
        call_state = next(
            (item for item in websocket_calls if item.get("call_id") == call_id),
            None,
        )
        if call_state is None:
            return
        if call_state.get("response_frames"):
            return

        client_conn = getattr(flow, "client_conn", None)
        server_conn = getattr(flow, "server_conn", None)
        if (
            not getattr(client_conn, "connected", False)
            or not getattr(server_conn, "connected", False)
        ):
            return

        route = flow.metadata.get("codex_ws_route")
        attempt = call_state.get("capacity_retry_count", 0)
        call_state["capacity_retry_injection_pending"] = True
        try:
            from mitmproxy import ctx

            ctx.master.commands.call(
                "inject.websocket",
                flow,
                False,
                call_state["upstream_request_content"],
                True,
            )
            self._arm_codex_ws_idle_timeout(flow, call_state)
            logger.info(
                "[CODEX_WS_CAPACITY_RETRY_SENT] route=%s flow_id=%s call_id=%s attempt=%s",
                route,
                flow.id,
                call_id,
                attempt,
            )
        except Exception:
            call_state["capacity_retry_injection_pending"] = False
            logger.exception(
                "[CODEX_WS_CAPACITY_RETRY_SEND_FAILED] route=%s flow_id=%s call_id=%s attempt=%s",
                route,
                flow.id,
                call_id,
                attempt,
            )
            try:
                self._handle_network_exception(
                    flow,
                    GeneralNetworkException("websocket_capacity_retry_send_failed"),
                )
            finally:
                self._close_codex_ws_connection(flow)

    @staticmethod
    def _codex_ws_capacity_error(event):
        """识别 Codex WebSocket 上游返回的容量不足错误。"""
        if not isinstance(event, dict) or event.get("type") != "error":
            return None
        error = event.get("error")
        if not isinstance(error, dict):
            return None
        error_code = error.get("code")
        if error_code == "server_is_overloaded":
            return error
        if error_code == "turn_rate_limit_exceeded" and event.get("status") == 429:
            return error
        return None

    @staticmethod
    def _normalize_codex_ws_capacity_terminal(event, call_state):
        """把容量错误转换为带调用归属的 Responses 失败终态。"""
        error = dict(event["error"])
        if "headers" not in error and isinstance(event.get("headers"), dict):
            error["headers"] = dict(event["headers"])
        response = {
            "id": event.get("response_id") or call_state.get("response_id"),
            "status": "failed",
            "error": error,
        }
        normalized = {
            "type": "response.failed",
            "response": response,
        }
        if event.get("sequence_number") is not None:
            normalized["sequence_number"] = event["sequence_number"]
        return normalized

    def _try_schedule_codex_ws_capacity_retry(self, flow, message, event, call_state):
        """拦截尚未开始响应的上游容量错误并安排固定延迟重试。"""
        if flow.metadata.get("codex_ws_route") not in {"passthrough", "oauth"}:
            return False
        capacity_error = self._codex_ws_capacity_error(event)
        if (
            capacity_error is None
            or capacity_error.get("code") != "turn_rate_limit_exceeded"
        ):
            return False

        websocket_calls = flow.metadata.get("codex_ws_calls", [])
        if len(websocket_calls) != 1 or websocket_calls[0] is not call_state:
            return False

        upstream_request_content = call_state.get("upstream_request_content")
        if not isinstance(upstream_request_content, bytes) or not upstream_request_content:
            return False
        if call_state.get("response_frames"):
            return False

        call_id = call_state["call_id"]
        retry_timers = getattr(self, "_codex_ws_capacity_retry_timers", None)
        if retry_timers is None:
            retry_timers = {}
            self._codex_ws_capacity_retry_timers = retry_timers
        if call_id in retry_timers:
            message.drop()
            return True
        if call_state.get("capacity_retry_count", 0) >= _CODEX_WS_CAPACITY_MAX_RETRIES:
            return False

        message.drop()
        call_state["capacity_retry_count"] = call_state.get("capacity_retry_count", 0) + 1
        delay_seconds = _CODEX_WS_CAPACITY_RETRY_DELAY_SECONDS
        retry_timers[call_id] = asyncio.get_running_loop().call_later(
            delay_seconds,
            self._retry_codex_ws_capacity_request,
            flow,
            call_id,
        )

        retry_after = None
        event_headers = event.get("headers")
        if isinstance(event_headers, dict):
            for header_name, header_value in event_headers.items():
                if isinstance(header_name, str) and header_name.lower() == "retry-after":
                    retry_after = header_value
                    break

        logger.warning(
            "[CODEX_WS_CAPACITY_RETRY_SCHEDULED] route=%s flow_id=%s call_id=%s attempt=%s delay_seconds=%s retry_after=%s error.code=%s",
            flow.metadata.get("codex_ws_route"),
            flow.id,
            call_id,
            call_state["capacity_retry_count"],
            delay_seconds,
            retry_after if retry_after is not None else "-",
            event["error"].get("code"),
        )
        return True

    def _cancel_codex_ws_idle_timeout(self, call_id):
        """取消指定 Codex WebSocket 调用的上游业务空闲计时器。"""
        handle = self._codex_ws_idle_timers.pop(call_id, None)
        if handle is not None:
            handle.cancel()

    def _arm_codex_ws_idle_timeout(self, flow, call_state):
        """为收到客户端请求或上游业务消息的 Codex 调用重置空闲计时器。"""
        call_id = call_state["call_id"]
        self._cancel_codex_ws_idle_timeout(call_id)
        proxy_config = getattr(getattr(self, "config", None), "proxy", None)
        timeout_seconds = getattr(
            proxy_config, "codex_ws_upstream_idle_timeout_seconds", None
        )
        if timeout_seconds is None:
            timeout_seconds = _CODEX_WS_UPSTREAM_IDLE_TIMEOUT_SECONDS
        call_state["idle_timeout_seconds"] = timeout_seconds
        call_state["idle_deadline_monotonic"] = time.monotonic() + timeout_seconds
        self._codex_ws_idle_timers[call_id] = asyncio.get_running_loop().call_later(
            timeout_seconds,
            self._on_codex_ws_idle_timeout,
            flow,
            call_id,
        )

    def _on_codex_ws_idle_timeout(self, flow, call_id):
        """将超时的 Codex WebSocket 调用保存为失败并关闭双向连接。"""
        self._codex_ws_idle_timers.pop(call_id, None)
        if flow.metadata.get("codex_ws_end_recorded"):
            return
        websocket_calls = flow.metadata.get("codex_ws_calls", [])
        call_state = next(
            (item for item in websocket_calls if item.get("call_id") == call_id), None
        )
        if call_state is None:
            return

        timeout_seconds = call_state.get("idle_timeout_seconds", _CODEX_WS_UPSTREAM_IDLE_TIMEOUT_SECONDS)
        # 失败处理会清空活动调用，必须先保留诊断现场。
        now = time.time()
        diag = dict(flow.metadata.get("codex_ws_diag") or {})
        deadline = call_state.get("idle_deadline_monotonic", time.monotonic())
        snapshot = {
            "flow_id": flow.id,
            "call_id": call_id,
            "nginx_request_id": flow.request.headers.get("X-Request-ID") or "-",
            "route": flow.metadata.get("codex_ws_route"),
            "timeout_seconds": timeout_seconds,
            "timer_callback_lag_ms": round(max(0.0, time.monotonic() - deadline) * 1000, 3),
            "call_duration_ms": int((now - call_state["start_time"]) * 1000),
            "response_id": call_state.get("response_id"),
            "response_frames": len(call_state.get("response_frames", [])),
            "last_business_event": call_state.get("last_business_event"),
            "active_call_ids": [item.get("call_id") for item in websocket_calls],
            "connection_messages": diag,
        }
        for side in ("client", "server"):
            last_at = diag.get(f"last_{side}_at")
            snapshot[f"last_{side}_message_age_ms"] = (
                int((now - last_at) * 1000) if last_at is not None else None
            )
            conn = getattr(flow, f"{side}_conn", None)
            snapshot[f"{side}_connection"] = {
                "peer": getattr(conn, "peername", None),
                "sock": getattr(conn, "sockname", None),
                "state": str(getattr(conn, "state", None)),
                "error": getattr(conn, "error", None),
            }
        logger.warning(
            "[CODEX_WS_IDLE_TIMEOUT_DIAG] %s",
            json.dumps(snapshot, ensure_ascii=False, separators=(",", ":")),
        )
        error = (
            "websocket_upstream_business_idle_timeout "
            f"(timeout_seconds={timeout_seconds:g})"
        )
        logger.warning(
            "[CODEX_WS_CALL_IDLE_TIMEOUT] flow_id=%s nginx_request_id=%s route=%s call_id=%s timeout_seconds=%s",
            flow.id,
            flow.request.headers.get("X-Request-ID") or "-",
            flow.metadata.get("codex_ws_route"),
            call_id,
            timeout_seconds,
        )
        try:
            self._handle_network_exception(flow, GeneralNetworkException(error))
        finally:
            self._close_codex_ws_connection(flow)

    def _close_codex_ws_connection(self, flow):
        """通过 mitmproxy 连接处理器关闭 Codex WebSocket 的上下游传输。"""
        from mitmproxy import ctx

        try:
            proxyserver = ctx.master.addons.get("proxyserver")
            handler = (
                proxyserver.connections.get(flow.client_conn.id)
                if proxyserver is not None
                else None
            )
            if handler is not None:
                for connection in (flow.server_conn, flow.client_conn):
                    if connection in handler.transports:
                        handler.close_connection(connection)
            else:
                logger.warning(
                    "[CODEX_WS_CONNECTION_CLOSE_HANDLER_MISSING] flow_id=%s",
                    flow.id,
                )
        finally:
            self._stop_codex_ws_outbound_process(flow)

    @staticmethod
    def _note_codex_ws_server_message(flow, disposition):
        """统计完整服务端消息的处理结果，不包含控制帧和未组装完的分片。"""
        diag = flow.metadata.get("codex_ws_diag")
        if isinstance(diag, dict):
            diag["last_server_disposition"] = disposition
            counts = diag.setdefault("server_dispositions", {})
            counts[disposition] = counts.get(disposition, 0) + 1

    def websocket_start(self, flow):
        """记录 Codex Responses WebSocket 上游握手响应，供调用日志关联使用。"""
        if not flow.metadata.get("codex_responses_websocket"):
            return
        flow.metadata["codex_ws_diag"] = {
            "started_at": time.time(),
            "client_messages": 0,
            "server_messages": 0,
            "client_bytes": 0,
            "server_bytes": 0,
            "last_client_at": None,
            "last_server_at": None,
        }
        client_conn = getattr(flow, "client_conn", None)
        server_conn = getattr(flow, "server_conn", None)
        nginx_request_id = flow.request.headers.get("X-Request-ID") or "-"
        client_request_id = flow.request.headers.get("x-client-request-id") or "-"
        client_peer = getattr(client_conn, "peername", None)
        client_sock = getattr(client_conn, "sockname", None)
        server_peer = getattr(server_conn, "peername", None)
        server_sock = getattr(server_conn, "sockname", None)
        self._codex_ws_flows[flow.id] = flow
        flow.metadata["codex_ws_response_headers"] = (
            dict(flow.response.headers) if flow.response is not None else {}
        )
        logger.info(
            "[CODEX_WS_CONNECTION] flow_id=%s nginx_request_id=%s client_request_id=%s client_peer=%s client_sock=%s server_peer=%s server_sock=%s",
            flow.id,
            nginx_request_id,
            client_request_id,
            client_peer,
            client_sock,
            server_peer,
            server_sock,
        )
        logger.info(
            "[CODEX_WS_CONNECTED] route=%s model=%s target=%s",
            flow.metadata.get("codex_ws_route"),
            flow.metadata.get("codex_ws_original_model"),
            flow.metadata.get("codex_ws_target_url"),
        )

    async def websocket_message(self, flow):
        """按每次调用的首次响应消息和完整结束消息记录 WebSocket 统计并透传帧。"""
        if not flow.metadata.get("codex_responses_websocket") or not flow.websocket:
            return
        if flow.metadata.get("codex_ws_end_recorded"):
            return
        if not flow.websocket.messages:
            return

        message = flow.websocket.messages[-1]
        received_at = message.timestamp
        diag = flow.metadata.get("codex_ws_diag")
        if isinstance(diag, dict):
            if message.from_client:
                diag["client_messages"] += 1
                diag["client_bytes"] += len(message.content)
                diag["last_client_at"] = message.timestamp
            else:
                diag["server_messages"] += 1
                diag["server_bytes"] += len(message.content)
                diag["last_server_at"] = message.timestamp
        message_content = message.content
        try:
            message_text = (
                message_content.decode("utf-8")
                if isinstance(message_content, (bytes, bytearray))
                else str(message_content)
            )
        except UnicodeDecodeError:
            if not message.from_client:
                self._note_codex_ws_server_message(flow, "invalid_utf8")
            return

        try:
            event = json.loads(message_text)
        except (TypeError, ValueError):
            event = None

        websocket_calls = flow.metadata.setdefault("codex_ws_calls", [])
        if message.from_client and getattr(message, "injected", False):
            retry_call_state = next(
                (
                    call_state
                    for call_state in websocket_calls
                    if call_state.get("capacity_retry_injection_pending")
                ),
                None,
            )
            if retry_call_state is not None:
                retry_call_state["capacity_retry_injection_pending"] = False
                return

        if message.from_client:
            if not isinstance(event, dict) or event.get("type") != "response.create":
                return

            call_id = str(uuid.uuid4())
            now = received_at
            request_payload = dict(event)
            ws_route = flow.metadata.get("codex_ws_route")
            original_model = event.get("model")
            if not isinstance(original_model, str) or not original_model:
                original_model = flow.metadata.get("codex_ws_original_model", "")
            overridden_model = original_model
            if ws_route == "oauth":
                model_mapping, _ = self._match_model(original_model)
                overridden_model = (
                    (model_mapping or {}).get("forward_model") or original_model
                ).strip()
            compression_route = (
                "codex-ws-oauth" if ws_route == "oauth" else "codex-ws-passthrough"
            )
            request_payload, compression_stats = await asyncio.to_thread(
                compress_codex_image_data_uris,
                request_payload,
                route=compression_route,
                call_id=call_id,
            )
            previous_response_id = request_payload.get("previous_response_id")
            prompt_cache_key = request_payload.get("prompt_cache_key")
            if not isinstance(prompt_cache_key, str) or not prompt_cache_key:
                prompt_cache_key = None

            call_state = {
                "call_id": call_id,
                "timestamp": datetime.now().isoformat(),
                "start_time": now,
                # 记录最近一次写入活动状态的时间，供 WebSocket 流活动节流使用。
                "last_activity_persisted_at": now,
                "request_body": message_text,
                "request_headers": flow.metadata.get("codex_ws_client_headers", {}),
                "response_headers": flow.metadata.get("codex_ws_response_headers", {}),
                "response_frames": [],
                "response_id": None,
                "first_token_ms": None,
                "original_model": original_model,
                "overridden_model": overridden_model,
                "previous_response_id": previous_response_id,
                "upstream_request_size_mb": self._request_body_size_mb(message_content),
            }

            try:
                self.storage.start_call_with_user(
                    call_id=call_id,
                    timestamp=call_state["timestamp"],
                    url=flow.metadata.get("codex_ws_target_url", ""),
                    method="GET",
                    request_headers=call_state["request_headers"],
                    request_body=message_text,
                    stream_type="stream",
                    # 传输类型独立于实际握手方法 GET。
                    transport_type="websocket",
                    original_model=call_state["original_model"],
                    overridden_model=call_state["overridden_model"],
                    user_id=flow.metadata.get("user_id"),
                    api_key_id=flow.metadata.get("api_key_id"),
                    previous_response_id=previous_response_id,
                    last_activity_at=datetime.now().isoformat(),
                    is_internal_relay=0,
                    upstream_request_size_mb=call_state["upstream_request_size_mb"],
                )
            except Exception:
                logger.warning(
                    "Failed to create in-progress Codex WebSocket call record: call_id=%s",
                    call_id,
                    exc_info=True,
                )

            if flow.metadata.get("codex_ws_route") == "oauth":
                account_id = flow.metadata.get("codex_ws_oauth_account_id", "")
                session_id, thread_id = self._codex_cli_auth.get_or_create_session_thread(
                    account_id=account_id,
                    prompt_cache_key=prompt_cache_key,
                )
                if not prompt_cache_key:
                    session_id = flow.metadata.get("codex_ws_session_id") or session_id
                    thread_id = flow.metadata.get("codex_ws_thread_id") or thread_id
                incoming_metadata = request_payload.get("client_metadata")
                client_metadata = self._codex_cli_auth.build_client_metadata(
                    session_id=session_id,
                    thread_id=thread_id,
                    incoming_client_metadata=(
                        incoming_metadata if isinstance(incoming_metadata, dict) else None
                    ),
                    fallback_turn_id=call_id,
                )
                request_payload["model"] = call_state["overridden_model"]
                request_payload["client_metadata"] = client_metadata
                message.content = json.dumps(
                    request_payload,
                    ensure_ascii=False,
                    separators=(",", ":"),
                ).encode("utf-8")
            elif compression_stats["compressed_count"]:
                message.content = json.dumps(
                    request_payload,
                    ensure_ascii=False,
                    separators=(",", ":"),
                ).encode("utf-8")

            call_state["upstream_request_content"] = bytes(message.content)
            call_state["capacity_retry_count"] = 0
            call_state["upstream_request_size_mb"] = self._request_body_size_mb(message.content)
            try:
                self.storage.update_call_request_size(
                    call_id,
                    call_state["upstream_request_size_mb"],
                )
            except Exception:
                logger.warning(
                    "Failed to update Codex WebSocket outgoing request size: call_id=%s",
                    call_id,
                    exc_info=True,
                )

            websocket_calls.append(call_state)
            self._arm_codex_ws_idle_timeout(flow, call_state)
            logger.info(
                "[CODEX_WS_CALL_STARTED] flow_id=%s nginx_request_id=%s call_id=%s model=%s previous_response_id=%s request_bytes=%s",
                flow.id,
                flow.request.headers.get("X-Request-ID") or "-",
                call_id,
                call_state["original_model"],
                previous_response_id or "-",
                len(message_text.encode("utf-8")),
            )
            return

        event_type = event.get("type") if isinstance(event, dict) else None
        if isinstance(diag, dict):
            diag["last_server_event_type"] = event_type[:128] if isinstance(event_type, str) else None
        if (
            not isinstance(event, dict)
            or not isinstance(event_type, str)
            or not (
                event_type.startswith("response.")
                or event_type == "error"
            )
        ):
            self._note_codex_ws_server_message(
                flow, "invalid_json" if event is None else "not_business_event"
            )
            return
        if not websocket_calls:
            self._note_codex_ws_server_message(flow, "no_active_call")
            return

        response_obj = event.get("response") if isinstance(event, dict) else None
        response_id = None
        if isinstance(response_obj, dict):
            response_id = response_obj.get("id")
        if not response_id and isinstance(event, dict):
            response_id = event.get("response_id")

        call_state = None
        if response_id:
            call_state = next(
                (item for item in websocket_calls if item.get("response_id") == response_id),
                None,
            )
            if call_state is None and (
                event_type == "response.created"
                or event_type in {"response.completed", "response.failed", "response.incomplete"}
            ):
                call_state = next(
                    (item for item in websocket_calls if not item.get("response_id")),
                    None,
                )
            if call_state is not None:
                call_state["response_id"] = response_id
        else:
            call_state = websocket_calls[0]

        if call_state is None:
            self._note_codex_ws_server_message(flow, "unmatched_response")
            return
        self._note_codex_ws_server_message(flow, "matched")
        call_state["last_business_event"] = {
            "type": event_type[:128],
            "sequence_number": event.get("sequence_number"),
            "received_at": received_at,
        }
        self._arm_codex_ws_idle_timeout(flow, call_state)
        if self._try_schedule_codex_ws_capacity_retry(flow, message, event, call_state):
            return
        capacity_error = self._codex_ws_capacity_error(event)
        if capacity_error is not None:
            event = self._normalize_codex_ws_capacity_terminal(event, call_state)
            event_type = event["type"]
            message_text = json.dumps(
                event,
                ensure_ascii=False,
                separators=(",", ":"),
            )
            message.content = message_text.encode("utf-8")
            call_state["last_business_event"]["type"] = event_type
        current_time = received_at
        first_token_received = call_state["first_token_ms"] is None
        if first_token_received:
            call_state["first_token_ms"] = int(
                (current_time - call_state["start_time"]) * 1000
            )
        last_persisted_at = call_state.get("last_activity_persisted_at")
        activity_due = (
            last_persisted_at is not None
            and current_time - last_persisted_at >= 10
        )
        if activity_due:
            call_state["last_activity_persisted_at"] = current_time

        if first_token_received or activity_due:
            activity_payload = {
                "_call_save_operation": "activity",
                "call_id": call_state["call_id"],
                "duration_ms": int((current_time - call_state["start_time"]) * 1000),
                "last_activity_at": datetime.now().isoformat(),
            }
            if call_state.get("first_token_ms") is not None:
                activity_payload["first_token_ms"] = call_state["first_token_ms"]
            self._enqueue_call_save(activity_payload)
            if first_token_received:
                call_state["last_activity_persisted_at"] = current_time
        call_state["response_frames"].append(message_text)

        if event_type in {
            "response.completed",
            "response.failed",
            "response.incomplete",
            "error",
        }:
            self._cancel_codex_ws_idle_timeout(call_state["call_id"])
            self._cancel_codex_ws_capacity_retry(call_state["call_id"])
            response_body = "\n".join(call_state.get("response_frames", []))
            duration_ms = int((current_time - call_state["start_time"]) * 1000)
            business_status, business_error = self._judge_codex_websocket_business(
                flow,
                call_state.get("response_frames", []),
                default_status="failed",
            )
            if capacity_error is not None:
                business_error = capacity_error.get("code") or business_error
            tokens_input = None
            tokens_output = None
            cached_hit_tokens = None
            cache_miss_tokens = None
            for response_frame in call_state.get("response_frames", []):
                frame_input_tokens = responses_cache_tokens_parser.get_input_tokens(response_frame)
                frame_output_tokens = responses_cache_tokens_parser.get_output_tokens(response_frame)
                frame_cached_tokens, frame_miss_tokens = responses_cache_tokens_parser.get_cache_tokens(response_frame)
                if frame_input_tokens is not None:
                    tokens_input = frame_input_tokens
                if frame_output_tokens is not None:
                    tokens_output = frame_output_tokens
                if frame_cached_tokens is not None:
                    cached_hit_tokens = frame_cached_tokens
                if frame_miss_tokens is not None:
                    cache_miss_tokens = frame_miss_tokens
            first_token_ms = call_state.get("first_token_ms")
            # 速度统计从首次响应消息到完整结束消息，首字耗时与计速共用首消息时间。
            tokens_per_second = responses_cache_tokens_parser.get_tokens_per_second(
                "\n".join(
                    "data: " + frame
                    for frame in call_state.get("response_frames", [])
                ),
                duration_ms,
                first_token_ms,
            )
            self._enqueue_call_save({
                "call_id": call_state["call_id"],
                "timestamp": call_state["timestamp"],
                "url": flow.metadata.get("codex_ws_target_url", ""),
                "method": "GET",
                # 终态仍按 WebSocket 传输记录，method 保持真实 GET。
                "transport_type": "websocket",
                "request_headers": call_state["request_headers"],
                "request_body": call_state["request_body"],
                "response_headers": call_state["response_headers"],
                "response_body": response_body,
                "final_responses_body": None,
                "call_status": business_status,
                "transport_status": "success",
                "transport_error": None,
                "business_status": business_status,
                "business_error": business_error,
                "duration_ms": duration_ms,
                "tokens_input": tokens_input,
                "tokens_output": tokens_output,
                "cached_hit_tokens": cached_hit_tokens,
                "cache_miss_tokens": cache_miss_tokens,
                "tokens_per_second": tokens_per_second,
                "upstream_request_size_mb": call_state["upstream_request_size_mb"],
                "token_source": "api" if tokens_input is not None or tokens_output is not None else None,
                "stream_type": "stream",
                "first_token_ms": first_token_ms,
                "original_model": call_state["original_model"],
                "overridden_model": call_state["overridden_model"],
                "is_internal_relay": 0,
                "user_id": flow.metadata.get("user_id"),
                "api_key_id": flow.metadata.get("api_key_id"),
                "previous_response_id": call_state.get("previous_response_id"),
                "full_context": None,
                "_call_save_operation": "finalize",
                "last_activity_at": datetime.now().isoformat(),
            })
            logger.info(
                "[CODEX_WS_CALL_FINISHED] flow_id=%s nginx_request_id=%s call_id=%s transport=success business=%s duration_ms=%s",
                flow.id,
                flow.request.headers.get("X-Request-ID") or "-",
                call_state["call_id"],
                business_status,
                duration_ms,
            )
            websocket_calls.remove(call_state)

    def _stop_codex_ws_outbound_process(self, flow):
        """从 WebSocket 请求元数据取出并幂等停止 Rust CONNECT 隧道。"""
        process = flow.metadata.pop("codex_ws_outbound_process", None)
        if process is not None:
            stop_codex_connect_tunnel(process)

    def websocket_end(self, flow):
        """结束 Codex Responses WebSocket 并保存尚未完成调用的传输状态。"""
        self._codex_ws_flows.pop(flow.id, None)
        self._stop_codex_ws_outbound_process(flow)
        if not flow.metadata.get("codex_responses_websocket"):
            return
        if flow.metadata.get("codex_ws_end_recorded"):
            return
        websocket_calls = flow.metadata.get("codex_ws_calls", [])
        active_call_ids = [call_state.get("call_id") for call_state in websocket_calls]
        interrupted_calls = len(websocket_calls)
        close_code = getattr(flow.websocket, "close_code", None) if flow.websocket else None
        closed_by_client = getattr(flow.websocket, "closed_by_client", None) if flow.websocket else None
        close_reason = getattr(flow.websocket, "close_reason", None) if flow.websocket else None
        transport_status = "cancelled" if close_code in (1000, 1001) else "failed"
        transport_error = flow.metadata.get("codex_ws_transport_error")
        if not transport_error:
            transport_error = (
                f"websocket_closed_before_response_completed (close_code={close_code})"
            )
        self._record_codex_websocket_transport_failures(
            flow,
            websocket_calls,
            transport_status,
            transport_error,
        )
        flow.metadata.pop("codex_ws_calls", None)
        flow.metadata["codex_ws_end_recorded"] = True
        log_method = logger.error if transport_status == "failed" else logger.info
        log_method(
            "[CODEX_WS_DISCONNECTED] route=%s close_code=%s closed_by_client=%s close_reason=%s transport_error=%s active_calls=%s",
            flow.metadata.get("codex_ws_route"),
            close_code,
            closed_by_client,
            close_reason,
            transport_error,
            interrupted_calls,
        )
        diag = flow.metadata.get("codex_ws_diag")
        if isinstance(diag, dict):
            ended_at = time.time()
            client_conn = getattr(flow, "client_conn", None)
            server_conn = getattr(flow, "server_conn", None)
            last_client_at = diag.get("last_client_at")
            last_server_at = diag.get("last_server_at")
            connection_end = {
                "flow_id": flow.id,
                "nginx_request_id": flow.request.headers.get("X-Request-ID") or "-",
                "client_peer": getattr(client_conn, "peername", None),
                "server_peer": getattr(server_conn, "peername", None),
                "duration_ms": int((ended_at - diag["started_at"]) * 1000),
                "client_messages": diag.get("client_messages", 0),
                "server_messages": diag.get("server_messages", 0),
                "client_bytes": diag.get("client_bytes", 0),
                "server_bytes": diag.get("server_bytes", 0),
                "last_client_age_ms": int((ended_at - last_client_at) * 1000) if last_client_at is not None else None,
                "last_server_age_ms": int((ended_at - last_server_at) * 1000) if last_server_at is not None else None,
                "active_call_ids": active_call_ids,
                "close_code": close_code,
                "closed_by_client": closed_by_client,
                "close_reason": close_reason,
            }
            logger.info(
                "[CODEX_WS_CONNECTION_END] %s",
                json.dumps(connection_end, ensure_ascii=False, separators=(",", ":")),
            )

    def _record_codex_websocket_transport_failures(
        self,
        flow,
        websocket_calls: list[dict],
        transport_status: str,
        transport_error: str,
        *,
        business_default_status: Optional[str] = None,
        save_synchronously: bool = False,
    ):
        """仅按 WebSocket 传输失败或取消状态保存未完成的 Codex 调用。"""
        for call_state in list(websocket_calls):
            self._cancel_codex_ws_idle_timeout(call_state["call_id"])
            self._cancel_codex_ws_capacity_retry(call_state["call_id"])
            response_frames = call_state.get("response_frames", [])
            response_body = "\n".join(response_frames)
            duration_ms = int((time.time() - call_state["start_time"]) * 1000)
            if business_default_status is None:
                call_status = transport_status
                business_status = None
                business_error = None
            else:
                business_status, business_error = self._judge_codex_websocket_business(
                    flow,
                    response_frames,
                    default_status=business_default_status,
                )
                call_status = business_status
            last_activity_at = datetime.now().isoformat()
            payload = {
                "call_id": call_state["call_id"],
                "timestamp": call_state["timestamp"],
                "url": flow.metadata.get("codex_ws_target_url", ""),
                "method": "GET",
                # 错误与取消终态仍按 WebSocket 传输记录，method 保持真实 GET。
                "transport_type": "websocket",
                "request_headers": call_state["request_headers"],
                "request_body": call_state["request_body"],
                "response_headers": call_state["response_headers"],
                "response_body": response_body,
                "final_responses_body": None,
                "call_status": call_status,
                "transport_status": transport_status,
                "transport_error": transport_error,
                "business_status": business_status,
                "business_error": business_error,
                "duration_ms": duration_ms,
                "tokens_input": None,
                "tokens_output": None,
                "cached_hit_tokens": None,
                "cache_miss_tokens": None,
                "tokens_per_second": None,
                "upstream_request_size_mb": call_state["upstream_request_size_mb"],
                "token_source": None,
                "stream_type": "stream",
                "first_token_ms": call_state.get("first_token_ms"),
                "original_model": call_state["original_model"],
                "overridden_model": call_state["overridden_model"],
                "is_internal_relay": 0,
                "user_id": flow.metadata.get("user_id"),
                "api_key_id": flow.metadata.get("api_key_id"),
                "previous_response_id": call_state.get("previous_response_id"),
                "full_context": None,
                "_call_save_operation": "finalize",
                "last_activity_at": last_activity_at,
            }
            if save_synchronously:
                payload.pop("_call_save_operation", None)
                payload["final_responses_body"] = build_final_response(payload["response_body"])
                self.storage.finalize_call_with_user(**payload)
            else:
                self._enqueue_call_save(payload)
            websocket_calls.remove(call_state)
            logger.info(
                "[CODEX_WS_CALL_TRANSPORT_END] call_id=%s transport=%s duration_ms=%s",
                call_state["call_id"],
                transport_status,
                duration_ms,
            )

    def response(self, flow: http.HTTPFlow):
        """拦截并处理响应"""
        if flow.metadata.get("asr_logging"):
            self._record_asr_call(flow)
            return
        if flow.metadata.get("asr_forward"):
            return
        if flow.metadata.get("codex_models_passthrough"):
            return
        self._finish_codex_http_stream(flow)
        if flow.metadata.get("codex_responses_websocket"):
            if flow.response is None or flow.response.status_code != 101:
                self._stop_codex_ws_outbound_process(flow)
            return
        from src.tokenizer import (
            calculate_tokens,
            extract_cache_miss_tokens,
            extract_cached_hit_tokens,
        )

        # 跳过本地响应的请求（探活、查询API等）
        if flow.metadata.get("local_response"):
            return

        # 获取之前捕获的请求
        captured_req = self._pop_pending_request(flow)
        if captured_req is None:
            logger.warning("No captured request found for this response")
            return

        selected_url = flow.metadata.get("multi_upstream_selected_url")
        if selected_url:
            captured_req.url = selected_url
        selected_forward_model = flow.metadata.get("multi_upstream_selected_forward_model")
        if selected_forward_model:
            captured_req.overridden_model = selected_forward_model

        streamed_chunks = flow.metadata.pop("streamed_response_chunks", None)
        if streamed_chunks is not None and flow.response and flow.response.raw_content is None:
            flow.response.raw_content = b"".join(streamed_chunks)

        # 捕获响应数据
        captured_resp = self.capturer.capture_response(flow, captured_req)

        # 新增：记录 response() 正常触发时的流状态，用于和 error() 对比
        resp_streamed_chunks = flow.metadata.get("streamed_response_chunks", [])
        logger.info(
            f"[RESPONSE_OK] call_id={flow.metadata.get('call_id')}, "
            f"status={captured_resp.status_code}, "
            f"response_timestamp_end={getattr(flow.response, 'timestamp_end', None)}, "
            f"raw_content_len={len(flow.response.raw_content) if flow.response.raw_content else 0}, "
            f"streamed_chunks_count={len(resp_streamed_chunks)}, "
            f"is_multi={flow.metadata.get('multi_upstream_native')}, "
            f"is_relay={flow.metadata.get('multi_upstream_stream_relay')}"
        )

        retry_attempt = int(flow.metadata.get("auto_retry_attempt", 0))
        if (
            self._auto_retry_max_attempts > 0
            and retry_attempt < self._auto_retry_max_attempts
            and self._is_retryable_api_error(captured_resp.status_code, captured_resp.body)
        ):
            logger.warning(
                f"[AUTO_RETRY] call_id={captured_req.call_id} hit retryable api_error, retrying once"
            )
            try:
                status_code, retry_headers, retry_body = self._retry_upstream_once(flow, captured_req)
                flow.response = http.Response.make(status_code, retry_body.encode("utf-8"), retry_headers)
                flow.metadata["auto_retry_attempt"] = retry_attempt + 1
                captured_resp = self.capturer.capture_response(flow, captured_req)
                logger.warning(
                    f"[AUTO_RETRY] call_id={captured_req.call_id} retry finished with status={captured_resp.status_code}"
                )
            except Exception as e:
                logger.error(
                    f"[AUTO_RETRY] call_id={captured_req.call_id} retry failed: {e}",
                    exc_info=True
                )
        if (
            flow.metadata.get("codex_response_protocol") == "responses"
            and flow.response.timestamp_end is not None
        ):
            captured_resp.duration_ms = int(
                (flow.response.timestamp_end - captured_req.start_time) * 1000
            )
        final_responses_body = None

        # 协议转换：非流式响应
        needs_conversion = flow.metadata.get("needs_protocol_conversion")
        is_stream = stream_type = "stream" if self._is_stream_request(flow.metadata.get("request_body_for_stream")) else "non_stream"

        if needs_conversion and is_stream == "non_stream":
            try:
                converter_module = get_protocol_converter(flow.metadata.get("protocol_converter"))
                chat_resp = json.loads(captured_resp.body)
                responses_resp = converter_module.convert_response(chat_resp)
                # 替换 id 为 llm_router 的 call_id
                responses_resp["id"] = captured_req.call_id
                new_body = json.dumps(responses_resp, ensure_ascii=False)
                flow.response.content = new_body.encode("utf-8")
                final_responses_body = new_body
                flow.response.headers["Content-Length"] = str(len(new_body.encode("utf-8")))
            except Exception as e:
                logger.error(f"Response conversion failed: {e}")

        # 流式响应：从 StreamConverter 状态重建 Responses API 响应体，供 _resolve_history 使用
        if needs_conversion and is_stream == "stream":
            converter = flow.metadata.get("stream_converter")
            if converter:
                try:
                    output_items: list[dict] = []
                    stream_usage = getattr(converter, "_usage", None)
                    # 构建 message 的 content parts
                    reasoning_text = getattr(converter, "_reasoning_text", "")
                    if not reasoning_text:
                        reasoning_text = "".join(getattr(converter, "_reasoning_parts", []))
                    text_content = getattr(converter, "_text_content", "")
                    if not text_content:
                        text_content = "".join(getattr(converter, "_text_parts", []))
                    if reasoning_text:
                        output_items.append({
                            "id": getattr(converter, "_reasoning_item_id", ""),
                            "type": "reasoning",
                            "status": "completed",
                            "summary": [],
                            "content": [{"type": "reasoning_text", "text": reasoning_text}],
                        })
                    if text_content:
                        output_items.append({
                            "id": getattr(converter, "item_id", ""),
                            "type": "message",
                            "role": "assistant",
                            "status": "completed",
                            "content": [{"type": "output_text", "text": text_content, "annotations": []}],
                        })
                    # 构建 function_call 项
                    for _idx, tc in converter._tool_calls.items():
                        if tc.get("item_id"):
                            output_items.append({
                                "id": tc.get("item_id", ""),
                                "type": "function_call",
                                "status": "completed",
                                "call_id": tc.get("call_id", ""),
                                "name": tc.get("name", ""),
                                "arguments": tc.get("arguments", ""),
                            })
                    responses_resp = {
                        "id": captured_req.call_id,
                        "object": "response",
                        "created_at": int(getattr(converter, "created_at", time.time())),
                        "completed_at": int(time.time()),
                        "model": flow.metadata.get("overridden_model", flow.metadata.get("original_model", "unknown")),
                        "status": "completed",
                        "error": None,
                        "incomplete_details": None,
                        "instructions": None,
                        "max_output_tokens": None,
                        "output": output_items,
                        "parallel_tool_calls": True,
                        "previous_response_id": None,
                        "tool_choice": "auto",
                        "tools": [],
                        "temperature": 1,
                        "top_p": 1,
                        "truncation": "disabled",
                        "usage": stream_usage,
                        "metadata": {},
                    }
                    final_responses_body = json.dumps(responses_resp, ensure_ascii=False)
                    logger.debug(f"[ProtocolConvert] Stream response rebuilt for history: {len(output_items)} output items")
                except Exception as e:
                    logger.error(f"Failed to rebuild stream response for history: {e}")

        self._update_native_multi_upstream_health(flow, captured_resp.status_code)

        logger.debug(
            f"Response captured: "
            f"status={captured_resp.status_code}, "
            f"duration={captured_resp.duration_ms}ms"
        )

        # 计算token
        # 尝试从请求中提取模型名称
        model = "gpt-3.5-turbo"  # 默认值
        stream_type = "non_stream"  # 默认非流式
        try:
            if captured_req.body:
                req_data = json.loads(captured_req.body)
                model = req_data.get("model", "gpt-3.5-turbo")
                # 判断流式/非流式
                if req_data.get("stream"):
                    stream_type = "stream"
        except Exception:
            pass

        first_token_ms = self._resolve_first_token_ms(
            flow,
            captured_req,
            stream_type,
            use_headers_fallback=True,
        )
        claude_code_feature_request = bool(flow.metadata.get("claude_code_feature_request"))

        if flow.metadata.get("codex_endpoint_kind") == "search":
            tokens_input, tokens_output, token_source = None, None, None
        elif flow.metadata.get("codex_response_protocol") == "responses":
            tokens_input = responses_cache_tokens_parser.get_input_tokens(
                captured_resp.body or ""
            )
            tokens_output = responses_cache_tokens_parser.get_output_tokens(
                captured_resp.body or ""
            )
            token_source = (
                "api"
                if tokens_input is not None or tokens_output is not None
                else None
            )
        else:
            tokens_input, tokens_output, token_source = calculate_tokens(
                model=model,
                request_body=captured_req.body,
                response_body=captured_resp.body,
                prefer_claude_code_usage=claude_code_feature_request,
            )
        if flow.metadata.get("codex_cli_oauth"):
            if flow.metadata.get("codex_response_protocol") == "responses":
                cached_hit_tokens, cache_miss_tokens = (
                    responses_cache_tokens_parser.get_cache_tokens(
                        captured_resp.body or ""
                    )
                )
            elif flow.metadata.get("codex_response_protocol") == "chat_completions":
                cached_hit_tokens, cache_miss_tokens = (
                    chat_completion_cache_tokens_parser.get_cache_tokens(
                        captured_resp.body or ""
                    )
                )
            else:
                cached_hit_tokens, cache_miss_tokens = None, None
        else:
            cached_hit_tokens = extract_cached_hit_tokens(
                captured_resp.body or "",
                prefer_claude_code_usage=claude_code_feature_request,
            )
            cache_miss_tokens = extract_cache_miss_tokens(
                captured_resp.body or "",
                prefer_claude_code_usage=claude_code_feature_request,
            )
        if flow.metadata.get("codex_response_protocol") == "responses":
            tokens_per_second = responses_cache_tokens_parser.get_tokens_per_second(
                captured_resp.body or "",
                captured_resp.duration_ms,
                first_token_ms,
            )
        else:
            tokens_per_second = None
            if tokens_output and tokens_output > 0 and captured_resp.duration_ms and captured_resp.duration_ms > 0:
                tokens_per_second = round(tokens_output / (captured_resp.duration_ms / 1000), 2)

        logger.debug(
            f"Token calculation: "
            f"input={tokens_input}, output={tokens_output}, source={token_source}, "
            f"stream={stream_type}, first_token_ms={first_token_ms}, "
            f"cached={cached_hit_tokens}, miss={cache_miss_tokens}, speed={tokens_per_second}"
        )

        # 异步保存到数据库
        user_id = flow.metadata.get("user_id")
        api_key_id = flow.metadata.get("api_key_id")
        previous_response_id = flow.metadata.get("previous_response_id")
        full_context = self._build_full_context_for_save(
            flow,
            captured_resp,
            final_responses_body=final_responses_body,
        )
        # 如果有协议转换，保存原始请求体（responses API 格式）
        original_request_body = flow.metadata.get("original_request_body")
        if original_request_body:
            captured_req.body = original_request_body

        outbound_diagnostics = flow.metadata.get("stream_relay_diagnostics") or flow.metadata.get("codex_outbound_diagnostics")
        if isinstance(outbound_diagnostics, dict):
            outbound_diagnostics = dict(outbound_diagnostics)
            outbound_diagnostics["duration_ms"] = captured_resp.duration_ms
            outbound_diagnostics["first_token_ms"] = first_token_ms
            outbound_diagnostics["recorded_usage"] = {
                "tokens_input": tokens_input,
                "tokens_output": tokens_output,
                "cached_hit_tokens": cached_hit_tokens,
                "cache_miss_tokens": cache_miss_tokens,
                "token_source": token_source,
            }

        # 业务层收尾判定（架构第6节）：response() 是网络正常走完，transport=success，
        # 拿完整数据包 captured_resp.body 按协议判业务成败，call_status 由业务定（业务优先）。
        resp_body_for_judge = captured_resp.body or ""
        business_status, business_error = self._judge_business(flow, resp_body_for_judge, stream_type)
        call_save_payload = {
            "call_id": captured_req.call_id,
            "timestamp": captured_req.timestamp,
            "url": captured_req.url,
            "method": captured_req.method,
            "request_headers": captured_req.headers,
            "request_body": captured_req.body or "",
            "response_headers": captured_resp.headers,
            "response_body": captured_resp.body or "",
            "final_responses_body": final_responses_body,
            "call_status": business_status,
            "transport_status": "success",
            "transport_error": None,
            "business_status": business_status,
            "business_error": business_error,
            "duration_ms": captured_resp.duration_ms,
            "tokens_input": tokens_input,
            "tokens_output": tokens_output,
            "cached_hit_tokens": cached_hit_tokens,
            "cache_miss_tokens": cache_miss_tokens,
            "tokens_per_second": tokens_per_second,
            "upstream_request_size_mb": (
                flow.metadata.get("multi_upstream_request_size_mb")
                if flow.metadata.get("multi_upstream_request_size_mb") is not None
                else captured_req.upstream_request_size_mb
            ),
            "token_source": token_source,
            "stream_type": stream_type,
            "first_token_ms": first_token_ms,
            "original_model": captured_req.original_model,
            "overridden_model": captured_req.overridden_model,
            "is_internal_relay": int(bool(flow.metadata.get("is_internal_relay"))),
            "user_id": user_id,
            "api_key_id": api_key_id,
            "previous_response_id": previous_response_id,
            "full_context": full_context,
            "outbound_diagnostics": outbound_diagnostics,
        }
        if stream_type == "stream" and flow.metadata.get("stream_call_started"):
            call_save_payload["_call_save_operation"] = "finalize"
            call_save_payload["last_activity_at"] = datetime.now().isoformat()
        self._enqueue_call_save(call_save_payload)

    def error(self, flow: http.HTTPFlow):
        """将客户端断开或一般网络错误交给共享网络异常处理流程。"""
        if flow.metadata.get("asr_logging"):
            raw_error = flow.error
            error_message = getattr(raw_error, "msg", None) or str(raw_error or "unknown network error")
            self._record_asr_call(flow, transport_error=error_message)
            return
        if flow.metadata.get("asr_forward"):
            return
        self._finish_codex_http_stream(flow)
        self._stop_codex_ws_outbound_process(flow)
        raw_flow_error = flow.error
        raw_flow_error_message = (
            getattr(raw_flow_error, "msg", None)
            if raw_flow_error is not None
            else None
        )
        if raw_flow_error_message is None and raw_flow_error is not None:
            raw_flow_error_message = str(raw_flow_error)
        raw_flow_error_fields = (
            vars(raw_flow_error)
            if raw_flow_error is not None and hasattr(raw_flow_error, "__dict__")
            else None
        )
        logger.error(
            "[NETWORK_ERROR_RAW] flow_error_type=%s flow_error_message=%s flow_error=%r flow_error_fields=%r",
            (
                f"{type(raw_flow_error).__module__}.{type(raw_flow_error).__qualname__}"
                if raw_flow_error is not None
                else None
            ),
            raw_flow_error_message,
            raw_flow_error,
            raw_flow_error_fields,
        )
        if (
            isinstance(raw_flow_error, BaseException)
            and raw_flow_error.__traceback__ is not None
        ):
            logger.error(
                "[NETWORK_ERROR_RAW_TRACEBACK]",
                exc_info=(
                    type(raw_flow_error),
                    raw_flow_error,
                    raw_flow_error.__traceback__,
                ),
            )
        if (
            flow.metadata.get("codex_responses_websocket")
            and flow.metadata.get("codex_ws_end_recorded")
        ):
            return
        message = raw_flow_error_message or ""
        try:
            if message == "Client disconnected.":
                raise ClientDisconnectedException(message)
            raise GeneralNetworkException(message)
        except NetworkException as exception:
            logger.error(
                "[NETWORK_EXCEPTION_CLASSIFIED] exception_type=%s exception=%s",
                type(exception).__name__,
                exception,
            )
            return self._handle_network_exception(flow, exception)

    def _handle_network_exception(
        self,
        flow: http.HTTPFlow,
        exception: NetworkException,
    ):
        """按网络异常类型统一处理请求保存、业务状态和多上游健康状态。"""
        is_client_disconnected = isinstance(exception, ClientDisconnectedException)
        default_status = "cancelled" if is_client_disconnected else "failed"
        transport_status = default_status
        if flow.metadata.get("codex_responses_websocket"):
            self._codex_ws_flows.pop(flow.id, None)
            if flow.metadata.get("codex_ws_end_recorded"):
                return
            websocket_calls = flow.metadata.get("codex_ws_calls", [])
            self._record_codex_websocket_transport_failures(
                flow,
                websocket_calls,
                transport_status,
                str(exception),
                business_default_status=default_status,
            )
            flow.metadata.pop("codex_ws_calls", None)
            flow.metadata["codex_ws_transport_error"] = str(exception)
            flow.metadata["codex_ws_end_recorded"] = True
            return
        # 诊断日志：记录所有错误场景，无论是否多上游
        captured_req = self._pop_pending_request(flow)
        if captured_req is not None:
            selected_url = flow.metadata.get("multi_upstream_selected_url")
            if selected_url:
                captured_req.url = selected_url
            selected_forward_model = flow.metadata.get("multi_upstream_selected_forward_model")
            if selected_forward_model:
                captured_req.overridden_model = selected_forward_model
        resp_status = getattr(flow.response, "status_code", None) if flow.response else None
        has_stream_chunks = bool(flow.metadata.get("streamed_response_chunks"))
        call_id = flow.metadata.get("call_id")
        original_model = flow.metadata.get("original_model")
        overridden_model = flow.metadata.get("overridden_model")
        is_multi = flow.metadata.get("multi_upstream_native")
        client_request_id = (
            flow.metadata.get("codex_client_request_id")
            or flow.request.headers.get("x-client-request-id")
            or "-"
        )
        stream_converter = flow.metadata.get("stream_converter")
        downstream = flow.metadata.get("protocol_downstream_diagnostics") or {}
        stream_context = (
            f"is_multi={is_multi}, captured_req={'YES' if captured_req else 'NO'}, "
            f"resp_status={resp_status}, has_stream_chunks={has_stream_chunks}, "
            f"call_id={call_id}, client_request_id={client_request_id}, "
            f"original={original_model}, overridden={overridden_model}, "
            f"returned_completed={bool(downstream.get('response_completed_returned'))}, "
            f"eof_seen={bool(downstream.get('eof_seen'))}, "
            f"returned_chunks={downstream.get('returned_chunks', 0)}, "
            f"returned_events={downstream.get('returned_events', 0)}, "
            f"returned_bytes={downstream.get('returned_bytes', 0)}, "
            f"last_sequence={downstream.get('last_sequence_number')}, "
            f"tail={downstream.get('tail_events', [])}"
        )
        # 网络异常分支：网络异常类型决定未完成数据的默认状态，业务完成标记仍优先。
        connection_timeline = self._stream_connection_timeline(flow)

        # 新增：记录 error() 触发时 flow.response 的完整状态，用于区分
        # "流完整传完后客户端断开" 和 "流没传完就断开"
        response_obj = flow.response
        response_timestamp_end = getattr(response_obj, "timestamp_end", None) if response_obj else None
        response_raw_content_len = (
            len(response_obj.raw_content)
            if response_obj and response_obj.raw_content
            else 0
        )
        streamed_chunks_list = flow.metadata.get("streamed_response_chunks", [])
        streamed_chunks_count = len(streamed_chunks_list)
        streamed_total_bytes = sum(len(c) for c in streamed_chunks_list) if streamed_chunks_list else 0
        stream_has_terminator = False
        if streamed_chunks_list:
            last_chunks_text = b"".join(streamed_chunks_list[-3:]).decode("utf-8", errors="replace")
            stream_has_terminator = (
                "message_stop" in last_chunks_text
                or "[DONE]" in last_chunks_text
                or "response.completed" in last_chunks_text
            )

        logger.warning(
            f"[ERROR_DIAG] status={default_status}, error={exception}, {stream_context}, "
            f"connection_timeline={connection_timeline}"
        )
        logger.warning(
            f"[ERROR_FLOW_STATE] call_id={call_id}, "
            f"response_exists={response_obj is not None}, "
            f"response_timestamp_end={response_timestamp_end}, "
            f"response_raw_content_len={response_raw_content_len}, "
            f"streamed_chunks_count={streamed_chunks_count}, "
            f"streamed_total_bytes={streamed_total_bytes}, "
            f"stream_has_terminator={stream_has_terminator}, "
            f"flow_error_timestamp={getattr(flow.error, 'timestamp', None)}, "
            f"flow_timestamp_created={flow.timestamp_created}"
        )

        # 已进入 error() 说明网络层发生异常；未完成业务使用异常类型对应的默认状态，
        # 业务完成标记仍可将业务状态判定为 success，网络传输状态保持异常状态。

        # 兜底保存：客户端断开但上游已正常响应时，优先使用累积的流式数据，
        # Codex CLI OAuth 没有流式分片时，使用 Rust 出站已写入 flow.response 的完整响应。
        buffered_response = (
            getattr(flow.response, "raw_content", None) if flow.response else None
        )
        has_buffered_codex_response = bool(
            flow.metadata.get("codex_cli_oauth") and buffered_response
        )
        has_response_body = has_stream_chunks or has_buffered_codex_response
        if (
            captured_req
            and resp_status is not None
            and 200 <= resp_status < 300
            and has_response_body
        ):
            from src.tokenizer import (
                calculate_tokens,
                extract_cache_miss_tokens,
                extract_cached_hit_tokens,
            )

            if has_stream_chunks:
                streamed_chunks = flow.metadata.get("streamed_response_chunks", [])
                response_body = "".join(
                    c.decode("utf-8", errors="replace")
                    if isinstance(c, bytes)
                    else str(c)
                    for c in streamed_chunks
                )
            else:
                response_body = (
                    buffered_response.decode("utf-8", errors="replace")
                    if isinstance(buffered_response, bytes)
                    else str(buffered_response)
                )
            duration_ms = int((time.time() - captured_req.start_time) * 1000)
            if (
                flow.metadata.get("codex_response_protocol") == "responses"
                and response_timestamp_end is not None
            ):
                duration_ms = int(
                    (response_timestamp_end - captured_req.start_time) * 1000
                )
            response_headers = dict(flow.response.headers) if flow.response else {}
            stream_type = "non_stream"
            first_token_ms = None

            model = original_model or "unknown"
            try:
                if captured_req.body:
                    req_data = json.loads(captured_req.body)
                    model = req_data.get("model", model)
                    if req_data.get("stream"):
                        stream_type = "stream"
            except Exception:
                pass

            first_token_ms = self._resolve_first_token_ms(
                flow,
                captured_req,
                stream_type,
                use_headers_fallback=False,
            )

            if flow.metadata.get("codex_endpoint_kind") == "search":
                tokens_input, tokens_output, token_source = None, None, None
            elif flow.metadata.get("codex_response_protocol") == "responses":
                tokens_input = responses_cache_tokens_parser.get_input_tokens(
                    response_body
                )
                tokens_output = responses_cache_tokens_parser.get_output_tokens(
                    response_body
                )
                token_source = (
                    "api"
                    if tokens_input is not None or tokens_output is not None
                    else None
                )
            else:
                tokens_input, tokens_output, token_source = calculate_tokens(
                    model=model,
                    request_body=captured_req.body,
                    response_body=response_body,
                    prefer_claude_code_usage=bool(
                        flow.metadata.get("claude_code_feature_request")
                    ),
                )

            if flow.metadata.get("codex_cli_oauth"):
                if flow.metadata.get("codex_response_protocol") == "responses":
                    cached_hit_tokens, cache_miss_tokens = (
                        responses_cache_tokens_parser.get_cache_tokens(response_body)
                    )
                elif flow.metadata.get("codex_response_protocol") == "chat_completions":
                    cached_hit_tokens, cache_miss_tokens = (
                        chat_completion_cache_tokens_parser.get_cache_tokens(
                            response_body
                        )
                    )
                else:
                    cached_hit_tokens, cache_miss_tokens = None, None
            else:
                prefer_claude_code_usage = bool(
                    flow.metadata.get("claude_code_feature_request")
                )
                cached_hit_tokens = extract_cached_hit_tokens(
                    response_body,
                    prefer_claude_code_usage=prefer_claude_code_usage,
                )
                cache_miss_tokens = extract_cache_miss_tokens(
                    response_body,
                    prefer_claude_code_usage=prefer_claude_code_usage,
                )

            converter_usage = getattr(stream_converter, "_usage", None)
            if isinstance(converter_usage, dict):
                tokens_input = converter_usage.get("input_tokens")
                tokens_output = converter_usage.get("output_tokens")
                input_details = converter_usage.get("input_tokens_details")
                if isinstance(input_details, dict):
                    cached_hit_tokens = input_details.get("cached_tokens")
                if isinstance(tokens_input, int) and isinstance(cached_hit_tokens, int):
                    cache_miss_tokens = max(tokens_input - cached_hit_tokens, 0)
                token_source = "api"

            if flow.metadata.get("codex_response_protocol") == "responses":
                tokens_per_second = (
                    responses_cache_tokens_parser.get_tokens_per_second(
                        response_body,
                        duration_ms,
                        first_token_ms,
                    )
                )
            else:
                tokens_per_second = (
                    round(tokens_output / (duration_ms / 1000), 2)
                    if tokens_output and tokens_output > 0 and duration_ms > 0
                    else None
                )

            metrics_message = (
                f"call_id={call_id}, input={tokens_input}, output={tokens_output}, "
                f"cached={cached_hit_tokens}, miss={cache_miss_tokens}, "
                f"speed={tokens_per_second}"
            )
            outbound_diagnostics = flow.metadata.get("stream_relay_diagnostics") or flow.metadata.get("codex_outbound_diagnostics")
            if isinstance(outbound_diagnostics, dict):
                outbound_diagnostics = dict(outbound_diagnostics)
                outbound_diagnostics["duration_ms"] = duration_ms
                outbound_diagnostics["first_token_ms"] = first_token_ms
                outbound_diagnostics["recorded_usage"] = {
                    "tokens_input": tokens_input,
                    "tokens_output": tokens_output,
                    "cached_hit_tokens": cached_hit_tokens,
                    "cache_miss_tokens": cache_miss_tokens,
                    "token_source": token_source,
                }

            # 业务层收尾判定：完成标记优先，未完成时使用网络异常对应的默认状态。
            business_status, business_error = self._judge_business(
                flow,
                response_body,
                stream_type,
                default_status=default_status,
            )
            logger.warning(
                f"[ERROR_SAVE] call_status={business_status}, "
                f"business_status={business_status}, transport_status={transport_status}, "
                f"error={exception}, {metrics_message}"
            )
            call_save_payload = {
                "call_id": captured_req.call_id,
                "timestamp": captured_req.timestamp,
                "url": captured_req.url,
                "method": captured_req.method,
                "request_headers": captured_req.headers,
                "request_body": captured_req.body or "",
                "response_headers": response_headers,
                "response_body": response_body,
                "final_responses_body": None,
                "call_status": business_status,
                "transport_status": transport_status,
                "transport_error": str(exception),
                "business_status": business_status,
                "business_error": business_error,
                "duration_ms": duration_ms,
                "tokens_input": tokens_input,
                "tokens_output": tokens_output,
                "cached_hit_tokens": cached_hit_tokens,
                "cache_miss_tokens": cache_miss_tokens,
                "tokens_per_second": tokens_per_second,
                "upstream_request_size_mb": (
                    flow.metadata.get("multi_upstream_request_size_mb")
                    if flow.metadata.get("multi_upstream_request_size_mb") is not None
                    else captured_req.upstream_request_size_mb
                ),
                "token_source": token_source,
                "stream_type": stream_type,
                "first_token_ms": first_token_ms,
                "original_model": captured_req.original_model,
                "overridden_model": captured_req.overridden_model,
                "is_internal_relay": int(bool(flow.metadata.get("is_internal_relay"))),
                "user_id": flow.metadata.get("user_id"),
                "api_key_id": flow.metadata.get("api_key_id"),
                "previous_response_id": flow.metadata.get("previous_response_id"),
                "full_context": None,
                "outbound_diagnostics": outbound_diagnostics,
            }
            if stream_type == "stream" and flow.metadata.get("stream_call_started"):
                call_save_payload["_call_save_operation"] = "finalize"
                call_save_payload["last_activity_at"] = datetime.now().isoformat()
            self._enqueue_call_save(call_save_payload)
        # 异常时没有可用于业务完成判断的响应体，统一按网络异常状态兜底保存。
        elif captured_req:
            duration_ms = int((time.time() - captured_req.start_time) * 1000)
            stream_type = "non_stream"
            try:
                request_data = json.loads(captured_req.body)
                if isinstance(request_data, dict) and request_data.get("stream"):
                    stream_type = "stream"
            except Exception:
                pass

            outbound_diagnostics = flow.metadata.get("stream_relay_diagnostics") or flow.metadata.get("codex_outbound_diagnostics")
            if isinstance(outbound_diagnostics, dict):
                outbound_diagnostics = dict(outbound_diagnostics)
                outbound_diagnostics["duration_ms"] = duration_ms
                outbound_diagnostics["first_token_ms"] = None

            call_save_payload = {
                "call_id": captured_req.call_id,
                "timestamp": captured_req.timestamp,
                "url": captured_req.url,
                "method": captured_req.method,
                "request_headers": captured_req.headers,
                "request_body": captured_req.body or "",
                "response_headers": dict(flow.response.headers) if flow.response else {},
                "response_body": "",
                "final_responses_body": None,
                # 异常时没有可用于业务完成判断的响应体，客户端断开使用 cancelled，其他网络异常使用 failed。
                "call_status": default_status,
                "transport_status": transport_status,
                "transport_error": str(exception),
                "business_status": default_status,
                "business_error": "no_response",
                "duration_ms": duration_ms,
                "tokens_input": None,
                "tokens_output": None,
                "cached_hit_tokens": None,
                "cache_miss_tokens": None,
                "tokens_per_second": None,
                "upstream_request_size_mb": (
                    flow.metadata.get("multi_upstream_request_size_mb")
                    if flow.metadata.get("multi_upstream_request_size_mb") is not None
                    else captured_req.upstream_request_size_mb
                ),
                "token_source": None,
                "stream_type": stream_type,
                "first_token_ms": None,
                "original_model": captured_req.original_model,
                "overridden_model": captured_req.overridden_model,
                "is_internal_relay": int(bool(flow.metadata.get("is_internal_relay"))),
                "user_id": flow.metadata.get("user_id"),
                "api_key_id": flow.metadata.get("api_key_id"),
                "previous_response_id": flow.metadata.get("previous_response_id"),
                "full_context": None,
                "outbound_diagnostics": outbound_diagnostics,
            }
            if stream_type == "stream" and flow.metadata.get("stream_call_started"):
                call_save_payload["_call_save_operation"] = "finalize"
                call_save_payload["last_activity_at"] = datetime.now().isoformat()
            self._enqueue_call_save(call_save_payload)

        if not is_multi:
            return
        upstream_id = flow.metadata.get("multi_upstream_id")
        if upstream_id is None:
            return
        logger.warning(f"Multi-upstream native request failed for upstream {upstream_id}: {exception}")
        if not flow.metadata.get("multi_upstream_stream_relay"):
            self._record_upstream_failure(upstream_id)

    def _update_native_multi_upstream_health(self, flow, status_code: int):
        """根据原生转发结果更新多上游健康状态。"""
        if not flow.metadata.get("multi_upstream_native"):
            return
        if flow.metadata.get("multi_upstream_stream_relay"):
            selected_id = flow.metadata.get("multi_upstream_id")
            if selected_id is not None:
                failure_recorded = flow.metadata.get("multi_upstream_failure_recorded")
                if 200 <= status_code < 300 and not failure_recorded:
                    self._record_upstream_success(selected_id)
                elif status_code < 200 or status_code >= 300:
                    if not failure_recorded:
                        self._record_upstream_failure(selected_id)
                elif failure_recorded:
                    logger.warning(
                        "Stream relay returned %s after recording upstream failures; keeping health state",
                        status_code,
                    )
            return
        upstream_id = flow.metadata.get("multi_upstream_id")
        if upstream_id is None:
            return
        if 200 <= status_code < 300:
            self._record_upstream_success(upstream_id)
        else:
            logger.warning(f"Multi-upstream native upstream {upstream_id} returned {status_code}")
            self._record_upstream_failure(upstream_id)

    @staticmethod
    def _capture_stream_relay_selection(flow) -> None:
        """读取中继选择结果，并移除仅供代理内部使用的响应头。"""
        if not flow.metadata.get("multi_upstream_stream_relay") or not flow.response:
            return

        flow.metadata["multi_upstream_request_size_mb"] = None
        headers = flow.response.headers
        flow.metadata["multi_upstream_failure_recorded"] = bool(
            headers.get(FAILURE_RECORDED_HEADER)
        )
        selected_upstream_id = headers.pop(SELECTED_UPSTREAM_HEADER, None)
        selected_url = headers.pop(SELECTED_URL_HEADER, None)
        selected_forward_model = headers.pop(SELECTED_FORWARD_MODEL_HEADER, None)
        selected_request_size = headers.pop(SELECTED_REQUEST_SIZE_HEADER, None)
        headers.pop(FAILURE_RECORDED_HEADER, None)
        if selected_request_size:
            try:
                selected_request_size_bytes = int(selected_request_size)
                if selected_request_size_bytes >= 0:
                    flow.metadata["multi_upstream_request_size_mb"] = (
                        selected_request_size_bytes / 1_000_000
                    )
            except (TypeError, ValueError):
                logger.warning("Invalid selected stream upstream request size: %r", selected_request_size)
        if selected_upstream_id:
            try:
                flow.metadata["multi_upstream_id"] = int(selected_upstream_id)
            except (TypeError, ValueError):
                logger.warning("Invalid selected stream upstream id: %r", selected_upstream_id)
        if selected_url:
            flow.metadata["multi_upstream_selected_url"] = selected_url
        if selected_forward_model:
            flow.metadata["multi_upstream_selected_forward_model"] = selected_forward_model
            flow.metadata["overridden_model"] = selected_forward_model

    def done(self):
        """mitmproxy addon 退出时释放资源。"""
        for handle in self._codex_ws_idle_timers.values():
            handle.cancel()
        self._codex_ws_idle_timers.clear()
        capacity_retry_timers = getattr(self, "_codex_ws_capacity_retry_timers", {})
        for handle in capacity_retry_timers.values():
            handle.cancel()
        capacity_retry_timers.clear()

        stream_processes = list(self._codex_http_stream_processes)
        self._codex_http_stream_processes.clear()
        for process in stream_processes:
            try:
                asyncio.get_running_loop().create_task(stop_codex_http_stream(process))
            except RuntimeError:
                asyncio.run(stop_codex_http_stream(process))

        with self._pending_requests_lock:
            pending_requests = list(self._pending_requests.values())
            self._pending_requests.clear()

        if self._storage is not None:
            shutdown_at = datetime.now().isoformat()
            for captured_req in pending_requests:
                if not self._is_stream_request(captured_req.body):
                    continue
                try:
                    duration_ms = int((time.time() - captured_req.start_time) * 1000)
                    self._storage.finalize_in_progress_call(
                        call_id=captured_req.call_id,
                        duration_ms=duration_ms,
                        last_activity_at=shutdown_at,
                        call_status="failed",
                        transport_status="failed",
                        transport_error="Service shutdown before call completion.",
                        business_status="failed",
                        business_error="service_shutdown_before_completion",
                    )
                except Exception:
                    logger.exception(
                        "Failed to finalize pending stream call during shutdown: call_id=%s",
                        captured_req.call_id,
                    )

        websocket_flows = list(self._codex_ws_flows.values())
        self._codex_ws_flows.clear()
        for flow in websocket_flows:
            websocket_calls = flow.metadata.get("codex_ws_calls", [])
            try:
                self._record_codex_websocket_transport_failures(
                    flow,
                    websocket_calls,
                    "failed",
                    "Service shutdown before call completion.",
                    business_default_status="failed",
                    save_synchronously=True,
                )
            except Exception:
                remaining_call_id = (
                    websocket_calls[0].get("call_id") if websocket_calls else None
                )
                logger.exception(
                    "Failed to finalize WebSocket calls during shutdown: flow_id=%s call_id=%s",
                    flow.id,
                    remaining_call_id,
                )
            finally:
                flow.metadata.pop("codex_ws_calls", None)
                flow.metadata["codex_ws_end_recorded"] = True
                try:
                    self._stop_codex_ws_outbound_process(flow)
                except Exception:
                    logger.exception(
                        "Failed to stop WebSocket outbound process during shutdown: flow_id=%s",
                        flow.id,
                    )
        # 给落库队列一个短暂排空窗口，避免最后几条记录丢失。
        deadline = time.time() + 2.0
        while (
            (self._save_queue.unfinished_tasks > 0
             or self._prompt_cache_affinity_sync_queue.unfinished_tasks > 0)
            and time.time() < deadline
        ):
            time.sleep(0.05)

        if self._http_client is not None:
            try:
                self._http_client.close()
            except Exception:
                pass

        if self._stream_relay is not None:
            try:
                loop = asyncio.get_running_loop()
            except RuntimeError:
                asyncio.run(self._stream_relay.stop())
            else:
                loop.create_task(self._stream_relay.stop())

        if self._external_storage is None and self._storage is not None:
            try:
                self._storage.close()
            except Exception:
                pass


# mitmdump加载时需要的addons变量
addons = [LLMRouterAddon()]




def create_addon(config, storage=None, codex_bridge_url=None, codex_bridge_token=None, asr_service=None) -> LLMRouterAddon:
    """创建addon实例（供start.py调用）"""
    return LLMRouterAddon(config, storage, codex_bridge_url, codex_bridge_token, asr_service)
