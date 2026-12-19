"""
代理转发测试
"""
import asyncio
import inspect
import json
import logging
import pytest
import sys
import threading
import time
import types
from types import SimpleNamespace


mitmproxy_stub = types.ModuleType("mitmproxy")
http_stub = types.ModuleType("mitmproxy.http")
addonmanager_stub = types.ModuleType("mitmproxy.addonmanager")
http_stub.HTTPFlow = type("HTTPFlow", (), {})


class ResponseStub:
    @staticmethod
    def make(status, content=b"", headers=None):
        return {"status": status, "content": content, "headers": headers or {}}


http_stub.Response = ResponseStub
addonmanager_stub.Loader = type("Loader", (), {})
mitmproxy_stub.http = http_stub
mitmproxy_stub.addonmanager = addonmanager_stub
sys.modules.setdefault("mitmproxy", mitmproxy_stub)
sys.modules.setdefault("mitmproxy.http", http_stub)
sys.modules.setdefault("mitmproxy.addonmanager", addonmanager_stub)

from src.proxy import LLMRouterAddon
import src.proxy as proxy_module
from src.capture import CapturedRequest, DataCapturer


def _make_addon_for_route_tests():
    class DummyKimiAuth:
        @staticmethod
        def is_kimi_cli_auth(config):
            return (config.get("auth_mode") or "api_key") == "kimi_cli_oauth"

        @staticmethod
        def resolve_access_token(*, auth_mode, api_key, oauth_key, oauth_host, oauth_home=None):
            if auth_mode == "kimi_cli_oauth":
                return "oauth-token"
            return api_key or ""

        @staticmethod
        def build_full_headers(*, host, access_token):
            return [
                ("Host", host),
                ("Accept-Encoding", "gzip, deflate"),
                ("Connection", "keep-alive"),
                ("Accept", "application/json"),
                ("Content-Type", "application/json"),
                ("Authorization", f"Bearer {access_token}"),
            ]

    class DummyStorage:
        def increment_upstream_failures(self, _upstream_id):
            return None

        def reset_upstream_health(self, _upstream_id):
            return None

    class DummyCodexCliAuth:
        @staticmethod
        def is_codex_cli_oauth(config):
            return (config.get("auth_mode") or "api_key") == "codex_cli_oauth"

        def inspect_local_token(self, *, refresh_if_needed=False, oauth_home=None):
            return {"available": False, "reason": "test"}

    addon = LLMRouterAddon.__new__(LLMRouterAddon)
    addon._capturer = DataCapturer()
    addon._pending_requests = {}
    addon._pending_requests_lock = threading.Lock()
    addon._kimi_cli_auth = DummyKimiAuth()
    addon._codex_cli_auth = DummyCodexCliAuth()
    addon._storage = DummyStorage()
    addon._external_storage = DummyStorage()
    addon._upstream_health_lock = threading.RLock()
    addon._model_cache = {}
    return addon


def _make_captured_request(flow):
    return CapturedRequest(
        timestamp="2026-05-06T00:00:00",
        url=flow.request.url,
        method=flow.request.method,
        headers=dict(flow.request.headers),
        body=flow.request.content.decode("utf-8"),
        start_time=1.0,
    )


def _make_flow(headers=None):
    class DummyRequest:
        def __init__(self):
            self.url = "http://router.test/v1/messages?beta=true"
            self.method = "POST"
            self.headers = {
                "Host": "router.test",
                "Authorization": "Bearer router-key",
                "Content-Type": "application/json",
            }
            if headers:
                self.headers.update(headers)
            self.query = {"beta": "true"}
            self.content = b'{"model": "claude-opus", "stream": true}'
            self.scheme = "http"

    class DummyFlow:
        def __init__(self):
            self.request = DummyRequest()
            self.metadata = {}

    return DummyFlow()


def test_request_hook_is_async_without_concurrent_decorator():
    assert inspect.iscoroutinefunction(LLMRouterAddon.request)


def test_read_response_body_records_first_body_time():
    class FakeResponse:
        def __init__(self):
            self.chunks = [b"first", b"second", b""]

        def read(self, chunk_size):
            return self.chunks.pop(0)

    body, first_body_time = LLMRouterAddon._read_response_body_with_timing(FakeResponse())

    assert body == b"firstsecond"
    assert first_body_time is not None


def test_stream_request_detection():
    assert LLMRouterAddon._is_stream_request('{"stream": true}')
    assert not LLMRouterAddon._is_stream_request('{"stream": false}')
    assert not LLMRouterAddon._is_stream_request("not json")


def test_build_models_response_uses_sorted_routable_model_keys():
    addon = LLMRouterAddon.__new__(LLMRouterAddon)
    addon._model_cache = {
        "z-model": {"target_base_url": "https://z.example.com"},
        "a-model": {"target_base_url": "https://a.example.com"},
    }

    response = addon._build_models_response()

    assert response["object"] == "list"
    assert [model["id"] for model in response["data"]] == ["a-model", "z-model"]
    assert response["data"][0] == {
        "id": "a-model",
        "object": "model",
        "created": 0,
        "owned_by": "llm-router",
        "permission": [],
        "root": "a-model",
        "parent": None,
    }


@pytest.mark.parametrize("path", ["/v1/models", "/models"])
def test_request_models_returns_openai_compatible_list_without_forwarding(path):
    addon = LLMRouterAddon.__new__(LLMRouterAddon)
    addon._model_cache = {"router-model": {}}

    def unexpected_api_key_verification(_api_key):
        raise AssertionError("public models requests should not verify an API key")

    addon._verify_api_key_cached = unexpected_api_key_verification
    flow = _make_flow()
    flow.request.url = f"http://router.test{path}?available=true"
    flow.request.path = f"{path}?available=true"
    flow.request.method = "GET"
    flow.request.headers.pop("Authorization")
    flow.request.content = b""

    asyncio.run(addon.request(flow))

    assert flow.response["status"] == 200
    assert json.loads(flow.response["content"].decode("utf-8")) == {
        "object": "list",
        "data": [
            {
                "id": "router-model",
                "object": "model",
                "created": 0,
                "owned_by": "llm-router",
                "permission": [],
                "root": "router-model",
                "parent": None,
            }
        ],
    }
    assert flow.metadata["local_response"] is True


@pytest.mark.parametrize(
    ("status", "body"),
    [(200, b'{"models":[]}'), (304, b""), (401, b'{"error":"unauthorized"}')],
)
@pytest.mark.parametrize(
    "query",
    ["client_version=0.123.4&trace=a%2Bb&client_version=other", "trace=first&client_version="],
)
@pytest.mark.parametrize("path", ["/v1/models", "/models"])
def test_codex_models_request_forwards_to_fixed_upstream(status, body, query, path):
    addon = LLMRouterAddon.__new__(LLMRouterAddon)
    addon._model_cache = {"router-model": {"target_base_url": "https://other.example"}}
    checked_keys = []

    def verify_api_key(api_key):
        checked_keys.append(api_key)
        return {"user_id": 42, "id": 7}

    addon._verify_api_key_cached = verify_api_key
    flow = _make_flow({
        "Authorization": "Bearer chatgpt-access-token",
        "chatgpt-account-id": "chatgpt-account",
        "If-None-Match": '"catalog-etag"',
    })
    flow.request.url = f"https://router.test/router-key{path}?{query}"
    flow.request.path = f"{path}?{query}"
    flow.request.method = "GET"
    flow.request.content = b""
    flow.response = None

    asyncio.run(addon.request(flow))

    assert checked_keys == ["router-key"]
    assert flow.request.url == f"https://chatgpt.com/backend-api/codex/models?{query}"
    assert flow.request.method == "GET"
    assert flow.request.scheme == "https"
    assert flow.request.headers["Host"] == "chatgpt.com"
    assert flow.request.headers["Authorization"] == "Bearer chatgpt-access-token"
    assert flow.request.headers["chatgpt-account-id"] == "chatgpt-account"
    assert flow.request.headers["If-None-Match"] == '"catalog-etag"'
    assert flow.metadata["user_id"] == 42
    assert flow.metadata["api_key_id"] == 7
    assert flow.response is None

    upstream_response = SimpleNamespace(
        status_code=status, content=body, headers={"ETag": '"catalog-etag"'}
    )
    flow.response = upstream_response
    addon.responseheaders(flow)
    addon.response(flow)
    assert flow.response is upstream_response
    assert flow.response.status_code == status
    assert flow.response.content == body
    assert flow.response.headers == {"ETag": '"catalog-etag"'}


@pytest.mark.parametrize(
    "prefix,query",
    [
        ("", "client_version=0.123.4"),
        ("/router-key", "available=true"),
        ("/router-key", "not_client_version=0.123.4"),
    ],
)
@pytest.mark.parametrize("path", ["/v1/models", "/models"])
def test_other_models_requests_keep_local_response(prefix, query, path):
    addon = LLMRouterAddon.__new__(LLMRouterAddon)
    addon._model_cache = {"router-model": {}}
    addon._verify_api_key_cached = lambda _key: {"user_id": 42, "id": 7}
    flow = _make_flow()
    flow.request.url = f"https://router.test{prefix}{path}?{query}"
    flow.request.path = path
    flow.request.method = "GET"
    flow.request.content = b""

    asyncio.run(addon.request(flow))

    assert flow.response["status"] == 200
    assert json.loads(flow.response["content"])["data"][0]["id"] == "router-model"
    assert flow.metadata["local_response"] is True


@pytest.mark.parametrize("path", ["/v1/models", "/models"])
def test_codex_models_request_rejects_invalid_url_key(path):
    addon = LLMRouterAddon.__new__(LLMRouterAddon)
    addon._verify_api_key_cached = lambda _key: None
    flow = _make_flow()
    flow.request.url = f"https://router.test/invalid-key{path}?client_version=0.123.4"
    flow.request.path = f"{path}?client_version=0.123.4"
    flow.request.method = "GET"
    flow.request.content = b""

    asyncio.run(addon.request(flow))

    assert flow.response["status"] == 403
    assert flow.metadata["local_response"] is True


def test_apply_multi_upstream_route_rewrites_flow_for_native_proxy():
    addon = _make_addon_for_route_tests()
    flow = _make_flow()
    captured_req = _make_captured_request(flow)

    addon._apply_multi_upstream_route(
        flow,
        {
            "upstream_id": 7,
            "target_base_url": "https://api.example.com/anthropic/",
            "api_key": "sk-upstream",
            "forward_model": "deepseek-v4-pro",
            "sort_order": 0,
        },
        captured_req,
        "claude-opus",
        "/v1/messages",
    )

    assert flow.request.url == "https://api.example.com/anthropic/v1/messages?beta=true"
    assert flow.request.headers["Host"] == "api.example.com"
    assert flow.request.headers["Authorization"] == "Bearer sk-upstream"
    assert b"deepseek-v4-pro" in flow.request.content
    assert captured_req.overridden_model == "deepseek-v4-pro"
    assert flow.metadata["multi_upstream_id"] == 7


def test_apply_multi_upstream_route_preserves_incoming_claude_code_headers():
    addon = _make_addon_for_route_tests()
    flow = _make_flow({
        "User-Agent": "claude-cli/2.2.0 (external, cli)",
        "X-Claude-Code-Session-Id": "client-session",
        "X-Stainless-Package-Version": "0.92.0",
        "X-Stainless-Runtime-Version": "v24.9.0",
        "anthropic-beta": "claude-code-20250219,new-client-beta-2026-05-01",
    })
    captured_req = _make_captured_request(flow)

    addon._apply_multi_upstream_route(
        flow,
        {
            "upstream_id": 7,
            "target_base_url": "https://api.example.com/anthropic/",
            "api_key": "sk-upstream",
            "use_claude_features": True,
            "sort_order": 0,
        },
        captured_req,
        "claude-opus",
        "/v1/messages",
    )

    assert flow.request.headers["Authorization"] == "Bearer sk-upstream"
    assert flow.request.headers["User-Agent"] == "claude-cli/2.2.0 (external, cli)"
    assert flow.request.headers["X-Claude-Code-Session-Id"] == "client-session"
    assert flow.request.headers["X-Stainless-Package-Version"] == "0.92.0"
    assert flow.request.headers["X-Stainless-Runtime-Version"] == "v24.9.0"
    assert flow.request.headers["anthropic-beta"] == "claude-code-20250219,new-client-beta-2026-05-01"


def test_apply_multi_upstream_route_injects_claude_headers_for_plain_client():
    addon = _make_addon_for_route_tests()
    flow = _make_flow({"User-Agent": "curl/8.7.1"})
    captured_req = _make_captured_request(flow)

    addon._apply_multi_upstream_route(
        flow,
        {
            "upstream_id": 7,
            "target_base_url": "https://api.example.com/anthropic/",
            "api_key": "sk-upstream",
            "use_claude_features": True,
            "sort_order": 0,
        },
        captured_req,
        "claude-opus",
        "/v1/messages",
    )

    assert flow.request.headers["User-Agent"] == "claude-cli/2.1.270 (external, cli)"
    assert flow.request.headers["X-Stainless-Package-Version"] == "0.112.1"
    assert flow.request.headers["X-Stainless-Runtime-Version"] == "v26.3.0"
    assert flow.request.headers["anthropic-beta"] == (
        "claude-code-20250219,context-1m-2025-08-07,interleaved-thinking-2025-05-14,"
        "redact-thinking-2026-02-12,thinking-token-count-2026-05-13,context-management-2025-06-27,"
        "prompt-caching-scope-2026-01-05,mid-conversation-system-2026-04-07,"
        "advisor-tool-2026-03-01,effort-2025-11-24"
    )
    assert flow.request.headers["X-Claude-Code-Session-Id"]


def test_apply_multi_upstream_route_uses_kimi_headers_when_route_is_kimi_oauth():
    addon = _make_addon_for_route_tests()
    flow = _make_flow({"User-Agent": "curl/8.7.1"})
    captured_req = _make_captured_request(flow)

    addon._apply_multi_upstream_route(
        flow,
        {
            "upstream_id": 9,
            "target_base_url": "https://custom-kimi.example/coding/v1",
            "auth_mode": "kimi_cli_oauth",
            "oauth_key": "oauth/kimi-code",
            "oauth_host": "https://auth.kimi.com",
            "api_key": "sk-should-not-be-used",
            "forward_model": "kimi-k2",
            "sort_order": 0,
        },
        captured_req,
        "claude-opus",
        "/v1/chat/completions",
    )

    assert flow.request.url == "https://custom-kimi.example/coding/v1/chat/completions?beta=true"
    assert list(flow.request.headers.keys()) == [
        "Host",
        "Accept-Encoding",
        "Connection",
        "Accept",
        "Content-Type",
        "Authorization",
    ]
    assert flow.request.headers["Authorization"] == "Bearer oauth-token"
    assert b'"model": "kimi-k2"' in flow.request.content
    assert captured_req.overridden_model == "kimi-k2"
    assert flow.metadata["multi_upstream_id"] == 9


def test_apply_single_upstream_kimi_cli_route_sets_flow_and_pending_request():
    addon = _make_addon_for_route_tests()
    flow = _make_flow()
    captured_req = _make_captured_request(flow)

    addon._apply_single_upstream_kimi_cli_route(
        flow,
        {
            "target_base_url": "https://custom-kimi.example/coding/v1",
            "auth_mode": "kimi_cli_oauth",
            "oauth_key": "oauth/kimi-code",
            "oauth_host": "https://auth.kimi.com",
            "api_key": "",
            "forward_model": "kimi-k2",
        },
        captured_req,
        "claude-opus",
        "/v1/chat/completions",
    )

    assert flow.request.url == "https://custom-kimi.example/coding/v1/chat/completions?beta=true"
    assert list(flow.request.headers.keys()) == [
        "Host",
        "Accept-Encoding",
        "Connection",
        "Accept",
        "Content-Type",
        "Authorization",
    ]
    assert flow.request.headers["Authorization"] == "Bearer oauth-token"
    assert b'"model": "kimi-k2"' in flow.request.content
    assert captured_req.overridden_model == "kimi-k2"
    assert "call_id" in flow.metadata
    assert id(flow) in addon._pending_requests


def test_codex_cli_oauth_preserves_chat_and_responses_paths(monkeypatch):
    addon = _make_addon_for_route_tests()
    addon._resolve_target_base_url = lambda _mapping: "http://upstream.example/v1"

    class DummyCodexAuth:
        @staticmethod
        def resolve_snapshot(*, refresh_if_needed, oauth_home=None):
            return SimpleNamespace(
                access_token="oauth-token",
                account_id="account-1",
                is_fedramp_account=False,
            )

        @staticmethod
        def get_or_create_session_thread(*, account_id, prompt_cache_key):
            return "session-1", "thread-1"

        @staticmethod
        def build_client_metadata(
            *,
            session_id,
            thread_id,
            incoming_client_metadata=None,
            fallback_turn_id=None,
        ):
            metadata = dict(incoming_client_metadata or {})
            metadata.update(
                {
                    "session_id": session_id,
                    "thread_id": thread_id,
                    "x-codex-installation-id": "installation-1",
                    "x-codex-window-id": session_id,
                    "turn_id": fallback_turn_id or "turn-1",
                }
            )
            return metadata

        @staticmethod
        def build_full_headers(**kwargs):
            return [
                ("Host", kwargs["host"]),
                ("Accept", "text/event-stream" if kwargs["stream"] else "application/json"),
                ("Content-Type", "application/json"),
                ("Authorization", f"Bearer {kwargs['access_token']}"),
            ]

    addon._codex_cli_auth = DummyCodexAuth()
    sent = []

    def fake_send(**kwargs):
        sent.append(kwargs)
        if "/chat/completions" in kwargs["url"]:
            raise AssertionError("codex-cli oauth must send both public protocols to /responses")
        if len(sent) == 1:
            return (
                200,
                [("Content-Type", "text/event-stream")],
                b'data: {"type":"response.completed","response":{"id":"resp_1","model":"gpt-5.4","status":"completed","output":[{"type":"message","content":[{"type":"output_text","text":"ok"}]}]}}}\n\n',
                1250,
            )
        return 200, [("Content-Type", "application/json")], b'{"id":"resp_2","output":[]}', 1500

    monkeypatch.setattr(proxy_module, "send_via_codex_outbound", fake_send)

    def run(path, body):
        flow = _make_flow()
        flow.request.url = f"http://router.test{path}"
        flow.request.content = json.dumps(body).encode("utf-8")
        captured = _make_captured_request(flow)
        addon._forward_codex_cli_oauth(
            flow,
            {"auth_mode": "codex_cli_oauth", "forward_model": "gpt-5.4"},
            captured,
            "router-model",
            path,
        )
        return flow, captured

    chat_flow, chat_captured = run(
        "/v1/chat/completions",
        {"model": "router-model", "stream": True, "messages": [{"role": "user", "content": "hi"}]},
    )
    responses_flow, responses_captured = run(
        "/v1/responses",
        {"model": "router-model", "stream": True, "input": [{"role": "user", "content": "hi"}]},
    )

    assert sent[0]["url"] == "http://upstream.example/v1/responses"
    chat_body = json.loads(sent[0]["body"])
    assert "input" in chat_body and "messages" not in chat_body
    assert sent[1]["url"] == "http://upstream.example/v1/responses"
    responses_body = json.loads(sent[1]["body"])
    assert "input" in responses_body and "messages" not in responses_body
    for body in (chat_body, responses_body):
        assert body["client_metadata"]["session_id"] == "session-1"
        assert body["client_metadata"]["thread_id"] == "thread-1"
        assert body["client_metadata"]["x-codex-installation-id"] == "installation-1"
        assert body["client_metadata"]["x-codex-window-id"] == "session-1"
        assert body["client_metadata"]["turn_id"]
    assert chat_captured.url == sent[0]["url"]
    assert responses_captured.url == sent[1]["url"]
    assert sent[0]["source"] == "codex_cli_oauth:chat_completions"
    assert sent[1]["source"] == "codex_cli_oauth:responses"
    assert sent[0]["request_id"] == chat_captured.call_id
    assert sent[1]["request_id"] == responses_captured.call_id
    assert chat_flow.metadata["codex_cli_oauth_first_body_at_ms"] == 1250
    assert responses_flow.metadata["codex_cli_oauth_first_body_at_ms"] == 1500
    assert chat_flow.metadata["codex_outbound_diagnostics"]["context"]["protocol"] == "chat_completions"
    assert responses_flow.metadata["codex_outbound_diagnostics"]["context"]["protocol"] == "responses"
    assert chat_flow.metadata["codex_outbound_diagnostics"]["outbound_request_headers"]["Authorization"] == "[redacted]"
    assert chat_flow.metadata["codex_outbound_diagnostics"]["upstream_response_headers"]["Content-Type"] == "text/event-stream"
    assert chat_flow.response["status"] == 200
    assert chat_flow.response["headers"]["Content-Type"] == "text/event-stream"
    assert b'"object":"chat.completion.chunk"' in chat_flow.response["content"]
    assert b"response.completed" not in chat_flow.response["content"]
    assert responses_flow.response["status"] == 200


@pytest.mark.parametrize(
    ("first_body_at_ms", "expected_first_token_ms"),
    [(1250, 250), (None, None)],
)
def test_response_uses_codex_rust_first_body_time_without_fallback(
    first_body_at_ms, expected_first_token_ms
):
    addon = _make_addon_for_route_tests()
    addon._auto_retry_max_attempts = 0
    addon._update_native_multi_upstream_health = lambda *_args: None
    addon._build_full_context_for_save = lambda *_args, **_kwargs: None
    saved_calls = []
    addon._enqueue_call_save = saved_calls.append

    flow = _make_flow()
    flow.response = SimpleNamespace(
        status_code=200,
        content=b'{"id":"resp_1"}',
        headers={"Content-Type": "application/json"},
    )
    captured_req = _make_captured_request(flow)
    captured_req.call_id = "call-1"
    captured_req.start_time = 1.0
    flow.metadata.update(
        {
            "codex_cli_oauth": True,
            "codex_cli_oauth_first_body_at_ms": first_body_at_ms,
            "first_token_time": 9.0,
            "headers_time": 9.0,
            "multi_upstream_stream_relay": True,
        }
    )
    addon._store_pending_request(flow, captured_req)

    addon.response(flow)

    assert saved_calls[0]["first_token_ms"] == expected_first_token_ms
    assert saved_calls[0]["is_internal_relay"] == 0


def test_response_passthrough_uses_normal_first_body_time_and_calculates_speed():
    """验证 Codex 直连 Responses 流式响应使用普通首包时间并计算速度。"""
    addon = _make_addon_for_route_tests()
    addon._auto_retry_max_attempts = 0
    addon._update_native_multi_upstream_health = lambda *_args: None
    addon._build_full_context_for_save = lambda *_args, **_kwargs: None
    saved_calls = []
    addon._enqueue_call_save = saved_calls.append

    flow = _make_flow()
    flow.request.content = json.dumps(
        {"model": "gpt-5.6-luna", "input": "hello", "stream": True}
    ).encode("utf-8")
    flow.response = SimpleNamespace(
        status_code=200,
        content=(
            b'data: {"type":"response.completed","response":{"usage":'
            b'{"input_tokens":100,"output_tokens":20}}}\n\n'
        ),
        headers={"Content-Type": "text/event-stream"},
    )
    captured_req = _make_captured_request(flow)
    captured_req.call_id = "passthrough-call"
    captured_req.start_time = time.time() - 2.5
    flow.metadata.update(
        {
            "codex_passthrough": True,
            "codex_cli_oauth": True,
            "codex_cli_oauth_first_body_at_ms": None,
            "first_token_time": captured_req.start_time + 1.5,
            "headers_time": captured_req.start_time + 1.0,
            "codex_response_protocol": "responses",
        }
    )
    addon._store_pending_request(flow, captured_req)

    addon.response(flow)

    assert saved_calls[0]["first_token_ms"] == 1500
    assert saved_calls[0]["tokens_per_second"] is not None
    assert saved_calls[0]["tokens_per_second"] > 0


def _run_client_disconnect_fallback(
    *, streamed_chunks=None, buffered_response=b"", codex_cli_oauth=True,
    stream_converter=None, response_present=True, model="gpt-5.6-luna",
    multi_upstream_stream_relay=False, is_internal_relay=None,
    codex_passthrough=False, first_body_at_ms=1250,
    first_token_time=None, headers_time=None, start_time=1.0,
):
    """构造客户端断开场景并返回中继调用保存记录。"""
    addon = _make_addon_for_route_tests()
    saved_calls = []
    addon._enqueue_call_save = saved_calls.append

    flow = _make_flow()
    flow.request.content = json.dumps(
        {"model": model, "input": "hello", "stream": True}
    ).encode("utf-8")
    if response_present:
        flow.response = SimpleNamespace(
            status_code=200,
            raw_content=buffered_response,
            headers={"Content-Type": "text/event-stream"},
        )
    else:
        flow.response = None
    flow.error = "Client disconnected."

    captured_req = _make_captured_request(flow)
    captured_req.call_id = "disconnect-call"
    captured_req.original_model = model
    captured_req.overridden_model = model
    captured_req.start_time = start_time
    flow.timestamp_created = captured_req.start_time
    flow.client_conn = SimpleNamespace()
    flow.server_conn = SimpleNamespace()
    flow.metadata.update(
        {
            "call_id": captured_req.call_id,
            "original_model": captured_req.original_model,
            "overridden_model": captured_req.overridden_model,
            "codex_passthrough": codex_passthrough,
            "codex_cli_oauth": codex_cli_oauth,
            "codex_response_protocol": "responses",
            "codex_cli_oauth_first_body_at_ms": first_body_at_ms,
            "first_token_time": first_token_time,
            "headers_time": headers_time,
            "multi_upstream_stream_relay": multi_upstream_stream_relay,
        }
    )
    if is_internal_relay is not None:
        flow.metadata["is_internal_relay"] = is_internal_relay
    if streamed_chunks is not None:
        flow.metadata["streamed_response_chunks"] = streamed_chunks
    if stream_converter is not None:
        flow.metadata["stream_converter"] = stream_converter

    addon._store_pending_request(flow, captured_req)
    addon.error(flow)
    return saved_calls


def test_error_fallback_passthrough_uses_normal_first_body_time_and_calculates_speed():
    """验证 Codex 直连错误保存路径与正常响应使用相同首包时间规则。"""
    response_body = (
        b'data: {"type":"response.completed","response":{"usage":'
        b'{"input_tokens":100,"output_tokens":20}}}\n\n'
    )
    start_time = time.time() - 2.5

    saved_calls = _run_client_disconnect_fallback(
        buffered_response=response_body,
        codex_passthrough=True,
        first_body_at_ms=None,
        start_time=start_time,
        first_token_time=start_time + 1.5,
        headers_time=start_time + 1.0,
    )

    assert len(saved_calls) == 1
    assert saved_calls[0]["call_status"] == "failed"
    assert saved_calls[0]["first_token_ms"] == 1500
    assert saved_calls[0]["tokens_per_second"] is not None
    assert saved_calls[0]["tokens_per_second"] > 0


def test_error_fallback_prefers_streamed_chunks_over_buffered_response():
    streamed_body = (
        b'data: {"type":"response.completed","response":{"usage":'
        b'{"input_tokens":100,"output_tokens":20,'
        b'"input_tokens_details":{"cached_tokens":60}}}}\n\n'
    )
    buffered_body = b'{"usage":{"input_tokens":999,"output_tokens":999}}'

    saved_calls = _run_client_disconnect_fallback(
        streamed_chunks=[streamed_body],
        buffered_response=buffered_body,
    )

    assert len(saved_calls) == 1
    assert saved_calls[0]["response_body"] == streamed_body.decode("utf-8")
    assert saved_calls[0]["tokens_input"] == 100
    assert saved_calls[0]["tokens_output"] == 20
    assert saved_calls[0]["cached_hit_tokens"] == 60
    assert saved_calls[0]["cache_miss_tokens"] == 40


def test_error_fallback_uses_buffered_response_without_streamed_chunks():
    buffered_body = (
        b'{"usage":{"input_tokens":80,"output_tokens":10,'
        b'"input_tokens_details":{"cached_tokens":30}}}'
    )

    saved_calls = _run_client_disconnect_fallback(
        buffered_response=buffered_body,
    )

    assert len(saved_calls) == 1
    assert saved_calls[0]["response_body"] == buffered_body.decode("utf-8")
    assert saved_calls[0]["tokens_input"] == 80
    assert saved_calls[0]["tokens_output"] == 10
    assert saved_calls[0]["cached_hit_tokens"] == 30
    assert saved_calls[0]["cache_miss_tokens"] == 50


def test_error_fallback_saves_failed_call_when_no_response_exists():
    """验证客户端断开且没有上游响应时仍保存外部 failed 调用。"""
    saved_calls = _run_client_disconnect_fallback(
        response_present=False,
        model="claude-sonnet-5",
        multi_upstream_stream_relay=True,
    )

    assert len(saved_calls) == 1
    saved_call = saved_calls[0]
    assert saved_call["url"] == "http://router.test/v1/messages?beta=true"
    assert saved_call["method"] == "POST"
    assert saved_call["request_headers"]["Host"] == "router.test"
    assert json.loads(saved_call["request_body"])["model"] == "claude-sonnet-5"
    assert saved_call["response_headers"] == {}
    assert saved_call["response_body"] == ""
    assert saved_call["call_status"] == "failed"
    assert saved_call["duration_ms"] >= 0
    assert saved_call["stream_type"] == "stream"
    assert saved_call["is_internal_relay"] == 0
    for token_field in (
        "tokens_input",
        "tokens_output",
        "cached_hit_tokens",
        "cache_miss_tokens",
        "tokens_per_second",
        "token_source",
        "first_token_ms",
    ):
        assert saved_call[token_field] is None


@pytest.mark.parametrize("multi_upstream_stream_relay", [False, True])
def test_error_fallback_uses_explicit_internal_relay_marker(
    multi_upstream_stream_relay,
):
    """验证显式内部调用标记独立决定 is_internal_relay。"""
    saved_calls = _run_client_disconnect_fallback(
        buffered_response=b'{"id":"internal-call"}',
        multi_upstream_stream_relay=multi_upstream_stream_relay,
        is_internal_relay=True,
    )

    assert len(saved_calls) == 1
    assert saved_calls[0]["is_internal_relay"] == 1


def test_error_fallback_does_not_expand_buffered_response_to_other_routes():
    saved_calls = _run_client_disconnect_fallback(
        buffered_response=b'{"usage":{"input_tokens":80,"output_tokens":10}}',
        codex_cli_oauth=False,
    )

    assert saved_calls == []


def test_error_fallback_marks_completed_converted_stream_success_with_api_usage(caplog):
    converter = SimpleNamespace(
        _completed=True,
        _usage={
            "input_tokens": 100,
            "output_tokens": 20,
            "input_tokens_details": {"cached_tokens": 60},
        },
    )
    with caplog.at_level(logging.INFO):
        saved_calls = _run_client_disconnect_fallback(
            streamed_chunks=[b'data: {"choices":[]}\n\n'],
            codex_cli_oauth=False,
            stream_converter=converter,
        )

    assert saved_calls[0]["call_status"] == "success"
    assert saved_calls[0]["tokens_input"] == 100
    assert saved_calls[0]["tokens_output"] == 20
    assert saved_calls[0]["cached_hit_tokens"] == 60
    assert saved_calls[0]["cache_miss_tokens"] == 40
    assert saved_calls[0]["token_source"] == "api"
    assert "[STREAM_COMPLETE] status=success, response_completed=true" in caplog.text
    assert "[STREAM_SAVE] status=success" in caplog.text
    assert "Client disconnected" not in caplog.text
    assert "[ERROR_DIAG]" not in caplog.text
    assert "[ERROR_SAVE]" not in caplog.text


def test_error_fallback_marks_failed_converted_stream_when_successful_false(caplog):
    """验证 converter 已发送失败终止时客户端断开保存为 failed。"""
    converter = SimpleNamespace(
        _completed=True,
        _successful=False,
        _usage={"input_tokens": 100, "output_tokens": 20},
    )
    with caplog.at_level(logging.WARNING):
        saved_calls = _run_client_disconnect_fallback(
            streamed_chunks=[b'data: {"choices":[]}' + b"\n\n"],
            codex_cli_oauth=False,
            stream_converter=converter,
        )

    assert saved_calls[0]["call_status"] == "failed"
    assert "[ERROR_DIAG] status=failed" in caplog.text
    assert "[ERROR_SAVE] status=failed" in caplog.text
    assert "[STREAM_COMPLETE]" not in caplog.text
    assert "[STREAM_SAVE]" not in caplog.text


def test_error_fallback_marks_incomplete_converted_stream_failed(caplog):
    converter = SimpleNamespace(_completed=False, _usage=None)
    with caplog.at_level(logging.WARNING):
        saved_calls = _run_client_disconnect_fallback(
            streamed_chunks=[b'data: {"choices":[{"delta":{"content":"partial"}}]}\n\n'],
            codex_cli_oauth=False,
            stream_converter=converter,
        )

    assert saved_calls[0]["call_status"] == "failed"
    assert "[ERROR_DIAG] status=failed, error=Client disconnected." in caplog.text
    assert "[ERROR_SAVE] status=failed, error=Client disconnected." in caplog.text
    assert "[STREAM_COMPLETE]" not in caplog.text
    assert "[STREAM_SAVE]" not in caplog.text


def test_record_protocol_downstream_return_tracks_completion_and_tail_events():
    addon = _make_addon_for_route_tests()
    flow = SimpleNamespace(metadata={})
    event_payloads = [
        json.dumps(
            {
                "type": "response.output_item.done",
                "sequence_number": 8,
                "item_id": "item_1",
                "output_index": 0,
            }
        ),
        json.dumps({"type": "response.completed", "sequence_number": 9}),
    ]

    diagnostics = addon._record_protocol_downstream_return(flow, event_payloads, 321)

    assert diagnostics["returned_chunks"] == 1
    assert diagnostics["returned_events"] == 2
    assert diagnostics["returned_bytes"] == 321
    assert diagnostics["response_completed_returned"] is True
    assert diagnostics["last_sequence_number"] == 9
    assert diagnostics["tail_events"] == [
        {
            "type": "response.output_item.done",
            "sequence_number": 8,
            "item_id": "item_1",
            "output_index": 0,
        },
        {
            "type": "response.completed",
            "sequence_number": 9,
            "item_id": None,
            "output_index": None,
        },
    ]


def test_record_protocol_downstream_return_does_not_count_empty_eof_as_chunk():
    addon = _make_addon_for_route_tests()
    flow = SimpleNamespace(metadata={})

    diagnostics = addon._record_protocol_downstream_return(flow, [], 0)

    assert diagnostics["returned_chunks"] == 0
    assert diagnostics["returned_events"] == 0
    assert diagnostics["returned_bytes"] == 0


def _make_codex_websocket_test_context():
    """构造可捕获 Codex WS 起始记录和异步终态 payload 的测试上下文。"""
    addon = _make_addon_for_route_tests()
    started_calls = []
    saved_payloads = []
    addon._storage = SimpleNamespace(
        start_call_with_user=lambda **payload: started_calls.append(payload)
    )
    addon._enqueue_call_save = saved_payloads.append
    flow = SimpleNamespace(
        metadata={
            "codex_responses_websocket": True,
            "codex_response_protocol": "responses",
            "codex_ws_route": "passthrough",
            "codex_ws_target_url": "wss://codex.example/v1/responses",
            "codex_ws_client_headers": {"Authorization": "Bearer test"},
            "codex_ws_response_headers": {"Upgrade": "websocket"},
            "codex_ws_original_model": "gpt-test",
            "codex_ws_forward_model": "gpt-test-forward",
            "user_id": 9,
            "api_key_id": 12,
            "codex_ws_calls": [],
        },
        error=None,
        websocket=SimpleNamespace(messages=[]),
    )
    return addon, flow, started_calls, saved_payloads


def _send_codex_websocket_test_frame(addon, flow, payload, *, from_client):
    """将一帧 Codex WS 测试消息交给代理现有 WebSocket 处理入口。"""
    content = payload if isinstance(payload, str) else json.dumps(payload)
    flow.websocket.messages = [
        SimpleNamespace(content=content.encode("utf-8"), from_client=from_client)
    ]
    addon.websocket_message(flow)


def test_codex_websocket_interrupted_incomplete_finalizes_as_cancelled():
    """验证 interrupted incomplete 保持传输成功并将业务调用标记为取消。"""
    addon, flow, started_calls, saved_payloads = _make_codex_websocket_test_context()
    request_frame = {
        "type": "response.create",
        "model": "gpt-test",
        "previous_response_id": "resp_previous",
    }
    _send_codex_websocket_test_frame(addon, flow, request_frame, from_client=True)
    _send_codex_websocket_test_frame(
        addon,
        flow,
        {
            "type": "response.incomplete",
            "response": {
                "id": "resp_current",
                "incomplete_details": {"reason": "interrupted"},
            },
        },
        from_client=False,
    )

    assert started_calls[0]["request_body"] == json.dumps(request_frame)
    assert started_calls[0]["method"] == "GET"
    assert started_calls[0]["transport_type"] == "websocket"
    assert started_calls[0]["last_activity_at"]
    assert saved_payloads[0]["method"] == "GET"
    assert saved_payloads[0]["transport_type"] == "websocket"
    assert saved_payloads[0]["call_status"] == "cancelled"
    assert saved_payloads[0]["business_status"] == "cancelled"
    assert saved_payloads[0]["business_error"] == "response_interrupted"
    assert saved_payloads[0]["transport_status"] == "success"
    assert saved_payloads[0]["_call_save_operation"] == "finalize"
    assert saved_payloads[0]["last_activity_at"]


@pytest.mark.parametrize(
    ("terminal_event", "expected_status"),
    [
        (
            {
                "type": "response.incomplete",
                "response": {"id": "resp_current", "incomplete_details": {"reason": "max_output_tokens"}},
            },
            "failed",
        ),
        ({"type": "response.failed", "response": {"id": "resp_current"}}, "failed"),
        ({"type": "error", "error": {"message": "upstream rejected request"}}, "failed"),
        ({"type": "response.completed", "response": {"id": "resp_current"}}, "success"),
    ],
)
def test_codex_websocket_terminal_events_keep_existing_business_status(
    terminal_event,
    expected_status,
):
    """验证非 interrupted incomplete、failed、error 和 completed 保持既有判定。"""
    addon, flow, _started_calls, saved_payloads = _make_codex_websocket_test_context()
    _send_codex_websocket_test_frame(
        addon,
        flow,
        {"type": "response.create", "model": "gpt-test"},
        from_client=True,
    )
    _send_codex_websocket_test_frame(
        addon,
        flow,
        terminal_event,
        from_client=False,
    )

    assert saved_payloads[0]["call_status"] == expected_status
    assert saved_payloads[0]["method"] == "GET"
    assert saved_payloads[0]["transport_type"] == "websocket"
    assert saved_payloads[0]["business_status"] == expected_status
    assert saved_payloads[0]["transport_status"] == "success"
    assert saved_payloads[0]["_call_save_operation"] == "finalize"


def test_codex_websocket_activity_is_persisted_after_ten_seconds():
    """验证 response.create 建立进行中记录，后续服务端帧按十秒节流更新活动。"""
    addon, flow, started_calls, saved_payloads = _make_codex_websocket_test_context()
    _send_codex_websocket_test_frame(
        addon,
        flow,
        {"type": "response.create", "model": "gpt-test"},
        from_client=True,
    )
    call_state = flow.metadata["codex_ws_calls"][0]
    call_state["last_activity_persisted_at"] = time.time() - 10

    _send_codex_websocket_test_frame(
        addon,
        flow,
        {"type": "response.created", "response": {"id": "resp_current"}},
        from_client=False,
    )

    assert started_calls[0]["last_activity_at"]
    assert saved_payloads[0]["_call_save_operation"] == "activity"
    assert saved_payloads[0]["call_id"] == call_state["call_id"]
    assert saved_payloads[0]["last_activity_at"]


@pytest.mark.parametrize(
    ("error_message", "expected_status"),
    [("Client disconnected.", "cancelled"), ("upstream reset", "failed")],
)
def test_codex_websocket_error_uses_shared_network_statuses(error_message, expected_status):
    """验证 WS 客户端断开和一般网络错误经共享处理器记录正确状态。"""
    addon, flow, _started_calls, saved_payloads = _make_codex_websocket_test_context()
    _send_codex_websocket_test_frame(
        addon,
        flow,
        {"type": "response.create", "model": "gpt-test"},
        from_client=True,
    )
    flow.error = error_message

    addon.error(flow)

    assert saved_payloads[0]["call_status"] == expected_status
    assert saved_payloads[0]["method"] == "GET"
    assert saved_payloads[0]["transport_type"] == "websocket"
    assert saved_payloads[0]["business_status"] == expected_status
    assert saved_payloads[0]["business_error"] == "no_response"
    assert saved_payloads[0]["transport_status"] == expected_status
    assert saved_payloads[0]["transport_error"] == error_message
    assert saved_payloads[0]["_call_save_operation"] == "finalize"
    assert saved_payloads[0]["last_activity_at"]
    assert flow.metadata["codex_ws_end_recorded"] is True


def test_codex_websocket_network_error_preserves_completed_business_status():
    """验证网络终态保留异常传输状态，同时 completed 业务标记优先成功。"""
    addon, flow, _started_calls, saved_payloads = _make_codex_websocket_test_context()
    _send_codex_websocket_test_frame(
        addon,
        flow,
        {"type": "response.create", "model": "gpt-test"},
        from_client=True,
    )
    flow.metadata["codex_ws_calls"][0]["response_frames"].append(
        json.dumps({"type": "response.completed", "response": {"id": "resp_current"}})
    )
    flow.error = "upstream reset"

    addon.error(flow)

    assert saved_payloads[0]["call_status"] == "success"
    assert saved_payloads[0]["method"] == "GET"
    assert saved_payloads[0]["transport_type"] == "websocket"
    assert saved_payloads[0]["business_status"] == "success"
    assert saved_payloads[0]["business_error"] is None
    assert saved_payloads[0]["transport_status"] == "failed"
    assert saved_payloads[0]["_call_save_operation"] == "finalize"


def test_codex_websocket_path_without_key_preserves_codex_prefix():
    request = SimpleNamespace(method="GET", url="https://router.test/codex/responses")
    assert LLMRouterAddon._extract_url_api_key(request) is None
    assert request.url == "https://router.test/codex/responses"


@pytest.mark.parametrize("path", ["/v1/responses", "/v1/codex/responses", "/codex/responses"])
@pytest.mark.parametrize(
    ("model", "account_id", "expected_route", "guardian", "with_hint"),
    [
        ("codex-auto-review", "chatgpt-account", "oauth", "reviewer", False),
        ("codex-auto-review", "chatgpt-account", "oauth", "classifier", False),
        ("codex-auto-review", "chatgpt-account", "oauth", None, True),
        ("gpt-6.1-terra", None, "oauth", None, True),
        ("gpt-6.1-terra", "chatgpt-account", "passthrough", "reviewer", True),
    ],
)
def test_codex_websocket_handshake_routes_models(
    model, account_id, expected_route, guardian, with_hint, path, monkeypatch
):
    addon = _make_addon_for_route_tests()
    addon._model_cache = {
        model: {
            "auth_mode": "codex_cli_oauth",
            "target_base_url": "https://upstream.example/v1",
        }
    }
    addon._default_model_key = None
    addon._verify_api_key_cached = lambda key: {"user_id": 42, "id": 7} if key == "router-key" else None
    addon._codex_cli_auth = SimpleNamespace(
        resolve_snapshot=lambda **kwargs: SimpleNamespace(
            access_token="oauth-token", account_id="oauth-account", is_fedramp_account=False
        ),
        build_full_headers=lambda **kwargs: [("Host", kwargs["host"])],
    )

    tunnel_calls = []

    async def start_tunnel(host, port):
        tunnel_calls.append((host, port))
        return object(), "127.0.0.1", 12345

    monkeypatch.setattr(proxy_module, "start_codex_connect_tunnel", start_tunnel)
    monkeypatch.setattr(proxy_module, "parse_server_spec", lambda value, scheme: (value, scheme))
    headers = {
        "connection": "upgrade",
        "upgrade": "websocket",
        "sec-websocket-key": "test-key",
    }
    if with_hint:
        headers["x-codex-routing-hint"] = f"model={model}"
    if guardian:
        headers["x-codex-guardian"] = guardian
    flow = _make_flow(headers)
    if account_id:
        flow.request.headers["chatgpt-account-id"] = account_id
    flow.request.url = f"https://router.test/router-key{path}"
    flow.request.path = path
    flow.request.method = "GET"
    flow.request.content = b""
    flow.response = None
    flow.server_conn = SimpleNamespace(via=None)

    asyncio.run(addon.request(flow))

    assert flow.response is None
    assert flow.metadata["codex_responses_websocket"] is True
    assert flow.metadata["codex_ws_route"] == expected_route
    assert flow.metadata["codex_ws_original_model"] == model
    assert tunnel_calls == ([("upstream.example", 443)] if expected_route == "oauth" else [])


def test_codex_websocket_ingress_fallback_records_transport_type():
    """验证识别到 Codex WS 意图但握手头缺失时按 WebSocket 记录本地 426。"""
    addon = _make_addon_for_route_tests()
    saved_payloads = []
    addon._enqueue_call_save = saved_payloads.append
    flow = SimpleNamespace(metadata={})

    addon._record_codex_ws_ingress_fallback(flow, "gpt-test", ["Upgrade"])

    assert saved_payloads[0]["method"] == "GET"
    assert saved_payloads[0]["transport_type"] == "websocket"


def test_apply_codex_route_rewrites_to_loopback_bridge_without_leaking_token():
    addon = _make_addon_for_route_tests()
    addon._codex_bridge_url = "http://127.0.0.1:45678"
    addon._codex_bridge_token = "bridge-secret"
    flow = _make_flow()
    flow.request.content = json.dumps({
        "model": "router-model",
        "messages": [{"role": "user", "content": "hello"}],
        "stream": True,
    }).encode("utf-8")
    captured_req = _make_captured_request(flow)

    addon._apply_codex_route(
        flow,
        {
            "upstream_id": 42,
            "target_base_url": "ws://192.168.1.254:45001",
            "auth_mode": "codex",
            "api_key": "app-server-token",
            "forward_model": "gpt-5.5",
        },
        captured_req,
        "router-model",
        "/v1/chat/completions",
    )

    assert flow.request.url == "http://127.0.0.1:45678/codex?beta=true"
    assert flow.request.headers["Host"] == "127.0.0.1:45678"
    assert flow.request.headers["X-LLM-Router-Codex-Bridge-Token"] == "bridge-secret"
    assert flow.request.headers["X-LLM-Router-Codex-Upstream-Id"] == "42"
    assert "Authorization" not in flow.request.headers
    assert b'"model": "gpt-5.5"' in flow.request.content
    assert flow.request.headers["Content-Length"] == str(len(flow.request.content))
    assert captured_req.overridden_model == "gpt-5.5"
    assert flow.metadata["codex_route"] is True
    assert id(flow) in addon._pending_requests


def test_load_model_configs_keeps_single_upstream_id_for_codex():
    addon = _make_addon_for_route_tests()

    class Storage:
        def get_all_model_configs(self):
            return [{
                "id": 1,
                "model_key": "codex-main",
                "upstream_id": 42,
                "target_base_url": "ws://192.168.1.254:45001",
                "api_key": "app-server-token",
                "auth_mode": "codex",
                "forward_model": "gpt-5.5",
                "is_active": True,
                "is_default": False,
                "use_multi_upstream": False,
            }]

        def get_all_model_routes(self):
            return []

    addon._external_storage = Storage()
    addon._storage = None
    addon._load_model_configs()

    assert addon._model_cache["codex-main"]["upstream_id"] == 42


def test_resolve_target_base_url_prefers_codex_cli_oauth_custom_url(monkeypatch):
    """Codex CLI OAuth 运行时优先使用自定义地址，空值才解析默认地址。"""
    addon = _make_addon_for_route_tests()
    fallback_calls = []

    def fake_resolve_codex_base_url(*, oauth_home=None):
        """记录默认地址解析调用并返回可识别的测试地址。"""
        fallback_calls.append(oauth_home)
        return "https://resolved-codex.example/v1"

    monkeypatch.setattr(proxy_module, "resolve_codex_base_url", fake_resolve_codex_base_url)

    custom_config = {
        "auth_mode": "codex_cli_oauth",
        "target_base_url": "https://custom-codex.example/v1",
        "oauth_home": "/custom/.codex",
    }
    empty_config = {
        "auth_mode": "codex_cli_oauth",
        "target_base_url": "",
        "oauth_home": "/custom/.codex",
    }

    assert addon._resolve_target_base_url(custom_config) == "https://custom-codex.example/v1"
    assert fallback_calls == []
    assert addon._resolve_target_base_url(empty_config) == "https://resolved-codex.example/v1"
    assert fallback_calls == ["/custom/.codex"]


def test_load_model_configs_preserves_kimi_oauth_base_url():
    addon = _make_addon_for_route_tests()

    class Storage:
        def get_all_model_configs(self):
            return [{
                "id": 1,
                "model_key": "kimi-main",
                "upstream_id": 9,
                "target_base_url": "https://custom-kimi.example/coding/v1",
                "api_key": "",
                "auth_mode": "kimi_cli_oauth",
                "forward_model": "kimi-k2",
                "is_active": True,
                "is_default": False,
                "use_multi_upstream": False,
            }]

        def get_all_model_routes(self):
            return []

    addon._external_storage = Storage()
    addon._storage = None

    addon._load_model_configs()

    assert addon._model_cache["kimi-main"]["target_base_url"] == (
        "https://custom-kimi.example/coding/v1"
    )


def test_load_model_configs_preserves_single_codex_cli_oauth_base_url():
    """单上游模型缓存应保留 Codex CLI OAuth 的自定义基础 URL。"""
    addon = _make_addon_for_route_tests()

    class Storage:
        def get_all_model_configs(self):
            """返回启用多上游 Codex OAuth 模型配置。"""
            return [{
                "id": 1,
                "model_key": "codex-oauth-main",
                "upstream_id": 9,
                "target_base_url": "https://custom-codex.example/v1",
                "api_key": "",
                "auth_mode": "codex_cli_oauth",
                "oauth_home": "/custom/.codex",
                "forward_model": "gpt-5.5",
                "is_active": True,
                "is_default": False,
                "use_multi_upstream": False,
            }]

        def get_all_model_routes(self):
            return []

    addon._external_storage = Storage()
    addon._storage = None

    addon._load_model_configs()

    assert addon._model_cache["codex-oauth-main"]["target_base_url"] == (
        "https://custom-codex.example/v1"
    )


def test_load_model_configs_preserves_multi_codex_cli_oauth_base_url():
    """多上游路由缓存应保留 Codex CLI OAuth 的自定义基础 URL。"""
    addon = _make_addon_for_route_tests()

    class Storage:
        def get_all_model_configs(self):
            return [{
                "id": 1,
                "model_key": "codex-oauth-route",
                "is_active": True,
                "is_default": False,
                "use_multi_upstream": True,
            }]

        def get_all_model_routes(self):
            """返回带自定义基础 URL 的 Codex OAuth 路由。"""
            return [{
                "model_key": "codex-oauth-route",
                "upstream_id": 9,
                "target_base_url": "https://custom-codex.example/v1",
                "auth_mode": "codex_cli_oauth",
                "oauth_home": "/custom/.codex",
            }]

    addon._external_storage = Storage()
    addon._storage = None

    addon._load_model_configs()

    assert addon._model_cache["codex-oauth-route"]["routes"][0]["target_base_url"] == (
        "https://custom-codex.example/v1"
    )


def test_load_model_configs_preserves_multi_upstream_protocol_converter():
    """验证多上游模型缓存保留模型级及路由级协议转换器配置。"""
    addon = _make_addon_for_route_tests()

    class Storage:
        def get_all_model_configs(self):
            return [{
                "id": 1,
                "model_key": "k3-256k",
                "is_active": True,
                "is_default": False,
                "use_multi_upstream": True,
                "protocol_converter": "kimi3",
            }]

        def get_all_model_routes(self):
            return [{
                "model_key": "k3-256k",
                "upstream_id": 7,
                "target_base_url": "https://kimi.example.com",
                "protocol_converter": "kimi3",
            }]

    addon._external_storage = Storage()
    addon._storage = None

    addon._load_model_configs()

    cached_model = addon._model_cache["k3-256k"]
    assert cached_model["multi_upstream"] is True
    assert cached_model["protocol_converter"] == "kimi3"
    assert cached_model["routes"][0]["protocol_converter"] == "kimi3"


def test_load_model_configs_filters_inactive_upstreams_with_real_sqlite_storage(tmp_path):
    """真实 SQLite 存储加载时，停用上游模型和路由不进入代理缓存。"""
    import sqlite3

    from scripts.init_database import SQLITE_TABLES
    from src.storage import CallStorage

    db_path = tmp_path / "router.db"
    conn = sqlite3.connect(db_path)
    table_sql = dict(SQLITE_TABLES)
    for table_name in ("upstreams", "model_configs", "model_upstream_routes"):
        conn.execute(table_sql[table_name])

    conn.executemany(
        "INSERT INTO upstreams (id, name, target_base_url, api_key, is_active, health_status) VALUES (?, ?, ?, ?, ?, ?)",
        [
            (1, "disabled-upstream", "https://disabled.example", "disabled-key", 0, "healthy"),
            (2, "active-upstream", "https://active.example", "active-key", 1, "healthy"),
        ],
    )
    conn.executemany(
        "INSERT INTO model_configs (id, model_key, upstream_id, target_base_url, is_active, is_default, use_multi_upstream) VALUES (?, ?, ?, ?, ?, ?, ?)",
        [
            (1, "single-disabled", 1, None, 1, 0, 0),
            (2, "single-active", 2, None, 1, 0, 0),
            (4, "multi-model", None, None, 1, 0, 1),
        ],
    )
    conn.executemany(
        "INSERT INTO model_upstream_routes (model_config_id, upstream_id, sort_order, is_active) VALUES (?, ?, ?, ?)",
        [(4, 1, 0, 1), (4, 2, 1, 1)],
    )
    conn.commit()
    conn.close()

    storage = CallStorage(str(db_path))
    addon = _make_addon_for_route_tests()
    addon._external_storage = storage
    addon._storage = None
    addon._load_model_configs()

    configs = storage.get_all_model_configs()
    disabled_config = next(config for config in configs if config["model_key"] == "single-disabled")
    assert disabled_config["upstream_is_active"] is False
    assert "single-disabled" not in addon._model_cache
    assert "single-active" in addon._model_cache
    assert "multi-model" in addon._model_cache
    assert [route["upstream_id"] for route in addon._model_cache["multi-model"]["routes"]] == [2]
    storage.close()


def test_sqlite_transport_type_migration_storage_and_calls_api(tmp_path, monkeypatch):
    """验证旧 SQLite 调用表迁移、传输方式读写默认值和调用 API 返回字段。"""
    import sqlite3

    from scripts.init_database import SQLITE_TABLES, run_v124_sqlite
    from src.storage import CallStorage

    db_path = tmp_path / "router.db"
    llm_calls_sql = dict(SQLITE_TABLES)["llm_calls"]
    llm_calls_sql = llm_calls_sql.replace(
        "            -- 业务传输类型区分 HTTP 与 WebSocket。\n", ""
    ).replace("            transport_type TEXT,\n", "")
    conn = sqlite3.connect(db_path)
    conn.execute(llm_calls_sql)
    conn.execute(
        "INSERT INTO llm_calls (call_id, timestamp, url, method) VALUES (?, ?, ?, ?)",
        ("legacy-call", "2026-10-21T00:00:00", "/v1/chat/completions", "POST"),
    )
    run_v124_sqlite(conn)
    legacy_transport_type = conn.execute(
        "SELECT transport_type FROM llm_calls WHERE call_id = ?", ("legacy-call",)
    ).fetchone()[0]
    conn.commit()
    conn.close()
    assert legacy_transport_type is None

    storage = CallStorage(str(db_path))

    storage.start_call_with_user(
        call_id="websocket-call",
        timestamp="2026-10-21T00:01:00",
        url="wss://codex.example/v1/responses",
        method="GET",
        request_headers={},
        request_body='{"type":"response.create"}',
        stream_type="stream",
        original_model="gpt-test",
        overridden_model="gpt-test",
        user_id=None,
        api_key_id=None,
        previous_response_id=None,
        last_activity_at="2026-10-21T00:01:00",
        transport_type="websocket",
    )
    storage.finalize_call_with_user(
        call_id="websocket-call",
        timestamp="2026-10-21T00:01:00",
        url="wss://codex.example/v1/responses",
        method="GET",
        request_headers={},
        request_body='{"type":"response.create"}',
        response_headers={},
        response_body='{"type":"response.completed"}',
        duration_ms=100,
        tokens_input=1,
        tokens_output=2,
        token_source="api",
        stream_type="stream",
        original_model="gpt-test",
        overridden_model="gpt-test",
        transport_type="websocket",
    )
    storage.save_call_with_user(
        call_id="http-save-call",
        timestamp="2026-10-21T00:02:00",
        url="/v1/chat/completions",
        method="POST",
        request_headers={},
        request_body="{}",
        response_headers={},
        response_body="{}",
        duration_ms=5,
        tokens_input=0,
        tokens_output=0,
        token_source="api",
    )
    storage.start_call_with_user(
        call_id="http-start-call",
        timestamp="2026-10-21T00:03:00",
        url="/v1/chat/completions",
        method="POST",
        request_headers={},
        request_body="{}",
        stream_type="stream",
        original_model="gpt-test",
        overridden_model="gpt-test",
        user_id=None,
        api_key_id=None,
        previous_response_id=None,
        last_activity_at="2026-10-21T00:03:00",
    )

    conn = sqlite3.connect(db_path)
    round_trip = conn.execute(
        "SELECT method, transport_type FROM llm_calls WHERE call_id = ?",
        ("websocket-call",),
    ).fetchone()
    default_types = conn.execute(
        "SELECT call_id, method, transport_type FROM llm_calls WHERE call_id IN (?, ?) ORDER BY call_id",
        ("http-save-call", "http-start-call"),
    ).fetchall()
    conn.close()
    assert round_trip == ("GET", "websocket")
    assert default_types == [
        ("http-save-call", "POST", "http"),
        ("http-start-call", "POST", "http"),
    ]

    addon = _make_addon_for_route_tests()
    addon._storage = storage
    addon._external_storage = None
    addon.config = SimpleNamespace(
        database=SimpleNamespace(postgresql=False, path=str(db_path))
    )

    def handle_unmatched_console_api(*_args, **_kwargs):
        """将调用日志 API 请求交回代理本地 API 处理。"""
        return False

    def return_no_authenticated_user(_token):
        """模拟无登录令牌的本地调用日志 API 请求。"""
        return None

    console_api_stub = types.ModuleType("src.console_api")
    console_api_stub.handle_console_api = handle_unmatched_console_api
    auth_stub = types.ModuleType("src.auth")
    auth_stub.verify_jwt_token = return_no_authenticated_user
    monkeypatch.setitem(sys.modules, "src.console_api", console_api_stub)
    monkeypatch.setitem(sys.modules, "src.auth", auth_stub)
    list_flow = SimpleNamespace(
        metadata={},
        request=SimpleNamespace(
            path="/api/calls",
            query={},
            headers={"Authorization": ""},
        ),
    )
    addon._handle_local_api(list_flow)
    list_response = json.loads(list_flow.response["content"])
    websocket_row = next(
        row for row in list_response["calls"] if row["call_id"] == "websocket-call"
    )
    assert websocket_row["method"] == "GET"
    assert websocket_row["transport_type"] == "websocket"
    http_row = next(
        row for row in list_response["calls"] if row["call_id"] == "http-save-call"
    )
    assert http_row["method"] == "POST"
    assert http_row["transport_type"] == "http"

    detail_flow = SimpleNamespace(
        metadata={},
        request=SimpleNamespace(
            path=f"/api/calls/{websocket_row['id']}",
            query={},
            headers={"Authorization": ""},
        ),
    )
    addon._handle_local_api(detail_flow)
    detail_response = json.loads(detail_flow.response["content"])
    assert detail_response["method"] == "GET"
    assert detail_response["transport_type"] == "websocket"
    assert detail_response["request_body"] == '{"type":"response.create"}'
    assert detail_response["response_body"] == '{"type":"response.completed"}'
    storage.close()


def test_load_model_configs_keeps_direct_url_without_upstream_activation_state():
    """直连模型缺少上游启用字段时，缓存加载仍保留目标 URL。"""
    addon = _make_addon_for_route_tests()

    class DirectUrlStorage:
        def get_all_model_configs(self):
            """返回不关联上游的启用直连模型配置。"""
            return [{
                "id": 1,
                "model_key": "direct-model",
                "upstream_id": None,
                "target_base_url": "https://direct.example",
                "api_key": "direct-key",
                "is_active": True,
                "is_default": False,
                "use_multi_upstream": False,
            }]

        def get_all_model_routes(self):
            """返回空路由集合，保持直连模型的单上游加载路径。"""
            return []

    addon._external_storage = DirectUrlStorage()
    addon._storage = None
    addon._load_model_configs()

    assert "direct-model" in addon._model_cache
    assert addon._model_cache["direct-model"]["target_base_url"] == "https://direct.example"


def test_codex_route_rejects_non_chat_completions_path():
    addon = _make_addon_for_route_tests()
    addon._codex_bridge_url = "http://127.0.0.1:45678"
    addon._codex_bridge_token = "bridge-secret"
    flow = _make_flow()
    captured_req = _make_captured_request(flow)

    addon._apply_codex_route(
        flow,
        {
            "upstream_id": 42,
            "target_base_url": "ws://192.168.1.254:45001",
            "auth_mode": "codex",
            "forward_model": "gpt-5.5",
        },
        captured_req,
        "router-model",
        "/v1/responses",
    )

    assert flow.response["status"] == 400
    assert flow.metadata["local_response"] is True
    assert id(flow) not in addon._pending_requests


def test_apply_single_upstream_kimi_cli_route_drops_thinking_when_tool_use_history_lacks_thinking_block():
    addon = _make_addon_for_route_tests()
    flow = _make_flow()
    flow.request.content = json.dumps({
        "model": "claude-opus",
        "stream": True,
        "thinking": {"type": "adaptive"},
        "context_management": {
            "edits": [{"type": "clear_thinking_20251015", "keep": "all"}],
        },
        "messages": [
            {"role": "user", "content": [{"type": "text", "text": "hello"}]},
            {
                "role": "assistant",
                "content": [
                    {"type": "tool_use", "id": "tool_1", "name": "Glob", "input": {"pattern": "**/*"}},
                ],
            },
        ],
    }).encode("utf-8")
    captured_req = _make_captured_request(flow)

    addon._apply_single_upstream_kimi_cli_route(
        flow,
        {
            "target_base_url": "https://api.kimi.com/",
            "auth_mode": "kimi_cli_oauth",
            "oauth_key": "oauth/kimi-code",
            "oauth_host": "https://auth.kimi.com",
            "api_key": "",
            "forward_model": "kimi-k2",
        },
        captured_req,
        "claude-opus",
        "/v1/messages",
    )

    forwarded = json.loads(flow.request.content.decode("utf-8"))
    assert "thinking" not in forwarded
    assert forwarded["messages"][1]["content"][0]["type"] == "tool_use"


def test_forward_single_upstream_kimi_cli_rewrites_url_and_syncs_flow():
    class DummyResp:
        status_code = 200
        content = b'{"ok": true}'
        headers = {"Content-Type": "application/json"}

    addon = _make_addon_for_route_tests()
    flow = _make_flow()
    captured_req = _make_captured_request(flow)
    sent = {}

    addon._get_http_client = lambda: object()

    def _send(_client, method, full_url, req_data, req_headers):
        sent["method"] = method
        sent["url"] = full_url
        sent["body"] = req_data
        sent["headers"] = list(req_headers)
        return DummyResp()

    addon._send_ordered_request = _send
    addon._forward_single_upstream_kimi_cli(
        flow,
        {
            "target_base_url": "https://custom-kimi.example/coding/v1",
            "auth_mode": "kimi_cli_oauth",
            "oauth_key": "oauth/kimi-code",
            "oauth_host": "https://auth.kimi.com",
            "api_key": "",
            "forward_model": "kimi-k2",
        },
        captured_req,
        "claude-opus",
        "/v1/chat/completions",
    )

    assert sent["url"] == "https://custom-kimi.example/coding/v1/chat/completions?beta=true"
    assert sent["method"] == "POST"
    assert sent["headers"][0][0] == "Host"
    assert flow.request.url == "https://custom-kimi.example/coding/v1/chat/completions?beta=true"
    assert flow.request.headers["Authorization"] == "Bearer oauth-token"
    assert b'"model": "kimi-k2"' in flow.request.content
    assert flow.response["status"] == 200
    assert captured_req.url == "https://custom-kimi.example/coding/v1/chat/completions?beta=true"


def test_feature_detection_identifies_roo_client_headers():
    assert LLMRouterAddon._has_roo_client_features({
        "User-Agent": "RooCode/3.60.0",
        "X-Title": "Roo Code",
    })


def test_responseheaders_streams_and_captures_chunks():
    class DummyResponse:
        def __init__(self):
            self.stream = False

    class DummyFlow:
        def __init__(self):
            self.metadata = {"request_body_for_stream": '{"stream": true}'}
            self.response = DummyResponse()

    addon = LLMRouterAddon.__new__(LLMRouterAddon)
    flow = DummyFlow()

    addon.responseheaders(flow)
    result = flow.response.stream(b"data")

    assert result == b"data"
    assert flow.metadata["streamed_response_chunks"] == [b"data"]
    assert flow.metadata["first_token_time"] is not None


def test_responseheaders_kimi3_completes_terminal_stream_on_eof():
    class DummyResponse:
        def __init__(self):
            self.status_code = 200
            self.stream = False

    class DummyFlow:
        def __init__(self):
            self.metadata = {
                "request_body_for_stream": '{"stream": true}',
                "needs_protocol_conversion": True,
                "protocol_converter": "kimi3",
                "call_id": "call-k3-eof",
                "overridden_model": "k3-256k",
            }
            self.response = DummyResponse()

    addon = LLMRouterAddon.__new__(LLMRouterAddon)
    flow = DummyFlow()
    addon.responseheaders(flow)
    terminal_chunk = (
        'data: {"choices":[{"delta":{"content":"ok"},"finish_reason":"stop"}],'
        '"usage":{"prompt_tokens":10,"completion_tokens":2,"total_tokens":12}}\n\n'
    ).encode()

    terminal_result = flow.response.stream(terminal_chunk)
    eof_result = flow.response.stream(b"")

    assert b"response.completed" not in terminal_result
    assert b"response.completed" in eof_result


def test_route_multi_upstream_streaming_registers_relay_candidates():
    addon = _make_addon_for_route_tests()
    flow = _make_flow()
    captured_req = _make_captured_request(flow)
    registered = []

    addon._is_route_reachable = lambda _url: True

    class RelayStub:
        async def ensure_started(self):
            return "http://127.0.0.1:39001"

        def register(self, token, attempts):
            registered.append((token, attempts))

    addon._stream_relay = RelayStub()

    asyncio.run(addon._route_multi_upstream_streaming(
        flow,
        [
            {"upstream_id": 1, "target_base_url": "https://api.kimi.com", "auth_mode": "kimi_cli_oauth", "sort_order": 0},
            {"upstream_id": 2, "target_base_url": "https://api.example.com", "auth_mode": "api_key", "sort_order": 1},
        ],
        captured_req,
        "claude-opus",
        "/v1/messages",
    ))

    assert len(registered) == 1
    assert [item["upstream_id"] for item in registered[0][1]] == [1, 2]
    assert flow.request.url == "http://127.0.0.1:39001/stream"
    assert flow.request.headers["Host"] == "127.0.0.1:39001"
    assert flow.metadata["multi_upstream_native"] is True
    assert flow.metadata["multi_upstream_stream_relay"] is True
    assert getattr(flow, "response", None) is None


def test_route_multi_upstream_streaming_keeps_upstream_headers_out_of_relay_request():
    addon = _make_addon_for_route_tests()
    flow = _make_flow({
        "User-Agent": "claude-cli/2.2.0 (external, cli)",
        "X-Claude-Code-Session-Id": "client-session",
        "anthropic-version": "2023-06-01",
    })
    captured_req = _make_captured_request(flow)
    registered = []

    addon._is_route_reachable = lambda _url: True

    class RelayStub:
        async def ensure_started(self):
            return "http://127.0.0.1:39001"

        def register(self, token, attempts):
            registered.append((token, attempts))

    addon._stream_relay = RelayStub()

    asyncio.run(addon._route_multi_upstream_streaming(
        flow,
        [{
            "upstream_id": 2,
            "target_base_url": "https://api.example.com/anthropic",
            "api_key": "sk-upstream",
            "auth_mode": "api_key",
            "use_claude_features": True,
            "sort_order": 0,
        }],
        captured_req,
        "claude-opus",
        "/v1/messages",
    ))

    assert flow.request.headers["Host"] == "127.0.0.1:39001"
    assert "Authorization" not in flow.request.headers
    assert "X-Claude-Code-Session-Id" not in flow.request.headers

    upstream_headers = registered[0][1][0]["headers"]
    assert upstream_headers["Authorization"] == "Bearer sk-upstream"
    assert upstream_headers["User-Agent"] == "claude-cli/2.2.0 (external, cli)"
    assert upstream_headers["X-Claude-Code-Session-Id"] == "client-session"
    assert upstream_headers["anthropic-version"] == "2023-06-01"


def test_record_upstream_failure_marks_cached_routes_unhealthy_at_threshold():
    addon = _make_addon_for_route_tests()
    failure_count = 0
    reload_calls = []

    def _increment(_upstream_id):
        nonlocal failure_count
        failure_count += 1
        return failure_count >= 3

    addon._storage.increment_upstream_failures = _increment
    addon.reload_model_configs = lambda: reload_calls.append(True)

    addon._record_upstream_failure(7)
    addon._record_upstream_failure(7)
    assert reload_calls == []

    addon._record_upstream_failure(7)

    assert reload_calls == [True]


def test_get_candidate_routes_skips_route_after_cached_health_update():
    addon = _make_addon_for_route_tests()
    routes = [
        {"upstream_id": 1, "sort_order": 0, "health_status": "unhealthy"},
        {"upstream_id": 2, "sort_order": 1, "health_status": "healthy"},
    ]

    candidates = addon._get_candidate_routes(routes, "router-model")

    assert [route["upstream_id"] for route in candidates] == [2]


def test_increment_upstream_failures_returns_threshold_and_marks_sqlite_unhealthy(tmp_path):
    import sqlite3
    from src.storage import CallStorage

    db_path = tmp_path / "router.db"
    conn = sqlite3.connect(db_path)
    conn.execute(
        "CREATE TABLE upstreams ("
        "id INTEGER PRIMARY KEY, consecutive_failures INTEGER DEFAULT 0, "
        "health_status TEXT DEFAULT 'healthy', updated_at TEXT)"
    )
    conn.execute("INSERT INTO upstreams (id) VALUES (7)")
    conn.commit()
    conn.close()

    storage = CallStorage(str(db_path))
    assert storage.increment_upstream_failures(7) is False
    assert storage.increment_upstream_failures(7) is False
    assert storage.increment_upstream_failures(7) is True
    assert storage.increment_upstream_failures(7) is False

    conn = sqlite3.connect(db_path)
    row = conn.execute(
        "SELECT health_status, consecutive_failures FROM upstreams WHERE id = 7"
    ).fetchone()
    conn.close()
    storage.close()

    assert row == ("unhealthy", 1)


def test_forward_multi_upstream_kimi_cli_syncs_body_and_flow_headers():
    class DummyResp:
        status_code = 200
        content = b'{"id":"ok"}'
        headers = {"Content-Type": "application/json"}

    addon = _make_addon_for_route_tests()
    flow = _make_flow()
    captured_req = _make_captured_request(flow)
    sent = {}

    addon._get_http_client = lambda: object()

    def _send(_client, method, full_url, req_data, req_headers):
        sent["method"] = method
        sent["url"] = full_url
        sent["body"] = req_data
        sent["headers"] = list(req_headers)
        return DummyResp()

    addon._send_ordered_request = _send
    addon._forward_multi_upstream(
        flow,
        [
            {
                "upstream_id": 11,
                "target_base_url": "https://custom-kimi.example/coding/v1",
                "auth_mode": "kimi_cli_oauth",
                "oauth_key": "oauth/kimi-code",
                "oauth_host": "https://auth.kimi.com",
                "api_key": "",
                "forward_model": "kimi-k2",
                "health_status": "healthy",
                "sort_order": 0,
            }
        ],
        captured_req,
        "claude-opus",
        "/v1/chat/completions",
    )

    assert sent["method"] == "POST"
    assert sent["url"] == "https://custom-kimi.example/coding/v1/chat/completions"
    assert sent["headers"][0][0] == "Host"
    assert flow.request.headers["Authorization"] == "Bearer oauth-token"
    assert flow.response["status"] == 200
    assert '"model": "kimi-k2"' in captured_req.body
    assert captured_req.overridden_model == "kimi-k2"
    assert flow.metadata["multi_upstream_id"] == 11


def test_build_upstream_headers_strips_proxy_headers_and_replaces_auth():
    headers = {
        "Host": "llm-router.example.com",
        "Connection": "close",
        "Content-Length": "123",
        "Authorization": "Bearer router-key",
        "Content-Type": "application/json",
        "anthropic-version": "2023-06-01",
    }

    result = LLMRouterAddon._build_upstream_headers(headers, "sk-upstream")
    result_keys = {k.lower() for k in result}

    assert "host" not in result_keys
    assert "connection" not in result_keys
    assert "content-length" not in result_keys
    assert result["Authorization"] == "Bearer sk-upstream"
    assert result["Content-Type"] == "application/json"
    assert result["anthropic-version"] == "2023-06-01"


def test_build_upstream_headers_does_not_leak_router_auth_without_upstream_key():
    result = LLMRouterAddon._build_upstream_headers({"Authorization": "Bearer router-key"})

    assert "Authorization" not in result


def test_join_api_path_does_not_duplicate_v1():
    result = LLMRouterAddon._join_api_path("https://api.example.com/v1", "/v1/chat/completions")

    assert result == "https://api.example.com/v1/chat/completions"


def test_health_check_requests_use_only_anthropic_when_claude_features_enabled():
    addon = _make_addon_for_route_tests()

    candidates = addon._build_health_check_requests(
        "https://api.deepseek.com/anthropic/",
        {
            "model_key": "claude-opus",
            "forward_model": "deepseek-v4-pro",
            "api_key": "sk-upstream",
            "use_claude_features": True,
        }
    )

    assert len(candidates) == 1
    assert candidates[0][0] == "https://api.deepseek.com/anthropic/v1/messages"
    assert candidates[0][2]["Authorization"] == "Bearer sk-upstream"
    assert candidates[0][2]["anthropic-version"] == "2023-06-01"
    assert '"model": "deepseek-v4-pro"' in candidates[0][1]


def test_health_check_requests_try_openai_then_embeddings_when_claude_features_disabled():
    addon = _make_addon_for_route_tests()

    candidates = addon._build_health_check_requests(
        "https://api.example.com/anthropic/",
        {
            "model_key": "claude-opus",
            "api_key": "sk-upstream",
            "use_claude_features": False,
        }
    )

    assert len(candidates) == 2
    assert candidates[0][0] == "https://api.example.com/anthropic/v1/chat/completions"
    assert "anthropic-version" not in candidates[0][2]
    assert candidates[1][0] == "https://api.example.com/anthropic/v1/embeddings"
    assert json.loads(candidates[1][1]) == {"model": "claude-opus", "input": "hello"}
    assert "anthropic-version" not in candidates[1][2]


def test_health_check_requests_skip_kimi_when_header_build_fails():
    addon = _make_addon_for_route_tests()
    addon._build_kimi_cli_headers = lambda *_args, **_kwargs: (_ for _ in ()).throw(RuntimeError("no token"))

    candidates = addon._build_health_check_requests(
        "https://api.kimi.com",
        {
            "model_key": "kimi-k2",
            "auth_mode": "kimi_cli_oauth",
            "oauth_key": "oauth/kimi-code",
            "oauth_host": "https://auth.kimi.com",
            "api_key": "",
        },
    )

    assert candidates == []
