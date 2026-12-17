"""Codex CLI OAuth header/token/body helpers."""

import base64
import json
import time
from pathlib import Path

from src.codex_cli_auth import (
    CODEX_CLI_OAUTH_BASE_URL,
    CODEX_CLI_VERSION,
    CODEX_ORIGINATOR,
    CodexCliAuthManager,
    _CODEX_RESPONSES_API_REQUEST_KEYS,
    build_codex_user_agent,
    convert_codex_responses_body_to_chat,
    convert_codex_responses_sse_to_chat,
    ensure_usage_in_upstream_response,
    is_chat_completions_path,
    prepare_codex_responses_body,
    read_openai_base_url_from_codex_config,
    resolve_codex_base_url,
    resolve_codex_outbound_url,
)


def _make_jwt(payload: dict) -> str:
    header = base64.urlsafe_b64encode(b'{"alg":"none"}').decode().rstrip("=")
    body = base64.urlsafe_b64encode(json.dumps(payload).encode()).decode().rstrip("=")
    return f"{header}.{body}.sig"


def test_build_headers_fingerprint(monkeypatch, tmp_path: Path):
    monkeypatch.setenv("CODEX_HOME", str(tmp_path / "codex"))
    (tmp_path / "codex").mkdir()
    (tmp_path / "codex" / "installation_id").write_text("install-fixed", encoding="utf-8")

    mgr = CodexCliAuthManager()
    headers = mgr.build_full_headers(
        host="chatgpt.com",
        access_token="tok-abc",
        account_id="acct-1",
        is_fedramp_account=False,
        session_id="sess-1",
        thread_id="thread-1",
        request_id="request-1",
        stream=True,
    )
    d = dict(headers)
    assert d["originator"] == CODEX_ORIGINATOR
    assert d["version"] == CODEX_CLI_VERSION
    assert d["Authorization"] == "Bearer tok-abc"
    assert d["ChatGPT-Account-ID"] == "acct-1"
    assert d["Accept"] == "text/event-stream"
    assert d["session-id"] == "sess-1"
    assert d["thread-id"] == "thread-1"
    assert d["x-client-request-id"] == "request-1"
    assert d["User-Agent"].startswith(f"{CODEX_ORIGINATOR}/{CODEX_CLI_VERSION} ")
    assert build_codex_user_agent().startswith(f"{CODEX_ORIGINATOR}/{CODEX_CLI_VERSION} ")
    assert "x-codex-exclude" not in d
    assert "x-codex-exclude-stream-fields" not in d
    assert "x-codex-beta-features" not in d
    assert "x-codex-routing-hint" not in d
    assert "x-codex-window-id" not in d
    assert "x-codex-turn-metadata" not in d


def test_build_headers_responses_fingerprint(monkeypatch, tmp_path: Path):
    """校验 /v1/responses 出站补齐的 6 个头取值，以及 x-client-request-id 仍用传入的 request_id。"""
    monkeypatch.setenv("CODEX_HOME", str(tmp_path / "codex"))
    (tmp_path / "codex").mkdir()
    (tmp_path / "codex" / "installation_id").write_text("install-fixed", encoding="utf-8")

    mgr = CodexCliAuthManager()
    headers = mgr.build_full_headers(
        host="chatgpt.com",
        access_token="tok-abc",
        account_id="acct-1",
        is_fedramp_account=False,
        session_id="sess-1",
        thread_id="thread-1",
        request_id="request-1",
        stream=True,
        forward_model=" gpt-6.3-astra ",
        turn_id="turn-9",
        include_responses_headers=True,
        include_turn_metadata=True,
    )
    d = dict(headers)
    assert d["x-codex-exclude"] == "tools,usage.attribution"
    assert d["x-codex-exclude-stream-fields"] == "delta.sequence_number,reasoning.added.encrypted_content"
    assert d["x-codex-beta-features"] == "remote_compaction_v2"
    assert d["x-codex-routing-hint"] == "model=gpt-6.3-astra"
    assert d["x-codex-window-id"] == "sess-1"
    assert d["x-client-request-id"] == "request-1"
    assert json.loads(d["x-codex-turn-metadata"]) == {
        "installation_id": "install-fixed",
        "session_id": "sess-1",
        "thread_id": "thread-1",
        "turn_id": "turn-9",
        "window_id": "sess-1",
        "request_kind": "turn",
    }


def test_build_headers_search_only_turn_metadata(monkeypatch, tmp_path: Path):
    """校验 /alpha/search 只补 x-codex-turn-metadata，不带 responses 那 5 个头。"""
    monkeypatch.setenv("CODEX_HOME", str(tmp_path / "codex"))
    (tmp_path / "codex").mkdir()
    (tmp_path / "codex" / "installation_id").write_text("install-fixed", encoding="utf-8")

    mgr = CodexCliAuthManager()
    headers = mgr.build_full_headers(
        host="chatgpt.com",
        access_token="tok-abc",
        account_id="acct-1",
        is_fedramp_account=False,
        session_id="sess-1",
        thread_id="thread-1",
        request_id="request-1",
        stream=True,
        forward_model="gpt-6.3-astra",
        turn_id="turn-9",
        include_responses_headers=False,
        include_turn_metadata=True,
    )
    d = dict(headers)
    assert "x-codex-exclude" not in d
    assert "x-codex-exclude-stream-fields" not in d
    assert "x-codex-beta-features" not in d
    assert "x-codex-routing-hint" not in d
    assert "x-codex-window-id" not in d
    meta = json.loads(d["x-codex-turn-metadata"])
    assert meta["installation_id"] == "install-fixed"
    assert meta["request_kind"] == "turn"


def test_build_headers_routing_hint_omitted_without_model(monkeypatch, tmp_path: Path):
    """校验模型名为空白、session 为空时不发 routing-hint、window-id 和 turn-metadata。"""
    monkeypatch.setenv("CODEX_HOME", str(tmp_path / "codex"))
    (tmp_path / "codex").mkdir()

    mgr = CodexCliAuthManager()
    headers = mgr.build_full_headers(
        host="chatgpt.com",
        access_token="tok-abc",
        account_id="acct-1",
        is_fedramp_account=False,
        session_id="",
        thread_id="thread-1",
        request_id="request-1",
        stream=True,
        forward_model="  ",
        include_responses_headers=True,
        include_turn_metadata=False,
    )
    d = dict(headers)
    assert "x-codex-routing-hint" not in d
    assert "x-codex-window-id" not in d
    assert "x-codex-turn-metadata" not in d
    assert d["x-codex-exclude"] == "tools,usage.attribution"


def test_prompt_cache_affinity_reuses_only_same_account_and_key():
    mgr = CodexCliAuthManager()

    first = mgr.get_or_create_session_thread(
        account_id="account-1",
        prompt_cache_key="cache-1",
    )
    repeated = mgr.get_or_create_session_thread(
        account_id="account-1",
        prompt_cache_key="cache-1",
    )
    different_account = mgr.get_or_create_session_thread(
        account_id="account-2",
        prompt_cache_key="cache-1",
    )
    different_key = mgr.get_or_create_session_thread(
        account_id="account-1",
        prompt_cache_key="cache-2",
    )

    assert repeated == first
    assert different_account != first
    assert different_key != first
    affinity = mgr._prompt_cache_affinity[("account-1", "cache-1")]
    assert affinity.session_id == first[0]
    assert affinity.thread_id == first[1]
    assert affinity.last_used_at > 0


def test_build_client_metadata_fills_outer_turn_fields(monkeypatch):
    mgr = CodexCliAuthManager()
    monkeypatch.setattr(mgr, "get_or_create_installation_id", lambda: "installation-1")
    nested_metadata = json.dumps(
        {
            "thread_id": "nested-thread",
            "turn_id": "nested-turn",
            "window_id": "nested-window",
        }
    )

    metadata = mgr.build_client_metadata(
        session_id="session-1",
        thread_id="thread-1",
        incoming_client_metadata={
            "x-codex-turn-metadata": nested_metadata,
            "custom": "preserved",
        },
        fallback_turn_id="request-1",
    )

    assert metadata == {
        "x-codex-turn-metadata": nested_metadata,
        "custom": "preserved",
        "session_id": "session-1",
        "thread_id": "thread-1",
        "x-codex-installation-id": "installation-1",
        "x-codex-window-id": "session-1",
        "turn_id": "nested-turn",
    }


def test_build_client_metadata_uses_request_id_when_nested_turn_id_is_missing(monkeypatch):
    mgr = CodexCliAuthManager()
    monkeypatch.setattr(mgr, "get_or_create_installation_id", lambda: "installation-1")

    metadata = mgr.build_client_metadata(
        session_id="session-1",
        thread_id="thread-1",
        incoming_client_metadata={
            "x-codex-turn-metadata": json.dumps({"thread_id": "nested-thread"}),
        },
        fallback_turn_id="request-1",
    )

    assert metadata["turn_id"] == "request-1"
    assert metadata["thread_id"] == "thread-1"
    assert metadata["x-codex-window-id"] == "session-1"


def test_resolve_snapshot_and_refresh_threshold(monkeypatch, tmp_path: Path):
    codex_home = tmp_path / "codex"
    codex_home.mkdir()
    monkeypatch.setenv("CODEX_HOME", str(codex_home))

    exp = int(time.time()) + 3600
    access = _make_jwt({
        "exp": exp,
        "https://api.openai.com/auth": {
            "chatgpt_account_id": "acct-from-jwt",
            "chatgpt_account_is_fedramp": False,
        },
    })
    auth = {
        "auth_mode": "chatgpt",
        "tokens": {
            "id_token": access,
            "access_token": access,
            "refresh_token": "refresh-1",
            "account_id": "acct-file",
        },
        "last_refresh": "2026-01-01T00:00:00Z",
    }
    (codex_home / "auth.json").write_text(json.dumps(auth), encoding="utf-8")

    mgr = CodexCliAuthManager()
    snap = mgr.resolve_snapshot(refresh_if_needed=False)
    assert snap is not None
    assert snap.access_token == access
    assert snap.account_id in {"acct-file", "acct-from-jwt"}
    assert snap.refresh_token == "refresh-1"

    status = mgr.inspect_local_token(refresh_if_needed=False)
    assert status["available"] is True
    assert status["path"].endswith("auth.json")


def test_resolve_snapshot_uses_explicit_oauth_home(monkeypatch, tmp_path: Path):
    """显式 oauth_home 必须读该目录的 auth.json，而不是全局 CODEX_HOME。"""
    default_home = tmp_path / "codex-default"
    explicit_home = tmp_path / "codex-explicit"
    default_home.mkdir()
    explicit_home.mkdir()
    monkeypatch.setenv("CODEX_HOME", str(default_home))

    default_exp = int(time.time()) + 3600
    explicit_exp = int(time.time()) + 7200
    default_access = _make_jwt({
        "exp": default_exp,
        "https://api.openai.com/auth": {"chatgpt_account_id": "acct-default"},
    })
    explicit_access = _make_jwt({
        "exp": explicit_exp,
        "https://api.openai.com/auth": {"chatgpt_account_id": "acct-explicit"},
    })
    (default_home / "auth.json").write_text(json.dumps({
        "auth_mode": "chatgpt",
        "tokens": {
            "id_token": default_access,
            "access_token": default_access,
            "refresh_token": "refresh-default",
            "account_id": "acct-default",
        },
    }), encoding="utf-8")
    (explicit_home / "auth.json").write_text(json.dumps({
        "auth_mode": "chatgpt",
        "tokens": {
            "id_token": explicit_access,
            "access_token": explicit_access,
            "refresh_token": "refresh-explicit",
            "account_id": "acct-explicit",
        },
    }), encoding="utf-8")

    mgr = CodexCliAuthManager()
    snap = mgr.resolve_snapshot(refresh_if_needed=False, oauth_home=str(explicit_home))
    assert snap is not None
    assert snap.access_token == explicit_access
    assert snap.refresh_token == "refresh-explicit"
    status = mgr.inspect_local_token(refresh_if_needed=False, oauth_home=str(explicit_home))
    assert str(explicit_home) in status["path"]
    assert "codex-default" not in status["path"]


def test_fetch_usage_and_inspect_pass_oauth_home(monkeypatch):
    """fetch_usage 和 inspect_local_token 要把 oauth_home 传给 resolve_snapshot。"""
    seen = []

    def fake_resolve(self, *, refresh_if_needed=True, oauth_home=None):
        seen.append(oauth_home)
        return None

    monkeypatch.setattr(CodexCliAuthManager, "resolve_snapshot", fake_resolve)
    mgr = CodexCliAuthManager()
    status = mgr.inspect_local_token(oauth_home="/explicit/codex")
    assert status["available"] is False
    assert seen[-1] == "/explicit/codex"
    try:
        mgr.fetch_usage(oauth_home="/explicit/usage")
    except RuntimeError:
        pass
    assert "/explicit/usage" in seen


def test_prepare_chat_to_responses_body():
    body = json.dumps({
        "model": "gpt-client",
        "stream": True,
        "max_tokens": 128,
        "temperature": 0.2,
        "reasoning_effort": "xhigh",
        "verbosity": "low",
        "messages": [
            {"role": "system", "content": "be helpful"},
            {"role": "user", "content": "hi"},
        ],
    })
    prepared = prepare_codex_responses_body(
        body,
        forward_model="gpt-5.4",
        session_id="s1",
        thread_id="t1",
        client_metadata={"session_id": "s1", "thread_id": "t1"},
    )
    payload = json.loads(prepared.body_json)
    assert prepared.stream is True
    assert payload["model"] == "gpt-5.4"
    assert payload["instructions"] == "be helpful"
    assert payload["store"] is False
    assert payload["stream"] is True
    assert payload["client_metadata"]["session_id"] == "s1"
    assert any(item.get("role") == "user" for item in payload["input"])
    assert set(payload.keys()) <= _CODEX_RESPONSES_API_REQUEST_KEYS
    assert "max_tokens" not in payload
    assert "max_output_tokens" not in payload
    assert "temperature" not in payload
    # Mapped aliases (not unmappable):
    assert payload["reasoning"]["effort"] == "xhigh"
    assert payload["text"]["verbosity"] == "low"
    assert "reasoning_effort" not in {u.field for u in prepared.unmappable}
    assert "verbosity" not in {u.field for u in prepared.unmappable}
    fields = {u.field for u in prepared.unmappable}
    assert "max_tokens" in fields
    assert "temperature" in fields
    assert any(u.decision.startswith("B:") for u in prepared.unmappable if u.field == "max_tokens")
    # Log lines stay short
    for line in prepared.warning_messages():
        assert "source=codex-rs" not in line
        assert len(line) < 160


def test_prepare_chat_content_and_tools_use_responses_shapes():
    body = {
        "model": "m",
        "messages": [
            {
                "role": "user",
                "content": [
                    {"type": "text", "text": "Describe this"},
                    {
                        "type": "image_url",
                        "image_url": {"url": "https://example.com/a.png", "detail": "high"},
                    },
                ],
            },
            {
                "role": "assistant",
                "content": "I will inspect it",
                "tool_calls": [
                    {
                        "id": "call_1",
                        "type": "function",
                        "function": {"name": "inspect", "arguments": "{}"},
                    }
                ],
            },
            {"role": "tool", "tool_call_id": "call_1", "content": "done"},
        ],
    }
    prepared = prepare_codex_responses_body(
        body,
        forward_model="gpt-5.4",
        session_id="s",
        thread_id="t",
        client_metadata={"session_id": "s"},
    )
    payload = json.loads(prepared.body_json)

    user_content = payload["input"][0]["content"]
    assert user_content[0] == {"type": "input_text", "text": "Describe this"}
    assert user_content[1] == {
        "type": "input_image",
        "image_url": "https://example.com/a.png",
        "detail": "high",
    }
    assert payload["input"][1] == {
        "role": "assistant",
        "content": [{"type": "output_text", "text": "I will inspect it"}],
    }
    assert payload["input"][2] == {
        "type": "function_call",
        "call_id": "call_1",
        "name": "inspect",
        "arguments": "{}",
    }
    assert payload["input"][3] == {
        "type": "function_call_output",
        "call_id": "call_1",
        "output": "done",
    }


def test_prepare_responses_passthrough():
    body = {
        "model": "m1",
        "input": [{
            "role": "user",
            "content": [{"type": "input_text", "text": "x"}],
        }],
        "stream": False,
        "max_output_tokens": 256,
        "temperature": 0.7,
        "reasoning": {"effort": "medium"},
    }
    prepared = prepare_codex_responses_body(
        body,
        forward_model="m2",
        session_id="s",
        thread_id="t",
        client_metadata={"session_id": "s"},
    )
    payload = json.loads(prepared.body_json)
    assert prepared.stream is False
    assert payload["model"] == "m2"
    assert payload["store"] is False
    assert payload["client_metadata"]["session_id"] == "s"
    assert set(payload.keys()) <= _CODEX_RESPONSES_API_REQUEST_KEYS
    assert "max_output_tokens" not in payload
    assert payload["reasoning"] == {"effort": "medium"}
    assert payload["input"][0]["content"] == [{"type": "input_text", "text": "x"}]
    assert any(u.field == "max_output_tokens" for u in prepared.unmappable)


def test_stream_options_include_usage_decision_b():
    """include_usage: unmappable report + omit on request; flag for response side."""
    body = {
        "model": "m",
        "messages": [{"role": "user", "content": "hi"}],
        "stream": True,
        "stream_options": {"include_usage": True},
    }
    prepared = prepare_codex_responses_body(
        body,
        forward_model="gpt-5.4",
        session_id="s",
        thread_id="t",
        client_metadata={"session_id": "s"},
    )
    payload = json.loads(prepared.body_json)
    assert "stream_options" not in payload
    assert prepared.include_usage is True
    assert any(u.field == "stream_options.include_usage" for u in prepared.unmappable)

    body2 = {
        "model": "m",
        "input": [{"role": "user", "content": "hi"}],
        "stream": True,
        "stream_options": {
            "include_usage": True,
            "reasoning_summary_delivery": "sequential_cutoff",
        },
    }
    prepared2 = prepare_codex_responses_body(
        body2,
        forward_model="gpt-5.4",
        session_id="s",
        thread_id="t",
        client_metadata={"session_id": "s"},
    )
    payload2 = json.loads(prepared2.body_json)
    assert payload2["stream_options"] == {"reasoning_summary_delivery": "sequential_cutoff"}
    assert prepared2.include_usage is True


def test_convert_chat_tools_to_responses_top_level_name():
    """Match create_tools_json_for_responses_api_includes_top_level_name shape."""
    body = {
        "model": "m",
        "messages": [{"role": "user", "content": "hi"}],
        "tools": [
            {
                "type": "function",
                "function": {
                    "name": "demo",
                    "description": "A demo tool",
                    "parameters": {
                        "type": "object",
                        "properties": {"foo": {"type": "string"}},
                    },
                    "extra_keep": "still-here",
                },
            }
        ],
        "tool_choice": {"type": "function", "function": {"name": "demo"}},
    }
    prepared = prepare_codex_responses_body(
        body,
        forward_model="gpt-5.4",
        session_id="s",
        thread_id="t",
        client_metadata={"session_id": "s"},
    )
    payload = json.loads(prepared.body_json)
    assert payload["tools"][0]["name"] == "demo"
    assert payload["tools"][0]["description"] == "A demo tool"
    assert payload["tools"][0]["extra_keep"] == "still-here"
    assert "function" not in payload["tools"][0]
    assert payload["tool_choice"] == {"type": "function", "name": "demo"}


def test_ensure_usage_in_upstream_response():
    body, warns = ensure_usage_in_upstream_response(
        b'data: {"type":"response.completed","response":{"usage":{"total_tokens":3}}}\n\n',
        include_usage=True,
        stream=True,
    )
    assert warns == []
    assert b"usage" in body

    _, warns2 = ensure_usage_in_upstream_response(
        b'data: {"type":"response.completed","response":{}}\n\n',
        include_usage=True,
        stream=True,
    )
    assert warns2 and "no usage" in warns2[0]


def test_legacy_chat_response_is_converted_from_responses_json():
    response = {
        "id": "resp_1",
        "model": "gpt-5.4",
        "created_at": 1710000000,
        "status": "completed",
        "output": [
            {
                "type": "message",
                "role": "assistant",
                "content": [{"type": "output_text", "text": "hello"}],
            }
        ],
        "usage": {"input_tokens": 4, "output_tokens": 2, "total_tokens": 6},
    }

    result = convert_codex_responses_body_to_chat(response)

    assert result["object"] == "chat.completion"
    assert result["id"] == "resp_1"
    assert result["choices"][0]["message"]["content"] == "hello"
    assert result["choices"][0]["finish_reason"] == "stop"
    assert result["usage"] == {
        "prompt_tokens": 4,
        "completion_tokens": 2,
        "total_tokens": 6,
    }


def test_legacy_chat_stream_is_converted_from_responses_sse():
    assert is_chat_completions_path("/v1/chat/completions?x=1") is True
    assert is_chat_completions_path("/v1/responses") is False

    body = (
        'event: response.created\n'
        'data: {"type":"response.created","response":{"id":"resp_1","model":"gpt-5.4","created_at":1710000000}}\n\n'
        'event: response.output_text.delta\n'
        'data: {"type":"response.output_text.delta","delta":"hel"}\n\n'
        'event: response.output_text.delta\n'
        'data: {"type":"response.output_text.delta","delta":"lo"}\n\n'
        'event: response.completed\n'
        'data: {"type":"response.completed","response":{"id":"resp_1","model":"gpt-5.4","status":"completed","usage":{"input_tokens":4,"output_tokens":2,"total_tokens":6}}}\n\n'
        'data: [DONE]\n\n'
    )

    converted = convert_codex_responses_sse_to_chat(body, include_usage=True).decode()
    assert '"object":"chat.completion.chunk"' in converted
    assert '"content":"hel"' in converted
    assert '"content":"lo"' in converted
    assert '"finish_reason":"stop"' in converted
    assert '"prompt_tokens":4' in converted
    assert converted.endswith("data: [DONE]\n\n")


def test_resolve_codex_outbound_url_uses_responses_for_both_public_protocols():
    base = "http://127.0.0.1:48787/v1"
    assert resolve_codex_outbound_url(base, "/v1/responses") == "http://127.0.0.1:48787/v1/responses"
    assert resolve_codex_outbound_url(base, "/v1/chat/completions") == "http://127.0.0.1:48787/v1/responses"
    assert resolve_codex_outbound_url(f"{base}/responses", "/v1/chat/completions") == "http://127.0.0.1:48787/v1/responses"


def test_resolve_codex_outbound_url():
    assert resolve_codex_outbound_url("https://chatgpt.com/backend-api/codex").endswith("/responses")
    assert resolve_codex_outbound_url("https://chatgpt.com/backend-api/codex/responses").endswith(
        "/responses"
    )
    assert resolve_codex_outbound_url("http://127.0.0.1:48787/v1") == "http://127.0.0.1:48787/v1/responses"


def test_openai_base_url_from_codex_config(monkeypatch, tmp_path: Path):
    codex_home = tmp_path / "codex"
    codex_home.mkdir()
    monkeypatch.setenv("CODEX_HOME", str(codex_home))

    assert read_openai_base_url_from_codex_config() is None
    assert resolve_codex_base_url() == CODEX_CLI_OAUTH_BASE_URL

    (codex_home / "config.toml").write_text(
        'model = "gpt-5.4"\n'
        'openai_base_url = "http://127.0.0.1:48787/v1"\n'
        "\n"
        "[features]\n"
        "memories = true\n"
        'openai_base_url = "http://should-not-use"\n',
        encoding="utf-8",
    )
    assert read_openai_base_url_from_codex_config() == "http://127.0.0.1:48787/v1"
    assert resolve_codex_base_url() == "http://127.0.0.1:48787/v1"
    assert resolve_codex_outbound_url(None) == "http://127.0.0.1:48787/v1/responses"

    (codex_home / "config.toml").write_text('openai_base_url = ""\n', encoding="utf-8")
    assert read_openai_base_url_from_codex_config() is None
    assert resolve_codex_base_url() == CODEX_CLI_OAUTH_BASE_URL
