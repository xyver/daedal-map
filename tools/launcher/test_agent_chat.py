"""No network or provider credentials required."""
import json
from pathlib import Path
import sys
import threading
from uuid import uuid4

import pytest

sys.path.insert(0, str(Path(__file__).resolve().parent))
import agent_chat as chat

SERVERS = {"mapping": "http://127.0.0.1:7123/mcp/mapping"}


@pytest.mark.parametrize("provider", chat.PROVIDERS)
def test_session_config_is_scoped_to_mapping(provider):
    sid = str(uuid4())
    args = chat._command(provider, "exe", SERVERS, sid)
    assert sid in args
    assert "get_map_state" in " ".join(args)
    assert "get_catalog" not in " ".join(args)
    if provider == "Codex":
        assert "--ignore-user-config" in args
        assert "read-only" in args
        assert "shell_tool" in args and "apps" in args
        assert "--trust" not in args
    else:
        assert "--strict-mcp-config" in args
        assert args[args.index("--tools") + 1] == ""
        assert json.loads(args[args.index("--mcp-config") + 1]) == {
            "mcpServers": {"mapping": {"type": "http", "url": SERVERS["mapping"]}}}


@pytest.mark.parametrize("url", ["https://app.daedalmap.com/mcp/mapping",
                                 "http://127.0.0.1:7000/mcp/mapping#x",
                                 "http://127.0.0.1:7000/mcp/research",
                                 "http://127.0.0.1:7000@host/mcp/mapping",
                                 "http://127.0.0.1:65536/mcp/mapping"])
def test_local_only(url):
    with pytest.raises(ValueError):
        chat._command("Claude", "exe", {"mapping": url}, "")


def fake_cli(monkeypatch, events):
    script = "import sys;assert sys.stdin.read().strip()=='test';print(" + repr(
        "\n".join(json.dumps(event) for event in events)) + ")"
    monkeypatch.setattr(chat, "_command", lambda *_: [sys.executable, "-c", script])
    monkeypatch.setattr(chat, "find_cli", lambda *_: sys.executable)
    monkeypatch.setattr(chat, "login_status", lambda *_: "Signed in")


@pytest.mark.parametrize("provider", chat.PROVIDERS)
def test_event_stream_omits_tool_payloads(monkeypatch, tmp_path, provider):
    sid = str(uuid4())
    if provider == "Codex":
        events = [{"type": "thread.started", "thread_id": sid},
                  {"type": "item.started", "item": {"type": "mcp_tool_call", "tool": "get_map_state"}},
                  {"type": "item.completed", "item": {"type": "mcp_tool_call", "result": "private"}},
                  {"type": "item.completed", "item": {"type": "agent_message", "text": "Ready"}},
                  {"type": "turn.completed"}]
    else:
        events = [{"type": "system", "session_id": sid},
                  {"type": "assistant", "message": {"content": [
                      {"type": "tool_use", "name": "get_map_state", "input": "private"}]}},
                  {"type": "assistant", "message": {"content": [{"type": "text", "text": "Ready"}]}},
                  {"type": "result", "result": "Ready", "is_error": False}]
    fake_cli(monkeypatch, events)
    received = []
    assert chat.run_turn(provider, "test", SERVERS, tmp_path, lambda *args: received.append(args),
                         threading.Event()) == sid
    assert received == [("activity", "get_map_state"), ("text", "Ready")]


def test_provider_error_does_not_echo_diagnostics(monkeypatch, tmp_path):
    fake_cli(monkeypatch, [{"type": "turn.failed", "error": {"message": "401 private"}}])
    with pytest.raises(RuntimeError, match="sign in") as caught:
        chat.run_turn("Codex", "test", SERVERS, tmp_path, lambda *_: None, threading.Event())
    assert "private" not in str(caught.value)


def test_credentials_not_passed_to_child(monkeypatch):
    for key in ("ANTHROPIC_API_KEY", "OPENAI_API_KEY", "CODEX_API_KEY"):
        monkeypatch.setenv(key, "private")
        assert key not in chat._env()


def test_cancel_before_launch(monkeypatch, tmp_path):
    monkeypatch.setattr(chat, "find_cli", lambda *_: "unreachable")
    cancel = threading.Event()
    cancel.set()
    with pytest.raises(RuntimeError, match="stopped"):
        chat.run_turn("Claude", "test", SERVERS, tmp_path, lambda *_: None, cancel)
