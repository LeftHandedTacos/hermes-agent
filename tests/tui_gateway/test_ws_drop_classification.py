"""Tests for ADR-0048 connection-integrity-first WS-drop classification and teardown."""

from __future__ import annotations

import asyncio
import json
import threading
from types import SimpleNamespace

import pytest

from persistence.sqlite._state.common import is_automatic_end_reason
from tui_gateway import server
from tui_gateway import ws as ws_mod


def _run_send_failure_ws(monkeypatch, exc_factory, *, fail_on_id: str | None = "r1"):
    """Drive handle_ws so server->client reply send fails with *exc_factory()*.

    Returns (captured_end_reasons, created_transports, caplog-safe teardown list).
    """
    monkeypatch.setattr(server, "_WS_ORPHAN_REAP_GRACE_S", 0)
    monkeypatch.setattr(
        server,
        "dispatch",
        lambda req, transport: {"jsonrpc": "2.0", "id": req.get("id"), "result": {"ok": True}},
    )
    teardowns: list[tuple[object, str]] = []
    monkeypatch.setattr(
        server,
        "_close_sessions_for_transport",
        lambda transport, end_reason="ws_disconnect": (
            teardowns.append((transport, end_reason)),
            (0, 0),
        )[1],
    )
    created: list[ws_mod.WSTransport] = []
    real_transport = ws_mod.WSTransport
    monkeypatch.setattr(
        ws_mod,
        "WSTransport",
        lambda ws, loop, **kw: created.append(real_transport(ws, loop, **kw)) or created[-1],
    )
    inbound: asyncio.Queue = asyncio.Queue()
    if fail_on_id is not None:
        inbound.put_nowait({"jsonrpc": "2.0", "id": fail_on_id, "method": "probe.ping", "params": {}})

    class FakeWS:
        async def accept(self):
            pass

        async def send_text(self, line):
            frame = json.loads(line)
            if fail_on_id is None or frame.get("id") == fail_on_id:
                raise exc_factory()

        async def receive_text(self):
            item = await inbound.get()
            if item is None:
                raise ws_mod._WebSocketDisconnect()
            return json.dumps(item)

        async def close(self, code=1000):
            pass

    if fail_on_id is not None:
        inbound.put_nowait(None)

    asyncio.run(ws_mod.handle_ws(FakeWS()))
    return teardowns, created


def test_ws_send_disconnect_classified_at_transport_and_passed_to_teardown(monkeypatch, caplog):
    """Signature 1a: server->client WebSocketDisconnect classifies as ws_client_disconnect,
    never as managed_worker_failed or an unclassified ws_disconnect."""
    with caplog.at_level("WARNING", logger="tui_gateway.ws"):
        teardowns, created = _run_send_failure_ws(
            monkeypatch, lambda: ws_mod._WebSocketDisconnect(code=1006)
        )

    assert len(created) == 1
    transport = created[0]
    assert transport.closed is True
    assert transport.send_failure_reason == "ws_client_disconnect"
    assert transport.is_client_disconnect is True
    assert len(teardowns) == 1
    assert teardowns[0][1] == "ws_client_disconnect"
    assert "ws send failed" in caplog.text
    assert "ws_client_disconnect" in caplog.text


@pytest.mark.parametrize(
    ("exc_factory", "expected_transport_reason", "expected_end_reason"),
    [
        (lambda: TimeoutError("socket stalled"), "ws_send_deadline", "ws_send_deadline"),
        (lambda: ConnectionResetError("peer reset"), "ws_client_disconnect", "ws_client_disconnect"),
        (lambda: RuntimeError("unexpected transport error"), "ws_send_error", "ws_send_failed"),
    ],
)
def test_ws_send_failure_variants_carry_distinct_classifications(
    monkeypatch, exc_factory, expected_transport_reason, expected_end_reason
):
    teardowns, created = _run_send_failure_ws(monkeypatch, exc_factory)
    assert created[0].send_failure_reason == expected_transport_reason
    assert teardowns[0][1] == expected_end_reason


def test_normal_receive_disconnect_keeps_ws_disconnect_end_reason(monkeypatch):
    """Control: a plain receive-side WebSocketDisconnect with no send failure keeps ws_disconnect."""
    monkeypatch.setattr(server, "_WS_ORPHAN_REAP_GRACE_S", 0)
    teardowns: list[tuple[object, str]] = []
    monkeypatch.setattr(
        server,
        "_close_sessions_for_transport",
        lambda transport, end_reason="ws_disconnect": (
            teardowns.append((transport, end_reason)),
            (0, 0),
        )[1],
    )
    created: list[ws_mod.WSTransport] = []
    real_transport = ws_mod.WSTransport
    monkeypatch.setattr(
        ws_mod,
        "WSTransport",
        lambda ws, loop, **kw: created.append(real_transport(ws, loop, **kw)) or created[-1],
    )

    class FakeWS:
        async def accept(self):
            pass

        async def send_text(self, line):
            pass

        async def receive_text(self):
            raise ws_mod._WebSocketDisconnect(code=1000)

        async def close(self, code=1000):
            pass

    asyncio.run(ws_mod.handle_ws(FakeWS()))
    assert created[0].send_failure_reason is None
    assert created[0].is_client_disconnect is False
    assert teardowns[0][1] == "ws_disconnect"


def test_send_failed_exception_carries_reason_and_classification():
    err = ws_mod._SendFailed("send_failed_after_response", classification="ws_client_disconnect")
    assert err.reason == "send_failed_after_response"
    assert err.classification == "ws_client_disconnect"


def test_ws_send_disconnect_detaches_non_sidecar_to_orphan_reaper_with_force_reap_bound(monkeypatch):
    """FR-MWL-1/2/3: a non-sidecar session on a send-failed transport detaches -> grace ->
    client-gone interrupt -> force-reap with end_reason='ws_orphan_reap' (never managed_worker_failed)."""
    timers = []

    class FakeTimer:
        def __init__(self, delay, callback):
            self.delay = delay
            self.callback = callback
            self.daemon = False
            timers.append(self)

        def start(self):
            pass

        def cancel(self):
            pass

    interrupted = []
    torn_down = []
    transport = SimpleNamespace(_closed=True, send_failure_reason="ws_client_disconnect")
    session = {
        "transport": transport,
        "close_on_disconnect": False,
        "running": True,
        "history_lock": threading.Lock(),
        "history": [],
        "session_key": "stored-sid",
    }
    monkeypatch.setattr(server, "_sessions", {"sid-orphan": session})
    monkeypatch.setattr(server, "_pending_ws_reaps", {})
    monkeypatch.setattr(server.threading, "Timer", FakeTimer)
    monkeypatch.setattr(server, "_WS_ORPHAN_REAP_GRACE_S", 1.0)
    monkeypatch.setattr(server, "_WS_ORPHAN_ACTIVITY_STALE_S", 0.0)
    monkeypatch.setattr(server, "_WS_ORPHAN_INTERRUPT_REAP_POLL_S", 0.5)
    monkeypatch.setattr(server, "_WS_ORPHAN_INTERRUPT_REAP_MAX_POLLS", 2)
    monkeypatch.setattr(server, "_session_has_active_delegations", lambda *a: False)
    monkeypatch.setattr(
        server,
        "_interrupt_session_turn",
        lambda sid, s, *, request_id=None, orphan=False: (
            interrupted.append((sid, request_id, orphan)),
            False,
        )[1],
    )
    monkeypatch.setattr(
        server,
        "_teardown_popped_session",
        lambda claimed, *, end_reason="tui_close": torn_down.append((claimed, end_reason)) or True,
    )

    reaped, detached = server._close_sessions_for_transport(transport)
    assert (reaped, detached) == (0, 1)
    assert session["transport"] is server._detached_ws_transport
    assert session["_ws_disconnect_reason"] == "ws_client_disconnect"
    assert len(timers) == 1

    # Poll 1: issues client-gone interrupt once, reschedules
    timers.pop(0).callback()
    assert interrupted == [("sid-orphan", "client-gone-sid-orphan", True)]
    assert torn_down == []
    assert len(timers) == 1

    # Poll 2: still running -> reschedules up to bound
    timers.pop(0).callback()
    assert len(interrupted) == 1
    assert torn_down == []
    assert len(timers) == 1

    # Poll 3 (> MAX_POLLS=2): force-reaps with distinct ws_orphan_reap end reason
    timers.pop(0).callback()
    assert "sid-orphan" not in server._sessions
    assert torn_down == [(session, "ws_orphan_reap")]
    assert torn_down[0][1] != "managed_worker_failed"


class _FakeTransport:
    def __init__(self, *, closed: bool, send_failure_reason: str | None = None):
        self._closed = closed
        self.send_failure_reason = send_failure_reason


def test_ws_send_disconnect_spares_session_with_second_live_client_fanout(monkeypatch):
    """FR-MWL-5: dropping one WS with send_failure_reason must not tear down a session
    that still has another live viewer attached."""
    live_transport = _FakeTransport(closed=False, send_failure_reason=None)
    dead_transport = _FakeTransport(closed=True, send_failure_reason="ws_client_disconnect")
    reaps = []
    teardowns = []
    session = {
        "transport": dead_transport,
        "viewers": {dead_transport: 1.0, live_transport: 2.0},
        "close_on_disconnect": False,
        "running": True,
        "history_lock": threading.Lock(),
        "session_key": "shared-sid",
    }
    monkeypatch.setattr(server, "_sessions", {"shared": session})
    monkeypatch.setattr(server, "_pending_ws_reaps", {})
    monkeypatch.setattr(server, "_schedule_ws_orphan_reap", lambda sid: reaps.append(sid))
    monkeypatch.setattr(
        server,
        "_teardown_popped_session",
        lambda claimed, *, end_reason="tui_close": teardowns.append((claimed, end_reason)) or True,
    )

    reaped, detached = server._close_sessions_for_transport(dead_transport)
    assert (reaped, detached) == (0, 0)
    assert "shared" in server._sessions
    assert session["transport"] is live_transport
    assert reaps == []
    assert teardowns == []


def test_close_sessions_for_transport_classifies_sidecar_teardown_end_reason(monkeypatch):
    """FR-MWL-2: close_on_disconnect teardown derives the distinct end reason from transport classification."""
    torn_down = []
    dead_transport = _FakeTransport(closed=True, send_failure_reason="ws_client_disconnect")
    session = {
        "transport": dead_transport,
        "close_on_disconnect": True,
        "running": True,
        "history_lock": threading.Lock(),
        "session_key": "sidecar-sid",
    }
    monkeypatch.setattr(server, "_sessions", {"sidecar": session})
    monkeypatch.setattr(
        server,
        "_teardown_popped_session",
        lambda claimed, *, end_reason="tui_close": torn_down.append((claimed["_sid"], end_reason)) or True,
    )

    reaped, detached = server._close_sessions_for_transport(dead_transport)
    assert (reaped, detached) == (1, 0)
    assert torn_down == [("sidecar", "ws_client_disconnect")]


def test_ws_send_failure_end_reasons_are_automatic_cleanup_reasons():
    """Distinct WS send-failure end reasons are treated as automatic cleanup, not deliberate close."""
    for reason in ("ws_client_disconnect", "ws_send_deadline", "ws_send_failed"):
        assert reason in server._AUTOMATIC_SESSION_END_REASONS
        assert is_automatic_end_reason(reason), reason
