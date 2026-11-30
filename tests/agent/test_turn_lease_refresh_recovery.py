"""Tests for ADR-0048 turn-lease refresh interrupt + release observability (AC-1, AC-3, FR-MWL-4)."""

from __future__ import annotations

import logging
import time
from types import SimpleNamespace

import pytest

from agent.runtime_session_store import RuntimeSessionStore, WorkerPersistenceError
from agent.turn_facade_lease import LEASE_TTL_SECONDS, DurableTurnLease


class _FailingLeaseDb:
    def __init__(self, *, refresh_result=True, refresh_exc=None, release_exc=None):
        self.refresh_result = refresh_result
        self.refresh_exc = refresh_exc
        self.release_exc = release_exc
        self.release_calls = 0

    def refresh_session_turn_lease(self, session_id, holder, **kwargs):
        if self.refresh_exc is not None:
            raise self.refresh_exc
        return self.refresh_result

    def release_session_turn_lease(self, session_id, holder):
        self.release_calls += 1
        if self.release_exc is not None:
            raise self.release_exc


def _make_agent():
    interrupts = []
    agent = SimpleNamespace(
        session_id="local-c37e-test",
        _active_session_turn_lease_holder="holder-1",
        _active_session_turn_lease_ttl_seconds=LEASE_TTL_SECONDS,
        _interrupt_requested=False,
        _interrupt_message=None,
        _tool_interrupt_reason=None,
        _execution_thread_id=None,
    )
    agent.interrupt = lambda msg, **kw: interrupts.append((msg, kw))
    return agent, interrupts


def test_refresh_failure_resolves_via_owner_side_interrupt_and_records_cause(caplog):
    """AC-3 / FR-MWL-4: non-lock refresh failure triggers transcript-protecting interrupt,
    invokes the owner-side interrupt hook, and records structured failure cause."""
    agent, interrupts = _make_agent()
    owner_events = []
    exc = ConnectionResetError("gateway ws dropped")
    db = _FailingLeaseDb(refresh_exc=exc)
    lease = DurableTurnLease(
        agent,
        db,
        "local-c37e-test",
        "holder-1",
        expires_at=time.time() + LEASE_TTL_SECONDS,
        on_refresh_failure=lambda sid, reason, err: owner_events.append((sid, reason, err)),
    )
    lease.turn_active = True

    with caplog.at_level(logging.WARNING, logger="run_agent"):
        assert lease.refresh_tick() is False

    assert "Failed to refresh session turn lease: local-c37e-test" in caplog.text
    assert len(interrupts) == 1
    msg, kw = interrupts[0]
    assert "protect the transcript" in msg
    assert kw == {"hard_cancel": True, "tool_reason": "session turn lease lost"}
    assert lease.refresh_failure_reason == "refresh_error"
    assert lease.refresh_error is exc
    assert owner_events == [("local-c37e-test", "refresh_error", exc)]


def test_refresh_returns_false_records_lease_lost_and_invokes_owner_hook(caplog):
    """When another process reclaimed the lease row, refresh_tick records lease_lost and interrupts."""
    agent, interrupts = _make_agent()
    owner_events = []
    db = _FailingLeaseDb(refresh_result=False)
    lease = DurableTurnLease(
        agent,
        db,
        "local-c37e-test",
        "holder-1",
        expires_at=time.time() + LEASE_TTL_SECONDS,
        on_refresh_failure=lambda sid, reason, err: owner_events.append((sid, reason, err)),
    )
    lease.turn_active = True

    with caplog.at_level(logging.ERROR, logger="run_agent"):
        assert lease.refresh_tick() is False

    assert "Lost session turn lease while turn is active: local-c37e-test" in caplog.text
    assert len(interrupts) == 1
    assert lease.refresh_failure_reason == "lease_lost"
    assert lease.refresh_error is None
    assert owner_events == [("local-c37e-test", "lease_lost", None)]


def test_release_failure_after_refresh_failure_is_observable_and_not_double_counted(caplog):
    """AC-1 / AC-3 / FR-MWL-4: reproduce refresh failure followed by release failure.
    Release failure is logged + observable (False, release_failed, release_error, callback),
    clears holder attrs, and never fires a second interrupt or double-counts as a loss."""
    agent, interrupts = _make_agent()
    refresh_exc = ConnectionResetError("ws dropped during refresh")
    release_exc = WorkerPersistenceError("ws dropped during refresh")
    release_events = []
    db = _FailingLeaseDb(refresh_exc=refresh_exc, release_exc=release_exc)
    lease = DurableTurnLease(
        agent,
        db,
        "local-c37e-test",
        "holder-1",
        expires_at=time.time() + LEASE_TTL_SECONDS,
        on_release_failure=lambda sid, err: release_events.append((sid, err)),
    )
    lease.turn_active = True

    with caplog.at_level(logging.WARNING, logger="run_agent"):
        assert lease.refresh_tick() is False
        lease.stop_refresher()
        released = lease.release()

    assert released is False
    assert lease.release_failed is True
    assert lease.release_error is release_exc
    assert release_events == [("local-c37e-test", release_exc)]
    assert "Failed to release session turn lease: local-c37e-test" in caplog.text
    assert "after_refresh_failure=True" in caplog.text
    # Holder attrs cleaned up even when release fails.
    assert agent._active_session_turn_lease_holder is None
    assert agent._active_session_turn_lease_ttl_seconds is None
    # Exactly ONE transcript-protecting interrupt (from refresh), never double-counted on release.
    assert len(interrupts) == 1


def test_release_success_returns_true_and_clears_failure_state():
    """Control: clean release returns True with release_failed=False."""
    agent, _interrupts = _make_agent()
    db = _FailingLeaseDb()
    lease = DurableTurnLease(agent, db, "local-c37e-test", "holder-1")

    assert lease.release() is True
    assert lease.release_failed is False
    assert lease.release_error is None
    assert agent._active_session_turn_lease_holder is None


def test_release_can_raise_on_error_when_explicitly_requested():
    """FR-MWL-4: callers that opt into raise_on_error still get structured state + the exception."""
    agent, _interrupts = _make_agent()
    release_exc = RuntimeError("release transport gone")
    db = _FailingLeaseDb(release_exc=release_exc)
    lease = DurableTurnLease(agent, db, "local-c37e-test", "holder-1")

    with pytest.raises(RuntimeError, match="release transport gone"):
        lease.release(raise_on_error=True)

    assert lease.release_failed is True
    assert lease.release_error is release_exc
    assert agent._active_session_turn_lease_holder is None


def test_managed_worker_turn_lease_refresh_and_release_after_ws_drop(tmp_path, caplog):
    """AC-1 end-to-end reproduction: real RuntimeSessionStore whose RPC drops mid-turn
    reproduces both log signatures, interrupts once to protect the transcript, and makes
    the sticky post-interrupt release failure observable without double-counting."""
    def failing_rpc(method, **params):
        raise ConnectionResetError("WebSocketDisconnect")

    store = RuntimeSessionStore(failing_rpc, {"session_id": "local-c37e"}, tmp_path / "outbox")
    agent, interrupts = _make_agent()
    agent.session_id = "local-c37e"
    owner_events = []
    lease = DurableTurnLease(
        agent,
        store,
        "local-c37e",
        "holder-1",
        expires_at=time.time() + LEASE_TTL_SECONDS,
        on_refresh_failure=lambda sid, reason, err: owner_events.append((sid, reason, type(err).__name__)),
    )
    lease.turn_active = True
    try:
        with caplog.at_level(logging.WARNING, logger="run_agent"):
            assert lease.refresh_tick() is False
            lease.stop_refresher()
            assert lease.release() is False
    finally:
        with pytest.raises(WorkerPersistenceError):
            store.close()

    assert "Failed to refresh session turn lease: local-c37e" in caplog.text
    assert "Failed to release session turn lease: local-c37e" in caplog.text
    assert len(interrupts) == 1
    assert owner_events == [("local-c37e", "refresh_error", "ConnectionResetError")]
    assert lease.refresh_failure_reason == "refresh_error"
    assert lease.release_failed is True
    assert isinstance(lease.release_error, WorkerPersistenceError)
