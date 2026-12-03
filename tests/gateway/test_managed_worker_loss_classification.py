"""Tests for ADR-0048 managed-worker loss classification (worker-originated only)."""

from __future__ import annotations

import asyncio
import dataclasses
import logging
import subprocess
import sys
from types import SimpleNamespace

import pytest

from agent.managed_worker import _classify_worker_error_reason
from agent.runtime_session_store import WorkerPersistenceError
from gateway import session_managed_worker as managed
from gateway.session_authority import LiveSession, SessionAuthority, admission_row
from gateway.session_contract import SessionActor, SessionRef, Submission
from gateway.session_policy import build_policy
from persistence.core.errors import AuthorityRefusal
from tests.fixtures.storage_seed import seed_session
from tests.gateway.fixtures.storage_handles import storage_handle

_CHILD_ERROR_FRAME = """import json, os, sys, psutil
from hermes_cli.process_identity import worker_birth
reason = sys.argv[1]
wait_stop = sys.argv[2] == 'wait_stop'
me = psutil.Process()
out = os.fdopen(os.dup(sys.stdout.fileno()), 'wb', buffering=0)
out.write((json.dumps({'type': 'hello', 'pid': me.pid, 'birth': worker_birth(me),
                       'ancestors': [p.pid for p in me.parents()[:3]]}) + '\\n').encode())
out.flush()
for line in sys.stdin.buffer:
    frame = json.loads(line)
    if 'version' in frame:
        out.write((json.dumps({'type': 'ready', 'pid': me.pid}) + '\\n').encode())
        out.flush()
        if not wait_stop:
            out.write((json.dumps({'type': 'error', 'reason': reason}) + '\\n').encode())
            out.flush()
            break
    elif wait_stop and frame == {'type': 'stop'}:
        out.write((json.dumps({'type': 'error', 'reason': reason}) + '\\n').encode())
        out.flush()
        break
"""


def _setup_managed_authority(tmp_path, monkeypatch, *, child_reason: str, wait_stop: bool = False):
    monkeypatch.setenv("HERMES_HOME", str(tmp_path))
    db = storage_handle(tmp_path)
    seed_session(db, "s", "test")
    runner = SimpleNamespace(
        _draining=False,
        _cached_agent_for=lambda route: None,
        _adapter_for_source=lambda source: None,
    )
    authority = SessionAuthority(
        runner,
        profile_id="owned",
        instance_id="i",
        epoch=db.runtime.begin_epoch(instance_id="i"),
        persistence=storage_handle(tmp_path),
    )
    authority.sessions["s"] = LiveSession(
        SimpleNamespace(platform=None, user_id="human", chat_id="c"), "route"
    )
    actor = SessionActor("human", "owned", frozenset({"session:submit", "session:control"}), "cli")
    ref = SessionRef("owned", "s")
    monkeypatch.setattr(authority, "_schedule", lambda _ref: None)

    class Child(subprocess.Popen):
        def __init__(self, args, **kw):
            super().__init__(
                [sys.executable, "-c", _CHILD_ERROR_FRAME, child_reason, "wait_stop" if wait_stop else "immediate"],
                **kw,
            )

    monkeypatch.setattr(managed.subprocess, "Popen", Child)
    policy = build_policy({"cwd": str(tmp_path), "model": "m"}, {}, profile_terminal=False)

    async def claim():
        await authority.submit(actor, Submission("turn", ref, {"text": "go"}, "queue"))
        row = admission_row(db.admissions.claim(epoch=authority.epoch, session_id="s"))
        authority.executing[ref.session_id] = row["generation"]
        return row

    return authority, actor, ref, policy, claim, db


def test_classify_managed_worker_loss_separates_ws_drop_from_worker_failure():
    """FR-MWL-1/2: connection-integrity events never collapse into managed_worker_failed."""
    idle_worker = SimpleNamespace(stop=SimpleNamespace(is_set=lambda: False), stop_cause=None, ws_disconnect_reason=None)
    stopped_worker = SimpleNamespace(
        stop=SimpleNamespace(is_set=lambda: True), stop_cause="ws_orphan_reap", ws_disconnect_reason="ws_orphan_reap"
    )
    plain_stopped_worker = SimpleNamespace(
        stop=SimpleNamespace(is_set=lambda: True), stop_cause=None, ws_disconnect_reason=None
    )

    assert managed.classify_managed_worker_loss(
        AuthorityRefusal("managed_worker_failed"), worker=idle_worker
    ) == ("managed_worker_failed", True)

    assert managed.classify_managed_worker_loss(
        AuthorityRefusal("managed_worker_failed"),
        worker=idle_worker,
        ws_disconnect_reason="ws_client_disconnect",
    ) == ("ws_client_disconnect", False)

    assert managed.classify_managed_worker_loss(
        AuthorityRefusal("owner_connection_lost"), worker=idle_worker
    ) == ("owner_connection_lost", False)

    assert managed.classify_managed_worker_loss(
        AuthorityRefusal("managed_worker_failed"), worker=stopped_worker
    ) == ("ws_orphan_reap", False)

    assert managed.classify_managed_worker_loss(
        EOFError("managed_worker_pipe_closed"), worker=plain_stopped_worker
    ) == ("managed_worker_stopped", False)


@pytest.mark.platforms("linux")
def test_execute_managed_ws_drop_error_frame_not_logged_as_managed_worker_failed(tmp_path, monkeypatch, caplog):
    """AC-2: a worker reporting owner_connection_lost is not treated as invalid_worker_frame
    and never surfaces as bare 'Managed worker lost: managed_worker_failed'."""
    authority, _actor, ref, policy, claim, db = _setup_managed_authority(
        tmp_path, monkeypatch, child_reason="owner_connection_lost"
    )
    recorded = []
    from gateway import session_kanban

    monkeypatch.setattr(session_kanban, "record_worker_loss", lambda _p, reason, **kw: recorded.append(reason))
    policy = dataclasses.replace(policy, kanban_json='{"task_id": "t_ws"}')

    async def scenario():
        row = await claim()
        with pytest.raises(managed.ManagedExecutionUnknown):
            async with asyncio.timeout(30):
                await managed.execute_managed(authority, ref, row, policy)

    with caplog.at_level(logging.INFO, logger="gateway.session_managed_worker"), db:
        asyncio.run(scenario())

    assert "Managed worker lost: managed_worker_failed" not in caplog.text
    assert "invalid_worker_frame" not in caplog.text
    assert "owner_connection_lost" in caplog.text
    assert recorded == ["owner_connection_lost"]


@pytest.mark.platforms("linux")
def test_execute_managed_ws_orphan_interrupt_does_not_misclassify_late_worker_error(tmp_path, monkeypatch, caplog):
    """FR-MWL-1/2: when the owner interrupts a managed worker with cause='ws_orphan_reap' and
    the unwinding child sends managed_worker_failed, the owner classifies it as ws_orphan_reap
    and never logs or books managed_worker_failed."""
    from tests.waiting import async_wait_until

    authority, actor, ref, policy, claim, db = _setup_managed_authority(
        tmp_path, monkeypatch, child_reason="managed_worker_failed", wait_stop=True
    )
    recorded = []
    from gateway import session_kanban

    monkeypatch.setattr(session_kanban, "record_worker_loss", lambda _p, reason, **kw: recorded.append(reason))
    policy = dataclasses.replace(policy, kanban_json='{"task_id": "t_orphan"}')

    async def scenario():
        row = await claim()
        turn = asyncio.create_task(managed.execute_managed(authority, ref, row, policy))
        await async_wait_until(
            lambda: ref.session_id in getattr(authority, "_managed_workers", {})
            and authority._managed_workers[ref.session_id].worker is not None,
            timeout=15,
            what="managed worker bound",
        )
        assert managed.interrupt_managed(authority, actor, ref, row["generation"], cause="ws_orphan_reap") is True
        with pytest.raises(managed.ManagedExecutionUnknown):
            async with asyncio.timeout(30):
                await turn

    with caplog.at_level(logging.INFO, logger="gateway.session_managed_worker"), db:
        asyncio.run(scenario())

    assert "Managed worker lost: managed_worker_failed" not in caplog.text
    assert "ws_orphan_reap" in caplog.text
    assert recorded == []


@pytest.mark.platforms("linux")
def test_execute_managed_genuine_worker_failure_still_emits_managed_worker_failed(tmp_path, monkeypatch, caplog):
    """Control: a worker-originated failure with no WS drop or stop still emits managed_worker_failed."""
    authority, _actor, ref, policy, claim, db = _setup_managed_authority(
        tmp_path, monkeypatch, child_reason="managed_worker_failed"
    )
    recorded = []
    from gateway import session_kanban

    monkeypatch.setattr(session_kanban, "record_worker_loss", lambda _p, reason, **kw: recorded.append(reason))
    policy = dataclasses.replace(policy, kanban_json='{"task_id": "t_real"}')

    async def scenario():
        row = await claim()
        with pytest.raises(managed.ManagedExecutionUnknown):
            async with asyncio.timeout(30):
                await managed.execute_managed(authority, ref, row, policy)

    with caplog.at_level(logging.WARNING, logger="gateway.session_managed_worker"), db:
        asyncio.run(scenario())

    assert "Managed worker lost: managed_worker_failed" in caplog.text
    assert recorded == ["managed_worker_failed"]


def test_managed_worker_classifies_owner_connection_loss_distinct_from_worker_crash():
    """Worker-side main() error classification keeps WS/owner connection loss distinct from worker crash."""
    assert _classify_worker_error_reason(WorkerPersistenceError("owner_unavailable")) == "owner_connection_lost"
    assert _classify_worker_error_reason(TimeoutError("worker_receipt_timeout")) == "owner_connection_lost"
    assert _classify_worker_error_reason(ConnectionResetError("ws dropped")) == "owner_connection_lost"

    class _FakeWebSocketDisconnect(Exception):
        pass

    _FakeWebSocketDisconnect.__name__ = "WebSocketDisconnect"
    assert _classify_worker_error_reason(_FakeWebSocketDisconnect("gone")) == "owner_connection_lost"

    chained = WorkerPersistenceError("flush failed")
    chained.__cause__ = ConnectionResetError("socket closed")
    assert _classify_worker_error_reason(chained) == "owner_connection_lost"

    # Control: genuine worker failures still emit managed_worker_failed.
    assert _classify_worker_error_reason(RuntimeError("unexpected worker bug")) == "managed_worker_failed"
    assert _classify_worker_error_reason(ValueError("invalid_managed_worker_bootstrap")) == "managed_worker_failed"
