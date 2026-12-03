"""Hermetic reproduction and regression tests for compression split worker_receipt_timeout."""
from __future__ import annotations

import json
import logging
import os
import threading
from types import SimpleNamespace
from unittest.mock import patch

import psutil
import pytest


def _setup_owner_ws(monkeypatch, tmp_path, handler_fn):
    from hermes_cli import gateway_client, gateway_runtime
    import hermes_cli.gateway_runtime_discovery as discovery
    from websockets.sync.server import serve

    tickets = {'count': 0}

    def ticket(home, endpoint, purpose):
        assert purpose == 'worker-adoption'
        tickets['count'] += 1
        return f'ticket-{tickets["count"]}'

    server = serve(handler_fn, '127.0.0.1', 0, subprotocols=['hermes-gateway-v1'])  # type: ignore[arg-type]
    thread = threading.Thread(target=server.serve_forever, daemon=True)
    thread.start()
    port = server.socket.getsockname()[1]
    endpoint = SimpleNamespace(api_origin=f'http://127.0.0.1:{port}', control_home=None)
    monkeypatch.setattr(gateway_runtime, 'discover_gateway_endpoint',
                        lambda home, timeout: SimpleNamespace(state='ready', endpoint=endpoint))
    monkeypatch.setattr(discovery, 'query_identify', lambda home, timeout: {'pid': -1})
    monkeypatch.setattr(gateway_client, '_session_ticket', ticket)
    return server, thread


def _open_backend(tmp_path):
    from persistence.sqlite import SQLiteBackend
    from persistence_assembly import profile_scope

    scope_obj = profile_scope(home=tmp_path)
    backend = SQLiteBackend({scope_obj.hermes_home_key: tmp_path / 'state.db'})
    store = backend.open(scope_obj)
    return backend, store.holder()


def test_default_worker_rpc_receipt_timeout_exceeds_transcript_write_patience(tmp_path):
    from agent.runtime_session_store import WorkerRPC
    from persistence.sqlite._holder import StoreHolder

    rpc = WorkerRPC(tmp_path)
    assert rpc._timeout_for('worker.persist', 'transcript.append') > StoreHolder._TRANSCRIPT_WRITE_PATIENCE_S
    assert rpc._timeout_for('worker.persist', 'compression.publish') >= rpc._timeout_for(
        'worker.persist', 'transcript.append'
    )
    assert rpc._timeout_for('worker.persist', 'compression.archive') > StoreHolder._TRANSCRIPT_WRITE_PATIENCE_S


def test_worker_rpc_receipt_timeout_logs_duration_operation_and_context(monkeypatch, tmp_path, caplog):
    from agent.runtime_session_store import WorkerRPC

    release_handler = threading.Event()
    received = []

    def handler(ws):
        for raw in ws:
            received.append(json.loads(raw))
            release_handler.wait(timeout=5)
            break

    server, thread = _setup_owner_ws(monkeypatch, tmp_path, handler)
    try:
        rpc = WorkerRPC(tmp_path, receipt_timeout=0.05)
        caplog.set_level(logging.WARNING, logger='agent.runtime_session_store')
        with pytest.raises(TimeoutError) as exc_info:
            rpc(
                'worker.persist',
                profile_id=str(tmp_path),
                session_id='parent-sess',
                execution_id='exec-diag',
                generation=0,
                pid=os.getpid(),
                birth=1.0,
                secret='super-secret-value-never-logged',
                epoch=1,
                sequence=7,
                operation='compression.publish',
                payload={'child_session_id': 'child-sess'},
            )
        msg = str(exc_info.value)
        assert 'worker_receipt_timeout' in msg
        assert 'operation=compression.publish' in msg
        assert 'method=worker.persist' in msg
        assert 'waited=' in msg
        assert 'timeout=0.050s' in msg
        assert 'session_id=parent-sess' in msg
        assert 'execution_id=exec-diag' in msg
        assert 'sequence=7' in msg
        assert 'super-secret-value-never-logged' not in msg

        warnings = [
            r.getMessage() for r in caplog.records
            if r.name == 'agent.runtime_session_store' and r.levelno >= logging.WARNING
        ]
        assert len(warnings) == 1
        warn = warnings[0]
        assert 'worker_receipt_timeout' in warn
        assert 'operation=compression.publish' in warn
        assert 'method=worker.persist' in warn
        assert 'waited=' in warn
        assert 'execution_id=exec-diag' in warn
        assert 'session_id=parent-sess' in warn
        assert 'super-secret-value-never-logged' not in warn
    finally:
        release_handler.set()
        server.shutdown()
        thread.join(timeout=5)


def test_compression_split_timeout_retries_and_indexes_new_session(monkeypatch, tmp_path, caplog):
    from agent.runtime_session_store import RuntimeSessionStore, WorkerRPC
    from hermes_cli.process_identity import worker_birth
    from persistence.sqlite.authority._runtime_ends import begin_runtime_epoch
    from persistence.sqlite.conversation._store.messages import append_messages_batch
    from persistence.sqlite.conversation._store.search import search_messages
    from persistence.sqlite.conversation._store.sessions import create_session, get_session
    from persistence.sqlite.workers._executions import register_worker_execution
    from persistence.sqlite.workers._receipt import mutate_worker_execution

    backend, holder = _open_backend(tmp_path)
    create_session(holder, 'parent-sess', 'cli', model='test/model', system_prompt='sys')
    append_messages_batch(holder, 'parent-sess', [
        {'role': 'user', 'content': 'old user message'},
        {'role': 'assistant', 'content': 'old assistant reply'},
    ])
    epoch = begin_runtime_epoch(holder, instance_id='test-inst')
    scope = {
        'profile_id': str(tmp_path),
        'session_id': 'parent-sess',
        'execution_id': 'exec-retry-1',
        'generation': 0,
        'pid': os.getpid(),
        'birth': worker_birth(psutil.Process()),
        'secret': 'worker-secret-123456',
        'epoch': epoch,
    }
    register_worker_execution(
        holder, epoch=epoch, execution_id=scope['execution_id'],
        session_id=scope['session_id'], generation=0, kind='compute', adoption_secret='worker-secret-123456',
    )

    attempts = {'publish_calls': 0}
    release_stall = threading.Event()
    first_committed = threading.Event()

    def handler(ws):
        for raw in ws:
            req = json.loads(raw)
            params = req['params']
            op = params.get('operation')
            result = mutate_worker_execution(
                holder,
                epoch=params['epoch'],
                execution_id=params['execution_id'],
                session_id=params['session_id'],
                generation=params['generation'],
                sequence=params['sequence'],
                operation=op,
                payload=params['payload'],
            )
            if op == 'compression.publish':
                attempts['publish_calls'] += 1
                if attempts['publish_calls'] == 1:
                    # Simulate owner committing late while the worker's first receipt wait times out.
                    first_committed.set()
                    release_stall.wait(timeout=5)
                    break
            ws.send(json.dumps({'jsonrpc': '2.0', 'id': req['id'], 'result': result}))

    server, thread = _setup_owner_ws(monkeypatch, tmp_path, handler)
    store = None
    try:
        rpc = WorkerRPC(tmp_path, receipt_timeout=0.05)
        store = RuntimeSessionStore(
            rpc, scope, tmp_path / 'worker-outboxes' / 'exec-retry-1',
            max_receipt_retries=2, receipt_retry_backoff_s=0.0,
        )
        assert store.try_acquire_compression_lock('parent-sess', 'holder-1')
        caplog.set_level(logging.INFO, logger='agent.runtime_session_store')

        store.publish_compression_child(
            parent_session_id='parent-sess',
            child_session_id='child-indexed-1',
            source='cli',
            messages=[{'role': 'assistant', 'content': 'UNIQUE_INDEXED_SUMMARY_TOKEN'}],
            system_prompt='sys',
            compression_lock_holder='holder-1',
        )
        assert first_committed.is_set()
        assert attempts['publish_calls'] == 2
        assert store.failure is None
        assert store.journal['pending'] == []
        assert store.scope['session_id'] == 'child-indexed-1'
        assert store.get_compression_split_fallbacks(include_resolved=True) == []

        child = get_session(holder, 'child-indexed-1')
        assert child is not None and child['parent_session_id'] == 'parent-sess'
        hits = search_messages(holder, 'UNIQUE_INDEXED_SUMMARY_TOKEN')
        assert any(row['session_id'] == 'child-indexed-1' for row in hits)
        assert any('worker_receipt_retry_succeeded' in r.getMessage() for r in caplog.records)
    finally:
        release_stall.set()
        if store is not None:
            store.close()
        server.shutdown()
        thread.join(timeout=5)
        backend.close()


def test_compression_split_exhausted_timeouts_records_durable_queryable_fallback_and_recovers(
    monkeypatch, tmp_path, caplog,
):
    from agent.runtime_session_store import (
        RuntimeSessionStore,
        WorkerRPC,
        query_compression_split_fallbacks,
    )
    from hermes_cli.process_identity import worker_birth
    from persistence.sqlite.authority._runtime_ends import begin_runtime_epoch
    from persistence.sqlite.conversation._store.sessions import create_session, get_session
    from persistence.sqlite.workers._executions import register_worker_execution
    from persistence.sqlite.workers._receipt import mutate_worker_execution

    backend, holder = _open_backend(tmp_path)
    create_session(holder, 'parent-sess', 'cli', model='test/model', system_prompt='sys')
    epoch = begin_runtime_epoch(holder, instance_id='test-inst')
    scope = {
        'profile_id': str(tmp_path),
        'session_id': 'parent-sess',
        'execution_id': 'exec-fallback-1',
        'generation': 0,
        'pid': os.getpid(),
        'birth': worker_birth(psutil.Process()),
        'secret': 'worker-secret-123456',
        'epoch': epoch,
    }
    register_worker_execution(
        holder, epoch=epoch, execution_id=scope['execution_id'],
        session_id=scope['session_id'], generation=0, kind='compute', adoption_secret='worker-secret-123456',
    )

    stall_publish = threading.Event()
    publish_attempts = {'count': 0}

    def handler(ws):
        for raw in ws:
            req = json.loads(raw)
            params = req['params']
            op = params.get('operation')
            if op == 'compression.publish' and not stall_publish.is_set():
                publish_attempts['count'] += 1
                stall_publish.wait(timeout=5)
                break
            result = mutate_worker_execution(
                holder,
                epoch=params['epoch'],
                execution_id=params['execution_id'],
                session_id=params['session_id'],
                generation=params['generation'],
                sequence=params['sequence'],
                operation=op,
                payload=params['payload'],
            )
            ws.send(json.dumps({'jsonrpc': '2.0', 'id': req['id'], 'result': result}))

    server, thread = _setup_owner_ws(monkeypatch, tmp_path, handler)
    outbox_root = tmp_path / 'worker-outboxes'
    outbox_dir = outbox_root / 'exec-fallback-1'
    store = None
    recovered_store = None
    try:
        rpc = WorkerRPC(tmp_path, receipt_timeout=0.05)
        store = RuntimeSessionStore(
            rpc, scope, outbox_dir,
            max_receipt_retries=2, receipt_retry_backoff_s=0.0,
        )
        assert store.try_acquire_compression_lock('parent-sess', 'holder-fb')
        caplog.set_level(logging.WARNING, logger='agent.runtime_session_store')

        with pytest.raises(TimeoutError, match='worker_receipt_timeout'):
            store.publish_compression_child(
                parent_session_id='parent-sess',
                child_session_id='child-fallback-1',
                source='cli',
                messages=[{'role': 'assistant', 'content': 'DURABLE_FALLBACK_SUMMARY'}],
                system_prompt='sys',
                compression_lock_holder='holder-fb',
            )

        assert publish_attempts['count'] == 3
        assert store.failure and 'worker_receipt_timeout' in store.failure
        assert len(store.journal['pending']) == 1

        active_fallbacks = store.get_compression_split_fallbacks()
        assert len(active_fallbacks) == 1
        rec = active_fallbacks[0]
        assert rec['execution_id'] == 'exec-fallback-1'
        assert rec['session_id'] == 'parent-sess'
        assert rec['child_session_id'] == 'child-fallback-1'
        assert rec['operation'] == 'compression.publish'
        assert rec['status'] == 'pending_replay'
        assert rec['attempts'] == 3
        assert 'worker_receipt_timeout' in rec['error']
        assert rec['waited_seconds'] >= 0.1

        # Queryable independently from outbox root (even across restarts before store opens).
        queried = query_compression_split_fallbacks(outbox_root)
        assert len(queried) == 1 and queried[0]['child_session_id'] == 'child-fallback-1'

        # Close first store and let owner recover: reopening outbox replays and indexes the child.
        store._outbox_owner.close()
        store = None
        stall_publish.set()
        recovered_rpc = WorkerRPC(tmp_path, receipt_timeout=5.0)
        recovered_store = RuntimeSessionStore(recovered_rpc, scope, outbox_dir)
        assert recovered_store.failure is None
        assert recovered_store.journal['pending'] == []
        assert recovered_store.scope['session_id'] == 'child-fallback-1'
        assert get_session(holder, 'child-fallback-1') is not None
        assert query_compression_split_fallbacks(outbox_root) == []
        resolved = query_compression_split_fallbacks(outbox_root, include_resolved=True)
        assert len(resolved) == 1 and resolved[0]['status'] == 'indexed'
        assert resolved[0]['resolved_at'] is not None
    finally:
        stall_publish.set()
        if store is not None:
            store._outbox_owner.close()
        if recovered_store is not None:
            recovered_store.close()
        server.shutdown()
        thread.join(timeout=5)
        backend.close()


def test_agent_compress_context_split_timeout_indexes_on_retry_and_records_fallback_on_exhaustion(
    monkeypatch, tmp_path, caplog,
):
    from agent.runtime_session_store import (
        RuntimeSessionStore,
        WorkerRPC,
        query_compression_split_fallbacks,
    )
    from hermes_cli.process_identity import worker_birth
    from persistence.sqlite.authority._runtime_ends import begin_runtime_epoch
    from persistence.sqlite.conversation._store.search import search_messages
    from persistence.sqlite.conversation._store.sessions import create_session, get_session
    from persistence.sqlite.workers._executions import register_worker_execution
    from persistence.sqlite.workers._receipt import mutate_worker_execution
    from run_agent import AIAgent

    def _build_messages():
        filler = ' '.join(['specification context token'] * 160)
        msgs = [{'role': 'system', 'content': 'sys'}]
        for idx in range(10):
            msgs.append({'role': 'user', 'content': f'turn {idx} {filler}'})
            msgs.append({'role': 'assistant', 'content': f'reply {idx} {filler}'})
        return msgs

    backend, holder = _open_backend(tmp_path)
    create_session(holder, 'agent-parent-1', 'cli', model='test/model', system_prompt='sys')
    create_session(holder, 'agent-parent-2', 'cli', model='test/model', system_prompt='sys')
    epoch = begin_runtime_epoch(holder, instance_id='test-inst')

    mode = {'stall_all': False, 'publish_seen': 0}
    release_stall = threading.Event()

    def handler(ws):
        from persistence.core.errors import AuthorityRefusal
        for raw in ws:
            req = json.loads(raw)
            params = req['params']
            op = params.get('operation')
            if op == 'compression.publish':
                mode['publish_seen'] += 1
                if mode['stall_all'] or mode['publish_seen'] == 1:
                    release_stall.wait(timeout=5)
                    break
            try:
                result = mutate_worker_execution(
                    holder,
                    epoch=params['epoch'],
                    execution_id=params['execution_id'],
                    session_id=params['session_id'],
                    generation=params['generation'],
                    sequence=params['sequence'],
                    operation=op,
                    payload=params['payload'],
                )
            except AuthorityRefusal as exc:
                ws.send(json.dumps({'jsonrpc': '2.0', 'id': req['id'], 'error': {'code': 4001, 'message': str(exc)}}))
                continue
            ws.send(json.dumps({'jsonrpc': '2.0', 'id': req['id'], 'result': result}))

    server, thread = _setup_owner_ws(monkeypatch, tmp_path, handler)
    store1 = None
    store2 = None
    try:
        # Part 1: transient worker_receipt_timeout on first compression.publish retries and indexes new session.
        scope1 = {
            'profile_id': str(tmp_path),
            'session_id': 'agent-parent-1',
            'execution_id': 'exec-agent-1',
            'generation': 0,
            'pid': os.getpid(),
            'birth': worker_birth(psutil.Process()),
            'secret': 'worker-secret-123456',
            'epoch': epoch,
        }
        register_worker_execution(
            holder, epoch=epoch, execution_id=scope1['execution_id'],
            session_id=scope1['session_id'], generation=0, kind='compute', adoption_secret='worker-secret-123456',
        )
        store1 = RuntimeSessionStore(
            WorkerRPC(tmp_path, receipt_timeout=0.05), scope1, tmp_path / 'outboxes' / 'exec-agent-1',
            max_receipt_retries=2, receipt_retry_backoff_s=0.0,
        )
        with patch.dict(os.environ, {'OPENROUTER_API_KEY': 'test-key'}):
            agent1 = AIAgent(
                api_key='test-key', base_url='https://openrouter.ai/api/v1', model='test/model',
                quiet_mode=True, session_db=store1, session_id='agent-parent-1',
                skip_context_files=True, skip_memory=True, skip_background_review=True,
            )
            agent1._session_db_created = True  # type: ignore[attr-defined]
            agent1.compression_in_place = False  # type: ignore[attr-defined]
            agent1.context_compressor.tail_token_budget = 10  # type: ignore[attr-defined]
            messages1 = _build_messages()
            with patch.object(agent1.context_compressor, '_generate_summary', return_value='INDEXED_ROTATION_SUMMARY'):  # type: ignore[attr-defined]
                compressed1, _ = agent1._compress_context(messages1, 'sys', approx_tokens=80_000, force=True)
            agent1._end_session_on_close = False  # type: ignore[attr-defined]
            agent1.close()

        new_sid = agent1.session_id
        assert len(compressed1) < len(messages1)
        assert new_sid and new_sid != 'agent-parent-1'
        assert store1.scope['session_id'] == new_sid
        child_row = get_session(holder, new_sid)
        assert child_row is not None and child_row['parent_session_id'] == 'agent-parent-1'
        assert any(
            r['session_id'] == new_sid for r in search_messages(holder, 'INDEXED_ROTATION_SUMMARY')
        )

        # Part 2: exhausted worker_receipt_timeout degrades loudly and records durable queryable fallback.
        mode['stall_all'] = True
        scope2 = dict(scope1, session_id='agent-parent-2', execution_id='exec-agent-2')
        register_worker_execution(
            holder, epoch=epoch, execution_id=scope2['execution_id'],
            session_id=scope2['session_id'], generation=0, kind='compute', adoption_secret='worker-secret-123456',
        )
        outbox2 = tmp_path / 'outboxes' / 'exec-agent-2'
        store2 = RuntimeSessionStore(
            WorkerRPC(tmp_path, receipt_timeout=0.05), scope2, outbox2,
            max_receipt_retries=1, receipt_retry_backoff_s=0.0,
        )
        caplog.set_level(logging.WARNING)
        with patch.dict(os.environ, {'OPENROUTER_API_KEY': 'test-key'}):
            agent2 = AIAgent(
                api_key='test-key', base_url='https://openrouter.ai/api/v1', model='test/model',
                quiet_mode=True, session_db=store2, session_id='agent-parent-2',
                skip_context_files=True, skip_memory=True, skip_background_review=True,
            )
            agent2._session_db_created = True  # type: ignore[attr-defined]
            agent2.compression_in_place = False  # type: ignore[attr-defined]
            agent2.context_compressor.tail_token_budget = 10  # type: ignore[attr-defined]
            messages2 = _build_messages()
            with patch.object(agent2.context_compressor, '_generate_summary', return_value='FALLBACK_ROTATION_SUMMARY'):  # type: ignore[attr-defined]
                compressed2, _ = agent2._compress_context(messages2, 'sys', approx_tokens=80_000, force=True)
            agent2._end_session_on_close = False  # type: ignore[attr-defined]
            agent2.close()

        # Parent remains intact (not orphaned/broken), fallback is durably queryable, and warning logs context.
        assert agent2.session_id == 'agent-parent-2'
        assert len(compressed2) == len(messages2)
        fallbacks = query_compression_split_fallbacks(outbox2)
        assert len(fallbacks) == 1
        assert fallbacks[0]['operation'] == 'compression.publish'
        assert fallbacks[0]['session_id'] == 'agent-parent-2'
        assert fallbacks[0]['status'] == 'pending_replay'
        assert 'worker_receipt_timeout' in fallbacks[0]['error']
        assert any(
            'pending_fallbacks=1' in r.getMessage() and 'worker_receipt_timeout' in r.getMessage()
            for r in caplog.records
        )
    finally:
        release_stall.set()
        if store1 is not None:
            store1._outbox_owner.close()
        if store2 is not None:
            store2._outbox_owner.close()
        server.shutdown()
        thread.join(timeout=5)
        backend.close()
