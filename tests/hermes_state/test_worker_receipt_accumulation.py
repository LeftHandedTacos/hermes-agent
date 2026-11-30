"""Regression tests for worker_receipts accumulation prevention (t_cb63c10a)."""
from __future__ import annotations

import json
import time

import pytest

from hermes_state import SessionDB
import hermes_state_runtime as rt
from hermes_state_runtime_workers import compact_terminal_receipts
from hermes_state_worker_compression import worker_claim_origin


def test_compact_retires_lineage_read_while_preserving_finish_and_publish_assignment(tmp_path):
    """_compact() must shrink lineage reads ($.readable_ids/$.lineage) alongside
    $.messages/$.session, while preserving execution.finish ($.status='terminal')
    and compression.publish ($.worker_assignment.parent)."""
    db = SessionDB(tmp_path / 'state.db')
    try:
        db.create_session('root', 'cli', system_prompt='prefix')
        epoch = rt.begin_runtime_epoch(db, instance_id='owner')
        scope = dict(epoch=epoch, execution_id='worker', session_id='root', generation=0)
        rt.register_worker_execution(db, **scope, kind='compute', adoption_secret='secret')
        rt.mutate_worker_execution(db, **scope, sequence=1, operation='compression.lineage', payload={'target': 'root'})
        rt.mutate_worker_execution(db, **scope, sequence=2, operation='compression.lock.acquire',
                                   payload={'holder': 'h', 'ttl_seconds': 300.0})
        rt.mutate_worker_execution(db, **scope, sequence=3, operation='compression.publish', payload={
            'child_session_id': 'child', 'source': 'cli',
            'messages': [{'role': 'assistant', 'content': 'summary'}],
            'model': None, 'model_config': None, 'system_prompt': 'prefix',
            'cwd': None, 'profile_name': None, 'compression_lock_holder': 'h',
            'require_compression_lease': True, 'require_lease_refresh': False,
            'lease_ttl_seconds': 300.0, 'watermark': None, 'watermark_ceiling': None,
        })
        rotated_scope = dict(scope, session_id='child')
        finished = rt.mutate_worker_execution(db, **rotated_scope, sequence=4, operation='execution.finish', payload={})
        assert finished == {'status': 'terminal'}

        rows = dict(db._read_all('SELECT sequence, result_json FROM worker_receipts ORDER BY sequence'))
        assert json.loads(rows[1]) == {'retired': True}
        assert json.loads(rows[3])['worker_assignment'] == {'parent': 'root', 'session_id': 'child'}
        assert json.loads(rows[4]) == {'status': 'terminal'}
        assert worker_claim_origin(db, {'execution_id': 'worker', 'session_id': 'child'}) == 'root'
        # execution.finish remains replayable in the active epoch/generation
        assert rt.mutate_worker_execution(db, **rotated_scope, sequence=4, operation='execution.finish', payload={}) == {'status': 'terminal'}
    finally:
        db.close()


def test_prune_unreachable_terminal_receipts_reduces_old_epoch_and_generation_to_closing_receipt(tmp_path):
    """prune_unreachable_terminal_receipts() deletes non-essential receipts for terminal
    executions whose owner_epoch < current_epoch or generation < sessions.runtime_generation,
    preserving only execution.finish ($.status='terminal') and $.worker_assignment.parent,
    while leaving active-epoch current-generation terminal receipts untouched."""
    from hermes_state_runtime_workers import prune_unreachable_terminal_receipts

    db = SessionDB(tmp_path / 'state.db')
    try:
        db.create_session('s_old_epoch', 'cli')
        db.create_session('s_old_gen', 'cli')
        db.create_session('s_active', 'cli')
        epoch1 = rt.begin_runtime_epoch(db, instance_id='owner-1')

        # Exec 1: terminal in epoch1 (will become unreachable when epoch advances to epoch2)
        sc1 = dict(epoch=epoch1, execution_id='exec-old-epoch', session_id='s_old_epoch', generation=0)
        rt.register_worker_execution(db, **sc1, kind='compute', adoption_secret='sec1')
        rt.mutate_worker_execution(db, **sc1, sequence=1, operation='transcript.append',
                                   payload={'messages': [{'role': 'user', 'content': 'hello'}]})
        rt.mutate_worker_execution(db, **sc1, sequence=2, operation='usage.main', payload={'input_tokens': 10})
        rt.mutate_worker_execution(db, **sc1, sequence=3, operation='execution.finish', payload={})

        # Advance epoch without invoking hooks yet (direct bump via SQL to isolate helper test)
        epoch2 = epoch1 + 1
        db._execute_write(lambda c: c.execute('UPDATE runtime_epoch SET epoch=? WHERE singleton=1', (epoch2,)))

        # Exec 2: terminal in epoch2 at gen 0, then session advances to gen 1
        sc2 = dict(epoch=epoch2, execution_id='exec-old-gen', session_id='s_old_gen', generation=0)
        rt.register_worker_execution(db, **sc2, kind='compute', adoption_secret='sec2')
        rt.mutate_worker_execution(db, **sc2, sequence=1, operation='transcript.append',
                                   payload={'messages': [{'role': 'user', 'content': 'turn 1'}]})
        rt.mutate_worker_execution(db, **sc2, sequence=2, operation='usage.main', payload={'input_tokens': 5})
        rt.mutate_worker_execution(db, **sc2, sequence=3, operation='execution.finish', payload={})
        db._execute_write(lambda c: c.execute('UPDATE sessions SET runtime_generation=1 WHERE id=?', ('s_old_gen',)))

        # Exec 3: terminal in CURRENT epoch2 and CURRENT gen 0 -> must stay untouched
        sc3 = dict(epoch=epoch2, execution_id='exec-active', session_id='s_active', generation=0)
        rt.register_worker_execution(db, **sc3, kind='compute', adoption_secret='sec3')
        rt.mutate_worker_execution(db, **sc3, sequence=1, operation='transcript.append',
                                   payload={'messages': [{'role': 'user', 'content': 'active'}]})
        rt.mutate_worker_execution(db, **sc3, sequence=2, operation='execution.finish', payload={})

        deleted = db._execute_write(lambda c: prune_unreachable_terminal_receipts(c, current_epoch=epoch2))
        assert deleted == 4  # 2 from exec-old-epoch + 2 from exec-old-gen

        def seqs(exec_id):
            return [r[0] for r in db._read_all(
                'SELECT sequence FROM worker_receipts WHERE execution_id=? ORDER BY sequence', (exec_id,))]

        assert seqs('exec-old-epoch') == [3]
        assert seqs('exec-old-gen') == [3]
        assert seqs('exec-active') == [1, 2]
        # FK integrity holds
        assert db._read_all('PRAGMA foreign_key_check') == []
    finally:
        db.close()


def test_read_only_worker_operations_mint_zero_receipts_and_do_not_bump_sequence(tmp_path):
    """All 10 pure read-only worker operations through RuntimeSessionStore use the
    sequence=0 read-only path: 0 worker_receipts rows, last_sequence stays 0,
    next_sequence stays 1, pending.json is not rewritten, and concurrent external
    DB updates remain immediately visible."""
    from agent.runtime_session_store import RuntimeSessionStore

    db = SessionDB(tmp_path / 'state.db')
    try:
        db.create_session('owned', 'cli', session_key='chat-1', system_prompt='sys')
        db.append_messages_batch('owned', [{'role': 'user', 'content': 'hi'}])
        first_row_id = db._read_one("SELECT id FROM messages WHERE session_id='owned' LIMIT 1")[0]
        epoch = rt.begin_runtime_epoch(db, instance_id='owner')
        scope = dict(epoch=epoch, execution_id='worker', session_id='owned', generation=0)
        rt.register_worker_execution(db, **scope, kind='compute', adoption_secret='secret')
        store = RuntimeSessionStore(lambda method, **p: rt.mutate_worker_execution(db, **p), scope, tmp_path / 'outbox')
        try:
            # Exercise all 10 read-only operations via RuntimeSessionStore + direct sequence=0
            for _ in range(5):
                assert store.get_session('owned')['system_prompt'] == 'sys'
            assert store.get_compression_lineage('owned') == ['owned']
            assert store.get_messages_as_conversation('owned')[0]['content'] == 'hi'
            assert store.get_active_message_watermark('owned') == first_row_id
            assert store.latest_conversation_boundary('chat-1', 'cli') is None
            assert store.get_compression_lock_holder('owned') is None
            assert store.latest_conversation_role('owned') == 'user'
            assert store.get_message_role('owned', first_row_id) == 'user'
            assert store.session_lifecycle_statuses(['owned']) == {'owned': 'interrupted'}
            # Direct session.context via sequence=0
            ctx = rt.mutate_worker_execution(db, **scope, sequence=0, operation='session.context', payload={})
            assert ctx['session']['id'] == 'owned'

            # Concurrent external owner mutation is still seen immediately (no stale cache)
            db.set_session_title('owned', 'live-title')
            assert store.get_session_title('owned') == 'live-title'

            # Zero receipts minted, zero sequence advance
            assert db._read_one('SELECT COUNT(*) FROM worker_receipts')[0] == 0
            assert db._read_one('SELECT last_sequence FROM worker_executions WHERE execution_id=?', ('worker',))[0] == 0
            assert store.journal['next_sequence'] == 1
        finally:
            store.close()
    finally:
        db.close()


@pytest.mark.parametrize('op,payload', [
    ('transcript.append', {'messages': [{'role': 'user', 'content': 'x'}]}),
    ('usage.main', {'input_tokens': 1}),
    ('turn.acquire', {'holder': 'h', 'ttl_seconds': 60.0}),
    ('session.prompt', {'system_prompt': 'new'}),
    ('execution.finish', {}),
])
def test_sequence_zero_rejects_mutating_operations(tmp_path, op, payload):
    """Only the explicit read-only operation allowlist may use sequence=0."""
    db = SessionDB(tmp_path / 'state.db')
    try:
        db.create_session('owned', 'cli')
        epoch = rt.begin_runtime_epoch(db, instance_id='owner')
        scope = dict(epoch=epoch, execution_id='worker', session_id='owned', generation=0)
        rt.register_worker_execution(db, **scope, kind='compute', adoption_secret='secret')
        with pytest.raises(rt.RuntimeStoreError, match='invalid_params'):
            rt.mutate_worker_execution(db, **scope, sequence=0, operation=op, payload=payload)
        assert db._read_one('SELECT COUNT(*) FROM worker_receipts')[0] == 0
    finally:
        db.close()


def test_read_only_query_falls_back_on_legacy_gateway_invalid_params(tmp_path):
    """Rolling-restart safety: if an older in-memory gateway rejects sequence=0 with
    invalid_params, RuntimeSessionStore falls back cleanly to sequenced _apply and
    remembers not to probe sequence=0 again."""
    from agent.runtime_session_store import RuntimeSessionStore, WorkerPersistenceError

    db = SessionDB(tmp_path / 'state.db')
    try:
        db.create_session('owned', 'cli', system_prompt='sys')
        epoch = rt.begin_runtime_epoch(db, instance_id='owner')
        scope = dict(epoch=epoch, execution_id='worker', session_id='owned', generation=0)
        rt.register_worker_execution(db, **scope, kind='compute', adoption_secret='secret')
        seen_sequences = []

        def legacy_gateway(method, **p):
            seen_sequences.append(p['sequence'])
            if p['sequence'] == 0:
                raise WorkerPersistenceError('invalid_params')
            return rt.mutate_worker_execution(db, **p)

        store = RuntimeSessionStore(legacy_gateway, scope, tmp_path / 'outbox')
        try:
            assert store.get_session('owned')['system_prompt'] == 'sys'
            assert store.get_session('owned')['system_prompt'] == 'sys'
            # Probed 0 once, fell back to 1, then went straight to 2 without re-probing 0
            assert seen_sequences == [0, 1, 2]
        finally:
            store.close()
    finally:
        db.close()


def test_claim_session_input_sweeps_prior_generation_terminal_receipts(tmp_path):
    """When claim_session_input() advances runtime_generation, non-closing receipts
    from the prior generation's terminal execution are pruned to <= 1 row."""
    db = SessionDB(tmp_path / 'state.db')
    try:
        db.create_session('s', 'cli')
        epoch = rt.begin_runtime_epoch(db, instance_id='owner')
        # Turn 1
        rt.admit_session_input(db, epoch=epoch, principal_id='human', session_id='s', request_id='r1', payload={})
        c1 = rt.claim_session_input(db, epoch=epoch, session_id='s')
        sc1 = dict(epoch=epoch, execution_id='exec-1', session_id='s', generation=c1['generation'])
        rt.register_worker_execution(db, **sc1, kind='compute', adoption_secret='sec1')
        rt.mutate_worker_execution(db, **sc1, sequence=1, operation='transcript.append',
                                   payload={'messages': [{'role': 'user', 'content': 'q1'}]})
        rt.mutate_worker_execution(db, **sc1, sequence=2, operation='usage.main', payload={'input_tokens': 10})
        rt.mutate_worker_execution(db, **sc1, sequence=3, operation='execution.finish', payload={})
        rt.settle_session_input(db, epoch=epoch, admission_id=c1['admission_id'],
                                generation=c1['generation'], outcome='completed')
        # Before next claim, exec-1 still has its active-generation receipts
        assert db._read_one('SELECT COUNT(*) FROM worker_receipts WHERE execution_id=?', ('exec-1',))[0] == 3

        # Turn 2 claim advances runtime_generation -> sweeps exec-1 to closing receipt only
        rt.admit_session_input(db, epoch=epoch, principal_id='human', session_id='s', request_id='r2', payload={})
        c2 = rt.claim_session_input(db, epoch=epoch, session_id='s')
        assert c2['generation'] > c1['generation']
        rows = db._read_all('SELECT sequence, result_json FROM worker_receipts WHERE execution_id=? ORDER BY sequence',
                            ('exec-1',))
        assert len(rows) == 1
        assert rows[0][0] == 3 and json.loads(rows[0][1]) == {'status': 'terminal'}
    finally:
        db.close()


def test_begin_runtime_epoch_sweeps_prior_epoch_terminal_receipts(tmp_path):
    """When begin_runtime_epoch() advances the owner epoch (gateway restart),
    non-closing receipts from prior-epoch terminal executions are swept to <= 1 row."""
    db = SessionDB(tmp_path / 'state.db')
    try:
        db.create_session('s', 'cli')
        epoch1 = rt.begin_runtime_epoch(db, instance_id='owner-1')
        sc1 = dict(epoch=epoch1, execution_id='exec-e1', session_id='s', generation=0)
        rt.register_worker_execution(db, **sc1, kind='compute', adoption_secret='sec1')
        rt.mutate_worker_execution(db, **sc1, sequence=1, operation='transcript.append',
                                   payload={'messages': [{'role': 'user', 'content': 'turn'}]})
        rt.mutate_worker_execution(db, **sc1, sequence=2, operation='usage.main', payload={'input_tokens': 7})
        rt.mutate_worker_execution(db, **sc1, sequence=3, operation='execution.finish', payload={})
        assert db._read_one('SELECT COUNT(*) FROM worker_receipts WHERE execution_id=?', ('exec-e1',))[0] == 3

        epoch2 = rt.begin_runtime_epoch(db, instance_id='owner-2')
        assert epoch2 > epoch1
        rows = db._read_all('SELECT sequence, result_json FROM worker_receipts WHERE execution_id=? ORDER BY sequence',
                            ('exec-e1',))
        assert len(rows) == 1
        assert rows[0][0] == 3 and json.loads(rows[0][1]) == {'status': 'terminal'}
    finally:
        db.close()


def test_auto_maintenance_sweeps_aged_ended_session_terminal_receipts_within_retention(tmp_path):
    """Even when sessions are newer than retention_days (90d) and owner_epoch has not
    restarted, maybe_auto_prune_and_vacuum() / prune_retired_tombstones() sweeps
    non-closing terminal worker_receipts on ended sessions older than RETRY_HORIZON_S."""
    from hermes_state_mutation_retirement import RETRY_HORIZON_S

    db = SessionDB(tmp_path / 'state.db')
    try:
        db.create_session('aged_ended', 'cli')
        db.create_session('fresh_ended', 'cli')
        epoch = rt.begin_runtime_epoch(db, instance_id='owner')
        for sid, exec_id in (('aged_ended', 'exec-aged'), ('fresh_ended', 'exec-fresh')):
            sc = dict(epoch=epoch, execution_id=exec_id, session_id=sid, generation=0)
            rt.register_worker_execution(db, **sc, kind='compute', adoption_secret='sec')
            rt.mutate_worker_execution(db, **sc, sequence=1, operation='transcript.append',
                                       payload={'messages': [{'role': 'user', 'content': 'hi'}]})
            rt.mutate_worker_execution(db, **sc, sequence=2, operation='usage.main', payload={'input_tokens': 3})
            rt.mutate_worker_execution(db, **sc, sequence=3, operation='execution.finish', payload={})
            db.end_session(sid, 'agent_close')

        # Age aged_ended past RETRY_HORIZON_S (7d) but well inside retention_days (90d)
        old_ts = time.time() - (RETRY_HORIZON_S + 3600)
        db._execute_write(lambda c: c.execute(
            'UPDATE sessions SET started_at=?, ended_at=? WHERE id=?', (old_ts, old_ts, 'aged_ended')))

        res = db.maybe_auto_prune_and_vacuum(retention_days=90, min_interval_hours=0, vacuum=False)
        assert res['pruned'] == 0  # session itself is still within 90-day retention
        assert db._read_one('SELECT COUNT(*) FROM worker_receipts WHERE execution_id=?', ('exec-aged',))[0] == 1
        # Fresh ended session in current epoch/gen stays intact for retry horizon
        assert db._read_one('SELECT COUNT(*) FROM worker_receipts WHERE execution_id=?', ('exec-fresh',))[0] == 3
    finally:
        db.close()


def test_subsequent_worker_execution_has_unique_sequences_zero_read_bloat_and_bounded_terminal_rows(tmp_path):
    """End-to-end acceptance: a realistic worker execution with repeated reads, writes,
    and finish produces unique (execution_id, sequence) receipts only for mutations,
    and shrinks to <= 1 closing receipt once unreachable."""
    from agent.runtime_session_store import RuntimeSessionStore

    db = SessionDB(tmp_path / 'state.db')
    try:
        db.create_session('kanban-run', 'cli', system_prompt='x' * 4000)
        epoch1 = rt.begin_runtime_epoch(db, instance_id='gw-1')
        scope = dict(epoch=epoch1, execution_id='admission-worker:run1', session_id='kanban-run', generation=0)
        rt.register_worker_execution(db, **scope, kind='compute', adoption_secret='sec')
        store = RuntimeSessionStore(lambda method, **p: rt.mutate_worker_execution(db, **p), scope, tmp_path / 'outbox')
        try:
            # Simulate startup burst of 20 identical get_session + lineage + history reads
            for _ in range(20):
                store.get_session('kanban-run')
                store.get_compression_lineage('kanban-run')
                store.get_messages_as_conversation('kanban-run')
            assert db._read_one('SELECT COUNT(*) FROM worker_receipts')[0] == 0

            # Perform legitimate writes
            store.append_messages_batch('kanban-run', [{'role': 'user', 'content': 'task prompt'}])
            store.queue_token_counts('kanban-run', input_tokens=100, output_tokens=50)
            store.touch_session_activity('kanban-run', description='working')
            # More repeated reads interleaved with writes
            for _ in range(15):
                store.get_session('kanban-run')
            finished = store.finish()
            assert finished == {'status': 'terminal'}

            # Exactly 4 sequenced receipts (3 writes + 1 finish), strictly 1..4 unique
            seqs = [r[0] for r in db._read_all(
                'SELECT sequence FROM worker_receipts WHERE execution_id=? ORDER BY sequence',
                (scope['execution_id'],))]
            assert seqs == [1, 2, 3, 4]
        finally:
            store.close()

        # Next owner epoch sweeps terminal execution down to <= 1 closing receipt
        rt.begin_runtime_epoch(db, instance_id='gw-2')
        remaining = db._read_all(
            'SELECT sequence, result_json FROM worker_receipts WHERE execution_id=?',
            (scope['execution_id'],))
        assert len(remaining) == 1
        assert json.loads(remaining[0][1]) == {'status': 'terminal'}
        assert db._read_all('PRAGMA foreign_key_check') == []
    finally:
        db.close()
