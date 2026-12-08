"""The respawn guard's ``blocker_auth`` evidence (``hermes_cli.kanban_db_respawn_guard``).

A quota/auth ``tasks.last_failure_error`` stamp left by an older run must not park a card a newer
run superseded (#119070; live write-up shimpeiws/hermes-setup#545), and clearing the stamp stays
the operator's retry. Cooldown order, the ``crashed`` exclusion and the curated pattern live in
``test_kanban_db.py``.
"""

from __future__ import annotations

from pathlib import Path

import pytest

from hermes_cli import kanban_db as kb
from hermes_cli import kanban_db_connect as kbc
from hermes_cli import kanban_db_dispatch as kbd


@pytest.fixture
def kanban_home(tmp_path, monkeypatch):
    """Isolated HERMES_HOME with an empty kanban DB."""
    home = tmp_path / ".hermes"
    home.mkdir()
    monkeypatch.setenv("HERMES_HOME", str(home))
    monkeypatch.setattr(Path, "home", lambda: tmp_path)
    kb.init_db()
    return home


def _seed_ended_run(conn, tid, *, outcome, error=None, ended_at=5_000_000):
    """Claim ``tid`` and close its run with ``outcome``/``error``; the caller
    then resets the task row."""
    kb.claim_task(conn, tid)
    run_id = kb.get_task(conn, tid).current_run_id
    conn.execute(
        "UPDATE task_runs SET outcome=?, status='failed', ended_at=?, error=? WHERE id=?",
        (outcome, ended_at, error, run_id),
    )


def test_respawn_guard_ignores_stale_stamp_after_later_run(kanban_home):
    """A quota/auth ``last_failure_error`` left by an OLDER failure must not
    park the card once a later run ended without that diagnosis.

    The stamp is written only on failures and cleared only on success, an
    unblock, a manual reclaim, ``assign_task`` to another profile or a board transfer, so a run that ends
    ``blocked`` (observation timeout) or ``review_requested`` leaves the stale
    quota string behind.
    Judging the stamp instead of the latest run's own ``error`` parked ready
    cards forever — observed live in shimpeiws/hermes-setup#545 and the same
    wedge as upstream #119070 in the review lane.
    """
    with kbc.connect() as conn:
        stale_stamp = "pid 1 exited rate-limited (quota wall) — requeued"

        # Latest run ended ``blocked`` with no error text: the quota stamp is
        # stale and the card must be allowed to respawn.
        timed_out = kb.create_task(conn, title="timed out", assignee="a")
        _seed_ended_run(conn, timed_out, outcome="blocked")
        conn.execute(
            "UPDATE tasks SET status='ready', current_run_id=NULL, "
            "claim_lock=NULL, claim_expires=NULL, worker_pid=NULL, "
            "last_failure_error=? WHERE id=?",
            (stale_stamp, timed_out),
        )

        # Same stale stamp on the review lane after a ``review_requested``
        # run — the #119070 wedge.
        handed_off = kb.create_task(conn, title="handed off", assignee="a")
        _seed_ended_run(conn, handed_off, outcome="review_requested")
        conn.execute(
            "UPDATE tasks SET status='review', current_run_id=NULL, "
            "claim_lock=NULL, claim_expires=NULL, worker_pid=NULL, "
            "last_failure_error=? WHERE id=?",
            (stale_stamp, handed_off),
        )

        conn.commit()

        assert kbd.check_respawn_guard(conn, timed_out) is None
        assert kbd.check_respawn_guard(conn, handed_off, lane="review") is None


def test_respawn_guard_cleared_stamp_lets_operator_retry(kanban_home):
    """``unblock_task`` NULLs ``last_failure_error`` — the operator's "retry".

    A card blocked by a quota/auth ``gave_up`` run must respawn after a real
    unblock even though the run's recorded ``error`` still matches the blocker
    pattern: otherwise the cleared stamp buys nothing and the card re-parks on
    the next tick with no CLI escape left.
    """
    with kbc.connect() as conn:
        tid = kb.create_task(conn, title="auth gave up", assignee="a")
        _seed_ended_run(
            conn, tid, outcome="gave_up", error="provider authentication failed",
        )
        conn.execute(
            "UPDATE tasks SET status='blocked', current_run_id=NULL, "
            "claim_lock=NULL, claim_expires=NULL, worker_pid=NULL, "
            "consecutive_failures=2, last_failure_error=? WHERE id=?",
            ("provider authentication failed", tid),
        )
        conn.commit()

        # Guarded while still blocked-fresh: fresh auth evidence, stamp set.
        assert kbd.check_respawn_guard(conn, tid) == "blocker_auth"

        assert kb.unblock_task(conn, tid)
        assert kb.get_task(conn, tid).status == "ready"
        assert kbd.check_respawn_guard(conn, tid) is None


def test_respawn_guard_exempt_merged_pr_comment(kanban_home):
    """A ready card whose PR is already merged must not be blocked by its
    'PR #N merged' verdict comment. Gate/audit cards cite their PR by design.
    Skip if task_prs table doesn't exist (older schema).
    """
    with kbc.connect() as conn:
        tid = kb.create_task(conn, title="Gate 3 audit", assignee="auditor")
        # Seed a run so the task exists in task_runs.
        kb.claim_task(conn, tid)
        run_id = kb.get_task(conn, tid).current_run_id
        conn.execute(
            "UPDATE task_runs SET outcome='completed', status='success', ended_at=5_000_000 WHERE id=?",
            (run_id,),
        )
        # Add a PR comment citing the PR number.
        conn.execute(
            "INSERT INTO task_comments (task_id, body, author, created_at) VALUES (?, ?, ?, ?)",
            (tid, "LGTM — PR #123 merged, closing audit", "auditor", 5_000_000),
        )
        # Mark the PR as merged in task_prs so the exemption applies.
        try:
            conn.execute(
                "INSERT OR IGNORE INTO task_prs (task_id, pr_number, state) VALUES (?, ?, ?)",
                (tid, 123, "merged"),
            )
        except Exception:
            pytest.skip("task_prs table not available")
        conn.execute(
            "UPDATE tasks SET status='ready', current_run_id=NULL, "
            "claim_lock=NULL, claim_expires=NULL, worker_pid=NULL WHERE id=?",
            (tid,),
        )
        conn.commit()

        # Should NOT be blocked: PR is merged, comment is a verdict.
        assert kbd.check_respawn_guard(conn, tid) is None


def test_respawn_guard_exempt_gate_card_with_gate_keyword(kanban_home):
    """A ready gate/audit card whose assignee role is reviewer/auditor and whose
    body/title names a gate/audit/merge purpose must not be blocked by its PR
    citation comment. The guard still applies to implementation cards.
    """
    with kbc.connect() as conn:
        # Gate card with reviewer assignee.
        tid = kb.create_task(conn, title="Gate 2 audit", assignee="reviewer",
                             body="Pre-merge gate audit for PR #456")
        kb.claim_task(conn, tid)
        run_id = kb.get_task(conn, tid).current_run_id
        conn.execute(
            "UPDATE task_runs SET outcome='completed', status='success', ended_at=5_000_000 WHERE id=?",
            (run_id,),
        )
        conn.execute(
            "INSERT INTO task_comments (task_id, body, author, created_at) VALUES (?, ?, ?, ?)",
            (tid, "PR #456 reviewed, looks good", "reviewer", 5_000_000),
        )
        conn.execute(
            "UPDATE tasks SET status='ready', current_run_id=NULL, "
            "claim_lock=NULL, claim_expires=NULL, worker_pid=NULL WHERE id=?",
            (tid,),
        )
        conn.commit()

        # Should NOT be blocked: reviewer card with gate keyword.
        assert kbd.check_respawn_guard(conn, tid) is None


def test_respawn_guard_still_blocks_implementation_card_with_pr_comment(kanban_home):
    """An implementation card with a PR comment must still be blocked — the
    guard's real purpose is preventing duplicate PRs from re-queued authoring
    work.
    """
    with kbc.connect() as conn:
        now = int(__import__('time').time())
        tid = kb.create_task(conn, title="Implement feature X", assignee="engineer")
        kb.claim_task(conn, tid)
        run_id = kb.get_task(conn, tid).current_run_id
        # Set run ended_at to > 1 hour ago to avoid recent_success guard
        conn.execute(
            "UPDATE task_runs SET outcome='completed', status='success', ended_at=? WHERE id=?",
            (now - 3700, run_id),
        )
        # Set event timestamps to before the PR comment
        conn.execute(
            "UPDATE task_events SET created_at=? WHERE kind IN ('assigned', 'claimed', 'created') AND task_id=?",
            (now - 1, tid),
        )
        # Insert PR comment at current time
        conn.execute(
            "INSERT INTO task_comments (task_id, body, author, created_at) VALUES (?, ?, ?, ?)",
            (tid, "Opened PR https://github.com/org/repo/pull/789", "engineer", now),
        )
        conn.execute(
            "UPDATE tasks SET status='ready', current_run_id=NULL, "
            "claim_lock=NULL, claim_expires=NULL, worker_pid=NULL WHERE id=?",
            (tid,),
        )
        conn.commit()

        # SHOULD be blocked: implementation card with PR comment.
        assert kbd.check_respawn_guard(conn, tid) == "active_pr"


def test_respawn_guard_ready_gate_card_claims_on_next_tick(kanban_home):
    """Regression: a ready gate card with a fresh PR-citing verdict comment
    must claim on the next tick (the t_ad68fd4f shape).
    """
    with kbc.connect() as conn:
        tid = kb.create_task(conn, title="Pre-close audit", assignee="auditor",
                             body="Pre-close audit for PR #999")
        kb.claim_task(conn, tid)
        run_id = kb.get_task(conn, tid).current_run_id
        conn.execute(
            "UPDATE task_runs SET outcome='completed', status='success', ended_at=5_000_000 WHERE id=?",
            (run_id,),
        )
        # Add a fresh PR-citing comment.
        conn.execute(
            "INSERT INTO task_comments (task_id, body, author, created_at) VALUES (?, ?, ?, ?)",
            (tid, "PR #999 verified, ready to merge", "auditor", 5_000_000),
        )
        conn.execute(
            "UPDATE tasks SET status='ready', current_run_id=NULL, "
            "claim_lock=NULL, claim_expires=NULL, worker_pid=NULL WHERE id=?",
            (tid,),
        )
        conn.commit()

        # Should claim: gate card with PR citation is exempt.
        assert kbd.check_respawn_guard(conn, tid) is None
        # Verify the card can be claimed.
        assert kb.claim_task(conn, tid) is not None


def test_respawn_guard_exempt_merge_card_assigned_to_engineer(kanban_home):
    """A merge-purpose card assigned to any role (e.g., engineer) must not be
    blocked by its PR citation comment. Merge cards cite their PR by design —
    their job is to merge the already-approved PR, not to open a new one.

    Regression: the t_787a391d shape (merge card, PR-citing, ready, engineer)
    was guard-pinned every tick even with the gate/audit exemption live.
    """
    with kbc.connect() as conn:
        tid = kb.create_task(conn, title="Merge PR #122 into integration",
                             assignee="engineer",
                             body="Merge approved changes from PR #122 into integration branch")
        kb.claim_task(conn, tid)
        run_id = kb.get_task(conn, tid).current_run_id
        conn.execute(
            "UPDATE task_runs SET outcome='completed', status='success', ended_at=5_000_000 WHERE id=?",
            (run_id,),
        )
        # Add a PR citation comment (merge cards cite their PR by design).
        conn.execute(
            "INSERT INTO task_comments (task_id, body, author, created_at) VALUES (?, ?, ?, ?)",
            (tid, "Merging PR #122 (https://github.com/org/repo/pull/122)", "engineer", 5_000_000),
        )
        conn.execute(
            "UPDATE tasks SET status='ready', current_run_id=NULL, "
            "claim_lock=NULL, claim_expires=NULL, worker_pid=NULL WHERE id=?",
            (tid,),
        )
        conn.commit()

        # Should NOT be blocked: merge-purpose card, regardless of assignee.
        assert kbd.check_respawn_guard(conn, tid) is None
        # Verify the card can be claimed.
        assert kb.claim_task(conn, tid) is not None


def test_respawn_guard_exempt_merge_card_in_body_not_title(kanban_home):
    """A merge-purpose card where 'merge' appears in the body (not title) must
    also be exempt — the keyword check covers both title and body.
    """
    with kbc.connect() as conn:
        tid = kb.create_task(conn, title="Finish merge", assignee="engineer",
                             body="Merge the approved PR #456 into integration after gates clear")
        kb.claim_task(conn, tid)
        run_id = kb.get_task(conn, tid).current_run_id
        conn.execute(
            "UPDATE task_runs SET outcome='completed', status='success', ended_at=5_000_000 WHERE id=?",
            (run_id,),
        )
        conn.execute(
            "INSERT INTO task_comments (task_id, body, author, created_at) VALUES (?, ?, ?, ?)",
            (tid, "PR #456 (https://github.com/org/repo/pull/456) approved", "engineer", 5_000_000),
        )
        conn.execute(
            "UPDATE tasks SET status='ready', current_run_id=NULL, "
            "claim_lock=NULL, claim_expires=NULL, worker_pid=NULL WHERE id=?",
            (tid,),
        )
        conn.commit()

        # Should NOT be blocked: body contains 'merge'.
        assert kbd.check_respawn_guard(conn, tid) is None
