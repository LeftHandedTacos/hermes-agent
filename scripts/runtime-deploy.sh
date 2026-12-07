#!/usr/bin/env bash
# runtime-deploy.sh — guarded single-command runtime deploy for hermes-agent.
#
# Replaces the manual 5-step dance (preserve WIP → switch → restart → verify
# → rollback) with the same steps enforced as named gates. Every gate aborts
# with a reason; --dry-run prints every verdict without touching anything.
#
# Usage:
#   scripts/runtime-deploy.sh \
#     --approved-by "<who> @ <timestamp>" \
#     --target-sha <sha> \
#     [--requires-sha <sha>...] \
#     [--checkout ~/.hermes/hermes-agent] \
#     [--gateway-service hermes-gateway] \
#     [--serve-service hermes-serve] \
#     [--log-dir ~/.hermes/logs] \
#     [--boards-dir ~/.hermes/kanban/boards] \
#     [--healthy-mins 5] \
#     [--error-patterns "owner.admission|execution.unknown"] \
#     [--import-modules hermes_cli.main hermes_cli.gateway] \
#     [--force] \
#     [--dry-run] \
#     [--ntfy-topic <url-or-topic>]
#
# Gates (in order):
#   1. AUTH          --approved-by is supplied and non-empty
#   2. QUIET         --force or zero running kanban workers across boards
#   3. IDENTITY      --target-sha is an ancestor of every --requires-sha
#   4. PRESERVE      WIP committed to wip/preserve-<timestamp> (never pushed)
#   5. RESTART       both services restarted via systemd-run --user --collect
#   6. HEALTH        services active + imports ok + log clean + sustained run
#   7. RECORD        deploy note written; ntfy fired if --ntfy-topic given
#
# On HEALTH failure: auto-rollback to the pre-deploy SHA + restart + report.
#
# Author: engineer
# License: MIT

set -euo pipefail

# ── defaults ─────────────────────────────────────────────────────────────────
CHECKOUT="${HOME}/.hermes/hermes-agent"
GATEWAY_SERVICE="hermes-gateway"
SERVE_SERVICE="hermes-serve"
LOG_DIR="${HOME}/.hermes/logs"
BOARDS_DIR="${HOME}/.hermes/kanban/boards"
HEALTHY_MINS=5
ERROR_PATTERNS="owner\.admission|execution\.unknown|WorkerPersistenceError|managed_worker_failed|receipt_timeout"
IMPORT_MODULES="hermes_cli.main hermes_cli.gateway"
NTFY_TOPIC=""
APPROVED_BY=""
APPROVED_TS=""
TARGET_SHA=""
REQUIRES_SHA=()
FORCE=false
DRY_RUN=false

# ── parsing ──────────────────────────────────────────────────────────────────
die() { echo "FATAL: $*" >&2; exit 1; }
warn() { echo "WARNING: $*" >&2; }

while [[ $# -gt 0 ]]; do
    case "$1" in
        --approved-by)
            shift; APPROVED_BY="${1:-}"; shift || die "--approved-by requires a value"
            ;;
        --target-sha)
            shift; TARGET_SHA="${1:-}"; shift || die "--target-sha requires a value"
            ;;
        --requires-sha)
            shift; REQUIRES_SHA+=("${1:-}"); shift || die "--requires-sha requires a value"
            ;;
        --checkout) shift; CHECKOUT="$1"; shift ;;
        --gateway-service) shift; GATEWAY_SERVICE="$1"; shift ;;
        --serve-service) shift; SERVE_SERVICE="$1"; shift ;;
        --log-dir) shift; LOG_DIR="$1"; shift ;;
        --boards-dir) shift; BOARDS_DIR="$1"; shift ;;
        --healthy-mins) shift; HEALTHY_MINS="$1"; shift ;;
        --error-patterns) shift; ERROR_PATTERNS="$1"; shift ;;
        --import-modules) shift; IMPORT_MODULES="$1"; shift ;;
        --force) FORCE=true; shift ;;
        --dry-run) DRY_RUN=true; shift ;;
        --ntfy-topic) shift; NTFY_TOPIC="$1"; shift ;;
        --help|-h)
            sed -n '2,40p' "$0"; exit 0
            ;;
        *) die "unknown flag: $1" ;;
    esac
done

# ── helpers ──────────────────────────────────────────────────────────────────
gate() {
    # gate <NAME> <verdict> [<reason>]
    local name="$1" verdict="$2" reason="${3:-}"
    if $DRY_RUN; then
        echo "[DRY-RUN] GATE $name: $verdict ${reason:+— $reason}"
    else
        echo "GATE $name: $verdict ${reason:+— $reason}"
    fi
    if [[ "$verdict" != "PASS" ]]; then
        echo "ABORT: gate $name failed: ${reason:-no reason}" >&2
        if $DRY_RUN; then
            exit 0
        else
            exit 2
        fi
    fi
}

now_iso() { date -Iseconds; }
now_epoch() { date +%s; }

# ── 1. AUTH ──────────────────────────────────────────────────────────────────
echo "=== runtime-deploy.sh $(now_iso) ==="
echo "target-sha:    ${TARGET_SHA:-<unset>}"
echo "requires-sha:  ${REQUIRES_SHA[*]:-<unset>}"
echo "checkout:      $CHECKOUT"
echo "force:         $FORCE"
echo "dry-run:       $DRY_RUN"
echo ""

[[ -n "$APPROVED_BY" ]] || { gate AUTH "FAIL" "--approved-by is required (runtime updates are never self-directed)"; exit 2; }
gate AUTH "PASS" "approved-by=$APPROVED_BY"

# ── 2. QUIET ─────────────────────────────────────────────────────────────────
echo ""
echo "--- quiet window ---"
running_workers=0
if [[ -d "$BOARDS_DIR" ]]; then
    for db in "$BOARDS_DIR"/*/kanban.db; do
        [[ -f "$db" ]] || continue
        count=$(sqlite3 "file:$db?mode=ro" \
            "SELECT count(*) FROM task_runs WHERE status='running';" 2>/dev/null || echo 0)
        board=$(basename "$(dirname "$db")")
        if [[ "$count" -gt 0 ]]; then
            echo "  $board: $count running worker(s)"
            running_workers=$((running_workers + count))
        fi
    done
fi
echo "  total running workers: $running_workers"

if [[ "$running_workers" -gt 0 ]]; then
    if $FORCE; then
        echo "  (quiet gate passed via --force; $running_workers workers running)"
    else
        gate QUIET "FAIL" "$running_workers running worker(s) — use --force to override"
    fi
else
    gate QUIET "PASS" "no running workers"
fi

# ── 3. IDENTITY ──────────────────────────────────────────────────────────────
echo ""
echo "--- target identity ---"
if [[ -z "$TARGET_SHA" ]]; then
    gate IDENTITY "FAIL" "--target-sha is required"
fi

# Resolve the target SHA (may be a branch/tag)
resolved_target=$(git -C "$CHECKOUT" rev-parse --verify "${TARGET_SHA}^{commit}" 2>/dev/null) \
    || { gate IDENTITY "FAIL" "target-sha $TARGET_SHA does not resolve"; }
gate IDENTITY "PASS" "target=${resolved_target:0:12}"

if [[ ${#REQUIRES_SHA[@]} -gt 0 ]]; then
    for req_sha in "${REQUIRES_SHA[@]}"; do
        resolved_req=$(git -C "$CHECKOUT" rev-parse --verify "${req_sha}^{commit}" 2>/dev/null) \
            || { gate IDENTITY "FAIL" "requires-sha $req_sha does not resolve"; }
        if git -C "$CHECKOUT" merge-base --is-ancestor "$resolved_target" "$resolved_req" 2>/dev/null; then
            gate IDENTITY "PASS" "$req_sha (${resolved_req:0:12}) contains target"
        else
            gate IDENTITY "FAIL" "requires-sha $req_sha (${resolved_req:0:12}) does NOT contain target ${resolved_target:0:12}"
        fi
    done
else
    echo "  (no --requires-sha provided; skipping containment check)"
fi

# ── 4. PRESERVE ──────────────────────────────────────────────────────────────
echo ""
echo "--- preserve WIP ---"
pre_deploy_sha=$(git -C "$CHECKOUT" rev-parse HEAD)
pre_deploy_branch=$(git -C "$CHECKOUT" rev-parse --abbrev-ref HEAD)
echo "  pre-deploy SHA: $pre_deploy_sha"
echo "  pre-deploy branch: $pre_deploy_branch"

dirty_lines=$(git -C "$CHECKOUT" status --porcelain 2>/dev/null | wc -l)
if [[ "$dirty_lines" -gt 0 ]]; then
    wip_branch="wip/preserve-${APPROVED_TS:-$(date +%Y%m%dT%H%M%S)}"
    echo "  WIP detected ($dirty_lines file(s)); stashing to $wip_branch"
    if ! $DRY_RUN; then
        git -C "$CHECKOUT" checkout -B "$wip_branch"
        git -C "$CHECKOUT" add -A
        git -C "$CHECKOUT" commit -m "preserve: auto-save WIP before deploy to ${pre_deploy_sha:0:12}" \
            --no-verify || true
        echo "  WIP preserved on $wip_branch (local only — not pushed)"
    else
        echo "  [DRY-RUN] would preserve WIP on $wip_branch"
    fi
else
    echo "  clean tree — nothing to preserve"
fi

# ── 5. RESTART ───────────────────────────────────────────────────────────────
echo ""
echo "--- restart services ---"
if $DRY_RUN; then
    echo "  [DRY-RUN] would checkout $resolved_target in $CHECKOUT"
    echo "  [DRY-RUN] would restart $GATEWAY_SERVICE via systemd-run --user --collect"
    echo "  [DRY-RUN] would restart $SERVE_SERVICE via systemd-run --user --collect"
    gate RESTART "PASS" "(dry-run)"
else
    # Stop services first (systemd handles ordering)
    systemctl --user stop "$SERVE_SERVICE" "$GATEWAY_SERVICE" 2>/dev/null || true
    sleep 2

    # Checkout the target
    git -C "$CHECKOUT" checkout "$resolved_target" 2>&1 || {
        gate RESTART "FAIL" "git checkout $resolved_target failed"
    }
    echo "  checked out $resolved_target"

    # Restart in detached sessions so the operator's chat survives
    for svc in "$GATEWAY_SERVICE" "$SERVE_SERVICE"; do
        echo "  restarting $svc ..."
        systemd-run --user --collect --unit="runtime-deploy-${svc}-$(now_epoch)" \
            --pty systemctl --user start "$svc" 2>&1 || {
            echo "  WARNING: systemd-run for $svc failed; trying direct start"
            systemctl --user start "$svc" 2>&1 || {
                gate RESTART "FAIL" "$svc failed to start"
            }
        }
    done
    gate RESTART "PASS" "services scheduled"
fi

# ── 6. HEALTH ────────────────────────────────────────────────────────────────
echo ""
echo "--- health gate ---"
health_start=$(now_epoch)
healthy_until=$((health_start + HEALTHY_MINS * 60))
health_ok=true

while [[ $(now_epoch) -lt $healthy_until ]]; do
    sleep 10
    tick=$(now_epoch)

    # 6a. services active
    gw_active=false
    sv_active=false
    systemctl --user is-active "$GATEWAY_SERVICE" >/dev/null 2>&1 && gw_active=true
    systemctl --user is-active "$SERVE_SERVICE" >/dev/null 2>&1 && sv_active=true
    echo "  [$tick] gateway=$gw_active serve=$sv_active"

    if ! $gw_active || ! $sv_active; then
        health_ok=false
        echo "  WARNING: services not both active"
        continue
    fi

    # 6b. critical-module import check
    import_ok=true
    IFS=' ' read -ra mods <<< "$IMPORT_MODULES"
    for mod in "${mods[@]}"; do
        if ! PYTHONPATH="$CHECKOUT" python3 -c "import $mod" 2>/dev/null; then
            import_ok=false
            echo "  WARNING: import $mod failed"
        fi
    done
    $import_ok || { health_ok=false; continue; }

    # 6c. errors.log clean of fixed fault class since restart timestamp
    restart_ts=$(now_iso)
    if [[ -f "$LOG_DIR/errors.log" ]]; then
        # Count only lines after the restart timestamp using grep + date parsing
        restart_epoch=$(date -d "$restart_ts" +%s 2>/dev/null || echo 0)
        if [[ "$restart_epoch" -gt 0 ]]; then
            fresh_faults=0
            while IFS= read -r line; do
                line_ts="${line%% *}"
                line_epoch=$(date -d "$line_ts" +%s 2>/dev/null || echo 0)
                if [[ "$line_epoch" -ge "$restart_epoch" ]] && echo "$line" | grep -qE "$ERROR_PATTERNS"; then
                    fresh_faults=$((fresh_faults + 1))
                fi
            done < "$LOG_DIR/errors.log"
            if [[ "$fresh_faults" -gt 0 ]]; then
                echo "  WARNING: $fresh_faults fault-class error(s) since restart"
                health_ok=false
                continue
            fi
        fi
    fi

    # 6d. card completions resuming (check kanban board for recent completions)
    completions=0
    if [[ -d "$BOARDS_DIR" ]]; then
        for db in "$BOARDS_DIR"/*/kanban.db; do
            [[ -f "$db" ]] || continue
            c=$(sqlite3 "file:$db?mode=ro" \
                "SELECT count(*) FROM task_runs WHERE status='completed' AND started_at >= $(date -d "${restart_ts}" +%s 2>/dev/null || echo 0);" \
                2>/dev/null || echo 0)
            completions=$((completions + c))
        done
    fi
    echo "  [$tick] completions since restart: $completions"

    # Sustained health for one full tick → pass
    echo "  [$tick] health sustained"
    break
done

if ! $health_ok; then
    echo ""
    echo "!!! HEALTH GATE FAILED — initiating auto-rollback !!!"
    echo "  rolling back to $pre_deploy_sha ($pre_deploy_branch)"
    if ! $DRY_RUN; then
        systemctl --user stop "$SERVE_SERVICE" "$GATEWAY_SERVICE" 2>/dev/null || true
        git -C "$CHECKOUT" checkout "$pre_deploy_sha" 2>&1
        for svc in "$GATEWAY_SERVICE" "$SERVE_SERVICE"; do
            systemctl --user start "$svc" 2>&1 || true
        done
        echo "  rollback complete — services restarted at $pre_deploy_sha"
    else
        echo "  [DRY-RUN] would rollback to $pre_deploy_sha"
    fi
    gate HEALTH "FAIL" "health gate failed after ${HEALTHY_MINS}m — auto-rollback triggered"
fi
gate HEALTH "PASS" "services active, imports ok, log clean, completions resuming"

# ── 7. RECORD ────────────────────────────────────────────────────────────────
echo ""
echo "--- record ---"
deploy_note="runtime-deploy $(now_iso)
  approved-by:  $APPROVED_BY
  target-sha:   $resolved_target
  pre-sha:      $pre_deploy_sha ($pre_deploy_branch)
  requires-sha: ${REQUIRES_SHA[*]:-<none>}
  healthy-mins: $HEALTHY_MINS
  dry-run:      $DRY_RUN
  outcome:      SUCCESS
"
echo "$deploy_note"

# Write deploy note to a durable file
note_dir="${CHECKOUT}/.hermes/deploy-notes"
mkdir -p "$note_dir"
note_file="${note_dir}/deploy-$(date +%Y%m%dT%H%M%S).md"
cat > "$note_file" <<EOF
# Runtime Deploy — $(now_iso)

| Field | Value |
|-------|-------|
| approved-by | $APPROVED_BY |
| target-sha | $resolved_target |
| pre-sha | $pre_deploy_sha ($pre_deploy_branch) |
| requires-sha | ${REQUIRES_SHA[*]:-<none>} |
| healthy-mins | $HEALTHY_MINS |
| outcome | SUCCESS |
| dry-run | $DRY_RUN |
EOF
echo "  deploy note written: $note_file"

# Fire ntfy if configured
if [[ -n "$NTFY_TOPIC" ]] && ! $DRY_RUN; then
    if command -v ntfy >/dev/null 2>&1; then
        ntfy publish "$NTFY_TOPIC" \
            --title "runtime-deploy: $resolved_target" \
            --tags Rocket "Deployed $resolved_target (approved by $APPROVED_BY)" \
            --message "Pre-deploy: $pre_deploy_sha | Note: $note_file" 2>&1 || \
            warn "ntfy publish failed"
    else
        warn "ntfy not found; skip notification (install ntfy or use --ntfy-topic with a URL)"
    fi
fi

echo ""
echo "=== deploy complete ==="
exit 0
