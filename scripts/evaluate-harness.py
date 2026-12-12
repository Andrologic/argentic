#!/usr/bin/env python3
"""Run Argentic's local harness corpus and print one JSON record per case."""

import argparse
import json
import os
from pathlib import Path
import platform
import subprocess
import tempfile


ROOT = Path(__file__).resolve().parents[1]
RUNTIME_TESTS = "standalone::tests::argentic_tests::"


def build(crate, target, flag):
    command = [
        "cargo", "test", "--offline", "--locked", "--no-run",
        "--message-format=json-render-diagnostics", "--manifest-path", str(ROOT / "crates" / crate / "Cargo.toml"),
        *flag,
    ]
    output = subprocess.run(command, cwd=ROOT, check=True, stdout=subprocess.PIPE, text=True)
    for line in output.stdout.splitlines():
        event = json.loads(line)
        if (
            event.get("reason") == "compiler-artifact"
            and event["target"]["name"] == target
            and event.get("executable")
        ):
            return event["executable"]
    raise RuntimeError(f"No test executable reported for {crate}/{target}")


def measure(binary, case, *, ignored=False):
    # A missing sandbox must not turn a skipped shell exercise into a pass.
    env = {**os.environ, "ARGENTIC_PERF_REPORT_ONLY": "1", "ARGENTIC_REQUIRE_BWRAP": "1", "LC_ALL": "C"}
    with tempfile.TemporaryDirectory(prefix="argentic-evaluation-") as directory:
        metrics = Path(directory) / "metrics"
        command = [
            "/usr/bin/time", "-f", "%e %M", "-o", str(metrics),
            binary, "--exact", case, "--test-threads=1", "--nocapture",
        ]
        if ignored:
            command.append("--ignored")
        run = subprocess.run(command, cwd=ROOT, env=env, capture_output=True, text=True)
        if run.returncode or "1 passed; 0 failed" not in run.stdout:
            raise RuntimeError(f"{case} did not pass\n{run.stdout}\n{run.stderr}")
        elapsed, peak_rss = metrics.read_text().split()
    print(json.dumps({
        "case": case,
        "passed": True,
        "elapsed_seconds": float(elapsed),
        "peak_rss_kib": int(peak_rss),
        "measurements": [
            line for line in run.stdout.splitlines()
            if line.split(" ... ", 1)[-1].startswith((
                "shell staging ", "scripted harness turn:", "admitted MCP catalogue:",
                "checkpoint credential cycle ", "checkpoint crash ", "checkpoint retention:",
                "MCP crash ", "MCP SQLite full:",
                "request history bound:",
                "compaction reference:",
                "concurrent runs:", "publication saturation:", "publication crash ",
                "provider fault ",
                "run request budget:",
                "start burst:",
                "run capacity:",
                "work fanout:",
                "delivery backlog:",
                "long mailbox:",
                "registry stop selection:",
                "retired task receipts:",
                "concurrent process launch:",
                "coding context:",
            ))
        ],
    }), flush=True)


def measure_coding(runtime, engine, harness, workspace):
    """Run the same named checks in isolation and in the full local corpus."""
    for case in (
        "delegation_stops_consecutive_reads_before_the_last_parent_request",
        "delegation_recognizes_the_last_child_attempt_after_a_retry",
    ):
        measure(runtime, RUNTIME_TESTS + "delegation::" + case)
    measure(engine, "context_pressure_keeps_the_latest_parallel_reads_and_their_cursors")
    measure(runtime, RUNTIME_TESTS + "workspace_edits_and_denied_writes_go_through_the_host")
    for case in (
        "r#loop::tests::cancelling_delegation_releases_the_parent_attempt_for_the_next_work",
        "r#loop::tests::read_cycle::alternating_read_cycle_warns_once_and_stops_before_the_turn_limit",
        "r#loop::tests::read_cycle::model_can_submit_immediately_after_the_warning",
        "r#loop::tests::read_conflicts::rereading_and_overwriting_in_one_reply_cannot_adopt_an_external_edit",
        "r#loop::tests::read_conflicts::omitted_reread_does_not_clear_a_conflict_until_the_model_sees_a_fresh_page",
        "tools::read_versions_tests::a_move_carries_the_source_version_and_tracks_the_vacated_path",
    ):
        measure(harness, case)
    for case in (
        "patch_places_changes_and_insertions_after_exact_anchors",
        "patch_rejects_missing_or_ambiguous_context_before_publication",
        "large_build_logs_keep_both_final_diagnostics_without_changing_check_capture",
        "context_pressure_keeps_the_first_and_last_diagnostics_of_each_shell_stream",
    ):
        measure(workspace, case)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--coding-only", action="store_true",
                        help="Measure file edits, tool context, repeated reads and delegation only")
    args = parser.parse_args()
    if platform.system() != "Linux":
        raise SystemExit("Local measurements require Linux and GNU time at /usr/bin/time.")
    print(json.dumps({
        "environment": platform.platform(),
        "revision": subprocess.check_output(
            ["git", "rev-parse", "HEAD"], cwd=ROOT, text=True,
        ).strip(),
        "worktree_dirty": bool(subprocess.check_output(
            ["git", "status", "--porcelain"], cwd=ROOT, text=True,
        ).strip()),
        "provider": "synthetic loopback",
        "suite": "coding" if args.coding_only else "full",
        "model_token_measurements": None,
        "staging_files": int(os.environ.get("ARGENTIC_BENCH_FILES", 20_000)),
        "staging_bytes_per_file": int(os.environ.get("ARGENTIC_BENCH_FILE_SIZE", 10_000)),
    }), flush=True)
    runtime = build("argentic-runtime", "argentic_runtime", ["--lib"])
    engine = build("argentic-harness", "engine", ["--test", "engine"])
    harness = build("argentic-harness", "argentic_harness", ["--lib"])
    workspace = build("argentic-harness", "workspace_tools", ["--test", "workspace_tools"])
    measure_coding(runtime, engine, harness, workspace)
    if args.coding_only:
        return
    measure(runtime, "tasks::recovery_tests::cleanup_attachment_closes_before_parent_join_completes")
    measure(runtime, "tasks::recovery_tests::stop_selection_after_retiring_many_streams")
    measure(runtime, "tasks::recovery_tests::retired_request_receipts_scale_without_reopening_ids")
    measure(runtime, "tasks::recovery_tests::concurrent_launch_does_not_block_an_independent_stop")
    measure(runtime, "standalone::tests::start_burst_is_bounded_until_a_detached_start_attaches")
    measure(runtime, "standalone::tests::run_capacity_holds_through_start_and_releases_at_supervisor_completion")
    measure(runtime, "standalone::tests::run_capacity_is_returned_after_start_commit_rolls_back")
    for case in (
        "reads_and_submits_schema_valid_result",
        "h14_compaction_summarizes_old_turns_and_preserves_the_active_wire_prefix",
        "resumed_work_keeps_its_current_reference_during_compaction",
        "a_write_approval_is_one_shot_and_stop_cancels_the_next_ask",
        "stalled_argentic_streams_leave_other_runs_progressing",
        "active_work_budget_fanout_reference",
        "active_work_budget_fanout_reuses_a_slot_and_stops_pending_work",
        "active_work_budget_steers_running_work_before_a_deferred_start",
        "delivery_backlog_reference",
        "delivery_backlog_bounds_disk_growth_without_losing_receipts",
        "long_mailbox_run_keeps_completed_journal_replayable",
        "unrelated_delivery_and_stop_survive_damaged_input_history",
        "provider_faults_preserve_only_confirmed_workspace_effects",
        "h14_argentic_run_request_limit_spans_activations_and_isolates_runs",
        "run_request_limits_keep_concurrent_runs_isolated",
        "messages_faults_preserve_only_confirmed_workspace_effects",
        "responses_faults_preserve_only_confirmed_workspace_effects",
        "argentic_review_spends_the_same_http_request_allowance",
        "h14_argentic_compaction_reserves_the_last_http_request",
        "delegation::delegation_charges_parent_turns_and_tokens",
        "stop_delivers_partial_publication_to_the_host",
        "restart_fences_an_unconfirmed_workspace_publication",
        "publication_journal_errors_fence_workspace_writes",
        "a_host_restart_interrupts_argentic_runs_and_new_runs_start_fresh",
        "restart_uses_only_a_durably_accepted_argentic_checkpoint",
        "long_session_retains_only_its_latest_checkpoint_payload",
        "restart_fences_an_unconfirmed_remote_mcp_effect",
        "agent_mcp_uses_per_tool_rules_and_joins_after_stop",
        "sqlite_full_refuses_first_mcp_dispatch_and_preserves_prior_work",
        "restart_checks_the_provider_credential_before_sending_history",
        "agent_mcp_uses_a_large_admitted_catalogue_across_turns",
        "agent_mcp_defers_a_large_admitted_catalogue_until_search",
        "deferred_mcp_search_uses_tool_definitions_on_messages_and_responses",
        "deferred_mcp_recovers_from_a_changed_catalogue_and_checks_revocation",
        "deferred_mcp_approval_refuses_a_schema_changed_while_waiting",
        "deferred_mcp_stop_cancels_the_listing_after_approval",
        "agent_mcp_stops_discovery_when_the_combined_catalogue_is_too_large",
    ):
        measure(runtime, RUNTIME_TESTS + case)
    measure(engine, "starting_work_rejects_an_oversized_current_reference")
    measure(engine, "history_limit_includes_admitted_steering_before_delivery")
    measure(engine, "scripted_turn_overhead", ignored=True)
    measure(harness, "providers::http::tests::initial_pool_matches_the_requests_and_the_other_pool_is_lazy")
    measure(harness, "providers::request_budget_tests::simultaneous_works_share_the_run_limit_without_spending_rejected_attempts")
    measure(harness, "tools::mutation::tests::directory_sync_failure_keeps_publication_intent_open")
    measure(harness, "tools::shell::workspace::tests::shell_staging", ignored=True)


if __name__ == "__main__":
    main()
