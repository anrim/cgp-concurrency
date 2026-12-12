# Acceptance audit of the stream-input foundation

This snapshot covers the `acceptance` integration target in `cgp-concurrency-tests` at `4693056` on `feat/stream-input-contract`. Its base is `b16d881`. The integration candidate at `824dcf9` had 143 cases after bounded map landed. Examples with embedded tests, doctests, other integration targets and unit tests have their own harnesses.

## Acceptance after migration at `6ce5360`

| Caller promise | Acceptance case |
| --- | --- |
| A tagged handler receives each complete request exactly once from a singleton, an iterator or an open feed. | [`stream_inputs::each_stream_item_is_one_request`](../crates/tests/cgp-concurrency-tests/tests/acceptance/stream_inputs.rs) |
| A ready sample reaches the caller before EOF while an earlier read waits. Resuming the same feed reveals the read error. | [`http_logs::live_preview_delivers_a_ready_sample_then_resumes_into_the_read_error`](../crates/tests/cgp-concurrency-tests/tests/acceptance/http_logs.rs) |
| The ordered collector, single map, named pipeline and ingest command agree on the exact buckets and malformed count for one finite window. | [`http_logs::three_drained_windows_have_the_same_event_buckets`](../crates/tests/cgp-concurrency-tests/tests/acceptance/http_logs.rs) |

Of the original 143 cases, one stayed in acceptance. Five suites now own
140 of the old cases across `dispatch` (60), `graphs` (50), `facade` (23),
`map_collections` (5) and `blocking` (2). These counts exclude the tests
those suites already owned. Two overlapping checks were consolidated.

- A [single preflight](../crates/tests/cgp-concurrency-tests/tests/dispatch/executor/parallel.rs) constructs the misplaced shared output and asserts the worker runner was never called. It uses an available worker type in each single-runtime build.
- The [native fold regression](../crates/tests/cgp-concurrency-tests/tests/facade/accumulate/yielding.rs) checks the item wake, observable consumption, EOF wake and final sum. The [wired report](../crates/tests/cgp-concurrency-tests/examples/stream_fold/tests.rs) separately proves the tagged handler waits for close before saving.

The two HTTP acceptance cases use the runnable example’s workflow. The
finite report test moved from the example. The former cutoff test split
into the live preview above and an example regression that counts admissions
with the cutoff on the source. That candidate had three release cases and 13 HTTP
example regressions. [Workspace inventory](../TESTING.md#stream-migration-coverage)

## Backup branch comparison

All 204 crate paths from each of the three `backup/stream-inputs-before-*`
snapshots and from `6ce5360` are present. The candidate’s 289 distinct
Rust test function names are present, including both runtime variants where named separately.
The earlier prepared-streams, stream-map, stream-examples and input-contract
branches used different integration-test paths. Their conversion tests are
covered by the [facade attachment suite](../crates/tests/cgp-concurrency-tests/tests/facade/handler_streams.rs).
The [fold EOF test](../crates/tests/cgp-concurrency-tests/tests/facade/accumulate/yielding.rs),
[worker graph preflight](../crates/tests/cgp-concurrency-tests/tests/dispatch/executor/parallel.rs)
and [HTTP cutoff cases](../crates/tests/cgp-concurrency-tests/tests/acceptance/http_logs.rs)
cover the renamed or consolidated cases. The [v0.15 observability plan](../TASKS.md#v0150--stream-observability-for-backpressure-and-failures)
carries forward the prototype’s observer wiring, event boundaries and paused-map checks.

The plan update between `3985168` and `6ce5360` moved selection, search and
reduction into v0.10. The [article publisher](../crates/tests/cgp-concurrency-tests/examples/publish_site/tests.rs)
covers one history as a request from a singleton, an iterator and an open feed.
The [port reader](../crates/main/cgp-concurrency/examples/filter_map.rs) numbers
inputs before selection. The [nested-map example](../crates/main/cgp-concurrency/examples/map_limits.rs)
uses the wired stage itself as a custom limit key.

The older `refactor/concurrency-modules` prototype's blocked-delivery case
survives in the [executor tests](../crates/main/cgp-concurrency/src/executor/tests.rs).
The publishing cases from `backup/combinators-before-task-rework` now run in
the [dispatch suite](../crates/tests/cgp-concurrency-tests/tests/dispatch/input_combinators/publishing.rs).

## How the foundation counted 128 cases

Cargo builds one downstream test binary. Rust's test harness lists one entry per registered test function for the selected feature flags. All 128 entries passed on Rust 1.89. A singleton, an iterator and an open receiver appear in one function and contribute one entry. Twenty shared scenarios have separate Tokio and Smol functions and contribute 40 entries. Some other functions drive both runtimes internally. The two graph properties contribute two entries regardless of the number of generated graphs. The same target lists 77 entries with default features disabled.

| Primary area | All-feature cases |
| --- | ---: |
| Stream input and pipeline | 5 |
| Fold and reduce | 14 |
| Finite collections, search and publication | 20 |
| Graph construction, execution and Hypershell | 50 |
| Executor bindings | 31 |
| Composition, validation and blocking | 8 |
| **Total** | **128** |

The area counts assign each case once by its primary module. For example, the executor group includes graph scheduling on workers. Feature flags, generated inputs, assertions and caller requirements measure different things.

## What changed in the foundation

The base contained 124 cases. Four cases were added, one existing case was revised and renamed, and 123 test definitions carried over unchanged. All five changed cases also passed without runtime features.

| Caller outcome checked by the change | Case |
| --- | --- |
| One tagged pipeline yields intact array requests from a singleton, a borrowed iterator and a live receiver. | `each_stream_item_is_one_request` |
| A named source converts once and feeds a custom stage through public imports. Qualified stream conversions work. | `a_named_source_feeds_a_custom_stage_through_the_facade` (revised) |
| Construction builds the stage, first poll attaches even on an empty feed, and dropping an unpolled pipeline closes the source. | `prepared_pipeline_attaches_once_on_the_first_poll_even_if_pending` |
| Cancelling a finite fold at a cooperative yield leaves its borrowed iterator at the first unread item. | `finite_fold_leaves_the_same_unread_tail_at_a_yield` |
| The direct native fold consumes a live item, waits for closure and returns the updated seed. | `native_fold_finishes_on_close_after_consuming_a_live_item` |

## Findings at the foundation revision

1. **Strengthen the three-source caller.** The current helper uses `ReturnInput`. It proves that array boundaries survive and that a live source delivers before EOF. It would still pass if an ordinary per-item handler were accidentally bypassed in a caller. Run a tagged handler with an observable effect under the same three-source test, then assert the call record contains exactly the supplied requests, in order. The existing composed-stage test independently covers lazy polling and an output borrowed from the application. [Three-source caller](../crates/tests/cgp-concurrency-tests/tests/acceptance/stream_inputs.rs) · [Composed stages](../crates/main/cgp-handler-extra/tests/stream.rs)
2. **Check the other half of unpolled drop.** The first-poll test observes receiver closure and zero attachments. Its prepared stage holds a reference and has no observable destructor. Give that fixture a drop counter and require one release when the caller drops the unpolled pipeline. This checks the documented ownership promise inside the existing case. [Lifecycle test](../crates/tests/cgp-concurrency-tests/tests/facade/handler_streams.rs) · [Pipeline contract](../crates/main/cgp-handler-extra/src/stream.rs)
3. **Run inline regressions in the runtime-free configuration.** The parent module gates three inline-only tests on Tokio or Smol. They cover borrowing the context, preserving `Send` with a dispatch-only tag, and dropping an inline filter. All three disappear from the 77-case runtime-free listing. Put these cases and the inline fixtures they need in an unconditional module. Keep the local and worker variants with their providers. [Module gate](../crates/tests/cgp-concurrency-tests/tests/dispatch/main.rs) · [Inline cases](../crates/tests/cgp-concurrency-tests/tests/dispatch/executor/combinators.rs)
4. **Consolidate where the executor cannot affect the outcome.** Both worker wrappers for `rejects_foreign_shared_output` create the same misplaced cache and assert that validation rejects it before the runner is called. Preserve that precise input once with a worker-typed graph. Retain both runtimes for sibling overlap, panic propagation, drop and unread-result release, where work actually runs. [Worker graph cases](../crates/tests/cgp-concurrency-tests/tests/dispatch/executor/parallel.rs)
5. **Report a caller outcome and its configuration coverage separately.** For the foundation, report the three-source caller, the four adjacent dispatch, lifecycle and compatibility checks, and the full regression result. For later migrations, trace a caller entering through a stream and retain direct probes of compatibility APIs, validation and cancellation. A green graph property or a runtime-specific panic test alone supplies no evidence that a stream caller was migrated.

## All 128 cases by contract

Each test below belongs to one row of the area totals above. Paired runtime wrappers use `{smol,tokio}_` for the two actual name prefixes. Search by the function suffix with the harness command at the end. These are review findings for the named commit.

### Stream input and pipeline

- **Accept all three sources (1).** Keep one facade caller for the three sources. It checks array boundaries, order and live delivery. Strengthen the per-request invocation check described below.
  `each_stream_item_is_one_request`.
- **Custom stage, public imports and lifecycle (4).** Keep the custom-stage and prelude checks. The empty-source close test requires an actual wake on close. The setup test checks that attachment waits for the first poll, including a pending poll.
  `a_named_source_feeds_a_custom_stage_through_the_facade`, `facade_prelude_keeps_try_stream_conversion_unambiguous`, `open_source_wakes_its_consumer_and_ends_on_close`, `prepared_pipeline_attaches_once_on_the_first_poll_even_if_pending`.

### Fold and reduce

- **Borrowing and ownership (5).** Keep owned-drop and borrowed-result cases. The finite and stream drop paths accept different public input types. Local step state and a dispatch-only non-Send tag exercise distinct bounds.
  `cancelling_a_pending_stream_step_drops_the_seed_item_and_owned_tail`, `dropping_a_pending_fold_releases_the_accumulator_item_and_unread_tail`, `fold_futures_are_send_with_a_non_send_tag_and_borrowed_input`, `runs_with_an_rc_held_by_the_step`, `reduce_can_return_a_borrow_from_the_input`.
- **Open feed, yields and finite compatibility (5).** Keep close wakeups, self-wakes, ordered progress and unread tails. The direct fold and tagged handler overlap on close. Share the open-feed fixture if these paths change together.
  `open_stream_fold_wakes_on_input_and_finishes_on_close`, `dropping_at_a_yield_leaves_the_next_item_in_the_stream`, `finite_fold_leaves_the_same_unread_tail_at_a_yield`, `long_ready_stream_wakes_and_resumes_to_the_full_sum`, `native_fold_finishes_on_close_after_consuming_a_live_item`.
- **Whole folds and reductions as jobs (4).** Keep the shared provider checks. They submit entire finite operations to local and worker executors.
  `{smol,tokio}_local_steps_hold_rc_across_await`, `{smol,tokio}_workers_run_whole_sequences`.

### Finite collections, search and publication

- **Selection and limits (6).** Keep the borrowed and owned pipe, per-call limits and release of failed or skipped inputs while an earlier match waits.
  `borrowed_predicate_moves_matches_and_keeps_errors_in_the_pipe`, `filter_allows_an_inline_predicate_to_hold_rc_across_await`, `filter_reads_the_public_stage_limit_once_and_obeys_it_across_refills`, `filter_releases_rejections_and_failures_before_the_first_match_finishes`, `{smol,tokio}_runs_the_owned_pipe`.
- **Publication under backpressure (4).** Keep as regressions for an unsent document, an unread tail and ownership of already delivered matches. These scenarios exercise application queues.
  `cancelling_a_blocked_route_releases_only_the_unsent_document`, `closing_a_full_inbox_returns_the_unsent_match_and_leaves_the_batch_tail`, `closing_the_selected_inbox_returns_the_unsent_document`, `dropping_a_batch_stream_releases_only_undelivered_matches`.
- **Search (5).** Keep borrowed inline, local Rc and owned worker searches. Their finite inputs leave open-feed early exit to the stream-search increment.
  `inline_searches_borrow_titles_across_the_predicate_await`, `{smol,tokio}_local_searches_hold_rc_across_await`, `{smol,tokio}_workers_run_whole_searches`.
- **Map and FilterMap (5).** Keep bounded refill, nested stage limits, selected None, all-skipped input and result order. The tests use the finite APIs.
  `filter_map_drains_an_all_skipped_batch_with_one_slot`, `filter_map_keeps_a_selected_none`, `filter_map_reads_its_own_limit_once_and_refills_after_skips`, `nested_maps_read_each_stage_limit_once_per_invocation`, `refills_after_error_and_success_while_first_item_is_pending`.

### Graph construction, execution and Hypershell

- **Validation before execution (8).** Keep the invalid inputs and the zero-side-effect assertions. The distinct graph errors reach the caller before a handler or scheduling provider starts.
  `cancelling_before_first_poll_validates_before_binding_or_running`, `registers_distinct_nodes_and_validates_without_starting_handlers`, `rejects_disconnected_cycle_before_root`, `rejects_foreign_ordering_and_value_edges_before_root`, `rejects_foreign_shared_inputs_and_requests_before_starting_work`, `rejects_unknown_ordering_endpoints_before_root`, `rejects_zero_limit_before_root`, `validates_requested_outputs_before_calling_provider`.
- **Value transfer and scheduling (8).** Keep ownership, dependency order, slot refill and release of unrequested values. A spare handle retaining a producer can keep a consumer blocked.
  `an_empty_request_still_runs_every_node`, `diamond_waits_for_both_branches_and_preserves_edge_order`, `extend_an_owned_inline_graph_with_a_shorter_borrow`, `one_producer_supplies_the_same_arc_to_two_handlers_and_the_caller`, `refills_at_two_and_waits_for_unrequested_root`, `shared_handles_do_not_keep_a_completed_graphs_value_alive`, `spare_shared_handle_allows_channel_to_close_after_registered_reads`, `then_moves_a_non_clone_value_into_a_single_consumer`.
- **Failure, cancellation and runner contracts (5).** Keep the first failure, drain, cancellation wake and early provider completion regressions.
  `cancellation_wakes_a_parked_provider_and_drains_only_its_admitted_node`, `cancelling_during_an_error_drain_preserves_the_first_error`, `draining_releases_skipped_inputs_and_unclaimed_outputs`, `drains_active_handlers_without_refilling_and_returns_first_observed_error`, `early_provider_success_is_reported_before_reading_outputs`.
- **Generated graphs (2).** Keep the two property tests. They check scheduling against reachability and output ownership against the selected producer across generated inputs.
  `owned_chain_preserves_shared_inputs`, `validation_and_execution_agree_with_reachability`.
- **Drop and cleanup (8).** Keep pending and unpolled drop, cancellation, provider cleanup and blocking work that retains its slot until exit.
  `a_handler_can_cancel_without_refilling_in_the_same_poll`, `{smol,tokio}_running_closure_keeps_its_slot_on_graph_drop_or_cancel`, `cancel_signals_handlers_then_waits_for_cleanup_without_starting_dependents`, `cancellation_during_a_wrapped_runners_cleanup_preserves_the_handler_error`, `dropping_a_pending_run_releases_active_handlers_and_retained_values_once`, `dropping_an_unpolled_run_releases_inputs_without_starting_handlers`, `facade_finishes_an_error_drain_after_the_provider_returns`.
- **Nested graph stages (10).** Keep per-run scope, independent sibling cancellation, nested limits, validation before admission and concrete error propagation.
  `a_custom_scope_binding_links_the_dag_to_its_invocation`, `a_dag_entered_while_its_parent_drains_inherits_cancellation`, `a_signalled_parent_still_validates_before_skipping_admission`, `cancelling_a_child_leaves_parent_and_sibling_tokens_unsignalled`, `cancelling_a_parent_closes_inner_admission_and_drains_the_active_child`, `concurrent_roots_on_one_app_isolate_their_nested_pipeline_stages`, `dag_preserves_the_concrete_child_error`, `dag_raises_incomplete_when_runner_returns_early`, `dag_raises_validation_error_before_invoking_runner`, `nested_dag_holds_one_outer_slot_while_both_children_run`.
- **Hypershell definitions (9).** Keep builder parity, name hygiene, binding, limit reads and declared output order. Macro hygiene belongs in the macro regression report. Local and worker runs check the generated public interface.
  `composite_validation_rejects_zero_before_a_command_starts`, `generated_names_leave_command_and_limit_paths_in_scope`, `nested_commands_follow_the_context_binding`, `repeated_command_edges_select_the_specified_registration`, `shared_fan_out_matches_the_rust_builder`, `shared_terminals_keep_their_declaration_order`, `{smol,tokio}_runs_local_and_worker_commands`, `the_same_graph_reads_its_limit_once_per_call_and_bounds_ready_roots`.

### Executor bindings

- **Inline placement and type bounds (3).** Move these three inline-only cases out of the runtime-gated module so they also run in the runtime-free suite.
  `dropping_inline_filters_releases_the_batch`, `inline_branches_preserve_send_with_a_non_send_tag`, `inline_calls_borrow_the_context`.
- **Bounded filters on workers (5).** Keep distinct worker threads, panic ordering, drop, a dispatch-only tag and non-Sync owned input. Several of these single test functions invoke both runtimes.
  `dropping_worker_filters_aborts_pending_work_and_stops_intake`, `filters_keep_worker_panics_in_order_with_handler_errors`, `filters_overlap_on_distinct_worker_threads`, `filters_preserve_a_non_send_tag_across_worker_bindings`, `worker_filter_can_own_a_non_sync_item_when_the_predicate_ends_its_borrow`.
- **Context cloning and wired combinators (4).** Keep placement-specific context ownership and worker dispatch. The wired-combinator wrappers share several assertions covering join, map, parallel branches, panic and drop.
  `{smol,tokio}_calls_share_one_context_clone`, `{smol,tokio}_runs_wired_combinators`.
- **Worker graph lifecycle (2).** Keep shared assertions over six exits, including cancellation during error draining and dropping a cancelled join.
  `{smol,tokio}_drains_and_aborts_spawned_nodes`.
- **Local tasks (5).** Keep Rc ownership, a pending local predicate and abort. The owned-local-branches wrappers also run graphs, groups, unread-result release and nested cleanup. Attribute those results to their separate contracts.
  `dropping_local_filters_aborts_pending_work_and_stops_intake`, `filter_allows_a_local_predicate_to_hold_rc_across_await`, `filters_keep_owned_rc_inputs_in_local_tasks`, `{smol,tokio}_runs_owned_local_branches`.
- **Worker graphs (12).** Keep runtime-specific panic, release, overlap and scheduling evidence. Consolidate pre-execution foreign-output validation as described below. The inline-parity wrappers cover a graph in a pipe submitted as a job.
  `{smol,tokio}_raises_node_panics`, `{smol,tokio}_rejects_foreign_shared_output`, `{smol,tokio}_releases_unread_results_before_join`, `{smol,tokio}_respects_limits_and_releases_dependents`, `{smol,tokio}_runs_siblings_on_distinct_workers`, `{smol,tokio}_matches_inline_execution`.

### Composition, validation and blocking

- **Batch, graph and job composition (3).** Keep the difference between per-item errors and skipped graph dependents, and the ability to join jobs after dropping the parent.
  `a_batch_keeps_each_result_while_a_graph_skips_dependents_on_error`, `{smol,tokio}_pipeline_jobs_outlive_the_parent`.
- **Validation before work (3).** Keep borrowed and owned configuration paths. Rejection prevents registration or dispatch, and valid inputs retain their identity.
  `inline_borrows_the_configuration`, `{smol,tokio}_local_and_worker`.
- **Blocking executors (2).** Keep configured local and worker providers, zero-capacity rejection and admission while a blocking slot is occupied.
  `{smol,tokio}_configured_executors`.

## Reproduce the inventory

Run the command below at the merged [stream-input foundation](https://github.com/anrim/cgp-concurrency/commit/c4a0fbb79214bc5099a8880822aa48b354750fed) to list the same 128 cases. With `--no-default-features` it lists 77. At `6ce5360` it lists the three release cases in the table above. The reconstructed series adds an HTTP header regression in the same target. Remove `-- --list` to run them.

```sh
cargo +1.89.0 test --locked -p cgp-concurrency-tests --all-features --test acceptance -- --list
```
