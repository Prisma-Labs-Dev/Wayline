# Changes to the original Cairn core

This is the single record of behavioral changes to the original Cairn engine in Wayline.
The comparison baseline is `oritera/Cairn` at `8e7e0ea`. It includes changes merged since that
base, including runtime controls, CLI usage capture, and optional independent verification.
The translated specifications describe current behavior: [server protocol](specs/server-protocol.md) and
[dispatcher](specs/dispatcher-design.md).

Workflow sequencing, generated workflow goals, artifact delivery, shared workspaces, and
selective historical context are extensions above the original engine. Their design belongs
in [Staged workflows](workflows.md). Command syntax belongs in [Agent creation](agent-creation.md),
and runtime API details belong in [Runtime controls](runtime-controls.md).
[Token usage](usage.md) and [Independent verification](verification.md) describe their current
operating contracts. [Workflow management](workflow-management.md) covers recoverable workflow
Trash; it does not change the original standalone project deletion endpoint.

## Deployment identity and generic worker image

Wayline uses the `wayline` Python project, module, and CLI, `WAYLINE_*` runtime
environment variables, and Wayline-named default data, outbox, session and viewer paths.
`WAYLINE_DB_PATH` selects the server database unless `serve --db-path` overrides it.
`init` writes isolated runtime configuration without credentials; offline `doctor` checks
readiness separately from a live authenticated request.
The deployment rename is a clean break. It does not migrate old Cairn runtime data or
read old `CAIRN_*` variables automatically. See [Installation](installation.md) before
selecting an old database or moving runtime state. Historical benchmark names, commit
hashes, and local evidence paths retain their original spelling.

The worker image is a generic Pi execution environment built from this repository.
The upstream Kali/TSEC image, penetration-testing tool bundle, and its implicit host
services are no longer the default installation. Workflows that need additional tools
must provide their own reviewed image or local environment. This changes the deployment
environment; the fact/intent protocol and standalone goal contracts remain available.

The supported Python range is 3.12 through 3.14, with 3.13 pinned for the default environment.
The locked watchfiles/PyO3 extension failed on Python 3.15, so that version is excluded.
Local mock workers use the installed environment's Python interpreter instead of depending
on an activated shell's `python3`; container mock workers retain their container interpreter.
[Init/doctor tests](../wayline/tests/test_doctor.py) cover offline setup and readiness;
[the wheel smoke](../scripts/check-install.py) checks installation outside the checkout.

Unused Cola layout assets were removed from the packaged dashboard. There were no loaders,
options or repository consumers. Dagre, Klay and ELK layouts remain available.

## Outcome-preserving worker guidance

The bootstrap and reason prompt wrapper now explicitly asks workers to keep the requested
outcome and hard constraints unchanged while adapting methods to new evidence. Suggested
methods or ingredients count as preferences only when the user has not made them
requirements. Required independent work can become parallel intents; mutually exclusive
alternatives require selection before execution. This guidance also applies to standalone
projects. It does not rewrite their goal facts, change completion verification defaults,
or authorize replacing a hard requirement.

Selected workflow alternatives additionally receive an evidence-backed `unavailable`
response contract in bootstrap and reason. Only selected choice projects can use the new
API. Other projects retain their ordinary intent/completion lifecycle. Full choice
selection, fallback, manual recovery, and history contracts belong in
[Staged workflows](workflows.md#choose-one-approach-with-ranked-fallback).

Proof is in [workflow choice tests](../wayline/tests/test_workflow_choices.py), including
local deterministic bootstrap and reason execution, and
[cancellation-drain tests](../wayline/tests/test_choice_runtime_drain.py). These fixtures do
not call live models or establish real-world ingredient availability.

## Project creation and metadata

Before, creating a standalone project required nonempty `title`, `origin`, and `goal`.
Now only a nonempty goal is required. Missing, null, or blank title derives a display title
from the goal's first nonempty line, with whitespace collapsed and at most 96 characters.
Missing, null, or blank origin becomes an empty special `origin` fact. Explicit nonempty
metadata is trimmed and retained. The goal itself is not truncated. Unknown creation fields
are now rejected rather than silently ignored.

This lets an agent start work from a goal without inventing redundant metadata. Existing
complete creation bodies still work. Creation still starts an active project, preserves
initial hints, and defaults `bootstrap_enabled` to true.

The new `PATCH /projects/{id}/metadata` can refine title and origin on an active project.
It requires at least one nonempty string, rejects null/blank updates and unknown keys, and
returns full project detail. An origin edit updates the special origin fact and appends a
small metadata hint so reasoning can notice the change even though the fact count is
unchanged. This is an explicit exception to the graph's ordinary append-only fact policy.
Completed source history is not editable through this endpoint. The original title-only
`PUT /projects/{id}/title` remains available in every project state.

The new project CLI accepts a goal shortcut or exact API bodies from JSON, YAML, or stdin.
It validates with the API models before HTTP, emits JSON results and errors, supports offline
schema and dry-run commands, and limits source input to 1 MiB. It does not change worker
selection, start a model itself, or require provider credentials for creation.

Proof is in [creation API tests](../wayline/tests/test_simple_creation.py) and
[CLI tests](../wayline/tests/test_creation_cli.py), including real local HTTP creation,
normalization, offline validation, safe transport errors, and metadata refinement.

## Live runtime policy and project admission

Before, the three concurrency limits came only from YAML loaded at startup. The worker
executor had that fixed startup size. An admitted active project retained its local admission
until it left the active state.

Now the server stores nullable overrides for `max_workers`, `max_running_projects`, and
`max_project_workers`. Each dispatcher polls them on its normal tick. Null restores that
process's loaded YAML value. The UI shows saved settings alongside configured, desired, and
last-applied limits, dispatcher freshness, actual in-flight tasks and projects, and worker
capacity. Worker environment variables and credentials are excluded from these reports.

Raising the total task cap makes additional execution slots available while earlier jobs
continue. Lowering any cap affects new dispatch and does not cancel running tasks. A lowered
project admission cap removes excess idle admissions and waits for excess in-flight projects
to drain. Previously admitted projects therefore cannot all keep receiving new work after a
reduction. Tasks still obey worker `max_running`, supported task types, known unhealthy-worker
cooldowns, and per-project capacity. Setting the total cap to three does not give a single
worker configured for one task three execution slots.

These changes make concurrency adjustable during a run without interrupting work or editing
YAML. The saved policy is shared, but every dispatcher applies it independently. It is not a
cross-process global quota. Admissions, counters, checkpoints, and cleanup remain local;
one scheduling dispatcher per server remains the predictable deployment. Stale reports are
historical observations, not proof of a currently running process.

Proof is in [runtime tests](../wayline/tests/test_runtime_controls.py) and the existing
[scheduler tests](../wayline/tests/test_scheduler_logic.py). The runtime tests cover persistence,
reset, strict override validation, freshness, secret-free snapshots, per-process scope,
raising a real executor while tasks are running, and reducing project admissions without
cancellation. Exact endpoints and bounds are in [Runtime controls](runtime-controls.md).

## Explicit Codex model routing

Before, local Codex execution always inherited the host CLI's model and effort settings.
Container Codex took `CODEX_MODEL` from worker environment and requested high effort.
Now a Codex worker can set `model` and `reasoning_effort` explicitly. Execute and resume both
receive the selection. Container health checks use the same selected model. An explicit model
takes precedence over `CODEX_MODEL`, so that environment key can be omitted when `model` is set.

Omitting the new fields preserves local host defaults and container high effort. Other
worker drivers reject these fields so an explicit selection cannot be silently ignored.
This provides reproducible model selection for tasks such as a model-specific benchmark.
It does not make every model compatible with every CLI or provider; the selected backend
must support the requested model and effort.

Proof is in [Codex routing tests](../wayline/tests/test_codex_worker_model.py) and
[configuration tests](../wayline/tests/test_config_and_adapters.py). These inspect execute/resume arguments
and health-check model selection without calling a provider.

## Structured CLI output and automatic usage capture

Before, Claude Code and Codex returned their ordinary noninteractive text output. The
baseline Pi driver already used JSON events. The fork now invokes Claude Code execute and
resume with `--output-format stream-json --verbose`, and Codex execute and resume with
`--json`. Drivers extract the final assistant result from those events before the existing
task JSON parser runs. Codex also obtains its thread ID from the structured session event.
Bootstrap, reason, and explore result contracts retain their existing meaning.

This transport change enables automatic token accounting for every worker invocation,
including conclude, independent review, retries, failed starts, cancellation, timeout, and
invalid model output. Each process attempt has one UUID. Sanitized records retain available
CLI-reported input, cache reads, uncached input, cache writes, output, model provenance,
phase, and outcome. Unknown values remain null; a reported zero remains zero. Mock workers
produce invocation records without invented token counts. Provider health probes and work
outside these worker processes are excluded.

Codex input already includes cache reads. Claude and Pi input is normalized by adding their
separate fresh, cache-read, and cache-write counts. For supported cumulative Claude resume
formats, a durable session baseline yields invocation deltas instead of recounting earlier
work or subagents. Missing baselines, unknown resumed versions, and interrupted streams have
explicit partial coverage. The Token usage page sums only available readings and shows
coverage and reporter health. These are CLI telemetry totals, not an account bill or proof
of complete provider usage.

The dispatcher writes a running marker and final record to a local SQLite outbox before
reporting to the server ledger. Final records and Claude baselines are persisted together.
Retries retain their UUID, identical replay is idempotent, and conflicting or permanently
rejected reports are retained locally for inspection. Replay is bounded to three events per
pass. Reporting failure does not replace or change an agent's task result.

This adds durable dispatcher state at `~/.local/share/wayline/usage-outbox.db`, overridable with
`WAYLINE_USAGE_OUTBOX`. The Compose dispatcher now mounts its own durable data directory.
Each scheduling process requires a separate outbox path. An exclusive operating-system
advisory lock rejects another process using the same resolved path before startup probes
or worker execution. Threads reuse the owner's lock; cold WAL and schema initialization are
serialized under the same process mutex so concurrent first-use helpers cannot race SQLite's
journal-mode switch. Exit or crash releases process ownership. Do not
remove the lock sidecar while a dispatcher is running. A hard crash cannot recover token
counters that were never persisted, and disk failure can still prevent accounting.

Proof is in [usage tests](../wayline/tests/test_usage.py) and
[startup ownership tests](../wayline/tests/test_usage_startup_guard.py), including synthetic
CLI streams, real harmless subprocesses, resume deltas, unknown-versus-zero fields,
multimodel readings, duplicate replay, and separate-process lock recovery. See
[Token usage](usage.md) for exact field meanings, supported formats, API, and limitations.
The usage summary also compares known Pi session invocation IDs with matching ledger rows,
under the same date/project filters. It exposes a missing-record count and at most 25
metadata links without reading transcripts or inventing token/model values. Later usage
replay clears the exact gap; existing totals remain sums of reported counters. Regression
coverage is in [session usage coverage tests](../wayline/tests/test_usage_session_coverage.py).

The [initial live Luna pilots](benchmark-pi-luna-results-2026-10-27.md) add Pi/server usage
evidence: seven attempts fully reconcile and two capped attempts retain incomplete accounting.
They do not establish live coverage for every supported provider. Billing amounts, subscription
credit consumption and provider invoices were not measured or reconciled.

## Optional independent completion verification

Before, a valid producer `/complete` request directly created the completion edge and marked
its project completed. This remains the default. Creation now accepts the strict boolean
`verification_enabled`, default false, for standalone projects and workflow stages. The
creation UI and JSON/YAML schema expose the same choice.

When enabled, `/complete` instead requires producer agent/session identities and returns a
pending `CompletionClaim`, rather than a completion `Intent`. The project stays active with
`pending_review_id`. All exploration must be concluded before submission. The claim freezes
its completion request, source facts, hints, producer identity, artifact metadata and a copy
of the artifact bytes. Further producer writes and artifact replacement are blocked while
review is pending. The graph has no goal-completion edge yet.

The dispatcher starts a fresh verifier execution, without resuming the producer session.
It uses the existing reason-capable worker pool and counts against normal worker, project,
and dispatcher limits. The same configured worker and model can perform the later review;
independence here means a new agent run and session. The server rejects matching producer
agent or session identities and requires the current review lease token. Approval requires
specific nonblank feedback and at least one observed evidence item. Identities are audit
fields, not authentication credentials.

Approval completes the stored claim atomically. For workflow stages, only that approval
unlocks successors or creates stored generated goals. Generated goals inherit their parent
stage's verification setting; a worker proposal cannot disable it. Rejection retains the
history and adds an actionable rework intent. Review execution and repeated rejection have
durable budgets of three before automatic work pauses for explicit operator resume. Stop,
Trash, and lease replacement invalidate old reviewer authority.

This separates a producer's assertion from the gate that accepts it, while preserving
ordinary completion when verification is off. It adds another assessment, not a correctness
guarantee. The reviewer must still inspect evidence and relevant tests; a nonempty evidence
field alone does not prove the result. Reviews are paginated summaries by default, with full
frozen context and immutable artifact downloads available on opening a claim.

Proof is in [verification API tests](../wayline/tests/test_verification.py) and
[review runtime tests](../wayline/tests/test_review_runtime.py), covering default behavior,
pending completion, fresh execution, self-review guards, leases, immutable evidence,
approval/rejection, concurrency, and bounded recovery. The [verification guide](verification.md)
has the current request fields and operational limits. Fabrication cases in evaluator tests
are deliberately injected fixtures. The [initial live Luna pilots](benchmark-pi-luna-results-2026-10-27.md)
record nine attempts: six strict passes, two capped workflow failures, and one report citation
presentation failure. Independent agent checks found no fabrication evidence in the observed
results, so the default remains off. This is not a general claim about model honesty, and no
human report review was performed.

## Declared workflow result fields in worker completion

Workflow stages can now declare a flat typed result contract. Bootstrap and reason prompts
include that stage's contract, and their output validators require `complete.result` to
match it before graph completion writeback. The server validates the same values at the
completion endpoint and freezes them in a pending review claim when verification is on.
Approval publishes the accepted result before successor eligibility is evaluated.

This extends the completion payload and adds bounded correction for stages that opted into
a result contract. A malformed worker result creates corrective work; after three correction
attempts, automatic work pauses for explicit inspection and resume. It does not change the
standalone exploration graph, make negative findings failures, or enable verification by
default. Existing stages without contracts keep their ordinary completion format.

The conditional-stage and collection lifecycle is a workflow extension documented in
[Staged workflows](workflows.md) and [workflow result contract](specs/workflow-results.md). Proof is
in [conditional workflow tests](../wayline/tests/test_workflow_conditions.py), including actual
dispatcher completion transport, review gating, strict result validation, restart, and
bounded correction with deterministic workers. These checks do not call a live model.

## Empty HTTP responses

The dispatcher client previously attempted JSON decoding whenever a response declared a JSON
content type, even when its body was empty. It now leaves empty responses unparsed. This
allows the new `204` runtime heartbeat response to succeed even if a server or proxy attaches
that content type. Nonempty JSON responses still use the existing decoding path.

Proof is the empty-204 regression in
[runtime client tests](../wayline/tests/test_runtime_controls.py).

## Managed Pi sessions and live activity

Before, Pi selected JSON mode and a temporary worker session directory; the dispatcher only
learned the session ID after the process ended. Task stdout was buffered for final parsing,
and graph claims were not a durable per-invocation activity history. The viewer change makes
Pi the primary worker in the shipped examples and assigns an explicit managed source path
`wayline-sessions/<UUID>.jsonl` before execution. Conclude resumes that exact file. The original
Pi header ID remains separate and unchanged.

Both process backends now notify an optional observer while draining stdout, preserving
split UTF-8 and isolating observer failures from process results. A separate bounded capture
store retains genuine Pi JSON events and incremental original JSONL bytes. Invocation IDs
match usage attempt UUIDs; explicit workflow/project/stage/intent/source/result links survive
ended runs, pause/Trash, and fresh choice retries. An explicit dispatcher heartbeat distinguishes
currently confirmed runtime state from an unconfirmed last report after a hard crash. Approved
review claims retain the exact accepted completion intent ID so producer and reviewer sessions
link to the final goal even if their capture arrives later. This does not replace claims, usage parsing,
review identities, fallback guards, artifacts, or runtime limits. Non-Pi histories are not invented.

Local Pi accepts explicit provider/model/thinking fields. An offline exact-catalog preflight
rejects absent, fuzzy-only, or ambiguous local model IDs before model execution. It carries
the verified provider/model pair into execution, including slash-containing model IDs, rather
than executing the original ambiguous selector. Installed pure-resolver tests verify that handoff. Container Pi
retains its isolated provider and uses the explicit model over `PI_MODEL`. No unavailable Luna
alias or substitute is configured. Legacy drivers remain without a new compatibility viewer.

A pinned MIT pi-web build reads only server-owned copies through a same-origin allowlist.
The checked-in patch disables worker control, autonomous jobs/model calls, external publishing,
update checks, mtime-based activity inference, and service-worker registration. Its child has
an isolated HOME, no worker auth environment, and a loopback listener. Source/session caps,
missing or changed files, partial event tails, interrupted runs, and transport outages stay
visible. Durable per-dispatcher spools and verified offset replay retain data before cleanup;
source or disk loss before capture remains unrecoverable. Process completion is separate from
server delivery: explicit raw/event byte targets remain pending until acknowledged, and selected
SSE streams keep receiving late replay and paged final events after the process ends.

Proof is in [runtime tests](../wayline/tests/test_pi_session_runtime.py),
[session API tests](../wayline/tests/test_agent_sessions.py),
[capture tests](../wayline/tests/test_session_capture.py),
[gateway tests](../wayline/tests/test_pi_viewer_gateway.py), and
[UI lifecycle/ordering tests](../wayline/tests/test_agent_session_ui.py). The pinned Go viewer was
built and exercised against explicitly labeled fixtures, including a file append producing
SSE reload. Browser checks covered live appended events, ended state, phone layout, and the
same-origin read-only transcript. No paid model execution or live Docker/provider session is
claimed. [Pi sessions](pi-sessions.md) records build steps, API, bounds, and operational limits.

## Preserved behavior and removals

The original Fact, Intent, Hint, and project reason-lease model remains. The dispatcher still
owns agent claims, heartbeats, process lifecycle, output validation, and graph writeback.
Bootstrap still attempts the whole goal and records evidence before completion. Reason still
checks completion or proposes exploration. Explore still handles one claimed intent and
records one fact. Same-session conclude remains a timeout or parsing fallback, and a hard
stop still cancels local tasks rather than continuing fallback.

Several corrections in the English specifications describe behavior that already existed at
the baseline. They are not new engine features: Pi support, local execution, multiple intents
per reason result with `max_intents`, file-based current-graph snapshots, startup-only health
checks by default, and explicit standalone reopen with external feedback.

No original task type, standalone project lifecycle endpoint, lease setting, or worker driver
has been removed. The intentional tightenings are rejection of unknown project-creation
fields and extra completion gates only when verification is explicitly enabled.
The new active-only metadata route does not replace or restrict the existing title-only route.
The ordinary exploration facts remain append-only; origin refinement is the stated management
exception. The server still relies on consumers to assess whether evidence actually proves a
goal, and the scheduler still lacks cross-process admission and worker-quota coordination.

## Pi execution and run quality

A terminal Pi assistant error, abort or explicit refusal fails the invocation and bypasses
conclude fallback, even if the CLI exited cleanly. The session and usage records agree on
failure. Usage availability is a separate signal. A successful zero-token response is
distinct from unknown usage.

After three consecutive assistant errors on a project, the dispatcher suspends further
dispatch for that project. An explicit provider block or abort suspends it immediately.
Unrelated projects remain eligible. Already running tasks can finish. A late success
cannot clear a suspension. The Runtime panel and GET /runtime show suspended project
IDs. The hold is local to the dispatcher process. Pause affected work and investigate
before restarting, since restarting clears in-memory holds. Upgrade server and dispatcher
together using the [installation guide](installation.md#stop-restart-back-up-and-upgrade).

A local spend-guard/gateway refusal (`budget_blocked`, e.g. a 402 caused by an unresolved
charge after an interrupted request) is kept separate from an operator-review suspension.
It does not count as an assistant error. Instead the project enters a bounded automatic
retry with `runtime.retry_backoff_seconds` delays (default 15, 30, 60, 120, 240, 300
seconds); a bootstrap execute timeout not resolved by its conclude fallback
(`bootstrap_timeout`) uses the shorter `runtime.bootstrap_timeout_retry_backoff_seconds`
schedule (default 15, 30, 60 seconds) because each retry repeats a full timeout. Pending
retries appear as `retrying_projects` in GET /runtime and are logged (`task retry
scheduled` / `cleared` / `exhausted`). Only one retry can run per project at a time.
Earlier parallel tasks cannot clear or exhaust the retry schedule. Provider blocks
still suspend immediately, even when billing text is present. Both schedules share
the attempt counter. A non-retryable retry result clears the retry, and once
the retry budget is exhausted the project falls back to the operator-review hold. Other
failures are not retried automatically. Retry and suspension state is in-memory only, so
restarting the dispatcher clears it; no database migration is required, but server and
dispatcher must be upgraded together because the runtime report gained
`retrying_projects`.

The read-only exporter accepts a loopback HTTP server and a workflow or project ID.

```sh
python3 scripts/run-quality.py --server http://127.0.0.1:8000 --run-id workflow_001
```

It emits one run-quality/v1 JSON object. A completed workflow still requires review.
Observed failures are counted separately from usage gaps. Historical Pi zero-usage error
markers are included without rewriting past records. Issue suffixes are counts.
No human effort is inferred. Missing API data or invalid identities cause a nonzero exit.

Artifact checks compare required project paths with the server inventory and downloaded
bytes with recorded sizes and SHA-256 digests. Inline Markdown code references starting
with inputs/ or outputs/ are checked against verified output paths and names declared
in evidence-manifest.json input_files. Unresolved references are advisory because a review
can quote a missing path. Ellipsis placeholders are skipped. The exporter never opens
local paths named by an artifact. Input file contents, free-form prose and the truth of
a conclusion require independent review.
