"""Regression tests for the budget-block / bootstrap-timeout recovery fix.

Incident context (2026-12-17, Wayline A1 ``workflow_001``): a bootstrap execute
timed out after 120 s, its in-session conclude call received a gateway
``402: Spend guard refused request...``, and ``PiAssistantError`` classified
that message as ``assistant_blocked`` (it matched ``refus*``). The dispatcher
therefore suspended the project permanently in memory; the charge was later
reconciled but nothing could resume dispatch and the workflow idled out its
45-minute deadline.
"""

from __future__ import annotations

from concurrent.futures import Future

import pytest

from wayline.dispatcher.models import RunningTask

from wayline.dispatcher.config import DispatchConfig
from wayline.dispatcher.runtime.cancellation import TaskCancellation
from wayline.dispatcher.runtime.process import ProcessResult
from wayline.dispatcher.scheduler import loop as loop_module
from wayline.dispatcher.scheduler.loop import DispatcherLoop
from wayline.dispatcher.tasks import bootstrap
from wayline.dispatcher.tasks.common import PiAssistantError
from wayline.server.models import ProjectSummary
from wayline.server.runtime_models import DispatcherReport

from conftest import (
    FakeClient,
    FakeContainerManager,
    FakeDriver,
    FakeLease,
    make_config,
    make_intent,
    make_project,
)


SPEND_GUARD_402 = (
    '402: {"message":"Spend guard refused request. Check remaining budget and outstanding holds."}'
)
CHARGE_UNCERTAIN_502 = '502: {"message":"Provider charge uncertain. Check the spend guard."}'
# Post-task-112 gateway messages (SpendRefusalError): unknown-hold and cap variants.
UNKNOWN_HOLD_402 = (
    '402: {"error":{"message":"Budget blocked by 1 unresolved charge(s) (held $0.7754); '
    'reconcile outstanding hold(s) before new requests.","code":"budget_refused","reason":"unknown-hold"}}'
)
DAILY_CAP_402 = (
    '402: {"error":{"message":"Budget exceeded: daily cap $100.00 reached '
    '(spent $100.0000, held $0.0000, remaining $0.0000).","code":"budget_refused","reason":"daily-cap"}}'
)


def _loop(config: DispatchConfig) -> DispatcherLoop:
    loop = DispatcherLoop.__new__(DispatcherLoop)
    loop.config = config
    loop.futures = {}
    loop.reason_checkpoints = {}
    loop.runtime_project_ids = set()
    loop.cleanup_futures = {}
    loop._cleanup_pending = set()
    loop._inactive_cleanup_done = {}
    loop._workflow_cleanup_done = set()
    loop.worker_unhealthy_until = {}
    loop.worker_rejected_until = {}
    loop._log_state = {}
    loop.project_cursor = 0
    return loop


def _config(delays: list[int]) -> DispatchConfig:
    base = make_config()
    runtime = base.runtime.model_copy(update={"retry_backoff_seconds": delays})
    return base.model_copy(update={"runtime": runtime})


@pytest.mark.parametrize(
    ("stop_reason", "detail", "expected"),
    [
        ("error", SPEND_GUARD_402, "budget_blocked"),
        ("error", CHARGE_UNCERTAIN_502, "budget_blocked"),
        ("error", UNKNOWN_HOLD_402, "budget_blocked"),
        ("error", DAILY_CAP_402, "budget_blocked"),
        ("error", "Budget blocked by 1 unresolved charge(s); reconcile outstanding hold(s).", "budget_blocked"),
        ("error", '{"code":"budget_refused","reason":"unknown-hold"}', "budget_blocked"),
        ("error", "HTTP 402 Payment Required", "budget_blocked"),
        ("error", "HTTP 422 policy rejection", "assistant_blocked"),
        ("error", "HTTP 403 policy blocked: remaining budget", "assistant_blocked"),
        ("error", "HTTP 422 safety refusal: budget exceeded: 10", "assistant_blocked"),
        ("aborted", SPEND_GUARD_402, "assistant_blocked"),
        ("refusal", UNKNOWN_HOLD_402, "assistant_blocked"),
        ("content_filter", "HTTP 402", "assistant_blocked"),
        ("error", "provider unavailable", "assistant_error"),
        ("error", "openai-codex OAuth refresh_token_invalidated", "assistant_error"),
        ("aborted", "Request was aborted", "assistant_blocked"),
    ],
)
def test_terminal_pi_errors_separate_budget_blocks_from_policy_blocks(
    stop_reason: str, detail: str, expected: str,
) -> None:
    failure = PiAssistantError({"stopReason": stop_reason, "errorMessage": detail})

    assert failure.outcome == expected


def test_budget_block_retries_after_backoff_and_clears_on_success(monkeypatch) -> None:
    clock = [1_000.0]
    monkeypatch.setattr(loop_module.time, "time", lambda: clock[0])
    loop = _loop(_config([10, 20]))

    loop._record_assistant_outcome("proj_001", "budget_blocked")

    report = loop._runtime_report()
    assert report.suspended_projects == []
    assert report.retrying_projects == ["proj_001"]
    selection = loop._select_worker("proj_001", "bootstrap")
    assert selection.worker is None
    assert selection.blocked_retry == ["test-worker(retry pending)"]

    clock[0] = 1_009.9
    assert loop._select_worker("proj_001", "bootstrap").worker is None
    clock[0] = 1_010.0
    assert loop._select_worker("proj_001", "bootstrap").worker is not None

    # A second budget block uses the next delay and does not count as an
    # assistant error; the retry budget is still intact.
    clock[0] = 1_010.1
    loop._record_assistant_outcome("proj_001", "budget_blocked")
    assert loop.assistant_errors.get("proj_001", 0) == 0
    clock[0] = 1_020.0
    assert loop._select_worker("proj_001", "bootstrap").worker is None
    clock[0] = 1_030.1
    assert loop._select_worker("proj_001", "bootstrap").worker is not None

    # The gateway block cleared: the next dispatch succeeds, clearing the retry.
    loop._record_assistant_outcome("proj_001", "success")

    report = loop._runtime_report()
    assert report.retrying_projects == []
    assert report.suspended_projects == []
    assert loop.retry_state == {}


def test_budget_block_retry_budget_exhaustion_escalates_to_operator_review(monkeypatch) -> None:
    clock = [2_000.0]
    monkeypatch.setattr(loop_module.time, "time", lambda: clock[0])
    loop = _loop(_config([10, 20]))

    # Retry 1 is scheduled, then the project may run at t+10.
    loop._record_assistant_outcome("proj_001", "budget_blocked")
    assert loop._runtime_report().retrying_projects == ["proj_001"]
    clock[0] = 2_010.0
    assert loop._select_worker("proj_001", "bootstrap").worker is not None

    # Retry 2 is scheduled, then the project may run at t+30.
    clock[0] = 2_010.1
    loop._record_assistant_outcome("proj_001", "budget_blocked")
    assert loop.assistant_errors.get("proj_001", 0) == 0
    clock[0] = 2_030.0
    assert loop._select_worker("proj_001", "bootstrap").worker is None
    clock[0] = 2_040.1
    assert loop._select_worker("proj_001", "bootstrap").worker is not None

    # The retry budget (2 delays) is exhausted: now, and only now, the project
    # enters the operator-review hold and is no longer auto-retried.
    clock[0] = 2_040.2
    loop._record_assistant_outcome("proj_001", "budget_blocked")

    report = loop._runtime_report()
    assert report.suspended_projects == ["proj_001"]
    assert report.retrying_projects == []
    assert loop.retry_state == {}
    selection = loop._select_worker("proj_001", "bootstrap")
    assert selection.worker is None
    assert selection.blocked_unhealthy == ["test-worker(project suspended)"]

    # A late success cannot reopen an operator-review suspension.
    loop._record_assistant_outcome("proj_001", "success")
    assert loop._runtime_report().suspended_projects == ["proj_001"]


def test_bootstrap_timeout_uses_the_same_bounded_retry_path(monkeypatch) -> None:
    clock = [3_000.0]
    monkeypatch.setattr(loop_module.time, "time", lambda: clock[0])
    loop = _loop(_config([15]))

    loop._record_assistant_outcome("proj_001", "bootstrap_timeout")

    report = loop._runtime_report()
    assert report.suspended_projects == []
    assert report.retrying_projects == ["proj_001"]
    assert loop.assistant_errors.get("proj_001", 0) == 0
    assert loop._select_worker("proj_001", "bootstrap").worker is None
    clock[0] = 3_015.0
    assert loop._select_worker("proj_001", "bootstrap").worker is not None

    loop._record_assistant_outcome("proj_001", "success")
    assert loop._runtime_report().retrying_projects == []


def test_operator_review_block_still_suspends_immediately_and_cancels_pending_retry() -> None:
    loop = _loop(_config([10, 20]))

    loop._record_assistant_outcome("proj_001", "budget_blocked")
    assert loop._runtime_report().retrying_projects == ["proj_001"]

    loop._record_assistant_outcome("proj_001", "assistant_blocked")

    report = loop._runtime_report()
    assert report.suspended_projects == ["proj_001"]
    assert report.retrying_projects == []
    assert loop.assistant_errors["proj_001"] == loop_module.MAX_ASSISTANT_ERRORS


def test_pending_retry_is_cleared_when_project_becomes_inactive() -> None:
    loop = _loop(_config([10]))
    loop._record_assistant_outcome("proj_001", "budget_blocked")
    assert loop._runtime_report().retrying_projects == ["proj_001"]

    loop._refresh_runtime_projects([
        ProjectSummary(
            id="proj_001", title="proj_001", status="stopped", bootstrap_enabled=True,
            created_at="2026-01-01T00:00:00Z", fact_count=2, intent_count=0,
            working_intent_count=0, unclaimed_intent_count=0, hint_count=0,
        )
    ])

    assert loop.retry_state == {}
    assert loop._runtime_report().retrying_projects == []


def test_other_failures_are_not_auto_retried(monkeypatch) -> None:
    clock = [4_000.0]
    monkeypatch.setattr(loop_module.time, "time", lambda: clock[0])
    loop = _loop(_config([10, 20, 30]))

    for outcome in ("failed", "rejected", "unhealthy", "assistant_error"):
        loop._record_assistant_outcome("proj_001", outcome)
        assert loop.retry_state == {}
        assert loop._runtime_report().retrying_projects == []
        # Unrelated outcomes keep the pre-existing worker-selection semantics.
        assert loop._select_worker("proj_001", "bootstrap").worker is not None
        loop.assistant_errors.pop("proj_001", None)  # keep the 3-strike test isolated

    loop._record_assistant_outcome("proj_001", "assistant_error")
    loop._record_assistant_outcome("proj_001", "assistant_error")
    loop._record_assistant_outcome("proj_001", "assistant_error")
    assert loop._runtime_report().suspended_projects == ["proj_001"]


def test_runtime_report_serializes_retrying_projects_with_backward_compatible_default() -> None:
    loop = _loop(_config([10]))
    loop._record_assistant_outcome("proj_001", "budget_blocked")
    report = loop._runtime_report()

    assert report.retrying_projects == ["proj_001"]
    round_trip = DispatcherReport.model_validate_json(report.model_dump_json())
    assert round_trip.retrying_projects == ["proj_001"]

    # Reports stored by a pre-fix dispatcher/other server instances do not
    # carry the field; they must still validate during a rolling upgrade.
    legacy = report.model_dump(exclude={"retrying_projects"})
    assert DispatcherReport.model_validate(legacy).retrying_projects == []


def test_retry_backoff_configuration_validation() -> None:
    base = make_config().model_dump()
    base["runtime"]["retry_backoff_seconds"] = []
    with pytest.raises(ValueError, match="at least one delay"):
        DispatchConfig.model_validate(base)
    base["runtime"]["retry_backoff_seconds"] = [0, 10]
    with pytest.raises(ValueError, match="at least 1 second"):
        DispatchConfig.model_validate(base)
    base["runtime"]["retry_backoff_seconds"] = [5, 10]
    base["runtime"]["bootstrap_timeout_retry_backoff_seconds"] = []
    with pytest.raises(ValueError, match="at least one delay"):
        DispatchConfig.model_validate(base)
    base["runtime"]["bootstrap_timeout_retry_backoff_seconds"] = [0]
    with pytest.raises(ValueError, match="at least 1 second"):
        DispatchConfig.model_validate(base)
    base["runtime"]["bootstrap_timeout_retry_backoff_seconds"] = [5]
    config = DispatchConfig.model_validate(base)
    assert config.runtime.retry_backoff_seconds == [5, 10]
    assert config.runtime.bootstrap_timeout_retry_backoff_seconds == [5]


def test_bootstrap_timeout_uses_its_own_shorter_retry_budget(monkeypatch) -> None:
    clock = [5_000.0]
    monkeypatch.setattr(loop_module.time, "time", lambda: clock[0])
    base = make_config()
    runtime = base.runtime.model_copy(update={
        "retry_backoff_seconds": [10, 20, 30, 40, 50, 60],
        "bootstrap_timeout_retry_backoff_seconds": [5, 5],
    })
    loop = _loop(base.model_copy(update={"runtime": runtime}))

    loop._record_assistant_outcome("proj_001", "bootstrap_timeout")  # retry 1/2
    clock[0] += 5.0
    assert loop._select_worker("proj_001", "bootstrap").worker is not None
    loop._record_assistant_outcome("proj_001", "bootstrap_timeout")  # retry 2/2
    assert loop._runtime_report().suspended_projects == []
    clock[0] += 5.0
    assert loop._select_worker("proj_001", "bootstrap").worker is not None
    loop._record_assistant_outcome("proj_001", "bootstrap_timeout")  # budget exhausted
    assert loop._runtime_report().suspended_projects == ["proj_001"]


def _install_lease(monkeypatch, lease: FakeLease) -> None:
    monkeypatch.setattr(bootstrap.HeartbeatLease, "for_intent", lambda *_a, **_k: lease)


def test_bootstrap_timeout_without_salvage_returns_retryable_outcome(monkeypatch) -> None:
    config = make_config()
    intent = make_intent()
    project = make_project(intents=[intent])
    client = FakeClient(project)
    containers = FakeContainerManager()
    driver = FakeDriver()
    lease = FakeLease()
    results = iter(
        [
            ProcessResult(124, "", "", timed_out=True),
            ProcessResult(1, "", "conclude command failed"),
        ]
    )

    monkeypatch.setattr(bootstrap, "get_driver", lambda *_a, **_k: driver)
    _install_lease(monkeypatch, lease)
    monkeypatch.setattr(bootstrap, "run_worker_process", lambda *_a, **_k: next(results))

    outcome = bootstrap.run_bootstrap_task(
        config, client, containers, project, intent, config.workers[0], TaskCancellation(),
    )

    assert outcome == "bootstrap_timeout"
    assert client.concluded == []
    assert client.released == [("proj_001", "i001", "test-worker")]
    assert lease.started and lease.stopped


def test_bootstrap_conclude_gateway_block_returns_budget_blocked(monkeypatch) -> None:
    config = make_config()
    intent = make_intent()
    project = make_project(intents=[intent])
    client = FakeClient(project)
    containers = FakeContainerManager()
    driver = FakeDriver()
    lease = FakeLease()

    calls: list[tuple[str, str]] = []

    def run_worker_process(*_args, **kwargs):
        calls.append((kwargs["phase"], kwargs.get("timeout_seconds")))
        if kwargs["phase"] == "bootstrap":
            return ProcessResult(124, "", "", timed_out=True)
        # This is the exact terminal error observed in the incident's
        # bootstrap_conclude attempt (cdec2574-... session, line 56).
        raise PiAssistantError({"stopReason": "error", "errorMessage": SPEND_GUARD_402})

    monkeypatch.setattr(bootstrap, "get_driver", lambda *_a, **_k: driver)
    _install_lease(monkeypatch, lease)
    monkeypatch.setattr(bootstrap, "run_worker_process", run_worker_process)

    outcome = bootstrap.run_bootstrap_task(
        config, client, containers, project, intent, config.workers[0], TaskCancellation(),
    )

    assert outcome == "budget_blocked"
    assert [phase for phase, _ in calls] == ["bootstrap", "bootstrap_conclude"]
    assert client.concluded == []
    assert client.released == [("proj_001", "i001", "test-worker")]


def test_bootstrap_successful_conclude_fallback_does_not_become_a_retry(monkeypatch) -> None:
    config = make_config()
    intent = make_intent()
    project = make_project(intents=[intent])
    client = FakeClient(project)
    containers = FakeContainerManager()
    driver = FakeDriver()
    lease = FakeLease()
    results = iter(
        [
            ProcessResult(124, "", "", timed_out=True),
            ProcessResult(0, '{"accepted":true,"data":{"fact":{"description":"salvaged fact"}}}', ""),
        ]
    )

    monkeypatch.setattr(bootstrap, "get_driver", lambda *_a, **_k: driver)
    _install_lease(monkeypatch, lease)
    monkeypatch.setattr(bootstrap, "run_worker_process", lambda *_a, **_k: next(results))

    outcome = bootstrap.run_bootstrap_task(
        config, client, containers, project, intent, config.workers[0], TaskCancellation(),
    )

    assert outcome == "success"
    assert client.concluded == [("proj_001", "i001", "test-worker", "salvaged fact")]


@pytest.mark.parametrize("late", ["success", "budget_blocked", "assistant_error", "assistant_blocked"])
def test_parallel_results_do_not_consume_or_clear_retry(monkeypatch, late):
    clock = [1000.0]
    monkeypatch.setattr(loop_module.time, "time", lambda: clock[0])
    loop = _loop(_config([10]))
    sibling = Future()
    loop.futures[sibling] = RunningTask("p", "explore", "another", TaskCancellation())
    loop._record_assistant_outcome("p", "budget_blocked")
    clock[0] += 11
    assert loop._select_worker("p", "reason").worker is None
    sibling.set_result(late)
    loop._reap_futures()
    if late == "assistant_blocked":
        assert loop._runtime_report().suspended_projects == ["p"]
        assert not loop.retry_state
        return
    assert loop.retry_state["p"].attempts == 1
    assert loop.assistant_errors.get("p", 0) == int(late == "assistant_error")
    assert loop._select_worker("p", "reason").worker is not None
    loop.futures[Future()] = RunningTask("p", "reason", "another", TaskCancellation())
    assert loop._select_worker("p", "explore").worker is None


def test_mixed_retry_outcomes_share_attempt_count():
    loop = _loop(_config([10, 20, 30, 40]))
    for outcome in ("bootstrap_timeout", "budget_blocked", "budget_blocked", "bootstrap_timeout"):
        loop._record_assistant_outcome("p", outcome)
    assert loop._runtime_report().suspended_projects == ["p"]
    assert not loop.retry_state
