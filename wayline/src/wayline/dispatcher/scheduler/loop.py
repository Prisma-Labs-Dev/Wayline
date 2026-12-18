from __future__ import annotations

import logging
import shutil
import subprocess
import time
import uuid
from concurrent.futures import Future, ThreadPoolExecutor
from dataclasses import dataclass
from functools import cached_property
from pathlib import Path

import requests

from wayline.dispatcher.config import DispatchConfig, LocalConfig, WorkerConfig
from wayline.dispatcher.models import ReasonCheckpoint, RunningTask
from wayline.dispatcher.protocol.client import WaylineClient
from wayline.dispatcher.runtime.cancellation import TaskCancellation
from wayline.dispatcher.runtime.containers import ContainerManager
from wayline.dispatcher.runtime.local_backend import LocalBackend
from wayline.dispatcher.usage_reporting import flush_usage, ensure_usage_owner
from wayline.dispatcher.session_capture import flush_sessions
from wayline.dispatcher.runtime.startup_healthcheck import format_failure_summary, run_startup_healthchecks
from wayline.dispatcher.scheduler.worker_select import choose_worker
from wayline.dispatcher.workers.registry import get_driver
from wayline.dispatcher.tasks.bootstrap import run_bootstrap_task
from wayline.dispatcher.tasks.explore import run_explore_task
from wayline.dispatcher.tasks.reason import run_reason_task
from wayline.dispatcher.tasks.review import run_review_task
from wayline.server.models import Intent, ProjectDetail, ProjectSummary
from wayline.server.runtime_models import DispatcherReport, RUNTIME_FIELDS, RuntimeCounts, RuntimeLimits, RuntimeSettingsState, RuntimeWorker

LOG = logging.getLogger(__name__)
UNHEALTHY_RETRY_AFTER_SECONDS = 5
MAX_ASSISTANT_ERRORS = 3
REJECTED_RETRY_AFTER_SECONDS = 5
# Outcomes that are transient external blocks rather than assistant/provider
# failures. They never trip the operator-review suspension directly; instead
# they are retried with bounded backoff (see runtime.retry_backoff_seconds)
# and only escalate once that retry budget is exhausted.
RETRYABLE_OUTCOMES = ("budget_blocked", "bootstrap_timeout")
BOOTSTRAP_INTENT_DESCRIPTION = "bootstrap"
BOOTSTRAP_INTENT_CREATOR = "dispatcher.bootstrap"


@dataclass(slots=True)
class WorkerSelection:
    worker: WorkerConfig | None
    blocked_busy: list[str]
    blocked_unhealthy: list[str]
    blocked_rejected: list[str]
    blocked_task_type: list[str]
    blocked_retry: list[str]


@dataclass(slots=True)
class RetryState:
    """In-memory bounded retry bookkeeping for one project (dispatcher-local)."""

    outcome: str
    attempts: int
    first_failed_at: float
    next_retry_at: float


class DispatcherLoop:
    def __init__(self, config_path: Path):
        self.config_path = config_path
        self.config = DispatchConfig.load(config_path)
        self.client = WaylineClient(self.config.server)
        if self.config.runtime.execution == "local":
            self.container_manager = LocalBackend(self.config.local or LocalConfig())
        else:
            assert self.config.container is not None
            self.container_manager = ContainerManager(self.config.container)
        self.executor = ThreadPoolExecutor(max_workers=self.config.runtime.max_workers)
        self._executor_capacity = self.config.runtime.max_workers
        self._retired_executors: list[ThreadPoolExecutor] = []
        self._configured_limits = RuntimeLimits(**{field: getattr(self.config.runtime, field) for field in RUNTIME_FIELDS})
        self._effective_limits = self._configured_limits.model_copy()
        self._applied_settings_revision = 0
        self.dispatcher_id = f"dispatcher_{uuid.uuid4().hex}"
        self.cleanup_executor = ThreadPoolExecutor(max_workers=max(1, min(8, self.config.runtime.max_workers)))
        self.futures: dict[Future[str], RunningTask] = {}
        self._task_runtime_ids: dict[str, str] = {}
        self.cleanup_futures: dict[Future[bool], tuple[str, str | None, str | None]] = {}
        self.reason_checkpoints: dict[str, ReasonCheckpoint] = {}
        self.runtime_project_ids: set[str] = set()
        self.worker_unhealthy_until: dict[str, float] = {}
        self.worker_rejected_until: dict[tuple[str, str, str], float] = {}
        self._log_state: dict[str, tuple[int, str, tuple[object, ...]]] = {}
        self._cleanup_pending: set[str] = set()
        self._inactive_cleanup_done: dict[str, str] = {}
        self._workflow_cleanup_done: set[str] = set()
        self.project_cursor = 0
        self._settings_checked = False
        self._startup_healthchecks_checked = False

    def close(self) -> None:
        if self.futures:
            LOG.info(
                "dispatcher shutting down waiting_for_tasks=%s running_projects=%s",
                len(self.futures),
                sorted({task.project_id for task in self.futures.values()}),
            )
        self.executor.shutdown(wait=True)
        for executor in getattr(self, "_retired_executors", []):
            executor.shutdown(wait=True)
        self.cleanup_executor.shutdown(wait=True)
        self.container_manager.close()
        self.client.close()

    def run(self, once: bool = False) -> None:
        try:
            ensure_usage_owner(self.client)
            self.run_startup_healthchecks()
            while True:
                try:
                    if not self._settings_checked:
                        self._validate_server_settings()
                        self._settings_checked = True
                    self._reap_futures()
                    self._reap_cleanup_futures()
                    flush_usage(self.client)
                    flush_sessions(self.client)
                    self._apply_runtime_settings(self.client.get_runtime_settings())
                    summaries = self.client.list_projects()
                    self._initialize_reason_checkpoints(summaries)
                    self._refresh_runtime_projects(summaries)
                    self._cancel_inactive_tasks(summaries)
                    self._queue_container_cleanups(summaries)
                    self._dispatch_available(summaries)
                    self._publish_runtime()
                except requests.RequestException as exc:
                    if once:
                        raise
                    LOG.warning(
                        "dispatcher server request failed error=%s retry_in=%ss",
                        exc,
                        self.config.runtime.interval,
                    )
                    time.sleep(self.config.runtime.interval)
                    continue
                if once:
                    break
                time.sleep(self.config.runtime.interval)
        finally:
            self.close()

    def run_startup_healthchecks_only(self) -> None:
        try:
            self.run_startup_healthchecks(show_commands=True, force=True)
        finally:
            self.close()

    def run_startup_healthchecks(self, *, show_commands: bool = False, force: bool = False) -> None:
        if self._startup_healthchecks_checked:
            return
        if self.config.runtime.execution == "local":
            self._run_local_binary_check()
            self._startup_healthchecks_checked = True
            return
        if not force and self.config.runtime.worker_healthcheck == "disabled":
            LOG.info("skip startup worker healthchecks because runtime.worker_healthcheck=disabled")
            self._startup_healthchecks_checked = True
            return
        self._run_startup_healthchecks(show_commands=show_commands)
        self._startup_healthchecks_checked = True

    def _run_local_binary_check(self) -> None:
        binaries: dict[str, list[str]] = {}
        for worker in self.config.workers:
            binary = get_driver(worker.type, "local").local_binary()
            if binary is None:
                continue
            binaries.setdefault(binary, []).append(worker.name)
        if not binaries:
            return

        LOG.info("[*] Local execution: checking %d worker CLI(s) on this host", len(binaries))
        available: list[str] = []
        missing: list[str] = []
        for binary in sorted(binaries):
            workers = ", ".join(sorted(binaries[binary]))
            path, runnable = self._probe_local_cli(binary)
            if path is None:
                missing.append(binary)
                LOG.error("[-] %-8s not found on PATH (workers: %s)", binary, workers)
            elif runnable:
                available.append(binary)
                LOG.info("[+] %-8s %s (workers: %s)", binary, path, workers)
            else:
                available.append(binary)
                LOG.warning("[!] %-8s %s found but `%s --help` failed (workers: %s)", binary, path, binary, workers)

        if not available:
            raise RuntimeError(
                "local execution: none of the configured worker CLIs are installed on PATH ("
                + ", ".join(sorted(binaries))
                + "). Install them and make sure each runs directly from your shell, then retry."
            )
        if missing:
            LOG.warning(
                "[!] Missing CLIs, their workers cannot run: %s. Install them or drop those workers.",
                ", ".join(sorted(missing)),
            )
        LOG.warning(
            "[!] Local mode uses each CLI's own host config: make sure %s already logged in / "
            "configured and usable directly (e.g. `claude -p ...` works) — Wayline injects no API keys.",
            ", ".join(sorted(available)),
        )

    @staticmethod
    def _probe_local_cli(binary: str) -> tuple[str | None, bool]:
        path = shutil.which(binary)
        if path is None:
            return None, False
        try:
            result = subprocess.run(
                [binary, "--help"],
                stdout=subprocess.DEVNULL,
                stderr=subprocess.DEVNULL,
                timeout=15,
            )
        except (OSError, subprocess.SubprocessError):
            return path, False
        return path, result.returncode == 0

    def _runtime_limits(self) -> RuntimeLimits:
        limits = getattr(self, "_effective_limits", None)
        if limits is not None:
            return limits
        return RuntimeLimits(**{field: getattr(self.config.runtime, field) for field in RUNTIME_FIELDS})

    def _apply_runtime_settings(self, state: RuntimeSettingsState) -> None:
        configured = getattr(self, "_configured_limits", None)
        if configured is None:
            configured = RuntimeLimits(**{field: getattr(self.config.runtime, field) for field in RUNTIME_FIELDS})
            self._configured_limits = configured
        limits = RuntimeLimits(**{
            field: getattr(state.settings, field) or getattr(configured, field)
            for field in RUNTIME_FIELDS
        })
        capacity = getattr(self, "_executor_capacity", self.config.runtime.max_workers)
        if limits.max_workers > capacity:
            # A new pool can run additional work immediately while existing jobs finish
            # in the old pool. The shared futures map still enforces the overall cap.
            previous = self.executor
            self.executor = ThreadPoolExecutor(max_workers=limits.max_workers)
            previous.shutdown(wait=False)
            if not hasattr(self, "_retired_executors"):
                self._retired_executors = []
            self._retired_executors.append(previous)
            self._executor_capacity = limits.max_workers
        self._effective_limits = limits
        self._applied_settings_revision = state.settings_revision

    def _runtime_report(self) -> DispatcherReport:
        counts = self._worker_counts()
        now = time.time()
        configured = getattr(self, "_configured_limits", None) or RuntimeLimits(**{
            field: getattr(self.config.runtime, field) for field in RUNTIME_FIELDS
        })
        return DispatcherReport(
            configured=configured, effective=self._runtime_limits(),
            applied_settings_revision=getattr(self, "_applied_settings_revision", 0),
            stale_after_seconds=max(30, self.config.runtime.interval * 3),
            counts=RuntimeCounts(
                running_tasks=len(self.futures),
                running_projects=len({task.project_id for task in self.futures.values()}),
                admitted_projects=len(self.runtime_project_ids),
            ),
            suspended_projects=sorted(pid for pid, count in self.assistant_errors.items()
                                      if count >= MAX_ASSISTANT_ERRORS),
            retrying_projects=sorted(self.retry_state),
            workers=[RuntimeWorker(
                name=worker.name, type=worker.type, task_types=worker.task_types,
                max_running=worker.max_running, running=counts.get(worker.name, 0),
                cooldown=self.worker_unhealthy_until.get(worker.name, 0) > now,
            ) for worker in self.config.workers],
        )

    def _publish_runtime(self) -> None:
        response = self.client.publish_runtime(self.dispatcher_id, self._runtime_report())
        if not response.ok:
            LOG.warning("could not publish dispatcher status dispatcher=%s status=%s", self.dispatcher_id, response.status_code)

    def _reconcile_runtime_projects(self, summaries: list[ProjectSummary]) -> None:
        """Honor a lowered admission cap without interrupting any existing task."""
        busy = {task.project_id for task in self.futures.values()}
        active = {summary.id for summary in summaries if summary.status == "active"}
        idle_admitted = (self.runtime_project_ids & active) - busy
        remaining = max(0, self._runtime_limits().max_running_projects - len(busy))
        ordered = self._ordered_projects([summary for summary in summaries if summary.id in idle_admitted])
        self.runtime_project_ids = busy | {summary.id for summary in ordered[:remaining]}

    def _dispatch_available(self, summaries: list[ProjectSummary]) -> None:
        self._reconcile_runtime_projects(summaries)
        limits = self._runtime_limits()
        if len({task.project_id for task in self.futures.values()}) > limits.max_running_projects:
            self._log_changed("dispatch/project-drain", logging.INFO,
                              "waiting for existing project tasks to drain after runtime limit decrease")
            return
        if len(self.futures) >= limits.max_workers:
            self._log_changed(
                "dispatch/global",
                logging.INFO,
                "skip dispatch because max_workers reached running_tasks=%s",
                len(self.futures),
            )
            return
        active = [summary for summary in summaries if summary.status == "active"]
        if not active:
            self._log_changed("dispatch/global", logging.INFO, "skip dispatch because no active projects")
            return

        running_projects = self._ordered_projects(
            [summary for summary in active if summary.id in self.runtime_project_ids]
        )
        idle_projects = self._ordered_projects(
            [summary for summary in active if summary.id not in self.runtime_project_ids]
        )

        dispatched = True
        while dispatched and len(self.futures) < limits.max_workers:
            dispatched = False
            for summary in running_projects:
                if self._try_dispatch_project(summary):
                    dispatched = True
                    if len(self.futures) >= limits.max_workers:
                        return
            if dispatched:
                continue
            if self._running_project_count(active) >= limits.max_running_projects:
                self._log_changed(
                    "dispatch/idle-limit",
                    logging.INFO,
                    "skip idle project dispatch because max_running_projects reached running_projects=%s",
                    self._running_project_count(active),
                )
                return
            for summary in idle_projects:
                if self._running_project_count(active) >= limits.max_running_projects:
                    self._log_changed(
                        "dispatch/idle-limit",
                        logging.INFO,
                        "stop idle project dispatch because max_running_projects reached running_projects=%s",
                        self._running_project_count(active),
                    )
                    return
                if self._try_dispatch_project(summary):
                    dispatched = True
                    break

    def _ordered_projects(self, summaries: list[ProjectSummary]) -> list[ProjectSummary]:
        if not summaries:
            return []
        ids = [summary.id for summary in summaries]
        ids.sort()
        offset = self.project_cursor % len(ids)
        ordered_ids = ids[offset:] + ids[:offset]
        by_id = {summary.id: summary for summary in summaries}
        self.project_cursor += 1
        return [by_id[project_id] for project_id in ordered_ids]

    def _try_dispatch_project(self, summary: ProjectSummary) -> bool:
        skip_scope = f"project:{summary.id}:skip"
        runtime_ids = getattr(self, "_task_runtime_ids", {})
        runtime_ids[summary.id] = summary.runtime_id
        self._task_runtime_ids = runtime_ids
        # A canceled worker may still be terminating its subprocess. Keep its
        # shared workspace idle until the future has been reaped, including
        # when a fallback or explicit retry has already activated a new project.
        if any(
            task.cancellation.is_cancelled
            and runtime_ids.get(task.project_id, task.project_id) == summary.runtime_id
            for task in self.futures.values()
        ):
            self._log_changed(
                f"{skip_scope}:cancellation_draining",
                logging.DEBUG,
                "skip project=%s because canceled work is still draining runtime=%s",
                summary.id,
                summary.runtime_id,
            )
            return False
        limits = self._runtime_limits()
        busy = {task.project_id for task in self.futures.values()}
        if len(busy) > limits.max_running_projects:
            return False
        if summary.id not in self.runtime_project_ids and len(self.runtime_project_ids | busy) >= limits.max_running_projects:
            return False
        container_name = self.container_manager.container_name(summary.runtime_id)
        if container_name in self._cleanup_pending:
            self._log_changed(
                f"{skip_scope}:cleanup_pending",
                logging.DEBUG,
                "skip project=%s because container cleanup is still pending container=%s",
                summary.id,
                container_name,
            )
            return False
        if self._project_running_task_count(summary.id) >= limits.max_project_workers:
            self._log_changed(
                f"{skip_scope}:max_project_workers",
                logging.INFO,
                "skip project=%s because max_project_workers reached running_tasks=%s",
                summary.id,
                self._project_running_task_summary(summary.id),
            )
            return False

        project = self.client.get_project(summary.id)
        if project.project.status != "active":
            self._log_changed(
                f"{skip_scope}:status",
                logging.INFO,
                "skip project=%s because status=%s",
                summary.id,
                project.project.status,
            )
            return False
        if project.project.pending_review_id:
            return self._dispatch_review(project)
        if self._is_initial_project(project):
            if project.project.reason is not None:
                return False
            if self._project_requires_bootstrap(project):
                return self._dispatch_initial_project(project)
            export_yaml = self.client.export_project(summary.id)
            return self._dispatch_reason(project, export_yaml, "initial")
        if project.project.reason is None:
            reason_trigger = self._reason_trigger(project)
            if reason_trigger is not None:
                export_yaml = self.client.export_project(summary.id)
                return self._dispatch_reason(project, export_yaml, reason_trigger)
        running_intent_ids = self._project_running_explore_intents(summary.id)
        unclaimed_intents = [
            intent
            for intent in project.intents
            if intent.to is None
            and intent.worker is None
            and intent.id not in running_intent_ids
            and not self._is_bootstrap_intent(intent)
        ]
        if running_intent_ids and not unclaimed_intents:
            self._log_changed(
                f"{skip_scope}:explore_running",
                logging.DEBUG,
                "skip explore project=%s because all unclaimed intents are already running locally intents=%s",
                summary.id,
                sorted(running_intent_ids),
            )
        if unclaimed_intents:
            newest = max(unclaimed_intents, key=lambda i: i.created_at)
            export_yaml = self.client.export_project(summary.id)
            return self._dispatch_explore(project, export_yaml, newest)
        if project.project.reason is not None:
            self._log_changed(
                f"{skip_scope}:reason_claimed",
                logging.DEBUG,
                "skip reason project=%s because reason is already claimed by %s",
                summary.id,
                project.project.reason.worker,
            )
            return False
        self._log_changed(
            f"{skip_scope}:graph_unchanged",
            logging.DEBUG,
            "skip reason project=%s because reason state unchanged facts=%s hints=%s open_intents=%s intents=%s",
            summary.id,
            len(project.facts),
            len(project.hints),
            self._project_open_intent_count(project),
            len(project.intents),
        )
        return False

    def _dispatch_review(self, project: ProjectDetail) -> bool:
        # Review waits for the producer process to finish, then uses the same
        # capacity pool. One configured worker can produce and review in turn.
        if self._project_running_task_count(project.project.id):
            return False
        worker = self._select_worker(project.project.id, "reason").worker
        if worker is None:
            return False
        cancellation = TaskCancellation()
        future = self.executor.submit(run_review_task, self.config, self.client, self.container_manager, project, worker, cancellation)
        self.futures[future] = RunningTask(project.project.id, "review", worker.name, cancellation)
        self.runtime_project_ids.add(project.project.id)
        return True

    def _dispatch_initial_project(self, project: ProjectDetail) -> bool:
        intent = self._get_bootstrap_intent(project)
        if intent is None:
            intent = self._create_bootstrap_intent(project.project.id)
            if intent is None:
                return False
        if self._project_has_running_bootstrap(project.project.id):
            self._log_changed(
                f"project:{project.project.id}:skip:bootstrap_running",
                logging.DEBUG,
                "skip bootstrap project=%s because bootstrap task is already running locally",
                project.project.id,
            )
            return False
        if intent.worker is not None:
            self._log_changed(
                f"project:{project.project.id}:skip:bootstrap_claimed",
                logging.DEBUG,
                "skip bootstrap project=%s because bootstrap intent=%s is already claimed by %s",
                project.project.id,
                intent.id,
                intent.worker,
            )
            return False
        return self._dispatch_bootstrap(project, intent)

    def _dispatch_reason(self, project: ProjectDetail, export_yaml: str, trigger: str) -> bool:
        selection = self._select_worker(project.project.id, "reason")
        worker = selection.worker
        if worker is None:
            self._log_changed(
                f"project:{project.project.id}:worker:reason",
                logging.INFO,
                "no worker available for reason project=%s blocked_busy=%s blocked_unhealthy=%s blocked_rejected=%s blocked_retry=%s",
                project.project.id,
                selection.blocked_busy,
                selection.blocked_unhealthy,
                selection.blocked_rejected,
                selection.blocked_retry,
            )
            return False
        self._clear_log_state(f"project:{project.project.id}:worker:reason")
        claim = self.client.claim_reason(project.project.id, worker.name, trigger)
        if claim.status_code in (403, 409):
            level = logging.INFO if claim.status_code == 403 else logging.WARNING
            LOG.log(
                level,
                "reason claim failed project=%s worker=%s status=%s",
                project.project.id,
                worker.name,
                claim.status_code,
            )
            return False
        if not claim.ok:
            LOG.warning(
                "reason claim failed project=%s worker=%s status=%s",
                project.project.id,
                worker.name,
                claim.status_code,
            )
            return False
        try:
            future = self.executor.submit(
                run_reason_task,
                self.config,
                self.client,
                self.container_manager,
                project,
                export_yaml,
                worker,
                cancellation := TaskCancellation(),
            )
        except Exception:
            LOG.exception("failed to submit reason task project=%s worker=%s", project.project.id, worker.name)
            self._best_effort_release_reason(project.project.id, worker.name)
            return False
        self.futures[future] = RunningTask(
            project.project.id,
            "reason",
            worker.name,
            cancellation,
            intent_id=None,
            fact_count=len(project.facts),
            hint_count=len(project.hints),
            open_intent_count=self._project_open_intent_count(project),
        )
        self.runtime_project_ids.add(project.project.id)
        self._clear_project_log_state(project.project.id)
        LOG.info("dispatched reason project=%s worker=%s trigger=%s", project.project.id, worker.name, trigger)
        return True

    def _dispatch_bootstrap(self, project: ProjectDetail, intent: Intent) -> bool:
        selection = self._select_worker(project.project.id, "bootstrap")
        worker = selection.worker
        if worker is None:
            self._log_changed(
                f"project:{project.project.id}:worker:bootstrap",
                logging.INFO,
                "no worker available for bootstrap project=%s intent=%s blocked_busy=%s blocked_unhealthy=%s blocked_rejected=%s blocked_retry=%s",
                project.project.id,
                intent.id,
                selection.blocked_busy,
                selection.blocked_unhealthy,
                selection.blocked_rejected,
                selection.blocked_retry,
            )
            return False
        self._clear_log_state(f"project:{project.project.id}:worker:bootstrap")
        claim = self.client.heartbeat(project.project.id, intent.id, worker.name)
        if claim.status_code in (403, 409):
            level = logging.INFO if claim.status_code == 403 else logging.WARNING
            LOG.log(
                level,
                "bootstrap claim failed project=%s intent=%s worker=%s status=%s",
                project.project.id,
                intent.id,
                worker.name,
                claim.status_code,
            )
            return False
        if not claim.ok:
            LOG.warning(
                "bootstrap claim failed project=%s intent=%s worker=%s status=%s",
                project.project.id,
                intent.id,
                worker.name,
                claim.status_code,
            )
            return False
        try:
            future = self.executor.submit(
                run_bootstrap_task,
                self.config,
                self.client,
                self.container_manager,
                project,
                intent,
                worker,
                cancellation := TaskCancellation(),
            )
        except Exception:
            LOG.exception("failed to submit bootstrap task project=%s intent=%s worker=%s", project.project.id, intent.id, worker.name)
            self._best_effort_release(project.project.id, intent.id, worker.name)
            return False
        self.futures[future] = RunningTask(project.project.id, "bootstrap", worker.name, cancellation, intent_id=intent.id)
        self.runtime_project_ids.add(project.project.id)
        self._clear_project_log_state(project.project.id)
        LOG.info("dispatched bootstrap project=%s intent=%s worker=%s", project.project.id, intent.id, worker.name)
        return True

    def _dispatch_explore(self, project: ProjectDetail, export_yaml: str, intent: Intent) -> bool:
        selection = self._select_worker(project.project.id, "explore")
        worker = selection.worker
        if worker is None:
            self._log_changed(
                f"project:{project.project.id}:worker:explore",
                logging.INFO,
                "no worker available for explore project=%s intent=%s blocked_busy=%s blocked_unhealthy=%s blocked_rejected=%s blocked_retry=%s",
                project.project.id,
                intent.id,
                selection.blocked_busy,
                selection.blocked_unhealthy,
                selection.blocked_rejected,
                selection.blocked_retry,
            )
            return False
        self._clear_log_state(f"project:{project.project.id}:worker:explore")
        claim = self.client.heartbeat(project.project.id, intent.id, worker.name)
        if claim.status_code in (403, 409):
            level = logging.INFO if claim.status_code == 403 else logging.WARNING
            LOG.log(
                level,
                "explore claim failed project=%s intent=%s worker=%s status=%s",
                project.project.id,
                intent.id,
                worker.name,
                claim.status_code,
            )
            return False
        if not claim.ok:
            LOG.warning(
                "explore claim failed project=%s intent=%s worker=%s status=%s",
                project.project.id,
                intent.id,
                worker.name,
                claim.status_code,
            )
            return False
        try:
            future = self.executor.submit(
                run_explore_task,
                self.config,
                self.client,
                self.container_manager,
                project,
                export_yaml,
                intent,
                worker,
                cancellation := TaskCancellation(),
            )
        except Exception:
            LOG.exception("failed to submit explore task project=%s intent=%s worker=%s", project.project.id, intent.id, worker.name)
            self._best_effort_release(project.project.id, intent.id, worker.name)
            return False
        self.futures[future] = RunningTask(project.project.id, "explore", worker.name, cancellation, intent_id=intent.id)
        self.runtime_project_ids.add(project.project.id)
        self._clear_project_log_state(project.project.id)
        LOG.info("dispatched explore project=%s intent=%s worker=%s", project.project.id, intent.id, worker.name)
        return True

    @cached_property
    def assistant_errors(self) -> dict[str, int]:
        # Trip per project so a provider refusal cannot move to another worker.
        return {}

    @cached_property
    def retry_state(self) -> dict[str, RetryState]:
        # Bounded automatic retry bookkeeping, local to the dispatcher process.
        return {}

    def _record_assistant_outcome(self, project_id: str, outcome: str, *, predates_retry: bool = False) -> None:
        errors = self.assistant_errors.get(project_id, 0)
        if errors >= MAX_ASSISTANT_ERRORS:
            return  # A late success from another slot cannot reopen this project.
        # Parallel work launched before the block is not a retry attempt.
        if predates_retry and outcome not in ("assistant_error", "assistant_blocked"):
            return
        if outcome in RETRYABLE_OUTCOMES:
            self._schedule_retry(project_id, outcome)
            return
        if not predates_retry:
            self._clear_retry(project_id, outcome)
        if outcome not in ("assistant_error", "assistant_blocked"):
            self.assistant_errors.pop(project_id, None)
            return
        count = MAX_ASSISTANT_ERRORS if outcome == "assistant_blocked" else errors + 1
        self.assistant_errors[project_id] = count
        if count >= MAX_ASSISTANT_ERRORS:
            self._clear_retry(project_id, outcome)
            LOG.error("dispatch suspended project=%s reason=%s; operator review required", project_id, outcome)

    def _retry_delays(self, outcome: str) -> list[int]:
        if outcome == "bootstrap_timeout":
            delays = getattr(self.config.runtime, "bootstrap_timeout_retry_backoff_seconds", None)
            return list(delays) if delays else [15, 30, 60]
        delays = getattr(self.config.runtime, "retry_backoff_seconds", None)
        return list(delays) if delays else [15, 30, 60, 120, 240, 300]

    def _schedule_retry(self, project_id: str, outcome: str) -> None:
        delays = self._retry_delays(outcome)
        state = self.retry_state.get(project_id)
        attempts = (state.attempts if state is not None else 0) + 1
        now = time.time()
        if attempts > len(delays):
            self.retry_state.pop(project_id, None)
            self.assistant_errors[project_id] = MAX_ASSISTANT_ERRORS
            LOG.error(
                "task retry exhausted project=%s outcome=%s retries=%s; operator review required",
                project_id,
                outcome,
                len(delays),
            )
            return
        for task in self.futures.values():
            if task.project_id == project_id:
                task.predates_retry = True
        delay = delays[attempts - 1]
        self.retry_state[project_id] = RetryState(
            outcome=outcome,
            attempts=attempts,
            first_failed_at=state.first_failed_at if state is not None else now,
            next_retry_at=now + delay,
        )
        LOG.warning(
            "task retry scheduled project=%s outcome=%s attempt=%s/%s retry_in=%ss",
            project_id,
            outcome,
            attempts,
            len(delays),
            delay,
        )

    def _clear_retry(self, project_id: str, outcome: str) -> None:
        state = self.retry_state.pop(project_id, None)
        if state is not None:
            LOG.info(
                "task retry cleared project=%s outcome=%s attempts_used=%s",
                project_id,
                outcome,
                state.attempts,
            )

    def _select_worker(self, project_id: str, task_type: str) -> WorkerSelection:
        now = time.time()
        candidates: list[WorkerConfig] = []
        blocked_busy: list[str] = []
        blocked_unhealthy: list[str] = []
        blocked_rejected: list[str] = []
        blocked_task_type: list[str] = []
        blocked_retry: list[str] = []
        running_counts = self._worker_counts()
        retry = self.retry_state.get(project_id)
        retry_pending = retry is not None and (
            retry.next_retry_at > now or self._project_running_task_count(project_id) > 0
        )
        for worker in self.config.workers:
            if task_type not in worker.task_types:
                blocked_task_type.append(worker.name)
                continue
            if retry_pending:
                blocked_retry.append(f"{worker.name}(retry pending)")
                continue
            running = running_counts.get(worker.name, 0)
            if running >= worker.max_running:
                blocked_busy.append(f"{worker.name}({running}/{worker.max_running})")
                continue
            if self.assistant_errors.get(project_id, 0) >= MAX_ASSISTANT_ERRORS:
                blocked_unhealthy.append(f"{worker.name}(project suspended)")
                continue
            unhealthy_until = self.worker_unhealthy_until.get(worker.name, 0)
            if unhealthy_until > now:
                blocked_unhealthy.append(f"{worker.name}({unhealthy_until - now:.1f}s)")
                continue
            rejected_until = self.worker_rejected_until.get((project_id, task_type, worker.name), 0)
            if rejected_until > now:
                blocked_rejected.append(f"{worker.name}({rejected_until - now:.1f}s)")
                continue
            candidates.append(worker)
        if not candidates:
            LOG.debug(
                "worker selection project=%s task=%s no candidates blocked_busy=%s blocked_unhealthy=%s blocked_rejected=%s blocked_retry=%s blocked_task_type=%s",
                project_id,
                task_type,
                blocked_busy,
                blocked_unhealthy,
                blocked_rejected,
                blocked_retry,
                blocked_task_type,
            )
            return WorkerSelection(
                worker=None,
                blocked_busy=blocked_busy,
                blocked_unhealthy=blocked_unhealthy,
                blocked_rejected=blocked_rejected,
                blocked_task_type=blocked_task_type,
                blocked_retry=blocked_retry,
            )
        ordered = choose_worker(candidates, running_counts)
        LOG.debug(
            "worker selection project=%s task=%s candidates=%s blocked_busy=%s blocked_unhealthy=%s blocked_rejected=%s blocked_retry=%s blocked_task_type=%s chosen=%s",
            project_id,
            task_type,
            [f"{worker.name}({running_counts.get(worker.name, 0)}/{worker.max_running},p{worker.priority})" for worker in candidates],
            blocked_busy,
            blocked_unhealthy,
            blocked_rejected,
            blocked_retry,
            blocked_task_type,
            ordered[0].name if ordered else None,
        )
        return WorkerSelection(
            worker=ordered[0] if ordered else None,
            blocked_busy=blocked_busy,
            blocked_unhealthy=blocked_unhealthy,
            blocked_rejected=blocked_rejected,
            blocked_task_type=blocked_task_type,
            blocked_retry=blocked_retry,
        )

    def _worker_counts(self) -> dict[str, int]:
        counts: dict[str, int] = {}
        for task in self.futures.values():
            counts[task.worker_name] = counts.get(task.worker_name, 0) + 1
        return counts

    def _project_running_task_count(self, project_id: str) -> int:
        return sum(1 for task in self.futures.values() if task.project_id == project_id)

    def _project_running_task_summary(self, project_id: str) -> list[str]:
        summary: list[str] = []
        for task in self.futures.values():
            if task.project_id != project_id:
                continue
            if task.intent_id is None:
                summary.append(f"{task.task_type}:{task.worker_name}")
            else:
                summary.append(f"{task.task_type}:{task.worker_name}:{task.intent_id}")
        summary.sort()
        return summary

    def _project_has_running_bootstrap(self, project_id: str) -> bool:
        return any(task.project_id == project_id and task.task_type == "bootstrap" for task in self.futures.values())

    def _project_running_explore_intents(self, project_id: str) -> set[str]:
        return {
            task.intent_id
            for task in self.futures.values()
            if task.project_id == project_id and task.task_type == "explore" and task.intent_id is not None
        }

    def _running_project_count(self, summaries: list[ProjectSummary]) -> int:
        active_ids = {summary.id for summary in summaries if summary.status == "active"}
        busy = {task.project_id for task in getattr(self, "futures", {}).values()}
        return len((self.runtime_project_ids & active_ids) | busy)

    def _project_open_intent_count(self, project: ProjectDetail) -> int:
        return sum(1 for intent in project.intents if intent.to is None)

    def _is_bootstrap_intent(self, intent: Intent) -> bool:
        return (
            intent.description == BOOTSTRAP_INTENT_DESCRIPTION
            and intent.creator == BOOTSTRAP_INTENT_CREATOR
            and intent.from_ == ["origin"]
            and intent.to is None
        )

    def _get_bootstrap_intent(self, project: ProjectDetail) -> Intent | None:
        intents = [intent for intent in project.intents if self._is_bootstrap_intent(intent)]
        if not intents:
            return None
        if len(intents) > 1:
            LOG.warning("project has multiple bootstrap intents project=%s intents=%s", project.project.id, [intent.id for intent in intents])
        intents.sort(key=lambda intent: (intent.worker is not None, intent.created_at, intent.id))
        return intents[0]

    def _is_initial_project(self, project: ProjectDetail) -> bool:
        if project.project.workflow_id:
            # Inherited dependency facts seed a stage before its own work begins.
            # They must not silently disable that stage's bootstrap setting.
            return not project.intents or all(self._is_bootstrap_intent(intent) for intent in project.intents)
        fact_ids = {fact.id for fact in project.facts}
        if fact_ids != {"origin", "goal"} or len(project.facts) != 2:
            return False
        if not project.intents:
            return True
        return all(self._is_bootstrap_intent(intent) for intent in project.intents)

    def _project_requires_bootstrap(self, project: ProjectDetail) -> bool:
        if not project.project.bootstrap_enabled:
            return False
        if self._get_bootstrap_intent(project) is not None:
            return True
        return any("bootstrap" in worker.task_types for worker in self.config.workers)

    def _create_bootstrap_intent(self, project_id: str) -> Intent | None:
        response = self.client.create_intent(
            project_id,
            ["origin"],
            BOOTSTRAP_INTENT_DESCRIPTION,
            BOOTSTRAP_INTENT_CREATOR,
        )
        if response.status_code == 403:
            LOG.info("project became inactive before bootstrap intent create project=%s", project_id)
            return None
        if not response.ok:
            LOG.warning(
                "bootstrap intent write failed project=%s status=%s body=%s",
                project_id,
                response.status_code,
                response.text,
            )
            return None
        if not isinstance(response.data, dict):
            LOG.warning("bootstrap intent create returned empty body project=%s", project_id)
            return None
        intent = Intent.model_validate(response.data)
        LOG.info("created bootstrap intent project=%s intent=%s", project_id, intent.id)
        return intent

    def _reason_trigger(self, project: ProjectDetail) -> str | None:
        open_intent_count = self._project_open_intent_count(project)
        checkpoint = self.reason_checkpoints.get(project.project.id)
        if checkpoint is None:
            return "initial"
        changes: list[str] = []
        if len(project.facts) > checkpoint.fact_count:
            changes.append(f"facts:{checkpoint.fact_count}->{len(project.facts)}")
        if len(project.hints) > checkpoint.hint_count:
            changes.append(f"hints:{checkpoint.hint_count}->{len(project.hints)}")
        if checkpoint.open_intent_count > 0 and open_intent_count == 0:
            changes.append(f"open_intents:{checkpoint.open_intent_count}->0")
        if not changes:
            return None
        return ",".join(changes)

    def _reap_futures(self) -> None:
        done = [future for future in self.futures if future.done()]
        for future in done:
            task = self.futures.pop(future)
            try:
                outcome = future.result()
                if outcome == "cancelled":
                    LOG.info(
                        "task cancelled project=%s task=%s worker=%s",
                        task.project_id,
                        task.task_type,
                        task.worker_name,
                    )
                elif outcome != "success":
                    LOG.warning(
                        "task finished project=%s task=%s worker=%s outcome=%s",
                        task.project_id,
                        task.task_type,
                        task.worker_name,
                        outcome,
                    )
                self._clear_project_log_state(task.project_id)
                self._record_assistant_outcome(task.project_id, outcome, predates_retry=task.predates_retry)
                if outcome in ("unhealthy", "assistant_error"):
                    retry_after_seconds = UNHEALTHY_RETRY_AFTER_SECONDS
                    self.worker_unhealthy_until[task.worker_name] = time.time() + retry_after_seconds
                    LOG.info(
                        "worker marked unhealthy worker=%s retry_after=%.0fs",
                        task.worker_name,
                        retry_after_seconds,
                    )
                else:
                    self.worker_unhealthy_until.pop(task.worker_name, None)
                rejection_key = (task.project_id, task.task_type, task.worker_name)
                if outcome == "rejected":
                    retry_after_seconds = REJECTED_RETRY_AFTER_SECONDS
                    self.worker_rejected_until[rejection_key] = time.time() + retry_after_seconds
                    LOG.info(
                        "worker marked rejected project=%s task=%s worker=%s retry_after=%.0fs",
                        task.project_id,
                        task.task_type,
                        task.worker_name,
                        retry_after_seconds,
                    )
                else:
                    self.worker_rejected_until.pop(rejection_key, None)
                if outcome == "success" and task.task_type == "reason":
                    assert task.fact_count is not None
                    assert task.hint_count is not None
                    assert task.open_intent_count is not None
                    self.reason_checkpoints[task.project_id] = ReasonCheckpoint(
                        fact_count=task.fact_count,
                        hint_count=task.hint_count,
                        open_intent_count=task.open_intent_count,
                    )
                    LOG.debug(
                        "reason checkpoint updated project=%s facts=%s hints=%s open_intents=%s",
                        task.project_id,
                        task.fact_count,
                        task.hint_count,
                        task.open_intent_count,
                    )
            except Exception:
                LOG.exception("task crashed project=%s task=%s worker=%s", task.project_id, task.task_type, task.worker_name)

    def _cleanup_completed_containers(self, summaries: list[ProjectSummary]) -> None:
        for summary in summaries:
            if summary.workflow_id:
                continue
            if summary.status != "completed":
                continue
            if self._inactive_cleanup_done.get(summary.id) == summary.status:
                continue
            container_name = self.container_manager.container_name(summary.id)
            if container_name in self._cleanup_pending:
                continue
            if not self.container_manager.needs_completed_cleanup(summary.id):
                self._inactive_cleanup_done[summary.id] = summary.status
                continue
            future = self.cleanup_executor.submit(self.container_manager.cleanup_completed, summary.id)
            self.cleanup_futures[future] = (container_name, summary.id, summary.status)
            self._cleanup_pending.add(container_name)

    def _cleanup_stopped_containers(self, summaries: list[ProjectSummary]) -> None:
        for summary in summaries:
            if summary.workflow_id:
                continue
            if summary.status != "stopped":
                continue
            if self._inactive_cleanup_done.get(summary.id) == summary.status:
                continue
            container_name = self.container_manager.container_name(summary.id)
            if container_name in self._cleanup_pending:
                continue
            if not self.container_manager.needs_stopped_cleanup(summary.id):
                self._inactive_cleanup_done[summary.id] = summary.status
                continue
            future = self.cleanup_executor.submit(self.container_manager.cleanup_stopped, summary.id)
            self.cleanup_futures[future] = (container_name, summary.id, summary.status)
            self._cleanup_pending.add(container_name)

    def _queue_container_cleanups(self, summaries: list[ProjectSummary]) -> None:
        self._cleanup_completed_containers(summaries)
        self._cleanup_stopped_containers(summaries)
        self._cleanup_workflow_runtimes(summaries)

    def _cleanup_workflow_runtimes(self, summaries: list[ProjectSummary]) -> None:
        """Retain workflow artifacts, even if standalone completed_action is remove.

        An intermediate project's completion must never stop its successors or an
        active parallel branch. Wait for cancelled tasks to exit before stopping
        a paused/finished workflow runtime. Metadata from the server reconstructs
        grouping after a dispatcher restart.
        """
        groups: dict[str, list[ProjectSummary]] = {}
        for summary in summaries:
            if summary.workflow_id:
                groups.setdefault(summary.workflow_id, []).append(summary)
        running_projects = {task.project_id for task in self.futures.values()}
        for workflow_id, projects in groups.items():
            if any(project.status == "active" or project.id in running_projects for project in projects):
                continue
            if workflow_id in self._workflow_cleanup_done:
                continue
            name = self.container_manager.container_name(workflow_id)
            if name in self._cleanup_pending:
                continue
            if not self.container_manager.needs_stopped_cleanup(workflow_id):
                self._workflow_cleanup_done.add(workflow_id)
                continue
            future = self.cleanup_executor.submit(self.container_manager.cleanup_stopped, workflow_id)
            self.cleanup_futures[future] = (name, workflow_id, "workflow_inactive")
            self._cleanup_pending.add(name)

    def _reap_cleanup_futures(self) -> None:
        done = [future for future in self.cleanup_futures if future.done()]
        for future in done:
            name, project_id, target_status = self.cleanup_futures.pop(future)
            self._cleanup_pending.discard(name)
            try:
                success = future.result()
                if target_status == "workflow_inactive" and project_id is not None:
                    if success:
                        self._workflow_cleanup_done.add(project_id)
                    else:
                        self._workflow_cleanup_done.discard(project_id)
                elif success and project_id is not None and target_status in ("completed", "stopped"):
                    self._inactive_cleanup_done[project_id] = target_status
                elif project_id is not None:
                    self._inactive_cleanup_done.pop(project_id, None)
            except Exception:
                if target_status == "workflow_inactive" and project_id is not None:
                    self._workflow_cleanup_done.discard(project_id)
                elif project_id is not None:
                    self._inactive_cleanup_done.pop(project_id, None)
                LOG.exception("container cleanup failed container=%s", name)

    def _refresh_runtime_projects(self, summaries: list[ProjectSummary]) -> None:
        active_ids = {summary.id for summary in summaries if summary.status == "active"}
        active_workflows = {
            summary.workflow_id for summary in summaries
            if summary.workflow_id and summary.status == "active"
        }
        self._workflow_cleanup_done.difference_update(active_workflows)
        self.runtime_project_ids.intersection_update(active_ids)
        inactive_status_by_id = {summary.id: summary.status for summary in summaries if summary.status != "active"}
        for project_id in [pid for pid in self.retry_state if pid not in active_ids]:
            state = self.retry_state.pop(project_id)
            LOG.info(
                "task retry cleared project=%s outcome=%s attempts_used=%s reason=project_inactive",
                project_id,
                state.outcome,
                state.attempts,
            )
        for project_id, status in list(self._inactive_cleanup_done.items()):
            current_status = inactive_status_by_id.get(project_id)
            if current_status != status:
                self._inactive_cleanup_done.pop(project_id, None)

    def _cancel_inactive_tasks(self, summaries: list[ProjectSummary]) -> None:
        status_by_project = {summary.id: summary.status for summary in summaries}
        running_projects = {task.project_id for task in self.futures.values()}
        # Retain the last known runtime for deleted projects until their workers
        # exit. The current snapshot may no longer contain those project IDs.
        self._task_runtime_ids = {
            project_id: runtime_id
            for project_id, runtime_id in getattr(self, "_task_runtime_ids", {}).items()
            if project_id in running_projects
        }
        self._task_runtime_ids.update({
            summary.id: summary.runtime_id for summary in summaries
            if summary.id in running_projects
        })
        for task in self.futures.values():
            status = status_by_project.get(task.project_id, "deleted")
            if status != "active" and task.cancellation.cancel(status):
                LOG.info(
                    "cancelling running task for inactive project project=%s task=%s worker=%s status=%s",
                    task.project_id,
                    task.task_type,
                    task.worker_name,
                    status,
                )

    def _initialize_reason_checkpoints(self, summaries: list[ProjectSummary]) -> None:
        for summary in summaries:
            if summary.status != "active":
                continue
            if summary.id in self.reason_checkpoints:
                continue
            open_intent_count = summary.working_intent_count + summary.unclaimed_intent_count
            if open_intent_count == 0:
                continue
            self.reason_checkpoints[summary.id] = ReasonCheckpoint(
                fact_count=summary.fact_count,
                hint_count=summary.hint_count,
                open_intent_count=open_intent_count,
            )
            LOG.debug(
                "reason checkpoint initialized project=%s facts=%s hints=%s open_intents=%s",
                summary.id,
                summary.fact_count,
                summary.hint_count,
                open_intent_count,
            )

    def _best_effort_release(self, project_id: str, intent_id: str, worker_name: str) -> None:
        response = self.client.release(project_id, intent_id, worker_name)
        if not response.ok and response.status_code not in (403, 409):
            LOG.warning("release failed project=%s intent=%s worker=%s status=%s", project_id, intent_id, worker_name, response.status_code)

    def _best_effort_release_reason(self, project_id: str, worker_name: str) -> None:
        response = self.client.release_reason(project_id, worker_name)
        if not response.ok and response.status_code not in (403, 409):
            LOG.warning("reason release failed project=%s worker=%s status=%s", project_id, worker_name, response.status_code)

    def _log_changed(self, scope: str, level: int, message: str, *args: object) -> None:
        state = (level, message, args)
        if self._log_state.get(scope) == state:
            return
        self._log_state[scope] = state
        LOG.log(level, message, *args)

    def _clear_log_state(self, scope: str) -> None:
        self._log_state.pop(scope, None)

    def _clear_project_log_state(self, project_id: str) -> None:
        prefix = f"project:{project_id}:"
        for scope in list(self._log_state):
            if scope.startswith(prefix):
                self._log_state.pop(scope, None)

    def _validate_server_settings(self) -> None:
        settings = self.client.get_settings()
        interval = self.config.runtime.interval
        for name, value in (("intent_timeout", settings.intent_timeout), ("reason_timeout", settings.reason_timeout)):
            if value <= interval:
                raise RuntimeError(
                    f"server {name}={value}s must be greater than dispatcher interval={interval}s"
                )
            if value < interval * 2:
                LOG.warning(
                    "server %s is tight %s=%ss interval=%ss; heartbeat slack is only %ss",
                    name,
                    name,
                    value,
                    interval,
                    value - interval,
                )
                continue
            LOG.info(
                "server setting validated %s=%ss interval=%ss",
                name,
                value,
                interval,
            )

    def _run_startup_healthchecks(self, *, show_commands: bool) -> None:
        results = run_startup_healthchecks(self.config, show_commands=show_commands)
        if any(result.ok for result in results):
            return
        raise RuntimeError(format_failure_summary(results))
