"""Centralized dual-lane async job queue worker & WebSocket event broadcaster."""

from __future__ import annotations

import asyncio
import logging
import shutil
import time
import traceback
from collections import deque
from datetime import datetime, timezone
from pathlib import Path
from typing import Any

from app.ai_client import MultiProviderAIClient
from app.ai_scraper import AIScraperEngine, download_ai_scraped_media
from app.archiver_core import (
    DiskSpaceGuardTriggered,
    StagedBundle,
    check_disk_guard_or_raise,
    clean_dir,
    clean_orphan_temp_dirs,
    ensure_bundle_info_txt,
    get_free_disk_gb,
    get_telegram_upload_lock,
    pack_upload_and_record,
    reserve_bundle_dir,
    save_local_bundles,
    send_discord_alert,
)
from app.config import Settings
from app.db import Database, utc_now_iso
from app.job_control import JobCancelledError, JobPausedError
from app.media_host import delete_hosted_item_and_files, purge_expired_hosted_media
from app.providers.base import JobContext, parse_lines, sanitize_folder_name
from app.providers.registry import ProviderRegistry
from app.providers.upload import owned_upload_dir
from app.telegram_client import TelegramSessionManager
from app.transfer_log import TransferLog, record
from app.telemetry import JobFileActivityInspector, RollingRateTracker


logger = logging.getLogger(__name__)


class _JobControl:
    def __init__(self) -> None:
        self.paused = False
        self.cancelled = False
        self.restarting = False
        self.exiting_for_disk = False
        self.resume_count: int = 0
        self.resume_event = asyncio.Event()
        self.resume_event.set()
        self.cancel_event = asyncio.Event()


def job_lane_for_site(site_key: str) -> str:
    return "telegram" if site_key == "telegram" else "external"


def _map_stage_to_live_phase(stage: str) -> str:
    s = (stage or "").strip().lower()
    if s in {"packing", "packing_7z"}:
        return "packing_7z"
    if s in {"uploading", "uploaded_volume"}:
        return "uploading"
    if s in {"flood_wait", "waiting_flood"}:
        return "waiting_flood"
    if s == "quota_wait":
        return "quota_wait"
    if s == "waiting_disk":
        return "waiting_disk"
    if s == "scanning":
        return "scanning"
    if s in {"downloading", "wave_done", "unpacking"}:
        return "downloading"
    return s


class JobQueueManager:
    """Dual-lane async queue: max 1 Telegram lane + max 1 concurrent External lane (when enabled)."""

    def __init__(
        self,
        *,
        settings: Settings,
        db: Database,
        tg_manager: TelegramSessionManager,
        registry: ProviderRegistry,
        ai_client: MultiProviderAIClient | None = None,
        disk_wait_poll_sec: float = 3.0,
        disk_wait_timeout_sec: float = 600.0,
    ):
        self.settings = settings
        self.db = db
        self.tg_manager = tg_manager
        self.registry = registry
        self.ai_client = ai_client
        self._disk_wait_poll_sec = max(0.05, float(disk_wait_poll_sec))
        self._disk_wait_timeout_sec = max(0.1, float(disk_wait_timeout_sec))

        self._wake_event: asyncio.Event = asyncio.Event()
        self._dispatch_lock: asyncio.Lock = asyncio.Lock()
        self._graceful_lock: asyncio.Lock = asyncio.Lock()
        self._worker_task: asyncio.Task[None] | None = None
        self._cleanup_task: asyncio.Task[None] | None = None
        self._lane_jobs: dict[str, int | None] = {"telegram": None, "external": None}
        self._active_tasks: dict[int, asyncio.Task[None]] = {}
        self._job_lanes: dict[int, str] = {}
        self._upload_lock: asyncio.Lock | None = None
        self._controls: dict[int, _JobControl] = {}
        self._transfer_log = TransferLog(settings)
        self._logs: dict[int, deque[str]] = {}
        self._rate_trackers: dict[int, RollingRateTracker] = {}
        self._file_inspector = JobFileActivityInspector()
        self._extra_temp_dirs: dict[int, list[tuple[str, Path]]] = {}
        self._subscribers: set[asyncio.Queue[dict[str, Any]]] = set()
        self._running = False
        self._stopping = False
        self._restarting = False

    @property
    def _current_job_id(self) -> int | None:
        return next(iter(self._active_tasks), None)

    @property
    def _current_job_task(self) -> asyncio.Task[None] | None:
        jid = self._current_job_id
        return self._active_tasks.get(jid) if jid is not None else None

    @property
    def telegram_upload_lock(self) -> asyncio.Lock:
        if self._upload_lock is None:
            self._upload_lock = get_telegram_upload_lock()
        return self._upload_lock

    def parallel_external_lane_enabled(self) -> bool:
        return self.db.get_parallel_external_lane(default=self.settings.parallel_external_lane)

    def is_telegram_lane_active(self) -> bool:
        return self._lane_jobs.get("telegram") is not None

    def get_lane_status(self) -> dict[str, Any]:
        return {
            "parallel_external_lane": self.parallel_external_lane_enabled(),
            "telegram_job_id": self._lane_jobs.get("telegram"),
            "external_job_id": self._lane_jobs.get("external"),
            "active_job_ids": sorted(self._active_tasks),
        }

    async def set_parallel_external_lane(self, enabled: bool) -> dict[str, Any]:
        self.db.set_parallel_external_lane(enabled)
        self._wake_event.set()
        status = self.get_lane_status()
        await self.broadcast({"type": "worker_concurrency", **status})
        return status

    async def start(self) -> None:
        if self._running:
            return
        self._stopping = False
        self._restarting = False
        self._upload_lock = get_telegram_upload_lock()
        self._controls.clear()
        self._transfer_log.attach()
        # Only deliberate restart pauses can be replayed without user approval.
        recovered = self.db.recover_restart_interrupted_jobs()
        for rjob in recovered:
            jid = int(rjob["id"])
            shutil.rmtree(self.settings.staging_dir / f"job_{jid}", ignore_errors=True)
            shutil.rmtree(self.settings.archive_dir / f"job_{jid}", ignore_errors=True)
            self._controls.setdefault(jid, _JobControl())
            await self._append_log(jid, "[System] Server restarted — auto-resuming from saved checkpoint...")
        clean_orphan_temp_dirs(self.settings, self.db)

        for job in reversed(self.db.list_jobs(limit=500)):
            if job["status"] == "queued":
                self._controls.setdefault(job["id"], _JobControl())
                self._logs.setdefault(job["id"], deque(maxlen=250))

        self._running = True
        self._wake_event.set()
        self._worker_task = asyncio.create_task(self._worker_loop(), name="tg_archiver_worker")
        self._cleanup_task = asyncio.create_task(self._cleanup_loop(), name="tg_archiver_media_cleanup")

    async def prepare_graceful_restart(self, *, timeout_sec: float = 18.0) -> list[int]:
        """Pause running active jobs with auto_resume=1 and flush checkpoints cleanly before exit."""
        async with self._graceful_lock:
            self._stopping = True
            self._restarting = True
            self._running = False
            self._wake_event.set()

            # The database transition is conditional on status='running'.
            # Never promote an unrelated stale row or a user pause to auto-resume.
            restart_candidate_ids = [
                jid for jid, task in self._active_tasks.items()
                if not task.done() and not self._controls[jid].cancelled
                and not self._controls[jid].paused
            ]
            marked_rows = self.db.mark_jobs_paused_for_restart(restart_candidate_ids) if restart_candidate_ids else []
            marked_ids = [int(r["id"]) for r in marked_rows]
            for mrow in marked_rows:
                jid = int(mrow["id"])
                mrow["lane"] = job_lane_for_site(mrow["site_key"])
                await self._append_log(
                    jid,
                    "[System] Server restart requested — pausing active job(s) and saving checkpoint for auto-resume...",
                )
                await self.broadcast({"type": "job_updated", "job": mrow})

            for ctrl in self._controls.values():
                ctrl.restarting = True
                ctrl.resume_event.set()
                ctrl.cancel_event.set()

            running_job_tasks = [t for t in self._active_tasks.values() if not t.done()]
            for t in running_job_tasks:
                t.cancel()
            if running_job_tasks:
                try:
                    await asyncio.wait_for(
                        asyncio.gather(*running_job_tasks, return_exceptions=True),
                        timeout=max(1.0, float(timeout_sec)),
                    )
                except asyncio.TimeoutError:
                    for t in running_job_tasks:
                        if not t.done():
                            t.cancel()
                    await asyncio.gather(*running_job_tasks, return_exceptions=True)

            for jid in marked_ids:
                shutil.rmtree(self.settings.staging_dir / f"job_{jid}", ignore_errors=True)
                shutil.rmtree(self.settings.archive_dir / f"job_{jid}", ignore_errors=True)
            return marked_ids

    async def stop(self) -> None:
        if self._running or self._active_tasks or not self._restarting:
            await self.prepare_graceful_restart(timeout_sec=18.0)
        bg_tasks = [
            t
            for t in (*self._active_tasks.values(), self._worker_task, self._cleanup_task)
            if t is not None and not t.done()
        ]
        for task in bg_tasks:
            task.cancel()
        if bg_tasks:
            await asyncio.gather(*bg_tasks, return_exceptions=True)
        self._active_tasks.clear()
        self._job_lanes.clear()
        self._lane_jobs = {"telegram": None, "external": None}
        self._worker_task = None
        self._cleanup_task = None
        self._transfer_log.close()

    async def _cleanup_loop(self) -> None:
        while self._running:
            try:
                removed = purge_expired_hosted_media(self.settings, self.db)
                if removed > 0:
                    await self.broadcast({"type": "hosted_media_purged", "count": removed})
            except Exception:
                pass
            try:
                await asyncio.sleep(3600)
            except asyncio.CancelledError:
                break

    def subscribe(self) -> asyncio.Queue[dict[str, Any]]:
        q: asyncio.Queue[dict[str, Any]] = asyncio.Queue(maxsize=200)
        self._subscribers.add(q)
        return q

    def unsubscribe(self, q: asyncio.Queue[dict[str, Any]]) -> None:
        self._subscribers.discard(q)

    async def broadcast(self, event: dict[str, Any]) -> None:
        dead: list[asyncio.Queue[dict[str, Any]]] = []
        for q in self._subscribers:
            try:
                if q.full():
                    q.get_nowait()
                q.put_nowait(event)
            except Exception:
                dead.append(q)
        for q in dead:
            self._subscribers.discard(q)

    def get_logs(self, job_id: int) -> list[str]:
        return list(self._logs.get(job_id, ()))

    def get_or_create_rate_tracker(self, job_id: int) -> RollingRateTracker:
        return self._rate_trackers.setdefault(int(job_id), RollingRateTracker(window_sec=4.0))

    def report_job_transfer(
        self,
        job_id: int,
        *,
        delta_bytes: int | None = None,
        cumulative_key: str | None = None,
        cumulative_bytes: int | None = None,
        phase: str = "",
        file_name: str = "",
        expected_wait_sec: float | None = None,
    ) -> None:
        tracker = self.get_or_create_rate_tracker(job_id)
        if cumulative_key is not None and cumulative_bytes is not None:
            tracker.record_cumulative(
                cumulative_key,
                cumulative_bytes,
                phase=phase,
                file_name=file_name,
            )
        elif delta_bytes is not None:
            tracker.record_delta(delta_bytes, phase=phase, file_name=file_name)
        else:
            tracker.touch_activity(
                phase=phase,
                file_name=file_name,
                expected_wait_sec=expected_wait_sec,
            )

    def register_temp_dir(self, job_id: int, area: str, path: Path) -> None:
        jid = int(job_id)
        items = self._extra_temp_dirs.setdefault(jid, [])
        item = (str(area), Path(path))
        if item not in items:
            items.append(item)

    def get_job_temp_areas(self, job_id: int) -> list[tuple[str, Path]]:
        jid = int(job_id)
        areas: list[tuple[str, Path]] = [
            ("staging", self.settings.staging_dir / f"job_{jid}"),
            ("archives", self.settings.archive_dir / f"job_{jid}"),
        ]
        seen_paths = {p.resolve() if p.exists() else p for _, p in areas}
        for area, path in self._extra_temp_dirs.get(jid, []):
            resolved = path.resolve() if path.exists() else path
            if resolved not in seen_paths:
                seen_paths.add(resolved)
                areas.append((area, path))
        return areas

    def inspect_job_activity(self, job_id: int, limit: int = 20) -> dict[str, Any]:
        return self._file_inspector.scan_job(
            job_id,
            self.get_job_temp_areas(job_id),
            limit=limit,
        )

    def enrich_job_live(self, job: dict[str, Any] | None) -> dict[str, Any] | None:
        if not job:
            return job
        jid = int(job["id"])
        status = str(job.get("status") or "")
        job["lane"] = job.get("lane") or job_lane_for_site(job["site_key"])
        tracker = self._rate_trackers.get(jid)
        if status == "running":
            if tracker is not None:
                snap = tracker.snapshot(status="running")
            else:
                prog = job.get("progress") or {}
                live_phase = _map_stage_to_live_phase(str(prog.get("stage") or "starting"))
                snap = {
                    "live_mb_s": 0.0,
                    "live_phase": live_phase or "starting",
                    "live_file": str(prog.get("volume_name") or ""),
                    "last_activity_age_sec": 0,
                    "stall_state": "quiet" if live_phase in {"waiting_flood", "quota_wait", "waiting_disk"} else "active",
                }
        else:
            snap = {
                "live_mb_s": 0.0,
                "live_phase": "paused" if status in {"paused", "paused_for_restart"} else status,
                "live_file": "",
                "last_activity_age_sec": None,
                "stall_state": "idle",
            }
        job.update(snap)
        return job

    def get_all_live_states(self) -> dict[str, dict[str, Any]]:
        out: dict[str, dict[str, Any]] = {}
        candidate_ids = sorted(set(self._active_tasks) | set(self._rate_trackers))
        for jid in candidate_ids:
            if jid not in self._active_tasks:
                row = self.db.get_job(jid)
                if not row or row.get("status") != "running":
                    continue
            tracker = self._rate_trackers.get(jid)
            if tracker is not None:
                out[str(jid)] = tracker.snapshot(status="running")
        return out

    def list_jobs(self, limit: int = 50) -> list[dict[str, Any]]:
        jobs = self.db.list_jobs(limit=limit)
        for j in jobs:
            j["logs"] = self.get_logs(j["id"])[-60:]
            self.enrich_job_live(j)
        return jobs

    def get_job(self, job_id: int) -> dict[str, Any] | None:
        job = self.db.get_job(job_id)
        if not job:
            return None
        job["logs"] = self.get_logs(job_id)[-60:]
        return self.enrich_job_live(job)

    async def enqueue_job(
        self,
        *,
        site_key: str,
        mode: str = "standard",
        destination: str = "telegram",
        params: dict[str, Any] | None = None,
    ) -> dict[str, Any]:
        provider = self.registry.get_provider(site_key)
        if mode == "standard":
            provider.validate_params(params or {})
        job = self.db.create_job(
            site_key=site_key,
            job_type=mode,
            destination=destination,
            params=params or {},
        )
        job["lane"] = job_lane_for_site(site_key)
        self._controls[job["id"]] = _JobControl()
        self._logs[job["id"]] = deque(maxlen=250)
        self._wake_event.set()
        await self.broadcast({"type": "job_created", "job": job})
        return job

    async def pause_for_low_disk(self, exc: DiskSpaceGuardTriggered) -> None:
        """Apply a physical disk alert detected by File Drop to both lanes."""
        self.db.pause_queued_jobs_for_disk_guard(str(exc))
        for jid in self._active_tasks:
            ctrl = self._controls[jid]
            ctrl.paused = True
            ctrl.resume_event.clear()
        await self.broadcast({"type": "disk_guard_paused", "message": str(exc)})
        await send_discord_alert(self.settings.discord_webhook_url, f"**Disk Space Guard Alert!** {exc}")

    async def pause_job(self, job_id: int) -> dict[str, Any] | None:
        ctrl = self._controls.setdefault(job_id, _JobControl())
        ctrl.paused = True
        ctrl.resume_event.clear()
        job = self.db.update_job(job_id, status="paused", auto_resume=False)
        if job:
            job["lane"] = job_lane_for_site(job["site_key"])
            await self._append_log(job_id, "Job paused by user.")
            await self.broadcast({"type": "job_updated", "job": job})
        return job

    async def resume_job(self, job_id: int) -> dict[str, Any] | None:
        existing = self.db.get_job(job_id)
        if not existing:
            return None
        ctrl = self._controls.setdefault(job_id, _JobControl())
        ctrl.paused = False
        ctrl.cancelled = False
        ctrl.restarting = False
        ctrl.resume_count += 1
        ctrl.resume_event.set()
        in_flight = (
            not ctrl.exiting_for_disk
            and job_id in self._active_tasks
            and not self._active_tasks[job_id].done()
        )
        if existing["status"] in {"paused", "paused_for_restart"}:
            if in_flight:
                job = self.db.update_job(job_id, status="running", error_text="", clear_finished_at=True)
            else:
                job = self.db.update_job(job_id, status="queued", error_text="", clear_finished_at=True)
                self._wake_event.set()
        else:
            job = existing
        if job:
            job["lane"] = job_lane_for_site(job["site_key"])
            await self._append_log(job_id, "Job resumed.")
            await self.broadcast({"type": "job_updated", "job": job})
        return job

    async def cancel_job(self, job_id: int) -> dict[str, Any] | None:
        ctrl = self._controls.setdefault(job_id, _JobControl())
        ctrl.cancelled = True
        ctrl.paused = False
        ctrl.resume_event.set()
        ctrl.cancel_event.set()
        job = self.db.update_job(
            job_id, status="cancelled", auto_resume=False, finished_at=utc_now_iso()
        )
        if job:
            job["lane"] = job_lane_for_site(job["site_key"])
            await self._append_log(job_id, "Job cancelled by user.")
            await self.broadcast({"type": "job_updated", "job": job})
        active_task = self._active_tasks.get(job_id)
        if active_task is not None and not active_task.done():
            active_task.cancel()
        self._wake_event.set()
        return job

    async def retry_job(
        self,
        job_id: int,
        *,
        reset_checkpoint: bool = False,
    ) -> dict[str, Any] | None:
        """Re-queue a failed or cancelled job, keeping its checkpoint unless `reset_checkpoint=True`."""
        job = self.db.retry_job(job_id, reset_checkpoint=reset_checkpoint)
        if not job:
            return None
        old_task = self._active_tasks.get(job_id)
        if old_task is not None and old_task.done():
            self._reap_finished_tasks()
        self._controls[job_id] = _JobControl()
        self._logs.setdefault(job_id, deque(maxlen=250))
        note = (
            "Job re-queued for retry (checkpoint reset)."
            if reset_checkpoint
            else "Job re-queued for retry (resuming from saved checkpoint)."
        )
        await self._append_log(job_id, note)
        job["lane"] = job_lane_for_site(job["site_key"])
        job["logs"] = self.get_logs(job_id)[-60:]
        self._wake_event.set()
        await self.broadcast({"type": "job_updated", "job": job})
        return job

    async def _append_log(self, job_id: int, message: str) -> None:
        buf = self._logs.setdefault(job_id, deque(maxlen=250))
        buf.append(message)
        record("job_log", job_id=job_id, message=message)
        tracker = self._rate_trackers.get(int(job_id))
        if tracker is not None:
            tracker.touch_activity()
        await self.broadcast({"type": "job_log", "job_id": job_id, "line": message})

    def _reap_finished_tasks(self) -> None:
        for jid, task in list(self._active_tasks.items()):
            if task.done():
                self._active_tasks.pop(jid, None)
                lane = self._job_lanes.pop(jid, None)
                if lane and self._lane_jobs.get(lane) == jid:
                    self._lane_jobs[lane] = None

    async def _launch_job(self, job: dict[str, Any], lane: str) -> bool:
        job_id = int(job["id"])
        if job_id in self._active_tasks or self._lane_jobs[lane] is not None:
            return False

        started = self.db.update_job(
            job_id,
            status="running",
            expected_status="queued",
            started_at=utc_now_iso(),
            error_text="",
            progress={"stage": "starting", "lane": lane},
        )
        if not started:
            return False

        # Publish lane ownership only after both the claim and task creation succeed.
        coro = self._run_job_wrapper(job_id, lane)
        try:
            task = asyncio.create_task(coro, name=f"tg_job_{lane}_{job_id}")
        except BaseException:
            coro.close()
            self.db.update_job(
                job_id, status="queued", expected_status="running",
                progress={"stage": "queued", "lane": lane},
            )
            raise
        self._lane_jobs[lane] = job_id
        self._job_lanes[job_id] = lane
        self._active_tasks[job_id] = task
        task.add_done_callback(lambda _t: self._wake_event.set())
        self._controls.setdefault(job_id, _JobControl())
        self._logs.setdefault(job_id, deque(maxlen=250))
        self.get_or_create_rate_tracker(job_id).touch_activity(phase="starting")
        self.enrich_job_live(started)
        await self.broadcast({"type": "job_updated", "job": started})
        return True

    async def _dispatch_available_lanes(self) -> bool:
        async with self._dispatch_lock:
            self._reap_finished_tasks()
            if self._stopping or not self._running:
                return False
            launched = False
            if self.parallel_external_lane_enabled():
                if self._lane_jobs["telegram"] is None:
                    tg_job = self.db.get_next_queued_job_for_lane("telegram")
                    if tg_job:
                        launched = await self._launch_job(tg_job, "telegram")
                if self._lane_jobs["external"] is None:
                    ext_job = self.db.get_next_queued_job_for_lane("external")
                    if ext_job:
                        launched |= await self._launch_job(ext_job, "external")
            else:
                if self._lane_jobs["telegram"] is None and self._lane_jobs["external"] is None:
                    any_job = self.db.get_next_queued_job()
                    if any_job:
                        lane = job_lane_for_site(any_job["site_key"])
                        launched = await self._launch_job(any_job, lane)
            return launched

    async def _worker_loop(self) -> None:
        retry_delay = 0.25
        while self._running and not self._stopping:
            self._wake_event.clear()
            try:
                await self._dispatch_available_lanes()
            except Exception as exc:
                # A failed queue read/claim must not silently kill the dispatcher.
                logger.warning(
                    "Queue dispatch failed (%s), retrying in %.2fs", type(exc).__name__, retry_delay
                )
                await asyncio.sleep(retry_delay)
                retry_delay = min(retry_delay * 2, 5.0)
                continue
            retry_delay = 0.25
            try:
                await asyncio.wait_for(self._wake_event.wait(), timeout=1.0)
            except asyncio.TimeoutError:
                pass

    async def _run_job_wrapper(self, job_id: int, lane: str) -> None:
        try:
            await self._execute_job(job_id, lane)
        except asyncio.CancelledError:
            if self._stopping:
                raise
            # Isolated per-job cancellation completed cleanly.
        except Exception as exc:
            ctrl = self._controls.get(job_id)
            if self._restarting or (ctrl and ctrl.restarting):
                shutil.rmtree(self.settings.staging_dir / f"job_{job_id}", ignore_errors=True)
                shutil.rmtree(self.settings.archive_dir / f"job_{job_id}", ignore_errors=True)
                return
            tb_text = traceback.format_exc()
            err_msg = f"{type(exc).__name__}: {exc}"
            try:
                await self._append_log(job_id, f"[ERROR] {err_msg}\n{tb_text.strip()}")
            except Exception:
                pass
            try:
                if ctrl and ctrl.cancelled:
                    final_row = self.db.update_job(
                        job_id, status="cancelled", auto_resume=False, finished_at=utc_now_iso()
                    )
                else:
                    final_row = self.db.update_job(
                        job_id,
                        status="failed",
                        auto_resume=False,
                        error_text=err_msg,
                        progress={"stage": "failed", "lane": lane},
                        finished_at=utc_now_iso(),
                    )
                if final_row:
                    final_row["lane"] = lane
                    await self.broadcast({"type": "job_updated", "job": final_row})
            except Exception:
                pass
            shutil.rmtree(self.settings.staging_dir / f"job_{job_id}", ignore_errors=True)
            shutil.rmtree(self.settings.archive_dir / f"job_{job_id}", ignore_errors=True)
        finally:
            self._active_tasks.pop(job_id, None)
            if self._lane_jobs.get(lane) == job_id:
                self._lane_jobs[lane] = None
            self._job_lanes.pop(job_id, None)
            self._wake_event.set()

    async def _execute_job(self, job_id: int, lane: str) -> None:
        job = self.db.get_job(job_id)
        if not job or job["status"] in {"cancelled", "completed", "failed"}:
            return

        ctrl = self._controls.setdefault(job_id, _JobControl())
        ctrl.exiting_for_disk = False
        if ctrl.cancelled:
            self.db.update_job(job_id, status="cancelled", finished_at=utc_now_iso())
            return
        if ctrl.paused or job["status"] == "paused":
            return

        job_staging = self.settings.staging_dir / f"job_{job_id}"
        job_archive = self.settings.archive_dir / f"job_{job_id}"

        async def log_cb(msg: str) -> None:
            await self._append_log(job_id, msg)

        async def _safe_log(msg: str) -> None:
            try:
                await log_cb(msg)
            except Exception:
                pass

        async def emit_progress(prog: dict[str, Any]) -> None:
            current = self.db.get_job(job_id)
            merged = {**(current["progress"] if current else {}), **prog, "lane": lane}
            tracker = self.get_or_create_rate_tracker(job_id)
            mapped_phase = _map_stage_to_live_phase(str(prog.get("stage") or ""))
            wait_s = prog.get("wait_seconds")
            tracker.touch_activity(
                phase=mapped_phase,
                file_name=str(prog.get("volume_name") or ""),
                expected_wait_sec=float(wait_s) if wait_s is not None else None,
            )
            updated = self.db.update_job(job_id, progress=merged)
            if updated:
                self.enrich_job_live(updated)
            await self.broadcast(
                {"type": "job_progress", "job_id": job_id, "progress": merged, "job": updated}
            )

        async def update_metadata(updates: dict[str, Any]) -> None:
            updated = self.db.update_job_params(job_id, updates or {})
            if updated:
                updated["logs"] = self.get_logs(job_id)[-60:]
                self.enrich_job_live(updated)
                await self.broadcast({"type": "job_updated", "job": updated})

        disk_wait_logged = False

        async def check_control() -> None:
            nonlocal disk_wait_logged
            deadline = time.monotonic() + self._disk_wait_timeout_sec
            while True:
                if ctrl.cancelled:
                    raise JobCancelledError("Cancelled by user")
                if ctrl.restarting or self._restarting:
                    raise JobPausedError("Paused for server restart")
                if ctrl.paused:
                    await emit_progress({"stage": "paused", "lane": lane})
                    await ctrl.resume_event.wait()
                    if ctrl.cancelled:
                        raise JobCancelledError("Cancelled while paused")
                    if ctrl.restarting or self._restarting:
                        raise JobPausedError("Paused for server restart")
                try:
                    check_disk_guard_or_raise(self.settings)
                    if disk_wait_logged:
                        disk_wait_logged = False
                        await log_cb("[DiskGuard] Free disk space recovered; resuming External lane.")
                    return
                except DiskSpaceGuardTriggered:
                    if lane != "external" or not self.is_telegram_lane_active():
                        raise
                    if time.monotonic() >= deadline:
                        raise
                    if not disk_wait_logged:
                        disk_wait_logged = True
                        free_gb = get_free_disk_gb(self.settings.base_dir)
                        await log_cb(
                            f"[DiskGuard] Free space low ({free_gb:.2f} GB < {self.settings.disk_guard_min_free_gb:.1f} GB) "
                            "while Telegram lane is staging; waiting for wave flush..."
                        )
                        await emit_progress({"stage": "waiting_disk", "free_gb": round(free_gb, 2)})
                    try:
                        await asyncio.wait_for(ctrl.cancel_event.wait(), timeout=self._disk_wait_poll_sec)
                    except asyncio.TimeoutError:
                        pass

        try:
            # Pre-flight disk check (with clean External-lane backpressure wait if TG lane active)
            await check_control()
            free_gb = get_free_disk_gb(self.settings.base_dir)

            job_upd = self.db.update_job(
                job_id,
                status="running",
                error_text="",
                progress={"stage": "starting", "lane": lane, "free_gb": round(free_gb, 2)},
            )
            if job_upd:
                self.enrich_job_live(job_upd)
                await self.broadcast({"type": "job_updated", "job": job_upd})

            clean_dir(job_staging)
            clean_dir(job_archive)

            provider = self.registry.get_provider(job["site_key"])
            creds = self.db.get_site_credentials(job["site_key"])
            job_checkpoint = dict(job.get("checkpoint") or {})

            async def save_checkpoint(updates: dict[str, Any]) -> dict[str, Any]:
                updated = self.db.update_job_checkpoint(job_id, updates or {})
                job_checkpoint.clear()
                job_checkpoint.update(updated)
                return dict(updated)

            ctx = JobContext(
                job_id=job_id,
                settings=self.settings,
                db=self.db,
                tg_manager=self.tg_manager,
                staging_dir=job_staging,
                archive_dir=job_archive,
                destination=job["destination"],
                mode=job["job_type"],
                log=log_cb,
                emit_progress=emit_progress,
                check_control=check_control,
                ai_client=self.ai_client,
                upload_lock=self.telegram_upload_lock,
                get_control_state=lambda: {
                    "paused": ctrl.paused,
                    "cancelled": ctrl.cancelled,
                    "restarting": ctrl.restarting or self._restarting,
                    "resume_count": ctrl.resume_count,
                },
                update_metadata=update_metadata,
                checkpoint=job_checkpoint,
                save_checkpoint=save_checkpoint,
                report_transfer=lambda **kw: self.report_job_transfer(job_id, **kw),
            )

            if job["job_type"] == "ai":
                bundles = await self._run_ai_job(ctx, job["site_key"], job["params"], creds)
            else:
                bundles = await provider.run_job(ctx, job["params"], creds)
            if ctrl.paused or ctrl.cancelled or ctrl.restarting:
                await check_control()
            result_info: dict[str, Any] = {"stage": "completed", "lane": lane}

            if bundles:
                non_empty = [b for b in bundles if b.file_count > 0 or (b.staging_path / "mirrors.txt").exists()]
                if not non_empty:
                    await log_cb("No downloadable media files were found for this job.")
                elif job["destination"] == "telegram":
                    pack_res = await pack_upload_and_record(
                        job_id=ctx.job_id,
                        settings=self.settings,
                        db=self.db,
                        tg_manager=self.tg_manager,
                        staging_dir=job_staging,
                        archive_dir=job_archive,
                        bundles=non_empty,
                        log_cb=log_cb,
                        progress_cb=emit_progress,
                        check_control=check_control,
                        upload_lock=self.telegram_upload_lock,
                        activity_cb=ctx.report_transfer,
                    )
                    result_info.update(pack_res)
                    links = "\n".join(
                        f"- `{v['volume_name']}`: {v['web_link']}"
                        for v in pack_res.get("volumes", [])
                    )
                    await send_discord_alert(
                        self.settings.discord_webhook_url,
                        f"**Job #{job_id} ({job['site_key']}) Archived to Telegram!**\n"
                        f"Batch `#{pack_res.get('batch_num', 0):04d}`\n{links}",
                    )
                    hosted_sid = job["params"].get("hosted_short_id")
                    if hosted_sid:
                        first_link = (pack_res.get("volumes") or [{}])[0].get("web_link", "")
                        if job["params"].get("delete_local_after"):
                            delete_hosted_item_and_files(self.settings, self.db, hosted_sid)
                            await log_cb(f"Deleted local hosted copy {hosted_sid} after Telegram upload.")
                            await self.broadcast({"type": "hosted_media_updated", "short_id": hosted_sid, "deleted": True})
                        else:
                            self.db.update_hosted_media(
                                hosted_sid,
                                archived_batch_num=pack_res.get("batch_num"),
                                telegram_web_link=first_link,
                            )
                            await self.broadcast({"type": "hosted_media_updated", "short_id": hosted_sid})
                else:
                    thumb_notes: list[str] = []
                    saved = save_local_bundles(
                        settings=self.settings,
                        db=self.db,
                        bundles=non_empty,
                        log_notes=thumb_notes,
                    )
                    for note in thumb_notes:
                        await log_cb(note)
                    result_info["local_saved"] = saved
                    await log_cb(f"Saved {len(saved)} bundle(s) locally under local_downloads/.")
                    await send_discord_alert(
                        self.settings.discord_webhook_url,
                        f"**Job #{job_id} ({job['site_key']}) Saved Locally!**\n"
                        f"Saved {len(saved)} bundle(s) to `local_downloads/{job['site_key']}`.",
                    )

            finished = self.db.update_job(
                job_id,
                status="completed",
                auto_resume=False,
                progress=result_info,
                finished_at=utc_now_iso(),
            )
            if finished:
                # A retry can produce different groups or smaller batches.
                # Retire any remaining recovery data only after job completion.
                recovery = self.settings.archive_dir / "pending_uploads" / f"job_{job_id}"
                if recovery.is_dir():
                    shutil.rmtree(recovery, ignore_errors=True)
                if job["site_key"] == "upload" and job["job_type"] == "standard" and bundles and non_empty:
                    inbox = owned_upload_dir(self.settings, job["params"])
                    if inbox is not None:
                        try:
                            shutil.rmtree(inbox)
                        except OSError as exc:
                            await _safe_log(f"Completed upload inbox cleanup failed: {exc}")
                self.enrich_job_live(finished)
            await self.broadcast({"type": "job_updated", "job": finished})

        except DiskSpaceGuardTriggered as exc:
            # The triggering task unwinds. A resume during the webhook must queue
            # a new attempt, even though the old task has not exited yet.
            ctrl.exiting_for_disk = True
            below_minimum = exc.free_gb < exc.min_free_gb
            self.db.pause_queued_jobs_for_disk_guard(
                str(exc), job_id=None if below_minimum else job_id
            )
            if below_minimum:
                # Keep the sibling's in-flight work intact at its next control check.
                for sibling_id in self._active_tasks:
                    if sibling_id != job_id:
                        sibling = self._controls[sibling_id]
                        sibling.paused = True
                        sibling.resume_event.clear()
            await _safe_log(f"[DISK GUARD] {exc}")
            try:
                await send_discord_alert(
                    self.settings.discord_webhook_url,
                    f"**Disk Space Guard Alert!**\n{exc}\nJob #{job_id} paused.",
                )
            except Exception:
                pass
            paused = self.db.get_job(job_id)
            if paused:
                paused["lane"] = lane
            await self.broadcast({"type": "disk_guard_paused", "message": str(exc), "job": paused})
        except (JobPausedError, JobCancelledError, asyncio.CancelledError) as exc:
            shutil.rmtree(job_staging, ignore_errors=True)
            shutil.rmtree(job_archive, ignore_errors=True)
            if self._restarting or ctrl.restarting or self._stopping:
                # prepare_graceful_restart already marked the eligible rows
                # before cancelling tasks. A concurrent user cancellation stays final.
                if isinstance(exc, asyncio.CancelledError):
                    raise
                return

            cancelled = self.db.update_job(
                job_id, status="cancelled", auto_resume=False, finished_at=utc_now_iso()
            )
            recent_logs = self._logs.get(job_id)
            if not recent_logs or "cancelled" not in recent_logs[-1].lower():
                await _safe_log("Job cancelled by user.")
            try:
                await send_discord_alert(
                    self.settings.discord_webhook_url,
                    f"**Job #{job_id} ({job['site_key']}) Stopped Manually.**",
                )
            except BaseException:
                pass
            try:
                if cancelled:
                    cancelled["lane"] = lane
                await self.broadcast({"type": "job_updated", "job": cancelled})
            except Exception:
                pass
            if isinstance(exc, asyncio.CancelledError):
                raise
        except Exception as exc:
            shutil.rmtree(job_staging, ignore_errors=True)
            shutil.rmtree(job_archive, ignore_errors=True)
            if self._restarting or ctrl.restarting:
                return
            if ctrl.cancelled and not self._stopping:
                cancelled = self.db.update_job(
                    job_id, status="cancelled", auto_resume=False, finished_at=utc_now_iso()
                )
                try:
                    if cancelled:
                        cancelled["lane"] = lane
                    await self.broadcast({"type": "job_updated", "job": cancelled})
                except Exception:
                    pass
                return
            full_tb = traceback.format_exc()
            err_msg = f"{type(exc).__name__}: {exc}"
            failed = self.db.update_job(
                job_id,
                status="failed",
                auto_resume=False,
                error_text=err_msg,
                progress={"stage": "failed", "lane": lane},
                finished_at=utc_now_iso(),
            )
            await _safe_log(f"[ERROR] {err_msg}\n{full_tb.strip()}")
            try:
                if failed:
                    failed["lane"] = lane
                await self.broadcast({"type": "job_updated", "job": failed})
            except Exception:
                pass
            try:
                await send_discord_alert(
                    self.settings.discord_webhook_url,
                    f"**Job #{job_id} ({job['site_key']}) Failed!**\n`{err_msg}`\n```text\n{full_tb[-1000:]}\n```",
                )
            except Exception:
                pass
        finally:
            shutil.rmtree(job_staging, ignore_errors=True)
            shutil.rmtree(job_archive, ignore_errors=True)
            self._rate_trackers.pop(job_id, None)
            self._file_inspector.clear_job(job_id)
            self._extra_temp_dirs.pop(job_id, None)

    async def _run_ai_job(
        self,
        ctx: JobContext,
        site_key: str,
        params: dict[str, Any],
        creds: dict[str, Any] | None,
    ) -> list[StagedBundle]:
        """Execute either pre-selected AI Importer URLs or per-tab AI Scrape Mode."""
        direct_urls = [str(u).strip() for u in (params.get("direct_media_urls") or []) if str(u).strip()]
        if direct_urls:
            creator_tag = str(params.get("creator_name") or "").strip()
            if creator_tag and not creator_tag.startswith("#"):
                creator_tag = f"#{creator_tag}"
            tags = str(params.get("all_tags") or "").strip()
            title = str(params.get("set_title") or params.get("caption") or "ai_import").strip()
            source_url = str(params.get("source_url") or "")
            referer = str(params.get("referer") or source_url or "")
            user_agent = str(params.get("user_agent") or "")
            folder_name = sanitize_folder_name(
                f"{datetime.now(timezone.utc).strftime('%Y-%m-%d')}_{creator_tag.lstrip('#') or 'ai'}_{title}"
            )
            bundle_dir = reserve_bundle_dir(ctx.staging_dir, folder_name)
            folder_name = bundle_dir.name
            await ctx.log(f"[AI Importer] Downloading {len(direct_urls)} selected item(s)...")
            saved = await download_ai_scraped_media(
                settings=ctx.settings,
                urls=direct_urls,
                dest_dir=bundle_dir,
                creds=creds,
                log_cb=ctx.log,
                check_control=ctx.check_control,
                referer=referer,
                user_agent=user_agent,
            )
            bundle = StagedBundle(
                folder_name=folder_name,
                staging_path=bundle_dir,
                source_site=site_key,
                source_url=source_url,
                post_date=datetime.now(timezone.utc).strftime("%Y-%m-%d %H:%M:%S"),
                file_count=saved,
                caption=title,
                creator_name=creator_tag,
                all_tags=tags or creator_tag,
                set_group_key=f"ai:{site_key}:{folder_name}",
            )
            ensure_bundle_info_txt(bundle)
            return [bundle]

        target_urls = parse_lines(params.get("urls") or params.get("targets"))
        if not target_urls:
            raise ValueError("AI Scrape Mode requires at least one URL.")

        prompt = str(params.get("ai_prompt") or "").strip()
        fetch_strategy = str(params.get("fetch_strategy") or "auto")
        force_ai = bool(params.get("force_ai", False))
        crawl_mode = str(params.get("crawl_mode") or "pagination")
        max_steps = int(params.get("max_steps") or 5)
        engine = AIScraperEngine(self.settings, self.db, ai_client=self.ai_client)
        bundles: list[StagedBundle] = []

        for url in target_urls:
            await ctx.check_control()
            await ctx.log(f"[AI Scrape] Analyzing {url} ({site_key}, mode={crawl_mode}, max_steps={max_steps})...")
            res = await engine.analyze_url(
                url,
                prompt=prompt,
                site_key=site_key,
                fetch_strategy=fetch_strategy,
                force_ai=force_ai,
                crawl_mode=crawl_mode,
                max_steps=max_steps,
                progress_cb=lambda line: ctx.log(f"[AI Trace] {line}"),
            )
            media_urls = [m.url for m in res.media_items]
            await ctx.log(
                f"[AI Scrape] Found {len(media_urls)} media item(s) "
                f"(recipe={res.used_recipe}, fetch={res.fetch_method}, fallback={res.fallback_mode}, pages={res.pages_visited})."
            )
            if not media_urls:
                continue

            creator_tag = res.creator_name or str(params.get("creator_override") or "").strip()
            if creator_tag and not creator_tag.startswith("#"):
                creator_tag = f"#{creator_tag}"
            title = res.set_title or res.domain
            folder_name = sanitize_folder_name(
                f"{datetime.now(timezone.utc).strftime('%Y-%m-%d')}_{creator_tag.lstrip('#') or site_key}_{title}"
            )
            bundle_dir = reserve_bundle_dir(ctx.staging_dir, folder_name)
            folder_name = bundle_dir.name
            saved = await download_ai_scraped_media(
                settings=ctx.settings,
                urls=media_urls,
                dest_dir=bundle_dir,
                creds=creds,
                log_cb=ctx.log,
                check_control=ctx.check_control,
                referer=res.referer or res.url,
                user_agent=res.user_agent,
            )
            bundle = StagedBundle(
                folder_name=folder_name,
                staging_path=bundle_dir,
                source_site=site_key,
                source_url=url,
                post_date=datetime.now(timezone.utc).strftime("%Y-%m-%d %H:%M:%S"),
                file_count=saved,
                caption=title,
                creator_name=creator_tag,
                all_tags=" ".join(res.tags) or f"{creator_tag} #{site_key}".strip(),
                set_group_key=f"ai:{site_key}:{folder_name}",
            )
            ensure_bundle_info_txt(bundle)
            bundles.append(bundle)

        return bundles
