"""
FiniexDataCollector - Package Service
Serve the package API, pack by the schedule (schedule.py: the weekly rule and the
special runs), and keep the folders in order - in one process.

The process lowers its own priority at start. It shares a four-core box with the
collector, and packing a week is seconds of Deflate and SHA-256 over hundreds of
megabytes: whatever the collector needs in those seconds, it gets first. Packing
and housekeeping run in worker threads, so the API keeps answering.

Every few minutes the housekeeping settles the folders (lifecycle.py), takes the
verdict, and warns by Telegram to the operator, at most once a day per reason;
FiniexTestingIDE's park check reads the verdict on `/v1/packages/health`. The ping
to the outside check is not withheld for it: that check is for an outage of the
service or the machine (`liveness()`). The service only ever SENDS to Telegram; the
collector polls the same bot for commands, and a second poller would take its updates.

Location: python/packages/package_service.py
"""

import asyncio
from datetime import datetime, timedelta, timezone
from pathlib import Path
from typing import Any, Callable, Dict, List, Optional

import psutil
import uvicorn

from python.alerts.base import Alert, AlertLevel
from python.alerts.heartbeat import Heartbeat
from python.alerts.telegram_bot import TelegramAlertProvider
from python.packages import lifecycle
from python.packages.ledger import Ledger
from python.packages.package_api import create_package_api
from python.packages.package_store import PackageStore, PackLock, PackLockHeld
from python.packages.package_tokens import load_package_tokens
from python.packages.packer import pack_source
from python.packages.schedule import ALL, Schedule, in_quiet_minutes
from python.types.collector_stats import CollectorStats
from python.utils.config_loader import PackagesConfig, TelegramConfig
from python.utils.logging_setup import describe_exception, get_logger

HOUSEKEEPING_SECONDS = 600
ALERT_REPEAT = timedelta(days=1)

# How often the schedule loop looks again. A special run planned while the loop
# sleeps starts within this much of its time.
SCHEDULE_TICK_SECONDS = 30


def lower_priority() -> str:
    """
    Make this process yield to everything at normal priority.

    Returns:
        What was set, for the log
    """
    process = psutil.Process()
    try:
        if hasattr(psutil, "BELOW_NORMAL_PRIORITY_CLASS"):
            process.nice(psutil.BELOW_NORMAL_PRIORITY_CLASS)
            return "below normal"
        process.nice(10)
        return "nice 10"
    except (psutil.AccessDenied, OSError) as e:
        return f"unchanged ({describe_exception(e)})"


def pack_all(
    config: PackagesConfig,
    store: PackageStore,
    packer: Dict[str, Any],
    log: Callable[[str], None],
    only: Optional[str] = None,
    cutoff: Optional[datetime] = None
) -> List[Dict[str, Any]]:
    """
    One run over every configured source, one after the other. Each package's
    originals go to stage A as soon as it is committed.

    Args:
        config: The packages block
        store: The package store
        packer: Version and commit, copied into each manifest
        log: Where progress lines go
        only: Restrict to one source
        cutoff: Override the default cutoff (today's 00:00 UTC)

    Returns:
        Each source's run record
    """
    results = []
    for name, source in config.sources.items():
        if only and name != only:
            continue
        results.append(pack_source(
            name, source, store, config.min_free_percent,
            cutoff=cutoff, packer=packer, log=log,
            originals_root=Path(config.originals_dir)))
    return results


def alert_text(reason: str, verdict: Dict[str, Any], config: PackagesConfig,
               space: Dict[str, Any], runs: Dict[str, Any]) -> str:
    """What the operator reads on the phone for one reason."""
    if reason == "disk_low":
        return (f"The disk has {space['disk']['free_percent']} % free, below "
                f"{config.min_free_percent:.0f} %. Purge confirmed originals: "
                f"POST /v1/packages/purge, or `python -m python.packages purge --apply`.")
    if reason == "receipt_overdue":
        return (f"Not confirmed by the consumer for more than {config.receipt_overdue_days} "
                f"days: {', '.join(verdict.get('overdue', []))}.")
    if reason == "disposable_large":
        return (f"Confirmed originals take {space['disposable']['bytes'] / 1e9:.1f} GB "
                f"(warning at {config.disposable_warn_gb:.0f} GB). Time to purge.")
    wanted = "failed" if reason == "last_run_failed" else "refused"
    which = [f"{name}: {run.get('reason', '')}" for name, run in runs.items()
             if run.get("result") == wanted and name in config.sources]
    return f"The last packing run {wanted}. " + " | ".join(which)


def run_report(results: List[Dict[str, Any]], space: Dict[str, Any],
               title: str = "weekly run") -> Alert:
    """
    A run, in one message: what each collector's run came to, and the room left.

    INFO when every collector packed or had nothing new; WARNING when one was
    refused or failed - the reason is in the message, and the health warning
    follows on its own.
    """
    lines = []
    for result in results:
        name, outcome = result.get("source"), result.get("result")
        if outcome == "packed":
            held = result.get("held_for_next", 0)
            not_staged = len(result.get("not_staged") or [])
            lines.append(
                f"{result['package_id']}: {result.get('member_count')} files, "
                f"{result.get('zip_size_bytes', 0) / 1e6:.1f} MB zip, "
                f"{result.get('staged', 0)} originals to awaiting"
                + (f", {not_staged} NOT moved" if not_staged else "")
                + (f", {held} held for next week" if held else ""))
        elif outcome == "nothing_new":
            lines.append(f"{name}: nothing new")
        else:
            lines.append(f"{name}: {outcome} - {result.get('reason', '')}")
    disk = space["disk"]
    lines.append(f"originals awaiting {space['awaiting']['bytes'] / 1e9:.2f} GB, "
                 f"disposable {space['disposable']['bytes'] / 1e9:.2f} GB; "
                 f"disk {disk['free_percent']} % free")
    trouble = any(r.get("result") not in ("packed", "nothing_new")
                  for r in results)
    return Alert(level=AlertLevel.WARNING if trouble else AlertLevel.INFO,
                 title=f"Tick packages: {title}", message="\n".join(lines),
                 timestamp=datetime.now(timezone.utc), source="FiniexPackages")


class PackageService:
    """The API, the schedule and the housekeeping."""

    def __init__(self, config: PackagesConfig, packer: Dict[str, Any],
                 telegram: Optional[TelegramConfig] = None):
        """
        Args:
            config: The packages block
            packer: Version and commit of this program
            telegram: The bot to warn through; sending only, never polling
        """
        self._config = config
        self._packer = packer
        self._store = PackageStore(Path(config.output_dir))
        self._ledger = Ledger(self._store.root)
        self._logger = get_logger("FiniexPackages")
        self._started_at = datetime.now(timezone.utc)
        self._plan = Schedule(self._store.root, config)
        self._weekly_at: Optional[datetime] = self._plan.next_weekly(
            self._started_at)
        self._running = False
        self._stats = CollectorStats()
        self._warned: Dict[str, datetime] = {}
        self._telegram: Optional[TelegramAlertProvider] = None
        if telegram and telegram.enabled and telegram.bot_token and telegram.chat_id:
            self._telegram = TelegramAlertProvider(
                bot_token=telegram.bot_token, chat_id=telegram.chat_id, enabled=True,
                send_on_error=True, send_on_rotation=False, send_weekly_report=False)

    def status(self) -> Dict[str, Any]:
        """The service's own state, for the API."""
        special = self._plan.next_special_at()
        return {
            "started_at": self._started_at.isoformat(timespec="seconds"),
            "next_run": self._weekly_at.isoformat() if self._weekly_at else None,
            "next_run_set_aside": bool(self._weekly_at and self._plan.weekly_skipped(self._weekly_at)),
            "next_special": special.isoformat() if special else None,
            "packing": self._running,
            "packer": self._packer,
            "heartbeat": {"enabled": bool(self._config.heartbeat_url),
                          "sent": self._stats.heartbeat.sent,
                          "withheld": self._stats.heartbeat.withheld,
                          "failed": self._stats.heartbeat.failed},
        }

    def health(self) -> Dict[str, Any]:
        """The verdict the route and the alerts go by."""
        return lifecycle.health(self._config, self._store)

    def liveness(self) -> Dict[str, Any]:
        """
        What the outside check goes by: that the service runs, not that it is healthy.

        healthchecks.io is for an outage of the machine or the service (operator,
        2026-11-30). Every reason `/v1/packages/health` can name - a disk filling,
        originals waiting for a purge, a receipt overdue, a run refused or failed -
        is housekeeping: it reaches the operator by Telegram, once a day per reason,
        and FiniexTestingIDE's park check reads the route itself. Withheld for such a
        reason, the check went DOWN on 2026-11-30 over confirmed originals waiting
        for a purge. A beat that goes out at all proves the process and its loop run.
        """
        return {"status": "ok", "reasons": []}

    def heartbeat(self) -> Optional[Heartbeat]:
        """The outside check's heartbeat, or None when no address is configured."""
        if not self._config.heartbeat_url:
            return None
        return Heartbeat(url=self._config.heartbeat_url,
                         interval_seconds=self._config.heartbeat_interval_seconds,
                         health_provider=self.liveness, stats=self._stats)

    # ----------------------------------------------------------- schedule

    @property
    def plan(self) -> Schedule:
        """The schedule the service runs by."""
        return self._plan

    def _book(self, event: str, **fields: Any) -> None:
        try:
            self._ledger.append(event, **fields)
        except OSError as e:
            self._logger.error(
                f"[LEDGER] could not book {event}: {describe_exception(e)}")

    async def _schedule(self) -> None:
        """
        Look at the schedule every tick and run what is due. In ticks rather than one
        long sleep: a special run planned meanwhile is found, and a sleep across a
        clock correction or a suspended VM cannot wake at the wrong time.
        """
        self._logger.info(
            f"[PACKAGE] next weekly run {self._weekly_at.isoformat()}")
        while True:
            await self.step(datetime.now(timezone.utc))
            await asyncio.sleep(SCHEDULE_TICK_SECONDS)

    async def step(self, now: datetime) -> List[str]:
        """
        One look at the schedule: the special runs that are due, then the weekly
        run if its time has come - unless it is set aside.

        Returns:
            What ran, for the log and the tests
        """
        # The packer refuses in the quiet minutes, and a special run refused there
        # would be finished with nothing in it. A run that is due - one missed while
        # the service was down, met at a start at 23:58 - waits for 00:16 instead.
        if in_quiet_minutes(now):
            return []
        ran: List[str] = []
        for special in self._plan.due(now):
            only = None if special["collector"] == ALL else special["collector"]
            cutoff = datetime.fromisoformat(special["cutoff"])
            results = await self.run_once(only=only, cutoff=cutoff)
            self._plan.finish(special["id"], results)
            self._book("special_ran", special_id=special["id"], collector=special["collector"],
                       cutoff=special["cutoff"],
                       results={r.get("source"): r.get("result") for r in results})
            await self.report(results, title=f"special run to {special['cutoff'][:10]}")
            ran.append(f"special {special['id']}")
        if self._weekly_at is not None and now >= self._weekly_at:
            at, self._weekly_at = self._weekly_at, self._plan.next_weekly(now)
            if self._plan.weekly_skipped(at):
                self._book("weekly_set_aside", run_at=at.isoformat())
                self._logger.info(
                    f"[PACKAGE] weekly run {at.isoformat()} set aside")
                ran.append("weekly set aside")
            else:
                results = await self.run_once()
                await self.report(results)
                ran.append("weekly")
            self._logger.info(
                f"[PACKAGE] next weekly run {self._weekly_at.isoformat()}")
        if ran:
            await self.housekeeping()
        return ran

    async def report(self, results: List[Dict[str, Any]], title: str = "weekly run") -> bool:
        """
        A run's summary to the operator's phone - every run, not only when something
        went wrong, so that silence is never the only sign of a run.

        Returns:
            True when it was sent
        """
        if self._telegram is None:
            return False
        if results:
            alert = run_report(results, lifecycle.storage(
                self._config), title=title)
        else:
            alert = Alert(level=AlertLevel.WARNING, title=f"Tick packages: {title}",
                          message="The run produced no result at all - see the service's log.",
                          timestamp=datetime.now(timezone.utc), source="FiniexPackages")
        try:
            return await self._telegram.send_alert(alert)
        except Exception as e:
            self._logger.warning(
                f"[PACKAGE] could not report the run: {describe_exception(e)}")
            return False

    async def run_once(self, only: Optional[str] = None,
                       cutoff: Optional[datetime] = None) -> List[Dict[str, Any]]:
        """
        One packing run, off the event loop.

        Args:
            only: One collector; default every one
            cutoff: The cutoff; default today's 00:00 UTC
        """
        self._running = True
        try:
            return await asyncio.to_thread(
                pack_all, self._config, self._store, self._packer, self._logger.info,
                only, cutoff)
        except Exception as e:
            self._logger.error(
                f"[PACKAGE] run failed: {describe_exception(e)}")
            return []
        finally:
            self._running = False

    # ----------------------------------------------------------- housekeeping

    def _seed_ledger(self) -> None:
        """
        Give every package already committed its `packed` line - those built before
        the ledger existed, and any whose line a failed write lost.

        Per collector, under that collector's packing lock: a run committing a
        package while the seed looks would otherwise be booked twice. A collector
        whose lock is held is left to its run, which seeds itself.
        """
        for name in self._config.sources:
            try:
                with PackLock(self._store.folder(name)):
                    late = self._ledger.seed(self._store.manifests(name))
                if late:
                    self._logger.info(
                        f"[LEDGER] entered late: {', '.join(late)}")
            except PackLockHeld:
                continue
            except OSError as e:
                self._logger.error(
                    f"[LEDGER] {name}: could not seed: {describe_exception(e)}")

    def settle_one(self, collector: str) -> None:
        """After a receipt: move that collector's confirmed package on now."""
        source = self._config.sources.get(collector)
        if source is None:
            return
        try:
            lifecycle.settle_source(collector, source, self._store,
                                    Path(self._config.originals_dir), self._ledger,
                                    self._logger.info)
        except Exception as e:
            self._logger.error(
                f"[LIFECYCLE] {collector}: {describe_exception(e)}")

    async def housekeeping(self) -> None:
        """Settle the folders, take the verdict, warn."""
        try:
            await asyncio.to_thread(lifecycle.settle, self._config, self._store,
                                    self._ledger, self._logger.info)
        except Exception as e:
            self._logger.error(
                f"[LIFECYCLE] settle failed: {describe_exception(e)}")
        verdict = self.health()
        if verdict["reasons"]:
            self._logger.warning(
                f"[HEALTH] degraded: {', '.join(verdict['reasons'])}")
        await self._warn(verdict)

    async def _warn(self, verdict: Dict[str, Any]) -> None:
        """Telegram, once a day per reason that holds."""
        if self._telegram is None:
            return
        now = datetime.now(timezone.utc)
        space = lifecycle.storage(self._config)
        runs = self._store.last_runs()
        for reason in verdict["reasons"]:
            last = self._warned.get(reason)
            if last is not None and now - last < ALERT_REPEAT:
                continue
            alert = Alert(level=AlertLevel.WARNING, title=f"Tick packages: {reason}",
                          message=alert_text(
                              reason, verdict, self._config, space, runs),
                          timestamp=now, source="FiniexPackages")
            try:
                if await self._telegram.send_alert(alert):
                    self._warned[reason] = now
            except Exception as e:
                self._logger.warning(
                    f"[HEALTH] could not warn: {describe_exception(e)}")
        for reason in list(self._warned):
            if reason not in verdict["reasons"]:
                del self._warned[reason]

    async def _housekeeping_loop(self) -> None:
        """Housekeeping at start and every few minutes after."""
        while True:
            await self.housekeeping()
            await asyncio.sleep(HOUSEKEEPING_SECONDS)

    # ----------------------------------------------------------- serve

    async def serve(self) -> None:
        """Run the API, the schedule, the housekeeping and the heartbeat until stopped."""
        self._logger.info(f"[PACKAGE] priority {lower_priority()}")
        registry = load_package_tokens(self._config.tokens)
        if registry.is_empty():
            self._logger.warning(
                "[PACKAGE] no tokens configured - every gated route refuses")
        self._seed_ledger()
        app = create_package_api(self._store, registry, self.status, self._ledger,
                                 self._config, on_receipt=self.settle_one,
                                 version=self._packer.get("version", ""),
                                 schedule=self._plan)
        server = uvicorn.Server(uvicorn.Config(
            app, host=self._config.host, port=self._config.port,
            log_level="warning", access_log=False))
        tasks = [asyncio.create_task(self._schedule()),
                 asyncio.create_task(self._housekeeping_loop())]
        heartbeat = self.heartbeat()
        if heartbeat is not None:
            tasks.append(asyncio.create_task(heartbeat.run()))
        try:
            await server.serve()
        finally:
            for task in tasks:
                task.cancel()
