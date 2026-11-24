"""Single-flight CSV generation with per-request fan-out.

Downloads of the same manifest version and package number share one
generation pass.  The producer writes the CSV to a temporary spool file and
every subscriber reads that file from the beginning at its own pace.  As a
result:

* the first request is served while the CSV is still being produced;
* no whole-package copy is ever kept in memory (only fixed-size read chunks);
* a slow or disconnected client never blocks the producer or other clients;
* a generation failure aborts streams that already started, while requests
  that have not received any CSV bytes yet get a regular error response;
* once the last request finishes or disconnects, the spool file is removed
  and the next download starts a fresh generation.
"""

from __future__ import annotations

import asyncio
import os
import tempfile
import threading
from pathlib import Path
from typing import AsyncIterator, Callable, Dict, Iterator, Optional, Tuple

import anyio

READ_CHUNK_BYTES = 64 * 1024
POLL_INTERVAL_SECONDS = 0.005

JobKey = Tuple[str, int]


class DownloadFailed(Exception):
    """A shared generation cannot serve this request any CSV bytes."""


class StreamAborted(Exception):
    """Generation failed after the CSV had started; abort the transfer."""


def prune_stale_spools(root: Path) -> None:
    """Remove per-process scratch directories left behind by dead servers.

    Only directories named ``supply-downloads-<pid>`` created by
    :class:`DownloadManager` are considered, and only when that PID is gone.
    """
    try:
        entries = list(root.iterdir())
    except OSError:
        return
    for entry in entries:
        name = entry.name
        if not name.startswith("supply-downloads-"):
            continue
        raw_pid = name[len("supply-downloads-") :]
        if not raw_pid.isdigit() or entry.is_symlink() or not entry.is_dir():
            continue
        pid = int(raw_pid)
        if pid == os.getpid():
            continue
        try:
            os.kill(pid, 0)
        except ProcessLookupError:
            pass
        except OSError:
            continue
        else:
            continue  # process still alive
        for child in entry.iterdir():
            try:
                child.unlink()
            except OSError:
                pass
        try:
            entry.rmdir()
        except OSError:
            pass


def default_spool_root() -> Path:
    return Path(tempfile.gettempdir())


def spool_root() -> Path:
    """Root for temporary per-package CSV files.

    ``SUPPLY_SPOOL_DIR`` overrides the default.  The directory is scratch
    space only: a file is removed as soon as its last reader is gone.
    """
    configured = os.environ.get("SUPPLY_SPOOL_DIR")
    if configured:
        return Path(configured)
    return default_spool_root()


class Subscription:
    """One request's cursor over a shared generation.

    Every subscription starts at byte zero, so each request receives the
    complete CSV even when it joined after generation had already begun.
    """

    def __init__(self, job: "DownloadJob") -> None:
        self._job = job
        self._cursor = 0
        self._closed = False
        self._handle = None

    async def wait_started(self) -> None:
        """Wait until the CSV begins, or fail before any byte is sent.

        Blocking here (rather than returning a streaming response right away)
        lets the HTTP status still be an error when generation fails before
        the first CSV byte exists.
        """
        job = self._job
        while True:
            with job._cond:
                if job._error is not None:
                    raise job._error
                if job._cancelled:
                    raise DownloadFailed("shared CSV generation was cancelled")
                if job._produced > 0 or job._finished:
                    return
            await anyio.sleep(POLL_INTERVAL_SECONDS)

    def poll(self) -> Tuple[Optional[bytes], bool]:
        """Return ``(chunk, done)`` without waiting.

        ``chunk`` is the next slice of the spool file, or ``None`` when no new
        bytes are available yet.  ``done`` marks the end of the CSV.  A
        generation error is raised once all bytes produced before the failure
        have been delivered, so an in-flight download is truncated.
        """
        job = self._job
        with job._cond:
            if self._closed:
                return None, True
            if self._cursor < job._produced:
                if job._cancelled:
                    # The generation was torn down (server shutdown) while
                    # this request was still reading: abort, don't pass a
                    # partial body off as complete.
                    raise StreamAborted("shared CSV generation was cancelled")
                available = job._produced - self._cursor
            elif job._error is not None:
                raise job._error
            elif job._cancelled:
                raise StreamAborted("shared CSV generation was cancelled")
            else:
                return None, job._finished

        if self._handle is None:
            try:
                self._handle = open(job.path, "rb", buffering=0)
            except OSError as exc:
                raise StreamAborted(
                    "shared CSV spool is no longer available"
                ) from exc
        try:
            data = self._handle.read(min(READ_CHUNK_BYTES, available))
        except OSError as exc:
            raise StreamAborted("shared CSV spool became unreadable") from exc
        self._cursor += len(data)
        return data, False

    async def iter_chunks(self) -> AsyncIterator[bytes]:
        """Yield the complete CSV, following the producer at the reader's pace."""
        try:
            while True:
                try:
                    data, done = self.poll()
                except BaseException as exc:
                    # Headers are already on the wire; abort the transfer
                    # rather than completing it with a partial body.
                    if isinstance(exc, (GeneratorExit, asyncio.CancelledError)):
                        raise
                    raise StreamAborted(
                        "shared CSV generation failed during streaming"
                    ) from exc
                if data:
                    yield data
                    continue
                if done:
                    return
                await anyio.sleep(POLL_INTERVAL_SECONDS)
        finally:
            self.close()

    def close(self) -> None:
        """Unregister this request; the last one removes the spool file."""
        handle, self._handle = self._handle, None
        if handle is not None:
            handle.close()
        self._job._manager.release(self)


class DownloadJob:
    """One in-flight generation shared by every overlapping subscriber."""

    def __init__(
        self,
        key: JobKey,
        spool_dir: Path,
        factory: Callable[[], Iterator[str]],
        manager: "DownloadManager",
    ) -> None:
        self.key = key
        self._factory = factory
        self._manager = manager
        self._cond = threading.Condition()
        self._produced = 0
        self._finished = False
        self._error: Optional[BaseException] = None
        self._cancelled = False
        self._readers = 0
        self._cleanup_done = False
        self._started = False

        spool_dir.mkdir(parents=True, exist_ok=True)
        fd, name = tempfile.mkstemp(
            prefix="package-", suffix=".csv", dir=str(spool_dir)
        )
        os.close(fd)
        self.path = Path(name)
        version, package_no = key
        self._thread = threading.Thread(
            target=self._produce,
            name=f"supply-csv-{version}-p{package_no}",
            daemon=True,
        )

    def start(self) -> None:
        self._started = True
        self._thread.start()

    def join(self, timeout: float) -> None:
        with self._cond:
            if not self._started or self._finished or self._error is not None:
                return
        self._thread.join(timeout)

    def _produce(self) -> None:
        """Generate once, appending to the spool and waking all readers."""
        generator = None
        aborted = False
        try:
            generator = self._factory()
            with open(self.path, "wb") as handle:
                while True:
                    with self._cond:
                        if self._cancelled:
                            aborted = True
                            break
                    try:
                        chunk = next(generator)  # type: ignore[arg-type]
                    except StopIteration:
                        break
                    data = (
                        chunk.encode("utf-8")
                        if isinstance(chunk, str)
                        else bytes(chunk)
                    )
                    if not data:
                        continue
                    handle.write(data)
                    handle.flush()
                    with self._cond:
                        self._produced += len(data)
                        self._cond.notify_all()
        except BaseException as exc:  # generation errors must reach readers
            with self._cond:
                self._error = exc
                self._finished = True
                self._cond.notify_all()
        else:
            with self._cond:
                if not aborted:
                    self._finished = True
                self._cond.notify_all()
        finally:
            if generator is not None:
                try:
                    generator.close()
                except BaseException:
                    pass
            with self._cond:
                complete = self._finished
            if not complete:
                # No reader is left to consume the rest: drop the spool now
                # rather than waiting for the producer to notice the stop
                # flag at its next chunk.
                self._cleanup()

    def _cleanup(self) -> None:
        with self._cond:
            if self._cleanup_done:
                return
            self._cleanup_done = True
        try:
            self.path.unlink()
        except FileNotFoundError:
            pass
        except OSError:
            pass


class DownloadManager:
    """Process-wide registry of shared package generations."""

    def __init__(self, spool_dir: Path | None = None) -> None:
        if spool_dir is not None:
            self.spool_dir = Path(spool_dir)
        else:
            # A per-process subdirectory keeps concurrent worker processes
            # from touching each other's spool files, and lets a restarted
            # server recognize (and remove) scratch files of dead processes.
            root = spool_root()
            prune_stale_spools(root)
            self.spool_dir = root / f"supply-downloads-{os.getpid()}"
        self._lock = threading.Lock()
        self._jobs: Dict[JobKey, DownloadJob] = {}
        self._closed = False

    def acquire(
        self,
        version: str,
        package_no: int,
        factory: Callable[[], Iterator[str]],
    ) -> Subscription:
        """Join the running generation for ``(version, package_no)`` or start it."""
        key = (version, package_no)
        with self._lock:
            if self._closed:
                raise DownloadFailed("download manager is shutting down")

            job = self._jobs.get(key)
            if job is not None:
                with job._cond:
                    if job._error is not None:
                        # Joining a failed generation reports the failure
                        # instead of starting a duplicate attempt; the job is
                        # dropped once its last reader leaves.
                        raise job._error
                    if not job._cancelled:
                        job._readers += 1
                        return Subscription(job)
                # A cancelled job is normally already gone from the map.
                self._jobs.pop(key, None)
                job._cleanup()

            job = DownloadJob(key, self.spool_dir, factory, self)
            self._jobs[key] = job
            job._readers = 1
            job.start()
            return Subscription(job)

    def release(self, subscription: Subscription) -> None:
        job = subscription._job
        with self._lock:
            with job._cond:
                if subscription._closed:
                    return
                subscription._closed = True
                job._readers -= 1
                if job._readers:
                    return
                if self._jobs.get(job.key) is job:
                    del self._jobs[job.key]
                job._cancelled = True
                job._cond.notify_all()
            # This was the last request: remove the intermediate file right
            # away.  A producer that is still running notices the cancellation
            # at its next chunk and stops; its own cleanup is a no-op then.
            job._cleanup()

    def shutdown(self) -> None:
        """Cancel every generation and remove all spool files."""
        with self._lock:
            if self._closed:
                return
            self._closed = True
            jobs = list(self._jobs.values())
            self._jobs.clear()
            for job in jobs:
                with job._cond:
                    job._cancelled = True
                    job._cond.notify_all()
            for job in jobs:
                job._cleanup()
        for job in jobs:
            job.join(timeout=1.0)

    def active_keys(self) -> Tuple[JobKey, ...]:
        """Keys with an in-flight generation (used by tests and ops checks)."""
        with self._lock:
            return tuple(self._jobs)
