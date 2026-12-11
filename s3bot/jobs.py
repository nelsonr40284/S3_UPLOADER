"""Cola de trabajos y bucle de asyncio en segundo plano.

``deltabot_cli`` entrega los eventos en el hilo principal, donde no hay bucle de
asyncio propio. Las descargas/subidas (aiohttp, yt-dlp) son asíncronas y pueden
tardar minutos, así que se ejecutan en un hilo con su propio event loop. Llamar
al RPC de deltachat2 desde otro hilo es seguro: el transporte tiene un hilo
escritor y correlaciona las respuestas por id.
"""

from __future__ import annotations

import asyncio
import threading
import uuid
from collections import deque
from concurrent.futures import Future
from typing import Awaitable, Callable

from .config import MAX_CONCURRENT_JOBS, log


class Runner:
    """Hilo con un event loop dedicado para el trabajo pesado."""

    def __init__(self) -> None:
        self._loop = asyncio.new_event_loop()
        self._thread = threading.Thread(target=self._main, name="s3uploader-loop", daemon=True)
        self._ready = threading.Event()

    def _main(self) -> None:
        asyncio.set_event_loop(self._loop)
        self._ready.set()
        self._loop.run_forever()

    def start(self) -> None:
        if not self._thread.is_alive():
            self._thread.start()
            self._ready.wait(5)

    @property
    def loop(self) -> asyncio.AbstractEventLoop:
        return self._loop

    def submit(self, coro: Awaitable) -> Future:
        """Programa una corrutina en el loop de trabajo (thread-safe).

        Arranca el hilo si aún no estaba en marcha, para que también funcione en
        tests o si se llama antes del hook ``on_start``.
        """
        if not self._thread.is_alive():
            self.start()
        return asyncio.run_coroutine_threadsafe(coro, self._loop)  # type: ignore[arg-type]

    def stop(self) -> None:
        try:
            self._loop.call_soon_threadsafe(self._loop.stop)
        except RuntimeError:
            pass


class Job:
    """Un trabajo: una URL, un enlace de YouTube o un archivo adjunto."""

    def __init__(self, user: str, kind: str, label: str, run: Callable[["Job"], Awaitable[None]]):
        self.id = uuid.uuid4().hex[:10]
        self.user = user
        self.kind = kind
        self.label = label
        self.run = run
        self.cancel_event = asyncio.Event()
        self.cancelled = False
        self.task: asyncio.Task | None = None
        # Datos que rellena el handler y usa el pipeline
        self.data: dict = {}


class JobQueue:
    """Cola FIFO por usuario con límite global de trabajos simultáneos."""

    def __init__(self, limit: int = MAX_CONCURRENT_JOBS) -> None:
        self._limit = max(1, limit)
        self._sem: asyncio.Semaphore | None = None
        self._queues: dict[str, deque[Job]] = {}
        self._workers: dict[str, asyncio.Task] = {}
        self._running: dict[str, Job] = {}

    def _semaphore(self) -> asyncio.Semaphore:
        if self._sem is None:
            self._sem = asyncio.Semaphore(self._limit)
        return self._sem

    # -- API ---------------------------------------------------------------

    async def enqueue(self, job: Job) -> int:
        """Encola el trabajo. Devuelve cuántos hay por delante del usuario."""
        queue = self._queues.setdefault(job.user, deque())
        ahead = len(queue) + (1 if job.user in self._running else 0)
        queue.append(job)
        worker = self._workers.get(job.user)
        if worker is None or worker.done():
            self._workers[job.user] = asyncio.create_task(self._worker(job.user))
        log.info("cola: %s (%s) encolado para %s, %d por delante",
                 job.id, job.kind, job.user, ahead)
        return ahead

    def pending(self, user: str) -> int:
        """Trabajos en curso o en cola de un usuario."""
        return len(self._queues.get(user, ())) + (1 if user in self._running else 0)

    async def cancel_user(self, user: str) -> str:
        """Cancela lo que tenga el usuario. Devuelve 'active'|'queued'|'none'."""
        queue = self._queues.get(user)
        queued = 0
        if queue:
            while queue:
                job = queue.popleft()
                job.cancelled = True
                queued += 1
        running = self._running.get(user)
        if running is not None:
            running.cancelled = True
            running.cancel_event.set()
            if running.task is not None and not running.task.done():
                running.task.cancel()
            return "active"
        return "queued" if queued else "none"

    async def shutdown(self) -> None:
        for user in list(self._queues):
            await self.cancel_user(user)

    # -- interno -----------------------------------------------------------

    async def _worker(self, user: str) -> None:
        queue = self._queues.get(user)
        while queue:
            job = queue.popleft()
            if job.cancelled:
                continue
            async with self._semaphore():
                if job.cancelled:
                    continue
                self._running[user] = job
                job.task = asyncio.current_task()
                try:
                    await job.run(job)
                except asyncio.CancelledError:
                    log.info("trabajo %s cancelado (%s)", job.id, job.kind)
                    if not job.cancel_event.is_set():
                        raise
                except Exception:  # noqa: BLE001 - un trabajo no debe tumbar la cola
                    log.exception("trabajo %s falló (%s)", job.id, job.kind)
                finally:
                    self._running.pop(user, None)
                    job.task = None
        self._queues.pop(user, None)
        self._workers.pop(user, None)
