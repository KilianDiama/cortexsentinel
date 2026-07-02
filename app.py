from __future__ import annotations
import asyncio
import logging
import aiosqlite
from dataclasses import dataclass, field
from datetime import datetime, timezone
from typing import Any, Dict, List, Callable, Awaitable, Optional

try:
    import orjson
    def json_serialize(data: Any) -> bytes: return orjson.dumps(data)
except ImportError:
    import json
    def json_serialize(data: Any) -> bytes: return json.dumps(data).encode('utf-8')

logging.basicConfig(level=logging.INFO)
logger = logging.getLogger("CortexSentinel")

@dataclass(slots=True)
class EventPayload:
    event_id: str
    source: str
    timestamp: str = field(default_factory=lambda: datetime.now(timezone.utc).isoformat())
    data: Dict[str, Any] = field(default_factory=dict)
    
    def data_to_bytes(self) -> bytes:
        return json_serialize(self.data)

class CortexSentinel:
    def __init__(self, db_path: str = "cortex_sentinel.db", batch_size: int = 100, 
                 max_queue_size: int = 10000, max_concurrent_callbacks: int = 20):
        self.db_path = db_path
        self.batch_size = batch_size
        self._queue: asyncio.Queue[EventPayload] = asyncio.Queue(maxsize=max_queue_size)
        self._callbacks: List[Callable[[EventPayload], Awaitable[None]]] = []
        self._running = False
        self._worker_task: Optional[asyncio.Task] = None
        self._db: Optional[aiosqlite.Connection] = None
        self._semaphore = asyncio.Semaphore(max_concurrent_callbacks)

    async def __aenter__(self) -> CortexSentinel:
        await self.start()
        return self

    async def __aexit__(self, exc_type: Any, exc_val: Any, exc_tb: Any) -> None:
        await self.stop()

    def register_callback(self, cb: Callable[[EventPayload], Awaitable[None]]) -> None:
        self._callbacks.append(cb)

    async def _initialize_db(self) -> None:
        self._db = await aiosqlite.connect(self.db_path)
        # Performance tuning for SQLite
        await self._db.execute("PRAGMA journal_mode=WAL;")
        await self._db.execute("PRAGMA synchronous=NORMAL;")
        await self._db.execute("""
            CREATE TABLE IF NOT EXISTS events (
                id TEXT PRIMARY KEY, source TEXT, timestamp TEXT, data BLOB
            );
        """)
        await self._db.commit()

    async def _worker(self) -> None:
        logger.info("CortexSentinel Engine Online.")
        try:
            while self._running or not self._queue.empty():
                try:
                    # Wait for at least one item
                    batch = [await asyncio.wait_for(self._queue.get(), timeout=0.5)]
                    
                    # Drain remaining available
                    while len(batch) < self.batch_size:
                        try:
                            batch.append(self._queue.get_nowait())
                        except asyncio.QueueEmpty:
                            break
                    
                    # Execute tasks
                    if await self._persist_batch(batch):
                        if self._callbacks:
                            await asyncio.gather(
                                *[self._run_callback(cb, evt) for evt in batch for cb in self._callbacks],
                                return_exceptions=True
                            )
                    
                    for _ in batch:
                        self._queue.task_done()
                except asyncio.TimeoutError:
                    continue
        finally:
            logger.info("CortexSentinel Engine Offline.")

    async def _persist_batch(self, batch: List[EventPayload]) -> bool:
        if not self._db: return False
        try:
            await self._db.executemany(
                "INSERT OR IGNORE INTO events VALUES (?, ?, ?, ?)", 
                [(e.event_id, e.source, e.timestamp, e.data_to_bytes()) for e in batch]
            )
            await self._db.commit()
            return True
        except Exception as e:
            logger.error(f"Persistence Failure: {e}")
            return False

    async def _run_callback(self, cb: Callable[[EventPayload], Awaitable[None]], evt: EventPayload) -> None:
        async with self._semaphore:
            try:
                await asyncio.wait_for(cb(evt), timeout=5.0)
            except Exception as e:
                logger.error(f"Callback failure [{evt.event_id}]: {e}")

    async def start(self) -> None:
        if not self._running:
            await self._initialize_db()
            self._running = True
            self._worker_task = asyncio.create_task(self._worker())

    async def stop(self) -> None:
        self._running = False
        if self._worker_task:
            await self._worker_task
        if self._db:
            await self._db.close()
        logger.info("CortexSentinel Shutdown Complete.")

    async def emit(self, event: EventPayload) -> None:
        if not self._running: raise RuntimeError("Engine not started")
        try:
            self._queue.put_nowait(event)
        except asyncio.QueueFull:
            logger.error(f"Backpressure active. Dropping: {event.event_id}")
