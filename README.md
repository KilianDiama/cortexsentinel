CortexSentinel — Asynchronous Event Ingestion & Persistence Engine
CortexSentinel is a lightweight, high‑performance asynchronous event ingestion engine designed for modern Python systems. It provides a robust pipeline for capturing events, batching them efficiently, persisting them durably, and triggering concurrent callbacks without blocking your application.

It is ideal for telemetry, monitoring, workflow orchestration, event‑sourcing, ML pipelines, and any system that needs a reliable event backbone.

✨ Key Features
Asynchronous event ingestion using an internal asyncio.Queue

Batch persistence to SQLite with WAL mode for high write throughput

Backpressure protection (events are dropped when the queue is full)

Concurrent callbacks with configurable semaphore limits

Non‑blocking design — your application never waits on I/O or callbacks

Automatic lifecycle management (async with CortexSentinel)

Pluggable architecture — register any async callback you want

🚀 Why CortexSentinel?
Modern systems generate large volumes of structured events: logs, telemetry, decisions, agent signals, workflow triggers, user actions, ML reasoning traces, etc.
CortexSentinel acts as a mini event‑engine, giving you:

A durable event log (SQLite)

A scalable async dispatcher

A safe callback execution environment

A controlled ingestion pipeline with backpressure

A foundation for event‑driven architecture

It is intentionally minimal, predictable, and easy to integrate into any Python project.

📦 Installation
bash
pip install aiosqlite orjson
🧩 Usage Example
python
import asyncio
from cortex_sentinel import CortexSentinel, EventPayload

async def on_event(evt: EventPayload):
    print(f"Callback received event: {evt.event_id}")

async def main():
    async with CortexSentinel(batch_size=50) as sentinel:
        sentinel.register_callback(on_event)

        await sentinel.emit(EventPayload(
            event_id="evt_001",
            source="system",
            data={"value": 42}
        ))

        await asyncio.sleep(1)  # allow worker to process

asyncio.run(main())
📚 How It Works
1. Event Ingestion
You emit events using:

python
await sentinel.emit(EventPayload(...))
Events are pushed into an internal queue with a configurable maximum size.
If the queue is full, backpressure activates and the event is dropped safely.

2. Batch Processing
A background worker continuously drains the queue:

waits for at least one event

collects up to batch_size events

persists them in a single SQLite batch write

triggers callbacks concurrently

This design maximizes throughput and minimizes I/O overhead.

3. Persistence Layer
Events are stored in SQLite using:

WAL mode

synchronous NORMAL

BLOB storage for payloads

This provides durability and excellent write performance for lightweight event logs.

4. Callback Execution
Each event triggers all registered callbacks.
Callbacks run concurrently but are limited by a semaphore to avoid overload.

If a callback hangs or fails, it is isolated and logged without affecting the engine.

⚙️ Configuration Options
Parameter	Description
db_path	Path to SQLite database file
batch_size	Max number of events per batch write
max_queue_size	Maximum number of events buffered
max_concurrent_callbacks	Semaphore limit for callback concurrency


🛡️ Backpressure & Safety
If the queue reaches max_queue_size, new events are dropped and logged.
This prevents memory explosion and keeps the system stable under load.

Callbacks are wrapped in asyncio.wait_for with a timeout to avoid blocking the engine.

🔌 Extending CortexSentinel
You can plug in any async callback:

send events to Kafka / Redis

trigger workflows

update dashboards

feed ML pipelines

store events in external systems

run anomaly detection

notify monitoring systems

CortexSentinel becomes the central nervous system of your application.

📈 Ideal Use Cases
Event‑driven architectures

Telemetry & monitoring pipelines

ML agent reasoning trace capture

Workflow orchestration

Audit logging

Lightweight event‑sourcing

Real‑time dashboards

Distributed system hooks

🧪 Testing
You can test the engine using pytest and asyncio:

python
@pytest.mark.asyncio
async def test_emit():
    async with CortexSentinel() as sentinel:
        await sentinel.emit(EventPayload(event_id="test", source="unit"))
📄 License
MIT License — free for commercial and open‑source use.
