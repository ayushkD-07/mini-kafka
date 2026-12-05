"""CLI entrypoint to run a standalone mini-Kafka broker node with uvicorn."""

from __future__ import annotations

import argparse
from contextlib import asynccontextmanager

import uvicorn

from minikafka.api import create_app
from minikafka.broker import Broker
from minikafka.replication import ReplicationWorker


def build_broker_app(
    broker_id: str,
    data_dir: str,
    poll_interval_s: float = 0.05,
):
    broker = Broker(broker_id=broker_id, data_dir=data_dir)
    worker = ReplicationWorker(broker, poll_interval_s=poll_interval_s)
    app = create_app(broker)

    @asynccontextmanager
    async def lifespan(_app):
        worker.start()
        try:
            yield
        finally:
            worker.stop()
            broker.close()

    app.router.lifespan_context = lifespan
    return app


def main() -> None:
    parser = argparse.ArgumentParser(description="Run a Mini-Kafka Broker server")
    parser.add_argument("--broker-id", default="broker-1")
    parser.add_argument("--host", default="127.0.0.1")
    parser.add_argument("--port", type=int, default=8001)
    parser.add_argument("--data-dir", default="data/broker-1")
    args = parser.parse_args()

    app = build_broker_app(broker_id=args.broker_id, data_dir=args.data_dir)
    uvicorn.run(app, host=args.host, port=args.port, log_level="warning")


if __name__ == "__main__":
    main()
