"""End-to-end 3-broker local cluster demo: replication, acks=all, and leader failover."""

from __future__ import annotations

import subprocess
import sys
import tempfile
import time
from pathlib import Path

import httpx

ROOT = Path(__file__).resolve().parent.parent


def wait_healthy(url: str, timeout_s: float = 10.0) -> None:
    deadline = time.monotonic() + timeout_s
    while time.monotonic() < deadline:
        try:
            r = httpx.get(f"{url}/health", timeout=0.5)
            if r.status_code == 200:
                return
        except httpx.HTTPError:
            pass
        time.sleep(0.1)
    raise RuntimeError(f"Broker at {url} did not become healthy in {timeout_s}s")


def main() -> None:
    python_exe = sys.executable
    with tempfile.TemporaryDirectory() as tmp:
        procs: list[subprocess.Popen] = []
        ports = {"broker-1": 8101, "broker-2": 8102, "broker-3": 8103}
        urls = {bid: f"http://127.0.0.1:{p}" for bid, p in ports.items()}

        try:
            for bid, port in ports.items():
                p = subprocess.Popen(
                    [
                        python_exe,
                        "-m",
                        "minikafka.server",
                        "--broker-id",
                        bid,
                        "--port",
                        str(port),
                        "--data-dir",
                        str(Path(tmp) / bid),
                    ],
                    cwd=str(ROOT),
                    stdout=subprocess.DEVNULL,
                    stderr=subprocess.DEVNULL,
                )
                procs.append(p)

            for bid, url in urls.items():
                wait_healthy(url)
                print(f"[UP] {bid} running at {url}")

            # 1. Create topic "orders" with broker-1 as Leader, broker-2 & broker-3 as Followers
            httpx.post(
                f"{urls['broker-1']}/topics",
                json={
                    "topic": "orders",
                    "num_partitions": 1,
                    "role": "leader",
                    "expected_followers": ["broker-2", "broker-3"],
                    "min_insync_replicas": 2,
                },
                timeout=2.0,
            ).raise_for_status()

            for fid in ("broker-2", "broker-3"):
                httpx.post(
                    f"{urls[fid]}/topics",
                    json={
                        "topic": "orders",
                        "num_partitions": 1,
                        "role": "follower",
                        "leader_url": urls["broker-1"],
                    },
                    timeout=2.0,
                ).raise_for_status()

            # 2. Produce 3 records with acks=all (blocks until replicated to ISR)
            for i in range(3):
                r = httpx.post(
                    f"{urls['broker-1']}/topics/orders/partitions/0/produce",
                    json={"key": f"user-{i}", "value": f"order-{i}", "acks": "all"},
                    timeout=5.0,
                )
                r.raise_for_status()
                print(f"[PRODUCED acks=all] offset={r.json()['offset']}")

            # 3. Consume from Leader
            c = httpx.get(
                f"{urls['broker-1']}/topics/orders/partitions/0/consume?offset=0",
                timeout=2.0,
            ).json()
            print(f"[CONSUMED from leader] hw={c['high_watermark']} values={[x['value'] for x in c['records']]}")

            # 4. Simulate Leader crash (kill broker-1)
            procs[0].terminate()
            procs[0].wait(timeout=3.0)
            print("[CRASH] broker-1 terminated!")

            # 5. Promote broker-2 to Leader and continue producing
            promo = httpx.post(
                f"{urls['broker-2']}/internal/promote/orders/0",
                json={"expected_followers": []},
                timeout=2.0,
            ).json()
            print(f"[FAILOVER] broker-2 promoted (epoch={promo['partitions'][0]['leader_epoch']})")

            r_new = httpx.post(
                f"{urls['broker-2']}/topics/orders/partitions/0/produce",
                json={"key": "user-3", "value": "order-after-failover", "acks": "1"},
                timeout=2.0,
            )
            r_new.raise_for_status()

            c_after = httpx.get(
                f"{urls['broker-2']}/topics/orders/partitions/0/consume?offset=0",
                timeout=2.0,
            ).json()
            print(f"[VERIFIED] broker-2 records={[x['value'] for x in c_after['records']]}")
        finally:
            for p in procs:
                if p.poll() is None:
                    p.terminate()
                    p.wait(timeout=3.0)


if __name__ == "__main__":
    main()
