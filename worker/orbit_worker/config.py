from __future__ import annotations

import os
from dataclasses import dataclass


@dataclass(frozen=True)
class WorkerConfig:
    scheduler_addr: str
    api_key: str
    hostname: str
    capacity: int
    heartbeat_interval: float
    lease_poll_interval_ms: int


def load_config() -> WorkerConfig:
    return WorkerConfig(
        scheduler_addr=os.getenv("ORBIT_SCHEDULER_ADDR", "localhost:9090"),
        api_key=os.getenv("ORBIT_API_KEY", "orbit-dev-key"),
        hostname=os.getenv("ORBIT_WORKER_HOSTNAME", "orbit-worker-local"),
        capacity=int(os.getenv("ORBIT_WORKER_CAPACITY", "1")),
        heartbeat_interval=float(os.getenv("ORBIT_HEARTBEAT_INTERVAL", "5")),
        lease_poll_interval_ms=int(os.getenv("ORBIT_LEASE_POLL_INTERVAL_MS", "1500")),
    )
