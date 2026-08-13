from __future__ import annotations

import tempfile
from dataclasses import dataclass
from datetime import datetime, timezone

import docker


@dataclass
class TaskResult:
    terminal_state: str
    exit_code: int
    error_message: str
    log_ref: str


class DockerExecutor:
    def __init__(self) -> None:
        self.client = docker.from_env()
        self._containers: dict[str, str] = {}

    def run_task(self, lease) -> TaskResult:
        spec = lease.spec
        container = None
        started_at = datetime.now(timezone.utc).strftime("%Y%m%dT%H%M%SZ")
        try:
            self.client.images.pull(spec.image)
            run_kwargs: dict = {
                "detach": True,
                "environment": dict(spec.env),
                "network_disabled": False,
                "auto_remove": False,
            }
            hints = spec.resource_hints
            if hints.memory_mb > 0:
                run_kwargs["mem_limit"] = f"{hints.memory_mb}m"
            if hints.cpu > 0:
                run_kwargs["nano_cpus"] = int(hints.cpu * 1_000_000_000)
            container = self.client.containers.run(
                spec.image,
                list(spec.command),
                **run_kwargs,
            )
            self._containers[lease.attempt_id] = container.id
            result = container.wait(timeout=spec.timeout_seconds or None)
            logs = container.logs(stdout=True, stderr=True).decode("utf-8", errors="replace")
            log_ref = self._persist_logs(lease.attempt_id, started_at, logs)
            exit_code = int(result.get("StatusCode", 1))
            if exit_code == 0:
                return TaskResult("completed", exit_code, "", log_ref)
            return TaskResult("failed", exit_code, f"container exited with status {exit_code}", log_ref)
        except Exception as exc:  # noqa: BLE001
            return TaskResult("failed", 1, str(exc), "")
        finally:
            self._containers.pop(lease.attempt_id, None)
            if container is not None:
                try:
                    container.remove(force=True)
                except Exception:  # noqa: BLE001
                    pass

    def stop_attempt(self, attempt_id: str) -> None:
        container_id = self._containers.get(attempt_id)
        if not container_id:
            return
        try:
            container = self.client.containers.get(container_id)
            container.stop(timeout=5)
            container.remove(force=True)
        except Exception:  # noqa: BLE001
            pass

    def _persist_logs(self, attempt_id: str, started_at: str, logs: str) -> str:
        path = tempfile.gettempdir() + f"/orbit-{attempt_id}-{started_at}.log"
        with open(path, "w", encoding="utf-8") as handle:
            handle.write(logs)
        return path
