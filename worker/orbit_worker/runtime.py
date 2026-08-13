from __future__ import annotations

from dataclasses import dataclass
from typing import Iterator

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

    def start(self, lease):
        """Pull the image and start the task container detached."""
        spec = lease.spec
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
        container = self.client.containers.run(spec.image, list(spec.command), **run_kwargs)
        self._containers[lease.attempt_id] = container.id
        return container

    def follow_logs(self, container) -> Iterator[str]:
        """Yield decoded log chunks live until the container stops."""
        try:
            for chunk in container.logs(stream=True, follow=True, stdout=True, stderr=True):
                yield chunk.decode("utf-8", errors="replace")
        except Exception:  # noqa: BLE001
            return

    def finish(self, lease, container) -> TaskResult:
        """Wait for the (now stopped) container, capture its exit code, and clean up."""
        try:
            result = container.wait(timeout=lease.spec.timeout_seconds or None)
            exit_code = int(result.get("StatusCode", 1))
            if exit_code == 0:
                return TaskResult("completed", exit_code, "", "")
            return TaskResult("failed", exit_code, f"container exited with status {exit_code}", "")
        except Exception as exc:  # noqa: BLE001
            return TaskResult("failed", 1, str(exc), "")
        finally:
            self._containers.pop(lease.attempt_id, None)
            try:
                container.remove(force=True)
            except Exception:  # noqa: BLE001
                pass

    def stop_container(self, container) -> None:
        """Stop a running container (used to enforce a job's timeout)."""
        try:
            container.stop(timeout=5)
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
