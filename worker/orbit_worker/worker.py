from __future__ import annotations

import threading
import time
from concurrent.futures import ThreadPoolExecutor
from dataclasses import dataclass

import grpc

from orbit_worker.config import WorkerConfig
from orbit_worker.runtime import DockerExecutor, TaskResult
from orbit_worker.stubs import orbit_pb2, orbit_pb2_grpc


@dataclass
class ActiveAttempt:
    attempt_id: str
    job_id: str


class OrbitWorker:
    def __init__(self, config: WorkerConfig) -> None:
        self.config = config
        self.channel = grpc.insecure_channel(config.scheduler_addr)
        self.stub = orbit_pb2_grpc.WorkerServiceStub(self.channel)
        self.executor = DockerExecutor()
        self.thread_pool = ThreadPoolExecutor(max_workers=config.capacity)
        self.worker_id = ""
        self.active_attempts: dict[str, ActiveAttempt] = {}
        self.active_lock = threading.Lock()
        self.stop_event = threading.Event()

    def _register_with_retry(self) -> orbit_pb2.RegisterWorkerResponse:
        # On first boot the scheduler may not be reachable yet (e.g. Postgres is
        # still initializing), so retry with capped exponential backoff instead
        # of crashing the process. A rejected API key is fatal and not retried.
        delay = 0.5
        attempt = 0
        while not self.stop_event.is_set():
            attempt += 1
            try:
                return self.stub.RegisterWorker(
                    orbit_pb2.RegisterWorkerRequest(
                        hostname=self.config.hostname,
                        capacity=self.config.capacity,
                        api_key=self.config.api_key,
                    )
                )
            except grpc.RpcError as exc:
                if exc.code() == grpc.StatusCode.UNAUTHENTICATED:
                    raise
                print(
                    f"[orbit-worker] registration attempt {attempt} failed "
                    f"({exc.code().name}); retrying in {delay:.1f}s",
                    flush=True,
                )
                self.stop_event.wait(delay)
                delay = min(delay * 2, 10.0)
        raise RuntimeError("worker stopped before registration succeeded")

    def run(self) -> None:
        registration = self._register_with_retry()
        self.worker_id = registration.worker.id
        heartbeat_interval = registration.heartbeat_interval_seconds or int(self.config.heartbeat_interval)
        lease_poll_ms = registration.lease_poll_interval_millis or self.config.lease_poll_interval_ms

        heartbeat_thread = threading.Thread(
            target=self._heartbeat_loop,
            args=(heartbeat_interval,),
            daemon=True,
        )
        heartbeat_thread.start()

        try:
            while not self.stop_event.is_set():
                if self._running_tasks() >= self.config.capacity:
                    time.sleep(0.25)
                    continue
                response = self.stub.LeaseTask(orbit_pb2.LeaseTaskRequest(worker_id=self.worker_id))
                if not response.HasField("lease"):
                    time.sleep(lease_poll_ms / 1000)
                    continue
                self.thread_pool.submit(self._run_lease, response.lease)
        finally:
            self.stop_event.set()
            try:
                self.stub.UnregisterWorker(orbit_pb2.UnregisterWorkerRequest(worker_id=self.worker_id))
            except grpc.RpcError:
                pass
            self.thread_pool.shutdown(wait=False, cancel_futures=True)

    def _heartbeat_loop(self, interval_seconds: int) -> None:
        while not self.stop_event.is_set():
            with self.active_lock:
                attempt_ids = list(self.active_attempts.keys())
                running = len(attempt_ids)
            try:
                response = self.stub.Heartbeat(
                    orbit_pb2.HeartbeatRequest(
                        worker_id=self.worker_id,
                        running_tasks=running,
                        active_attempt_ids=attempt_ids,
                    )
                )
                for attempt_id in response.cancel_attempt_ids:
                    self._cancel_attempt(attempt_id)
            except grpc.RpcError:
                pass
            self.stop_event.wait(interval_seconds)

    def _run_lease(self, lease) -> None:
        with self.active_lock:
            self.active_attempts[lease.attempt_id] = ActiveAttempt(
                attempt_id=lease.attempt_id,
                job_id=lease.job_id,
            )
        try:
            try:
                container = self.executor.start(lease)
            except Exception as exc:  # noqa: BLE001
                self._report_result(lease, "failed", 1, str(exc))
                return

            # Enforce the job timeout by stopping the container, which also ends the
            # live log stream below.
            timer = None
            timeout = lease.spec.timeout_seconds
            if timeout and timeout > 0:
                timer = threading.Timer(timeout, self.executor.stop_container, args=(container,))
                timer.start()
            try:
                # Blocks, streaming log chunks to the scheduler as the container
                # produces them, until the container stops.
                self.stub.StreamLogs(self._log_chunks(lease.attempt_id, container))
            except grpc.RpcError:
                pass
            finally:
                if timer is not None:
                    timer.cancel()

            result = self.executor.finish(lease, container)
            self._report_result(lease, result.terminal_state, result.exit_code, result.error_message)
        finally:
            with self.active_lock:
                self.active_attempts.pop(lease.attempt_id, None)

    def _log_chunks(self, attempt_id: str, container):
        for seq, data in enumerate(self.executor.follow_logs(container)):
            if data:
                yield orbit_pb2.LogChunk(attempt_id=attempt_id, data=data, seq=seq)

    def _report_result(self, lease, terminal_state: str, exit_code: int, error_message: str = "") -> None:
        try:
            self.stub.ReportResult(
                orbit_pb2.ReportResultRequest(
                    worker_id=self.worker_id,
                    attempt_id=lease.attempt_id,
                    job_id=lease.job_id,
                    terminal_state=terminal_state,
                    exit_code=exit_code,
                    error_message=error_message,
                    log_ref="",
                )
            )
        except grpc.RpcError:
            pass

    def _cancel_attempt(self, attempt_id: str) -> None:
        with self.active_lock:
            active = self.active_attempts.get(attempt_id)
        if active is None:
            return
        self.executor.stop_attempt(active.attempt_id)
        try:
            self.stub.ReportResult(
                orbit_pb2.ReportResultRequest(
                    worker_id=self.worker_id,
                    attempt_id=attempt_id,
                    job_id=active.job_id,
                    terminal_state="cancelled",
                    exit_code=137,
                    error_message="cancelled by scheduler",
                    log_ref="",
                )
            )
        except grpc.RpcError:
            pass

    def _running_tasks(self) -> int:
        with self.active_lock:
            return len(self.active_attempts)
