"""Execute memory-intensive Gold Impact stages in an isolated internal worker."""

import json
import logging
import os
import subprocess
import sys
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from multiprocessing import get_context
from threading import Lock, Timer
from time import sleep

import httpx

_LOG = logging.getLogger(__name__)
_OPERATIONS = {"compute", "commit", "publish"}
_LIMIT = 64 * 1024
_TIMEOUT = 3600
_BUSY = Lock()


def run_remote(operation, payload):
    url = os.getenv("FLASHFLOOD_IMPACT_WORKER_URL", "http://gold-impact-worker:8091")
    with httpx.Client(timeout=httpx.Timeout(_TIMEOUT + 10, connect=10), trust_env=False) as client:
        for delay in (2, 4, 8, *([15] * 11), 0):
            response = client.post(f"{url.rstrip('/')}/{operation}", json=payload)
            if response.status_code != 503 or not delay:
                break
            try:
                busy = response.json() == {"error": "worker_busy"}
            except ValueError:
                break
            if not busy:
                break
            _LOG.warning("Impact worker busy, retry %s in %ss", operation, delay)
            sleep(delay)
    if response.is_error:
        raise RuntimeError(f"Gold Impact worker {operation}: {response.status_code} {response.text}")
    return response.json()


def _execute(operation, payload, *, routing_cache=None):
    import pyarrow as pa

    os.environ.setdefault("PYICEBERG_MAX_WORKERS", "2")
    pa.set_cpu_count(2)
    pa.set_io_thread_count(2)
    from flashflood_data.pipelines.gold_impact.runtime import impact_runtime

    with impact_runtime() as runtime:
        if operation == "compute":
            runtime.routing_cache = routing_cache
            return runtime.compute(payload["plan"])
        if operation == "commit":
            return runtime.commit(payload["result"], orchestrator_run_id=payload["run_id"])
        return runtime.publish(payload["result"])


def _compute_loop(channel):
    from flashflood_data.pipelines.gold_impact.accessibility import RoutingCache

    logging.basicConfig(level=logging.INFO)
    logging.getLogger("httpx").setLevel(logging.WARNING)
    cache = RoutingCache()
    with channel:
        while True:
            try:
                payload = channel.recv_bytes()
            except EOFError:
                return
            result = _execute("compute", json.loads(payload), routing_cache=cache)
            channel.send_bytes(json.dumps(result, allow_nan=False).encode())


class _ComputeProcess:
    """Serialize requests and retire idle or failed processes to bound memory."""

    def __init__(self):
        self.lock = Lock()
        self.process = self.timer = None
        self.requests = 0

    def _close(self):
        if self.process is not None:
            self.channel.close()
            self.process.join(timeout=1)
            if self.process.is_alive():
                self.process.kill()
                self.process.join()
            self.process.close()
            self.process = None

    def _expire(self, request):
        with self.lock:
            if self.requests == request:
                self._close()

    def run(self, payload):
        with self.lock:
            if self.timer:
                self.timer.cancel()
            self.requests += 1
            if self.process is None or not self.process.is_alive():
                self._close()
                context = get_context("spawn")
                self.channel, child = context.Pipe()
                self.process = context.Process(target=_compute_loop, args=(child,), daemon=True)
                self.process.start()
                child.close()
            try:
                self.channel.send_bytes(payload)
                if not self.channel.poll(_TIMEOUT):
                    raise subprocess.TimeoutExpired("compute", _TIMEOUT)
                data = self.channel.recv_bytes()
            except BaseException:
                self._close()
                raise
            self.timer = Timer(240, self._expire, args=(self.requests,))
            self.timer.daemon = True
            self.timer.start()
            return data


_COMPUTE = _ComputeProcess()


class _Handler(BaseHTTPRequestHandler):
    def _respond(self, status, payload):
        self.send_response(status)
        self.send_header("Content-Type", "application/json")
        self.send_header("Content-Length", str(len(payload)))
        self.end_headers()
        try:
            self.wfile.write(payload)
        except (BrokenPipeError, ConnectionResetError):
            _LOG.warning("Gold Impact request disconnected before receiving its result")

    def do_GET(self):
        if self.path == "/health":
            self._respond(200, b'{"status":"ok"}')
        else:
            self._respond(404, b'{"error":"not_found"}')

    def do_POST(self):
        operation = self.path.removeprefix("/")
        if operation not in _OPERATIONS:
            self._respond(404, b'{"error":"not_found"}')
            return
        try:
            size = int(self.headers.get("Content-Length", "0"))
        except ValueError:
            size = 0
        if not 0 < size <= _LIMIT:
            self._respond(400, b'{"error":"invalid_payload_size"}')
            return
        if not _BUSY.acquire(blocking=False):
            self._respond(503, b'{"error":"worker_busy"}')
            return
        try:
            if operation == "compute":
                self._respond(200, _COMPUTE.run(self.rfile.read(size)))
                return
            result = subprocess.run(
                [sys.executable, "-m", "flashflood_data.pipelines.gold_impact.worker", operation],
                input=self.rfile.read(size), stdout=subprocess.PIPE, timeout=_TIMEOUT, check=False,
            )
            if result.returncode:
                self._respond(500, json.dumps({"error": "stage_failed",
                    "process_exit_code": result.returncode}).encode())
            else:
                self._respond(200, result.stdout)
        except (EOFError, OSError):
            _LOG.exception("Impact stage exited unexpectedly")
            self._respond(500, b'{"error":"stage_failed"}')
        except subprocess.TimeoutExpired:
            self._respond(504, b'{"error":"stage_timeout"}')
        finally:
            _BUSY.release()


def main():
    if len(sys.argv) == 2 and sys.argv[1] in _OPERATIONS:
        logging.basicConfig(level=logging.INFO, format="%(levelname)s %(name)s %(message)s")
        logging.getLogger("httpx").setLevel(logging.WARNING)
        print(json.dumps(_execute(sys.argv[1], json.load(sys.stdin)), allow_nan=False), flush=True)
        return
    with ThreadingHTTPServer(("0.0.0.0", 8091), _Handler) as server:
        server.serve_forever()


if __name__ == "__main__":
    main()
