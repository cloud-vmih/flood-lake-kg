"""Container-local heartbeat and processing progress for worker health checks."""

import argparse
import json
import os
from pathlib import Path
from time import monotonic


class WorkerActivity:
    def __init__(self, marker: Path | None = None, *, clock=monotonic):
        configured = os.getenv("LIVE_WORKER_ACTIVITY_FILE")
        self.marker = marker or (Path(configured) if configured else None)
        self.clock = clock
        self.heartbeat = None
        self.last_processed = None
        if self.marker is not None:
            self.marker.unlink(missing_ok=True)

    def tick(self, *, processed: bool = False) -> None:
        if self.marker is None:
            return
        now = self.clock()
        if not processed and self.heartbeat is not None and now - self.heartbeat < 5:
            return
        if processed:
            self.last_processed = now
        temporary = self.marker.with_suffix(".tmp")
        temporary.write_text(
            json.dumps({"heartbeat": now, "last_processed": self.last_processed}), encoding="utf-8",
        )
        temporary.replace(self.marker)
        self.heartbeat = now


def read_activity(marker: Path, *, max_age: float, now: float | None = None) -> dict:
    now = monotonic() if now is None else now
    try:
        payload = json.loads(marker.read_text(encoding="utf-8"))
        age = now - payload["heartbeat"]
        processed = payload["last_processed"]
    except (OSError, TypeError, ValueError, KeyError):
        return {"status": "UNKNOWN", "reason_code": "heartbeat_missing"}
    fresh = 0 <= age <= max_age
    return {
        "status": "OK" if fresh else "DEGRADED",
        "reason_code": "heartbeat_fresh" if fresh else "heartbeat_stale",
        "heartbeat_seconds_ago": round(age, 2),
        "last_processed_seconds_ago": round(now - processed, 2) if processed is not None else None,
    }


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--max-age", type=float, required=True)
    args = parser.parse_args()
    report = read_activity(Path(os.environ["LIVE_WORKER_ACTIVITY_FILE"]), max_age=args.max_age)
    print(json.dumps(report))
    return 0 if report["status"] == "OK" else 1


if __name__ == "__main__":
    raise SystemExit(main())
