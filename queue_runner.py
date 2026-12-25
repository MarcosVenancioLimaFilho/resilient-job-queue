from collections import deque
from dataclasses import dataclass, asdict
import json
from pathlib import Path
from typing import Any

BASE_DIR = Path(__file__).resolve().parent
QUEUE_FILE = BASE_DIR / "jobs.json"
FAILED_FILE = BASE_DIR / "failed_jobs.json"
COMPLETED_FILE = BASE_DIR / "completed_jobs.json"

MAX_RETRIES = 3


@dataclass
class Job:
    job_id: str
    description: str
    attempts: int = 0
    status: str = "pending"
    last_error: str = ""

    def to_dict(self) -> dict[str, Any]:
        return asdict(self)

    @classmethod
    def from_dict(cls, data: dict[str, Any]) -> "Job":
        return cls(
            job_id=str(data["job_id"]),
            description=str(data["description"]),
            attempts=int(data.get("attempts", 0)),
            status=str(data.get("status", "pending")),
            last_error=str(data.get("last_error", "")),
        )


def load_jobs(path: Path) -> deque[Job]:
    if not path.exists():
        return deque()

    try:
        raw_data = json.loads(path.read_text(encoding="utf-8"))
    except (json.JSONDecodeError, OSError) as exc:
        print(f"[WARN] Could not read {path.name}: {exc}. Starting empty queue.")
        return deque()

    if not isinstance(raw_data, list):
        return deque()

    return deque(Job.from_dict(item) for item in raw_data if isinstance(item, dict))


def save_jobs(path: Path, jobs: deque[Job] | list[Job]) -> None:
    payload = [job.to_dict() for job in jobs]
    path.write_text(json.dumps(payload, indent=2, ensure_ascii=False) + "\n", encoding="utf-8")
import argparse


def enqueue_job(queue: deque[Job], job_id: str, description: str) -> Job:
    job = Job(job_id=job_id.strip(), description=description.strip())
    queue.append(job)
    return job


def simulate_execution(job: Job) -> None:
    if "FORCE_FAIL" in job.description.upper():
        raise RuntimeError("Simulated upstream timeout")


def process_queue(
    queue: deque[Job],
    completed: list[Job],
    failed: list[Job],
    max_retries: int = MAX_RETRIES,
) -> dict[str, int]:
    stats = {"processed": 0, "retried": 0, "dead_lettered": 0}

    while queue:
        job = queue.popleft()
        job.status = "processing"

        try:
            simulate_execution(job)
        except Exception as exc:
            job.attempts += 1
            job.last_error = str(exc)

            if job.attempts < max_retries:
                job.status = "retry_pending"
                queue.append(job)
                stats["retried"] += 1
                print(
                    f"[RETRY {job.attempts}/{max_retries}] {job.job_id} -> "
                    f"re-queued at back ({exc})"
                )
            else:
                job.status = "failed"
                failed.append(job)
                stats["dead_lettered"] += 1
                print(
                    f"[DLQ] {job.job_id} moved to failed_jobs.json after "
                    f"{job.attempts} attempts ({exc})"
                )
        else:
            job.status = "completed"
            job.last_error = ""
            completed.append(job)
            stats["processed"] += 1
            print(f"[OK] {job.job_id} -> {job.description}")

    return stats


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(description="Resilient FIFO job queue CLI")
    subparsers = parser.add_subparsers(dest="command", required=True)

    subparsers.add_parser("seed", help="Copy sample_jobs.json into jobs.json")

    add_parser = subparsers.add_parser("add", help="Enqueue a new job")
    add_parser.add_argument("job_id", help="Unique job identifier")
    add_parser.add_argument("description", help="Job description")

    subparsers.add_parser("run", help="Process all pending jobs in FIFO order")
    return parser


def main() -> None:
    parser = build_parser()
    args = parser.parse_args()

    sample_file = BASE_DIR / "sample_jobs.json"

    if args.command == "seed":
        if not sample_file.exists():
            print("[ERROR] sample_jobs.json not found.")
            return
        QUEUE_FILE.write_text(
            sample_file.read_text(encoding="utf-8"), encoding="utf-8"
        )
        print("[OK] jobs.json initialized from sample_jobs.json.")
        return

    queue = load_jobs(QUEUE_FILE)
    completed = list(load_jobs(COMPLETED_FILE))
    failed = list(load_jobs(FAILED_FILE))

    if args.command == "add":
        job = enqueue_job(queue, args.job_id, args.description)
        save_jobs(QUEUE_FILE, queue)
        print(f"[ENQUEUED] {job.job_id} at tail of queue.")
        return

    if args.command == "run":
        if not queue:
            print("[INFO] Queue is empty.")
            return
        stats = process_queue(queue, completed, failed, max_retries=MAX_RETRIES)
        save_jobs(QUEUE_FILE, queue)
        save_jobs(COMPLETED_FILE, completed)
        save_jobs(FAILED_FILE, failed)
        print(
            f"Summary -> ok: {stats['processed']}, "
            f"retried: {stats['retried']}, dlq: {stats['dead_lettered']}"
        )


if __name__ == "__main__":
    main()