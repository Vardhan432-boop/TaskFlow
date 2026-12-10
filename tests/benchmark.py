import sys
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT))

from api.db import get_connection
import csv
import json
import os
import signal
import subprocess
import sys
import time
import uuid
from pathlib import Path
from statistics import mean, median
from urllib.request import Request, urlopen
from urllib.error import URLError
from api.db import get_connection


API_URL = os.getenv("TASKFLOW_API", "http://127.0.0.1:8000")
WORKER_COUNTS = [1, 2, 3]
REPEATS = 3
JOBS_PER_RUN = 100
TIMEOUT = 120
POLL_INTERVAL = 0.5


def api_request(path, method="GET", data=None):
    url = API_URL + path
    body = json.dumps(data).encode() if data is not None else None

    request = Request(
        url,
        data=body,
        headers={"Content-Type": "application/json"},
        method=method
    )

    with urlopen(request, timeout=10) as response:
        return json.loads(response.read().decode())


def start_workers(count):
    processes = []

    for _ in range(count):
        process = subprocess.Popen(
            [sys.executable, "worker/worker.py"],
            cwd=ROOT,
            stdout=subprocess.DEVNULL,
            stderr=subprocess.DEVNULL
        )
        processes.append(process)

    time.sleep(1.5)

    for process in processes:
        if process.poll() is not None:
            stop_workers(processes)
            raise RuntimeError("A worker exited unexpectedly.")

    return processes


def stop_workers(processes):
    for process in processes:
        if process.poll() is None:
            process.send_signal(signal.SIGINT)

    for process in processes:
        try:
            process.wait(timeout=5)
        except subprocess.TimeoutExpired:
            process.terminate()


def submit_jobs(count):
    job_ids = []

    for i in range(count):
        job_id = str(uuid.uuid4())

        job = {
            "id": job_id,
            "type": "text_processing",
            "payload": f"TaskFlow benchmark job number {i}"
        }

        response = api_request("/jobs", "POST", job)

        if response.get("status") != "accepted":
            raise RuntimeError(f"Job submission failed: {response}")

        job_ids.append(job_id)

    return job_ids



def wait_for_completion(job_ids):
    start = time.perf_counter()
    deadline = start + TIMEOUT

    while time.perf_counter() < deadline:
        conn = get_connection()

        placeholders = ",".join("?" for _ in job_ids)

        rows = conn.execute(
            f"""
            SELECT id, status
            FROM jobs
            WHERE id IN ({placeholders})
            """,
            job_ids
        ).fetchall()

        conn.close()

        statuses = {row["id"]: row["status"] for row in rows}

        if len(statuses) == len(job_ids):
            failed = [
                job_id for job_id, status in statuses.items()
                if status in ("FAILED", "DLQ")
            ]

            if failed:
                raise RuntimeError(
                    f"{len(failed)} jobs failed."
                )

            completed = sum(
                status == "COMPLETED"
                for status in statuses.values()
            )

            if completed == len(job_ids):
                return time.perf_counter() - start

        time.sleep(POLL_INTERVAL)

    raise TimeoutError("Jobs did not finish within the timeout.")


def run_benchmark(worker_count, run_number):
    print(
        f"\nWorkers: {worker_count} | "
        f"Run: {run_number}/{REPEATS}"
    )

    workers = start_workers(worker_count)

    try:
        start = time.perf_counter()

        job_ids = submit_jobs(JOBS_PER_RUN)
        elapsed = wait_for_completion(job_ids)

        # Include submission time in the end-to-end measurement.
        elapsed = time.perf_counter() - start

        throughput = JOBS_PER_RUN / elapsed

        print(f"Completed: {JOBS_PER_RUN}")
        print(f"Elapsed: {elapsed:.3f} seconds")
        print(f"Throughput: {throughput:.2f} jobs/sec")

        return {
            "workers": worker_count,
            "run": run_number,
            "jobs": JOBS_PER_RUN,
            "elapsed_seconds": round(elapsed, 4),
            "throughput_jobs_per_sec": round(throughput, 4),
            "completed": JOBS_PER_RUN,
            "failed": 0
        }

    finally:
        stop_workers(workers)


def main():
    # Check that API and broker are available.
    try:
        api_request("/stats")
    except (URLError, TimeoutError) as error:
        raise SystemExit(
            f"Cannot connect to TaskFlow API at {API_URL}: {error}"
        )

    results = []

    for count in WORKER_COUNTS:
        for run in range(1, REPEATS + 1):
            result = run_benchmark(count, run)
            results.append(result)

    filename = ROOT / "benchmark_results.csv"

    with open(filename, "w", newline="") as file:
        writer = csv.DictWriter(
            file,
            fieldnames=results[0].keys()
        )
        writer.writeheader()
        writer.writerows(results)

    print("\n========== BENCHMARK SUMMARY ==========")
    print("Workers | Avg time | Avg throughput | Median throughput")

    for count in WORKER_COUNTS:
        group = [
            row for row in results
            if row["workers"] == count
        ]

        avg_time = mean(
            row["elapsed_seconds"] for row in group
        )

        throughputs = [
            row["throughput_jobs_per_sec"] for row in group
        ]

        print(
            f"{count:7} | "
            f"{avg_time:8.3f}s | "
            f"{mean(throughputs):14.2f} | "
            f"{median(throughputs):17.2f}"
        )

    print(f"\nDetailed results saved to: {filename}")


if __name__ == "__main__":
    main()
