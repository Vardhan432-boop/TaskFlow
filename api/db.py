import sqlite3
import json

import os

DB_NAME = os.getenv("DB_PATH", "taskflow.db")

def get_connection():
    conn = sqlite3.connect(
        DB_NAME,
        timeout=30
    )
    conn.row_factory = sqlite3.Row
    conn.execute("PRAGMA busy_timeout = 30000")
    return conn
def init_db():
    conn=get_connection()
    conn.execute("PRAGMA journal_mode=WAL")
    conn.execute("""
        CREATE TABLE IF NOT EXISTS jobs (
            id TEXT PRIMARY KEY,
            type TEXT NOT NULL,
            payload TEXT NOT NULL,
            status TEXT NOT NULL,
            result TEXT,
            created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
            updated_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP
        )
    """)

    conn.commit()
    conn.close()

def insert_job(job_id, job_type, payload):
    conn = get_connection()

    conn.execute("""
        INSERT INTO jobs (id, type, payload, status)
        VALUES (?, ?, ?, ?)
    """, (job_id, job_type, payload, "PENDING"))

    conn.commit()
    conn.close()
def get_job(job_id):
    conn = get_connection()

    job = conn.execute(
        "SELECT * FROM jobs WHERE id = ?",
        (job_id,)
    ).fetchone()

    conn.close()

    return dict(job) if job else None
def update_job_status(job_id,status,result=None):
    conn=get_connection()
    conn.execute("""
        UPDATE jobs
        SET status = ?,
            result = ?,
            updated_at = CURRENT_TIMESTAMP
        WHERE id = ?
    """, (
        status,
        json.dumps(result) if result is not None else None,
        job_id
    ))

    conn.commit()
    updated = conn.total_changes > 0
    conn.close()

    return updated

def get_recoverable_jobs():
    conn = get_connection()

    jobs = conn.execute("""
        SELECT id, type, payload, status
        FROM jobs
        WHERE status IN ('PENDING', 'PROCESSING')
    """).fetchall()

    conn.close()

    return [dict(job) for job in jobs]
def get_performance_stats():
    import json

    conn = get_connection()

    rows = conn.execute("""
        SELECT result
        FROM jobs
        WHERE status = 'COMPLETED'
          AND result IS NOT NULL
    """).fetchall()

    conn.close()

    times = []

    for row in rows:
        try:
            result = json.loads(row["result"])
            duration = result.get("processing_time_seconds")

            if duration is not None:
                times.append(float(duration))
        except (ValueError, TypeError):
            continue

    if not times:
        return {
            "measured_jobs": 0,
            "average_processing_time": None,
            "fastest_job": None,
            "slowest_job": None
        }

    return {
        "measured_jobs": len(times),
        "average_processing_time": round(sum(times) / len(times), 4),
        "fastest_job": round(min(times), 4),
        "slowest_job": round(max(times), 4)
    }

