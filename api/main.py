from fastapi import FastAPI
from pydantic import BaseModel
import socket
import json
import os
from api.db import init_db,insert_job,get_job,update_job_status,get_recoverable_jobs,get_connection,get_performance_stats

app = FastAPI(title="TaskFlow API")
@app.on_event("startup")
def startup():
    init_db()
class JobUpdate(BaseModel):
    status: str
    result: dict | None = None
class JobRequest(BaseModel):
    id:str
    type:str
    payload:str
def clear_broker_queue():
    message = json.dumps({"command": "clear"}) + "\n"

    with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as client:
        client.connect(("127.0.0.1", 8080))
        client.sendall(message.encode("utf-8"))

        response = client.recv(4096).decode("utf-8")

    return json.loads(response)
def get_broker_stats():
    HOST = os.getenv("BROKER_HOST", "127.0.0.1")
    PORT = int(os.getenv("BROKER_PORT", "8080"))
    message = json.dumps({"command": "stats"}) + "\n"

    with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as client:
        client.connect((HOST,PORT))
        client.sendall(message.encode("utf-8"))

        response = client.recv(4096).decode("utf-8")

    return json.loads(response)
@app.get("/")
def home():
    return {"message": "Welcome to TaskFlow"}

def forward_to_broker(job: JobRequest):
    HOST = os.getenv("BROKER_HOST", "127.0.0.1")
    PORT = int(os.getenv("BROKER_PORT", "8080"))

    message = job.model_dump_json() + "\n"

    with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as client:
        client.connect((HOST, PORT))
        client.sendall(message.encode("utf-8"))

        response = client.recv(1024).decode("utf-8")

    return json.loads(response)

from fastapi import HTTPException


@app.post("/jobs")
def submit_job(job: JobRequest):
    insert_job(
                job.id,
                job.type,
                job.payload
            )
    try:
        response = forward_to_broker(job)
        return response
    except ConnectionRefusedError:
        update_job_status(job.id, "FAILED",None)
        raise HTTPException(
            status_code=503,
            detail="TaskFlow broker is unavailable"
        )
@app.get("/jobs/{job_id}")
def job_status(job_id: str):
    job = get_job(job_id)

    if job is None:
        raise HTTPException(status_code=404, detail="Job not found")

    return job
@app.post("/jobs/{job_id}/update")
def update_job(job_id: str, update: JobUpdate):
    allowed_statuses = ["PENDING","PROCESSING", "COMPLETED", "FAILED","DLQ"]

    if update.status not in allowed_statuses:
        raise HTTPException(
            status_code=400,
            detail="Invalid job status"
        )

    updated = update_job_status(
        job_id,
        update.status,
        update.result
    )

    if not updated:
        raise HTTPException(
            status_code=404,
            detail="Job not found"
        )

    return {"message": "Job updated successfully"}

@app.post("/jobs/recover")
def recover_jobs():
    jobs = get_recoverable_jobs()
    recovered = []

    for job in jobs:
        try:
            request = JobRequest(
                id=job["id"],
                type=job["type"],
                payload=job["payload"]
            )

            response = forward_to_broker(request)

            if response.get("status") == "accepted":
                update_job_status(job["id"], "PENDING")
                recovered.append(job["id"])

        except ConnectionRefusedError:
            raise HTTPException(
                status_code=503,
                detail="Broker is unavailable"
            )

    return {
        "recovered_count": len(recovered),
        "recovered_jobs": recovered
    }
@app.delete("/jobs/queue")
def clear_queue():
    try:
        response = clear_broker_queue()

        if response.get("status") != "success":
            raise HTTPException(
                status_code=500,
                detail="Failed to clear queue"
            )

        return {
            "message": "Queue cleared successfully",
            "removed_count": response["removed"]
        }

    except ConnectionRefusedError:
        raise HTTPException(
            status_code=503,
            detail="TaskFlow broker is unavailable"
        )
@app.get("/stats")
def get_stats():
    try:
        broker_stats = get_broker_stats()

        if broker_stats.get("status") != "success":
            raise HTTPException(
                status_code=500,
                detail="Could not retrieve broker statistics"
            )

        conn = get_connection()

        db_stats = conn.execute("""
                        SELECT
                            COUNT(*) AS total,
                            SUM(CASE WHEN status = 'PENDING' THEN 1 ELSE 0 END) AS pending,
                            SUM(CASE WHEN status = 'PROCESSING' THEN 1 ELSE 0 END) AS processing,
                            SUM(CASE WHEN status = 'COMPLETED' THEN 1 ELSE 0 END) AS completed,
                            SUM(CASE WHEN status = 'FAILED' THEN 1 ELSE 0 END) AS failed,
                            SUM(CASE WHEN status = 'DLQ' THEN 1 ELSE 0 END) AS dlq
                        FROM jobs
                    """).fetchone()

        conn.close()

        return {
            **broker_stats,
            "total": db_stats["total"],
            "completed": db_stats["completed"],
            "failed": db_stats["failed"],
            "database": dict(db_stats),
            "performance": get_performance_stats()
        }

    except ConnectionRefusedError:
        raise HTTPException(
            status_code=503,
            detail="TaskFlow broker is unavailable"
        )