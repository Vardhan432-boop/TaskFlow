import socket
import json
import urllib.request,urllib.error
import time
from tasks import execute_job
import os

HOST = os.getenv("BROKER_HOST", "127.0.0.1")
PORT = int(os.getenv("BROKER_PORT", "8080"))

API_HOST = os.getenv("API_HOST", "127.0.0.1")
API_PORT = int(os.getenv("API_PORT", "8000"))

def send_command(data):
    message=json.dumps(data)+"\n"
    with socket.socket(socket.AF_INET,socket.SOCK_STREAM) as client:
        client.connect((HOST,PORT))
        client.sendall(message.encode("utf-8"))

        response=client.recv(4096).decode("utf-8")

    return json.loads(response)
def get_job():
    response=send_command({"command":"dequeue"})
    if response["status"]=="job":
        return response["job"]
    return None
def acknowledge(job_id):
   return send_command({
        "command": "ack",
        "job_id": job_id
    })
def reject(job_id):
    return send_command({
        "command": "nack",
        "job_id": job_id
    })
def update_status(job_id, status, result=None):
    url = f"http://{API_HOST}:{API_PORT}/jobs/{job_id}/update"

    data = {
        "status": status,
        "result": result
    }

    request = urllib.request.Request(
        url,
        data=json.dumps(data).encode("utf-8"),
        headers={"Content-Type": "application/json"},
        method="POST"
    )

    with urllib.request.urlopen(request) as response:
        return json.loads(response.read().decode("utf-8"))

if __name__ == "__main__":
    print("Python worker started...")

    while True:
        try:
            job = get_job()

            if job is None:
                continue

            job_id = job["id"]
            print("Received job:", job_id)

            try:
                update_status(job_id, "PROCESSING")
                start_time = time.perf_counter()
                result = execute_job(job)
                processing_time = time.perf_counter() - start_time

                result["processing_time_seconds"] = round(processing_time, 6)

                acknowledge(job_id)

                update_status(
                    job_id,
                    "COMPLETED",
                    result
                )

                print("Job completed:", job_id)
                print("Result:", result)

            except Exception as e:
                print("Processing failed:", e)

                response = reject(job_id)
                nack_status = response["status"]

                if nack_status == "REQUEUED":
                    update_status(job_id, "PENDING")
                    print("Job requeued:", job_id)

                elif nack_status == "DLQ":
                    update_status(job_id, "DLQ")
                    print("Job moved to DLQ:", job_id)

                else:
                    print("Unexpected NACK response:", response)

        except KeyboardInterrupt:
            print("\nWorker stopped.")
            break

        except Exception as e:
            print("Worker error:", e)
            time.sleep(2)
