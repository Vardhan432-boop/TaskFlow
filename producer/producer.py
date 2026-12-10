import socket
import json
import uuid

HOST = "127.0.0.1"
PORT = 8080

def submit_job(job):
    message = json.dumps(job) + "\n"

    client = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
    client.connect((HOST, PORT))

    client.sendall(message.encode("utf-8"))

    response = client.recv(1024).decode("utf-8")
    print("Broker response:", response.strip())

    client.close()


for i in range(10):
    job = {
        "id": str(uuid.uuid4()),
        "type": "text_processing",
        "payload": f"TaskFlow job number {i + 1}"
    }

    submit_job(job)