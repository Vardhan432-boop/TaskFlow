
from fastapi.testclient import TestClient
from api.main import app

client = TestClient(app)


def test_home():
    response = client.get("/")
    assert response.status_code == 200


def test_get_job_not_found():
    response = client.get("/jobs/nonexistent_job_id")
    assert response.status_code == 404


def test_invalid_job_status():
    response = client.post(
        "/jobs/test_id/update",
        json={"status": "INVALID_STATUS"}
    )
    assert response.status_code == 400


def test_stats_endpoint():
    response = client.get("/stats")
    assert response.status_code in (200, 503)

def test_submit_job(monkeypatch):
    from api import main

    def mock_forward_to_broker(job):
        return {
            "status": "accepted",
            "job_id": job.id
        }

    monkeypatch.setattr(
        main,
        "forward_to_broker",
        mock_forward_to_broker
    )

    response = client.post(
        "/jobs",
        json={
            "id": "test_job_001",
            "type": "text_processing",
            "payload": "Hello TaskFlow"
        }
    )

    assert response.status_code == 200
    assert response.json()["status"] == "accepted"
