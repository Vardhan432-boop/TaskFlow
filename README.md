# TaskFlow — Distributed Background Job Processing System

TaskFlow is a distributed background job processing system built using **C++20, Python, FastAPI, SQLite and Docker**.

It allows applications to submit jobs through a REST API, places them into a custom-built TCP message broker, and distributes them among multiple Python workers for asynchronous execution.

The system implements job acknowledgement, retry handling, visibility timeouts, dead-letter queues, persistent job records and worker-failure recovery.

## Architecture

```mermaid
flowchart TD
    A[Client / Producer] -->|REST API| B[FastAPI Server]
    B -->|Submit Job| C[C++ TCP Broker]
    C --> D[Custom Job Queue]

    E[Worker 1] -->|Dequeue| C
    F[Worker 2] -->|Dequeue| C
    G[Worker 3] -->|Dequeue| C

    D --> E
    D --> F
    D --> G

    E --> H[Task Execution]
    F --> H
    G --> H

    H -->|ACK / NACK| C
    H -->|Update Status / Result| B
    B --> I[(SQLite Database)]

    C --> J[Lease Monitor]
    J -->|Expired Jobs| D
    J --> K[Dead Letter Queue]
```

### How it works

1. A client submits a job through the FastAPI REST API.
2. The API stores the job record in SQLite.
3. The job is forwarded to the C++ TCP broker.
4. Python workers retrieve jobs from the broker.
5. Workers execute the corresponding task.
6. Successful jobs are acknowledged using ACK.
7. Failed jobs are rejected using NACK and requeued for another attempt.
8. Jobs that exceed the retry limit are moved to the Dead Letter Queue (DLQ).
9. Job statuses and execution results are stored in SQLite.

## Features

### Custom C++ Message Broker
- Custom TCP-based communication protocol using JSON.
- Thread-safe job queue using C++20 synchronization primitives.
- Multiple concurrent producers and consumers.
- Job acknowledgement and rejection mechanisms.
- In-flight job tracking.

### Reliability and Fault Tolerance
- ACK/NACK-based job processing.
- Visibility timeout and lease expiration.
- Automatic redelivery of expired jobs.
- Configurable retry limit.
- Dead Letter Queue for repeatedly failing jobs.
- At-least-once delivery semantics.
- Manual recovery of pending and processing jobs after broker restarts.

### Python Workers
Supports multiple job types:

| Job type | Functionality |
|---|---|
| Text Processing | Word count, character count and uppercase conversion |
| CSV Analysis | Row/column statistics, missing values and numeric averages |
| Image Resizing | Resize images using Pillow |

Multiple worker instances can process jobs concurrently.

### REST API
- Submit jobs.
- Retrieve job status and results.
- Update job processing status.
- Recover unfinished jobs.
- Clear pending jobs.
- Monitor queue and worker-related statistics.

### Persistence and Monitoring
- SQLite database for job records and results.
- SQLite WAL mode for improved concurrent database access.
- Queue statistics.
- Job status statistics.
- Average, fastest and slowest processing times.
- Execution-time measurements.

### Docker Support
- Separate Docker containers for broker, API and workers.
- Docker Compose orchestration.
- Horizontal worker scaling.
- Persistent SQLite volume.

## Technology Stack

| Component | Technology |
|---|---|
| Message Broker | C++20 |
| Networking | TCP Sockets |
| Synchronization | Mutexes, Semaphores, Atomics |
| Communication Protocol | JSON |
| Backend API | Python, FastAPI |
| Workers | Python |
| Database | SQLite |
| Image Processing | Pillow |
| Testing | GoogleTest-style C++ tests, pytest |
| Containerization | Docker, Docker Compose |
| Build System | CMake |

## Project Structure

```text
TaskFlow/
│
├── broker/
│   ├── include/
│   │   └── Queue.h
│   ├── src/
│   │   ├── Queue.cpp
│   │   └── server.cpp
│   └── Dockerfile
│
├── api/
│   ├── main.py
│   ├── db.py
│   └── Dockerfile
│
├── worker/
│   ├── worker.py
│   ├── tasks.py
│   ├── images/
│   └── Dockerfile
│
├── producer/
│   └── producer.py
│
├── tests/
│   ├── test_api.py
│   ├── test_tasks.py
│   ├── test_queue.cpp
│   ├── test_concurrency.cpp
│   ├── queue_test.cpp
│   ├── benchmark.py
│   └── load_test.py
│
├── CMakeLists.txt
├── docker-compose.yml
├── requirements.txt
├── .dockerignore
└── .gitignore
```

## Getting Started

### Prerequisites

Install the following:

- Docker Desktop
- Docker Compose
- Git

### 1. Clone the repository

```bash
git clone https://github.com/Vardhan432-boop/TaskFlow.git

cd TaskFlow
```

### 2. Build and start the services

```bash
docker compose up --build -d
```

This starts:

- C++ broker
- FastAPI server
- Python worker

### 3. Scale the workers

Run multiple worker instances:

```bash
docker compose up -d --scale worker=3
```

Check running containers:

```bash
docker compose ps
```

### 4. Access the API

Open the interactive API documentation:

http://localhost:8000/docs

API base URL:

```text
http://localhost:8000
```

### 5. View service logs

```bash
docker compose logs -f broker
```

```bash
docker compose logs -f api
```

```bash
docker compose logs -f worker
```

### 6. Stop the services

```bash
docker compose down
```

The SQLite database is stored in a Docker volume and persists across normal container restarts. Avoid `docker compose down -v` if you want to preserve it.

## API Endpoints

| Method | Endpoint | Description |
|---|---|---|
| GET | `/` | API welcome endpoint |
| POST | `/jobs` | Submit a new job |
| GET | `/jobs/{job_id}` | Retrieve job status and result |
| POST | `/jobs/{job_id}/update` | Update job status |
| POST | `/jobs/recover` | Recover unfinished jobs |
| GET | `/stats` | Retrieve system statistics |
| DELETE | `/jobs/queue` | Clear pending queue jobs |

### Submit a Job

```http
POST /jobs
Content-Type: application/json
```

Example request:

```json
{
    "id": "job-001",
    "type": "text_processing",
    "payload": "TaskFlow is a background job processing system."
}
```

### Retrieve Job Status

```http
GET /jobs/job-001
```

A completed job includes its execution result and processing information.

### Monitor System Statistics

```http
GET /stats
```

The statistics endpoint provides information about:

- Jobs currently queued.
- Jobs currently in flight.
- Dead Letter Queue size.
- Total jobs and their database statuses.
- Average processing time.
- Fastest and slowest job execution times.

## Reliability Mechanisms

### 1. Acknowledgement (ACK)

After successfully executing a job, a worker sends an acknowledgement to the broker.

The broker removes the job from its in-flight tracking.

### 2. Negative Acknowledgement (NACK)

If execution fails, the worker sends a rejection.

The broker either:
- Requeues the job for another attempt.
- Moves it to the Dead Letter Queue after the retry limit is reached.

### 3. Visibility Timeout

When a worker receives a job, the broker starts a lease timer.

If the worker fails to acknowledge the job before the lease expires, the broker detects the expired lease and makes the job available again.

### 4. Dead Letter Queue

Jobs that repeatedly fail are moved into a separate Dead Letter Queue rather than being retried indefinitely.

### 5. Worker Failure Recovery

If a worker stops unexpectedly, its unacknowledged job can be redelivered after the lease expires.

The database also supports manual recovery of unfinished jobs after a broker restart.

**Delivery guarantee:** The system follows an at-least-once delivery approach. A job may execute more than once if a worker fails after processing but before acknowledgement. Task implementations should therefore account for possible duplicate execution.

## Testing

TaskFlow includes automated tests covering queue operations, concurrency, API behaviour and task execution.

### Python Tests

```bash
pytest tests/test_tasks.py tests/test_api.py -v
```

### C++ Queue Tests

```bash
g++ -std=c++20 tests/test_queue.cpp broker/src/Queue.cpp -pthread -o test_queue

./test_queue
```

### C++ Concurrency Tests

```bash
g++ -std=c++20 tests/test_concurrency.cpp broker/src/Queue.cpp -pthread -o test_concurrency

./test_concurrency
```

### Load Testing

```bash
python tests/load_test.py
```

The project has passed 14 automated tests across Python and C++ test suites.

## Performance Benchmark

The system was benchmarked using 100 text-processing jobs per run, with three repetitions for each worker configuration.

| Workers | Average Throughput | Median Throughput |
|---:|---:|---:|
| 1 | 5.88 jobs/sec | 6.09 jobs/sec |
| 2 | 6.36 jobs/sec | 6.59 jobs/sec |
| 3 | 6.09 jobs/sec | 6.51 jobs/sec |

**Benchmark summary:**
- 900 jobs completed across all benchmark runs.
- Each configuration was tested three times.
- Throughput measures end-to-end job completion, including API communication, broker communication, worker execution and database updates.

The benchmark indicates modest improvement when moving from one to two workers. Three workers did not provide a consistent further improvement, suggesting that other components may become bottlenecks for lightweight tasks.

These results are workload- and environment-dependent.

## Design Decisions

Some important implementation choices:

- **Custom broker instead of Redis or RabbitMQ:** To explore TCP networking, queue management, concurrency and synchronization at a lower level.
- **C++ for the broker:** To implement a concurrent queue and manage job delivery.
- **Python for workers:** To simplify task execution and integrate libraries for text, CSV and image processing.
- **SQLite for persistence:** To maintain job records and results without requiring a separate database server.
- **Docker Compose:** To simplify deployment and allow multiple worker instances.

## Current Limitations

- The broker currently runs as a single instance.
- Pending and in-flight queue state is held in broker memory; it is not a durable replicated queue.
- Recovery after a broker restart is handled manually through the API.
- The system does not currently provide exactly-once execution.
- Authentication and authorization are not implemented.
- The benchmark uses lightweight text-processing tasks and does not represent every workload.

## Future Improvements

- Persistent broker queue and automatic recovery.
- Idempotent job execution.
- More advanced scheduling and job prioritization.
- Authentication and authorization.
- Improved monitoring and visualization.
- Distributed broker architecture and high availability.
- More extensive performance testing with CPU-intensive and I/O-intensive jobs.

## Author

**P. Balaji Vardhan**

B.Tech Computer Science and Engineering

GitHub: [@Vardhan432-boop](https://github.com/Vardhan432-boop)

---

*TaskFlow was built as a hands-on project to explore distributed job processing, TCP networking, concurrency, reliability mechanisms and containerized application development.*
