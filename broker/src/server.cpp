
#include <iostream>
#include <cstring>
#include <sys/socket.h>
#include <netinet/in.h>
#include <unistd.h>
#include <thread>
#include <chrono>
#include <vector>
#include "../include/Queue.h"
#include <nlohmann/json.hpp>
#include <functional>
#include <string>
#include <csignal>
#include <cerrno>

using json = nlohmann::json;

void handleClient(int clientSocket, JobQueue& jobQueue) {
    std::string message;
    char buffer[1024];

    while (true) {
        ssize_t bytesReceived = recv(
            clientSocket, buffer, sizeof(buffer), 0
        );

        if (bytesReceived <= 0) {
            break;
        }

        message.append(buffer, bytesReceived);

        if (message.find('\n') != std::string::npos) {
            message.erase(message.find('\n'));
            break;
        }
    }

    try {
        json data = json::parse(message);
        if (data.contains("command") &&data.at("command") == "dequeue") {

                auto job = jobQueue.dequeue();

                json response = {
                    {"status", "job"},
                    {"job", {
                        {"id", job->id},
                        {"type", job->type},
                        {"payload", job->payload},
                        {"attempts", job->attempts}
                    }}
                };

                std::string responseText = response.dump() + "\n";

                send(clientSocket, responseText.c_str(),
                    responseText.size(), 0);

                close(clientSocket);
                return;
        }
        if (data.contains("command") &&
            data.at("command") == "ack") {

            std::string jobId = data.at("job_id").get<std::string>();

            bool success = jobQueue.ack(jobId);

            json response = {
                {"status", success ? "acknowledged" : "not_found"}
            };

            std::string responseText = response.dump() + "\n";
            send(clientSocket, responseText.c_str(), responseText.size(), 0);

            close(clientSocket);
            return;
        }
        if (data.contains("command") &&
            data.at("command") == "clear") {
    int removed = jobQueue.clearQueue();

    json response;
    response["status"] = "success";
    response["removed"] = removed;

    send(clientSocket, response.dump().c_str(),
         response.dump().size(), 0);
    return;
}
        if (data.contains("command") &&
            data.at("command") == "nack") {

            std::string jobId = data.at("job_id").get<std::string>();

            std::string result = jobQueue.nack(jobId);

            json response;
            response["status"] = result;
            response["job_id"] = jobId;

            std::string responseText = response.dump() + "\n";
            send(clientSocket, responseText.c_str(), responseText.size(), 0);

            close(clientSocket);
            return;
        }
        if (data.contains("command")&&data.at("command") == "stats") {
            json response;

            response["status"] = "success";
            response["queued"] = jobQueue.queuedCount();
            response["in_flight"] = jobQueue.inFlightCount();
            response["dlq"] = jobQueue.deadLetterCount();

            std::string responseStr = response.dump() + "\n";

            send(clientSocket, responseStr.c_str(),
                responseStr.size(), 0);

            return;
}
        Job job;
        job.id = data.at("id").get<std::string>();
        job.type = data.at("type").get<std::string>();
        job.payload = data.at("payload").get<std::string>();

        jobQueue.enqueue(job);

        json response = {
            {"status", "accepted"},
            {"job_id", job.id}
        };

        std::string responseText = response.dump() + "\n";

        send(
            clientSocket,
            responseText.c_str(),
            responseText.size(),
            0
        );

        std::cout << "Job enqueued: " << job.id << "\n";
    }
    catch (const std::exception& e) {
        std::cerr << "Invalid job: " << e.what() << "\n";
    }

    close(clientSocket);
}

void worker(JobQueue& jobQueue, int workerId) {
    while (true) {
        auto job = jobQueue.dequeue();

        if (!job) {
            continue;
        }

        // Handle shutdown signal
        if (job->type == "STOP") {
            jobQueue.ack(job->id);
            std::cout << "Worker " << workerId
                      << " shutting down\n";
            break;
        }

        bool success = false;

        if (!job->id.empty() && job->id.back() != '5') {
            success = true;
        }

        std::cout << "Worker " << workerId
                  << " processing job: " << job->id << "\n";

        std::this_thread::sleep_for(
            std::chrono::seconds(2)
        );

        if (success) {
            std::cout << "Worker " << workerId
                      << " completed job: " << job->id << "\n";

            bool acknowledged = jobQueue.ack(job->id);

            if (acknowledged) {
                std::cout << "Worker " << workerId
                          << " acknowledged job: " << job->id << "\n";
            }
        }
        else {
            std::cout << "Worker " << workerId
                      << " failed job: " << job->id << "\n";

            std::string result = jobQueue.nack(job->id);
            json response;
            response["status"] = result;

            
        }
    }
}
volatile std::sig_atomic_t stopRequested = 0;

void handleSignal(int signal) {
    stopRequested = 1;
}
int main() {
    struct sigaction sa{};
    sa.sa_handler = handleSignal;
    sigemptyset(&sa.sa_mask);
    sa.sa_flags = 0;

    sigaction(SIGINT, &sa, nullptr);
    JobQueue jobQueue;

    // Start lease monitor
    std::thread monitorThread(
        &JobQueue::monitorLeases, &jobQueue
    );

    // Start joinable worker threads
    const int TOTAL_WORKERS = 3;
    std::vector<std::thread> workers;

    // for (int i = 1; i <= TOTAL_WORKERS; i++) {
    //     workers.emplace_back(
    //         worker, std::ref(jobQueue), i
    //     );
    // }

    int serverSocket = socket(AF_INET, SOCK_STREAM, 0);

    if (serverSocket < 0) {
        std::cerr << "Socket Creation Failed\n";
        return 1;
    }

    int opt = 1;
    setsockopt(
        serverSocket, SOL_SOCKET, SO_REUSEADDR,
        &opt, sizeof(opt)
    );

    sockaddr_in serverAddress{};
    serverAddress.sin_family = AF_INET;
    serverAddress.sin_port = htons(8080);
    serverAddress.sin_addr.s_addr = INADDR_ANY;

    if (bind(
        serverSocket,
        (sockaddr*)&serverAddress,
        sizeof(serverAddress)
    ) < 0) {
        std::cerr << "Bind Failed\n";
        close(serverSocket);
        return 1;
    }

    if (listen(serverSocket, 5) < 0) {
        std::cerr << "Listen Failed\n";
        close(serverSocket);
        return 1;
    }

    std::cout << "TaskFlow broker listening on port 8080\n";

   while (!stopRequested) {
    int clientSocket = accept(
        serverSocket, nullptr, nullptr
    );

    if (clientSocket < 0) {
        if (errno == EINTR && stopRequested) {
            break;
        }

        std::cerr << "Accept failed\n";
        continue;
    }

    std::cout << "Client connected!\n";

    std::thread clientThread(
        handleClient,
        clientSocket,
        std::ref(jobQueue)
    );

    clientThread.detach();
}

    // Currently unreachable: controlled shutdown comes next.
  std::cout << "\nShutting down TaskFlow...\n";

close(serverSocket);

// Send one STOP job for each worker
for (int i = 1; i <= TOTAL_WORKERS; i++) {
    jobQueue.enqueue({
        "STOP_" + std::to_string(i),
        "STOP",
        ""
    });
}

// Wait for all workers to terminate
for (auto& workerThread : workers) {
    workerThread.join();
}

// Stop and join lease monitor
jobQueue.stopMonitor();
monitorThread.join();

std::cout << "TaskFlow shutdown complete!\n";

    return 0;
}
