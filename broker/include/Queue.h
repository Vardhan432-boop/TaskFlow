#ifndef QUEUE_H
#define QUEUE_H

#include <string>
#include <queue>
#include <optional>
#include <semaphore>
#include <unordered_map>
#include<chrono>
#include <atomic>
#include<cstddef>

struct Job {
    std::string id;
    std::string type;
    std::string payload;
    int attempts=0;
};
struct inFlightJob {
      Job job;
      std::chrono::steady_clock::time_point deadline;
};
class JobQueue{
    private:
            std::queue<Job>jobs;
            std:: binary_semaphore mutex{1};
            std:: unordered_map<std::string,inFlightJob> inFlight;
            std:: counting_semaphore<> availableJobs{0};
            int activeProducers = 2;
            int totalWorkers=3;
            std::atomic<bool> monitorRunning{true};
            std::binary_semaphore producerMutex{1};
            std::queue<Job> deadLetterQueue;
            const int maxRetries = 3;
    public:
            void finishProducer();
            int deadLetterCount();
            void monitorLeases();
            void enqueue(Job job);
            size_t queuedCount();
            size_t inFlightCount();
            int clearQueue();
            void stopMonitor();
            std::optional<Job> dequeue();
            bool ack(const std::string& job_id);
            std::string nack(const std::string& job_id);
};

#endif