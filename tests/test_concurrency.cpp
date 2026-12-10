
#include "../broker/include/Queue.h"
#include <iostream>
#include <thread>
#include <vector>
#include <atomic>
#include <cassert>

int main() {
    JobQueue queue;

    const int producerCount = 2;
    const int workerCount = 3;
    const int jobsPerProducer = 50;

    std::atomic<int> processed{0};

    std::vector<std::thread> producers;
    std::vector<std::thread> workers;

    // Producers
    for (int p = 0; p < producerCount; p++) {
        producers.emplace_back([&, p]() {
            for (int i = 0; i < jobsPerProducer; i++) {
                Job job{
                    std::to_string(p * jobsPerProducer + i),
                    "text_processing",
                    "test"
                };

                queue.enqueue(job);
            }
        });
    }

    // Consumers
    for (int w = 0; w < workerCount; w++) {
        workers.emplace_back([&]() {
            for (int i = 0; i < 100 / workerCount; i++) {
                auto job = queue.dequeue();

                if (job.has_value()) {
                    queue.ack(job->id);
                    processed++;
                }
            }
        });
    }

    for (auto& producer : producers) {
        producer.join();
    }

    // Account for remaining jobs after uneven division.
    for (int i = 0; i < 100 % workerCount; i++) {
        auto job = queue.dequeue();
        if (job.has_value()) {
            queue.ack(job->id);
            processed++;
        }
    }

    for (auto& worker : workers) {
        worker.join();
    }

    assert(processed == 100);
    assert(queue.queuedCount() == 0);
    assert(queue.inFlightCount() == 0);

    std::cout << "PASS: 100 jobs processed\n";
    std::cout << "Processed: " << processed << "\n";
    std::cout << "Queue remaining: " << queue.queuedCount() << "\n";
}
