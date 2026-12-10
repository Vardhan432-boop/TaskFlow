
#include "../broker/include/Queue.h"
#include <cassert>
#include <iostream>

// Test 1: Enqueue and dequeue
void test_enqueue_dequeue() {
    JobQueue queue;

    Job job{"1", "text_processing", "Hello"};

    queue.enqueue(job);

    assert(queue.queuedCount() == 1);

    auto received = queue.dequeue();

    assert(received.has_value());
    assert(received->id == "1");
    assert(received->payload == "Hello");
    assert(received->attempts == 1);

    assert(queue.queuedCount() == 0);
    assert(queue.inFlightCount() == 1);

    std::cout << "PASS: Enqueue and dequeue\n";
}

// Test 2: ACK removes job from in-flight
void test_ack() {
    JobQueue queue;

    queue.enqueue({"2", "text_processing", "Test"});

    auto job = queue.dequeue();

    assert(job.has_value());
    assert(queue.inFlightCount() == 1);

    bool result = queue.ack("2");

    assert(result == true);
    assert(queue.inFlightCount() == 0);

    std::cout << "PASS: ACK\n";
}

// Test 3: NACK requeues the job
void test_nack_requeue() {
    JobQueue queue;

    queue.enqueue({"3", "text_processing", "Test"});

    auto job = queue.dequeue();

    assert(job->attempts == 1);

    std::string result = queue.nack("3");

    assert(result == "REQUEUED");
    assert(queue.queuedCount() == 1);
    assert(queue.inFlightCount() == 0);

    std::cout << "PASS: NACK and requeue\n";
}

// Test 4: Three failed attempts move job to DLQ
void test_dead_letter_queue() {
    JobQueue queue;

    queue.enqueue({"4", "invalid_type", "Test"});

    for (int attempt = 1; attempt <= 3; attempt++) {
        auto job = queue.dequeue();

        assert(job.has_value());
        assert(job->attempts == attempt);

        std::string result = queue.nack("4");

        if (attempt < 3) {
            assert(result == "REQUEUED");
        } else {
            assert(result == "DLQ");
        }
    }

    assert(queue.queuedCount() == 0);
    assert(queue.inFlightCount() == 0);
    assert(queue.deadLetterCount() == 1);

    std::cout << "PASS: Dead Letter Queue\n";
}

int main() {
    test_enqueue_dequeue();
    test_ack();
    test_nack_requeue();
    test_dead_letter_queue();

    std::cout << "\nAll queue tests passed!\n";

    return 0;
}
