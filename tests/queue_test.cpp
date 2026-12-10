
#include "../broker/include/Queue.h"
#include <iostream>
#include <thread>
#include <chrono>

int main() {
    JobQueue q;

    std::cout << "Starting lease monitor...\n";

    std::thread monitorThread(
        &JobQueue::monitorLeases, &q
    );

    std::this_thread::sleep_for(
        std::chrono::seconds(2)
    );

    std::cout << "Requesting monitor shutdown...\n";

    q.stopMonitor();

    monitorThread.join();

    std::cout << "Monitor stopped successfully!\n";

    return 0;
}
