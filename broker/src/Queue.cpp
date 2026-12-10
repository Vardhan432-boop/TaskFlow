#include "../include/Queue.h"
#include<iostream>
#include<cstddef>
void JobQueue::enqueue(Job job) {
    mutex.acquire();

    jobs.push(job);

    mutex.release();
    availableJobs.release();
}
std::optional<Job> JobQueue::dequeue() {
    availableJobs.acquire();

    mutex.acquire();

    Job job = jobs.front();
    jobs.pop();
    auto deadline=std::chrono::steady_clock::now()+std::chrono::seconds(10);
    job.attempts++;
    inFlight[job.id]={job,deadline};

    mutex.release();

    return job;
}
int JobQueue::deadLetterCount() {
    mutex.acquire();
    int count = deadLetterQueue.size();
    mutex.release();
    return count;
}
void JobQueue::monitorLeases(){
  while(monitorRunning.load()){
  int count=0;
  mutex.acquire();
  auto it = inFlight.begin();
  while (it != inFlight.end()){
      if (std::chrono::steady_clock::now() >= it->second.deadline) {
          // Access the actual Job
          Job job = it->second.job;
          // Move job back to READY queue
          if(job.attempts<maxRetries){
          jobs.push(job);
          count++;
          }else{
            deadLetterQueue.push(job);
            std::cout << "Lease expired. Job moved to DLQ: "
          << job.id << "\n";
          }
          // Erase returns the next valid iterator
          it = inFlight.erase(it);
      } else {
          ++it;
      }
  }
  mutex.release();
  while(count){
    availableJobs.release();
    count--;
  }
  std::this_thread::sleep_for(std::chrono::seconds(1));
}
}
bool JobQueue::ack(const std::string& job_id){
    mutex.acquire();
    if(inFlight.find(job_id)!=inFlight.end()) {
      inFlight.erase(job_id);
      mutex.release();
      return true;
    }
    mutex.release();
    return false;
}
std::string JobQueue::nack(const std::string& job_id) {
    mutex.acquire();

    if (inFlight.find(job_id) != inFlight.end()) {

        inFlightJob job = inFlight[job_id];
        inFlight.erase(job_id);

        if (job.job.attempts < maxRetries) {
            jobs.push(job.job);
            std::cout << "Retrying job: "
                      << job.job.id
                      << " | Attempt: "
                      << job.job.attempts << "\n";

            mutex.release();
            availableJobs.release();
            return "REQUEUED";
        }
        else {
            deadLetterQueue.push(job.job);

            std::cout << "Job moved to DLQ: "
                      << job.job.id
                      << " | Attempts: "
                      << job.job.attempts << "\n";

            mutex.release();
            return "DLQ";
        }
    }
    mutex.release();
    return "NOT AVAILABLE";
}
void JobQueue::finishProducer() {
    bool lastProducer = false;

    producerMutex.acquire();

    activeProducers--;

    if (activeProducers == 0) {
        lastProducer = true;
    }

    producerMutex.release();

    if (lastProducer) {
        for (int i = 1; i <= totalWorkers; i++) {
            enqueue({
                "STOP_" + std::to_string(i),
                "STOP",
                ""
            });
        }
    }
}
void JobQueue::stopMonitor() {
    monitorRunning.store(false);
}
int JobQueue::clearQueue() {
    mutex.acquire();

    int removed = jobs.size();

    while (!jobs.empty()) {
        jobs.pop();
        availableJobs.try_acquire();
    }

    mutex.release();

    return removed;
}
size_t JobQueue::queuedCount() {
    mutex.acquire();

    size_t count = jobs.size();

    mutex.release();
    return count;
}

size_t JobQueue::inFlightCount() {
    mutex.acquire();

    size_t count = inFlight.size();

    mutex.release();
    return count;
}