#pragma once

#include <functional>
#include <memory>
#include <string>
#include <thread>

#include "scheduler/frame_context.h"
#include "scheduler/task_node.h"
#include "scheduler/thread_safe_queue.h"

namespace scheduler {

struct WorkItem {
    std::shared_ptr<FrameContext> ctx;
    std::shared_ptr<TaskNode> node;

    explicit operator bool() const { return ctx && node; }
};

using TaskCompletedCallback =
    std::function<void(uint64_t frame_id, const std::string& task_id)>;

class WorkerThread {
public:
    explicit WorkerThread(std::string task_type,
                          TaskCompletedCallback on_completed);
    ~WorkerThread();

    WorkerThread(const WorkerThread&) = delete;
    WorkerThread& operator=(const WorkerThread&) = delete;

    void start();
    void stop();
    void enqueue(std::shared_ptr<FrameContext> ctx,
                 std::shared_ptr<TaskNode> node);

    const std::string& taskType() const { return task_type_; }

private:
    void run();

    std::string task_type_;
    ThreadSafeQueue<WorkItem> queue_;
    std::thread thread_;
    TaskCompletedCallback on_completed_;
};

}  // namespace scheduler
