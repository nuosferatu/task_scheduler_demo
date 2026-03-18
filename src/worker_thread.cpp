#include "scheduler/worker_thread.h"

#include <mutex>
#include <utility>

namespace scheduler {

WorkerThread::WorkerThread(std::string task_type,
                           TaskCompletedCallback on_completed)
    : task_type_(std::move(task_type)),
      on_completed_(std::move(on_completed)) {}

WorkerThread::~WorkerThread() {
    stop();
}

void WorkerThread::start() {
    thread_ = std::thread(&WorkerThread::run, this);
}

void WorkerThread::stop() {
    queue_.shutdown();
    if (thread_.joinable()) {
        thread_.join();
    }
}

void WorkerThread::enqueue(std::shared_ptr<FrameContext> ctx,
                           std::shared_ptr<TaskNode> node) {
    queue_.push(WorkItem{std::move(ctx), std::move(node)});
}

void WorkerThread::run() {
    while (true) {
        WorkItem item = queue_.pop();
        if (!item) break;

        auto& ctx = item.ctx;
        auto& node = item.node;

        node->status.store(TaskStatus::Running, std::memory_order_release);

        try {
            if (node->needs_priority_lock) {
                std::lock_guard<std::mutex> lock(ctx->priority_mutex);
                node->execute(ctx->data_hub);
            } else {
                node->execute(ctx->data_hub);
            }
            node->status.store(TaskStatus::Completed, std::memory_order_release);
        } catch (...) {
            node->status.store(TaskStatus::Failed, std::memory_order_release);
        }

        if (on_completed_) {
            on_completed_(ctx->frame_id, node->task_id);
        }
    }
}

}  // namespace scheduler
