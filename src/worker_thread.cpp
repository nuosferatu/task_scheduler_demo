#include "scheduler/worker_thread.h"

#include <cstdio>
#include <mutex>
#include <stdexcept>
#include <utility>

namespace scheduler {

WorkerThread::WorkerThread(std::string task_type,
                           TaskCompletedCallback on_completed)
    : task_type_(std::move(task_type)),
      on_completed_(std::move(on_completed)) {}

WorkerThread::~WorkerThread() {
    stop();
}

void WorkerThread::registerExecutorIfUnset(TaskNodeExecutor executor) {
    if (!executor) return;
    std::lock_guard<std::mutex> lock(executor_mu_);
    if (!executor_) {
        executor_ = std::move(executor);
    }
    // 已存在则忽略后续（同 task_type 多模板共享同一执行体的设计约定）
}

void WorkerThread::start() {
    printf("工作线程 %s 启动\n", task_type_.c_str());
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
        const auto& spec = *node->spec;

        node->status.store(TaskStatus::Running, std::memory_order_release);

        TaskNodeExecutor exec_copy;
        {
            std::lock_guard<std::mutex> lock(executor_mu_);
            exec_copy = executor_;
        }

        try {
            if (!exec_copy) {
                throw std::runtime_error("WorkerThread " + task_type_
                                         + " has no executor registered");
            }

            std::unordered_map<std::string, std::shared_ptr<void>> outputs;
            if (spec.needs_priority_lock) {
                std::lock_guard<std::mutex> plock(ctx->priority_mutex);
                outputs = exec_copy(ctx->data_hub);
            } else {
                outputs = exec_copy(ctx->data_hub);
            }

            for (const auto& key : spec.output_keys) {
                auto it = outputs.find(key);
                if (it == outputs.end()) {
                    throw std::runtime_error(
                        "Task output missing for key: " + key);
                }
                ctx->data_hub.put(key, it->second);
            }
            node->status.store(TaskStatus::Completed, std::memory_order_release);
        } catch (...) {
            node->status.store(TaskStatus::Failed, std::memory_order_release);
        }

        if (on_completed_) {
            on_completed_(ctx->frame_id, node->instance_id);
        }
    }
}

}  // namespace scheduler
