#include "scheduler/scheduler.h"

#include <algorithm>
#include <utility>

namespace scheduler {

Scheduler::Scheduler() = default;

Scheduler::~Scheduler() {
    stop();
}

void Scheduler::registerTaskFlow(TaskFlow flow) {
    registered_flows_.push_back(std::move(flow));
}

void Scheduler::registerWorker(const std::string& task_type) {
    auto callback = [this](uint64_t frame_id, const std::string& task_id) {
        onTaskCompleted(frame_id, task_id);
    };
    auto worker = std::make_unique<WorkerThread>(task_type, callback);
    workers_.emplace(task_type, std::move(worker));
}

void Scheduler::start() {
    running_ = true;
    for (auto& [type, worker] : workers_) {
        worker->start();
    }
}

void Scheduler::stop() {
    if (!running_) return;
    running_ = false;
    for (auto& [type, worker] : workers_) {
        worker->stop();
    }
}

std::shared_future<FrameResult> Scheduler::onSensorData(
    uint64_t frame_id, const std::string& data_key,
    std::shared_ptr<void> data) {

    auto ctx = getOrCreateFrame(frame_id);
    ctx->data_hub.put(data_key, std::move(data));
    instantiateFlows(ctx);
    auto future = ctx->getFuture();
    checkAndDispatch(frame_id);
    return future;
}

std::shared_future<std::shared_ptr<void>> Scheduler::waitForData(
    uint64_t frame_id, const std::string& key) {
    auto ctx = getOrCreateFrame(frame_id);
    return ctx->getKeyFuture(key);
}

void Scheduler::checkAndDispatch(uint64_t frame_id) {
    auto ctx = getFrame(frame_id);
    if (!ctx) return;

    auto ready_tasks = ctx->getReadyTasks();
    for (auto& node : ready_tasks) {
        auto it = workers_.find(node->task_type);
        if (it != workers_.end()) {
            it->second->enqueue(ctx, node);
        }
    }
}

void Scheduler::onTaskCompleted(uint64_t frame_id,
                                const std::string& task_id) {
    auto ctx = getFrame(frame_id);
    if (!ctx) return;

    ctx->markCompleted(task_id);

    if (ctx->allCompleted()) {
        FrameResult result;
        result.frame_id = frame_id;
        result.success = true;
        result.outputs = ctx->data_hub.snapshot();
        ctx->fulfillResult(std::move(result));
        removeFrame(frame_id);
    } else {
        checkAndDispatch(frame_id);
    }
}

std::shared_ptr<FrameContext> Scheduler::getOrCreateFrame(uint64_t frame_id) {
    std::lock_guard<std::mutex> lock(frames_mu_);
    auto it = frames_.find(frame_id);
    if (it != frames_.end()) return it->second;
    auto ctx = std::make_shared<FrameContext>(frame_id);
    std::weak_ptr<FrameContext> weak_ctx = ctx;
    ctx->data_hub.setOnUpdate(
        [this, frame_id, weak_ctx](const std::string& key) {
            if (auto sctx = weak_ctx.lock()) {
                sctx->onDataUpdated(key);
            }
            checkAndDispatch(frame_id);
        });
    frames_.emplace(frame_id, ctx);
    return ctx;
}

std::shared_ptr<FrameContext> Scheduler::getFrame(uint64_t frame_id) {
    std::lock_guard<std::mutex> lock(frames_mu_);
    auto it = frames_.find(frame_id);
    if (it == frames_.end()) return nullptr;
    return it->second;
}

void Scheduler::removeFrame(uint64_t frame_id) {
    std::lock_guard<std::mutex> lock(frames_mu_);
    frames_.erase(frame_id);
}

void Scheduler::instantiateFlows(std::shared_ptr<FrameContext> ctx) {
    for (const auto& flow : registered_flows_) {
        if (!flow.should_run || flow.should_run(ctx->data_hub)) {
            for (const auto& tmpl : flow.node_templates) {
                auto node = std::make_shared<TaskNode>(
                    tmpl.task_id, tmpl.task_type,
                    tmpl.input_keys, tmpl.output_keys,
                    tmpl.priority, tmpl.needs_priority_lock,
                    tmpl.executor);
                ctx->addTaskNode(std::move(node));
            }
        }
    }
}

}  // namespace scheduler
