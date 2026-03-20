#include "scheduler/scheduler.h"

namespace scheduler {

Scheduler::Scheduler() = default;

Scheduler::~Scheduler() {
    stop();
}

void Scheduler::registerTaskFlow(TaskFlow flow) {
    RegisteredTaskFlow reg;
    reg.flow_name = std::move(flow.flow_name);
    reg.should_run = std::move(flow.should_run);

    for (auto& tmpl : flow.node_templates) {
        if (workers_.find(tmpl.task_type) == workers_.end()) {
            registerWorker(tmpl.task_type);
        }
        workers_.at(tmpl.task_type)
            ->registerExecutorIfUnset(std::move(tmpl.executor));

        reg.node_specs.push_back(std::make_shared<const TaskNodeSpec>(
            TaskNodeSpec{tmpl.task_type,
                         tmpl.input_keys,
                         tmpl.output_keys,
                         tmpl.priority,
                         tmpl.needs_priority_lock}));
    }

    for (auto& sub : flow.on_data_ready) {
        DataReadyHandler h;
        h.key = std::move(sub.data_key);
        h.callback = std::move(sub.on_ready);
        data_ready_handlers_.push_back(std::move(h));
    }

    registered_flows_.push_back(std::move(reg));
}

void Scheduler::registerWorker(const std::string& task_type) {
    auto callback = [this](uint64_t frame_id, const std::string& instance_id) {
        onTaskCompleted(frame_id, instance_id);
    };
    auto worker = std::make_unique<WorkerThread>(task_type, callback);
    workers_.emplace(task_type, std::move(worker));
    printf("注册工作线程 %s\n", task_type.c_str());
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

void Scheduler::onSensorData(uint64_t frame_id,
                             const std::string& data_key,
                             std::shared_ptr<void> data) {
    auto ctx = getOrCreateFrame(frame_id);
    ctx->data_hub.put(data_key, std::move(data));
}

void Scheduler::instantiateFlowsForFrame(uint64_t frame_id) {
    auto ctx = getOrCreateFrame(frame_id);
    instantiateFlows(ctx);
    checkAndDispatch(frame_id);
}

void Scheduler::checkAndDispatch(uint64_t frame_id) {
    printf("检查第 %lu 帧的任务节点就绪情况...\n", frame_id);
    auto ctx = getFrame(frame_id);
    if (!ctx) return;

    auto ready_tasks = ctx->getReadyTasks();
    printf("检查到第 %lu 帧的 %zu 个就绪任务\n", frame_id, ready_tasks.size());
    for (auto& node : ready_tasks) {
        auto it = workers_.find(node->spec->task_type);
        if (it != workers_.end()) {
            printf("分发第 %lu 帧的任务 %s (type=%s) 到工作线程 %s\n",
                   frame_id,
                   node->instance_id.c_str(),
                   node->spec->task_type.c_str(),
                   it->second->taskType().c_str());
            it->second->enqueue(ctx, node);
        }
    }
}

void Scheduler::onTaskCompleted(uint64_t frame_id,
                                const std::string& instance_id) {
    auto ctx = getFrame(frame_id);
    if (!ctx) return;

    ctx->markCompleted(instance_id);

    if (ctx->allCompleted()) {
        removeFrame(frame_id);
    } else {
        checkAndDispatch(frame_id);
    }
}

std::shared_ptr<FrameContext> Scheduler::getOrCreateFrame(uint64_t frame_id) {
    std::lock_guard<std::mutex> lock(frames_mu_);
    auto it = frames_.find(frame_id);
    if (it != frames_.end()) return it->second;
    printf("创建第 %lu 帧上下文\n", frame_id);
    auto ctx = std::make_shared<FrameContext>(frame_id);
    std::weak_ptr<FrameContext> weak_ctx = ctx;
    ctx->data_hub.setOnUpdate(
        [this, frame_id, weak_ctx](const std::string& key) {
            if (auto sctx = weak_ctx.lock()) {
                invokeDataReadyCallbacks(frame_id, key, *sctx);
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

void Scheduler::invokeDataReadyCallbacks(uint64_t frame_id,
                                         const std::string& key,
                                         FrameContext& ctx) {
    for (const auto& h : data_ready_handlers_) {
        if (h.key != key || !h.callback) continue;
        try {
            h.callback(frame_id, ctx.data_hub);
        } catch (...) {
            // 业务回调异常不扩散，避免打断调度；可在此处打日志
        }
    }
}

void Scheduler::instantiateFlows(std::shared_ptr<FrameContext> ctx) {
    for (const auto& flow : registered_flows_) {
        if (!flow.should_run || flow.should_run(ctx->data_hub)) {
            printf("实例化第 %lu 帧的任务流 %s\n", ctx->frame_id,
                   flow.flow_name.c_str());
            for (size_t i = 0; i < flow.node_specs.size(); ++i) {
                const auto& spec = flow.node_specs[i];
                std::string instance_id = flow.flow_name + "/" + spec->task_type
                                          + "#" + std::to_string(i);
                auto node =
                    std::make_shared<TaskNode>(std::move(instance_id), spec);
                printf("添加第 %lu 帧的任务节点 %s (type=%s)\n",
                       ctx->frame_id,
                       node->instance_id.c_str(),
                       spec->task_type.c_str());
                ctx->addTaskNode(std::move(node));
            }
        }
    }
}

}  // namespace scheduler
