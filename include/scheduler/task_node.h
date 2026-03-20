#pragma once

#include <atomic>
#include <functional>
#include <memory>
#include <string>
#include <unordered_map>
#include <vector>

#include "scheduler/data_hub.h"
#include "scheduler/types.h"

namespace scheduler {

// 与 DataHub 交互的任务执行体：由调度器注册到对应 task_type 的 WorkerThread
using TaskNodeExecutor =
    std::function<std::unordered_map<std::string, std::shared_ptr<void>>(
        const DataHub&)>;

// 任务规格（与模板中的静态信息一致），由调度器持有并在多帧、多实例间共享
struct TaskNodeSpec {
    std::string task_type;
    std::vector<std::string> input_keys;
    std::vector<std::string> output_keys;
    TaskPriority priority = TaskPriority::Normal;
    bool needs_priority_lock = false;
};

// 运行时实例：仅实例 id + 状态 + 指向共享规格的指针（不拷贝 keys / 不携带 executor）
struct TaskNode {
    std::string instance_id;
    std::shared_ptr<const TaskNodeSpec> spec;
    std::atomic<TaskStatus> status{TaskStatus::Pending};

    TaskNode() = default;

    TaskNode(std::string instance_id_in,
             std::shared_ptr<const TaskNodeSpec> spec_in)
        : instance_id(std::move(instance_id_in)),
          spec(std::move(spec_in)),
          status(TaskStatus::Pending) {}

    TaskNode(const TaskNode&) = delete;
    TaskNode& operator=(const TaskNode&) = delete;
    TaskNode(TaskNode&&) = default;
    TaskNode& operator=(TaskNode&&) = default;
};

}  // namespace scheduler
