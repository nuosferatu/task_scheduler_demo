#pragma once

#include <atomic>
#include <functional>
#include <string>
#include <vector>

#include "scheduler/data_hub.h"
#include "scheduler/types.h"

namespace scheduler {

struct TaskNode {
    std::string task_id;
    std::string task_type;
    std::vector<std::string> input_keys;
    std::vector<std::string> output_keys;
    TaskPriority priority = TaskPriority::Normal;
    std::atomic<TaskStatus> status{TaskStatus::Pending};
    std::function<void(DataHub&)> execute;
    bool needs_priority_lock = false;

    TaskNode() = default;

    TaskNode(std::string id, std::string type,
             std::vector<std::string> inputs,
             std::vector<std::string> outputs,
             TaskPriority prio, bool lock_required,
             std::function<void(DataHub&)> exec)
        : task_id(std::move(id)),
          task_type(std::move(type)),
          input_keys(std::move(inputs)),
          output_keys(std::move(outputs)),
          priority(prio),
          status(TaskStatus::Pending),
          execute(std::move(exec)),
          needs_priority_lock(lock_required) {}

    TaskNode(const TaskNode&) = delete;
    TaskNode& operator=(const TaskNode&) = delete;
    TaskNode(TaskNode&&) = default;
    TaskNode& operator=(TaskNode&&) = default;
};

}  // namespace scheduler
