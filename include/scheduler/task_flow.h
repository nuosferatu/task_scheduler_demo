#pragma once

#include <functional>
#include <string>
#include <vector>

#include "scheduler/data_hub.h"
#include "scheduler/types.h"

namespace scheduler {

struct TaskNodeTemplate {
    std::string task_id;
    std::string task_type;
    std::vector<std::string> input_keys;
    std::vector<std::string> output_keys;
    TaskPriority priority = TaskPriority::Normal;
    bool needs_priority_lock = false;
    std::function<void(DataHub&)> executor;
};

struct TaskFlow {
    std::string flow_name;
    std::function<bool(const DataHub&)> should_run;
    std::vector<TaskNodeTemplate> node_templates;
};

}  // namespace scheduler
