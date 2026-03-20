#pragma once

#include <functional>
#include <string>
#include <vector>

#include "scheduler/data_hub.h"
#include "scheduler/task_node.h"
#include "scheduler/types.h"

namespace scheduler {

// 当某一帧的 DataHub 中首次出现（或更新）指定 key 时，由调度器调用（无需 promise/future）
// 注意：回调在与 put 相同的线程上执行（通常为 Worker 线程），若需耗时 IO 请自行投递到业务线程池
struct DataReadySubscription {
    std::string data_key;
    std::function<void(uint64_t frame_id, DataHub& hub)> on_ready;
};

// 注册任务流时的节点模板：规格字段 + 执行体（执行体在注册时交给对应 WorkerThread）
struct TaskNodeTemplate {
    std::string task_type;
    std::vector<std::string> input_keys;
    std::vector<std::string> output_keys;
    TaskPriority priority = TaskPriority::Normal;
    bool needs_priority_lock = false;
    TaskNodeExecutor executor;
};

struct TaskFlow {
    std::string flow_name;
    std::function<bool(const DataHub&)> should_run;
    std::vector<TaskNodeTemplate> node_templates;
    /// 数据就绪回调：注册后对所有帧生效；key 与任务输出 key 一致即可
    std::vector<DataReadySubscription> on_data_ready;
};

}  // namespace scheduler
