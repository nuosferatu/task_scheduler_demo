#pragma once

#include <cstdint>
#include <functional>
#include <memory>
#include <mutex>
#include <string>
#include <unordered_map>
#include <vector>

#include "scheduler/frame_context.h"
#include "scheduler/task_flow.h"
#include "scheduler/types.h"
#include "scheduler/worker_thread.h"

namespace scheduler {

struct DataReadyHandler {
    std::string key;
    std::function<void(uint64_t frame_id, DataHub& hub)> callback;
};

// 注册后的任务流：仅保留 flow 元数据 + 共享的节点规格（执行体已下发到 WorkerThread）
struct RegisteredTaskFlow {
    std::string flow_name;
    std::function<bool(const DataHub&)> should_run;
    std::vector<std::shared_ptr<const TaskNodeSpec>> node_specs;
};

class Scheduler {
public:
    Scheduler();
    ~Scheduler();

    Scheduler(const Scheduler&) = delete;
    Scheduler& operator=(const Scheduler&) = delete;

    void registerTaskFlow(TaskFlow flow);
    void registerWorker(const std::string& task_type);

    void start();
    void stop();

    // 传入一帧中的一份原始数据（例如某个传感器的输入），仅写入 DataHub
    // 不自动实例化任务流与派发，由调用方在合适时机显式实例化
    void onSensorData(uint64_t frame_id,
                      const std::string& data_key,
                      std::shared_ptr<void> data);

    // 显式为某一帧实例化所有符合 should_run 的任务流，并触发一次调度
    void instantiateFlowsForFrame(uint64_t frame_id);

    void checkAndDispatch(uint64_t frame_id);
    void onTaskCompleted(uint64_t frame_id, const std::string& instance_id);

private:
    std::shared_ptr<FrameContext> getOrCreateFrame(uint64_t frame_id);
    std::shared_ptr<FrameContext> getFrame(uint64_t frame_id);
    void removeFrame(uint64_t frame_id);
    void instantiateFlows(std::shared_ptr<FrameContext> ctx);
    void invokeDataReadyCallbacks(uint64_t frame_id,
                                  const std::string& key,
                                  FrameContext& ctx);

    std::unordered_map<std::string, std::unique_ptr<WorkerThread>> workers_;
    std::unordered_map<uint64_t, std::shared_ptr<FrameContext>> frames_;
    std::mutex frames_mu_;
    std::vector<RegisteredTaskFlow> registered_flows_;
    std::vector<DataReadyHandler> data_ready_handlers_;
    bool running_ = false;
};

}  // namespace scheduler
