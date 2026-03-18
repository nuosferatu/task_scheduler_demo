#pragma once

#include <cstdint>
#include <future>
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

    std::shared_future<FrameResult> onSensorData(uint64_t frame_id,
                                                  const std::string& data_key,
                                                  std::shared_ptr<void> data);

    // 业务按 key 订阅中间结果或最终结果；同一帧同一 key 可多次订阅，返回 shared_future
    std::shared_future<std::shared_ptr<void>> waitForData(
        uint64_t frame_id, const std::string& key);

    void checkAndDispatch(uint64_t frame_id);
    void onTaskCompleted(uint64_t frame_id, const std::string& task_id);

private:
    std::shared_ptr<FrameContext> getOrCreateFrame(uint64_t frame_id);
    std::shared_ptr<FrameContext> getFrame(uint64_t frame_id);
    void removeFrame(uint64_t frame_id);
    void instantiateFlows(std::shared_ptr<FrameContext> ctx);

    std::unordered_map<std::string, std::unique_ptr<WorkerThread>> workers_;
    std::unordered_map<uint64_t, std::shared_ptr<FrameContext>> frames_;
    std::mutex frames_mu_;
    std::vector<TaskFlow> registered_flows_;
    bool running_ = false;
};

}  // namespace scheduler
