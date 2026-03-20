#pragma once

#include <algorithm>
#include <atomic>
#include <cstdint>
#include <memory>
#include <mutex>
#include <string>
#include <unordered_map>
#include <vector>

#include "scheduler/data_hub.h"
#include "scheduler/task_node.h"
#include "scheduler/types.h"

namespace scheduler {

class FrameContext {
public:
    explicit FrameContext(uint64_t id)
        : frame_id(id),
          pending_count_(0) {}

    FrameContext(const FrameContext&) = delete;
    FrameContext& operator=(const FrameContext&) = delete;

    void addTaskNode(std::shared_ptr<TaskNode> node) {
        std::lock_guard<std::mutex> lock(nodes_mu_);
        const std::string& key = node->instance_id;
        if (task_nodes.count(key)) {
            printf("任务节点 %s 已存在\n", key.c_str());
            return;
        }
        task_nodes.emplace(key, std::move(node));
        pending_count_.fetch_add(1, std::memory_order_relaxed);
    }

    std::vector<std::shared_ptr<TaskNode>> getReadyTasks() {
        std::lock_guard<std::mutex> lock(nodes_mu_);
        std::vector<std::shared_ptr<TaskNode>> ready;
        for (auto& [id, node] : task_nodes) {
            if (node->status.load(std::memory_order_acquire) == TaskStatus::Pending
                && data_hub.hasAll(node->spec->input_keys)) {
                node->status.store(TaskStatus::Ready, std::memory_order_release);
                ready.push_back(node);
            }
        }
        std::sort(ready.begin(), ready.end(),
                  [](const auto& a, const auto& b) {
                      return static_cast<int>(a->spec->priority)
                             < static_cast<int>(b->spec->priority);
                  });
        return ready;
    }

    void markCompleted(const std::string& instance_id) {
        (void)instance_id;
        pending_count_.fetch_sub(1, std::memory_order_acq_rel);
    }

    bool allCompleted() const {
        return pending_count_.load(std::memory_order_acquire) <= 0;
    }

    const uint64_t frame_id;
    DataHub data_hub;
    std::mutex priority_mutex;

private:
    std::unordered_map<std::string, std::shared_ptr<TaskNode>> task_nodes;
    std::mutex nodes_mu_;
    std::atomic<int> pending_count_;
};

}  // namespace scheduler
