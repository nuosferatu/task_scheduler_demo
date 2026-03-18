#pragma once

#include <algorithm>
#include <atomic>
#include <cstdint>
#include <future>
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
          pending_count_(0),
          result_future_(result_promise_.get_future().share()) {}

    FrameContext(const FrameContext&) = delete;
    FrameContext& operator=(const FrameContext&) = delete;

    void addTaskNode(std::shared_ptr<TaskNode> node) {
        std::lock_guard<std::mutex> lock(nodes_mu_);
        auto [it, inserted] = task_nodes.try_emplace(node->task_id, node);
        if (inserted) {
            pending_count_.fetch_add(1, std::memory_order_relaxed);
        }
    }

    std::vector<std::shared_ptr<TaskNode>> getReadyTasks() {
        std::lock_guard<std::mutex> lock(nodes_mu_);
        std::vector<std::shared_ptr<TaskNode>> ready;
        for (auto& [id, node] : task_nodes) {
            if (node->status.load(std::memory_order_acquire) == TaskStatus::Pending
                && data_hub.hasAll(node->input_keys)) {
                node->status.store(TaskStatus::Ready, std::memory_order_release);
                ready.push_back(node);
            }
        }
        std::sort(ready.begin(), ready.end(),
                  [](const auto& a, const auto& b) {
                      return static_cast<int>(a->priority) < static_cast<int>(b->priority);
                  });
        return ready;
    }

    void markCompleted(const std::string& task_id) {
        pending_count_.fetch_sub(1, std::memory_order_acq_rel);
    }

    bool allCompleted() const {
        return pending_count_.load(std::memory_order_acquire) <= 0;
    }

    std::shared_future<FrameResult> getFuture() const {
        return result_future_;
    }

    void fulfillResult(FrameResult result) {
        result_promise_.set_value(std::move(result));
    }

    // 针对某个 DataHub key 的 future 订阅（用于中间结果发布）
    std::shared_future<std::shared_ptr<void>> getKeyFuture(
        const std::string& key) {
        {
            std::lock_guard<std::mutex> lock(promises_mu_);
            auto it = key_futures_.find(key);
            if (it != key_futures_.end()) {
                return it->second;
            }
        }

        auto value = data_hub.get(key);

        auto promise =
            std::make_shared<std::promise<std::shared_ptr<void>>>();
        auto future = promise->get_future().share();

        {
            std::lock_guard<std::mutex> lock(promises_mu_);
            key_promises_[key] = promise;
            key_futures_[key] = future;
        }

        if (value) {
            // 如果数据已经存在，立即 fulfill
            try {
                promise->set_value(std::move(value));
            } catch (...) {
                // 多次 set_value 忽略
            }
        }

        return future;
    }

    // DataHub 数据更新时由 Scheduler 回调，用于完成对应 key 的 promise
    void onDataUpdated(const std::string& key) {
        std::shared_ptr<std::promise<std::shared_ptr<void>>> promise;
        {
            std::lock_guard<std::mutex> lock(promises_mu_);
            auto it = key_promises_.find(key);
            if (it != key_promises_.end()) {
                promise = it->second;
            }
        }

        if (promise) {
            auto value = data_hub.get(key);
            if (value) {
                try {
                    promise->set_value(std::move(value));
                } catch (...) {
                    // 已经设置过则忽略
                }
            }
        }
    }

    const uint64_t frame_id;
    DataHub data_hub;
    std::mutex priority_mutex;

private:
    std::unordered_map<std::string, std::shared_ptr<TaskNode>> task_nodes;
    std::mutex nodes_mu_;
    std::atomic<int> pending_count_;
    std::promise<FrameResult> result_promise_;
    std::shared_future<FrameResult> result_future_;
    // 每个 key 的 promise/future，用于业务按 key 订阅感兴趣的数据
    std::unordered_map<std::string,
                       std::shared_ptr<std::promise<std::shared_ptr<void>>>>
        key_promises_;
    std::unordered_map<std::string,
                       std::shared_future<std::shared_ptr<void>>>
        key_futures_;
    std::mutex promises_mu_;
};

}  // namespace scheduler
