#pragma once

#include <condition_variable>
#include <mutex>
#include <optional>
#include <queue>

namespace scheduler {

template <typename T>
class ThreadSafeQueue {
public:
    void push(T item) {
        {
            std::lock_guard<std::mutex> lock(mu_);
            queue_.push(std::move(item));
        }
        cv_.notify_one();
    }

    T pop() {
        std::unique_lock<std::mutex> lock(mu_);
        cv_.wait(lock, [this] { return !queue_.empty() || !active_; });
        if (!active_ && queue_.empty()) {
            return T{};
        }
        T item = std::move(queue_.front());
        queue_.pop();
        return item;
    }

    std::optional<T> tryPop() {
        std::lock_guard<std::mutex> lock(mu_);
        if (queue_.empty()) return std::nullopt;
        T item = std::move(queue_.front());
        queue_.pop();
        return item;
    }

    void shutdown() {
        {
            std::lock_guard<std::mutex> lock(mu_);
            active_ = false;
        }
        cv_.notify_all();
    }

    bool isActive() const {
        std::lock_guard<std::mutex> lock(mu_);
        return active_;
    }

private:
    std::queue<T> queue_;
    mutable std::mutex mu_;
    std::condition_variable cv_;
    bool active_ = true;
};

}  // namespace scheduler
