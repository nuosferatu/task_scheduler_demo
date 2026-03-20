#pragma once

#include <functional>
#include <memory>
#include <mutex>
#include <stdexcept>
#include <string>
#include <unordered_map>
#include <vector>

namespace scheduler {

class DataHub {
public:
    using OnUpdate = std::function<void(const std::string& key)>;

    void setOnUpdate(OnUpdate cb) {
        std::lock_guard<std::mutex> lock(mu_);
        on_update_ = std::move(cb);
    }

    void put(const std::string& key, std::shared_ptr<void> value) {
        printf("数据 %s 放入 DataHub\n", key.c_str());
        OnUpdate cb;
        {
            std::lock_guard<std::mutex> lock(mu_);
            data_[key] = std::move(value);
            cb = on_update_;
        }
        if (cb) cb(key);
    }

    template <typename T>
    void put(const std::string& key, std::shared_ptr<T> value) {
        put(key, std::static_pointer_cast<void>(std::move(value)));
    }

    std::shared_ptr<void> get(const std::string& key) const {
        std::lock_guard<std::mutex> lock(mu_);
        auto it = data_.find(key);
        if (it == data_.end()) {
            return nullptr;
        }
        return it->second;
    }

    template <typename T>
    std::shared_ptr<T> get(const std::string& key) const {
        auto ptr = get(key);
        if (!ptr) return nullptr;
        return std::static_pointer_cast<T>(ptr);
    }

    bool has(const std::string& key) const {
        std::lock_guard<std::mutex> lock(mu_);
        return data_.count(key) > 0;
    }

    bool hasAll(const std::vector<std::string>& keys) const {
        std::lock_guard<std::mutex> lock(mu_);
        for (const auto& key : keys) {
            if (data_.count(key) == 0) return false;
        }
        return true;
    }

    std::unordered_map<std::string, std::shared_ptr<void>> snapshot() const {
        std::lock_guard<std::mutex> lock(mu_);
        return data_;
    }

private:
    std::unordered_map<std::string, std::shared_ptr<void>> data_;
    mutable std::mutex mu_;
    OnUpdate on_update_;
};

}  // namespace scheduler
