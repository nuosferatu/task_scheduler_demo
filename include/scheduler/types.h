#pragma once

#include <cstdint>
#include <memory>
#include <string>
#include <unordered_map>

namespace scheduler {

enum class TaskStatus {
    Pending,
    Ready,
    Running,
    Completed,
    Failed
};

enum class TaskPriority : int {
    High = 0,
    Normal = 1,
    Low = 2
};

struct FrameResult {
    uint64_t frame_id = 0;
    bool success = false;
    std::unordered_map<std::string, std::shared_ptr<void>> outputs;
};

}  // namespace scheduler
