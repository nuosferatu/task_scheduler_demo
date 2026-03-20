#pragma once

#include <cstdint>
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

}  // namespace scheduler
