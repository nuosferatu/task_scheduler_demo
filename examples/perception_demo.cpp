#include <chrono>
#include <iostream>
#include <memory>
#include <string>
#include <thread>
#include <vector>

// 演示：流水线跑完前主线程简单等待（也可用计数器/CV 等更精细同步）

#include "scheduler/scheduler.h"
#include "scheduler/task_flow.h"

using namespace scheduler;

struct LeftImage {
    int width = 640, height = 480;
    std::string tag = "left.raw";
};

struct RightImage {
    int width = 640, height = 480;
    std::string tag = "right.raw";
};

struct PreprocessedImage {
    std::string tag = "preprocessed";
};

struct DetectionResult {
    int num_objects = 0;
    std::string tag;
};

struct DisparityResult {
    std::string tag;
    std::shared_ptr<void> disp;
};

struct MasksResult {
    std::string tag;
    std::shared_ptr<void> masks;
};

struct PointCloudResult {
    std::string tag;
    std::shared_ptr<void> pc;
};

struct SegImgResult {
    std::string tag;
    std::shared_ptr<void> seg_img;
};

static void simulateWork(const std::string& name, int ms) {
    std::cout << "  [" << name << "] 开始执行...\n";
    std::this_thread::sleep_for(std::chrono::milliseconds(ms));
    std::cout << "  [" << name << "] 执行完成 (" << ms << "ms)\n";
}

static TaskFlow buildIgevFlow() {
    TaskFlow flow;
    flow.flow_name = "igev_flow";
    flow.should_run = [](const DataHub& hub) {
        return hub.has("left.raw") && hub.has("right.raw");
    };

    flow.node_templates.push_back(TaskNodeTemplate{
        "preprocess",
        {"left.raw", "right.raw"},
        {"left.preprocessed", "right.preprocessed"},
        TaskPriority::Normal,
        false,
        [](const DataHub& /*hub*/) -> std::unordered_map<std::string, std::shared_ptr<void>> {
            simulateWork("preprocess", 3000);
            return {
                {"left.preprocessed", std::make_shared<PreprocessedImage>()},
                {"right.preprocessed", std::make_shared<PreprocessedImage>()}
            };
        }
    });

    flow.node_templates.push_back(TaskNodeTemplate{
        "igev.infer",
        {"left.preprocessed", "right.preprocessed"},
        {"igev.disp"},
        TaskPriority::High, true,
        [](const DataHub& /*hub*/) -> std::unordered_map<std::string, std::shared_ptr<void>> {
            simulateWork("igev.infer", 8000);
            auto result = std::make_shared<DisparityResult>();
            result->tag = "igev.disp";
            return {
                {"igev.disp", result}
            };
        }
    });

    flow.node_templates.push_back(TaskNodeTemplate{
        "igev.postprocess",
        {"igev.disp"},
        {"igev.pc"},
        TaskPriority::Normal, false,
        [](const DataHub& hub) -> std::unordered_map<std::string, std::shared_ptr<void>> {
            simulateWork("igev.postprocess", 2000);
            auto result = std::make_shared<PointCloudResult>();
            result->tag = "igev.pc";
            return {{"igev.pc", result}};
        }
    });

    // 数据就绪即回调（在此模拟发布下游），无需 promise/future 订阅
    flow.on_data_ready.push_back(DataReadySubscription{
        "igev.disp",
        [](uint64_t frame_id, DataHub& hub) {
            auto disp = hub.get<DisparityResult>("igev.disp");
            if (!disp) return;
            std::cout << "[on_data_ready] 帧 " << frame_id
                      << " igev.disp 已就绪 -> 模拟发往下游 (tag=" << disp->tag
                      << ")\n";
        }});
    flow.on_data_ready.push_back(DataReadySubscription{
        "igev.pc",
        [](uint64_t frame_id, DataHub& hub) {
            auto pc = hub.get<PointCloudResult>("igev.pc");
            if (!pc) return;
            std::cout << "[on_data_ready] 帧 " << frame_id
                      << " igev.pc 已就绪 -> 模拟发往下游 (tag=" << pc->tag
                      << ")\n";
        }});

    return flow;
}

static TaskFlow buildYolo11sSegFlow() {
    TaskFlow flow;
    flow.flow_name = "yolo11s_seg-flow";

    flow.should_run = [](const DataHub& hub) {
        return hub.has("left.raw");
    };

    flow.node_templates.push_back(TaskNodeTemplate{
        "preprocess",
        {"left.raw", "right.raw"},
        {"left.preprocessed", "right.preprocessed"},
        TaskPriority::Normal,
        false,
        [](const DataHub& /*hub*/) -> std::unordered_map<std::string, std::shared_ptr<void>> {
            simulateWork("preprocess", 3000);
            return {
                {"left.preprocessed", std::make_shared<PreprocessedImage>()},
                {"right.preprocessed", std::make_shared<PreprocessedImage>()}
            };
        }
    });

    flow.node_templates.push_back(TaskNodeTemplate{
        "yolo11s_seg.infer",
        {"left.preprocessed"},
        {"yolo11s_seg.masks"},
        TaskPriority::Normal,
        true,
        [](const DataHub& /*hub*/) -> std::unordered_map<std::string, std::shared_ptr<void>> {
            simulateWork("yolo11s_seg.infer", 5000);
            auto result = std::make_shared<MasksResult>();
            result->tag = "yolo11s_seg.masks";
            return {
                {"yolo11s_seg.masks", result}
            };
        }
    });

    flow.node_templates.push_back(TaskNodeTemplate{
        "yolo11s_seg.postprocess",
        {"yolo11s_seg.masks"},
        {"yolo11s_seg.seg_img"},
        TaskPriority::Normal,
        false,
        [](const DataHub& hub) -> std::unordered_map<std::string, std::shared_ptr<void>> {
            simulateWork("yolo11s_seg.postprocess", 2000);
            auto result = std::make_shared<SegImgResult>();
            result->tag = "yolo11s_seg.seg_img";
            return {{"yolo11s_seg.seg_img", result}};
        }
    });

    flow.on_data_ready.push_back(DataReadySubscription{
        "yolo11s_seg.seg_img",
        [](uint64_t frame_id, DataHub& hub) {
            auto seg = hub.get<SegImgResult>("yolo11s_seg.seg_img");
            if (!seg) return;
            std::cout << "[on_data_ready] 帧 " << frame_id
                      << " yolo11s_seg.seg_img 已就绪 -> 模拟发往下游 (tag="
                      << seg->tag << ")\n";
        }});

    return flow;
}

int main() {
    std::cout << "=== 感知任务调度器演示 ===\n\n";

    Scheduler sched;

    // 根据注册的任务流中的 task_type 自动创建对应 worker
    sched.registerTaskFlow(buildIgevFlow());
    sched.registerTaskFlow(buildYolo11sSegFlow());

    sched.start();

    std::cout << "收到第 1 帧的传感器数据\n";
    auto left_img = std::make_shared<LeftImage>();
    auto right_img = std::make_shared<RightImage>();

    sched.onSensorData(1, "left.raw", std::static_pointer_cast<void>(left_img));
    sched.onSensorData(1, "right.raw", std::static_pointer_cast<void>(right_img));
    // 所有输入就位后，再显式实例化任务流并触发一次调度
    sched.instantiateFlowsForFrame(1);

    std::cout << "\n收到第 2 帧的传感器数据\n";
    auto left_img2 = std::make_shared<LeftImage>();
    auto right_img2 = std::make_shared<RightImage>();

    sched.onSensorData(2, "left.raw", std::static_pointer_cast<void>(left_img2));
    sched.onSensorData(2, "right.raw", std::static_pointer_cast<void>(right_img2));
    // 第二帧同样在输入全部写入后再实例化任务流
    sched.instantiateFlowsForFrame(2);

    std::cout << "\n等待两帧流水线与 on_data_ready 回调完成（演示用固定延时）...\n";
    std::this_thread::sleep_for(std::chrono::seconds(35));

    sched.stop();
    std::cout << "\n=== 演示结束 ===\n";
    return 0;
}
