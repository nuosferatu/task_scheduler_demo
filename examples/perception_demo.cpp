#include <chrono>
#include <iostream>
#include <memory>
#include <string>
#include <thread>
#include <vector>

#include "scheduler/scheduler.h"
#include "scheduler/task_flow.h"

using namespace scheduler;

// Simulated data types
struct CameraImage {
    int width = 640, height = 480;
    std::string tag = "raw_camera";
};

struct LidarPoints {
    int num_points = 10000;
    std::string tag = "raw_lidar";
};

struct PreprocessedImage {
    std::string tag = "preprocessed";
};

struct DetectionResult {
    int num_objects = 0;
    std::string tag;
};

struct FusionResult {
    std::string summary;
};

static void simulateWork(const std::string& name, int ms) {
    std::cout << "  [" << name << "] started\n";
    std::this_thread::sleep_for(std::chrono::milliseconds(ms));
    std::cout << "  [" << name << "] finished (" << ms << "ms)\n";
}

// ─── Task Flow 1: Camera obstacle detection ───
// camera_image -> preprocess -> inference -> postprocess_det
static TaskFlow buildCameraDetectionFlow() {
    TaskFlow flow;
    flow.flow_name = "camera_obstacle_detection";
    flow.should_run = [](const DataHub& hub) {
        return hub.has("camera_image");
    };

    flow.node_templates.push_back(TaskNodeTemplate{
        "preprocess_camera", "preprocess",
        {"camera_image"}, {"preprocessed_image"},
        TaskPriority::Normal, false,
        [](DataHub& hub) {
            simulateWork("preprocess_camera", 30);
            hub.put("preprocessed_image",
                    std::make_shared<PreprocessedImage>());
        }
    });

    flow.node_templates.push_back(TaskNodeTemplate{
        "infer_obstacle", "inference",
        {"preprocessed_image"}, {"obstacle_raw"},
        TaskPriority::High, true,
        [](DataHub& hub) {
            simulateWork("infer_obstacle", 80);
            auto result = std::make_shared<DetectionResult>();
            result->num_objects = 5;
            result->tag = "obstacles";
            hub.put("obstacle_raw", result);
        }
    });

    flow.node_templates.push_back(TaskNodeTemplate{
        "postprocess_obstacle", "postprocess",
        {"obstacle_raw"}, {"obstacle_result"},
        TaskPriority::Normal, false,
        [](DataHub& hub) {
            simulateWork("postprocess_obstacle", 20);
            auto raw = hub.get<DetectionResult>("obstacle_raw");
            auto result = std::make_shared<DetectionResult>();
            result->num_objects = raw->num_objects;
            result->tag = "obstacle_filtered";
            hub.put("obstacle_result", result);
        }
    });

    return flow;
}

// ─── Task Flow 2: Lidar SLAM localization ───
// lidar_points -> preprocess_lidar -> infer_slam -> postprocess_slam
static TaskFlow buildLidarSlamFlow() {
    TaskFlow flow;
    flow.flow_name = "lidar_slam";
    flow.should_run = [](const DataHub& hub) {
        return hub.has("lidar_points");
    };

    flow.node_templates.push_back(TaskNodeTemplate{
        "preprocess_lidar", "preprocess",
        {"lidar_points"}, {"filtered_points"},
        TaskPriority::Normal, false,
        [](DataHub& hub) {
            simulateWork("preprocess_lidar", 25);
            hub.put("filtered_points",
                    std::make_shared<LidarPoints>());
        }
    });

    flow.node_templates.push_back(TaskNodeTemplate{
        "infer_slam", "inference",
        {"filtered_points"}, {"slam_raw"},
        TaskPriority::Normal, false,
        [](DataHub& hub) {
            simulateWork("infer_slam", 60);
            auto result = std::make_shared<DetectionResult>();
            result->tag = "slam_pose";
            hub.put("slam_raw", result);
        }
    });

    flow.node_templates.push_back(TaskNodeTemplate{
        "postprocess_slam", "postprocess",
        {"slam_raw"}, {"slam_result"},
        TaskPriority::Normal, false,
        [](DataHub& hub) {
            simulateWork("postprocess_slam", 15);
            hub.put("slam_result",
                    std::make_shared<DetectionResult>(
                        DetectionResult{0, "slam_final"}));
        }
    });

    return flow;
}

// ─── Task Flow 3: Fusion (depends on both detection + slam results) ───
static TaskFlow buildFusionFlow() {
    TaskFlow flow;
    flow.flow_name = "sensor_fusion";
    flow.should_run = [](const DataHub& hub) {
        return hub.has("camera_image") && hub.has("lidar_points");
    };

    flow.node_templates.push_back(TaskNodeTemplate{
        "fusion_task", "fusion",
        {"obstacle_result", "slam_result"}, {"fusion_result"},
        TaskPriority::Low, false,
        [](DataHub& hub) {
            simulateWork("fusion_task", 40);
            auto det = hub.get<DetectionResult>("obstacle_result");
            auto slam = hub.get<DetectionResult>("slam_result");
            auto result = std::make_shared<FusionResult>();
            result->summary = "fused: " + std::to_string(det->num_objects)
                              + " obstacles + " + slam->tag;
            hub.put("fusion_result", result);
        }
    });

    return flow;
}

int main() {
    std::cout << "=== Perception Task Scheduler Demo ===\n\n";

    Scheduler sched;

    sched.registerWorker("preprocess");
    sched.registerWorker("inference");
    sched.registerWorker("postprocess");
    sched.registerWorker("fusion");

    sched.registerTaskFlow(buildCameraDetectionFlow());
    sched.registerTaskFlow(buildLidarSlamFlow());
    sched.registerTaskFlow(buildFusionFlow());

    sched.start();

    // Simulate frame 1: both camera + lidar arrive simultaneously
    std::cout << "--- Frame 1: Camera + Lidar ---\n";
    auto cam = std::make_shared<CameraImage>();
    auto lidar = std::make_shared<LidarPoints>();

    // 对感兴趣的中间结果先订阅 future
    auto f_obstacle =
        sched.waitForData(1, "obstacle_result");   // 检测结果
    auto f_fusion =
        sched.waitForData(1, "fusion_result");     // 融合结果

    // 第一份传感器数据创建帧；第二份加入同一帧
    auto frame1_future = sched.onSensorData(
        1, "camera_image", std::static_pointer_cast<void>(cam));
    sched.onSensorData(1, "lidar_points",
                       std::static_pointer_cast<void>(lidar));

    // 业务线程异步处理：等到各自需要的 key 出现就发布
    std::thread biz_thread1([f_obstacle, f_fusion, frame1_future]() {
        std::cout << "BizThread1 waiting obstacle_result...\n";
        auto obstacle_any = f_obstacle.get();
        auto obstacle = std::static_pointer_cast<DetectionResult>(obstacle_any);
        std::cout << "[BizThread1] obstacle_result ready: "
                  << obstacle->tag << ", objects=" << obstacle->num_objects
                  << "\n";

        std::cout << "BizThread1 waiting fusion_result...\n";
        auto fusion_any = f_fusion.get();
        auto fusion = std::static_pointer_cast<FusionResult>(fusion_any);
        std::cout << "[BizThread1] fusion_result ready: "
                  << fusion->summary << "\n";

        // 如仍需最终帧上下文快照，可以再等整帧结束
        auto frame_result = frame1_future.get();
        std::cout << "[BizThread1] frame1 done, success="
                  << frame_result.success << "\n";
    });

    // Simulate frame 2: camera only
    std::cout << "\n--- Frame 2: Camera Only ---\n";
    auto cam2 = std::make_shared<CameraImage>();

    auto f_obstacle2 =
        sched.waitForData(2, "obstacle_result");
    auto frame2_future = sched.onSensorData(
        2, "camera_image", std::static_pointer_cast<void>(cam2));

    std::thread biz_thread2([f_obstacle2, frame2_future]() {
        std::cout << "BizThread2 waiting obstacle_result(frame2)...\n";
        auto obstacle_any = f_obstacle2.get();
        auto obstacle = std::static_pointer_cast<DetectionResult>(obstacle_any);
        std::cout << "[BizThread2] obstacle_result(frame2): "
                  << obstacle->tag << ", objects=" << obstacle->num_objects
                  << "\n";

        auto frame_result = frame2_future.get();
        std::cout << "[BizThread2] frame2 done, success="
                  << frame_result.success << "\n";
    });

    // 主线程不阻塞业务，只在退出前 join
    biz_thread1.join();
    biz_thread2.join();

    sched.stop();
    std::cout << "\n=== Demo finished ===\n";
    return 0;
}
