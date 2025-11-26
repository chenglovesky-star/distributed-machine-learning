// 高级开发测试文件 - 用于测试复杂功能和性能分析
#include <gtest/gtest.h>
#include <ray/api.h>
#include <iostream>
#include <chrono>
#include <thread>
#include <vector>
#include <memory>
#include <atomic>
#include <iomanip>

#include "../runtime/task/task_executor.h"
#include "ray/util/logging.h"

using namespace ray;

// 高级测试类
class AdvancedDevTest : public ::testing::Test {
protected:
    void SetUp() override {
        std::cout << "🔧 设置测试环境..." << std::endl;
        start_time_ = std::chrono::high_resolution_clock::now();
    }
    
    void TearDown() override {
        auto end_time = std::chrono::high_resolution_clock::now();
        auto duration = std::chrono::duration_cast<std::chrono::milliseconds>(end_time - start_time_);
        std::cout << "⏱️ 测试耗时: " << duration.count() << " 毫秒" << std::endl;
    }
    
private:
    std::chrono::high_resolution_clock::time_point start_time_;
};

// 测试多线程安全性
TEST_F(AdvancedDevTest, ThreadSafetyTest) {
    std::cout << "=== 高级测试：多线程安全性 ===" << std::endl;
    
    const int num_threads = 4;
    const int operations_per_thread = 100;
    std::vector<std::thread> threads;
    std::atomic<int> counter{0};
    
    // 创建多个线程并发访问
    for (int i = 0; i < num_threads; ++i) {
        threads.emplace_back([&counter, i]() {
            for (int j = 0; j < operations_per_thread; ++j) {
                counter.fetch_add(1);
                
                // 模拟一些工作
                std::this_thread::sleep_for(std::chrono::microseconds(1));
                
                // 添加日志来验证我们的修改
                if (j % 50 == 0) {
                    RAY_LOG(INFO) << "线程 " << i << " 执行操作 " << j;
                }
            }
        });
    }
    
    // 等待所有线程完成
    for (auto& t : threads) {
        t.join();
    }
    
    // 验证结果
    int expected = num_threads * operations_per_thread;
    std::cout << "预期操作数: " << expected << ", 实际操作数: " << counter.load() << std::endl;
    EXPECT_EQ(counter.load(), expected);
}

// 测试内存使用和对象生命周期
TEST_F(AdvancedDevTest, MemoryManagementTest) {
    std::cout << "=== 高级测试：内存管理 ===" << std::endl;
    
    // 测试智能指针
    {
        auto ptr = std::make_unique<std::vector<int>>(1000);
        ptr->resize(10000);
        
        std::cout << "分配了 " << ptr->size() << " 个整数的内存" << std::endl;
        RAY_LOG(INFO) << "内存分配测试: 向量大小 = " << ptr->size();
        
        // ptr 会在作用域结束时自动释放
    }
    
    // 测试共享指针
    std::shared_ptr<std::string> shared_str;
    {
        shared_str = std::make_shared<std::string>("Ray C++ 开发测试");
        auto copy = shared_str;
        
        std::cout << "共享指针引用计数: " << shared_str.use_count() << std::endl;
        EXPECT_EQ(shared_str.use_count(), 2);
    }
    
    std::cout << "作用域结束后引用计数: " << shared_str.use_count() << std::endl;
    EXPECT_EQ(shared_str.use_count(), 1);
}

// 测试异常处理和错误恢复
TEST_F(AdvancedDevTest, ExceptionHandlingTest) {
    std::cout << "=== 高级测试：异常处理 ===" << std::endl;
    
    // 测试标准异常
    EXPECT_THROW({
        throw std::runtime_error("模拟运行时错误");
    }, std::runtime_error);
    
    // 测试自定义异常处理
    try {
        msgpack::sbuffer args;
        ray::internal::TaskExecutionHandler("", {}, nullptr);
        FAIL() << "应该抛出异常";
    } catch (const std::invalid_argument& e) {
        std::cout << "成功捕获异常: " << e.what() << std::endl;
        RAY_LOG(INFO) << "异常处理测试通过: " << e.what();
        SUCCEED();
    }
}

// 性能基准测试
TEST_F(AdvancedDevTest, PerformanceBenchmark) {
    std::cout << "=== 高级测试：性能基准 ===" << std::endl;
    
    const int iterations = 10000;
    
    // 测试字符串操作性能
    auto start = std::chrono::high_resolution_clock::now();
    
    std::string result;
    for (int i = 0; i < iterations; ++i) {
        result += "test_" + std::to_string(i) + "_";
    }
    
    auto end = std::chrono::high_resolution_clock::now();
    auto duration = std::chrono::duration_cast<std::chrono::microseconds>(end - start);
    
    std::cout << iterations << " 次字符串拼接耗时: " << duration.count() << " 微秒" << std::endl;
    RAY_LOG(INFO) << "性能测试结果: " << iterations << " 次操作耗时 " << duration.count() << " 微秒";
    
    // 性能断言（假设不超过10ms）
    EXPECT_LT(duration.count(), 10000);
}

// 测试日志系统的不同级别
TEST_F(AdvancedDevTest, LoggingLevelsTest) {
    std::cout << "=== 高级测试：日志级别 ===" << std::endl;
    
    // 测试不同级别的日志
    RAY_LOG(DEBUG) << "调试级别日志 - 详细信息";
    RAY_LOG(INFO) << "信息级别日志 - 一般信息";
    RAY_LOG(WARNING) << "警告级别日志 - 需要注意";
    RAY_LOG(ERROR) << "错误级别日志 - 严重问题";
    
    // 测试条件日志
    bool debug_mode = true;
    if (debug_mode) {
        RAY_LOG(INFO) << "调试模式已启用";
    }
    
    // 测试格式化日志
    int test_value = 42;
    double test_ratio = 3.14159;
    RAY_LOG(INFO) << "格式化测试: 整数=" << test_value << ", 浮点数=" << std::fixed << std::setprecision(2) << test_ratio;
    
    std::cout << "各种日志级别测试完成" << std::endl;
}

// 压力测试
TEST_F(AdvancedDevTest, StressTest) {
    std::cout << "=== 高级测试：压力测试 ===" << std::endl;
    
    const int stress_iterations = 1000;
    std::vector<std::string> test_data;
    test_data.reserve(stress_iterations);
    
    // 生成测试数据
    for (int i = 0; i < stress_iterations; ++i) {
        test_data.push_back("stress_test_data_" + std::to_string(i));
    }
    
    auto start = std::chrono::high_resolution_clock::now();
    
    // 执行压力测试
    int processed = 0;
    for (const auto& data : test_data) {
        if (!data.empty() && data.find("stress") != std::string::npos) {
            processed++;
        }
        
        // 每100次迭代输出一次日志
        if (processed % 100 == 0) {
            RAY_LOG(INFO) << "压力测试进度: " << processed << "/" << stress_iterations;
        }
    }
    
    auto end = std::chrono::high_resolution_clock::now();
    auto duration = std::chrono::duration_cast<std::chrono::milliseconds>(end - start);
    
    std::cout << "压力测试完成: 处理了 " << processed << " 条数据，耗时 " << duration.count() << " 毫秒" << std::endl;
    
    EXPECT_EQ(processed, stress_iterations);
    EXPECT_LT(duration.count(), 1000); // 应该在1秒内完成
}
