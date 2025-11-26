// 开发测试文件 - 用于快速测试源码修改
#include <gtest/gtest.h>
#include <ray/api.h>
#include <iostream>
#include <chrono>

#include "../runtime/task/task_executor.h"
#include "ray/util/logging.h"

using namespace ray;

// 测试日志输出
TEST(DevTest, LoggingTest) {
    std::cout << "=== 开发测试：日志输出 ===" << std::endl;
    
    // 使用Ray的日志系统
    RAY_LOG(INFO) << "这是一个INFO级别的日志";
    RAY_LOG(WARNING) << "这是一个WARNING级别的日志";
    
    // 使用标准输出
    std::cout << "标准输出: 测试日志功能" << std::endl;
    
    SUCCEED();
}

// 测试任务执行器（示例修改）
TEST(DevTest, TaskExecutorTest) {
    std::cout << "=== 开发测试：任务执行器 ===" << std::endl;
    
    // 测试空函数名处理
    try {
        msgpack::sbuffer args;
        msgpack::sbuffer result = ray::internal::TaskExecutionHandler("", {}, nullptr);
        FAIL() << "应该抛出异常";
    } catch (const std::invalid_argument& e) {
        std::cout << "捕获到预期异常: " << e.what() << std::endl;
        SUCCEED();
    }
}

// 性能测试
TEST(DevTest, PerformanceTest) {
    std::cout << "=== 开发测试：性能测试 ===" << std::endl;
    
    auto start = std::chrono::high_resolution_clock::now();
    
    // 执行一些操作
    for (int i = 0; i < 1000; ++i) {
        std::string test_str = "test_" + std::to_string(i);
    }
    
    auto end = std::chrono::high_resolution_clock::now();
    auto duration = std::chrono::duration_cast<std::chrono::microseconds>(end - start);
    
    std::cout << "1000次字符串操作耗时: " << duration.count() << " 微秒" << std::endl;
    
    SUCCEED();
}

// 函数管理器测试
TEST(DevTest, FunctionManagerTest) {
    std::cout << "=== 开发测试：函数管理器 ===" << std::endl;
    
    // 测试函数管理器实例获取
    auto& manager = ray::internal::FunctionManager::Instance();
    
    // 防止编译器警告未使用变量
    (void)manager;
    
    std::cout << "函数管理器实例获取成功" << std::endl;
    
    SUCCEED();
}
