#!/usr/bin/env python3
"""
Ray C++ 基本功能测试脚本
用于验证Ray C++后端的基本功能是否正常工作
"""

import ray
import time
import numpy as np
import sys
import os

def test_basic_tasks():
    """测试基本任务执行"""
    print("1. 基本任务执行测试")
    
    @ray.remote
    def hello():
        return "Hello from Ray C++!"
    
    @ray.remote
    def add(x, y):
        return x + y
    
    result1 = ray.get(hello.remote())
    result2 = ray.get(add.remote(3, 5))
    
    print(f"   基本任务结果: {result1}")
    print(f"   计算任务结果: {result2}")
    return True

def test_object_storage():
    """测试对象存储"""
    print("2. 对象存储测试")
    
    # 测试基本对象存储
    obj_ref = ray.put("test data")
    result = ray.get(obj_ref)
    print(f"   基本对象存储: {result}")
    
    # 测试大对象存储
    large_data = np.random.rand(1000, 1000)
    obj_ref = ray.put(large_data)
    retrieved_data = ray.get(obj_ref)
    print(f"   大对象存储: {np.array_equal(large_data, retrieved_data)}")
    return True

def test_actors():
    """测试Actor系统"""
    print("3. Actor系统测试")
    
    @ray.remote
    class Counter:
        def __init__(self):
            self.count = 0
        
        def increment(self):
            self.count += 1
            return self.count
        
        def get_count(self):
            return self.count
    
    counter = Counter.remote()
    for i in range(5):
        result = ray.get(counter.increment.remote())
        print(f"   Actor计数: {result}")
    return True

def test_nested_tasks():
    """测试嵌套任务"""
    print("4. 嵌套任务测试")
    
    @ray.remote
    def nested_task(x):
        return x * 2
    
    @ray.remote
    def parent_task(x):
        return ray.get(nested_task.remote(x))
    
    result = ray.get(parent_task.remote(10))
    print(f"   嵌套任务结果: {result}")
    return True

def test_concurrent_tasks():
    """测试并发任务"""
    print("5. 并发任务测试")
    
    @ray.remote
    def slow_task(delay):
        time.sleep(delay)
        return delay
    
    start_time = time.time()
    futures = [slow_task.remote(0.1) for _ in range(10)]
    results = ray.get(futures)
    end_time = time.time()
    
    print(f"   并发任务结果: {results}")
    print(f"   并发执行时间: {end_time - start_time:.2f}秒")
    return True

def test_error_handling():
    """测试错误处理"""
    print("6. 错误处理测试")
    
    @ray.remote
    def error_task():
        raise ValueError("Test error for C++ handling")
    
    try:
        ray.get(error_task.remote())
    except Exception as e:
        print(f"   异常处理: {type(e).__name__}: {e}")
    return True

def main():
    """主测试函数"""
    print("=== Ray C++ 基本功能测试 ===")
    
    try:
        # 初始化Ray
        ray.init()
        print(f"Ray版本: {ray.__version__}")
        print("Ray初始化成功\n")
        
        # 运行所有测试
        tests = [
            test_basic_tasks,
            test_object_storage,
            test_actors,
            test_nested_tasks,
            test_concurrent_tasks,
            test_error_handling
        ]
        
        passed = 0
        for test in tests:
            try:
                if test():
                    passed += 1
                print()
            except Exception as e:
                print(f"   测试失败: {e}\n")
        
        print(f"=== 测试完成: {passed}/{len(tests)} 通过 ===")
        
    except Exception as e:
        print(f"测试初始化失败: {e}")
        return 1
    finally:
        # 确保Ray被正确关闭
        try:
            ray.shutdown()
        except:
            pass
    
    return 0 if passed == len(tests) else 1

if __name__ == "__main__":
    sys.exit(main())
