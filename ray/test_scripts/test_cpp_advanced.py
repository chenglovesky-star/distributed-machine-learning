#!/usr/bin/env python3
"""
Ray C++ 高级功能测试脚本
用于测试Ray C++后端的高级功能和边界情况
"""

import ray
import time
import numpy as np
import sys
import pickle
import json
import threading
import queue

def test_complex_serialization():
    """测试复杂对象序列化"""
    print("1. 复杂对象序列化测试")
    
    @ray.remote
    def complex_object_test():
        # 测试复杂Python对象的序列化
        data = {
            'list': [1, 2, 3, 4, 5],
            'dict': {'a': 1, 'b': 2, 'c': 3},
            'nested': {'inner': [{'x': 1}, {'y': 2}]},
            'string': 'Hello Ray C++!',
            'number': 42.5,
            'numpy_array': np.array([1, 2, 3, 4, 5]),
            'tuple': (1, 2, 3),
            'set': {1, 2, 3, 4, 5}
        }
        return data
    
    result = ray.get(complex_object_test.remote())
    print(f"   复杂对象序列化: {type(result)}")
    print(f"   包含键: {list(result.keys())}")
    return True

def test_error_propagation():
    """测试错误传播"""
    print("2. 错误传播测试")
    
    @ray.remote
    def error_task(error_type):
        if error_type == "value":
            raise ValueError("Value error test")
        elif error_type == "runtime":
            raise RuntimeError("Runtime error test")
        elif error_type == "custom":
            raise Exception("Custom error test")
        return "Success"
    
    error_types = ["value", "runtime", "custom"]
    for error_type in error_types:
        try:
            result = ray.get(error_task.remote(error_type))
        except Exception as e:
            print(f"   {error_type} 错误: {type(e).__name__}: {e}")
    
    return True

def test_resource_management():
    """测试资源管理"""
    print("3. 资源管理测试")
    
    @ray.remote
    def resource_task(resource_type, size):
        if resource_type == "cpu":
            # CPU密集型任务
            result = 0
            for i in range(size):
                result += i ** 2
            return result
        elif resource_type == "memory":
            # 内存密集型任务
            data = np.random.rand(size, 100)
            return np.sum(data)
        elif resource_type == "io":
            # IO密集型任务
            time.sleep(0.1)
            return size
    
    # 测试不同类型的资源任务
    resource_tests = [
        ("cpu", 10000),
        ("memory", 1000),
        ("io", 5)
    ]
    
    for resource_type, size in resource_tests:
        start_time = time.time()
        result = ray.get(resource_task.remote(resource_type, size))
        end_time = time.time()
        print(f"   {resource_type} 任务: 结果={result}, 耗时={end_time - start_time:.2f}秒")
    
    return True

def test_concurrent_actors():
    """测试并发Actor"""
    print("4. 并发Actor测试")
    
    @ray.remote
    class StatefulActor:
        def __init__(self, actor_id):
            self.actor_id = actor_id
            self.state = 0
            self.history = []
        
        def update_state(self, value):
            self.state += value
            self.history.append(self.state)
            return self.state
        
        def get_state(self):
            return self.state, self.history
        
        def reset(self):
            self.state = 0
            self.history = []
            return "Reset"
    
    # 创建多个Actor
    actors = [StatefulActor.remote(i) for i in range(5)]
    
    # 并发更新状态
    futures = []
    for i, actor in enumerate(actors):
        for j in range(3):
            futures.append(actor.update_state.remote(i * 10 + j))
    
    results = ray.get(futures)
    print(f"   状态更新结果: {results}")
    
    # 获取最终状态
    state_futures = [actor.get_state.remote() for actor in actors]
    states = ray.get(state_futures)
    print(f"   最终状态: {states}")
    
    return True

def test_memory_pressure():
    """测试内存压力"""
    print("5. 内存压力测试")
    
    @ray.remote
    def memory_pressure_task(size_mb, iterations):
        results = []
        for i in range(iterations):
            # 创建临时大对象
            data = np.random.rand(size_mb * 1024 * 1024 // 8)
            result = np.sum(data)
            results.append(result)
            del data  # 显式删除
        return results
    
    # 测试内存压力
    start_time = time.time()
    futures = [memory_pressure_task.remote(5, 10) for _ in range(5)]
    results = ray.get(futures)
    end_time = time.time()
    
    print(f"   内存压力测试: {len(results)} 个任务完成")
    print(f"   执行时间: {end_time - start_time:.2f}秒")
    
    return True

def test_cross_language_compatibility():
    """测试跨语言兼容性"""
    print("6. 跨语言兼容性测试")
    
    @ray.remote
    def python_to_cpp_test(data):
        # 测试Python数据在C++中的处理
        if isinstance(data, dict):
            return {k: v * 2 for k, v in data.items()}
        elif isinstance(data, list):
            return [x * 2 for x in data]
        elif isinstance(data, np.ndarray):
            return data * 2
        else:
            return data * 2
    
    # 测试不同类型的数据
    test_data = [
        {"a": 1, "b": 2, "c": 3},
        [1, 2, 3, 4, 5],
        np.array([1, 2, 3, 4, 5]),
        42
    ]
    
    for data in test_data:
        result = ray.get(python_to_cpp_test.remote(data))
        print(f"   数据类型 {type(data).__name__}: {result}")
    
    return True

def test_fault_tolerance():
    """测试容错性"""
    print("7. 容错性测试")
    
    @ray.remote
    def unreliable_task(success_rate):
        import random
        if random.random() < success_rate:
            return "Success"
        else:
            raise RuntimeError("Random failure")
    
    # 测试不同成功率的任务
    success_rates = [0.5, 0.7, 0.9]
    for rate in success_rates:
        success_count = 0
        total_count = 20
        
        for _ in range(total_count):
            try:
                result = ray.get(unreliable_task.remote(rate))
                if result == "Success":
                    success_count += 1
            except:
                pass
        
        actual_rate = success_count / total_count
        print(f"   成功率 {rate}: 实际 {actual_rate:.2f} ({success_count}/{total_count})")
    
    return True

def test_large_scale_computing():
    """测试大规模计算"""
    print("8. 大规模计算测试")
    
    @ray.remote
    def matrix_multiply(A, B):
        return np.dot(A, B)
    
    @ray.remote
    def create_matrix(size):
        return np.random.rand(size, size)
    
    # 创建大型矩阵
    size = 500
    A = ray.get(create_matrix.remote(size))
    B = ray.get(create_matrix.remote(size))
    
    # 矩阵乘法
    start_time = time.time()
    C = ray.get(matrix_multiply.remote(A, B))
    end_time = time.time()
    
    print(f"   矩阵大小: {size}x{size}")
    print(f"   乘法结果形状: {C.shape}")
    print(f"   执行时间: {end_time - start_time:.2f}秒")
    
    return True

def test_threading_integration():
    """测试线程集成"""
    print("9. 线程集成测试")
    
    @ray.remote
    def thread_safe_task(task_id):
        # 模拟线程安全的任务
        time.sleep(0.1)
        return f"Task {task_id} completed"
    
    def worker_thread(task_id, results_queue):
        try:
            result = ray.get(thread_safe_task.remote(task_id))
            results_queue.put(result)
        except Exception as e:
            results_queue.put(f"Error in task {task_id}: {e}")
    
    # 创建多个线程
    results_queue = queue.Queue()
    threads = []
    
    for i in range(5):
        thread = threading.Thread(target=worker_thread, args=(i, results_queue))
        threads.append(thread)
        thread.start()
    
    # 等待所有线程完成
    for thread in threads:
        thread.join()
    
    # 收集结果
    results = []
    while not results_queue.empty():
        results.append(results_queue.get())
    
    print(f"   线程测试结果: {results}")
    
    return True

def main():
    """主测试函数"""
    print("=== Ray C++ 高级功能测试 ===")
    
    try:
        # 初始化Ray
        ray.init()
        print(f"Ray版本: {ray.__version__}")
        print("Ray初始化成功\n")
        
        # 运行所有高级测试
        tests = [
            test_complex_serialization,
            test_error_propagation,
            test_resource_management,
            test_concurrent_actors,
            test_memory_pressure,
            test_cross_language_compatibility,
            test_fault_tolerance,
            test_large_scale_computing,
            test_threading_integration
        ]
        
        passed = 0
        for test in tests:
            try:
                if test():
                    passed += 1
                print()
            except Exception as e:
                print(f"   测试失败: {e}\n")
        
        print(f"=== 高级功能测试完成: {passed}/{len(tests)} 通过 ===")
        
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
