#!/usr/bin/env python3
"""
Ray C++ 性能测试脚本
用于测试Ray C++后端的性能表现
"""

import ray
import time
import numpy as np
import sys
import psutil
import os

def test_cpu_performance():
    """测试CPU性能"""
    print("1. CPU性能测试")
    
    @ray.remote
    def cpu_intensive_task(n):
        result = 0
        for i in range(n):
            result += i ** 2
        return result
    
    # 单线程基准
    start_time = time.time()
    single_result = cpu_intensive_task(100000)
    single_time = time.time() - start_time
    print(f"   单线程执行: {single_result}, 耗时: {single_time:.2f}秒")
    
    # 并发执行
    start_time = time.time()
    futures = [cpu_intensive_task.remote(100000) for _ in range(8)]
    results = ray.get(futures)
    concurrent_time = time.time() - start_time
    print(f"   8线程并发: 耗时: {concurrent_time:.2f}秒")
    print(f"   加速比: {single_time / concurrent_time:.2f}x")
    
    return True

def test_memory_performance():
    """测试内存性能"""
    print("2. 内存性能测试")
    
    @ray.remote
    def memory_task(size_mb):
        data = np.random.rand(size_mb * 1024 * 1024 // 8)
        return len(data)
    
    # 测试不同大小的内存分配
    sizes = [1, 5, 10, 20]  # MB
    for size in sizes:
        start_time = time.time()
        result = ray.get(memory_task.remote(size))
        end_time = time.time()
        print(f"   {size}MB内存分配: {result} 个元素, 耗时: {end_time - start_time:.2f}秒")
    
    return True

def test_serialization_performance():
    """测试序列化性能"""
    print("3. 序列化性能测试")
    
    @ray.remote
    def process_data(data):
        return np.sum(data), np.mean(data), np.std(data)
    
    # 测试不同大小的数据序列化
    sizes = [(100, 100), (1000, 100), (1000, 1000)]
    for rows, cols in sizes:
        data = np.random.rand(rows, cols)
        
        start_time = time.time()
        obj_ref = ray.put(data)
        retrieved_data = ray.get(process_data.remote(obj_ref))
        end_time = time.time()
        
        print(f"   {rows}x{cols} 数据: 耗时: {end_time - start_time:.2f}秒")
    
    return True

def test_distributed_computing():
    """测试分布式计算性能"""
    print("4. 分布式计算性能测试")
    
    @ray.remote
    def map_reduce_task(data_chunk):
        return np.sum(data_chunk)
    
    # 创建测试数据
    data = np.random.rand(10000, 100)
    chunk_size = 1000
    
    # 分割数据
    chunks = [data[i:i+chunk_size] for i in range(0, len(data), chunk_size)]
    
    # 分布式处理
    start_time = time.time()
    futures = [map_reduce_task.remote(chunk) for chunk in chunks]
    results = ray.get(futures)
    total_sum = sum(results)
    end_time = time.time()
    
    print(f"   分布式计算: {len(chunks)} 个块, 总和: {total_sum:.2f}")
    print(f"   处理时间: {end_time - start_time:.2f}秒")
    
    return True

def test_concurrent_actors():
    """测试并发Actor性能"""
    print("5. 并发Actor性能测试")
    
    @ray.remote
    class Worker:
        def __init__(self, worker_id):
            self.worker_id = worker_id
            self.count = 0
        
        def work(self, iterations):
            for _ in range(iterations):
                self.count += 1
            return f"Worker {self.worker_id}: {self.count}"
    
    # 创建多个Actor
    num_workers = 10
    iterations = 1000
    
    start_time = time.time()
    workers = [Worker.remote(i) for i in range(num_workers)]
    futures = [worker.work.remote(iterations) for worker in workers]
    results = ray.get(futures)
    end_time = time.time()
    
    print(f"   {num_workers} 个Actor, 每个 {iterations} 次迭代")
    print(f"   执行时间: {end_time - start_time:.2f}秒")
    print(f"   结果: {results[:3]}...")  # 只显示前3个结果
    
    return True

def test_memory_management():
    """测试内存管理"""
    print("6. 内存管理测试")
    
    @ray.remote
    def memory_intensive_task(size):
        # 创建临时大对象
        temp_data = np.random.rand(size, 100)
        result = np.sum(temp_data)
        del temp_data  # 显式删除
        return result
    
    # 测试内存回收
    initial_memory = psutil.virtual_memory().percent
    print(f"   初始内存使用: {initial_memory:.1f}%")
    
    futures = [memory_intensive_task.remote(1000) for _ in range(20)]
    results = ray.get(futures)
    
    final_memory = psutil.virtual_memory().percent
    print(f"   最终内存使用: {final_memory:.1f}%")
    print(f"   内存变化: {final_memory - initial_memory:.1f}%")
    print(f"   任务完成: {len(results)} 个")
    
    return True

def test_throughput():
    """测试吞吐量"""
    print("7. 吞吐量测试")
    
    @ray.remote
    def simple_task(x):
        return x * 2
    
    # 测试不同并发级别的吞吐量
    concurrency_levels = [1, 4, 8, 16, 32]
    
    for concurrency in concurrency_levels:
        start_time = time.time()
        futures = [simple_task.remote(i) for i in range(concurrency * 100)]
        results = ray.get(futures)
        end_time = time.time()
        
        throughput = len(results) / (end_time - start_time)
        print(f"   并发度 {concurrency}: {throughput:.0f} 任务/秒")
    
    return True

def main():
    """主测试函数"""
    print("=== Ray C++ 性能测试 ===")
    
    try:
        # 初始化Ray
        ray.init()
        print(f"Ray版本: {ray.__version__}")
        print(f"CPU核心数: {ray.cluster_resources().get('CPU', 'Unknown')}")
        print("Ray初始化成功\n")
        
        # 运行所有性能测试
        tests = [
            test_cpu_performance,
            test_memory_performance,
            test_serialization_performance,
            test_distributed_computing,
            test_concurrent_actors,
            test_memory_management,
            test_throughput
        ]
        
        passed = 0
        for test in tests:
            try:
                if test():
                    passed += 1
                print()
            except Exception as e:
                print(f"   测试失败: {e}\n")
        
        print(f"=== 性能测试完成: {passed}/{len(tests)} 通过 ===")
        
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
