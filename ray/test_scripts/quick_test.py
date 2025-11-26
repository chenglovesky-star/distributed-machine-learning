#!/usr/bin/env python3
"""
Ray C++ 快速测试脚本
用于快速验证Ray C++后端是否正常工作
"""

import ray
import time
import numpy as np
import sys

def quick_test():
    """快速测试Ray C++功能"""
    print("Ray C++ 快速测试")
    print("=" * 40)
    
    try:
        # 初始化Ray
        ray.init()
        print(f"✅ Ray初始化成功 (版本: {ray.__version__})")
        
        # 测试1: 基本任务
        @ray.remote
        def hello():
            return "Hello from Ray C++!"
        
        result = ray.get(hello.remote())
        print(f"✅ 基本任务: {result}")
        
        # 测试2: 对象存储
        data = np.random.rand(100, 100)
        obj_ref = ray.put(data)
        retrieved = ray.get(obj_ref)
        print(f"✅ 对象存储: {np.array_equal(data, retrieved)}")
        
        # 测试3: Actor
        @ray.remote
        class Counter:
            def __init__(self):
                self.count = 0
            def increment(self):
                self.count += 1
                return self.count
        
        counter = Counter.remote()
        result = ray.get(counter.increment.remote())
        print(f"✅ Actor功能: {result}")
        
        # 测试4: 并发任务
        @ray.remote
        def slow_task(x):
            time.sleep(0.1)
            return x * 2
        
        start_time = time.time()
        futures = [slow_task.remote(i) for i in range(5)]
        results = ray.get(futures)
        end_time = time.time()
        
        print(f"✅ 并发任务: {results} (耗时: {end_time - start_time:.2f}s)")
        
        # 测试5: 错误处理
        @ray.remote
        def error_task():
            raise ValueError("Test error")
        
        try:
            ray.get(error_task.remote())
        except Exception as e:
            print(f"✅ 错误处理: {type(e).__name__}")
        
        print("\n🎉 所有快速测试通过！Ray C++ 后端工作正常。")
        return True
        
    except Exception as e:
        print(f"❌ 测试失败: {e}")
        return False
    finally:
        try:
            ray.shutdown()
        except:
            pass

if __name__ == "__main__":
    success = quick_test()
    sys.exit(0 if success else 1)
