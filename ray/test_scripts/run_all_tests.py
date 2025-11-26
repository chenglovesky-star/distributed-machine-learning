#!/usr/bin/env python3
"""
Ray C++ 测试套件运行器
运行所有C++相关的测试脚本
"""

import sys
import os
import subprocess
import time
from pathlib import Path

def run_test_script(script_path, test_name):
    """运行单个测试脚本"""
    print(f"\n{'='*60}")
    print(f"运行测试: {test_name}")
    print(f"脚本路径: {script_path}")
    print(f"{'='*60}")
    
    try:
        # 切换到脚本目录
        script_dir = Path(script_path).parent
        os.chdir(script_dir)
        
        # 运行测试脚本
        result = subprocess.run([sys.executable, script_path], 
                              capture_output=True, 
                              text=True, 
                              timeout=300)  # 5分钟超时
        
        print(result.stdout)
        if result.stderr:
            print("错误输出:")
            print(result.stderr)
        
        return result.returncode == 0
        
    except subprocess.TimeoutExpired:
        print(f"测试超时: {test_name}")
        return False
    except Exception as e:
        print(f"运行测试失败: {e}")
        return False

def main():
    """主函数"""
    print("Ray C++ 测试套件")
    print("=" * 60)
    
    # 获取脚本目录
    script_dir = Path(__file__).parent
    
    # 定义测试脚本
    tests = [
        {
            "script": script_dir / "test_basic_cpp_functionality.py",
            "name": "基本功能测试"
        },
        {
            "script": script_dir / "test_cpp_performance.py", 
            "name": "性能测试"
        },
        {
            "script": script_dir / "test_cpp_advanced.py",
            "name": "高级功能测试"
        }
    ]
    
    # 运行所有测试
    results = []
    start_time = time.time()
    
    for test in tests:
        if test["script"].exists():
            success = run_test_script(test["script"], test["name"])
            results.append((test["name"], success))
        else:
            print(f"测试脚本不存在: {test['script']}")
            results.append((test["name"], False))
    
    end_time = time.time()
    
    # 输出测试结果摘要
    print(f"\n{'='*60}")
    print("测试结果摘要")
    print(f"{'='*60}")
    
    passed = 0
    total = len(results)
    
    for test_name, success in results:
        status = "✅ 通过" if success else "❌ 失败"
        print(f"{test_name}: {status}")
        if success:
            passed += 1
    
    print(f"\n总计: {passed}/{total} 测试通过")
    print(f"总耗时: {end_time - start_time:.2f} 秒")
    
    if passed == total:
        print("\n🎉 所有测试通过！Ray C++ 后端功能正常。")
        return 0
    else:
        print(f"\n⚠️  有 {total - passed} 个测试失败，请检查相关功能。")
        return 1

if __name__ == "__main__":
    sys.exit(main())
