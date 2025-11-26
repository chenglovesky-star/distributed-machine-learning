#!/bin/bash
# Ray调试环境设置脚本

set -e

# 颜色定义
RED='\033[0;31m'
GREEN='\033[0;32m'
YELLOW='\033[1;33m'
BLUE='\033[0;34m'
NC='\033[0m' # No Color

echo -e "${GREEN}=== Ray调试环境设置 ===${NC}"

# 检查是否在Ray项目根目录
if [ ! -f "WORKSPACE" ] || [ ! -d "ray/src/ray" ]; then
    echo -e "${RED}错误: 请在Ray项目根目录下运行此脚本${NC}"
    exit 1
fi

# 1. 设置环境变量
echo -e "${BLUE}1. 设置调试环境变量...${NC}"
export RAY_BACKEND_LOG_LEVEL=debug
export RAY_LOG_TO_STDERR=1
export RAY_DISABLE_IMPORT_WARNING=1

# 创建环境变量文件
cat > debug_env.sh << 'EOF'
#!/bin/bash
# Ray调试环境变量
export RAY_BACKEND_LOG_LEVEL=debug
export RAY_LOG_TO_STDERR=1
export RAY_DISABLE_IMPORT_WARNING=1
export RAY_OBJECT_STORE_ALLOW_SLOW_STORAGE=1

echo "Ray调试环境变量已设置"
echo "日志级别: $RAY_BACKEND_LOG_LEVEL"
EOF

chmod +x debug_env.sh
echo -e "${GREEN}  ✓ 创建了 debug_env.sh 环境变量文件${NC}"

# 2. 检查构建工具
echo -e "${BLUE}2. 检查构建工具...${NC}"
if ! command -v bazel &> /dev/null; then
    echo -e "${RED}  ✗ Bazel未安装${NC}"
    echo "  请安装Bazel: brew install bazel"
    exit 1
else
    bazel_version=$(bazel version | head -1)
    echo -e "${GREEN}  ✓ $bazel_version${NC}"
fi

# 3. 检查调试工具
echo -e "${BLUE}3. 检查调试工具...${NC}"
if command -v gdb &> /dev/null; then
    echo -e "${GREEN}  ✓ GDB已安装${NC}"
elif command -v lldb &> /dev/null; then
    echo -e "${GREEN}  ✓ LLDB已安装${NC}"
else
    echo -e "${YELLOW}  ! 建议安装调试器: brew install gdb 或使用系统自带的lldb${NC}"
fi

# 4. 编译调试版本
echo -e "${BLUE}4. 编译调试版本...${NC}"
echo "这可能需要几分钟时间..."

# 编译核心组件的调试版本
echo "编译GCS服务器..."
if bazel build -c dbg //src/ray/gcs:gcs_server_lib > /dev/null 2>&1; then
    echo -e "${GREEN}  ✓ GCS服务器编译成功${NC}"
else
    echo -e "${YELLOW}  ! GCS服务器编译失败，可能需要完整构建${NC}"
fi

echo "编译Raylet..."
if bazel build -c dbg //src/ray/raylet:raylet_lib > /dev/null 2>&1; then
    echo -e "${GREEN}  ✓ Raylet编译成功${NC}"
else
    echo -e "${YELLOW}  ! Raylet编译失败，可能需要完整构建${NC}"
fi

# 5. 创建调试脚本
echo -e "${BLUE}5. 创建调试脚本...${NC}"

# GDB调试脚本
cat > debug_gcs.sh << 'EOF'
#!/bin/bash
source debug_env.sh
echo "启动GCS服务器调试..."
echo "常用GDB命令:"
echo "  (gdb) break GcsServer::Start"
echo "  (gdb) run"
echo "  (gdb) bt    # 查看调用栈"
echo "  (gdb) info locals  # 查看局部变量"

if [ -f "bazel-bin/src/ray/gcs/gcs_server" ]; then
    gdb --args bazel-bin/src/ray/gcs/gcs_server
else
    echo "请先编译GCS服务器: bazel build -c dbg //src/ray/gcs:gcs_server"
fi
EOF

cat > debug_raylet.sh << 'EOF'
#!/bin/bash
source debug_env.sh
echo "启动Raylet调试..."
echo "常用GDB命令:"
echo "  (gdb) break Raylet::Start"
echo "  (gdb) break NodeManager::ScheduleTasks"
echo "  (gdb) run"

if [ -f "bazel-bin/src/ray/raylet/raylet" ]; then
    gdb --args bazel-bin/src/ray/raylet/raylet
else
    echo "请先编译Raylet: bazel build -c dbg //src/ray/raylet:raylet"
fi
EOF

chmod +x debug_gcs.sh debug_raylet.sh
echo -e "${GREEN}  ✓ 创建了调试脚本 debug_gcs.sh 和 debug_raylet.sh${NC}"

# 6. 创建日志分析脚本
cat > analyze_logs.sh << 'EOF'
#!/bin/bash
# Ray日志分析工具

LOG_DIR="/tmp/ray/session_latest/logs"
if [ ! -d "$LOG_DIR" ]; then
    LOG_DIR="/tmp/ray"
fi

echo "Ray日志分析工具"
echo "日志目录: $LOG_DIR"

if [ $# -eq 0 ]; then
    echo "用法: $0 [关键词]"
    echo "例如: $0 ScheduleTask"
    echo "例如: $0 ERROR"
    exit 1
fi

KEYWORD=$1

echo "=== 在GCS日志中搜索 '$KEYWORD' ==="
find "$LOG_DIR" -name "*gcs*" -type f -exec grep -n "$KEYWORD" {} +

echo -e "\n=== 在Raylet日志中搜索 '$KEYWORD' ==="
find "$LOG_DIR" -name "*raylet*" -type f -exec grep -n "$KEYWORD" {} +

echo -e "\n=== 在Worker日志中搜索 '$KEYWORD' ==="
find "$LOG_DIR" -name "*worker*" -type f -exec grep -n "$KEYWORD" {} +
EOF

chmod +x analyze_logs.sh
echo -e "${GREEN}  ✓ 创建了日志分析脚本 analyze_logs.sh${NC}"

# 7. 创建测试脚本
cat > test_ray_setup.py << 'EOF'
#!/usr/bin/env python3
"""
Ray调试测试脚本
用于验证Ray环境是否正确设置
"""

import ray
import time
import sys

def test_basic_functionality():
    """测试基本功能"""
    print("=== 测试Ray基本功能 ===")
    
    try:
        # 初始化Ray
        ray.init(log_to_driver=True, logging_level="DEBUG")
        print("✓ Ray初始化成功")
        
        # 测试任务
        @ray.remote
        def simple_task(x):
            return x * 2
        
        result = ray.get(simple_task.remote(5))
        assert result == 10
        print("✓ 任务执行成功")
        
        # 测试Actor
        @ray.remote
        class Counter:
            def __init__(self):
                self.value = 0
            
            def increment(self):
                self.value += 1
                return self.value
        
        counter = Counter.remote()
        count = ray.get(counter.increment.remote())
        assert count == 1
        print("✓ Actor执行成功")
        
        # 测试对象存储
        large_object = ray.put([i for i in range(1000)])
        retrieved = ray.get(large_object)
        assert len(retrieved) == 1000
        print("✓ 对象存储成功")
        
        print("✓ 所有测试通过！")
        
    except Exception as e:
        print(f"✗ 测试失败: {e}")
        return False
    finally:
        ray.shutdown()
    
    return True

if __name__ == "__main__":
    success = test_basic_functionality()
    sys.exit(0 if success else 1)
EOF

chmod +x test_ray_setup.py
echo -e "${GREEN}  ✓ 创建了测试脚本 test_ray_setup.py${NC}"

# 8. 总结
echo -e "\n${GREEN}=== 调试环境设置完成 ===${NC}"
echo -e "${BLUE}创建的文件:${NC}"
echo "  debug_env.sh       - 环境变量设置"
echo "  debug_gcs.sh       - GCS调试脚本"
echo "  debug_raylet.sh    - Raylet调试脚本"
echo "  analyze_logs.sh    - 日志分析工具"
echo "  test_ray_setup.py  - 功能测试脚本"

echo -e "\n${BLUE}使用方法:${NC}"
echo "1. 设置环境变量: source debug_env.sh"
echo "2. 测试Ray功能: ./test_ray_setup.py"
echo "3. 调试GCS: ./debug_gcs.sh"
echo "4. 调试Raylet: ./debug_raylet.sh"
echo "5. 分析日志: ./analyze_logs.sh [关键词]"

echo -e "\n${YELLOW}注意事项:${NC}"
echo "- 调试版本编译时间较长，请耐心等待"
echo "- 确保有足够的磁盘空间（至少10GB）"
echo "- 调试时Ray会产生大量日志，注意清理"

echo -e "\n${GREEN}调试环境已准备就绪！${NC}"
