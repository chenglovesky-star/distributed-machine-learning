#!/bin/bash
# Ray组件分析工具
# 用法: ./analyze_component.sh [组件名]

set -e

# 颜色定义
RED='\033[0;31m'
GREEN='\033[0;32m'
YELLOW='\033[1;33m'
BLUE='\033[0;34m'
PURPLE='\033[0;35m'
NC='\033[0m' # No Color

echo -e "${GREEN}=== Ray组件分析工具 ===${NC}"

if [ $# -eq 0 ]; then
    echo -e "${RED}请提供组件名${NC}"
    echo "用法: $0 [组件名]"
    echo "可用组件: core_worker, gcs, raylet, object_manager, rpc, common"
    exit 1
fi

COMPONENT=$1
RAY_SRC="ray/src/ray"
COMPONENT_PATH="$RAY_SRC/$COMPONENT"

# 检查组件目录是否存在
if [ ! -d "$COMPONENT_PATH" ]; then
    echo -e "${RED}错误: 组件目录 $COMPONENT_PATH 不存在${NC}"
    echo "可用组件目录:"
    ls -1 "$RAY_SRC" | grep -v -E '\.(h|cc|proto)$'
    exit 1
fi

echo -e "${BLUE}分析组件: $COMPONENT${NC}"
echo -e "${BLUE}组件路径: $COMPONENT_PATH${NC}"
echo

# 1. 显示目录结构
echo -e "${GREEN}=== 目录结构 ===${NC}"
if command -v tree &> /dev/null; then
    tree "$COMPONENT_PATH" -I '__pycache__|*.pyc|bazel-*' | head -30
else
    find "$COMPONENT_PATH" -type f -name "*.h" -o -name "*.cc" -o -name "*.proto" | head -20
fi

echo

# 2. 统计文件类型
echo -e "${GREEN}=== 文件统计 ===${NC}"
echo -e "${YELLOW}头文件 (.h):${NC}"
find "$COMPONENT_PATH" -name "*.h" | wc -l | xargs echo "  数量:"
echo -e "${YELLOW}实现文件 (.cc):${NC}"
find "$COMPONENT_PATH" -name "*.cc" | wc -l | xargs echo "  数量:"
echo -e "${YELLOW}协议文件 (.proto):${NC}"
find "$COMPONENT_PATH" -name "*.proto" | wc -l | xargs echo "  数量:"

echo

# 3. 主要头文件
echo -e "${GREEN}=== 主要头文件 ===${NC}"
find "$COMPONENT_PATH" -maxdepth 1 -name "*.h" | sort | while read -r file; do
    filename=$(basename "$file")
    echo -e "${BLUE}  $filename${NC}"
    # 显示文件的主要类定义
    if command -v rg &> /dev/null; then
        rg "^class\s+\w+" "$file" | head -3 | sed 's/^/    /'
    else
        grep "^class " "$file" | head -3 | sed 's/^/    /'
    fi
done

echo

# 4. BUILD依赖分析
echo -e "${GREEN}=== BUILD依赖分析 ===${NC}"
BUILD_FILE="$COMPONENT_PATH/BUILD.bazel"
if [ -f "$BUILD_FILE" ]; then
    echo -e "${YELLOW}主要依赖:${NC}"
    if command -v rg &> /dev/null; then
        rg "//src/ray/\w+" "$BUILD_FILE" | head -10 | sed 's/^/  /'
    else
        grep "//src/ray/" "$BUILD_FILE" | head -10 | sed 's/^/  /'
    fi
else
    echo "  未找到BUILD.bazel文件"
fi

echo

# 5. 关键接口分析
echo -e "${GREEN}=== 关键接口分析 ===${NC}"
echo -e "${YELLOW}公共接口方法:${NC}"
find "$COMPONENT_PATH" -name "*.h" -exec grep -h "public:" -A 10 {} \; | \
    grep -E "^\s*(virtual\s+)?\w+.*\(" | head -10 | sed 's/^/  /'

echo

# 6. 与其他组件的关系
echo -e "${GREEN}=== 组件依赖关系 ===${NC}"
echo -e "${YELLOW}此组件被以下组件依赖:${NC}"
find "$RAY_SRC" -name "BUILD.bazel" -exec grep -l "$COMPONENT" {} \; | \
    grep -v "$COMPONENT_PATH" | head -5 | while read -r file; do
    dir=$(dirname "$file" | sed "s|$RAY_SRC/||")
    echo "  $dir"
done

echo -e "${YELLOW}此组件依赖以下组件:${NC}"
if [ -f "$BUILD_FILE" ]; then
    grep "//src/ray/" "$BUILD_FILE" | sed 's|.*//src/ray/||' | sed 's|[",:].*||' | \
        sort | uniq | head -5 | sed 's/^/  /'
fi

echo

# 7. 代码复杂度分析
echo -e "${GREEN}=== 代码复杂度分析 ===${NC}"
total_lines=$(find "$COMPONENT_PATH" -name "*.cc" -o -name "*.h" | xargs wc -l | tail -1 | awk '{print $1}')
echo -e "${YELLOW}总代码行数:${NC} $total_lines"

largest_file=$(find "$COMPONENT_PATH" -name "*.cc" -o -name "*.h" | xargs wc -l | sort -nr | head -1)
echo -e "${YELLOW}最大文件:${NC} $largest_file"

echo

# 8. 学习建议
echo -e "${GREEN}=== 学习建议 ===${NC}"
case $COMPONENT in
    "core_worker")
        echo "  1. 先阅读 core_worker.h 了解整体接口"
        echo "  2. 重点关注 task_manager.h 和 actor_manager.h"
        echo "  3. 理解任务执行流程：task_execution/ 目录"
        echo "  4. 学习对象管理：reference_count.h"
        ;;
    "gcs")
        echo "  1. 从 gcs_server.h 开始了解GCS架构"
        echo "  2. 学习各个管理器：gcs_*_manager.h"
        echo "  3. 理解存储层：gcs_table_storage.h"
        echo "  4. 关注发布订阅机制"
        ;;
    "raylet")
        echo "  1. 从 raylet.h 和 node_manager.h 开始"
        echo "  2. 重点学习调度算法：scheduling/ 目录"
        echo "  3. 理解工作进程管理：worker_pool.h"
        echo "  4. 学习资源管理机制"
        ;;
    "object_manager")
        echo "  1. 从 object_manager.h 开始了解对象管理"
        echo "  2. 学习 Plasma 存储：plasma/ 目录"
        echo "  3. 理解对象传输机制"
        echo "  4. 关注内存管理和垃圾回收"
        ;;
    *)
        echo "  1. 先阅读主要头文件了解接口"
        echo "  2. 查看BUILD.bazel了解依赖关系"
        echo "  3. 从简单的类开始学习"
        echo "  4. 结合测试代码理解用法"
        ;;
esac

echo -e "\n${BLUE}分析完成！建议结合源码阅读工具深入学习。${NC}"
