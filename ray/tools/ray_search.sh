#!/bin/bash
# Ray源码搜索工具
# 用法: ./ray_search.sh [关键词] [可选:组件名]

set -e

# 颜色定义
RED='\033[0;31m'
GREEN='\033[0;32m'
YELLOW='\033[1;33m'
BLUE='\033[0;34m'
NC='\033[0m' # No Color

echo -e "${GREEN}=== Ray源码搜索工具 ===${NC}"

if [ $# -eq 0 ]; then
    echo -e "${RED}请提供搜索关键词${NC}"
    echo "用法: $0 [关键词] [可选:组件名]"
    echo "例如: $0 TaskManager"
    echo "例如: $0 ScheduleTask core_worker"
    exit 1
fi

KEYWORD=$1
COMPONENT=${2:-""}
RAY_SRC="ray/src/ray"

# 检查ray源码目录是否存在
if [ ! -d "$RAY_SRC" ]; then
    echo -e "${RED}错误: 找不到Ray源码目录 $RAY_SRC${NC}"
    echo "请确保在Ray项目根目录下运行此脚本"
    exit 1
fi

# 如果指定了组件，限制搜索范围
if [ -n "$COMPONENT" ]; then
    SEARCH_PATH="$RAY_SRC/$COMPONENT"
    if [ ! -d "$SEARCH_PATH" ]; then
        echo -e "${YELLOW}警告: 组件目录 $SEARCH_PATH 不存在，搜索整个源码${NC}"
        SEARCH_PATH="$RAY_SRC"
    fi
else
    SEARCH_PATH="$RAY_SRC"
fi

echo -e "${BLUE}搜索关键词: $KEYWORD${NC}"
echo -e "${BLUE}搜索路径: $SEARCH_PATH${NC}"
echo

# 检查是否安装了ripgrep
if ! command -v rg &> /dev/null; then
    echo -e "${YELLOW}建议安装ripgrep以获得更好的搜索体验: brew install ripgrep${NC}"
    SEARCH_CMD="grep -r"
else
    SEARCH_CMD="rg"
fi

echo -e "${GREEN}=== 在头文件中搜索 '$KEYWORD' ===${NC}"
if command -v rg &> /dev/null; then
    rg -t cpp -t c "$KEYWORD" "$SEARCH_PATH" --glob "*.h" -n -C 2 | head -50
else
    find "$SEARCH_PATH" -name "*.h" -exec grep -n -C 2 "$KEYWORD" {} + | head -50
fi

echo -e "\n${GREEN}=== 在实现文件中搜索 '$KEYWORD' ===${NC}"
if command -v rg &> /dev/null; then
    rg -t cpp -t c "$KEYWORD" "$SEARCH_PATH" --glob "*.cc" -n -C 2 | head -50
else
    find "$SEARCH_PATH" -name "*.cc" -exec grep -n -C 2 "$KEYWORD" {} + | head -50
fi

echo -e "\n${GREEN}=== 在协议文件中搜索 '$KEYWORD' ===${NC}"
if command -v rg &> /dev/null; then
    rg "$KEYWORD" "$RAY_SRC/protobuf" --glob "*.proto" -n -C 2 2>/dev/null || echo "未找到相关协议定义"
else
    find "$RAY_SRC/protobuf" -name "*.proto" -exec grep -n -C 2 "$KEYWORD" {} + 2>/dev/null || echo "未找到相关协议定义"
fi

echo -e "\n${GREEN}=== 在BUILD文件中搜索 '$KEYWORD' ===${NC}"
if command -v rg &> /dev/null; then
    rg "$KEYWORD" "$SEARCH_PATH" --glob "BUILD.bazel" -n -C 1 2>/dev/null || echo "未找到相关构建配置"
else
    find "$SEARCH_PATH" -name "BUILD.bazel" -exec grep -n -C 1 "$KEYWORD" {} + 2>/dev/null || echo "未找到相关构建配置"
fi

echo -e "\n${BLUE}搜索完成！${NC}"
