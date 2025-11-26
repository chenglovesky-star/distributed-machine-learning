#!/bin/bash
# Ray C++ 开发测试套件 - 支持多种测试模式

set -e

# 颜色定义
RED='\033[0;31m'
GREEN='\033[0;32m'
YELLOW='\033[1;33m'
BLUE='\033[0;34m'
PURPLE='\033[0;35m'
CYAN='\033[0;36m'
NC='\033[0m' # No Color

# 打印带颜色的消息
print_color() {
    echo -e "${2}${1}${NC}"
}

# 显示帮助信息
show_help() {
    echo "Ray C++ 开发测试套件"
    echo ""
    echo "用法: $0 [选项]"
    echo ""
    echo "选项:"
    echo "  -h, --help           显示此帮助信息"
    echo "  -q, --quick          快速测试（默认）"
    echo "  -a, --advanced       高级测试（包含性能和压力测试）"
    echo "  -f, --full           完整测试（包含API测试）"
    echo "  -c, --clean          清理构建缓存"
    echo "  -v, --verbose        详细输出"
    echo ""
    echo "示例:"
    echo "  $0                   # 运行快速测试"
    echo "  $0 -a                # 运行高级测试"
    echo "  $0 -f -v             # 运行完整测试并显示详细输出"
    echo "  $0 -c                # 清理缓存"
    echo ""
}

# 默认参数
TEST_MODE="quick"
VERBOSE=false
CLEAN=false

# 解析命令行参数
while [[ $# -gt 0 ]]; do
    case $1 in
        -h|--help)
            show_help
            exit 0
            ;;
        -q|--quick)
            TEST_MODE="quick"
            shift
            ;;
        -a|--advanced)
            TEST_MODE="advanced"
            shift
            ;;
        -f|--full)
            TEST_MODE="full"
            shift
            ;;
        -c|--clean)
            CLEAN=true
            shift
            ;;
        -v|--verbose)
            VERBOSE=true
            shift
            ;;
        *)
            echo "未知选项: $1"
            show_help
            exit 1
            ;;
    esac
done

print_color "🚀 Ray C++ 开发测试套件启动..." $CYAN

# 进入Ray源码目录
cd "$(dirname "$0")"
print_color "📍 当前目录: $(pwd)" $BLUE

# 设置环境变量
export RAY_BACKEND_LOG_LEVEL=info

# 清理缓存
if [ "$CLEAN" = true ]; then
    print_color "🧹 清理构建缓存..." $YELLOW
    bazel clean
    print_color "✅ 缓存清理完成" $GREEN
fi

# 通用编译选项
BAZEL_OPTS="--compilation_mode=dbg --cxxopt=\"-Wno-unknown-argument\" --copt=\"-Wno-unknown-argument\""

if [ "$VERBOSE" = true ]; then
    BAZEL_OPTS="$BAZEL_OPTS --verbose_failures"
fi

# 根据测试模式执行不同的测试
case $TEST_MODE in
    "quick")
        print_color "⚡ 模式: 快速测试" $GREEN
        print_color "🔨 编译基础测试..." $YELLOW
        
        eval "bazel build //cpp:dev_test $BAZEL_OPTS"
        
        if [ $? -eq 0 ]; then
            print_color "✅ 编译成功！" $GREEN
            print_color "🧪 运行快速测试..." $CYAN
            
            eval "bazel test //cpp:dev_test $BAZEL_OPTS --test_output=streamed --test_env=RAY_BACKEND_LOG_LEVEL=info"
            
            if [ $? -eq 0 ]; then
                print_color "🎉 快速测试完成！" $GREEN
            else
                print_color "❌ 快速测试失败" $RED
                exit 1
            fi
        else
            print_color "❌ 编译失败" $RED
            exit 1
        fi
        ;;
        
    "advanced")
        print_color "🔬 模式: 高级测试" $PURPLE
        print_color "🔨 编译高级测试..." $YELLOW
        
        eval "bazel build //cpp:advanced_dev_test $BAZEL_OPTS"
        
        if [ $? -eq 0 ]; then
            print_color "✅ 编译成功！" $GREEN
            print_color "🧪 运行高级测试..." $CYAN
            
            eval "bazel test //cpp:advanced_dev_test $BAZEL_OPTS --test_output=streamed --test_env=RAY_BACKEND_LOG_LEVEL=info"
            
            if [ $? -eq 0 ]; then
                print_color "🎉 高级测试完成！" $GREEN
            else
                print_color "❌ 高级测试失败" $RED
                exit 1
            fi
        else
            print_color "❌ 编译失败" $RED
            exit 1
        fi
        ;;
        
    "full")
        print_color "🎯 模式: 完整测试" $BLUE
        print_color "🔨 编译所有测试..." $YELLOW
        
        # 构建所有开发测试
        eval "bazel build //cpp:dev_test //cpp:advanced_dev_test //cpp:api_test $BAZEL_OPTS"
        
        if [ $? -eq 0 ]; then
            print_color "✅ 编译成功！" $GREEN
            
            # 运行快速测试
            print_color "🧪 第1步: 运行快速测试..." $CYAN
            eval "bazel test //cpp:dev_test $BAZEL_OPTS --test_output=streamed --test_env=RAY_BACKEND_LOG_LEVEL=info"
            
            if [ $? -eq 0 ]; then
                print_color "✅ 快速测试通过" $GREEN
                
                # 运行高级测试
                print_color "🧪 第2步: 运行高级测试..." $CYAN
                eval "bazel test //cpp:advanced_dev_test $BAZEL_OPTS --test_output=streamed --test_env=RAY_BACKEND_LOG_LEVEL=info"
                
                if [ $? -eq 0 ]; then
                    print_color "✅ 高级测试通过" $GREEN
                    
                    # 运行API测试
                    print_color "🧪 第3步: 运行API测试..." $CYAN
                    eval "bazel test //cpp:api_test $BAZEL_OPTS --test_output=streamed --test_env=RAY_BACKEND_LOG_LEVEL=info"
                    
                    if [ $? -eq 0 ]; then
                        print_color "🎉 完整测试套件全部通过！" $GREEN
                    else
                        print_color "❌ API测试失败" $RED
                        exit 1
                    fi
                else
                    print_color "❌ 高级测试失败" $RED
                    exit 1
                fi
            else
                print_color "❌ 快速测试失败" $RED
                exit 1
            fi
        else
            print_color "❌ 编译失败" $RED
            exit 1
        fi
        ;;
esac

print_color "🏁 测试套件执行完成！" $GREEN

# 显示测试总结
echo ""
print_color "📊 测试总结:" $CYAN
case $TEST_MODE in
    "quick")
        echo "  ✅ 快速测试: 通过"
        echo "  ⏱️ 推荐用于: 日常开发调试"
        ;;
    "advanced")
        echo "  ✅ 高级测试: 通过"
        echo "  ⏱️ 推荐用于: 性能优化和压力测试"
        ;;
    "full")
        echo "  ✅ 快速测试: 通过"
        echo "  ✅ 高级测试: 通过"
        echo "  ✅ API测试: 通过"
        echo "  ⏱️ 推荐用于: 提交前验证"
        ;;
esac

echo ""
print_color "💡 提示: 使用 '$0 --help' 查看更多选项" $YELLOW
