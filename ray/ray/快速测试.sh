#!/bin/bash
# Ray C++ 快速开发测试脚本

set -e

echo "🚀 Ray C++ 快速测试开始..."

# 进入Ray源码目录
cd "$(dirname "$0")"

echo "📍 当前目录: $(pwd)"

# 设置环境变量以显示详细日志
export RAY_BACKEND_LOG_LEVEL=info

echo "🔨 开始增量编译..."

# 只编译我们修改的部分 - 使用增量编译
bazel build //cpp:dev_test \
    --compilation_mode=dbg \
    --cxxopt="-Wno-unknown-argument" \
    --copt="-Wno-unknown-argument" \
    --verbose_failures

if [ $? -eq 0 ]; then
    echo "✅ 编译成功！"
    
    echo "🧪 运行快速测试..."
    
    # 运行我们的开发测试
    bazel test //cpp:dev_test \
        --compilation_mode=dbg \
        --cxxopt="-Wno-unknown-argument" \
        --copt="-Wno-unknown-argument" \
        --test_output=streamed \
        --test_env=RAY_BACKEND_LOG_LEVEL=info
    
    echo "🎉 测试完成！"
else
    echo "❌ 编译失败，请检查代码"
    exit 1
fi
