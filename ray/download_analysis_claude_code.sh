#!/bin/bash

# GitHub 仓库下载脚本 - 多种方式尝试
# 仓库: https://github.com/shareAI-lab/analysis_claude_code.git

REPO_URL="https://github.com/shareAI-lab/analysis_claude_code.git"
REPO_NAME="analysis_claude_code"
TARGET_DIR="/Users/chenglei/Desktop/Project/ray"

cd "$TARGET_DIR" || exit 1

echo "=========================================="
echo "开始下载 analysis_claude_code 仓库"
echo "=========================================="

# 方法 1: 直接克隆（浅克隆）
echo ""
echo "方法 1: 尝试直接克隆（浅克隆）..."
if [ -d "$REPO_NAME" ]; then
    echo "目录已存在，先删除..."
    rm -rf "$REPO_NAME"
fi

if git clone --depth 1 --single-branch --branch main "$REPO_URL" "$REPO_NAME" 2>&1; then
    echo "✅ 方法 1 成功！"
    exit 0
else
    echo "❌ 方法 1 失败"
fi

# 方法 2: 使用 ghproxy 镜像
echo ""
echo "方法 2: 尝试使用 ghproxy 镜像..."
if [ -d "$REPO_NAME" ]; then
    rm -rf "$REPO_NAME"
fi

MIRROR_URL="https://ghproxy.com/$REPO_URL"
if git clone --depth 1 --single-branch --branch main "$MIRROR_URL" "$REPO_NAME" 2>&1; then
    echo "✅ 方法 2 成功！"
    exit 0
else
    echo "❌ 方法 2 失败"
fi

# 方法 3: 下载 ZIP 文件
echo ""
echo "方法 3: 尝试下载 ZIP 文件..."
if [ -d "$REPO_NAME" ]; then
    rm -rf "$REPO_NAME"
fi

ZIP_URL="https://github.com/shareAI-lab/analysis_claude_code/archive/refs/heads/main.zip"
if curl -L -o "/tmp/${REPO_NAME}.zip" "$ZIP_URL" 2>&1; then
    echo "下载 ZIP 文件成功，正在解压..."
    unzip -q "/tmp/${REPO_NAME}.zip" -d "$TARGET_DIR"
    mv "${REPO_NAME}-main" "$REPO_NAME"
    rm "/tmp/${REPO_NAME}.zip"
    echo "✅ 方法 3 成功！"
    exit 0
else
    echo "❌ 方法 3 失败"
fi

# 方法 4: 使用 fastgit 镜像
echo ""
echo "方法 4: 尝试使用 fastgit 镜像..."
if [ -d "$REPO_NAME" ]; then
    rm -rf "$REPO_NAME"
fi

FASTGIT_URL="https://hub.fastgit.xyz/shareAI-lab/analysis_claude_code.git"
if git clone --depth 1 --single-branch --branch main "$FASTGIT_URL" "$REPO_NAME" 2>&1; then
    echo "✅ 方法 4 成功！"
    exit 0
else
    echo "❌ 方法 4 失败"
fi

echo ""
echo "=========================================="
echo "❌ 所有方法都失败了"
echo "请检查网络连接或手动下载"
echo "=========================================="
exit 1

