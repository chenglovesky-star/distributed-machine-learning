# Ray 源码学习实践指南

## 🎯 当前阶段：第一阶段 - 基础理解

基于你的学习指南，我为你制定了一个具体的实践方案，让你能够系统地阅读和理解Ray源码。

## 📚 学习方法论

### 1. 源码阅读策略
- **自顶向下**: 先理解整体架构，再深入具体实现
- **关键路径优先**: 专注于核心执行路径，避免陷入细节
- **实践验证**: 通过调试和实验验证理解
- **文档结合**: 结合设计文档和代码注释

### 2. 工具准备
```bash
# 代码浏览工具
brew install ripgrep fd bat  # 高效搜索和查看
brew install tree            # 目录结构查看

# 调试工具
brew install gdb lldb        # 调试器
brew install valgrind        # 内存分析（如果支持）

# 可视化工具
pip install graphviz         # 生成架构图
```

## 🗺️ 第一周学习计划：项目结构和核心概念

### Day 1-2: 项目结构深入理解

#### 核心目录结构分析
```
ray/src/ray/
├── core_worker/          # 核心工作进程 - 任务执行的核心
├── gcs/                  # 全局控制服务 - Ray的"大脑"
├── raylet/               # 本地调度器 - 节点级资源管理
├── object_manager/       # 对象存储管理 - 分布式内存
├── rpc/                  # RPC通信层 - 组件间通信
├── common/               # 公共组件 - 基础设施
└── protobuf/             # 协议定义 - 数据格式
```

#### 今日任务
1. **阅读项目README和架构文档**
   - `ray/README.rst`
   - `ray/doc/source/ray-core/key-concepts.rst`
   - `ray/doc/source/cluster/key-concepts.rst`

2. **理解核心抽象**
   - Tasks (任务): 无状态分布式函数
   - Actors (执行者): 有状态分布式类
   - Objects (对象): 分布式共享内存对象
   - Placement Groups: 资源分组调度

### Day 3-4: 核心组件概览

#### 重点文件阅读清单
```bash
# 1. 核心工作进程入口
ray/src/ray/core_worker/core_worker.h           # 核心接口定义
ray/src/ray/core_worker/core_worker_process.h   # 进程管理

# 2. GCS服务入口  
ray/src/ray/gcs/gcs_server.h                    # GCS服务器主体

# 3. Raylet调度器入口
ray/src/ray/raylet/raylet.h                     # 本地调度器
ray/src/ray/raylet/node_manager.h               # 节点管理

# 4. 对象管理入口
ray/src/ray/object_manager/object_manager.h     # 对象管理器
```

#### 学习方法
1. **先读头文件**: 理解类的接口和职责
2. **关注注释**: Ray的注释很详细，包含设计思路
3. **画架构图**: 手绘组件关系图加深理解

### Day 5-7: 核心执行流程追踪

#### 任务执行流程追踪
从一个简单的Ray任务开始，追踪完整执行流程：

```python
# 示例任务
import ray

@ray.remote
def simple_task(x):
    return x * 2

result = ray.get(simple_task.remote(5))
```

#### 关键执行路径
1. **任务提交**: Python API → Core Worker
2. **任务调度**: Core Worker → Raylet → GCS
3. **任务执行**: Worker Process → Task Executor
4. **结果返回**: Object Store → Core Worker → Python

## 🔧 学习辅助工具

### 1. 源码搜索脚本
```bash
#!/bin/bash
# 保存为 ray_search.sh

echo "Ray源码搜索工具"
echo "用法: ./ray_search.sh [关键词]"

if [ $# -eq 0 ]; then
    echo "请提供搜索关键词"
    exit 1
fi

KEYWORD=$1
RAY_SRC="ray/src/ray"

echo "=== 在头文件中搜索 '$KEYWORD' ==="
rg -t cpp -t c "$KEYWORD" "$RAY_SRC" --glob "*.h" -n -C 2

echo -e "\n=== 在实现文件中搜索 '$KEYWORD' ==="
rg -t cpp -t c "$KEYWORD" "$RAY_SRC" --glob "*.cc" -n -C 2

echo -e "\n=== 在协议文件中搜索 '$KEYWORD' ==="
rg "$KEYWORD" "$RAY_SRC/protobuf" --glob "*.proto" -n -C 2
```

### 2. 组件关系分析脚本
```bash
#!/bin/bash
# 保存为 analyze_deps.sh

echo "分析Ray组件依赖关系"

COMPONENT=$1
if [ -z "$COMPONENT" ]; then
    echo "用法: ./analyze_deps.sh [组件名]"
    echo "例如: ./analyze_deps.sh core_worker"
    exit 1
fi

echo "=== $COMPONENT 的BUILD依赖 ==="
find ray/src/ray -name "BUILD.bazel" -exec grep -l "$COMPONENT" {} \;

echo -e "\n=== $COMPONENT 的头文件包含关系 ==="
find ray/src/ray -name "*.h" -exec grep -l "$COMPONENT" {} \;
```

### 3. 调试配置文件
```bash
# 保存为 debug_ray.sh
#!/bin/bash

echo "Ray调试环境设置"

# 设置调试日志级别
export RAY_BACKEND_LOG_LEVEL=debug
export RAY_LOG_TO_STDERR=1

# 编译调试版本
echo "编译调试版本..."
cd ray
bazel build -c dbg //src/ray/...

echo "调试环境已设置完成"
echo "可以使用以下命令调试:"
echo "gdb --args bazel-bin/src/ray/gcs/gcs_server"
echo "gdb --args bazel-bin/src/ray/raylet/raylet"
```

## 📖 每日学习检查清单

### Day 1 ✅
- [ ] 阅读项目README和核心概念文档
- [ ] 理解Ray的三层架构
- [ ] 掌握Tasks、Actors、Objects概念
- [ ] 设置学习工具和环境

### Day 2 ✅  
- [ ] 分析src/ray目录结构
- [ ] 理解各个子模块的职责
- [ ] 阅读设计文档：actor_states.rst, task_states.rst
- [ ] 绘制组件关系图

### Day 3 ✅
- [ ] 阅读core_worker.h核心接口
- [ ] 理解CoreWorker的主要职责
- [ ] 分析CoreWorker的构造函数参数
- [ ] 理解任务管理器TaskManager的作用

### Day 4 ✅
- [ ] 阅读gcs_server.h了解GCS架构
- [ ] 理解GCS的各个管理器职责
- [ ] 阅读raylet.h了解本地调度
- [ ] 理解Raylet和NodeManager的关系

### Day 5-7 ✅
- [ ] 追踪简单任务的完整执行流程
- [ ] 理解Python API到C++后端的调用路径
- [ ] 分析对象存储和传输机制
- [ ] 完成第一周学习总结

## 🎯 学习目标检验

### 第一周结束时，你应该能够回答：
1. Ray的整体架构是什么？各组件如何协作？
2. 一个Ray任务从提交到执行完成经历了哪些步骤？
3. CoreWorker、GCS、Raylet分别负责什么？
4. Ray如何管理分布式对象？
5. Ray的通信机制是什么？

### 实践验证
```python
# 运行这个例子，并能够解释每一步发生了什么
import ray
import time

ray.init()

@ray.remote
class Counter:
    def __init__(self):
        self.value = 0
    
    def increment(self):
        self.value += 1
        return self.value

@ray.remote
def slow_task(x):
    time.sleep(1)
    return x * 2

# 创建Actor
counter = Counter.remote()

# 提交任务
futures = [slow_task.remote(i) for i in range(5)]
count_future = counter.increment.remote()

# 获取结果
results = ray.get(futures)
count = ray.get(count_future)

print(f"Results: {results}")
print(f"Count: {count}")
```

## 📝 学习笔记模板

为每个组件创建学习笔记：

```markdown
# [组件名] 学习笔记

## 基本信息
- 文件位置: 
- 主要职责: 
- 关键类/接口: 

## 核心功能
1. 功能1: 
2. 功能2: 

## 重要方法
- 方法1: 作用和调用时机
- 方法2: 作用和调用时机

## 与其他组件的关系
- 依赖组件: 
- 被依赖组件: 

## 关键执行流程
1. 步骤1
2. 步骤2

## 疑问和待深入
- 问题1: 
- 问题2: 

## 参考资料
- 相关文档: 
- 相关代码: 
```

## 🚀 下一步计划

完成第一周学习后，你将进入第二阶段：系统架构深入，重点学习：
1. GCS全局控制服务的详细实现
2. Core Worker的任务执行机制  
3. Raylet的调度算法
4. 分布式对象存储系统

记住：**理解比记忆更重要，实践比阅读更有效！**
