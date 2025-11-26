# Ray DAG 与 Workflow 源码阅读指南

## 1. Ray DAG 与 Workflow 简介

### 1.1 什么是 Ray DAG？

Ray DAG (Directed Acyclic Graph) 是 Ray 提供的**静态计算图构建 API**。它允许开发者通过 `.bind()` 而不是 `.remote()` 来构建计算图，将任务的定义和执行分离。

**核心价值**：
```python
# 传统 Ray Tasks：立即执行
result = task1.remote()  # 立即提交任务，返回 ObjectRef
result2 = task2.remote(result)  # 立即提交任务

# Ray DAG：延迟执行
dag_node1 = task1.bind()  # 只构建计算图节点，不执行
dag_node2 = task2.bind(dag_node1)  # 继续构建图
result = dag_node2.execute()  # 显式触发执行
```

**设计目标**：
- 📊 **静态优化**：在执行前对整个计算图进行优化
- 🔄 **可复用性**：同一个 DAG 可以多次执行，传入不同输入
- 🏗️ **构建复杂依赖**：清晰地表达复杂的任务依赖关系
- 🚀 **高性能**：通过 Compiled DAG 实现零拷贝、流水线执行

### 1.2 什么是 Ray Workflow？

Ray Workflow 是建立在 Ray DAG 之上的**持久化工作流引擎**，专门用于长时间运行的业务流程。

**核心特性**：
- 💾 **持久化**：每个 Step 的执行结果都会持久化
- 🔄 **可恢复**：Worker 或节点故障后可以从 Checkpoint 恢复
- 📝 **事务语义**：Step 执行成功后才会提交
- ⏸️ **长时间运行**：支持几天甚至几周的工作流

**典型应用场景**：
- ETL Pipeline（数据处理流水线）
- ML 训练 Pipeline（数据准备 → 训练 → 评估 → 部署）
- 业务流程自动化（订单处理、审批流程）
- 科学计算工作流

**Ray DAG vs Ray Workflow 对比**：

| 特性 | Ray DAG | Ray Workflow |
|------|---------|--------------|
| **执行模式** | 内存中执行 | 持久化执行 |
| **容错** | 依赖 Ray Core 的重试 | 自动 Checkpoint + 恢复 |
| **适用场景** | 短时任务、低延迟 | 长时任务、高可靠 |
| **状态管理** | 临时（内存） | 持久化（存储） |
| **API** | `.bind()` + `.execute()` | `.step()` + `.run()` |

## 2. 核心模块概览

### 2.1 Ray DAG 目录结构

```
ray/python/ray/dag/
├── dag_node.py                # DAGNode 基类
├── function_node.py           # 函数节点（Task）
├── class_node.py              # 类节点（Actor）
├── input_node.py              # 输入节点
├── multi_output_node.py       # 多输出节点
├── compiled_dag_node.py       # 编译后的 DAG（高性能）⭐
├── dag_node_operation.py      # DAG 节点操作调度
├── format_utils.py            # 格式化工具
└── constants.py               # 常量定义
```

### 2.2 Ray Workflow 目录结构

```
ray/python/ray/workflow/
├── workflow_access.py         # Workflow API 入口
├── step_executor.py           # Step 执行器
├── workflow_storage.py        # 持久化存储
├── workflow_state.py          # 工作流状态管理
├── recovery.py                # 恢复逻辑
├── serialization.py           # 序列化工具
├── common.py                  # 通用定义
└── examples/                  # 示例代码
```

### 2.3 核心类和接口

#### DAGNode (`dag/dag_node.py`)
```python
@DeveloperAPI
class DAGNode:
    """DAG 节点基类
    
    核心属性:
    - _args: 节点的参数（可以是其他 DAGNode）
    - _kwargs: 节点的关键字参数
    - _options: 执行选项（如 num_cpus、num_gpus）
    
    核心方法:
    - execute(*args, **kwargs): 执行 DAG
    - _execute_impl(): 具体执行逻辑（子类实现）
    - _copy(): 复制节点
    """
```

#### FunctionNode (`dag/function_node.py`)
```python
@DeveloperAPI
class FunctionNode(DAGNode):
    """表示 Ray 任务的 DAG 节点
    
    当 @ray.remote 装饰的函数调用 .bind() 时创建
    执行时会调用 ray.remote(func).remote(*args, **kwargs)
    """
    
    def _execute_impl(self):
        return (
            ray.remote(self._body)
            .options(**self._bound_options)
            .remote(*self._bound_args, **self._bound_kwargs)
        )
```

#### ClassNode (`dag/class_node.py`)
```python
@DeveloperAPI
class ClassNode(DAGNode):
    """表示 Ray Actor 的 DAG 节点
    
    当 @ray.remote 装饰的类调用 .bind() 时创建
    执行时会创建 Actor 实例
    支持链式方法调用：actor.method1.bind().method2.bind()
    """
```

#### CompiledDAG (`dag/compiled_dag_node.py`)
```python
@DeveloperAPI
class CompiledDAG:
    """编译后的 DAG，支持高性能执行 ⭐
    
    特性:
    - 零拷贝数据传输（NCCL、共享内存）
    - 流水线并行执行
    - 适用于 GPU 密集型工作负载
    
    核心方法:
    - execute(*args): 执行 DAG
    - execute_async(*args): 异步执行
    - teardown(): 清理资源
    """
```

## 3. 建议的源码阅读路径

### 阶段一：理解 DAG 基础（2-3天）

1. **从用户示例开始**:
   - 阅读 `doc/source/ray-core/doc_code/ray-dag.py`
   - 运行简单的 DAG 示例
   - 理解 `.bind()` vs `.remote()` 的区别

2. **理解 DAGNode 基类**:
   - 阅读 `dag/dag_node.py` 的 `DAGNode` 类
   - 理解 `_args`、`_kwargs`、`_options` 的作用
   - 理解 `execute()` 的执行流程

3. **理解具体节点类型**:
   - 阅读 `dag/function_node.py` - 任务节点
   - 阅读 `dag/class_node.py` - Actor 节点
   - 阅读 `dag/input_node.py` - 输入节点
   - 理解它们如何重写 `_execute_impl()`

### 阶段二：深入 DAG 执行机制（3-4天）

4. **理解 DAG 构建过程**:
   - 追踪 `remote_function.py` 的 `bind()` 方法
   - 追踪 `actor.py` 的 `ActorClass.bind()` 方法
   - 理解如何创建 FunctionNode 和 ClassNode

5. **理解 DAG 执行流程**:
   - 阅读 `DAGNode.execute()` 的实现
   - 理解参数解析（resolve args）
   - 理解拓扑排序和依赖解析
   - 理解执行结果的收集

6. **理解 InputNode**:
   - 阅读 `dag/input_node.py`
   - 理解如何使用 `with InputNode() as dag_input:`
   - 理解运行时参数注入

### 阶段三：掌握 Compiled DAG（3-4天）⭐核心

7. **理解 Compiled DAG 的优化**:
   - 阅读 `dag/compiled_dag_node.py`
   - 理解为什么需要编译（性能优化）
   - 理解编译过程（拓扑分析、通道分配）

8. **理解零拷贝通信**:
   - 阅读通道（Channel）的实现
   - 理解共享内存传输
   - 理解 NCCL 传输（GPU）

9. **理解执行调度**:
   - 阅读 `dag/dag_node_operation.py`
   - 理解 READ、COMPUTE、WRITE 操作
   - 理解执行调度算法

### 阶段四：深入 Workflow（3-4天）

10. **理解 Workflow API**:
    - 阅读 `workflow/workflow_access.py`
    - 理解 `@workflow.step` 装饰器
    - 理解 `.step()` vs `.bind()` 的区别

11. **理解持久化机制**:
    - 阅读 `workflow/workflow_storage.py`
    - 理解 Checkpoint 的存储格式
    - 理解如何存储和加载 Step 结果

12. **理解恢复机制**:
    - 阅读 `workflow/recovery.py`
    - 理解如何检测故障
    - 理解如何从 Checkpoint 恢复

### 阶段五：掌握高级特性（2-3天）

13. **理解 Step 执行器**:
    - 阅读 `workflow/step_executor.py`
    - 理解 Step 的生命周期
    - 理解错误处理和重试

14. **理解事务语义**:
    - 理解 Workflow 的原子性保证
    - 理解如何避免重复执行

15. **理解与 Ray Core 的集成**:
    - 理解 Workflow 如何使用 Ray Tasks
    - 理解 Workflow 如何使用 Object Store

## 4. Ray DAG 核心流程详解

### 4.1 DAG 构建流程

```
用户代码：
@ray.remote
def task1(x):
    return x * 2

@ray.remote
def task2(a, b):
    return a + b

# 使用 .bind() 构建 DAG
node1 = task1.bind(10)
node2 = task1.bind(20)
result_node = task2.bind(node1, node2)

流程：

1. task1.bind(10) 调用
   ├── remote_function.py 的 bind() 方法
   ├── 创建 FunctionNode(task1, args=[10], kwargs={})
   ├── FunctionNode 记录函数体和参数
   └── 返回 FunctionNode 实例（node1）

2. task1.bind(20) 调用
   ├── 同样创建 FunctionNode(task1, args=[20], kwargs={})
   └── 返回 FunctionNode 实例（node2）

3. task2.bind(node1, node2) 调用
   ├── 创建 FunctionNode(task2, args=[node1, node2], kwargs={})
   ├── 注意：args 中是 DAGNode 对象，不是值
   └── 返回 FunctionNode 实例（result_node）

构建的 DAG 结构：
       task2 (result_node)
        /        \
     task1      task1
    (node1)    (node2)
      |          |
     [10]       [20]
```

### 4.2 DAG 执行流程

```
用户触发执行：
result = result_node.execute()

流程：

1. execute() 入口
   └── DAGNode.execute()
       ├── 解析 InputNode（如果有）
       └── 调用 _execute_impl()

2. 递归解析参数（Bottom-Up）
   └── 对于 result_node (task2)：
       ├── 检查 args: [node1, node2]
       ├── 发现 node1 是 DAGNode
       │   ├── 递归调用 node1._execute_impl()
       │   ├── 这会执行 task1.remote(10)
       │   ├── 返回 ObjectRef[20]
       │   └── 用 ObjectRef 替换 node1
       │
       ├── 发现 node2 是 DAGNode
       │   ├── 递归调用 node2._execute_impl()
       │   ├── 这会执行 task1.remote(20)
       │   ├── 返回 ObjectRef[40]
       │   └── 用 ObjectRef 替换 node2
       │
       └── 现在 args = [ObjectRef[20], ObjectRef[40]]

3. 执行当前节点
   └── FunctionNode._execute_impl() for result_node:
       ├── 调用 ray.remote(task2).remote(ObjectRef[20], ObjectRef[40])
       ├── Ray 自动解引用 ObjectRef（获取 20 和 40）
       ├── 执行 task2(20, 40)
       └── 返回 ObjectRef[60]

4. 获取最终结果
   ├── ray.get(ObjectRef[60])
   └── 返回 60

关键点：
- DAG 构建时不执行，只记录依赖关系
- execute() 触发时，按拓扑顺序递归执行
- 每个节点执行一次，结果缓存（如果需要）
```

### 4.3 带 InputNode 的 DAG 执行

```
用户代码：
from ray.dag import InputNode

@ray.remote
def process(data, multiplier):
    return data * multiplier

with InputNode() as dag_input:
    node = process.bind(dag_input[0], dag_input[1])

# 执行多次，传入不同参数
result1 = node.execute(10, 2)  # 20
result2 = node.execute(5, 3)   # 15

流程：

1. 构建阶段
   ├── InputNode() 创建输入占位符
   ├── dag_input[0] 和 dag_input[1] 创建索引访问器
   └── process.bind(dag_input[0], dag_input[1])
       └── 记录参数为 InputNode 的引用

2. 第一次执行：node.execute(10, 2)
   ├── 进入 execute()，检测到 InputNode
   ├── 将 (10, 2) 注入到 InputNode
   │   └── dag_input._value = (10, 2)
   │
   ├── 解析参数
   │   ├── dag_input[0] → 解析为 10
   │   └── dag_input[1] → 解析为 2
   │
   ├── 执行 process.remote(10, 2)
   └── 返回 20

3. 第二次执行：node.execute(5, 3)
   ├── 重新注入 InputNode
   │   └── dag_input._value = (5, 3)
   │
   ├── 解析参数
   │   ├── dag_input[0] → 解析为 5
   │   └── dag_input[1] → 解析为 3
   │
   ├── 执行 process.remote(5, 3)
   └── 返回 15

优势：
- DAG 定义一次，可以多次执行
- 不同输入复用同一个计算图
- 适合需要多次执行的场景（如 Serving）
```

### 4.4 Actor DAG 执行流程

```
用户代码：
@ray.remote
class Counter:
    def __init__(self, init_value):
        self.value = init_value
    
    def increment(self, delta):
        self.value += delta
        return self.value
    
    def get(self):
        return self.value

# 构建 DAG
counter = Counter.bind(0)
inc1 = counter.increment.bind(10)
inc2 = counter.increment.bind(inc1)  # 链式调用
result = counter.get.bind()

# 执行
final_value = result.execute()  # 10

流程：

1. ClassNode 创建
   └── Counter.bind(0) 创建 ClassNode(Counter, args=[0])
       └── 返回 ClassNode 实例（counter）

2. 方法调用链
   ├── counter.increment.bind(10)
   │   ├── 创建 ClassMethodNode
   │   │   ├── _parent = counter (ClassNode)
   │   │   ├── _method_name = "increment"
   │   │   └── _args = [10]
   │   └── 返回 ClassMethodNode (inc1)
   │
   └── counter.increment.bind(inc1)
       ├── 创建 ClassMethodNode
       │   ├── _parent = counter (ClassNode)
       │   ├── _method_name = "increment"
       │   └── _args = [inc1]  # 注意：依赖另一个方法调用
       └── 返回 ClassMethodNode (inc2)

3. 执行阶段
   ├── result.execute() 触发
   │
   ├── 首先执行 counter (ClassNode)
   │   ├── 调用 Counter.remote(0)
   │   ├── 创建 Actor 实例
   │   └── 返回 ActorHandle
   │
   ├── 执行 inc1 (ClassMethodNode)
   │   ├── 解析 parent → ActorHandle
   │   ├── 调用 ActorHandle.increment.remote(10)
   │   └── 返回 ObjectRef[10]
   │
   ├── 执行 inc2 (ClassMethodNode)
   │   ├── 解析 parent → ActorHandle (同一个)
   │   ├── 解析 args[0] (inc1) → ObjectRef[10] → 10
   │   ├── 调用 ActorHandle.increment.remote(10)
   │   ├── Actor 内部：self.value = 10 + 10 = 20
   │   └── 返回 ObjectRef[20]
   │
   └── 执行 result (ClassMethodNode)
       ├── 调用 ActorHandle.get.remote()
       └── 返回 ObjectRef[20]

关键点：
- ClassNode 在执行时创建 Actor
- ClassMethodNode 在同一个 Actor 上链式调用方法
- Actor 状态在多次方法调用间保持
```

### 4.5 Compiled DAG 执行流程 ⭐高性能

```
场景：GPU 密集型工作负载，需要最小化延迟

用户代码：
@ray.remote(num_gpus=1)
class Model:
    def __init__(self):
        self.model = load_model()
    
    def forward(self, data):
        return self.model(data)

@ray.remote
def preprocess(raw_data):
    return preprocess_fn(raw_data)

# 构建 DAG
with InputNode() as inp:
    preprocessed = preprocess.bind(inp)
    model = Model.bind()
    output = model.forward.bind(preprocessed)

# 编译 DAG
compiled_dag = output.experimental_compile()

# 执行（高性能）
result = compiled_dag.execute(raw_data)

编译过程：

1. 拓扑分析
   ├── 分析 DAG 结构
   ├── 识别所有节点和边
   └── 生成执行顺序
       └── InputNode → preprocess → Model.forward

2. 通道分配（Channel Allocation）
   ├── 为每条边分配通信通道
   │   ├── InputNode → preprocess: SharedMemoryChannel
   │   └── preprocess → Model.forward: IntraProcessChannel
   │
   └── 选择最优传输方式
       ├── 同进程：直接内存引用
       ├── 同节点：共享内存（Plasma）
       └── 跨节点：NCCL（GPU）或 gRPC

3. Actor 预分配
   ├── 提前创建所有 Actors
   ├── 建立 Actor 到节点的映射
   └── 初始化通信通道

4. 生成执行计划
   ├── 为每个 Actor 生成执行任务列表
   ├── 任务包含：READ → COMPUTE → WRITE
   └── 调度顺序基于依赖关系

执行过程（零拷贝 + 流水线）：

1. execute(raw_data) 调用
   ├── 将 raw_data 写入 InputChannel
   └── 触发流水线执行

2. preprocess Actor 执行
   ├── READ: 从 InputChannel 读取 raw_data（零拷贝）
   ├── COMPUTE: 执行 preprocess_fn(raw_data)
   ├── WRITE: 将结果写入 SharedMemoryChannel
   └── 不需要 ray.get()，直接内存传递

3. Model Actor 执行（同时进行）
   ├── READ: 从 SharedMemoryChannel 读取（零拷贝）
   ├── COMPUTE: 执行 model.forward()
   ├── WRITE: 将结果写入 OutputChannel
   └── GPU 数据可以通过 NCCL 零拷贝传输

4. 返回结果
   └── 从 OutputChannel 读取最终结果

性能优势：
- 零拷贝：消除序列化/反序列化开销
- 流水线：preprocess 和 model.forward 可以并行
- 预分配：避免每次执行时创建 Actors
- 最优通信：根据 locality 选择最快的传输方式

性能对比：
- 普通 DAG：1000 次推理耗时 ~100s
- Compiled DAG：1000 次推理耗时 ~10s（10x 提速）
```

## 5. Ray Workflow 核心流程详解

### 5.1 Workflow Step 创建和执行

```
用户代码：
import ray
from ray import workflow

@workflow.step
def load_data(path):
    data = read_file(path)
    return data

@workflow.step
def process(data):
    return transform(data)

@workflow.step
def save_result(data, output_path):
    write_file(output_path, data)
    return "success"

# 构建 Workflow（类似 DAG）
data = load_data.step("input.csv")
processed = process.step(data)
result = save_result.step(processed, "output.csv")

# 执行 Workflow
workflow.run(result, workflow_id="my_workflow")

流程：

1. Step 装饰器
   └── @workflow.step 装饰函数
       ├── 将函数转换为 WorkflowStepFunction
       ├── 添加持久化和恢复能力
       └── 返回增强的函数对象

2. 构建 Workflow DAG
   ├── load_data.step("input.csv")
   │   ├── 类似 DAG 的 .bind()
   │   ├── 创建 WorkflowStepRef
   │   │   ├── 记录 step_id（唯一标识）
   │   │   ├── 记录函数和参数
   │   │   └── 记录依赖关系
   │   └── 返回 WorkflowStepRef
   │
   ├── process.step(data)
   │   ├── data 是 WorkflowStepRef（依赖）
   │   └── 创建新的 WorkflowStepRef
   │
   └── save_result.step(processed, "output.csv")
       └── 创建最终的 WorkflowStepRef

3. 执行 Workflow
   └── workflow.run(result, workflow_id="my_workflow")
       ├── 检查是否有已存在的 Checkpoint
       │   └── workflow_storage.get("my_workflow")
       │
       ├── 如果没有 Checkpoint，从头执行
       │   └── execute_workflow(result)
       │
       └── 如果有 Checkpoint，恢复执行
           └── recover_workflow("my_workflow")
```

### 5.2 Workflow 持久化机制

```
Workflow 执行详细流程：

1. 执行 load_data Step
   ├── step_executor.execute_step(load_data, args=["input.csv"])
   │
   ├── 检查 Checkpoint
   │   └── workflow_storage.get_step_output(step_id="load_data")
   │   └── 如果存在，直接返回缓存结果（跳过执行）
   │
   ├── 执行 Step
   │   ├── 调用 load_data("input.csv")
   │   ├── data = read_file("input.csv")
   │   └── 返回 data
   │
   ├── 持久化结果（Checkpoint）
   │   ├── workflow_storage.save_step_output(
   │   │       step_id="load_data",
   │   │       output=data,
   │   │       metadata={
   │   │           "step_name": "load_data",
   │   │           "args": ["input.csv"],
   │   │           "timestamp": now()
   │   │       }
   │   │   )
   │   │
   │   └── 存储到：{storage_path}/my_workflow/steps/load_data/output
   │
   └── 返回 data（传递给下游 Step）

2. 执行 process Step
   ├── 检查依赖
   │   ├── 依赖 load_data 的输出
   │   └── 如果 load_data 未完成，等待或递归执行
   │
   ├── 检查 Checkpoint
   │   └── 如果存在，跳过执行
   │
   ├── 执行 Step
   │   └── processed = transform(data)
   │
   ├── 持久化结果
   │   └── 存储到：{storage_path}/my_workflow/steps/process/output
   │
   └── 返回 processed

3. 执行 save_result Step
   ├── 类似流程
   └── 持久化 "success" 结果

4. Workflow 完成
   ├── 标记 Workflow 状态为 FINISHED
   ├── workflow_storage.save_workflow_meta(
   │       workflow_id="my_workflow",
   │       status="FINISHED",
   │       steps=["load_data", "process", "save_result"]
   │   )
   └── 返回最终结果

存储结构：
{storage_path}/
└── my_workflow/
    ├── workflow_meta.json          # Workflow 元数据
    ├── steps/
    │   ├── load_data/
    │   │   ├── output              # Step 输出（序列化）
    │   │   └── metadata.json       # Step 元数据
    │   ├── process/
    │   │   ├── output
    │   │   └── metadata.json
    │   └── save_result/
    │       ├── output
    │       └── metadata.json
    └── checkpoints/                # Checkpoint 快照
```

### 5.3 Workflow 故障恢复流程

```
场景：Workflow 执行到 process Step 时 Worker 崩溃

故障前状态：
- load_data Step: 已完成，已持久化
- process Step: 执行中，未持久化
- save_result Step: 未执行

故障发生：
Worker 进程崩溃 / 节点故障 / 网络中断

恢复流程：

1. 检测故障
   ├── Ray 检测到 Worker 失败
   └── Workflow 管理器接收到故障通知

2. 加载 Workflow 元数据
   └── workflow_storage.load_workflow_meta("my_workflow")
       ├── 读取 workflow_meta.json
       ├── 获取 Workflow 状态：RUNNING
       └── 获取 Step 列表和依赖关系

3. 恢复执行
   └── recovery.recover_workflow("my_workflow")
       │
       ├── 遍历所有 Steps，检查完成状态
       │   ├── load_data: 已完成（有 Checkpoint）
       │   │   └── 跳过，直接加载结果
       │   │
       │   ├── process: 未完成（无 Checkpoint）
       │   │   ├── 检查依赖：load_data（已完成）
       │   │   ├── 加载 load_data 的输出
       │   │   └── 重新执行 process Step
       │   │       ├── 调用 transform(data)
       │   │       ├── 持久化结果
       │   │       └── 继续
       │   │
       │   └── save_result: 未执行
       │       ├── 检查依赖：process（刚完成）
       │       ├── 加载 process 的输出
       │       └── 执行 save_result Step
       │
       └── Workflow 恢复完成

关键点：
- ✅ load_data 不会重新执行（幂等性）
- ✅ process 会重新执行（因为未持久化）
- ✅ 恢复过程对用户透明
- ✅ 最终结果与无故障情况一致

4. 更新 Workflow 状态
   └── workflow_storage.save_workflow_meta(
           workflow_id="my_workflow",
           status="FINISHED"
       )
```

### 5.4 Workflow 事务语义

```
事务保证：每个 Step 要么完全执行成功并持久化，要么不执行

实现机制：

1. 两阶段提交（Two-Phase Commit）
   
   阶段一：执行 Step
   ├── 执行用户函数
   ├── 将结果写入临时位置
   │   └── {storage}/my_workflow/steps/load_data/output.tmp
   └── 如果执行失败，清理临时文件

   阶段二：提交结果
   ├── 原子性重命名
   │   └── mv output.tmp → output
   ├── 更新 Step 元数据
   └── 标记 Step 为 COMPLETED

2. 幂等性保证
   
   每个 Step 可以安全地多次执行：
   
   def execute_step_idempotent(step_id, func, args):
       # 检查是否已完成
       output = get_step_output(step_id)
       if output is not None:
           return output  # 已完成，直接返回
       
       # 执行 Step
       result = func(*args)
       
       # 原子性保存
       save_step_output_atomic(step_id, result)
       
       return result

3. 依赖管理
   
   Step 只有在所有依赖完成后才执行：
   
   def execute_with_dependencies(step, dependencies):
       # 等待所有依赖完成
       for dep in dependencies:
           ensure_step_completed(dep)
       
       # 执行当前 Step
       return execute_step(step)

4. 故障场景

   场景1：Step 执行中崩溃
   ├── 临时文件存在，但未提交
   ├── 恢复时检测到未提交
   └── 重新执行 Step（幂等）

   场景2：Step 执行成功，提交前崩溃
   ├── 结果已计算，但未写入
   ├── 恢复时重新执行
   └── 结果一致（幂等函数）

   场景3：Step 提交成功，标记前崩溃
   ├── 结果已持久化
   ├── 恢复时检测到已完成
   └── 跳过执行

示例：
@workflow.step
def transfer_money(from_account, to_account, amount):
    # 这个 Step 要么完全成功，要么不执行
    deduct(from_account, amount)
    add(to_account, amount)
    return "success"

# 如果在 add() 前崩溃，整个 Step 会重新执行
# deduct() 会再次执行（需要函数本身幂等，或使用事务）
```

## 6. 关键设计亮点

### 6.1 静态计算图的优势

**传统 `.remote()` 的问题**：
```python
# 每次调用立即提交任务，无法全局优化
result1 = task1.remote()  # 立即执行
result2 = task2.remote(result1)  # 必须等待 task1 完成
```

**DAG `.bind()` 的优势**：
```python
# 构建完整图后再执行，可以全局优化
node1 = task1.bind()
node2 = task2.bind(node1)
result = node2.execute()  # 此时才执行，可以优化调度
```

**优化空间**：
1. **并行调度**：识别可并行的任务，同时提交
2. **算子融合**：合并相邻的小任务，减少开销
3. **数据局部性**：优先在数据所在节点调度任务
4. **资源预分配**：提前分配所需的 Actors

### 6.2 Compiled DAG 的性能突破

**传统 DAG 的开销**：
```
每次执行：
1. 递归解析参数（Python 函数调用）
2. 提交 Ray Tasks（RPC 开销）
3. 序列化/反序列化数据
4. 对象传输（通过 Object Store）

总开销：~10-50ms per task
```

**Compiled DAG 的优化**：
```
编译一次：
1. 生成执行计划（C++ 层）
2. 预分配 Actors 和通道
3. 建立零拷贝数据路径

每次执行：
1. 直接内存写入（无序列化）
2. 无 Python 递归开销
3. 流水线并行执行

总开销：~0.1-1ms per task（10-100x 提速）
```

**适用场景**：
- ✅ 高吞吐量推理（Serving）
- ✅ GPU 密集型工作负载
- ✅ 需要极低延迟的应用
- ❌ 复杂的动态图（不适合）

### 6.3 Workflow 的持久化策略

**为什么需要持久化？**

长时间运行的工作流面临的挑战：
- ⏰ 执行时间长（几小时到几天）
- 💸 中间结果昂贵（训练的模型）
- 🔥 故障概率高（节点故障、网络问题）
- 🔄 需要恢复能力

**Workflow 的解决方案**：

```python
# 传统 Ray Tasks：故障后从头开始
@ray.remote
def expensive_step1():
    train_model()  # 耗时 2 小时
    return model

@ray.remote
def expensive_step2(model):
    evaluate(model)  # 耗时 1 小时
    return metrics

model = expensive_step1.remote()
metrics = expensive_step2.remote(model)
# 如果在 expensive_step2 时故障，
# 整个流程重新开始，浪费 2 小时 ❌

# Workflow：自动 Checkpoint
@workflow.step
def expensive_step1():
    train_model()  # 耗时 2 小时，执行后持久化
    return model

@workflow.step
def expensive_step2(model):
    evaluate(model)  # 耗时 1 小时
    return metrics

model = expensive_step1.step()
metrics = expensive_step2.step(model)
workflow.run(metrics, workflow_id="training")
# 如果在 expensive_step2 时故障，
# 恢复时 expensive_step1 不会重新执行 ✅
# 只需重新执行 expensive_step2（1 小时）
```

**持久化粒度**：
- 📦 Step 级别：每个 Step 完成后持久化
- 📊 细粒度：可以持久化 Step 内的中间状态（高级）
- 🗂️ 粗粒度：整个 Workflow 完成后持久化（不推荐）

### 6.4 Workflow 的事务语义

**为什么需要事务？**

问题场景：
```python
@workflow.step
def process_order(order_id):
    # 步骤1：扣减库存
    deduct_inventory(order_id)
    
    # 如果这里崩溃... ⚠️
    
    # 步骤2：创建订单
    create_order(order_id)
    
    return "success"

# 问题：库存已扣减，但订单未创建
# 恢复后会重新执行，库存会被重复扣减 ❌
```

**Workflow 的保证**：
```python
# Workflow 保证 Step 的原子性
# 要么整个 Step 成功，要么不执行

@workflow.step
def process_order(order_id):
    deduct_inventory(order_id)
    # 崩溃后，整个 Step 会重新执行
    create_order(order_id)
    return "success"

# 用户需要确保操作幂等：
# - deduct_inventory 应该检查是否已扣减
# - create_order 应该检查订单是否已创建
```

**最佳实践**：
```python
# 方法1：幂等操作
@workflow.step
def process_order_idempotent(order_id):
    # 检查操作是否已完成
    if is_inventory_deducted(order_id):
        pass  # 跳过
    else:
        deduct_inventory(order_id)
    
    if order_exists(order_id):
        pass  # 跳过
    else:
        create_order(order_id)
    
    return "success"

# 方法2：拆分 Steps
@workflow.step
def deduct_inventory_step(order_id):
    deduct_inventory(order_id)
    return order_id

@workflow.step
def create_order_step(order_id):
    create_order(order_id)
    return "success"

# 每个 Step 单独持久化，粒度更细
order_id = deduct_inventory_step.step(order_id)
result = create_order_step.step(order_id)
```

### 6.5 InputNode 的灵活性

**InputNode 解决的问题**：

```python
# 问题：如何构建可复用的 DAG？

# 方法1：硬编码输入（不灵活）
@ray.remote
def process(data):
    return data * 2

node = process.bind(10)  # 输入固定为 10
# 无法改变输入 ❌

# 方法2：使用 InputNode（灵活）
from ray.dag import InputNode

with InputNode() as inp:
    node = process.bind(inp)

# 可以多次执行，传入不同输入 ✅
result1 = node.execute(10)  # 20
result2 = node.execute(20)  # 40
result3 = node.execute(30)  # 60
```

**InputNode 的高级用法**：

```python
# 1. 多参数输入
with InputNode() as inp:
    result = func.bind(inp[0], inp[1], inp[2])

result.execute(1, 2, 3)

# 2. 字典输入
with InputNode() as inp:
    result = func.bind(inp["x"], inp["y"])

result.execute({"x": 1, "y": 2})

# 3. 对象属性访问
from dataclasses import dataclass

@dataclass
class Input:
    x: int
    y: int

with InputNode() as inp:
    result = func.bind(inp.x, inp.y)

result.execute(Input(x=1, y=2))

# 4. 广播输入到多个节点
with InputNode() as inp:
    node1 = model1.forward.bind(inp)
    node2 = model2.forward.bind(inp)
    result = ensemble.bind(node1, node2)

result.execute(data)  # data 同时发送给 model1 和 model2
```

### 6.6 Actor 的状态管理

**Actor DAG 的独特之处**：

```python
# 普通任务：无状态
@ray.remote
def stateless_task(x):
    return x * 2

# 每次调用都是独立的
stateless_task.remote(10)
stateless_task.remote(20)

# Actor：有状态
@ray.remote
class StatefulActor:
    def __init__(self):
        self.count = 0
    
    def increment(self):
        self.count += 1
        return self.count

actor = StatefulActor.remote()
actor.increment.remote()  # 1
actor.increment.remote()  # 2（状态保持）
```

**Actor DAG 的状态一致性**：

```python
@ray.remote
class Counter:
    def __init__(self):
        self.value = 0
    
    def add(self, x):
        self.value += x
        return self.value

# 构建 DAG
counter = Counter.bind()
step1 = counter.add.bind(10)
step2 = counter.add.bind(20)
step3 = counter.add.bind(step1)  # 依赖 step1 的结果

# 执行
result = step3.execute()

# 执行顺序：
# 1. 创建 Counter Actor (value=0)
# 2. 执行 counter.add(10) → value=10, 返回 10
# 3. 执行 counter.add(20) → value=30, 返回 30
# 4. 执行 counter.add(10) → value=40, 返回 40
# 
# 注意：step1 和 step2 在同一个 Actor 上执行
# 状态累积：0 → 10 → 30 → 40
```

## 7. 性能优化技巧

### 7.1 选择合适的 DAG 类型

```python
# 场景1：低延迟要求（<1ms）
# 使用 Compiled DAG
dag = build_dag()
compiled = dag.experimental_compile()
result = compiled.execute(data)  # ~0.5ms

# 场景2：复杂动态图
# 使用普通 DAG
dag = build_complex_dag(dynamic_params)
result = dag.execute()  # ~10ms，但灵活

# 场景3：需要容错
# 使用 Workflow
wf = build_workflow()
workflow.run(wf, workflow_id="my_wf")  # 自动 Checkpoint
```

### 7.2 减少 DAG 深度

```python
# ❌ 不好：DAG 深度过大
node1 = task.bind(1)
node2 = task.bind(node1)
node3 = task.bind(node2)
node4 = task.bind(node3)
# ...
node100 = task.bind(node99)  # 深度 100

# 问题：
# - 递归解析开销大
# - 无法并行执行
# - 延迟累积（100 * 任务延迟）

# ✅ 好：减少深度，增加宽度
inputs = [task.bind(i) for i in range(100)]
results = reduce_task.bind(inputs)  # 深度 2

# 优势：
# - 100 个任务并行执行
# - 延迟低（2 * 任务延迟）
```

### 7.3 复用 Actors

```python
# ❌ 不好：每次创建新 Actor
def build_dag(i):
    actor = Model.bind()  # 每次都创建
    return actor.forward.bind(data)

results = [build_dag(i).execute() for i in range(100)]
# 问题：创建 100 个 Actors，开销大

# ✅ 好：复用 Actor
actor = Model.bind()  # 创建一次
dags = [actor.forward.bind(data) for _ in range(100)]
results = [dag.execute() for dag in dags]
# 优势：只创建 1 个 Actor
```

### 7.4 Workflow 的 Checkpoint 策略

```python
# 场景1：昂贵的计算步骤
@workflow.step  # 自动 Checkpoint
def expensive_step():
    train_model()  # 耗时很长
    return model

# 场景2：廉价的计算步骤
@workflow.step(checkpoint=False)  # 禁用 Checkpoint
def cheap_step(x):
    return x * 2  # 很快，不值得持久化

# 场景3：选择性 Checkpoint
@workflow.step
def conditional_checkpoint(x):
    if x > 1000:  # 只对大数据 Checkpoint
        workflow.checkpoint()
    return process(x)
```

### 7.5 Compiled DAG 的批处理

```python
# Compiled DAG 支持批量输入
compiled_dag = dag.experimental_compile()

# ❌ 不好：逐个执行
results = []
for data in dataset:
    result = compiled_dag.execute(data)
    results.append(result)

# ✅ 好：批量执行
batch_size = 32
batches = [dataset[i:i+batch_size] 
           for i in range(0, len(dataset), batch_size)]

results = []
for batch in batches:
    batch_results = [compiled_dag.execute(data) for data in batch]
    results.extend(batch_results)

# 更好：使用异步执行
import asyncio

async def execute_batch(batch):
    return await asyncio.gather(*[
        compiled_dag.execute_async(data) for data in batch
    ])

results = await execute_batch(dataset)
```

## 8. 调试技巧

### 8.1 可视化 DAG 结构

```python
import ray
from ray.dag import InputNode

@ray.remote
def task1(x):
    return x * 2

@ray.remote
def task2(a, b):
    return a + b

# 构建 DAG
with InputNode() as inp:
    node1 = task1.bind(inp)
    node2 = task1.bind(node1)
    result = task2.bind(node1, node2)

# 打印 DAG 结构
print(result)
# 输出：
# task2
# ├─ task1
# │  └─ InputNode
# └─ task1
#    └─ task1
#       └─ InputNode

# 或者生成图形化表示
from ray.dag.viz import visualize_dag
visualize_dag(result, filename="my_dag.png")
```

### 8.2 Workflow 状态检查

```python
# 检查 Workflow 状态
status = workflow.get_status("my_workflow")
print(status)
# 输出：WorkflowStatus.RUNNING / FINISHED / FAILED

# 列出所有 Steps
steps = workflow.list_steps("my_workflow")
for step in steps:
    print(f"{step.name}: {step.status}")

# 获取 Step 输出
output = workflow.get_step_output("my_workflow", "step1")

# 取消 Workflow
workflow.cancel("my_workflow")
```

### 8.3 启用详细日志

```python
import logging

# 启用 DAG 日志
logging.getLogger("ray.dag").setLevel(logging.DEBUG)

# 启用 Workflow 日志
logging.getLogger("ray.workflow").setLevel(logging.DEBUG)

# 或者设置环境变量
# export RAY_DAG_LOG_LEVEL=debug
# export RAY_WORKFLOW_LOG_LEVEL=debug
```

### 8.4 性能分析

```python
import time

# 测量 DAG 执行时间
start = time.time()
result = dag.execute()
print(f"DAG execution time: {time.time() - start:.3f}s")

# 对比 Compiled DAG
compiled = dag.experimental_compile()
start = time.time()
result = compiled.execute(data)
print(f"Compiled DAG execution time: {time.time() - start:.3f}s")

# 使用 Ray Dashboard 查看详细性能
# 访问 http://localhost:8265
# Dashboard → Tasks → Timeline
```

## 9. 常见问题

### Q1: DAG vs 直接使用 .remote()，什么时候用 DAG？

**使用 DAG 的场景**：
- ✅ 需要多次执行相同的计算图（如 Serving）
- ✅ 需要全局优化（并行调度、算子融合）
- ✅ 需要可视化和调试计算图
- ✅ 需要极致性能（Compiled DAG）

**直接使用 .remote() 的场景**：
- ✅ 一次性执行的任务
- ✅ 动态的任务图（运行时决定）
- ✅ 简单的任务流程

### Q2: Workflow vs Ray Tasks，什么时候用 Workflow？

**使用 Workflow 的场景**：
- ✅ 长时间运行（>1小时）
- ✅ 中间结果昂贵（训练的模型）
- ✅ 需要容错和恢复
- ✅ 业务流程（有状态、有步骤）

**使用 Ray Tasks 的场景**：
- ✅ 短时间运行（<10分钟）
- ✅ 无状态计算
- ✅ 低延迟要求
- ✅ 简单的数据处理

### Q3: 如何处理 Workflow 中的异常？

```python
# 方法1：Step 内捕获异常
@workflow.step
def robust_step(x):
    try:
        result = risky_operation(x)
        return result
    except Exception as e:
        # 记录错误，返回默认值
        log_error(e)
        return default_value

# 方法2：Workflow 级别的异常处理
try:
    result = workflow.run(my_workflow, workflow_id="wf1")
except workflow.WorkflowExecutionError as e:
    # 处理 Workflow 失败
    print(f"Workflow failed: {e}")
    # 可以选择恢复或重新运行
    result = workflow.resume("wf1")

# 方法3：配置重试
@workflow.step(max_retries=3)
def retriable_step(x):
    return flaky_operation(x)
```

### Q4: Compiled DAG 的限制是什么？

**限制**：
- ❌ 不支持动态图（执行时改变结构）
- ❌ 不支持 Python 对象（只支持数值数据）
- ❌ 需要显式指定数据类型和形状
- ❌ 调试困难（编译后是 C++ 代码）

**适用场景**：
- ✅ 固定的模型推理流程
- ✅ GPU 密集型计算
- ✅ 高吞吐量要求
- ✅ 数据类型明确（Tensor、NumPy array）

### Q5: 如何在 DAG 中共享大对象？

```python
# 问题：每次 execute() 都会复制输入
large_data = np.random.rand(1000000)

dag = process.bind(InputNode())
for _ in range(100):
    result = dag.execute(large_data)  # 复制 100 次 ❌

# 解决方案1：使用 ray.put() 共享
large_data_ref = ray.put(large_data)

dag = process.bind(InputNode())
for _ in range(100):
    result = dag.execute(large_data_ref)  # 传递引用 ✅

# 解决方案2：使用 Actor 缓存
@ray.remote
class DataHolder:
    def __init__(self, data):
        self.data = data
    
    def process(self):
        return compute(self.data)

holder = DataHolder.bind(large_data)
dag = holder.process.bind()
for _ in range(100):
    result = dag.execute()  # 数据在 Actor 中 ✅
```

## 10. 源码阅读检查清单

### ✅ DAG 核心
- [x] DAGNode 基类和子类（FunctionNode、ClassNode）
- [x] bind() 方法的实现
- [x] execute() 的递归解析和执行
- [x] InputNode 的参数注入机制
- [x] MultiOutputNode 的实现

**详细文档**：参见 [DAG核心详解.md](./DAG核心详解.md)

### ✅ Compiled DAG
- [x] CompiledDAG 的编译过程
- [x] 通道（Channel）的分配和通信
- [x] 零拷贝数据传输
- [x] 执行调度（READ/COMPUTE/WRITE）
- [x] NCCL 和共享内存的使用

**详细文档**：参见 [CompiledDAG详解.md](./CompiledDAG详解.md)

### ✅ Workflow 基础
- [x] @workflow.step 装饰器
- [x] WorkflowStepRef 的创建
- [x] workflow.run() 的执行流程
- [x] Step 依赖解析

**详细文档**：参见 [Workflow基础详解.md](./Workflow基础详解.md)

### ✅ Workflow 持久化
- [ ] WorkflowStorage 的实现
- [ ] Checkpoint 的存储格式
- [ ] Step 输出的序列化
- [ ] 元数据管理

### ✅ Workflow 恢复
- [ ] 故障检测机制
- [ ] recover_workflow() 的实现
- [ ] Step 完成状态检查
- [ ] 依赖恢复

### ✅ 与 Ray Core 集成
- [ ] DAG 如何调用 Ray Tasks
- [ ] Workflow 如何使用 Object Store
- [ ] Actor 在 DAG 中的生命周期

## 11. 总结

Ray DAG 和 Workflow 为 Ray 提供了更高层次的抽象：

**Ray DAG**：
- 🎯 **静态计算图**：通过 `.bind()` 构建，通过 `.execute()` 执行
- ⚡ **高性能**：Compiled DAG 实现零拷贝和流水线执行
- 🔄 **可复用**：同一个 DAG 可以多次执行，传入不同输入
- 📊 **可优化**：全局视图下的调度优化

**Ray Workflow**：
- 💾 **持久化**：每个 Step 自动 Checkpoint
- 🔄 **可恢复**：故障后从 Checkpoint 恢复
- 📝 **事务语义**：Step 级别的原子性
- ⏰ **长时间运行**：适合小时级、天级的工作流

**核心设计精髓**：
- 🔗 **分离定义和执行**：`.bind()` 构建图，`.execute()` 触发执行
- 🚀 **多层优化**：从 Python DAG 到 Compiled DAG 的性能阶梯
- 💪 **容错能力**：Workflow 的 Checkpoint 和恢复机制
- 🏗️ **可组合性**：DAG 节点可以任意组合，构建复杂流程

**学习路径**：
1. 从简单的 DAG 示例开始（2-3天）
2. 理解 DAG 的执行机制（3-4天）
3. 掌握 Compiled DAG（3-4天）⭐关键
4. 深入 Workflow 的持久化和恢复（3-4天）
5. 实践高级特性（2-3天）

---

**相关文档**：
- [Ray Data 源码阅读指南](./RayData_源码阅读指南.md)
- [Ray 生态系统源码阅读总览](./Ray生态系统_源码阅读总览.md)
- [GCS 源码阅读指南](./GCS_源码阅读指南.md)

Ray DAG 和 Workflow 是构建复杂 AI/ML 应用的基础，深入理解它们将帮助您：
- 🏗️ 构建高性能的模型服务（Ray Serve）
- 🔄 设计可靠的 ML Pipeline
- 📊 优化分布式计算图
- 💡 为 Ray 生态贡献代码

Happy coding! 🚀

