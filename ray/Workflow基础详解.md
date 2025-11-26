# Ray Workflow 基础详解

## 1. @workflow.step 装饰器

### 1.1 装饰器的作用

`@workflow.step` 装饰器将普通函数转换为 Workflow Step 函数，添加持久化和恢复能力。

**使用示例**：

```python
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
```

### 1.2 装饰器实现原理

**核心功能**：
1. **函数包装**：将函数包装为 `WorkflowStepFunction`
2. **添加持久化能力**：每个 Step 执行后自动 Checkpoint
3. **添加恢复能力**：支持从 Checkpoint 恢复执行
4. **依赖管理**：自动管理 Step 之间的依赖关系

**实现流程**：
```
@workflow.step 装饰器
├── 创建 WorkflowStepFunction 对象
├── 包装原始函数
├── 添加 .step() 方法（类似 DAG 的 .bind()）
└── 返回增强的函数对象
```

### 1.3 WorkflowStepFunction

`WorkflowStepFunction` 是装饰后的函数对象，提供：

- **`.step()` 方法**：创建 `WorkflowStepRef`（类似 DAG 的 `.bind()`）
- **持久化逻辑**：自动保存执行结果
- **恢复逻辑**：从 Checkpoint 恢复执行

## 2. WorkflowStepRef 的创建

### 2.1 Step 引用

当调用 `.step()` 方法时，会创建 `WorkflowStepRef` 对象。

**使用示例**：

```python
# 创建 Step 引用
data = load_data.step("input.csv")
processed = process.step(data)
result = save_result.step(processed, "output.csv")
```

### 2.2 WorkflowStepRef 结构

`WorkflowStepRef` 包含：

1. **step_id**：Step 的唯一标识符
2. **函数引用**：指向被装饰的函数
3. **参数**：Step 的参数（可以是其他 `WorkflowStepRef`）
4. **依赖关系**：依赖的其他 Steps

**关键属性**：
- `step_id`：唯一标识，用于 Checkpoint 存储
- `func`：原始函数对象
- `args`：位置参数
- `kwargs`：关键字参数
- `dependencies`：依赖的 `WorkflowStepRef` 列表

### 2.3 依赖关系构建

**依赖识别**：
- 如果参数是 `WorkflowStepRef`，则建立依赖关系
- 系统自动构建依赖图（类似 DAG）

**示例**：
```python
data = load_data.step("input.csv")      # step_id: "load_data"
processed = process.step(data)          # step_id: "process", 依赖: ["load_data"]
result = save_result.step(processed, "output.csv")  # step_id: "save_result", 依赖: ["process"]
```

## 3. workflow.run() 的执行流程

### 3.1 执行入口

`workflow.run()` 是执行 Workflow 的入口函数。

**使用示例**：

```python
result = workflow.run(result, workflow_id="my_workflow")
```

### 3.2 执行流程

**完整流程**：

```
workflow.run(workflow_step_ref, workflow_id)

1. 检查 Checkpoint
   ├── workflow_storage.get_workflow_meta(workflow_id)
   ├── 如果存在且状态为 FINISHED
   │   └── 直接返回缓存结果
   │
   └── 如果不存在或状态为 RUNNING
       └── 继续执行

2. 解析依赖图
   ├── 从 workflow_step_ref 开始
   ├── 递归收集所有依赖的 Steps
   └── 构建执行顺序（拓扑排序）

3. 执行 Steps（按拓扑顺序）
   ├── 对于每个 Step：
   │   ├── 检查 Checkpoint
   │   │   └── 如果存在，跳过执行
   │   │
   │   ├── 检查依赖
   │   │   └── 等待所有依赖完成
   │   │
   │   ├── 执行 Step
   │   │   ├── 调用原始函数
   │   │   └── 获取返回值
   │   │
   │   ├── 持久化结果
   │   │   ├── 序列化返回值
   │   │   ├── 保存到存储
   │   │   └── 更新元数据
   │   │
   │   └── 传递给下游 Steps
   │
   └── 返回最终结果

4. 更新 Workflow 状态
   ├── 标记为 FINISHED
   └── 保存元数据
```

### 3.3 执行器实现

**Step 执行器**（`step_executor.py`）：

```python
def execute_step(step_ref: WorkflowStepRef):
    """执行单个 Step"""
    
    # 1. 检查 Checkpoint
    checkpoint = workflow_storage.get_step_output(step_ref.step_id)
    if checkpoint is not None:
        return checkpoint  # 已执行，直接返回
    
    # 2. 解析依赖
    dependencies = step_ref.dependencies
    for dep in dependencies:
        ensure_step_completed(dep)  # 确保依赖已完成
    
    # 3. 执行函数
    resolved_args = resolve_args(step_ref.args, dependencies)
    result = step_ref.func(*resolved_args)
    
    # 4. 持久化
    workflow_storage.save_step_output(
        step_id=step_ref.step_id,
        output=result,
        metadata={
            "step_name": step_ref.func.__name__,
            "args": step_ref.args,
            "timestamp": now()
        }
    )
    
    return result
```

## 4. Step 依赖解析

### 4.1 依赖图构建

**依赖识别**：

```python
def build_dependency_graph(step_ref: WorkflowStepRef):
    """构建依赖图"""
    
    graph = {}
    visited = set()
    
    def traverse(step):
        if step.step_id in visited:
            return
        
        visited.add(step.step_id)
        
        # 收集依赖
        dependencies = []
        for arg in step.args:
            if isinstance(arg, WorkflowStepRef):
                dependencies.append(arg.step_id)
                traverse(arg)  # 递归处理依赖
        
        graph[step.step_id] = {
            "step": step,
            "dependencies": dependencies
        }
    
    traverse(step_ref)
    return graph
```

### 4.2 拓扑排序

**执行顺序确定**：

```python
def topological_sort(dependency_graph):
    """拓扑排序，确定执行顺序"""
    
    # 计算入度
    in_degree = {step_id: 0 for step_id in dependency_graph}
    for step_id, info in dependency_graph.items():
        for dep in info["dependencies"]:
            in_degree[step_id] += 1
    
    # 找到所有入度为 0 的节点（无依赖）
    queue = [step_id for step_id, degree in in_degree.items() if degree == 0]
    result = []
    
    while queue:
        step_id = queue.pop(0)
        result.append(step_id)
        
        # 更新依赖此节点的节点的入度
        for other_id, info in dependency_graph.items():
            if step_id in info["dependencies"]:
                in_degree[other_id] -= 1
                if in_degree[other_id] == 0:
                    queue.append(other_id)
    
    return result
```

### 4.3 依赖执行

**执行策略**：

1. **串行执行**：按拓扑顺序逐个执行
2. **并行执行**：无依赖的 Steps 可以并行执行
3. **依赖等待**：有依赖的 Step 等待所有依赖完成

**示例**：

```python
# DAG 结构：
# load_data → process → save_result
#           ↘ transform ↗

# 执行顺序：
# 1. load_data（无依赖）
# 2. process 和 transform（都依赖 load_data，可以并行）
# 3. save_result（依赖 process 和 transform）
```

## 5. Workflow 存储结构

### 5.1 存储路径

```
{storage_path}/
└── {workflow_id}/
    ├── workflow_meta.json          # Workflow 元数据
    ├── steps/
    │   ├── {step_id}/
    │   │   ├── output              # Step 输出（序列化）
    │   │   └── metadata.json       # Step 元数据
    │   └── ...
    └── checkpoints/                # Checkpoint 快照
```

### 5.2 元数据格式

**workflow_meta.json**：

```json
{
    "workflow_id": "my_workflow",
    "status": "FINISHED",
    "created_at": "2024-01-01T00:00:00",
    "updated_at": "2024-01-01T00:10:00",
    "steps": ["load_data", "process", "save_result"]
}
```

**step metadata.json**：

```json
{
    "step_id": "load_data",
    "step_name": "load_data",
    "args": ["input.csv"],
    "kwargs": {},
    "timestamp": "2024-01-01T00:00:00",
    "status": "COMPLETED"
}
```

## 6. 故障恢复机制

### 6.1 Checkpoint 检查

**恢复流程**：

```python
def recover_workflow(workflow_id):
    """恢复 Workflow"""
    
    # 1. 加载元数据
    meta = workflow_storage.load_workflow_meta(workflow_id)
    
    # 2. 检查每个 Step 的状态
    for step_id in meta["steps"]:
        checkpoint = workflow_storage.get_step_output(step_id)
        
        if checkpoint is None:
            # Step 未完成，需要重新执行
            step_ref = get_step_ref(step_id)
            execute_step(step_ref)
        else:
            # Step 已完成，跳过
            continue
    
    # 3. 继续执行剩余的 Steps
    continue_workflow_execution(workflow_id)
```

### 6.2 幂等性保证

**关键原则**：
- 每个 Step 可以安全地多次执行
- 如果 Checkpoint 存在，直接返回，不重新执行
- 确保最终结果一致性

## 7. 总结

Ray Workflow 基础机制：

1. **装饰器**：`@workflow.step` 将函数转换为 Workflow Step
2. **Step 引用**：`.step()` 创建 `WorkflowStepRef`，记录依赖关系
3. **执行流程**：`workflow.run()` 按拓扑顺序执行 Steps
4. **依赖解析**：自动识别和解析 Step 之间的依赖关系
5. **持久化**：每个 Step 执行后自动 Checkpoint
6. **恢复机制**：故障后从 Checkpoint 恢复执行

**设计优势**：
- ✅ 自动持久化：无需手动管理 Checkpoint
- ✅ 故障恢复：自动从失败点恢复
- ✅ 依赖管理：自动处理复杂的依赖关系
- ✅ 幂等性：支持安全重试

**适用场景**：
- ✅ 长时间运行的工作流（>1小时）
- ✅ 中间结果昂贵的计算（训练的模型）
- ✅ 需要容错和恢复的业务流程
- ✅ 有状态、有步骤的复杂流程

