# Ray Data 源码阅读指南

## 1. Ray Data 简介

Ray Data 是 Ray 生态系统中的**可扩展数据处理库**，专门为机器学习工作负载设计。正如官方所说："Ray Data 提供了灵活且高性能的 APIs，可用于扩展离线批量推理、数据预处理以及为机器学习训练导入数据。"

**为什么需要 Ray Data？**

在 AI/ML 领域，数据预处理是一个普遍存在的痛点：
- 📊 **数据规模大**：现代 ML 训练数据集动辄上 TB，单机无法处理
- 🔄 **处理模式固定**：ETL、特征工程、批量推理等场景模式相对固定
- ⚡ **性能要求高**：需要充分利用 GPU，避免 GPU 空闲
- 🔗 **与训练割裂**：传统数据处理框架（Spark）与 ML 框架（PyTorch）难以无缝衔接

Ray Data 的出现就是为了提供数据预处理的 **best practice**，避免大家重复造轮子。

### 核心职责

1. **数据加载 (Data Loading)**:
   - 支持多种数据源（S3、HDFS、本地文件系统、数据库等）
   - 支持多种格式（Parquet、CSV、JSON、图片、视频等）
   - 高效的并行读取和分区

2. **数据转换 (Data Transformation)**:
   - 行级转换（`map`）和批量转换（`map_batches`）
   - 支持无状态任务和有状态 Actor 转换
   - 自动批处理和向量化优化

3. **数据聚合和分组 (Aggregation & Grouping)**:
   - GroupBy 操作和聚合函数
   - Sorting 和 Shuffling
   - Join 操作

4. **流式执行 (Streaming Execution)**:
   - 增量式数据处理，避免 OOM
   - 流水线并行，CPU 和 GPU 同时工作
   - 自动背压控制，平衡生产和消费

5. **与 ML 框架集成**:
   - 无缝对接 PyTorch、TensorFlow、HuggingFace
   - 高效的批量推理（Batch Inference）
   - 直接喂数据给 Ray Train 训练

## 2. Ray Data 核心模块概览

Ray Data 源码位于 `ray/python/ray/data` 目录下，采用**分层架构**：

```
ray/python/ray/data/
├── dataset.py                  # 用户主接口：Dataset 类
├── context.py                  # 全局配置：DataContext
├── _internal/
│   ├── plan.py                 # 执行计划：ExecutionPlan
│   ├── logical/                # 逻辑计划层
│   │   ├── interfaces/         # 接口定义
│   │   │   ├── logical_operator.py    # 逻辑算子基类
│   │   │   ├── logical_plan.py        # 逻辑计划
│   │   │   └── physical_plan.py       # 物理计划
│   │   ├── operators/          # 具体逻辑算子
│   │   │   ├── read_operator.py       # 读取算子
│   │   │   ├── map_operator.py        # Map 算子
│   │   │   ├── aggregate_operator.py  # 聚合算子
│   │   │   └── ...
│   │   └── optimizers.py       # 逻辑优化器
│   ├── planner/                # 计划器（逻辑→物理）
│   │   ├── planner.py          # 主计划器
│   │   ├── plan_read_op.py     # 读取算子规划
│   │   ├── plan_udf_map_op.py  # UDF Map 算子规划
│   │   └── ...
│   ├── execution/              # 物理执行层
│   │   ├── interfaces/         # 执行接口
│   │   │   ├── executor.py     # 执行器接口
│   │   │   └── physical_operator.py  # 物理算子基类
│   │   ├── streaming_executor.py     # 流式执行器 ⭐核心
│   │   ├── streaming_executor_state.py  # 执行状态
│   │   ├── resource_manager.py       # 资源管理器
│   │   ├── backpressure_policy/      # 背压策略
│   │   │   ├── backpressure_policy.py
│   │   │   ├── resource_budget_backpressure_policy.py
│   │   │   └── downstream_capacity_backpressure_policy.py
│   │   └── operators/          # 具体物理算子
│   │       ├── input_data_buffer.py  # 输入缓冲
│   │       ├── map_operator.py       # Map 物理算子
│   │       ├── task_pool_map_operator.py     # Task Pool Map
│   │       ├── actor_pool_map_operator.py    # Actor Pool Map
│   │       └── ...
│   ├── datasource/             # 数据源与数据汇
│   │   ├── parquet_datasource.py
│   │   ├── csv_datasource.py
│   │   ├── image_datasource.py
│   │   └── ...
│   ├── block_list.py           # Block 列表管理
│   └── stats.py                # 统计信息
└── ...
```

### 2.1 核心类和接口

#### Dataset (`dataset.py`)
```python
@PublicAPI
class Dataset:
    """分布式数据集的主用户接口
    
    核心属性:
    - _plan: ExecutionPlan - 执行计划
    - _logical_plan: LogicalPlan - 逻辑计划
    - _current_executor: Executor - 当前执行器
    
    核心方法:
    - map() / map_batches(): 数据转换
    - filter(): 数据过滤
    - groupby(): 分组
    - sort() / random_shuffle(): 排序和洗牌
    - write_*(): 写入数据
    - iter_batches() / to_torch(): 数据消费
    """
```

#### ExecutionPlan (`_internal/plan.py`)
```python
class ExecutionPlan:
    """Dataset 的惰性执行计划
    
    维护算子链: List[RefBundle] → List[RefBundle]
    执行前应用逻辑优化（算子融合、下推等）
    
    核心属性:
    - _snapshot_bundle: 缓存的已计算 blocks
    - _snapshot_operator: 已执行到的算子
    
    核心方法:
    - execute(): 执行计划并物化所有数据
    - execute_to_iterator(): 返回流式迭代器
    """
```

#### LogicalOperator (`_internal/logical/interfaces/logical_operator.py`)
```python
class LogicalOperator(Operator):
    """逻辑算子：描述"做什么"
    
    核心子类:
    - Read: 读取数据
    - MapBatches: 批量转换
    - Filter: 过滤
    - Aggregate: 聚合
    - Sort: 排序
    """
```

#### PhysicalOperator (`_internal/execution/interfaces/physical_operator.py`)
```python
class PhysicalOperator(Operator):
    """物理算子：描述"怎么做"
    
    核心接口:
    - add_input(refs): 添加输入数据
    - has_next(): 是否有输出
    - get_next(): 获取下一个输出
    - num_active_tasks(): 当前活跃任务数
    
    核心子类:
    - InputDataBuffer: 输入缓冲
    - TaskPoolMapOperator: Task Pool 执行
    - ActorPoolMapOperator: Actor Pool 执行
    """
```

#### StreamingExecutor (`_internal/execution/streaming_executor.py`)
```python
class StreamingExecutor(Executor, threading.Thread):
    """流式执行器：Ray Data 的核心执行引擎 ⭐
    
    职责:
    1. 设置算子拓扑（Topology）
    2. 调度任务，路由 blocks
    3. 管理资源，应用背压策略
    4. 最大化吞吐量，避免 OOM
    
    核心方法:
    - execute(): 执行 DAG，返回迭代器
    - _scheduling_loop(): 调度主循环（在独立线程运行）
    """
```

## 3. 建议的源码阅读路径

### 阶段一：理解整体架构（2-3天）

1. **从用户接口开始**:
   - 阅读 `dataset.py` 的 `Dataset` 类定义
   - 理解 `map_batches()`、`iter_batches()` 等核心 API
   - 运行简单示例，观察执行流程

2. **理解 Block 概念**:
   - Ray Data 的基本数据单元是 Block（Arrow Table or Pandas DataFrame）
   - 每个 Dataset 被分区为多个 Blocks
   - 并行处理的粒度是 Block

3. **理解两阶段规划**:
   - 阅读 `doc/source/data/key-concepts.rst`
   - 理解 **Logical Plan（逻辑计划）** vs **Physical Plan（物理计划）**
   - 逻辑算子描述"做什么"，物理算子描述"怎么做"

4. **理解执行模型**:
   - 阅读 `doc/source/data/data-internals.rst`
   - 理解**流式执行（Streaming Execution）**的优势
   - 对比传统的批量同步执行（Bulk Synchronous Execution）

### 阶段二：深入逻辑计划层（3-4天）

5. **理解逻辑算子**:
   - 阅读 `_internal/logical/interfaces/logical_operator.py`
   - 查看具体算子实现：`operators/read_operator.py`、`operators/map_operator.py`
   - 理解算子的输入输出类型

6. **理解逻辑计划构建**:
   - 阅读 `_internal/logical/interfaces/logical_plan.py`
   - 追踪 `Dataset.map_batches()` 如何构建逻辑算子链
   - 理解 DAG 的表示

7. **理解逻辑优化**:
   - 阅读 `_internal/logical/optimizers.py`
   - 理解优化规则（Rules）：
     - `OperatorFusionRule`: 算子融合（减少序列化）
     - `ProjectionPushdownRule`: 投影下推（减少数据传输）
   - 查看如何添加自定义优化规则

### 阶段三：深入物理执行层（4-5天）

8. **理解 Planner（计划器）**:
   - 阅读 `_internal/planner/planner.py`
   - 理解逻辑算子如何转换为物理算子
   - 例如：`Read` → `InputDataBuffer` + `TaskPoolMapOperator`

9. **理解物理算子**:
   - 阅读 `_internal/execution/interfaces/physical_operator.py`
   - 深入 `operators/task_pool_map_operator.py`（使用 Ray Tasks）
   - 深入 `operators/actor_pool_map_operator.py`（使用 Ray Actors）
   - 理解 `add_input` / `has_next` / `get_next` 的流式接口

10. **理解流式执行器 ⭐核心**:
    - 阅读 `_internal/execution/streaming_executor.py`
    - 理解执行器的主循环（`_scheduling_loop`）
    - 理解 Topology（算子拓扑）的构建
    - 理解 OpState（算子状态）的管理

11. **理解资源管理**:
    - 阅读 `_internal/execution/resource_manager.py`
    - 理解资源预算（CPU、GPU、内存、对象存储）
    - 理解资源分配和回收策略

12. **理解背压机制 ⭐关键**:
    - 阅读 `_internal/execution/backpressure_policy/`
    - 理解三种背压策略：
      - `ConcurrencyCapBackpressurePolicy`: 并发度上限
      - `ResourceBudgetBackpressurePolicy`: 资源预算限制
      - `DownstreamCapacityBackpressurePolicy`: 下游处理能力限制
    - 理解如何防止 OOM 和数据堆积

### 阶段四：深入数据源和转换（2-3天）

13. **理解 Datasources**:
    - 阅读 `_internal/datasource/parquet_datasource.py`
    - 理解 `Datasource` 接口
    - 了解并行读取和分区逻辑

14. **理解 MapTransform**:
    - 阅读 `_internal/execution/operators/map_transformer.py`
    - 理解三种 MapTransform：
      - `RowMapTransformFn`: 行级转换
      - `BatchMapTransformFn`: 批量转换
      - `BlockMapTransformFn`: Block 级转换
    - 理解 `batch_size`、`batch_format`、`zero_copy_batch` 参数

15. **理解批处理和向量化**:
    - 阅读 `_internal/util.py` 的批处理逻辑
    - 理解如何将多个 Blocks 合并为一个 Batch
    - 理解零拷贝（Zero-Copy）优化

### 阶段五：掌握高级特性（2-3天）

16. **理解 Stateful Transforms**:
    - 阅读 `doc/source/data/transforming-data.rst`
    - 理解 Actor Pool 的创建和复用
    - 理解 Autoscaling Actor Pool

17. **理解 Shuffle 和 Sort**:
    - 阅读 shuffle 和 sort 相关算子
    - 理解分布式 Shuffle 的实现
    - 理解内存管理和 Spill 策略

18. **理解与 ML 框架的集成**:
    - 阅读 `iterator.py` 和 `torch_iterable_dataset.py`
    - 理解如何将 Dataset 转换为 PyTorch DataLoader
    - 理解 Ray Train 如何使用 Ray Data

## 4. Ray Data 核心流程详解

### 4.1 Dataset 创建和逻辑计划构建

```
用户代码：
ds = ray.data.read_parquet("s3://bucket/data")
ds = ds.map_batches(preprocess)
ds = ds.filter(lambda x: x["score"] > 0.5)

流程：
1. read_parquet() 创建 Dataset
   ├── 创建 Read 逻辑算子
   ├── 创建 LogicalPlan
   └── 创建 ExecutionPlan（惰性，未执行）

2. map_batches() 添加转换
   ├── 创建 MapBatches 逻辑算子
   ├── 链接到 Read 算子之后
   └── 更新 LogicalPlan

3. filter() 添加过滤
   ├── 创建 Filter 逻辑算子
   ├── 链接到 MapBatches 算子之后
   └── 更新 LogicalPlan

逻辑计划（DAG）：
Filter(lambda)
+- MapBatches(preprocess)
   +- Read(parquet, s3://bucket/data)
```

### 4.2 执行触发和物理计划生成

```
用户触发执行：
for batch in ds.iter_batches(batch_size=1024):
    # 处理 batch

流程：
1. iter_batches() 触发执行
   └── ExecutionPlan.execute_to_iterator()

2. 逻辑优化
   ├── LogicalOptimizer.optimize(logical_plan)
   ├── 应用优化规则（算子融合、投影下推等）
   └── 生成优化后的逻辑计划

3. 生成物理计划
   ├── Planner.plan(logical_plan)
   ├── 为每个逻辑算子选择物理实现
   │   ├── Read → InputDataBuffer + TaskPoolMapOperator
   │   ├── MapBatches → TaskPoolMapOperator / ActorPoolMapOperator
   │   └── Filter → TaskPoolMapOperator
   └── 生成物理 DAG

4. 物理优化
   ├── PhysicalOptimizer.optimize(physical_plan)
   ├── 应用物理优化规则
   └── 生成最终的物理计划

物理计划（拓扑）：
  InputDataBuffer (读取 Parquet 文件列表)
       ↓
  TaskPoolMapOperator (读取 + 预处理 + 过滤，融合执行)
       ↓
  OutputIterator (返回给用户)
```

### 4.3 流式执行详解 ⭐核心

```
StreamingExecutor 执行流程：

1. 初始化阶段
   ├── StreamingExecutor.execute(physical_dag)
   ├── 构建算子拓扑（Topology）
   │   └── build_streaming_topology(dag)
   ├── 创建 ResourceManager
   ├── 创建 BackpressurePolicies
   └── 启动调度线程

2. 调度主循环（在独立线程运行）
   └── _scheduling_loop():
       while not done:
           # (1) 更新算子状态
           update_operator_states(topology)
           
           # (2) 选择可运行的算子（考虑背压）
           eligible_ops = get_eligible_operators(
               topology, 
               backpressure_policies
           )
           
           # (3) 选择要调度的算子
           op = select_operator_to_run(
               eligible_ops,
               resource_manager
           )
           
           # (4) 为算子分配输入
           if op.has_input_available():
               inputs = op.get_input()
               op.add_input(inputs)  # 启动新任务
           
           # (5) 收集算子输出
           for op in topology:
               if op.has_next():
                   output = op.get_next()
                   downstream_op.queue_input(output)
           
           # (6) 检查资源使用和背压
           for policy in backpressure_policies:
               if not policy.can_add_input(op):
                   # 背压：不为该算子分配新输入
                   mark_op_backpressured(op)

3. 算子执行（以 TaskPoolMapOperator 为例）
   ├── add_input(refs) 被调用
   │   ├── 准备任务参数
   │   ├── 调用 Ray remote task
   │   │   └── @ray.remote def map_task(blocks):
   │   │           return [transform(block) for block in blocks]
   │   └── 记录活跃任务
   │
   ├── 任务异步执行
   │   ├── Worker 从 Object Store 读取输入 blocks
   │   ├── 执行用户的转换函数
   │   └── 将输出 blocks 写入 Object Store
   │
   └── get_next() 被调用
       ├── ray.wait(active_tasks, timeout=0)
       ├── 返回已完成任务的输出 RefBundles
       └── 移动到下游算子的输入队列

4. 输出消费
   ├── OutputIterator.get_next()
   ├── 从最后一个算子的输出队列获取 RefBundles
   ├── 将 RefBundles 转换为用户请求的格式
   └── 返回给用户（yield batch）
```

### 4.4 背压机制详解

```
背压（Backpressure）的目的：
- 防止上游算子生产数据过快，导致内存溢出（OOM）
- 平衡生产者和消费者的速度
- 确保流水线稳定运行

三种背压策略：

1. ConcurrencyCapBackpressurePolicy
   目的：限制并发任务数，避免创建过多 tasks/actors
   
   can_add_input(op):
       if op.num_active_tasks() >= max_concurrency:
           return False  # 背压
       return True

2. ResourceBudgetBackpressurePolicy
   目的：限制资源使用（CPU、GPU、内存、对象存储）
   
   can_add_input(op):
       budget = resource_manager.get_budget(op)
       usage = op.incremental_resource_usage()
       if not usage.satisfies_limit(budget):
           return False  # 背压
       return True

3. DownstreamCapacityBackpressurePolicy
   目的：根据下游处理能力限制上游生产
   
   can_add_input(op):
       downstream_ops = topology.get_downstream_ops(op)
       for downstream_op in downstream_ops:
           # 检查下游输出队列大小
           if downstream_op.outqueue_size() > threshold:
               return False  # 背压
       return True

背压生效流程：
1. 调度循环调用 get_eligible_operators()
2. 对每个算子检查所有背压策略
3. 如果任何策略返回 False，算子被标记为 backpressured
4. 调度器跳过该算子，不分配新输入
5. 算子继续处理现有任务
6. 当条件满足后（资源释放、下游消费），恢复调度
```

### 4.5 Map Batches 执行详解

```
用户代码：
ds = ray.data.range(1000)
ds = ds.map_batches(
    lambda batch: {"result": batch["id"] * 2},
    batch_size=100,
    num_gpus=1,
    concurrency=4
)

执行流程：

1. 逻辑计划阶段
   ├── 创建 MapBatches 逻辑算子
   ├── 记录参数：fn, batch_size, num_gpus, concurrency
   └── 链接到 Range 算子之后

2. 物理计划阶段
   ├── Planner 选择物理实现
   │   ├── 检查 fn 是否是 class → 是，使用 ActorPoolMapOperator
   │   ├── 检查 fn 是否是 function → 否
   │   └── 选择 ActorPoolMapOperator（因为指定了 concurrency）
   │
   ├── 创建 ActorPoolMapOperator
   │   ├── 设置 actor pool size = 4
   │   ├── 设置每个 actor 的资源：num_gpus=1
   │   └── 设置 batch_size = 100
   │
   └── 生成物理 DAG

3. 执行阶段 - Actor Pool 创建
   ├── ActorPoolMapOperator 初始化
   ├── 创建 4 个 Ray Actors
   │   └── @ray.remote(num_gpus=1)
   │       class MapWorker:
   │           def __call__(self, batch):
   │               return {"result": batch["id"] * 2}
   │
   └── 等待所有 Actors 就绪

4. 执行阶段 - Batch 处理
   ├── add_input() 被调用，传入 RefBundles（多个 blocks）
   ├── 将 blocks 合并为 batches（每个 batch_size=100）
   │   └── batch_blocks(blocks, batch_size=100)
   │
   ├── 从 Actor Pool 获取空闲 Actor
   │   └── actor_pool.get_idle_actor()
   │
   ├── 提交任务到 Actor
   │   └── actor.map_batches.remote(batch)
   │
   ├── 记录活跃任务
   │   └── active_tasks.append((actor, task_ref))
   │
   └── 重复直到所有 batches 提交

5. 执行阶段 - 输出收集
   ├── get_next() 被调用
   ├── ray.wait(active_tasks)
   ├── 获取完成的任务输出
   ├── 释放 Actor 回 Pool
   └── 返回输出 RefBundles

6. Actor 复用
   ├── Actor 执行完一个 batch 后不销毁
   ├── 返回 Actor Pool 等待下一个 batch
   └── 避免重复创建 Actor 的开销（特别是加载模型）
```

### 4.6 读取大数据集的流式执行

```
场景：读取 100GB Parquet 数据，节点内存只有 32GB

传统批量执行（会 OOM）：
1. 读取所有 Parquet 文件 → 100GB 数据在内存
2. 物化所有数据
3. 然后开始处理 → OOM!

Ray Data 流式执行（不会 OOM）：

1. 读取阶段
   ├── Read 算子生成文件列表（1000 个 Parquet 文件）
   ├── InputDataBuffer 持有文件列表（元数据）
   ├── 不立即读取所有文件
   └── 按需启动读取任务

2. 流式调度
   ├── 调度器根据内存预算决定并发读取数量
   │   └── 假设内存预算 = 10GB，每个文件 100MB
   │       → 最多并发读取 100 个文件
   │
   ├── 启动 100 个读取任务
   │   └── read_parquet_task.remote(file_paths[0:100])
   │
   ├── 读取完成后，立即开始处理
   │   └── map_batches_task.remote(blocks)
   │
   ├── 处理完成后，输出被消费（iter_batches）
   │   └── 用户代码处理 batch，然后 batch 被释放
   │
   └── 释放内存后，启动下一批读取任务
       └── read_parquet_task.remote(file_paths[100:200])

3. 流水线并行
   时间轴：
   t1: [读取 batch 1] 
   t2: [读取 batch 2] [处理 batch 1]
   t3: [读取 batch 3] [处理 batch 2] [消费 batch 1]
   t4: [读取 batch 4] [处理 batch 3] [消费 batch 2]
   ...
   
   → 读取、处理、消费同时进行
   → 最大化 CPU/GPU 利用率
   → 内存占用稳定（只保留流水线中的数据）

4. 背压控制
   场景：处理速度慢于读取速度
   
   ├── 下游处理队列堆积
   ├── DownstreamCapacityBackpressurePolicy 检测到
   ├── 暂停新的读取任务
   ├── 等待下游消费
   └── 恢复读取

5. 内存占用
   ├── 不会超过内存预算（如 10GB）
   ├── 动态调整并发度
   └── 避免 OOM，支持处理超大数据集
```

## 5. 关键设计亮点

### 5.1 两阶段规划：逻辑 vs 物理

**为什么需要两阶段规划？**

传统系统（如 Spark）也采用两阶段规划，Ray Data 延续了这个最佳实践：

1. **逻辑计划**（Logical Plan）：
   - 描述"做什么"（What）
   - 与执行无关，便于优化
   - 用户友好，易于调试

2. **物理计划**（Physical Plan）：
   - 描述"怎么做"（How）
   - 考虑资源、并行度等执行细节
   - 针对实际集群优化

**优势**：
- ✅ **关注点分离**：逻辑和执行解耦
- ✅ **优化空间大**：在逻辑层和物理层分别优化
- ✅ **可扩展性强**：添加新算子只需实现两个接口

**示例**：算子融合优化

```python
# 用户代码
ds = ray.data.read_parquet("data.parquet")
ds = ds.map(lambda x: x * 2)
ds = ds.filter(lambda x: x > 10)

# 逻辑计划（未优化）
Filter(lambda x: x > 10)
+- Map(lambda x: x * 2)
   +- Read(data.parquet)

# 经过 OperatorFusionRule 优化
Map(fused: read + map + filter)  # 三个算子融合为一个
+- InputData(data.parquet)

# 物理计划
TaskPoolMapOperator(
    fn = lambda block: 
        filter(map(read(block), lambda x: x * 2), lambda x: x > 10)
)

# 优势：
# - 减少 3 次序列化/反序列化开销
# - 减少 2 次中间结果存储
# - 任务数减少 2/3
```

### 5.2 流式执行模型 ⭐最重要

**传统批量执行 vs Ray Data 流式执行**

```
批量执行（Bulk Synchronous Execution）：
  [读取全部] → [等待] → [处理全部] → [等待] → [写入全部]
  
  问题：
  - 每个阶段必须完全完成才能进入下一阶段
  - 内存占用高（需要物化所有中间数据）
  - 资源利用率低（GPU 在读取阶段空闲）
  - 无法处理超过内存的数据集

流式执行（Streaming Execution）：
  [读取 batch1] →
  [读取 batch2] → [处理 batch1] →
  [读取 batch3] → [处理 batch2] → [写入 batch1] →
  ...
  
  优势：
  - ✅ 流水线并行，所有阶段同时工作
  - ✅ 内存占用低（只需流水线深度的内存）
  - ✅ 资源利用率高（CPU 和 GPU 同时工作）
  - ✅ 可以处理任意大小的数据集
```

**实现机制**：

1. **算子接口支持流式**：
   ```python
   class PhysicalOperator:
       def add_input(self, refs):
           # 可以随时添加输入（不需要等所有输入就绪）
           pass
       
       def get_next(self):
           # 可以随时获取输出（不需要等所有输出生成）
           pass
   ```

2. **调度器支持流式**：
   ```python
   # StreamingExecutor 的调度循环
   while not done:
       # 同时处理多个算子
       for op in eligible_ops:
           if op.has_input():
               op.add_input(...)  # 启动新任务
           if op.has_output():
               output = op.get_next()  # 收集输出
               downstream.queue_input(output)  # 立即传递给下游
   ```

3. **背压机制保证稳定**：
   - 上游生产过快 → 背压 → 暂停生产
   - 下游消费过慢 → 背压 → 等待消费
   - 内存接近上限 → 背压 → 释放内存

### 5.3 灵活的执行策略：Tasks vs Actors

Ray Data 支持两种执行方式：

| 特性 | Tasks（TaskPoolMapOperator） | Actors（ActorPoolMapOperator） |
|------|------------------------------|--------------------------------|
| **适用场景** | 无状态转换 | 有状态转换（如模型推理） |
| **启动开销** | 低（每次启动新进程） | 高（首次启动，之后复用） |
| **内存开销** | 低（任务完成即释放） | 高（Actor 常驻内存） |
| **性能** | 适合轻量级转换 | 适合重量级转换 |
| **典型例子** | 数据清洗、特征提取 | 深度学习推理、数据库连接 |

**Tasks 执行流程**：
```python
@ray.remote
def map_task(blocks):
    # 每次创建新进程
    return [transform(block) for block in blocks]

# 优点：轻量级，资源自动释放
# 缺点：每次都要重新初始化
```

**Actors 执行流程**：
```python
@ray.remote
class MapActor:
    def __init__(self):
        self.model = load_model()  # 只加载一次！
    
    def __call__(self, batch):
        return self.model.predict(batch)

# 优点：状态复用，避免重复初始化
# 缺点：需要手动管理 Actor 生命周期
```

**Ray Data 的智能选择**：
```python
# 使用 function → Tasks
ds.map_batches(lambda x: x * 2)  # TaskPoolMapOperator

# 使用 class + concurrency → Actors
ds.map_batches(
    ModelInference,
    concurrency=4  # 4 个 Actors
)  # ActorPoolMapOperator

# 使用 class + autoscaling → Autoscaling Actor Pool
ds.map_batches(
    ModelInference,
    concurrency=(2, 10)  # 2-10 个 Actors 自动伸缩
)  # ActorPoolMapOperator with autoscaling
```

### 5.4 智能的批处理（Batching）

批处理是向量化加速的关键，Ray Data 提供灵活的批处理策略：

**批处理的挑战**：
- Block 大小不均匀（100 行、1000 行、10000 行）
- 用户指定的 `batch_size` 可能不整除 Block 大小
- 需要跨 Block 合并以满足 `batch_size`

**Ray Data 的批处理策略**：

```python
# 场景1：不指定 batch_size
ds.map_batches(fn)
# → 每个 Block 作为一个 Batch（可能大小不一）
# → 最小化序列化开销

# 场景2：指定 batch_size
ds.map_batches(fn, batch_size=1024)
# → Ray Data 智能合并 Blocks
# → 尽量保证每个 Batch 接近 1024 行

# 实现逻辑
def batch_blocks(blocks, batch_size):
    buffer = []
    for block in blocks:
        buffer.append(block)
        if sum_rows(buffer) >= batch_size:
            # 合并 buffer 中的 blocks
            batch = concat_blocks(buffer)
            # 切分为 batch_size 大小的 batches
            for sub_batch in split_batch(batch, batch_size):
                yield sub_batch
            buffer = []
    # 处理剩余的 buffer
    if buffer:
        yield concat_blocks(buffer)
```

**零拷贝优化（Zero-Copy）**：
```python
ds.map_batches(fn, zero_copy_batch=True)

# 优势：
# - 直接从 Object Store 获取只读视图
# - 避免拷贝数据到新的 NumPy 数组
# - 减少内存占用和 CPU 开销

# 限制：
# - Batch 是只读的，不能修改
# - 如果 fn 需要修改数据，会报错
```

### 5.5 背压策略的多层防护

Ray Data 的背压机制是防止 OOM 的关键，采用多层防护：

```
第一层：并发度上限（ConcurrencyCapBackpressurePolicy）
  └─ 限制单个算子的并发任务数
     └─ 防止创建过多 tasks/actors 导致调度器压力

第二层：资源预算（ResourceBudgetBackpressurePolicy）
  └─ 限制 CPU、GPU、内存、对象存储的使用
     └─ 防止资源耗尽导致系统不稳定

第三层：下游容量（DownstreamCapacityBackpressurePolicy）
  └─ 根据下游处理速度限制上游生产
     └─ 防止数据堆积导致内存溢出

策略协同：
- 所有策略同时检查
- 任何一个策略触发 → 算子被背压
- 当所有策略都允许 → 算子恢复运行
```

**示例：GPU 推理场景**

```python
# 场景：数据读取快（CPU），推理慢（GPU）
ds = ray.data.read_images("s3://bucket/images")  # 快
ds = ds.map_batches(
    ModelInference,
    batch_size=32,
    num_gpus=1,
    concurrency=4
)  # 慢

# 不加背压的问题：
# - 读取速度 >> 推理速度
# - 读取的图片堆积在内存中
# - 内存溢出 OOM！

# Ray Data 的背压机制：
# 1. DownstreamCapacityBackpressurePolicy 检测到
#    推理算子的输出队列堆积
# 2. 暂停新的读取任务
# 3. 等待推理算子消费数据
# 4. 队列下降后恢复读取
# 
# 结果：内存占用稳定，不会 OOM
```

### 5.6 优化器的可扩展性

Ray Data 的优化器采用**规则引擎（Rule Engine）**模式：

```python
class Rule(ABC):
    """优化规则接口"""
    
    def apply(self, plan):
        """对计划应用优化，返回优化后的计划"""
        pass

# 内置规则
DEFAULT_LOGICAL_RULES = [
    OperatorFusionRule(),       # 算子融合
    ProjectionPushdownRule(),   # 投影下推
    FilterPushdownRule(),       # 过滤下推
]

DEFAULT_PHYSICAL_RULES = [
    ReorderRandomShuffleRule(), # 重排序优化
    # ... 更多物理优化规则
]

# 用户可以添加自定义规则
class MyCustomRule(Rule):
    def apply(self, plan):
        # 自定义优化逻辑
        return optimized_plan

logical_ruleset = get_logical_ruleset()
logical_ruleset.add(MyCustomRule)
```

**典型优化规则**：

1. **OperatorFusionRule**（算子融合）：
   ```
   Map → Map → Filter
   ↓
   FusedMap (一次性执行三个操作)
   
   优势：减少序列化、减少任务数
   ```

2. **ProjectionPushdownRule**（投影下推）：
   ```
   读取 Parquet → 选择列 ["col1", "col2"]
   ↓
   读取 Parquet (只读 ["col1", "col2"])
   
   优势：减少 I/O，减少内存占用
   ```

3. **FilterPushdownRule**（过滤下推）：
   ```
   读取 → 过滤 (col1 > 10)
   ↓
   读取 (with filter: col1 > 10)
   
   优势：数据源级别过滤，减少数据传输
   ```

## 6. Ray Data 与 Ray Core 的交互

Ray Data 是建立在 Ray Core 之上的，充分利用了 Ray 的分布式能力：

```
┌──────────────────────────────────────────────────────────┐
│                    Ray Data (Python)                     │
│  ┌────────────────────────────────────────────────────┐ │
│  │  Dataset API (用户接口)                             │ │
│  └────────────────────────────────────────────────────┘ │
│  ┌────────────────────────────────────────────────────┐ │
│  │  Logical Plan (逻辑计划)                            │ │
│  │  - Logical Operators                               │ │
│  │  - Logical Optimizer                               │ │
│  └────────────────────────────────────────────────────┘ │
│  ┌────────────────────────────────────────────────────┐ │
│  │  Planner (计划器)                                   │ │
│  │  - 逻辑 → 物理转换                                  │ │
│  └────────────────────────────────────────────────────┘ │
│  ┌────────────────────────────────────────────────────┐ │
│  │  Physical Plan (物理计划)                           │ │
│  │  - Physical Operators                              │ │
│  │  - Streaming Executor                              │ │
│  └────────────────────────────────────────────────────┘ │
└──────────────────────────────────────────────────────────┘
                        ↓ 调用
┌──────────────────────────────────────────────────────────┐
│                    Ray Core (C++ / Python)               │
│  ┌──────────────────┐  ┌──────────────────┐            │
│  │  ray.remote      │  │  ObjectRef       │            │
│  │  (Task / Actor)  │  │  (对象引用)       │            │
│  └──────────────────┘  └──────────────────┘            │
│  ┌──────────────────────────────────────────────────┐  │
│  │  CoreWorker (任务执行)                            │  │
│  └──────────────────────────────────────────────────┘  │
│  ┌──────────────────────────────────────────────────┐  │
│  │  ObjectManager (对象传输)                         │  │
│  └──────────────────────────────────────────────────┘  │
│  ┌──────────────────────────────────────────────────┐  │
│  │  Raylet (任务调度、资源管理)                      │  │
│  └──────────────────────────────────────────────────┘  │
└──────────────────────────────────────────────────────────┘
```

### 交互方式

1. **提交 Ray Tasks**:
   ```python
   # Ray Data 内部代码
   @ray.remote
   def map_task(blocks, fn):
       return [fn(block) for block in blocks]
   
   # 提交任务
   task_ref = map_task.remote(blocks, user_fn)
   ```

2. **创建 Ray Actors**:
   ```python
   # Ray Data 内部代码
   @ray.remote
   class MapActor:
       def __init__(self, fn):
           self.fn = fn
       
       def map_batches(self, batch):
           return self.fn(batch)
   
   # 创建 Actor Pool
   actors = [MapActor.remote(user_fn) for _ in range(concurrency)]
   ```

3. **管理 ObjectRefs**:
   ```python
   # RefBundle: Ray Data 的数据单元
   @dataclass
   class RefBundle:
       blocks: List[ObjectRef[Block]]  # Ray ObjectRefs
       metadata: BlockMetadata         # 元数据
   
   # 传递数据不需要拷贝（只传递引用）
   downstream_op.add_input(ref_bundle)
   ```

4. **使用 Object Store**:
   - 所有 Blocks 存储在 Ray Object Store（Plasma）
   - 零拷贝跨进程共享
   - 自动的分布式对象传输

## 7. 性能优化技巧

### 7.1 选择合适的 batch_size

```python
# ❌ 不好：batch_size 太小
ds.map_batches(fn, batch_size=10)
# 问题：
# - 函数调用开销占比高
# - 无法充分利用向量化
# - 任务数过多，调度开销大

# ❌ 不好：batch_size 太大
ds.map_batches(fn, batch_size=100000)
# 问题：
# - 单个 batch 可能超过内存
# - 无法充分并行
# - GPU 显存可能不够

# ✅ 好：合适的 batch_size
ds.map_batches(fn, batch_size=1024)  # CPU 任务
ds.map_batches(fn, batch_size=32, num_gpus=1)  # GPU 推理

# 经验法则：
# - CPU 密集型：1024 - 4096
# - GPU 推理：16 - 128（取决于模型大小和显存）
# - I/O 密集型：较大（减少任务数）
```

### 7.2 使用 zero_copy_batch

```python
# ❌ 不好：默认会拷贝数据
ds.map_batches(read_only_fn)

# ✅ 好：启用零拷贝
ds.map_batches(
    read_only_fn,
    zero_copy_batch=True  # 只读，零拷贝
)

# 适用场景：
# - 函数不修改输入数据
# - 可以减少 50%+ 内存占用
# - 提高性能（避免拷贝开销）

# 不适用：
# - 函数需要修改输入数据
# - 会报错："buffer source array is read-only"
```

### 7.3 使用 Actor Pool 避免重复初始化

```python
# ❌ 不好：每次都加载模型
def predict(batch):
    model = load_model()  # 每个 batch 都加载一次！
    return model.predict(batch)

ds.map_batches(predict)

# ✅ 好：使用 Actor Pool 复用模型
class ModelInference:
    def __init__(self):
        self.model = load_model()  # 只加载一次
    
    def __call__(self, batch):
        return self.model.predict(batch)

ds.map_batches(
    ModelInference,
    concurrency=4,  # 4 个 Actor
    num_gpus=1      # 每个 Actor 1 个 GPU
)

# 性能提升：
# - 避免重复加载模型（可能节省数秒到数十秒）
# - 特别适合深度学习推理
```

### 7.4 调整并发度

```python
# ❌ 不好：并发度过低
ds.map_batches(fn, concurrency=1)
# 问题：无法充分利用集群资源

# ❌ 不好：并发度过高
ds.map_batches(fn, concurrency=1000)
# 问题：
# - 创建过多 Actors 导致内存不足
# - 调度开销大

# ✅ 好：合适的并发度
import ray
num_cpus = ray.cluster_resources()["CPU"]
ds.map_batches(fn, concurrency=int(num_cpus))

# 或者使用自动伸缩
ds.map_batches(
    fn,
    concurrency=(4, 16)  # 4-16 个 Actors 自动伸缩
)

# 经验法则：
# - CPU 任务：concurrency = num_cpus
# - GPU 任务：concurrency = num_gpus
# - 有状态任务：根据内存限制决定
```

### 7.5 启用算子融合

```python
# Ray Data 自动融合相邻的 map 算子
ds = ray.data.read_parquet("data")
ds = ds.map(preprocess1)
ds = ds.map(preprocess2)
ds = ds.filter(lambda x: x["score"] > 0.5)

# 实际执行：三个操作融合为一个任务
# → 减少序列化次数：3 → 1
# → 减少任务数：3 → 1
# → 提升性能：2-3x

# 如果需要禁用融合（调试）：
ray.data.DataContext.get_current().set_config(
    "operator_fusion_enabled", False
)
```

### 7.6 调整 Block 大小

```python
# 读取时指定目标 Block 大小
ds = ray.data.read_parquet(
    "s3://bucket/data",
    override_num_blocks=200  # 生成 200 个 Blocks
)

# 或者通过 repartition 调整
ds = ds.repartition(100)  # 重新分区为 100 个 Blocks

# Block 大小的影响：
# - 太小：任务数多，调度开销大
# - 太大：内存占用高，并行度低
# 
# 经验法则：
# - 目标 Block 大小：64MB - 256MB
# - Block 数量：2-4x CPU 核心数
```

### 7.7 使用本地 Shuffle（避免分布式 Shuffle）

```python
# ❌ 慢：分布式 shuffle（需要跨节点传输）
ds = ds.random_shuffle()  # 全局 shuffle

# ✅ 快：本地 shuffle（只在 Block 内 shuffle）
ds = ds.map_batches(
    lambda batch: batch.sample(frac=1.0)  # Pandas shuffle
)

# 或者使用 local shuffle
ds = ds.randomize_block_order()  # 只打乱 Block 顺序
```

### 7.8 Pipeline 优化

```python
# ❌ 不好：数据加载是瓶颈
ds = ray.data.read_parquet("s3://bucket/large_data")
ds = ds.map_batches(expensive_preprocessing)
# 问题：读取慢，GPU 等待数据

# ✅ 好：Pipeline 并行
# Ray Data 自动流水线执行
# 读取、预处理、训练同时进行

# 进一步优化：增加读取并行度
ctx = ray.data.DataContext.get_current()
ctx.read_op_min_num_blocks = 400  # 更多并发读取任务
```

## 8. 调试技巧

### 8.1 查看执行计划

```python
import ray

ds = ray.data.range(1000)
ds = ds.map(lambda x: x * 2)
ds = ds.filter(lambda x: x > 500)

# 查看逻辑计划
print(ds)
# 输出：
# Filter(<lambda>)
# +- Map(<lambda>)
#    +- Dataset(schema={id: int64})

# 查看物理计划（执行后）
for batch in ds.iter_batches(batch_size=100):
    break  # 触发执行

# 查看执行统计
print(ds.stats())
```

### 8.2 启用详细日志

```python
import ray
import logging

# 启用 Ray Data 的 DEBUG 日志
logging.getLogger("ray.data").setLevel(logging.DEBUG)

# 或者设置环境变量
# export RAY_DATA_LOG_LEVEL=debug

# 启动 Ray
ray.init(logging_level=logging.DEBUG)
```

### 8.3 使用 Progress Bar

```python
# Ray Data 自动显示进度条
ds = ray.data.read_parquet("large_data")

for batch in ds.iter_batches():
    process(batch)

# 输出类似：
# Running: 100%|██████████| 1000/1000 [00:30<00:00, 33.33 row/s]
# Map: 100%|██████████| 1000/1000 [00:45<00:00, 22.22 row/s]
```

### 8.4 查看资源使用

```python
import ray

# 查看集群资源
print(ray.cluster_resources())
# {'CPU': 64.0, 'GPU': 8.0, 'memory': 256000000000, 'object_store_memory': 107374182400}

# 查看可用资源
print(ray.available_resources())
# {'CPU': 32.0, 'GPU': 4.0, ...}

# 监控对象存储使用
print(ray.object_store_memory_stats())
```

### 8.5 Profiling

```python
# 使用 Ray Dashboard 查看性能
# 访问 http://localhost:8265

# 查看任务时间线
# Dashboard → Tasks → Timeline

# 查看对象依赖图
# Dashboard → Objects

# 或者使用 stats API
ds = ray.data.range(1000).map(expensive_fn)
ds.fully_executed()

print(ds.stats())
# 输出：
# - 执行时间
# - 每个算子的耗时
# - 数据传输量
# - CPU/GPU 使用率
```

### 8.6 常见错误排查

```python
# 错误1：OOM (Out of Memory)
# 原因：数据集太大，batch_size 太大，或内存预算不足
# 解决：
ctx = ray.data.DataContext.get_current()
ctx.target_max_block_size = 64 * 1024 * 1024  # 64MB
ctx.execution_options.resource_limits.object_store_memory = 10e9  # 10GB

# 错误2："buffer source array is read-only"
# 原因：使用了 zero_copy_batch=True 但函数修改了数据
# 解决：
ds.map_batches(fn, zero_copy_batch=False)

# 错误3：任务调度慢
# 原因：Block 数量过多或过少
# 解决：
ds = ds.repartition(num_cpus * 4)

# 错误4：GPU 利用率低
# 原因：batch_size 太小，GPU 等待数据
# 解决：
ds.map_batches(
    ModelInference,
    batch_size=128,  # 增加 batch_size
    num_gpus=1,
    concurrency=num_gpus  # 每个 GPU 一个 Actor
)
```

## 9. 常见问题

### Q1: Ray Data vs Spark，应该选哪个？

**Ray Data 的优势**：
- ✅ 更好的 ML 集成（PyTorch、TensorFlow、HuggingFace）
- ✅ 流式执行，GPU 利用率更高
- ✅ 更灵活的 API，支持任意 Python UDF
- ✅ 与 Ray 生态无缝集成（Train、Tune、Serve）

**Spark 的优势**：
- ✅ 更成熟的生态，更多的数据源支持
- ✅ SQL 查询支持
- ✅ 更大的社区和商业支持
- ✅ 更好的 OLAP 性能

**选择建议**：
- ML/AI 场景（训练、推理）→ Ray Data
- 传统 ETL、OLAP → Spark
- 需要 SQL → Spark
- 需要流式执行 + GPU → Ray Data

### Q2: Ray Data 能处理多大的数据集？

**理论上没有限制**，因为流式执行不需要将所有数据加载到内存。

**实践经验**：
- ✅ 单机：处理过 1TB+ 数据
- ✅ 集群：处理过 100TB+ 数据
- ✅ 关键：合理配置内存预算和 Block 大小

**示例**：
```python
# 处理 10TB 数据，集群只有 100GB 内存
ctx = ray.data.DataContext.get_current()
ctx.execution_options.resource_limits.object_store_memory = 50e9  # 50GB
ctx.target_max_block_size = 256 * 1024 * 1024  # 256MB blocks

ds = ray.data.read_parquet("s3://bucket/10TB_data")
ds = ds.map_batches(preprocess, batch_size=1024)

# 流式执行，内存占用稳定在 50GB
for batch in ds.iter_batches():
    process(batch)
```

### Q3: 如何加速数据读取？

```python
# 1. 增加读取并行度
ctx = ray.data.DataContext.get_current()
ctx.read_op_min_num_blocks = 400

# 2. 使用 Parquet（列式存储，支持谓词下推）
ds = ray.data.read_parquet(
    "s3://bucket/data",
    columns=["col1", "col2"],  # 只读需要的列
    filter=pc.field("col1") > 10  # 谓词下推
)

# 3. 使用缓存（多次使用同一数据集）
ds = ray.data.read_parquet("data")
ds = ds.materialize()  # 缓存到内存/对象存储

# 4. 使用更快的存储（S3 → Local SSD）
```

### Q4: 如何处理数据倾斜？

```python
# 问题：某些 Block 特别大，导致某些任务很慢

# 解决方案1：Repartition
ds = ds.repartition(num_blocks=500, shuffle=True)

# 解决方案2：自适应 batch_size
# Ray Data 自动处理，不同 Block 可能产生不同大小的 Batch

# 解决方案3：手动 rebalance
ds = ds.map_batches(lambda x: x).repartition(100)
```

### Q5: 如何与 Ray Train 集成？

```python
import ray
from ray import train
from ray.train import ScalingConfig
from ray.train.torch import TorchTrainer

# 创建 Ray Dataset
train_ds = ray.data.read_parquet("train.parquet")
val_ds = ray.data.read_parquet("val.parquet")

# 定义训练函数
def train_func(config):
    # 在每个 worker 上获取数据
    train_ds = train.get_dataset_shard("train")
    
    for epoch in range(config["epochs"]):
        for batch in train_ds.iter_batches(batch_size=32):
            # 训练逻辑
            pass

# 创建 Trainer
trainer = TorchTrainer(
    train_func,
    train_loop_config={"epochs": 10},
    scaling_config=ScalingConfig(num_workers=4, use_gpu=True),
    datasets={"train": train_ds, "val": val_ds}
)

# 开始训练
result = trainer.fit()
```

## 10. 源码阅读检查清单

### ✅ 核心概念
- [ ] 理解 Block 和 RefBundle
- [ ] 理解 Dataset 的惰性执行
- [ ] 理解逻辑计划 vs 物理计划
- [ ] 理解流式执行 vs 批量执行
- [ ] 理解 Tasks vs Actors

### ✅ 逻辑计划层
- [ ] LogicalOperator 接口和子类
- [ ] LogicalPlan 的构建
- [ ] 逻辑优化器和规则
- [ ] OperatorFusionRule 的实现
- [ ] ProjectionPushdownRule 的实现

### ✅ 物理执行层
- [ ] PhysicalOperator 接口
- [ ] TaskPoolMapOperator 实现
- [ ] ActorPoolMapOperator 实现
- [ ] StreamingExecutor 的调度循环
- [ ] Topology 的构建

### ✅ 背压机制
- [ ] BackpressurePolicy 接口
- [ ] ConcurrencyCapBackpressurePolicy
- [ ] ResourceBudgetBackpressurePolicy
- [ ] DownstreamCapacityBackpressurePolicy
- [ ] 背压触发和恢复流程

### ✅ 资源管理
- [ ] ResourceManager 的资源预算
- [ ] 资源分配和回收
- [ ] OpResourceAllocator 的实现

### ✅ 数据转换
- [ ] MapTransformFn 接口
- [ ] RowMapTransformFn / BatchMapTransformFn
- [ ] batch_blocks 的批处理逻辑
- [ ] 零拷贝优化

### ✅ 数据源
- [ ] Datasource 接口
- [ ] ParquetDatasource 实现
- [ ] 并行读取和分区

### ✅ 与 Ray Core 交互
- [ ] 如何提交 Ray Tasks
- [ ] 如何创建 Ray Actors
- [ ] 如何管理 ObjectRefs
- [ ] 如何使用 Object Store

## 11. 总结

Ray Data 是 Ray 生态系统中至关重要的组件，它为 AI/ML 工作负载提供了：

1. **统一的数据处理接口**：从数据加载到预处理再到推理，一站式解决
2. **流式执行引擎**：支持超大规模数据集，充分利用 CPU/GPU 资源
3. **灵活的优化策略**：自动算子融合、投影下推、智能批处理
4. **强大的背压机制**：多层防护，避免 OOM
5. **与 Ray 生态无缝集成**：Train、Tune、Serve 都依赖 Ray Data

**核心设计精髓**：

- 🎯 **两阶段规划**：逻辑和物理分离，优化空间大
- ⚡ **流式执行**：增量处理，内存可控，吞吐量高
- 🔀 **灵活执行**：Tasks 和 Actors 自由切换
- 🛡️ **背压机制**：多层防护，稳定可靠
- 🔧 **可扩展性**：规则引擎，易于添加优化

**学习建议**：

1. **阶段一（1-2周）**：掌握 Dataset API，理解基本概念
2. **阶段二（2-3周）**：深入逻辑计划和物理计划
3. **阶段三（3-4周）**：精通流式执行器和背压机制
4. **阶段四（1-2周）**：掌握性能优化技巧

**推荐阅读顺序**：
1. 本指南 → 理解整体架构
2. `dataset.py` → 理解用户接口
3. `streaming_executor.py` → 理解执行引擎 ⭐核心
4. `backpressure_policy/` → 理解背压机制
5. 运行示例 → 实践验证

---

**相关文档**：
- [Ray Core 源码阅读指南](./Ray生态系统_源码阅读总览.md)
- [GCS 源码阅读指南](./GCS_源码阅读指南.md)
- [Raylet 源码阅读指南](./Raylet_源码阅读指南.md)
- [CoreWorker 源码阅读指南](./CoreWorker_源码阅读指南.md)

Ray Data 是避免重复造轮子的 best practice，深入理解它的实现，将帮助您：
- 📊 构建高效的数据处理 pipeline
- 🚀 优化 ML 训练和推理性能
- 🏗️ 设计类似的流式计算框架
- 💡 为 Ray Data 贡献代码

Happy coding! 🎉

