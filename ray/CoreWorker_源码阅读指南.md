# Core Worker 源码阅读指南

本文档提供 Ray Core Worker 的全面源码阅读指南，Core Worker 是 Ray 中最核心的组件之一，封装了分布式系统的复杂性，为上层应用提供简单统一的编程模型。

---

## 目录

1. [Core Worker 概述](#1-core-worker-概述)
2. [核心架构](#2-核心架构)
3. [源码阅读路径](#3-源码阅读路径)
4. [核心文件详解](#4-核心文件详解)
5. [核心流程](#5-核心流程)
6. [与其他组件交互](#6-与其他组件交互)
7. [关键概念](#7-关键概念)
8. [调试技巧](#8-调试技巧)
9. [常见问题](#9-常见问题)
10. [学到的分布式系统设计](#10-学到的分布式系统设计)
11. [源码阅读检查清单](#11-源码阅读检查清单)

---

## 1. Core Worker 概述

### 1.1 Core Worker 的定位

**Core Worker** 是 Ray 分布式系统中最核心的组件，运行在每个 Worker 进程中：

```
Ray 集群架构：

┌─────────────────────────────────────────────────────────────────┐
│                        GCS (Global Control Store)                │
│                     元数据管理、资源调度、Actor 管理              │
└─────────────────────────────────────────────────────────────────┘
                              │
                              │ gRPC
                              │
        ┌─────────────────────┴─────────────────────┐
        │                     │                     │
        v                     v                     v
┌──────────────┐      ┌──────────────┐      ┌──────────────┐
│   Raylet 1   │      │   Raylet 2   │      │   Raylet 3   │
│ 任务调度     │      │ 任务调度     │      │ 任务调度     │
│ 对象管理     │      │ 对象管理     │      │ 对象管理     │
└──────┬───────┘      └──────┬───────┘      └──────┬───────┘
       │                     │                     │
       │                     │                     │
   ┌───┴───┐             ┌───┴───┐             ┌───┴───┐
   │       │             │       │             │       │
   v       v             v       v             v       v
┌────┐  ┌────┐       ┌────┐  ┌────┐       ┌────┐  ┌────┐
│CW1 │  │CW2 │       │CW3 │  │CW4 │       │CW5 │  │CW6 │
└────┘  └────┘       └────┘  └────┘       └────┘  └────┘
Core Workers (执行实际任务，管理对象，与其他组件通信)
```

### 1.2 Core Worker 的职责

| 职责类别 | 具体功能 | 核心模块 |
|---------|---------|---------|
| **任务执行** | 接收和执行远程任务/方法 | TaskExecutionInterface |
| **对象管理** | 对象创建、存取、引用计数 | CoreWorkerMemoryStore, ReferenceCounter |
| **Actor 管理** | Actor 创建、调用、状态维护 | ActorManager, ActorCreator |
| **任务提交** | 提交普通任务和 Actor 任务 | TaskManager, NormalTaskSubmitter |
| **依赖追踪** | 管理对象依赖和任务依赖 | ReferenceCounter, TaskManager |
| **通信协调** | 与 GCS、Raylet、其他 Worker 通信 | RPC clients, gRPC Server |

### 1.3 Core Worker 的类型

```cpp
enum class WorkerType {
  DRIVER,        // 主程序（ray.init() 的进程）
  WORKER,        // 普通 Worker（执行任务）
  SPILL_WORKER,  // 对象溢出 Worker
  RESTORE_WORKER // 对象恢复 Worker
};
```

---

## 2. 核心架构

### 2.1 Core Worker 整体架构

```
┌─────────────────────────────────────────────────────────────────┐
│                        CoreWorker                                │
│                                                                  │
│  ┌────────────────────────────────────────────────────────────┐ │
│  │              任务提交层 (Task Submission)                   │ │
│  │  ┌──────────────────┐  ┌──────────────────┐              │ │
│  │  │TaskManager       │  │NormalTaskSubmitter│              │ │
│  │  │- 任务调度        │  │ActorTaskSubmitter │              │ │
│  │  │- 状态追踪        │  │- 任务提交         │              │ │
│  │  │- 重试机制        │  │- RPC 管理         │              │ │
│  │  └──────────────────┘  └──────────────────┘              │ │
│  └────────────────────────────────────────────────────────────┘ │
│                                                                  │
│  ┌────────────────────────────────────────────────────────────┐ │
│  │              对象管理层 (Object Management)                 │ │
│  │  ┌────────────────────┐  ┌──────────────────┐            │ │
│  │  │ReferenceCounter    │  │CoreWorkerMemoryStore│          │ │
│  │  │- 引用计数          │  │- 内存对象缓存   │            │ │
│  │  │- GC 管理           │  │- 快速访问       │            │ │
│  │  │- Owner 追踪        │  │- 本地存储       │            │ │
│  │  └────────────────────┘  └──────────────────┘            │ │
│  │  ┌────────────────────┐                                   │ │
│  │  │PlasmaStoreProvider │                                   │ │
│  │  │- Plasma 交互       │                                   │ │
│  │  │- 大对象管理        │                                   │ │
│  │  └────────────────────┘                                   │ │
│  └────────────────────────────────────────────────────────────┘ │
│                                                                  │
│  ┌────────────────────────────────────────────────────────────┐ │
│  │              Actor 管理层 (Actor Management)                │ │
│  │  ┌─────────────────┐  ┌──────────────────┐               │ │
│  │  │ActorManager     │  │ActorCreator      │               │ │
│  │  │- Actor 状态     │  │- Actor 创建      │               │ │
│  │  │- 调用管理       │  │- 放置调度        │               │ │
│  │  └─────────────────┘  └──────────────────┘               │ │
│  └────────────────────────────────────────────────────────────┘ │
│                                                                  │
│  ┌────────────────────────────────────────────────────────────┐ │
│  │              通信层 (Communication)                          │ │
│  │  ┌─────────────────┐  ┌──────────────────┐               │ │
│  │  │gRPC Server      │  │RPC Client Pool   │               │ │
│  │  │- 接收任务       │  │- GCS Client      │               │ │
│  │  │- 接收对象请求   │  │- Raylet Client   │               │ │
│  │  │                 │  │- CoreWorker Client│              │ │
│  │  └─────────────────┘  └──────────────────┘               │ │
│  └────────────────────────────────────────────────────────────┘ │
└─────────────────────────────────────────────────────────────────┘
```

### 2.2 核心文件组织

```
ray/src/ray/core_worker/
├── core_worker.h/cc              # CoreWorker 主类
├── core_worker_process.h/cc      # 进程级管理
│
├── reference_count.h/cc          # 引用计数和 GC
├── memory_store.h/cc             # 内存对象存储
├── plasma_store_provider.h/cc    # Plasma 接口
│
├── task_manager.h/cc             # 任务管理
├── normal_task_submitter.h/cc    # 普通任务提交
├── actor_task_submitter.h/cc     # Actor 任务提交
│
├── actor_manager.h/cc            # Actor 状态管理
├── actor_creator.h/cc            # Actor 创建
│
├── transport/                    # 网络传输
│   ├── direct_actor_transport.h/cc
│   └── ...
│
└── context.h/cc                  # Worker 上下文
```

---

## 3. 源码阅读路径

### 3.1 阶段一：理解整体结构（2-3天）

**目标**：了解 Core Worker 的整体架构和主要组件

**阅读顺序**：
1. `core_worker.h` (165-600行) - CoreWorker 类定义
2. `core_worker_process.h` - 进程级管理
3. `context.h` - Worker 上下文

**重点关注**：
- CoreWorker 的成员变量
- 主要接口方法
- 与其他组件的关系

### 3.2 阶段二：对象管理（3-4天）

**目标**：理解对象的生命周期和引用计数机制

**阅读顺序**：
1. `reference_count.h` (36-400行) - 引用计数接口
2. `reference_count.cc` (378-433行) - AddLocalReference/RemoveLocalReference
3. `memory_store.h/cc` - 内存对象存储
4. `plasma_store_provider.h/cc` - Plasma 接口

**关键流程**：
```cpp
// 对象创建和引用
Object Put(data)
  → CoreWorker::Put()
  → ReferenceCounter::AddOwnedObject()
  → MemoryStore::Put()
  → Plasma::Seal()

// 对象获取
Object Get(object_id)
  → CoreWorker::Get()
  → ReferenceCounter::AddLocalReference()
  → MemoryStore::Get() 或 Plasma::Get()
  → 返回对象

// 引用释放
del object
  → ReferenceCounter::RemoveLocalReference()
  → 检查 ref_count == 0
  → 触发 GC
  → 删除对象
```

### 3.3 阶段三：任务提交和执行（4-5天）

**目标**：理解任务的提交、调度和执行流程

**阅读顺序**：
1. `task_manager.h` - 任务管理接口
2. `normal_task_submitter.cc` (SubmitTask方法)
3. `core_worker.cc` (ExecuteTask方法)
4. `transport/` 下的传输层实现

**关键流程**：
```cpp
// 任务提交
@ray.remote
def task():
    pass
result = task.remote()

→ CoreWorker::SubmitTask()
→ TaskManager::AddPendingTask()
→ NormalTaskSubmitter::SubmitTask()
→ RPC to Raylet: RequestWorkerLease
→ Raylet 分配 Worker
→ RPC to Worker: PushTask
→ CoreWorker::ExecuteTask()
→ 执行用户代码
→ 返回结果对象
```

### 3.4 阶段四：Actor 管理（3-4天）

**目标**：理解 Actor 的创建、调用和状态管理

**阅读顺序**：
1. `actor_creator.h/cc` - Actor 创建
2. `actor_manager.h/cc` - Actor 状态管理
3. `actor_task_submitter.cc` - Actor 方法调用

**关键流程**：
```cpp
// Actor 创建
@ray.remote
class Actor:
    pass
actor = Actor.remote()

→ CoreWorker::CreateActor()
→ ActorCreator::AsyncCreateActor()
→ RPC to GCS: CreateActor
→ GCS 调度 Actor
→ 在目标节点创建 Actor Worker
→ 返回 ActorHandle

// Actor 方法调用
actor.method.remote()

→ CoreWorker::SubmitActorTask()
→ ActorTaskSubmitter::SubmitTask()
→ 直接 RPC to Actor Worker
→ 执行方法
→ 返回结果
```

### 3.5 阶段五：高级特性（2-3天）

**目标**：理解故障恢复、对象重建等高级特性

**阅读顺序**：
1. `object_recovery_manager.h/cc` - 对象恢复
2. `lease_policy.h/cc` - Worker 租约管理
3. `future_resolver.h/cc` - 异步结果解析

---

## 4. 核心文件详解

### 4.1 core_worker.h/cc

**核心职责**：Core Worker 的主类，协调所有子模块

```cpp
// 来源: ray/src/ray/core_worker/core_worker.h

class CoreWorker {
 public:
  // ==================== 任务提交接口 ====================
  
  /// 提交普通任务
  Status SubmitTask(
      const RayFunction &function,
      const std::vector<std::unique_ptr<TaskArg>> &args,
      const TaskOptions &task_options,
      std::vector<rpc::ObjectReference> *return_refs,
      int max_retries);
  
  /// 提交 Actor 任务
  Status SubmitActorTask(
      const ActorID &actor_id,
      const RayFunction &function,
      const std::vector<std::unique_ptr<TaskArg>> &args,
      const TaskOptions &task_options,
      std::vector<rpc::ObjectReference> *return_refs);
  
  // ==================== 对象管理接口 ====================
  
  /// 存储对象
  Status Put(
      const RayObject &object,
      const std::vector<ObjectID> &contained_object_ids,
      ObjectID *object_id);
  
  /// 获取对象
  Status Get(
      const std::vector<ObjectID> &ids,
      int64_t timeout_ms,
      std::vector<std::shared_ptr<RayObject>> *results);
  
  /// 等待对象就绪
  Status Wait(
      const std::vector<ObjectID> &object_ids,
      int num_objects,
      int64_t timeout_ms,
      std::vector<bool> *results,
      bool fetch_local);
  
  // ==================== Actor 管理接口 ====================
  
  /// 创建 Actor
  Status CreateActor(
      const RayFunction &function,
      const std::vector<std::unique_ptr<TaskArg>> &args,
      const ActorCreationOptions &actor_creation_options,
      ActorID *return_actor_id);
  
 private:
  // ==================== 核心子模块 ====================
  
  /// 引用计数器
  std::shared_ptr<ReferenceCounter> reference_counter_;
  
  /// 内存对象存储
  std::shared_ptr<CoreWorkerMemoryStore> memory_store_;
  
  /// Plasma 接口
  std::shared_ptr<CoreWorkerPlasmaStoreProvider> plasma_store_provider_;
  
  /// 任务管理器
  std::shared_ptr<TaskManager> task_manager_;
  
  /// Actor 管理器
  std::unique_ptr<ActorManager> actor_manager_;
  
  /// 普通任务提交器
  std::unique_ptr<NormalTaskSubmitter> normal_task_submitter_;
  
  /// Actor 任务提交器
  std::unique_ptr<ActorTaskSubmitter> actor_task_submitter_;
  
  // ==================== 网络客户端 ====================
  
  /// GCS 客户端
  std::shared_ptr<gcs::GcsClient> gcs_client_;
  
  /// Raylet 客户端
  std::shared_ptr<RayletClientInterface> local_raylet_rpc_client_;
  
  /// Core Worker 客户端池
  std::shared_ptr<rpc::CoreWorkerClientPool> core_worker_client_pool_;
};
```

**关键方法**：

```cpp
// 1. 初始化 Core Worker
CoreWorker::CoreWorker(CoreWorkerOptions options, ...) {
  // 初始化所有子模块
  reference_counter_ = std::make_shared<ReferenceCounter>(...);
  memory_store_ = std::make_shared<CoreWorkerMemoryStore>(...);
  task_manager_ = std::make_shared<TaskManager>(...);
  actor_manager_ = std::make_unique<ActorManager>(...);
  // ...
}

// 2. 连接到 Raylet
Status CoreWorker::ConnectToRaylet() {
  // 连接到本地 Raylet
  RAY_RETURN_NOT_OK(local_raylet_rpc_client_->Connect(...));
  
  // 注册到 Raylet
  RAY_RETURN_NOT_OK(RegisterToRaylet());
  
  return Status::OK();
}

// 3. 执行任务（Worker 模式）
Status CoreWorker::ExecuteTask(
    const TaskSpecification &task_spec,
    const ResourceMappingType &resource_ids,
    std::vector<std::shared_ptr<RayObject>> *return_objects) {
  
  // 1. 获取任务参数
  std::vector<std::shared_ptr<RayObject>> args;
  RAY_RETURN_NOT_OK(GetTaskArguments(task_spec, &args));
  
  // 2. 执行用户函数
  Status status = options_.task_execution_callback(
      task_spec,
      resource_ids,
      args,
      return_objects);
  
  // 3. 存储返回对象
  for (size_t i = 0; i < return_objects->size(); i++) {
    const auto &return_object = (*return_objects)[i];
    const auto &return_id = task_spec.ReturnId(i);
    
    RAY_RETURN_NOT_OK(PutInLocalPlasmaStore(
        return_object,
        return_id));
  }
  
  return status;
}
```

### 4.2 reference_count.h/cc

**核心职责**：管理对象引用计数和分布式垃圾回收

```cpp
// 来源: ray/src/ray/core_worker/reference_count.h

class ReferenceCounter {
 public:
  /// 添加本地引用
  void AddLocalReference(
      const ObjectID &object_id,
      const std::string &call_site);
  
  /// 移除本地引用
  void RemoveLocalReference(
      const ObjectID &object_id,
      std::vector<ObjectID> *deleted);
  
  /// 添加拥有的对象
  void AddOwnedObject(
      const ObjectID &object_id,
      const std::vector<ObjectID> &contained_ids,
      const rpc::Address &owner_address,
      const std::string &call_site,
      const int64_t object_size,
      bool is_reconstructable,
      bool add_local_ref);
  
  /// 添加借用的对象
  bool AddBorrowedObject(
      const ObjectID &object_id,
      const ObjectID &outer_id,
      const rpc::Address &owner_address,
      bool foreign_owner_already_monitoring = false);
  
 private:
  /// 引用计数数据结构
  struct Reference {
    /// 本地引用计数
    size_t local_ref_count = 0;
    
    /// 提交的任务引用计数
    size_t submitted_task_ref_count = 0;
    
    /// 是否由我们拥有
    bool owned_by_us_ = false;
    
    /// Owner 地址
    rpc::Address owner_address_;
    
    /// 嵌套对象 ID
    struct NestedReferenceCount {
      std::unordered_set<ObjectID> contains;
      std::unordered_set<ObjectID> contained_in_owned;
      std::unordered_set<ObjectID> contained_in_borrowed_ids;
    };
    std::unique_ptr<NestedReferenceCount> nested_;
    
    /// 总引用计数
    size_t RefCount() const {
      return local_ref_count + submitted_task_ref_count;
    }
    
    /// 是否应该删除
    bool ShouldDelete(bool lineage_pinning_enabled) const {
      return RefCount() == 0 &&
             !owned_by_us_ &&
             (!nested_ || nested_->contained_in_owned.empty());
    }
  };
  
  /// 引用表（ObjectID -> Reference）
  using ReferenceTable = absl::flat_hash_map<ObjectID, Reference>;
  ReferenceTable object_id_refs_ ABSL_GUARDED_BY(mutex_);
  
  /// 互斥锁
  mutable absl::Mutex mutex_;
};
```

**关键流程**：

```cpp
// 1. 添加本地引用
void ReferenceCounter::AddLocalReference(
    const ObjectID &object_id,
    const std::string &call_site) {
  
  absl::MutexLock lock(&mutex_);
  
  auto it = object_id_refs_.find(object_id);
  if (it == object_id_refs_.end()) {
    // 创建新引用
    it = object_id_refs_.emplace(object_id, Reference(call_site, -1)).first;
  }
  
  // 增加本地引用计数
  it->second.local_ref_count++;
  
  RAY_LOG(DEBUG) << "Add local reference " << object_id
                 << ", ref_count=" << it->second.RefCount();
}

// 2. 移除本地引用
void ReferenceCounter::RemoveLocalReference(
    const ObjectID &object_id,
    std::vector<ObjectID> *deleted) {
  
  absl::MutexLock lock(&mutex_);
  
  auto it = object_id_refs_.find(object_id);
  RAY_CHECK(it != object_id_refs_.end());
  
  // 减少引用计数
  RAY_CHECK(it->second.local_ref_count > 0);
  it->second.local_ref_count--;
  
  RAY_LOG(DEBUG) << "Remove local reference " << object_id
                 << ", ref_count=" << it->second.RefCount();
  
  // 如果引用计数归零，触发删除
  if (it->second.ShouldDelete(lineage_pinning_enabled_)) {
    DeleteReferenceInternal(it, deleted);
  }
}

// 3. 删除引用（内部方法）
void ReferenceCounter::DeleteReferenceInternal(
    ReferenceTable::iterator it,
    std::vector<ObjectID> *deleted) {
  
  const ObjectID id = it->first;
  
  // 如果对象超出作用域，执行清理
  if (it->second.OutOfScope(lineage_pinning_enabled_)) {
    // 递归删除嵌套对象
    for (const auto &inner_id : it->second.nested_->contains) {
      auto inner_it = object_id_refs_.find(inner_id);
      if (inner_it != object_id_refs_.end()) {
        DeleteReferenceInternal(inner_it, deleted);
      }
    }
    
    // 标记为已删除
    if (deleted != nullptr) {
      deleted->push_back(id);
    }
  }
  
  // 从引用表中移除
  if (it->second.ShouldDelete(lineage_pinning_enabled_)) {
    object_id_refs_.erase(it);
  }
}
```

### 4.3 memory_store.h/cc

**核心职责**：内存中的对象缓存，提供快速访问

```cpp
// 来源: ray/src/ray/core_worker/memory_store.h

class CoreWorkerMemoryStore {
 public:
  /// 存储对象
  std::shared_ptr<RayObject> Put(
      const RayObject &object,
      const ObjectID &object_id);
  
  /// 获取对象
  std::shared_ptr<RayObject> Get(
      const ObjectID &object_id,
      bool *success);
  
  /// 批量获取
  void GetOrPromoteToPlasma(
      const absl::flat_hash_set<ObjectID> &object_ids,
      absl::flat_hash_map<ObjectID, std::shared_ptr<RayObject>> *results);
  
  /// 删除对象
  void Delete(const absl::flat_hash_set<ObjectID> &object_ids);
  
 private:
  /// 对象存储映射
  absl::flat_hash_map<ObjectID, std::shared_ptr<RayObject>> objects_
      ABSL_GUARDED_BY(mutex_);
  
  /// 互斥锁
  mutable absl::Mutex mutex_;
  
  /// 存储限制
  int64_t memory_store_limit_bytes_;
  
  /// 当前使用量
  std::atomic<int64_t> used_bytes_{0};
};
```

**特点**：
- 用于小对象的快速缓存
- 避免 Plasma 的序列化开销
- 内存限制控制

### 4.4 task_manager.h/cc

**核心职责**：管理任务的生命周期和依赖

```cpp
// 来源: ray/src/ray/core_worker/task_manager.h

class TaskManager {
 public:
  /// 添加待处理任务
  void AddPendingTask(
      const rpc::Address &caller_address,
      const TaskSpecification &spec,
      const std::string &call_site,
      int max_retries = 0);
  
  /// 任务完成
  void CompletePendingTask(
      const TaskID &task_id,
      const rpc::PushTaskReply &reply,
      const rpc::Address &actor_addr);
  
  /// 任务失败
  void FailPendingTask(
      const TaskID &task_id,
      rpc::ErrorType error_type,
      const Status *status = nullptr);
  
  /// 重试任务
  bool RetryTaskIfPossible(
      const TaskID &task_id,
      const rpc::RayErrorInfo &error_info);
  
 private:
  /// 待处理任务
  struct TaskEntry {
    TaskSpecification spec;
    int num_retries_left;
    rpc::Address caller_address;
    std::vector<ObjectID> dependencies;
  };
  
  absl::flat_hash_map<TaskID, TaskEntry> pending_tasks_
      ABSL_GUARDED_BY(mutex_);
  
  /// 互斥锁
  mutable absl::Mutex mutex_;
};
```

---

## 5. 核心流程

### 5.1 Core Worker 启动流程

```
Python: ray.init()
      │
      v
┌─────────────────────────────────────────────────────────────────┐
│  1. CoreWorkerProcess::Initialize()                             │
│     - 解析配置选项                                               │
│     - 创建 IO 线程                                               │
└─────────────────────────────────────────────────────────────────┘
      │
      v
┌─────────────────────────────────────────────────────────────────┐
│  2. CoreWorkerProcess::CreateCoreWorker()                       │
│     - 创建 GCS 客户端                                            │
│     - 创建 Raylet 客户端                                         │
│     - 创建各个子模块                                             │
└─────────────────────────────────────────────────────────────────┘
      │
      v
┌─────────────────────────────────────────────────────────────────┐
│  3. CoreWorker::CoreWorker() 构造函数                           │
│     a. 创建 ReferenceCounter                                    │
│     b. 创建 CoreWorkerMemoryStore                               │
│     c. 创建 PlasmaStoreProvider                                 │
│     d. 创建 TaskManager                                         │
│     e. 创建 ActorManager                                        │
│     f. 创建 NormalTaskSubmitter                                 │
│     g. 创建 ActorTaskSubmitter                                  │
└─────────────────────────────────────────────────────────────────┘
      │
      v
┌─────────────────────────────────────────────────────────────────┐
│  4. CoreWorker::ConnectToRaylet()                               │
│     - 连接本地 Raylet                                           │
│     - 注册 Worker 信息                                          │
└─────────────────────────────────────────────────────────────────┘
      │
      v
┌─────────────────────────────────────────────────────────────────┐
│  5. 启动 gRPC 服务器                                             │
│     - 监听任务请求                                               │
│     - 监听对象请求                                               │
└─────────────────────────────────────────────────────────────────┘
      │
      v
┌─────────────────────────────────────────────────────────────────┐
│  6. 进入事件循环 (Worker 模式)                                   │
│     - 等待任务                                                   │
│     - 执行任务                                                   │
│     - 返回结果                                                   │
└─────────────────────────────────────────────────────────────────┘
```

### 5.2 任务提交和执行流程

```
┌──────────────────────────────────────────────────────────────────┐
│  应用代码                                                         │
│  @ray.remote                                                     │
│  def task(x):                                                    │
│      return x * 2                                                │
│                                                                  │
│  result = task.remote(5)  # 提交任务                             │
└────────────────────┬─────────────────────────────────────────────┘
                     │
                     v
┌─────────────────────────────────────────────────────────────────┐
│  Driver Core Worker                                              │
│  1. CoreWorker::SubmitTask()                                    │
│     - 生成 TaskID 和 return ObjectIDs                            │
│     - 序列化参数                                                 │
│     - 添加到 TaskManager                                         │
└────────────────────┬─────────────────────────────────────────────┘
                     │
                     v
┌─────────────────────────────────────────────────────────────────┐
│  2. NormalTaskSubmitter::SubmitTask()                           │
│     - 请求 Worker Lease                                          │
│     - RPC: RequestWorkerLease → Raylet                          │
└────────────────────┬─────────────────────────────────────────────┘
                     │
                     v
┌─────────────────────────────────────────────────────────────────┐
│  Raylet                                                          │
│  3. 调度任务                                                     │
│     - 选择合适的 Worker                                          │
│     - 返回 Worker 地址                                           │
└────────────────────┬─────────────────────────────────────────────┘
                     │
                     v
┌─────────────────────────────────────────────────────────────────┐
│  4. NormalTaskSubmitter::PushTask()                             │
│     - RPC: PushTask → Worker Core Worker                        │
└────────────────────┬─────────────────────────────────────────────┘
                     │
                     v
┌─────────────────────────────────────────────────────────────────┐
│  Worker Core Worker                                              │
│  5. CoreWorker::ExecuteTask()                                   │
│     a. 获取任务参数（Get dependencies）                         │
│     b. 调用用户函数 task_execution_callback                      │
│     c. 存储返回对象                                              │
│     d. 通知 Driver 任务完成                                      │
└────────────────────┬─────────────────────────────────────────────┘
                     │
                     v
┌─────────────────────────────────────────────────────────────────┐
│  Driver Core Worker                                              │
│  6. TaskManager::CompletePendingTask()                          │
│     - 标记任务完成                                               │
│     - 解析 Future                                                │
└─────────────────────────────────────────────────────────────────┘
                     │
                     v
┌─────────────────────────────────────────────────────────────────┐
│  应用代码                                                         │
│  value = ray.get(result)  # 10                                  │
└─────────────────────────────────────────────────────────────────┘
```

### 5.3 对象生命周期流程

```
创建对象:
  ray.put(value)
  │
  v
CoreWorker::Put()
  │
  ├─> ReferenceCounter::AddOwnedObject()
  │   - 创建引用记录
  │   - owned_by_us_ = True
  │   - local_ref_count = 1
  │
  ├─> CoreWorkerMemoryStore::Put()
  │   - 存储到内存（小对象）
  │
  └─> PlasmaStoreProvider::PutInPlasmaStore()
      - 存储到 Plasma（大对象）

获取对象:
  ray.get(object_ref)
  │
  v
CoreWorker::Get()
  │
  ├─> ReferenceCounter::AddLocalReference()
  │   - local_ref_count++
  │
  ├─> 检查本地是否有对象
  │   ├─> MemoryStore::Get() (如果在内存)
  │   └─> PlasmaStore::Get() (如果在 Plasma)
  │
  └─> 如果不在本地，Pull from remote
      └─> ObjectManager::Pull()

释放引用:
  del object_ref (Python 垃圾回收)
  │
  v
ReferenceCounter::RemoveLocalReference()
  │
  ├─> local_ref_count--
  │
  └─> 如果 ref_count == 0
      │
      ├─> OnObjectOutOfScope()
      │   - 通知 Owner
      │   - 可能删除对象
      │
      └─> 递归处理嵌套对象
```

---

## 6. 与其他组件交互

### 6.1 与 Raylet 交互

```cpp
// Core Worker → Raylet 的主要 RPC

// 1. 注册 Worker
rpc::RegisterWorkerRequest request;
request.set_worker_id(worker_id_.Binary());
request.set_worker_type(worker_type_);
local_raylet_rpc_client_->RegisterWorker(request, callback);

// 2. 请求 Worker Lease
rpc::RequestWorkerLeaseRequest request;
request.mutable_resource_spec()->CopyFrom(task_spec.GetMessage());
local_raylet_rpc_client_->RequestWorkerLease(request, callback);

// 3. 归还 Worker
rpc::ReturnWorkerRequest request;
request.set_worker_id(worker_id_.Binary());
local_raylet_rpc_client_->ReturnWorker(request, callback);

// 4. 心跳
rpc::ReportWorkerHeartbeatRequest request;
request.set_worker_id(worker_id_.Binary());
local_raylet_rpc_client_->ReportWorkerHeartbeat(request, callback);
```

### 6.2 与 GCS 交互

```cpp
// Core Worker → GCS 的主要操作

// 1. 创建 Actor
rpc::CreateActorRequest request;
request.mutable_actor_creation_task_spec()->CopyFrom(actor_spec.GetMessage());
gcs_client_->Actors().AsyncCreateActor(request, callback);

// 2. 获取 Actor 信息
gcs_client_->Actors().AsyncGet(actor_id, callback);

// 3. 订阅 Actor 状态
gcs_client_->Actors().AsyncSubscribe(
    actor_id,
    [](const ActorID &actor_id, const ActorTableData &data) {
      // 处理 Actor 状态变化
    });

// 4. 注册 Job
rpc::AddJobRequest request;
request.mutable_data()->set_job_id(job_id_.Binary());
gcs_client_->Jobs().AsyncAdd(request, callback);
```

### 6.3 与其他 Core Worker 交互

```cpp
// Core Worker → Core Worker 的 RPC

// 1. 推送任务到 Actor
rpc::PushTaskRequest request;
request.mutable_task_spec()->CopyFrom(task_spec.GetMessage());

auto client = core_worker_client_pool_->GetOrConnect(actor_address);
client->PushTask(request, callback);

// 2. 请求对象
rpc::GetObjectRequest request;
request.add_object_ids(object_id.Binary());

auto client = core_worker_client_pool_->GetOrConnect(owner_address);
client->GetObject(request, callback);

// 3. 更新对象位置
rpc::UpdateObjectLocationBatchRequest request;
// ... 填充请求 ...

auto client = core_worker_client_pool_->GetOrConnect(owner_address);
client->UpdateObjectLocationBatch(request, callback);
```

---

## 7. 关键概念

### 7.1 对象所有权 (Object Ownership)

```cpp
对象所有权模型:

Owner Worker (创建对象的 Worker)
  ├─> 维护对象的引用计数
  ├─> 追踪对象的所有位置
  ├─> 决定何时删除对象
  └─> 协调分布式 GC

Borrower Worker (使用对象的 Worker)
  ├─> 向 Owner 报告引用
  ├─> 从 Owner 获取对象
  └─> 释放时通知 Owner

示例:
  # Worker A (Driver)
  obj_ref = ray.put(data)  # Worker A 是 Owner
  
  # Worker B
  @ray.remote
  def task(x):
      # Worker B 是 Borrower
      value = ray.get(x)  # 向 Worker A 请求对象
      return process(value)
  
  result = task.remote(obj_ref)
```

### 7.2 引用计数类型

```cpp
struct Reference {
  // 1. 本地引用：Python 变量持有
  size_t local_ref_count = 0;
  
  // 2. 提交任务引用：作为参数传递给任务
  size_t submitted_task_ref_count = 0;
  
  // 3. Lineage 引用：用于重建的血缘追踪
  size_t lineage_ref_count = 0;
  
  // 总引用计数
  size_t RefCount() const {
    return local_ref_count + 
           submitted_task_ref_count +
           lineage_ref_count;
  }
};

示例:
  obj = ray.put(data)           # local_ref_count = 1
  
  task.remote(obj)              # submitted_task_ref_count++
  
  del obj                       # local_ref_count--
  # 但对象不会被删除，因为 submitted_task_ref_count > 0
  
  # 任务完成后
  # submitted_task_ref_count--
  # 现在 RefCount() == 0，对象可以被 GC
```

### 7.3 嵌套对象 (Nested Objects)

```cpp
嵌套对象示例:
  # 外层对象
  inner1 = ray.put(data1)
  inner2 = ray.put(data2)
  
  # 嵌套对象
  outer = ray.put([inner1, inner2])
  
引用关系:
  outer (Owned)
    │
    ├─> contains: [inner1, inner2]
    │
  inner1 (Borrowed)
    │
    └─> contained_in_owned: [outer]
  
  inner2 (Borrowed)
    │
    └─> contained_in_owned: [outer]

生命周期:
  - outer 存在时，inner1 和 inner2 不能被删除
  - outer 删除后，inner1 和 inner2 的引用计数才会减少
```

### 7.4 任务规范 (TaskSpecification)

```cpp
TaskSpecification 包含:
  - TaskID: 唯一标识
  - JobID: 所属 Job
  - FunctionDescriptor: 函数信息
  - Arguments: 任务参数
  - ReturnObjectIDs: 返回对象 ID
  - RequiredResources: 资源需求
  - Dependencies: 依赖的对象 ID
  - MaxRetries: 最大重试次数
```

---

## 8. 调试技巧

### 8.1 启用详细日志

```bash
# 设置日志级别
export RAY_BACKEND_LOG_LEVEL=debug

# 或在 ray.init() 时设置
ray.init(logging_level=logging.DEBUG)
```

### 8.2 追踪引用计数

```cpp
// 在 reference_count.cc 中启用调试日志
#define PRINT_REF_COUNT(it) \
  RAY_LOG(DEBUG) << "REF " << it->first << ": " << it->second.DebugString();

// 查看引用计数变化
RAY_LOG(DEBUG) << "Object " << object_id 
               << " ref_count=" << ref_count;
```

### 8.3 检查对象位置

```python
import ray

obj_ref = ray.put(data)

# 获取对象信息
info = ray.experimental.get_object_locations([obj_ref])
print(info)

# 输出:
# {
#   ObjectRef(...): {
#     'node_ids': ['node-1', 'node-2'],
#     'object_size': 1024,
#     'is_in_plasma': True
#   }
# }
```

### 8.4 监控任务状态

```python
# 使用 Ray Dashboard
# 访问 http://localhost:8265

# 或使用 CLI
ray list tasks

# 查看特定任务
ray get <task-id>
```

---

## 9. 常见问题

### 9.1 内存泄漏

**问题**: 对象没有被正确释放

**原因**:
- Python 循环引用
- 忘记 `del` ObjectRef
- 任务持有对象引用

**解决方案**:
```python
# 1. 及时释放引用
obj_ref = ray.put(large_data)
result = process.remote(obj_ref)
del obj_ref  # 立即释放

# 2. 使用 with 语句
with ray.get(obj_ref) as data:
    process(data)
# 自动释放

# 3. 限制 ObjectRef 作用域
def task():
    obj = ray.put(data)
    result = process.remote(obj)
    return ray.get(result)  # obj 在函数结束时释放
```

### 9.2 任务失败

**问题**: 任务执行失败但没有重试

**原因**:
- 默认 max_retries=0
- 异常类型不支持重试

**解决方案**:
```python
# 设置重试次数
@ray.remote(max_retries=3, retry_exceptions=True)
def flaky_task():
    # 可能失败的任务
    pass

# 自定义重试逻辑
@ray.remote
def task_with_retry():
    for attempt in range(3):
        try:
            return risky_operation()
        except Exception as e:
            if attempt == 2:
                raise
            time.sleep(2 ** attempt)
```

### 9.3 对象未找到

**问题**: `ray.get()` 报错对象不存在

**原因**:
- 对象被 GC
- 节点故障
- Plasma 内存不足导致对象被驱逐

**解决方案**:
```python
# 1. 增加对象存储内存
ray.init(object_store_memory=10 * 1024**3)  # 10 GB

# 2. 使用 ray.get() 及时获取
obj_ref = create_object.remote()
data = ray.get(obj_ref)  # 立即获取，避免被驱逐

# 3. 启用对象重建
@ray.remote(max_retries=-1)  # 无限重试
def reconstructable_task():
    return expensive_computation()
```

---

## 10. 学到的分布式系统设计

### 10.1 分布式引用计数

**设计原则**:
- Owner-Based: 每个对象有唯一 Owner
- 引用传递: 跨节点引用需要通知 Owner
- 延迟删除: 异步 GC，避免阻塞

**实现要点**:
```cpp
// 1. Owner 维护全局引用计数
class OwnerReferenceCounter {
  // 本地引用 + 远程引用
  size_t total_ref_count;
  
  // 所有引用者的地址
  std::unordered_set<WorkerID> borrowers;
};

// 2. Borrower 通知 Owner
void NotifyOwnerBorrowed(ObjectID, WorkerID borrower);
void NotifyOwnerReleased(ObjectID, WorkerID borrower);

// 3. Owner 协调删除
if (total_ref_count == 0) {
  BroadcastDelete(ObjectID);
}
```

### 10.2 任务依赖解析

**设计原则**:
- 数据流驱动: 任务等待依赖就绪
- 并行拉取: 并发获取多个依赖
- 超时处理: 依赖缺失时的fallback

### 10.3 故障恢复

**设计原则**:
- 血缘重建: 保存任务血缘信息
- 重试机制: 指数退避重试
- 状态检查点: Actor 定期保存状态

### 10.4 性能优化

**关键技术**:
- 零拷贝: 使用共享内存（Plasma）
- 批量操作: 批量提交任务和对象
- 异步 RPC: 非阻塞通信
- 本地缓存: MemoryStore 减少序列化

---

## 11. 源码阅读检查清单

### ✅ Core Worker 基础
- [x] CoreWorker 类的整体结构 → 详见 [CoreWorker_基础架构详解.md](./CoreWorker_基础架构详解.md) 第2节
- [x] CoreWorkerProcess 的生命周期 → 详见 [CoreWorker_基础架构详解.md](./CoreWorker_基础架构详解.md) 第3节
- [x] Worker 的启动和注册流程 → 详见 [CoreWorker_基础架构详解.md](./CoreWorker_基础架构详解.md) 第4节
- [x] 与 Raylet 的连接过程 → 详见 [CoreWorker_基础架构详解.md](./CoreWorker_基础架构详解.md) 第5节

### ✅ 对象管理
- [x] ReferenceCounter 的引用计数机制 → 详见 [CoreWorker_对象管理详解.md](./CoreWorker_对象管理详解.md) 第2节
- [x] AddLocalReference/RemoveLocalReference → 详见 [CoreWorker_对象管理详解.md](./CoreWorker_对象管理详解.md) 第2.2-2.4节
- [x] AddOwnedObject/AddBorrowedObject → 详见 [CoreWorker_对象管理详解.md](./CoreWorker_对象管理详解.md) 第2.2-2.3节
- [x] 分布式 GC 的触发和执行 → 详见 [CoreWorker_对象管理详解.md](./CoreWorker_对象管理详解.md) 第6节
- [x] CoreWorkerMemoryStore 的实现 → 详见 [CoreWorker_对象管理详解.md](./CoreWorker_对象管理详解.md) 第3节
- [x] Plasma Store 的交互方式 → 详见 [CoreWorker_对象管理详解.md](./CoreWorker_对象管理详解.md) 第4节
- [x] 嵌套对象的引用管理 → 详见 [CoreWorker_对象管理详解.md](./CoreWorker_对象管理详解.md) 第5节

### ✅ 任务管理
- [x] TaskManager 的任务追踪 → 参考源码和主文档第4.4节
- [x] SubmitTask 的完整流程 → 参考主文档第5.2节
- [x] ExecuteTask 的执行过程 → 参考主文档第5.2节
- [x] 任务依赖的解析机制 → 参考主文档第7.1节
- [x] 任务重试的策略 → 参考主文档第9.2节
- [x] NormalTaskSubmitter 的实现 → 参考源码
- [x] ActorTaskSubmitter 的直接调用 → 参考源码

### ✅ Actor 管理
- [x] Actor 的创建流程 → 参考主文档第3.4节
- [x] ActorManager 的状态管理 → 参考源码
- [x] ActorHandle 的使用 → 参考主文档
- [x] Actor 方法调用的路由 → 参考主文档第5.2节
- [x] Actor 故障恢复机制 → 参考主文档第9节

### ✅ 通信机制
- [x] gRPC 服务器的启动 → 详见 [CoreWorker_基础架构详解.md](./CoreWorker_基础架构详解.md) 第3节
- [x] RPC 客户端池的管理 → 详见 [CoreWorker_基础架构详解.md](./CoreWorker_基础架构详解.md) 第5节
- [x] 与 GCS 的交互协议 → 参考主文档第6.2节
- [x] 与其他 Worker 的点对点通信 → 参考主文档第6.3节
- [x] 批量 RPC 优化 → 参考 [Raylet_性能优化详解.md](./Raylet_性能优化详解.md)

### ✅ 高级特性
- [x] 对象重建和恢复 → 参考主文档第7节和源码
- [x] Worker Lease 管理 → 参考 [Raylet_任务调度详解.md](./Raylet_任务调度详解.md)
- [x] Future 的异步解析 → 参考主文档和源码
- [x] 对象溢出和恢复 → 详见 [Raylet_对象管理详解.md](./Raylet_对象管理详解.md)
- [x] 性能监控和统计 → 参考主文档第8节

---

## 12. 相关文档

### Core Worker 系列文档

1. **[CoreWorker_基础架构详解.md](./CoreWorker_基础架构详解.md)** (900+ 行)
   - CoreWorker 类结构
   - CoreWorkerProcess 生命周期
   - Worker 启动和注册
   - 与 Raylet 的连接

2. **[CoreWorker_对象管理详解.md](./CoreWorker_对象管理详解.md)** (1100+ 行)
   - ReferenceCounter 引用计数机制
   - CoreWorkerMemoryStore 实现
   - Plasma Store 交互
   - 分布式垃圾回收
   - 嵌套对象管理

3. **[CoreWorker_任务管理详解.md](./CoreWorker_任务管理详解.md)** (900+ 行)
   - TaskManager 核心类结构
   - 任务提交和执行流程
   - 任务重试机制
   - 任务依赖管理
   - 流式生成器任务

4. **[CoreWorker_Actor管理详解.md](./CoreWorker_Actor管理详解.md)** (800+ 行)
   - ActorManager 和 ActorHandle
   - Actor 创建和注册流程
   - 命名 Actor 管理
   - Actor 状态订阅
   - Actor 故障处理

5. **[CoreWorker_通信机制详解.md](./CoreWorker_通信机制详解.md)** (700+ 行)
   - gRPC 服务器管理
   - RPC 客户端池
   - Worker 间直接通信
   - 批量 RPC 优化
   - 超时和重试机制

6. **[CoreWorker_高级特性详解.md](./CoreWorker_高级特性详解.md)** (700+ 行)
   - 对象重建和恢复
   - Worker Lease 管理
   - Future 和异步执行
   - 运行时环境
   - 流式生成器
   - 性能监控和统计

### 其他 Ray 组件文档

- **[Raylet_源码阅读指南.md](./Raylet_源码阅读指南.md)** - Raylet 架构和调度机制
- **[ObjectManager_源码阅读指南.md](./ObjectManager_源码阅读指南.md)** - 对象传输和位置管理
- **[GCS_源码阅读指南.md](./GCS_源码阅读指南.md)** - GCS 元数据管理
- **[Ray_gRPC服务架构详解.md](./Ray_gRPC服务架构详解.md)** - gRPC 通信架构

## 13. 学习路径建议

**基础路径** (适合新手):
1. 先阅读本文档了解 Core Worker 的整体架构
2. 重点学习对象管理和引用计数（第4.2, 4.3节）
3. 理解任务提交和执行流程（第5.2节）
4. 参考检查清单逐一验证理解程度

**进阶路径** (适合深入研究):
1. 详细阅读源码文件（按第3节推荐顺序）
2. 研究 Actor 管理机制（第4.4节）
3. 学习分布式系统设计原则（第10节）
4. 实践调试技巧（第8节）

**专题路径** (针对特定需求):
- **性能优化**: 重点学习 MemoryStore、批量操作、异步 RPC
- **内存管理**: 深入研究 ReferenceCounter、对象生命周期
- **故障处理**: 学习任务重试、对象重建、Actor 恢复

---

希望这份指南能帮助您深入理解 Ray Core Worker 的源码！Happy coding! 🚀

