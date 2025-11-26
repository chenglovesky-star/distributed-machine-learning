# Ray Core Worker 任务管理详解

## 1. 概述

TaskManager 是 Ray Core Worker 中负责任务生命周期管理的核心组件。它不仅追踪任务的状态，还处理任务的提交、执行、重试和依赖管理。作为连接任务提交者和执行者的桥梁，TaskManager 确保了分布式任务系统的可靠性和高效性。

### 1.1 核心职责

```
TaskManager 核心职责
├── 任务追踪
│   ├── 管理任务的完整生命周期
│   ├── 追踪任务的执行状态
│   └── 维护任务与对象的依赖关系
├── 任务提交
│   ├── 处理普通任务提交
│   ├── 处理 Actor 任务提交
│   └── 管理任务参数和依赖
├── 任务执行
│   ├── 协调任务的执行流程
│   ├── 处理任务结果
│   └── 管理执行上下文
├── 任务重试
│   ├── 检测任务失败
│   ├── 实施重试策略
│   └── 管理重试计数
└── 依赖管理
    ├── 解析对象依赖
    ├── 等待依赖就绪
    └── 处理依赖失败
```

### 1.2 关键特性

- **任务状态机**: 完整的任务状态转换模型
- **智能重试**: 支持 OOM、节点故障等场景的差异化重试
- **依赖追踪**: 细粒度的对象依赖管理
- **流式生成器**: 支持流式任务的中间结果管理
- **性能监控**: 详细的任务执行指标和统计

---

## 2. TaskManager 核心类结构

### 2.1 类定义

```cpp
// ray/src/ray/core_worker/task_manager.h

class TaskManager : public TaskManagerInterface {
 public:
  TaskManager(
      CoreWorkerMemoryStore &memory_store,
      ReferenceCounter &reference_counter,
      PutInLocalPlasmaCallback put_in_local_plasma_callback,
      AsyncRetryTaskCallback async_retry_task_callback,
      QueueGeneratorResubmitCallback queue_generator_resubmit,
      PushErrorCallback push_error_callback,
      int64_t max_lineage_bytes,
      TaskEventBuffer &task_event_buffer,
      GetActorRpcClientCallback get_actor_rpc_client_callback = nullptr,
      std::shared_ptr<gcs::GcsClient> gcs_client = nullptr);

  // 任务提交接口
  Status AddPendingTask(
      const TaskSpecification &spec,
      int max_retries = 0);

  // 任务完成接口
  void CompletePendingTask(
      const TaskID &task_id,
      const rpc::PushTaskReply &reply,
      const rpc::Address &actor_address,
      bool is_application_level_error);

  // 任务失败处理
  bool PendingTaskFailed(
      const TaskID &task_id,
      rpc::ErrorType error_type,
      const Status *status = nullptr,
      const rpc::RayErrorInfo *ray_error_info = nullptr);

  // 对象丢失处理
  std::optional<rpc::ErrorType> ResubmitTaskIfLost(
      const ObjectID &object_id);

 private:
  // 任务状态管理
  absl::Mutex mu_;
  absl::flat_hash_map<TaskID, TaskEntry> submissible_tasks_ 
      ABSL_GUARDED_BY(mu_);
  
  // 引用计数器和内存存储
  ReferenceCounter &reference_counter_;
  CoreWorkerMemoryStore &memory_store_;
  
  // 回调函数
  PutInLocalPlasmaCallback put_in_local_plasma_callback_;
  AsyncRetryTaskCallback async_retry_task_callback_;
  QueueGeneratorResubmitCallback queue_generator_resubmit_;
  PushErrorCallback push_error_callback_;
  
  // 性能统计
  int64_t num_pending_tasks_ ABSL_GUARDED_BY(mu_) = 0;
  int64_t total_lineage_footprint_bytes_ = 0;
  int64_t max_lineage_bytes_ = 0;
};
```

### 2.2 TaskEntry 任务条目

```cpp
struct TaskEntry {
  TaskEntry(const TaskSpecification &spec,
            int num_retries,
            int num_oom_retries)
      : spec_(spec),
        num_retries_left_(num_retries),
        num_oom_retries_left_(num_oom_retries) {}

  // 任务规格
  TaskSpecification spec_;
  
  // 重试配置
  int32_t num_retries_left_ = 0;
  int32_t num_oom_retries_left_ = 0;
  
  // 任务状态
  bool IsPending() const { return status_ == rpc::TaskStatus::PENDING_ARGS_AVAIL; }
  bool IsFinished() const { 
    return status_ == rpc::TaskStatus::FINISHED ||
           status_ == rpc::TaskStatus::FAILED;
  }
  
  // 标记重试
  void MarkRetry() {
    spec_.GetMutableMessage().set_attempt_number(
        spec_.AttemptNumber() + 1);
  }
  
  // 执行节点
  NodeID GetNodeId() const { return NodeID::FromBinary(node_id_); }
  
  // 状态
  rpc::TaskStatus status_ = rpc::TaskStatus::NIL;
  std::string node_id_;
  
  // 谱系大小（用于对象重建）
  int64_t lineage_footprint_bytes_ = 0;
};
```

### 2.3 ObjectRefStream 流式对象管理

```cpp
// 用于管理流式生成器任务的中间结果
class ObjectRefStream {
 public:
  explicit ObjectRefStream(ObjectID generator_id);

  // 读取下一个对象
  Status TryReadNextItem(ObjectID *object_id_out);
  
  // 写入对象到流
  bool InsertToStream(const ObjectID &object_id, int64_t item_index);
  
  // 标记流结束
  void MarkEndOfStream(int64_t item_index, ObjectID *object_id_in_last_index);
  
  // 检查是否完成
  bool IsFinished() const;
  
  // 获取未消费的对象
  absl::flat_hash_set<ObjectID> GetItemsUnconsumed() const;

 private:
  TaskID generator_task_id_;
  ObjectID generator_id_;
  
  // 下一个要读取的索引
  int64_t next_index_ = 0;
  
  // 流结束索引
  int64_t end_of_stream_index_ = -1;
  
  // 已写入的对象引用
  absl::flat_hash_set<ObjectID> refs_written_to_stream_;
  
  // 临时持有的引用（索引未知）
  absl::flat_hash_set<ObjectID> temporarily_owned_refs_;
};
```

---

## 3. 任务提交流程

### 3.1 AddPendingTask: 添加待执行任务

```cpp
// ray/src/ray/core_worker/task_manager.cc

Status TaskManager::AddPendingTask(
    const TaskSpecification &spec,
    int max_retries) {
  
  RAY_LOG(DEBUG) << "Adding pending task " << spec.TaskId();
  
  const TaskID task_id = spec.TaskId();
  
  {
    absl::MutexLock lock(&mu_);
    
    // 1. 检查任务是否已存在
    auto it = submissible_tasks_.find(task_id);
    if (it != submissible_tasks_.end()) {
      RAY_LOG(WARNING) << "Task " << task_id << " already in pending queue";
      return Status::OK();
    }
    
    // 2. 创建任务条目
    int num_oom_retries = spec.MaxOomRetries();
    TaskEntry task_entry(spec, max_retries, num_oom_retries);
    
    // 3. 设置初始状态
    SetTaskStatus(task_entry, 
                  rpc::TaskStatus::PENDING_ARGS_AVAIL,
                  std::nullopt,
                  /*include_task_info=*/true);
    
    // 4. 添加到任务映射
    submissible_tasks_.emplace(task_id, std::move(task_entry));
    num_pending_tasks_++;
    
    RAY_LOG(DEBUG) << "Pending task count: " << num_pending_tasks_;
  }
  
  // 5. 添加依赖对象的引用（无锁）
  AddTaskReferences(spec);
  
  return Status::OK();
}
```

**流程图**:

```
AddPendingTask 流程
├── 1. 获取互斥锁
├── 2. 检查任务是否已存在
│   └── 如果存在，返回警告
├── 3. 创建 TaskEntry
│   ├── 初始化重试计数器
│   └── 设置任务规格
├── 4. 设置任务状态为 PENDING_ARGS_AVAIL
├── 5. 添加到 submissible_tasks_
├── 6. 增加 num_pending_tasks_ 计数
├── 7. 释放锁
└── 8. 添加任务依赖的对象引用
```

### 3.2 AddTaskReferences: 添加任务依赖

```cpp
void TaskManager::AddTaskReferences(const TaskSpecification &spec) {
  std::vector<ObjectID> object_deps;
  
  // 1. 收集所有依赖对象
  for (size_t i = 0; i < spec.NumArgs(); i++) {
    if (spec.ArgByRef(i)) {
      object_deps.push_back(spec.ArgId(i));
    } else {
      // 处理嵌套对象引用
      for (const auto &nested_ref : spec.ArgInlinedRefs(i)) {
        object_deps.push_back(ObjectID::FromBinary(nested_ref.object_id()));
      }
    }
  }
  
  // 2. 添加执行依赖
  for (const auto &exec_dep : spec.ExecutionDependencies()) {
    object_deps.push_back(exec_dep);
  }
  
  // 3. 为每个依赖对象添加任务引用
  for (const auto &obj_id : object_deps) {
    reference_counter_.AddLocalReference(obj_id, spec.CallSiteString());
  }
  
  RAY_LOG(DEBUG) << "Task " << spec.TaskId() 
                 << " has " << object_deps.size() << " dependencies";
}
```

---

## 4. 任务执行管理

### 4.1 CompletePendingTask: 完成任务

```cpp
void TaskManager::CompletePendingTask(
    const TaskID &task_id,
    const rpc::PushTaskReply &reply,
    const rpc::Address &actor_address,
    bool is_application_level_error) {
  
  RAY_LOG(DEBUG) << "Completing task " << task_id;
  
  TaskSpecification spec;
  std::vector<ObjectID> task_deps;
  bool release_lineage = true;
  
  {
    absl::MutexLock lock(&mu_);
    
    // 1. 查找任务条目
    auto it = submissible_tasks_.find(task_id);
    if (it == submissible_tasks_.end()) {
      RAY_LOG(WARNING) << "Task " << task_id << " not found";
      return;
    }
    
    auto &task_entry = it->second;
    spec = task_entry.spec_;
    
    // 2. 更新任务状态
    if (is_application_level_error) {
      SetTaskStatus(task_entry, rpc::TaskStatus::FAILED);
    } else {
      SetTaskStatus(task_entry, rpc::TaskStatus::FINISHED);
    }
    
    // 3. 减少待处理任务计数
    if (task_entry.IsPending()) {
      num_pending_tasks_--;
    }
    
    // 4. 收集依赖对象
    CollectTaskDependencies(spec, &task_deps);
    
    // 5. 处理返回对象
    for (size_t i = 0; i < spec.NumReturns(); i++) {
      const auto &return_id = spec.ReturnId(i);
      
      // 检查返回对象是否在 reply 中
      if (i < reply.return_objects_size()) {
        const auto &return_object = reply.return_objects(i);
        
        // 将对象存储到内存
        HandleReturnObject(return_id, return_object, task_entry);
      }
    }
    
    // 6. 决定是否保留谱系
    if (ShouldRetainLineage(task_entry, reply)) {
      release_lineage = false;
      UpdateLineageFootprint(task_entry);
    } else {
      // 可以删除任务条目
      submissible_tasks_.erase(it);
    }
  }
  
  // 7. 释放依赖对象的引用（无锁）
  if (release_lineage) {
    RemoveTaskReferences(spec, task_deps);
  }
  
  RAY_LOG(DEBUG) << "Task " << task_id << " completed successfully";
}
```

**任务状态转换**:

```
任务状态转换图

NIL (初始状态)
  ↓
PENDING_ARGS_AVAIL (等待参数就绪)
  ↓
SUBMITTED_TO_WORKER (已提交到 Worker)
  ↓
RUNNING (正在执行)
  ↓
FINISHED (成功完成) / FAILED (执行失败)

重试流程:
FAILED → PENDING_ARGS_AVAIL (如果还有重试次数)
```

### 4.2 HandleReturnObject: 处理返回对象

```cpp
void TaskManager::HandleReturnObject(
    const ObjectID &object_id,
    const rpc::ReturnObject &return_object,
    TaskEntry &task_entry) {
  
  // 1. 检查对象是否在 Plasma
  if (return_object.in_plasma()) {
    RAY_LOG(DEBUG) << "Return object " << object_id << " is in plasma";
    // 对象已在 Plasma，只需记录位置
    return;
  }
  
  // 2. 从 reply 中获取对象数据
  const auto &data = return_object.data();
  const auto &metadata = return_object.metadata();
  
  // 3. 创建 RayObject
  std::shared_ptr<LocalMemoryBuffer> data_buffer;
  if (!data.empty()) {
    data_buffer = std::make_shared<LocalMemoryBuffer>(
        reinterpret_cast<uint8_t *>(const_cast<char *>(data.data())),
        data.size(),
        /*copy_data=*/true);
  }
  
  std::shared_ptr<LocalMemoryBuffer> metadata_buffer;
  if (!metadata.empty()) {
    metadata_buffer = std::make_shared<LocalMemoryBuffer>(
        reinterpret_cast<uint8_t *>(const_cast<char *>(metadata.data())),
        metadata.size(),
        /*copy_data=*/true);
  }
  
  RayObject ray_object(data_buffer, metadata_buffer, 
                       /*nested_refs=*/std::vector<rpc::ObjectReference>());
  
  // 4. 存储到内存存储
  bool stored = memory_store_.Put(ray_object, object_id);
  if (!stored) {
    RAY_LOG(WARNING) << "Failed to store return object " << object_id;
  }
  
  // 5. 处理嵌套对象引用
  if (return_object.nested_inlined_refs_size() > 0) {
    for (const auto &nested_ref : return_object.nested_inlined_refs()) {
      ObjectID nested_id = ObjectID::FromBinary(nested_ref.object_id());
      reference_counter_.AddNestedObjectIds(object_id, {nested_id});
    }
  }
}
```

---

## 5. 任务重试机制

### 5.1 PendingTaskFailed: 任务失败处理

```cpp
bool TaskManager::PendingTaskFailed(
    const TaskID &task_id,
    rpc::ErrorType error_type,
    const Status *status,
    const rpc::RayErrorInfo *ray_error_info) {
  
  RAY_LOG(INFO) << "Task " << task_id << " failed with error: " 
                << rpc::ErrorType_Name(error_type);
  
  const rpc::RayErrorInfo &error_info = 
      ray_error_info ? *ray_error_info : rpc::RayErrorInfo();
  
  TaskSpecification spec;
  bool will_retry = false;
  int32_t num_retries_left = 0;
  int32_t num_oom_retries_left = 0;
  bool task_failed_due_to_oom = 
      (error_info.error_type() == rpc::ErrorType::OUT_OF_MEMORY);
  
  {
    absl::MutexLock lock(&mu_);
    
    // 1. 查找任务
    auto it = submissible_tasks_.find(task_id);
    if (it == submissible_tasks_.end()) {
      RAY_LOG(WARNING) << "Task " << task_id << " not found";
      return false;
    }
    
    auto &task_entry = it->second;
    spec = task_entry.spec_;
    num_retries_left = task_entry.num_retries_left_;
    num_oom_retries_left = task_entry.num_oom_retries_left_;
    
    // 2. 决定是否重试 - OOM 场景
    if (task_failed_due_to_oom) {
      if (num_oom_retries_left > 0) {
        will_retry = true;
        task_entry.num_oom_retries_left_--;
      } else if (num_oom_retries_left == -1) {
        // -1 表示无限重试
        will_retry = true;
      }
    } 
    // 3. 决定是否重试 - 其他失败场景
    else {
      // 检查是否是节点被抢占
      bool is_preempted = false;
      if (error_info.error_type() == rpc::ErrorType::NODE_DIED) {
        const auto node_info = gcs_client_->Nodes().Get(
            task_entry.GetNodeId(), /*filter_dead_nodes=*/false);
        is_preempted = node_info != nullptr && 
                       node_info->has_death_info() &&
                       node_info->death_info().reason() == 
                           rpc::NodeDeathInfo::AUTOSCALER_DRAIN_PREEMPTED;
      }
      
      // 节点抢占不计入重试次数
      if (num_retries_left > 0 || 
          (is_preempted && task_entry.spec_.IsRetriable())) {
        will_retry = true;
        if (is_preempted) {
          RAY_LOG(INFO) << "Task " << task_id 
                        << " failed due to node preemption, not counting against retries";
        } else {
          task_entry.num_retries_left_--;
        }
      } else if (num_retries_left == -1) {
        will_retry = true;
      }
    }
    
    // 4. 更新重试计数
    num_retries_left = task_entry.num_retries_left_;
    num_oom_retries_left = task_entry.num_oom_retries_left_;
    
    // 5. 如果决定重试，更新任务状态
    if (will_retry) {
      // 记录旧尝试失败
      SetTaskStatus(task_entry, rpc::TaskStatus::FAILED,
                    worker::TaskStatusEvent::TaskStateUpdate(error_info));
      
      // 标记重试
      task_entry.MarkRetry();
      
      // 记录新尝试状态
      SetTaskStatus(task_entry, rpc::TaskStatus::PENDING_ARGS_AVAIL,
                    std::nullopt, /*include_task_info=*/true,
                    task_entry.spec_.AttemptNumber() + 1);
    }
  }
  
  // 6. 日志记录
  std::string num_retries_left_str = 
      num_retries_left == -1 ? "infinite" : std::to_string(num_retries_left);
  RAY_LOG(INFO) << "Task " << spec.TaskId() 
                << " retries left: " << num_retries_left_str
                << ", OOM retries left: " << num_oom_retries_left
                << ", task failed due to OOM: " << task_failed_due_to_oom;
  
  // 7. 执行重试回调（无锁）
  if (will_retry) {
    RAY_LOG(INFO) << "Attempting to resubmit task " << spec.TaskId()
                  << " for attempt number: " << spec.AttemptNumber();
    
    // 计算延迟时间
    int32_t delay_ms = task_failed_due_to_oom
        ? ExponentialBackoff::GetBackoffMs(
              spec.AttemptNumber(),
              RayConfig::instance().task_oom_retry_delay_base_ms())
        : RayConfig::instance().task_retry_delay_ms();
    
    // 异步重试
    async_retry_task_callback_(spec, delay_ms);
    return true;
  } else {
    RAY_LOG(INFO) << "No retries left for task " << spec.TaskId()
                  << ", not going to resubmit.";
    return false;
  }
}
```

**重试策略**:

```
重试决策流程

任务失败
  ↓
检查失败类型
  ↓
├─ OOM 失败
│   ├─ num_oom_retries_left > 0  → 重试 (减计数)
│   ├─ num_oom_retries_left == -1 → 重试 (无限)
│   └─ num_oom_retries_left == 0  → 不重试
│
└─ 其他失败
    ├─ 节点抢占 && IsRetriable → 重试 (不减计数)
    ├─ num_retries_left > 0     → 重试 (减计数)
    ├─ num_retries_left == -1    → 重试 (无限)
    └─ num_retries_left == 0     → 不重试

重试延迟计算:
- OOM: 指数退避 (base_ms * 2^attempt)
- 其他: 固定延迟 (task_retry_delay_ms)
```

### 5.2 ResubmitTaskIfLost: 对象丢失时重新提交任务

```cpp
std::optional<rpc::ErrorType> TaskManager::ResubmitTaskIfLost(
    const ObjectID &object_id) {
  
  RAY_LOG(DEBUG) << "Checking if task for lost object " << object_id 
                 << " should be resubmitted";
  
  TaskSpecification spec;
  std::vector<ObjectID> task_deps;
  bool should_queue_generator_resubmit = false;
  
  {
    absl::MutexLock lock(&mu_);
    
    // 1. 查找生成该对象的任务
    TaskID task_id = object_id.TaskId();
    auto it = submissible_tasks_.find(task_id);
    
    if (it == submissible_tasks_.end()) {
      RAY_LOG(WARNING) << "Task " << task_id << " not found for lost object";
      return rpc::ErrorType::OBJECT_LOST;
    }
    
    auto &task_entry = it->second;
    
    // 2. 检查任务是否可以重建
    if (!task_entry.spec_.IsRetriable()) {
      RAY_LOG(WARNING) << "Task " << task_id << " is not retriable";
      return rpc::ErrorType::OBJECT_UNRECONSTRUCTABLE;
    }
    
    // 3. 检查是否是流式生成器任务
    if (task_entry.spec_.IsStreamingGenerator()) {
      should_queue_generator_resubmit = true;
      spec = task_entry.spec_;
    } else {
      // 4. 设置任务状态为重新提交
      SetupTaskEntryForResubmit(task_entry);
      spec = task_entry.spec_;
      CollectTaskDependencies(spec, &task_deps);
    }
  }
  
  // 5. 处理流式生成器重新提交
  if (should_queue_generator_resubmit) {
    return queue_generator_resubmit_(spec)
               ? std::nullopt
               : std::make_optional(rpc::ErrorType::TASK_CANCELLED);
  }
  
  // 6. 更新依赖引用
  UpdateReferencesForResubmit(spec, &task_deps);
  
  // 7. 异步重新提交任务
  RAY_LOG(INFO) << "Resubmitting task for lost object, attempt #"
                << spec.AttemptNumber() << ": " << spec.DebugString();
  async_retry_task_callback_(spec, /*delay_ms=*/0);
  
  return std::nullopt;
}
```

### 5.3 SetupTaskEntryForResubmit: 设置任务重新提交

```cpp
void TaskManager::SetupTaskEntryForResubmit(TaskEntry &task_entry) {
  // 1. 标记为重试
  task_entry.MarkRetry();
  
  // 2. 更新任务状态
  SetTaskStatus(task_entry,
                rpc::TaskStatus::PENDING_ARGS_AVAIL,
                std::nullopt,
                /*include_task_info=*/true,
                task_entry.spec_.AttemptNumber() + 1);
  
  // 3. 增加待处理任务计数
  num_pending_tasks_++;
  
  // 4. 更新谱系占用空间
  total_lineage_footprint_bytes_ -= task_entry.lineage_footprint_bytes_;
  task_entry.lineage_footprint_bytes_ = 0;
  
  // 5. 减少重试计数
  if (task_entry.num_retries_left_ > 0) {
    task_entry.num_retries_left_--;
  } else {
    RAY_CHECK(task_entry.num_retries_left_ == -1);
  }
}
```

---

## 6. 任务依赖管理

### 6.1 依赖收集

```cpp
void TaskManager::CollectTaskDependencies(
    const TaskSpecification &spec,
    std::vector<ObjectID> *task_deps) {
  
  task_deps->reserve(spec.NumArgs());
  
  // 1. 收集参数依赖
  for (size_t i = 0; i < spec.NumArgs(); i++) {
    if (spec.ArgByRef(i)) {
      // 直接引用的对象
      task_deps->push_back(spec.ArgId(i));
    } else {
      // 内联对象中的嵌套引用
      for (const auto &nested_ref : spec.ArgInlinedRefs(i)) {
        task_deps->push_back(ObjectID::FromBinary(nested_ref.object_id()));
      }
    }
  }
  
  // 2. 收集执行依赖
  for (const auto &exec_dep : spec.ExecutionDependencies()) {
    task_deps->push_back(exec_dep);
  }
  
  // 3. 去重
  std::sort(task_deps->begin(), task_deps->end());
  task_deps->erase(
      std::unique(task_deps->begin(), task_deps->end()),
      task_deps->end());
}
```

### 6.2 依赖引用更新

```cpp
void TaskManager::UpdateReferencesForResubmit(
    const TaskSpecification &spec,
    std::vector<ObjectID> *task_deps) {
  
  task_deps->reserve(spec.NumArgs());
  
  // 1. 收集所有依赖
  CollectTaskDependencies(spec, task_deps);
  
  // 2. 为每个依赖添加本地引用
  for (const auto &obj_id : *task_deps) {
    // 添加引用以防止依赖对象被 GC
    reference_counter_.AddLocalReference(obj_id, spec.CallSiteString());
  }
  
  RAY_LOG(DEBUG) << "Updated references for resubmit of task " 
                 << spec.TaskId() << ", " << task_deps->size() 
                 << " dependencies";
}
```

### 6.3 依赖引用移除

```cpp
void TaskManager::RemoveTaskReferences(
    const TaskSpecification &spec,
    const std::vector<ObjectID> &task_deps) {
  
  // 移除所有依赖对象的本地引用
  for (const auto &obj_id : task_deps) {
    reference_counter_.RemoveLocalReference(obj_id);
  }
  
  RAY_LOG(DEBUG) << "Removed references for task " << spec.TaskId();
}
```

---

## 7. 流式生成器任务管理

### 7.1 ObjectRefStream 实现

流式生成器任务产生一系列中间结果，ObjectRefStream 管理这些结果的生命周期。

```cpp
// 插入对象到流
bool ObjectRefStream::InsertToStream(
    const ObjectID &object_id, 
    int64_t item_index) {
  
  // 1. 检查是否已经消费
  if (IsObjectConsumed(item_index)) {
    RAY_LOG(DEBUG) << "Object at index " << item_index << " already consumed";
    return false;
  }
  
  // 2. 检查是否已经写入
  if (refs_written_to_stream_.count(object_id) > 0) {
    RAY_LOG(DEBUG) << "Object " << object_id << " already in stream";
    return false;
  }
  
  // 3. 写入流
  refs_written_to_stream_.insert(object_id);
  max_index_seen_ = std::max(max_index_seen_, item_index);
  total_num_object_written_++;
  
  // 4. 从临时持有集合中移除（如果存在）
  temporarily_owned_refs_.erase(object_id);
  
  RAY_LOG(DEBUG) << "Inserted object " << object_id 
                 << " at index " << item_index << " to stream";
  return true;
}
```

### 7.2 读取流式对象

```cpp
Status ObjectRefStream::TryReadNextItem(ObjectID *object_id_out) {
  // 1. 检查是否已到达流末尾
  if (IsFinished()) {
    return Status::KeyError("End of stream");
  }
  
  // 2. 获取下一个对象 ID
  ObjectID next_object_id = GetObjectRefAtIndex(next_index_);
  
  // 3. 检查对象是否已经写入
  if (refs_written_to_stream_.count(next_object_id) == 0) {
    // 对象尚未写入，返回 Nil
    *object_id_out = ObjectID::Nil();
    return Status::OK();
  }
  
  // 4. 返回对象并推进索引
  *object_id_out = next_object_id;
  next_index_++;
  total_num_object_consumed_++;
  
  RAY_LOG(DEBUG) << "Read object " << *object_id_out 
                 << " from stream at index " << (next_index_ - 1);
  return Status::OK();
}
```

### 7.3 标记流结束

```cpp
void ObjectRefStream::MarkEndOfStream(
    int64_t item_index,
    ObjectID *object_id_in_last_index) {
  
  // 1. 计算实际的 EOF 索引
  // EOF 索引是 max(item_index, next_index_) 确保不会比已消费的索引小
  end_of_stream_index_ = std::max(item_index, next_index_);
  
  // 2. 获取 EOF 位置的对象 ID
  ObjectID eof_object_id = GetObjectRefAtIndex(end_of_stream_index_);
  
  // 3. 如果 EOF 对象尚未写入，标记为写入
  if (refs_written_to_stream_.count(eof_object_id) == 0) {
    refs_written_to_stream_.insert(eof_object_id);
    *object_id_in_last_index = eof_object_id;
  } else {
    *object_id_in_last_index = ObjectID::Nil();
  }
  
  RAY_LOG(DEBUG) << "Marked end of stream at index " << end_of_stream_index_;
}
```

---

## 8. 任务状态追踪

### 8.1 SetTaskStatus: 设置任务状态

```cpp
void TaskManager::SetTaskStatus(
    TaskEntry &task_entry,
    rpc::TaskStatus status,
    const std::optional<const worker::TaskStatusEvent::TaskStateUpdate> &state_update,
    bool include_task_info,
    int64_t attempt_number) {
  
  // 1. 更新状态
  task_entry.status_ = status;
  
  // 2. 创建任务状态事件
  auto task_event = worker::TaskStatusEvent::TaskStatusEventBuilder()
      .SetTaskID(task_entry.spec_.TaskId())
      .SetJobID(task_entry.spec_.JobId())
      .SetAttemptNumber(attempt_number != -1 ? attempt_number 
                                              : task_entry.spec_.AttemptNumber())
      .SetStatus(status)
      .Build();
  
  // 3. 添加状态更新信息
  if (state_update.has_value()) {
    task_event.SetStateUpdate(*state_update);
  }
  
  // 4. 添加任务规格信息（首次提交时）
  if (include_task_info) {
    task_event.SetTaskInfo(
        task_entry.spec_.FunctionDescriptor(),
        task_entry.spec_.GetRequiredResources(),
        task_entry.spec_.GetRequiredPlacementResources());
  }
  
  // 5. 报告事件到 TaskEventBuffer
  task_event_buffer_.AddTaskEvent(std::move(task_event));
  
  // 6. 更新统计指标
  UpdateTaskStatusCounter(task_entry, status);
  
  RAY_LOG(DEBUG) << "Task " << task_entry.spec_.TaskId() 
                 << " status changed to " << rpc::TaskStatus_Name(status);
}
```

### 8.2 任务统计

```cpp
void TaskManager::UpdateTaskStatusCounter(
    const TaskEntry &task_entry,
    rpc::TaskStatus status) {
  
  // 构建统计键
  std::string func_name = task_entry.spec_.FunctionDescriptor()->ToString();
  bool is_actor_task = task_entry.spec_.IsActorTask();
  
  auto counter_key = std::make_tuple(func_name, status, is_actor_task);
  
  // 更新计数器
  task_status_counter_.Increment(counter_key);
  
  // 报告到 metrics
  if (status == rpc::TaskStatus::FINISHED) {
    metrics::tasks_finished.Record(1);
  } else if (status == rpc::TaskStatus::FAILED) {
    metrics::tasks_failed.Record(1);
  }
}
```

---

## 9. 谱系管理（Lineage Management）

### 9.1 谱系足迹计算

Ray 保留任务谱系用于对象重建，但需要限制内存占用。

```cpp
void TaskManager::UpdateLineageFootprint(TaskEntry &task_entry) {
  // 1. 计算任务规格大小
  int64_t task_spec_size = task_entry.spec_.GetMessage().ByteSizeLong();
  
  // 2. 更新任务的谱系足迹
  task_entry.lineage_footprint_bytes_ = task_spec_size;
  
  // 3. 更新总谱系足迹
  total_lineage_footprint_bytes_ += task_spec_size;
  
  RAY_LOG(DEBUG) << "Task " << task_entry.spec_.TaskId() 
                 << " lineage footprint: " << task_spec_size 
                 << " bytes, total: " << total_lineage_footprint_bytes_;
}
```

### 9.2 判断是否保留谱系

```cpp
bool TaskManager::ShouldRetainLineage(
    const TaskEntry &task_entry,
    const rpc::PushTaskReply &reply) {
  
  // 1. 检查是否超过最大谱系大小
  if (total_lineage_footprint_bytes_ >= max_lineage_bytes_) {
    RAY_LOG(WARNING) << "Lineage size " << total_lineage_footprint_bytes_
                     << " exceeds limit " << max_lineage_bytes_
                     << ", not retaining for task " << task_entry.spec_.TaskId();
    return false;
  }
  
  // 2. 检查任务是否可重试
  if (!task_entry.spec_.IsRetriable()) {
    return false;
  }
  
  // 3. 检查返回对象是否需要重建能力
  for (size_t i = 0; i < reply.return_objects_size(); i++) {
    const auto &return_object = reply.return_objects(i);
    
    // 如果对象存储在 Plasma，可能需要重建
    if (return_object.in_plasma()) {
      return true;
    }
  }
  
  return false;
}
```

---

## 10. 性能优化策略

### 10.1 批量操作

TaskManager 使用批量操作减少锁竞争：

```cpp
// 批量完成多个任务
void TaskManager::CompletePendingTasks(
    const std::vector<TaskID> &task_ids,
    const std::vector<rpc::PushTaskReply> &replies) {
  
  std::vector<std::pair<TaskSpecification, std::vector<ObjectID>>> tasks_to_cleanup;
  
  {
    absl::MutexLock lock(&mu_);
    
    // 在锁内批量处理
    for (size_t i = 0; i < task_ids.size(); i++) {
      auto it = submissible_tasks_.find(task_ids[i]);
      if (it != submissible_tasks_.end()) {
        auto &task_entry = it->second;
        
        // 处理任务完成逻辑
        ProcessTaskCompletion(task_entry, replies[i], tasks_to_cleanup);
      }
    }
  }
  
  // 在锁外清理引用
  for (const auto &[spec, deps] : tasks_to_cleanup) {
    RemoveTaskReferences(spec, deps);
  }
}
```

### 10.2 异步回调

避免在持锁时执行耗时操作：

```cpp
void TaskManager::ProcessTaskWithAsyncCallback(const TaskID &task_id) {
  TaskSpecification spec;
  bool should_retry = false;
  
  {
    absl::MutexLock lock(&mu_);
    
    // 在锁内快速决策
    auto it = submissible_tasks_.find(task_id);
    if (it != submissible_tasks_.end()) {
      spec = it->second.spec_;
      should_retry = ShouldRetryTask(it->second);
    }
  }
  
  // 在锁外执行回调
  if (should_retry) {
    async_retry_task_callback_(spec, /*delay_ms=*/100);
  }
}
```

### 10.3 内存优化

限制任务队列大小和谱系占用：

```cpp
bool TaskManager::CanAddMoreTasks() const {
  absl::MutexLock lock(&mu_);
  
  // 检查待处理任务数量
  if (num_pending_tasks_ >= kMaxPendingTasks) {
    return false;
  }
  
  // 检查谱系占用空间
  if (total_lineage_footprint_bytes_ >= max_lineage_bytes_) {
    return false;
  }
  
  return true;
}
```

---

## 11. 与其他组件的交互

### 11.1 与 ReferenceCounter 的交互

```
TaskManager ←→ ReferenceCounter

任务提交时:
  TaskManager --AddLocalReference--> ReferenceCounter
  (为任务依赖添加引用)

任务完成时:
  TaskManager --RemoveLocalReference--> ReferenceCounter
  (移除任务依赖的引用)

对象丢失时:
  ReferenceCounter --通知--> TaskManager
  TaskManager 决定是否重建任务
```

### 11.2 与 MemoryStore 的交互

```
TaskManager ←→ MemoryStore

任务完成时:
  TaskManager --Put--> MemoryStore
  (存储返回对象)

任务执行时:
  TaskManager --Get--> MemoryStore
  (获取参数对象)
```

### 11.3 与 TaskSubmitter 的交互

```
TaskManager ←→ TaskSubmitter

任务提交:
  CoreWorker --SubmitTask--> TaskSubmitter
  TaskSubmitter --AddPendingTask--> TaskManager

任务重试:
  TaskManager --async_retry_task_callback_--> CoreWorker
  CoreWorker --重新提交--> TaskSubmitter
```

---

## 12. 调试和监控

### 12.1 关键日志

```cpp
// 启用详细日志
RAY_LOG(DEBUG) << "Task " << task_id << " status: " 
               << rpc::TaskStatus_Name(status)
               << ", retries left: " << num_retries_left;

// 任务失败日志
RAY_LOG(ERROR) << "Task " << task_id << " failed: " 
               << error_info.error_message()
               << ", will retry: " << will_retry;
```

### 12.2 Metrics 指标

```cpp
// 任务计数
metrics::tasks_submitted.Record(1);
metrics::tasks_finished.Record(1);
metrics::tasks_failed.Record(1);

// 任务延迟
metrics::task_execution_time_ms.Record(execution_time_ms);

// 重试统计
metrics::task_retries.Record(num_retries);
```

### 12.3 调试技巧

1. **检查任务状态**:
```bash
# 使用 Ray Dashboard 查看任务状态
http://localhost:8265/#/tasks

# 使用 Python API
import ray
ray.init()
print(ray.available_resources())
```

2. **追踪任务谱系**:
```python
# 获取任务调用栈
task_id = ...
stack = ray.get_task_call_stack(task_id)
```

3. **监控重试行为**:
```python
# 设置任务重试次数
@ray.remote(max_retries=3, max_task_retries=3)
def my_task():
    ...
```

---

## 13. 常见问题

### 13.1 任务无限重试

**问题**: 任务一直失败并重试，消耗资源。

**原因**:
- `max_retries=-1` 设置为无限重试
- 任务代码存在 bug 导致始终失败

**解决方案**:
```python
# 设置合理的重试次数
@ray.remote(max_retries=3)
def my_task():
    ...

# 或在任务内部捕获异常
@ray.remote
def my_task():
    try:
        # 任务逻辑
        ...
    except Exception as e:
        # 记录错误但不抛出，避免重试
        logging.error(f"Task failed: {e}")
        return None
```

### 13.2 OOM 重试导致系统不稳定

**问题**: 任务因 OOM 失败后不断重试，但每次都 OOM。

**原因**:
- 任务内存需求超过节点容量
- OOM 重试使用指数退避，但最终还是 OOM

**解决方案**:
```python
# 增加任务的内存资源请求
@ray.remote(memory=8 * 1024 * 1024 * 1024)  # 8GB
def memory_intensive_task():
    ...

# 或限制 OOM 重试次数
# 在 ray.yaml 配置
max_oom_retry: 2
```

### 13.3 任务依赖未就绪导致阻塞

**问题**: 任务依赖的对象一直未就绪，任务无法执行。

**原因**:
- 依赖对象的生产者任务失败
- 对象丢失且无法重建

**诊断**:
```python
# 检查对象状态
object_id = ...
status = ray.get_object_status(object_id)
print(status)  # 查看对象是否存在、是否就绪
```

**解决方案**:
- 设置任务超时: `ray.get(object_id, timeout=60)`
- 检查生产者任务的执行状态
- 确保生产者任务可重试

---

## 14. 源码阅读建议

### 14.1 阅读顺序

1. **基础理解**:
   - `task_manager.h`: 类定义和接口
   - `TaskEntry` 结构体: 任务状态表示

2. **核心流程**:
   - `AddPendingTask`: 任务提交
   - `CompletePendingTask`: 任务完成
   - `PendingTaskFailed`: 任务失败和重试

3. **高级特性**:
   - `ObjectRefStream`: 流式生成器管理
   - `ResubmitTaskIfLost`: 对象重建

4. **辅助功能**:
   - 谱系管理
   - 任务统计
   - 依赖追踪

### 14.2 关键代码位置

- **任务管理核心**: `ray/src/ray/core_worker/task_manager.{h,cc}`
- **任务提交器**: `ray/src/ray/core_worker/task_submission/`
  - `normal_task_submitter.{h,cc}`
  - `actor_task_submitter.{h,cc}`
- **任务事件**: `ray/src/ray/core_worker/task_event_buffer.{h,cc}`

### 14.3 关键数据结构

```cpp
// 任务条目
struct TaskEntry {
  TaskSpecification spec_;
  int32_t num_retries_left_;
  int32_t num_oom_retries_left_;
  rpc::TaskStatus status_;
  std::string node_id_;
  int64_t lineage_footprint_bytes_;
};

// 任务映射
absl::flat_hash_map<TaskID, TaskEntry> submissible_tasks_;

// 流式对象流
class ObjectRefStream {
  int64_t next_index_;
  int64_t end_of_stream_index_;
  absl::flat_hash_set<ObjectID> refs_written_to_stream_;
};
```

---

## 15. 总结

TaskManager 是 Ray Core Worker 的任务管理中枢，它通过精细的状态管理、智能的重试策略和高效的依赖追踪，确保了分布式任务系统的可靠性和性能。

### 核心优势

1. **完整的任务生命周期管理**: 从提交到完成的全过程追踪
2. **智能重试机制**: 针对不同失败场景的差异化重试策略
3. **高效的依赖管理**: 精确的对象引用追踪和清理
4. **流式任务支持**: 完整的流式生成器任务管理
5. **谱系保留**: 支持对象重建的任务谱系管理

### 设计原则

- **最小化锁持有时间**: 关键操作在锁外执行
- **异步回调**: 避免阻塞主流程
- **批量处理**: 减少锁竞争和系统调用
- **内存控制**: 限制任务队列和谱系大小
- **可观测性**: 丰富的日志和 metrics

通过深入理解 TaskManager 的实现，您将能够更好地使用 Ray 的任务系统，诊断任务相关问题，并针对特定场景进行优化。

