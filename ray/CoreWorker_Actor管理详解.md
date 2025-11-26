# Ray Core Worker Actor 管理详解

## 1. 概述

ActorManager 是 Ray Core Worker 中负责 Actor 生命周期管理的核心组件。Actor 是 Ray 中的有状态计算单元，ActorManager 确保 Actor 的创建、调用、状态追踪和故障恢复等操作的正确性和高效性。

### 1.1 核心职责

```
ActorManager 核心职责
├── Actor Handle 管理
│   ├── 注册 Actor Handle
│   ├── 存储 Actor Handle 映射
│   └── 处理 Handle 引用计数
├── 状态订阅
│   ├── 订阅 GCS 中的 Actor 状态
│   ├── 处理状态变更通知
│   └── 更新本地 Actor 状态
├── 命名 Actor 管理
│   ├── 缓存命名 Actor 的映射
│   ├── 从 GCS 获取命名 Actor
│   └── 管理命名 Actor 生命周期
├── 故障处理
│   ├── 检测 Actor 死亡
│   ├── 触发 Actor 重启
│   └── 处理 Actor 不可达
└── Task 路由
    ├── 连接/断开 Actor
    ├── 管理 Actor Task Queue
    └── 处理 Actor 调用
```

### 1.2 关键特性

- **Actor Handle**: 轻量级的 Actor 引用，支持序列化和传递
- **状态订阅**: 通过 GCS PubSub 实时获取 Actor 状态变更
- **命名 Actor**: 支持通过名称查找和访问 Actor
- **故障恢复**: 自动重启和恢复 Actor
- **引用计数**: 精确的 Actor 生命周期管理

---

## 2. ActorManager 核心类结构

### 2.1 类定义

```cpp
// ray/src/ray/core_worker/actor_manager.h

class ActorManager {
 public:
  ActorManager(std::shared_ptr<gcs::GcsClient> gcs_client,
               ActorTaskSubmitterInterface &actor_task_submitter,
               ReferenceCounterInterface &reference_counter);

  // Actor Handle 注册
  ActorID RegisterActorHandle(
      std::unique_ptr<ActorHandle> actor_handle,
      const ObjectID &outer_object_id,
      const std::string &call_site,
      const rpc::Address &caller_address,
      bool add_local_ref,
      bool is_self = false);

  // 添加新的 Actor Handle
  bool AddNewActorHandle(
      std::unique_ptr<ActorHandle> actor_handle,
      const std::string &call_site,
      const rpc::Address &caller_address,
      bool owned);

  // 获取 Actor Handle
  std::shared_ptr<ActorHandle> GetActorHandle(const ActorID &actor_id) const;

  // 获取命名 Actor Handle
  std::pair<std::shared_ptr<const ActorHandle>, Status> GetNamedActorHandle(
      const std::string &name,
      const std::string &ray_namespace,
      const std::string &call_site,
      const rpc::Address &caller_address);

  // Actor 状态订阅
  void SubscribeActorState(const ActorID &actor_id);

  // Actor 死亡处理
  void OnActorKilled(const ActorID &actor_id);

 private:
  // GCS 客户端
  std::shared_ptr<gcs::GcsClient> gcs_client_;

  // Actor 任务提交器
  ActorTaskSubmitterInterface &actor_task_submitter_;

  // 引用计数器
  ReferenceCounterInterface &reference_counter_;

  // Actor Handle 映射 (actor_id -> ActorHandle)
  mutable absl::Mutex mutex_;
  absl::flat_hash_map<ActorID, std::shared_ptr<ActorHandle>> actor_handles_
      ABSL_GUARDED_BY(mutex_);

  // 命名 Actor 缓存 (name -> actor_id)
  mutable absl::Mutex cache_mutex_;
  absl::flat_hash_map<std::string, ActorID> cached_actor_name_to_ids_
      ABSL_GUARDED_BY(cache_mutex_);

  // 订阅的 Actor 状态 (actor_id -> is_killed_or_out_of_scope)
  absl::flat_hash_map<ActorID, bool> subscribed_actors_
      ABSL_GUARDED_BY(cache_mutex_);
};
```

### 2.2 ActorHandle 类

```cpp
// ray/src/ray/core_worker/actor_handle.h

class ActorHandle {
 public:
  ActorHandle(
      ActorID actor_id,
      TaskID actor_creation_task_id,
      rpc::Address owner_address,
      JobID job_id,
      ObjectID actor_cursor,
      Language actor_language,
      FunctionDescriptor actor_creation_task_function_descriptor,
      std::string extension_data,
      int64_t max_task_retries,
      std::string name,
      std::string ray_namespace,
      int32_t max_pending_calls,
      bool execute_out_of_order);

  // Actor 标识
  const ActorID &GetActorID() const { return actor_id_; }
  const TaskID &ActorCreationTaskID() const { return actor_creation_task_id_; }

  // Actor 配置
  int64_t MaxTaskRetries() const { return max_task_retries_; }
  int32_t MaxPendingCalls() const { return max_pending_calls_; }
  bool AllowOutOfOrderExecution() const { return execute_out_of_order_; }

  // Actor 名称
  const std::string &Name() const { return name_; }
  const std::string &Namespace() const { return ray_namespace_; }

  // 序列化
  void Serialize(std::string *output) const;
  static std::unique_ptr<ActorHandle> Deserialize(const std::string &data);

 private:
  // Actor ID
  ActorID actor_id_;

  // 创建任务 ID
  TaskID actor_creation_task_id_;

  // Owner 地址
  rpc::Address owner_address_;

  // Actor 游标（用于任务排序）
  ObjectID actor_cursor_;

  // 配置参数
  int64_t max_task_retries_;
  int32_t max_pending_calls_;
  bool execute_out_of_order_;

  // 命名信息
  std::string name_;
  std::string ray_namespace_;

  // 语言和函数描述符
  Language actor_language_;
  FunctionDescriptor actor_creation_task_function_descriptor_;
};
```

---

## 3. Actor 创建流程

### 3.1 Actor 创建概览

```
Actor 创建完整流程
┌─────────────┐
│ Application │
└──────┬──────┘
       │ ray.remote(MyActor).remote()
       ↓
┌────────────────┐
│  CoreWorker    │
│ (Caller)       │
└────┬───────────┘
     │ 1. CreateActor()
     ↓
┌──────────────────┐
│ ActorCreator     │ 2. 创建 ActorCreationTask
└────┬─────────────┘
     │
     ↓
┌──────────────────┐
│ GCS ActorManager │ 3. 注册 Actor 并分配资源
└────┬─────────────┘
     │
     ↓
┌──────────────────┐
│ Raylet           │ 4. 调度 Actor 创建任务
└────┬─────────────┘
     │
     ↓
┌──────────────────┐
│ CoreWorker       │ 5. 执行 Actor 创建任务
│ (Actor进程)      │
└────┬─────────────┘
     │ 6. 通知 Raylet 创建完成
     ↓
┌──────────────────┐
│ GCS              │ 7. 发布 Actor ALIVE 事件
└────┬─────────────┘
     │ 8. PubSub 通知所有订阅者
     ↓
┌──────────────────┐
│ ActorManager     │ 9. 连接 Actor，准备接收任务
└──────────────────┘
```

### 3.2 ActorManager::AddNewActorHandle

```cpp
// ray/src/ray/core_worker/actor_manager.cc

bool ActorManager::AddNewActorHandle(
    std::unique_ptr<ActorHandle> actor_handle,
    const std::string &call_site,
    const rpc::Address &caller_address,
    bool owned) {
  
  const ActorID actor_id = actor_handle->GetActorID();
  const ObjectID actor_creation_return_id = 
      ObjectID::ForActorHandle(actor_id);
  
  RAY_LOG(DEBUG) << "Adding new actor handle for actor " << actor_id
                 << ", owned=" << owned;
  
  // 调用内部添加方法
  return AddActorHandle(std::move(actor_handle),
                        call_site,
                        caller_address,
                        actor_id,
                        actor_creation_return_id,
                        /*add_local_ref=*/true,
                        /*is_self=*/false,
                        owned);
}
```

### 3.3 AddActorHandle: 内部添加逻辑

```cpp
bool ActorManager::AddActorHandle(
    std::unique_ptr<ActorHandle> actor_handle,
    const std::string &call_site,
    const rpc::Address &caller_address,
    const ActorID &actor_id,
    const ObjectID &actor_creation_return_id,
    bool add_local_ref,
    bool is_self,
    bool owned) {
  
  // 1. 添加引用计数（如果需要）
  if (add_local_ref) {
    reference_counter_.AddLocalReference(actor_creation_return_id, call_site);
  }
  
  // 2. 在任务提交器中添加 Actor 队列
  actor_task_submitter_.AddActorQueueIfNotExists(
      actor_id,
      actor_handle->MaxPendingCalls(),
      actor_handle->AllowOutOfOrderExecution(),
      /*fail_if_actor_unreachable=*/actor_handle->MaxTaskRetries() == 0,
      owned);
  
  // 3. 添加到 Handle 映射
  bool inserted = false;
  {
    absl::MutexLock lock(&mutex_);
    inserted = actor_handles_.emplace(actor_id, std::move(actor_handle)).second;
  }
  
  // 4. 如果是当前 Actor 的 Handle（is_self），直接连接
  if (is_self) {
    // 当前 Actor 不需要从 GCS 订阅状态
    actor_task_submitter_.ConnectActor(
        actor_id, caller_address, /*num_restarts=*/0);
  }
  
  // 5. 如果拥有该 Actor，注册 out-of-scope 回调
  if (inserted && owned) {
    RAY_CHECK(reference_counter_.AddObjectOutOfScopeOrFreedCallback(
        actor_creation_return_id,
        [this, actor_id](const ObjectID &object_id) {
          // Actor Handle 超出作用域时标记为已杀死
          MarkActorKilledOrOutOfScope(GetActorHandle(actor_id));
        }));
  }
  
  RAY_LOG(DEBUG) << "Actor handle added: " << actor_id 
                 << ", inserted=" << inserted;
  return inserted;
}
```

---

## 4. Actor Handle 管理

### 4.1 RegisterActorHandle: 注册 Actor Handle

当 Actor Handle 通过任务参数或返回值传递时调用：

```cpp
ActorID ActorManager::RegisterActorHandle(
    std::unique_ptr<ActorHandle> actor_handle,
    const ObjectID &outer_object_id,
    const std::string &call_site,
    const rpc::Address &caller_address,
    bool add_local_ref,
    bool is_self) {
  
  const ActorID actor_id = actor_handle->GetActorID();
  const ObjectID actor_creation_return_id = 
      ObjectID::ForActorHandle(actor_id);
  
  RAY_LOG(DEBUG) << "Registering actor handle: " << actor_id
                 << ", add_local_ref=" << add_local_ref;
  
  // 检查是否已存在
  bool already_exists = false;
  {
    absl::MutexLock lock(&mutex_);
    already_exists = actor_handles_.count(actor_id) > 0;
  }
  
  // 如果不存在，需要订阅 Actor 状态
  if (!already_exists) {
    SubscribeActorState(actor_id);
  }
  
  // 添加 Handle
  AddActorHandle(std::move(actor_handle),
                 call_site,
                 caller_address,
                 actor_id,
                 actor_creation_return_id,
                 add_local_ref,
                 is_self,
                 /*owned=*/false);  // 传递的 Handle 不是 owned
  
  return actor_id;
}
```

### 4.2 GetActorHandle: 获取 Actor Handle

```cpp
std::shared_ptr<ActorHandle> ActorManager::GetActorHandle(
    const ActorID &actor_id) const {
  
  absl::MutexLock lock(&mutex_);
  
  auto it = actor_handles_.find(actor_id);
  if (it == actor_handles_.end()) {
    return nullptr;
  }
  
  return it->second;
}
```

### 4.3 CheckActorHandleExists: 检查 Handle 是否存在

```cpp
bool ActorManager::CheckActorHandleExists(const ActorID &actor_id) {
  absl::MutexLock lock(&mutex_);
  return actor_handles_.count(actor_id) > 0;
}
```

---

## 5. 命名 Actor 管理

### 5.1 GetNamedActorHandle: 获取命名 Actor

```cpp
std::pair<std::shared_ptr<const ActorHandle>, Status>
ActorManager::GetNamedActorHandle(
    const std::string &name,
    const std::string &ray_namespace,
    const std::string &call_site,
    const rpc::Address &caller_address) {
  
  RAY_LOG(DEBUG) << "Getting named actor: " << name 
                 << ", namespace: " << ray_namespace;
  
  // 1. 构建完整名称
  std::string full_name = ray_namespace + "/" + name;
  
  // 2. 检查本地缓存
  ActorID actor_id;
  {
    absl::MutexLock lock(&cache_mutex_);
    auto it = cached_actor_name_to_ids_.find(full_name);
    if (it != cached_actor_name_to_ids_.end()) {
      actor_id = it->second;
      RAY_LOG(DEBUG) << "Found actor in cache: " << actor_id;
    }
  }
  
  // 3. 如果缓存中存在，直接返回
  if (!actor_id.IsNil()) {
    auto handle = GetActorHandle(actor_id);
    if (handle != nullptr) {
      return {handle, Status::OK()};
    }
  }
  
  // 4. 从 GCS 获取命名 Actor
  auto status = gcs_client_->Actors().AsyncGetByName(
      name,
      ray_namespace,
      [this, name, ray_namespace, call_site, caller_address, full_name](
          Status status,
          const std::optional<rpc::ActorTableData> &actor_data_opt) {
        
        if (!status.ok()) {
          RAY_LOG(WARNING) << "Failed to get named actor from GCS: " 
                          << status.message();
          return;
        }
        
        if (!actor_data_opt.has_value()) {
          RAY_LOG(WARNING) << "Named actor not found: " << full_name;
          return;
        }
        
        const auto &actor_data = *actor_data_opt;
        ActorID actor_id = ActorID::FromBinary(actor_data.actor_id());
        
        // 5. 创建 Actor Handle
        std::unique_ptr<ActorHandle> actor_handle = CreateActorHandleFromActorData(
            actor_data, name, ray_namespace);
        
        // 6. 添加到本地缓存
        {
          absl::MutexLock lock(&cache_mutex_);
          cached_actor_name_to_ids_[full_name] = actor_id;
        }
        
        // 7. 订阅 Actor 状态
        SubscribeActorState(actor_id);
        
        // 8. 添加 Actor Handle
        AddNewActorHandle(std::move(actor_handle),
                         call_site,
                         caller_address,
                         /*owned=*/false);
      });
  
  // 等待异步操作完成...
  // （实际实现中使用 promise/future 或回调机制）
  
  return {GetActorHandle(actor_id), Status::OK()};
}
```

### 5.2 缓存管理

```cpp
void ActorManager::CacheNamedActor(
    const std::string &full_name,
    const ActorID &actor_id) {
  
  absl::MutexLock lock(&cache_mutex_);
  cached_actor_name_to_ids_[full_name] = actor_id;
  
  RAY_LOG(DEBUG) << "Cached named actor: " << full_name 
                 << " -> " << actor_id;
}
```

---

## 6. Actor 状态订阅

### 6.1 SubscribeActorState: 订阅 Actor 状态

```cpp
void ActorManager::SubscribeActorState(const ActorID &actor_id) {
  RAY_LOG(DEBUG) << "Subscribing to actor state: " << actor_id;
  
  // 检查是否已订阅
  {
    absl::MutexLock lock(&cache_mutex_);
    if (subscribed_actors_.count(actor_id) > 0) {
      RAY_LOG(DEBUG) << "Actor already subscribed: " << actor_id;
      return;
    }
    
    // 标记为已订阅（初始状态：未杀死）
    subscribed_actors_[actor_id] = false;
  }
  
  // 订阅 GCS 中的 Actor 状态更新
  auto status = gcs_client_->Actors().AsyncSubscribe(
      actor_id,
      [this, actor_id](const rpc::ActorTableData &actor_data) {
        // 状态更新回调
        HandleActorStateNotification(actor_id, actor_data);
      });
  
  if (!status.ok()) {
    RAY_LOG(ERROR) << "Failed to subscribe actor state: " << actor_id
                   << ", status: " << status.message();
    
    // 移除订阅标记
    absl::MutexLock lock(&cache_mutex_);
    subscribed_actors_.erase(actor_id);
  }
}
```

### 6.2 HandleActorStateNotification: 处理状态通知

```cpp
void ActorManager::HandleActorStateNotification(
    const ActorID &actor_id,
    const rpc::ActorTableData &actor_data) {
  
  const auto &actor_state = rpc::ActorTableData::ActorState_Name(actor_data.state());
  const auto worker_id = WorkerID::FromBinary(actor_data.address().worker_id());
  const auto node_id = NodeID::FromBinary(actor_data.address().node_id());
  
  RAY_LOG(INFO) << "Received notification on actor " << actor_id
                << ", state: " << actor_state
                << ", worker: " << worker_id
                << ", node: " << node_id
                << ", num_restarts: " << actor_data.num_restarts()
                << ", death_cause: " << gcs::GetActorDeathCauseString(actor_data.death_cause());
  
  // 处理抢占状态
  if (actor_data.preempted()) {
    actor_task_submitter_.SetPreempted(actor_id);
  }
  
  // 根据状态执行不同操作
  switch (actor_data.state()) {
    case rpc::ActorTableData::RESTARTING:
      // Actor 正在重启
      RAY_LOG(INFO) << "Actor " << actor_id << " is restarting";
      actor_task_submitter_.DisconnectActor(
          actor_id,
          actor_data.num_restarts(),
          /*dead=*/false,
          actor_data.death_cause(),
          /*is_restartable=*/true);
      break;
    
    case rpc::ActorTableData::DEAD:
      // Actor 已死亡
      RAY_LOG(INFO) << "Actor " << actor_id << " is dead";
      OnActorKilled(actor_id);
      actor_task_submitter_.DisconnectActor(
          actor_id,
          actor_data.num_restarts(),
          /*dead=*/true,
          actor_data.death_cause(),
          gcs::IsActorRestartable(actor_data));
      // 注意：不能在此删除 actor_handle，因为客户端仍可能提交任务到死亡的 Actor
      break;
    
    case rpc::ActorTableData::ALIVE:
      // Actor 已准备就绪
      RAY_LOG(INFO) << "Actor " << actor_id << " is alive";
      actor_task_submitter_.ConnectActor(
          actor_id, actor_data.address(), actor_data.num_restarts());
      break;
    
    default:
      // Actor 正在创建中，忽略
      RAY_LOG(DEBUG) << "Actor " << actor_id << " is being created";
      break;
  }
}
```

---

## 7. Actor 故障处理

### 7.1 OnActorKilled: Actor 死亡处理

```cpp
void ActorManager::OnActorKilled(const ActorID &actor_id) {
  RAY_LOG(INFO) << "Marking actor as killed: " << actor_id;
  
  // 获取 Actor Handle
  auto actor_handle = GetActorHandle(actor_id);
  if (actor_handle == nullptr) {
    RAY_LOG(WARNING) << "Actor handle not found: " << actor_id;
    return;
  }
  
  // 标记为已杀死或超出作用域
  MarkActorKilledOrOutOfScope(actor_handle);
}
```

### 7.2 MarkActorKilledOrOutOfScope: 标记无效

```cpp
void ActorManager::MarkActorKilledOrOutOfScope(
    const std::shared_ptr<ActorHandle> &actor_handle) {
  
  if (actor_handle == nullptr) {
    return;
  }
  
  const ActorID actor_id = actor_handle->GetActorID();
  
  RAY_LOG(INFO) << "Marking actor killed or out of scope: " << actor_id;
  
  // 更新订阅状态
  {
    absl::MutexLock lock(&cache_mutex_);
    auto it = subscribed_actors_.find(actor_id);
    if (it != subscribed_actors_.end()) {
      it->second = true;  // 标记为已杀死
    }
  }
  
  // 通知 ActorTaskSubmitter 该 Actor 不再可用
  // 后续对该 Actor 的任务提交将失败
}
```

### 7.3 IsActorKilledOrOutOfScope: 检查状态

```cpp
bool ActorManager::IsActorKilledOrOutOfScope(const ActorID &actor_id) const {
  absl::MutexLock lock(&cache_mutex_);
  
  auto it = subscribed_actors_.find(actor_id);
  if (it == subscribed_actors_.end()) {
    return false;
  }
  
  return it->second;  // true 表示已杀死或超出作用域
}
```

### 7.4 WaitForActorRefDeleted: 等待引用删除

```cpp
void ActorManager::WaitForActorRefDeleted(
    const ActorID &actor_id,
    std::function<void(const ActorID &)> actor_ref_deleted_callback) {
  
  RAY_LOG(DEBUG) << "Waiting for actor ref to be deleted: " << actor_id;
  
  // GCS actor manager 会在 Actor 创建后等待引用删除
  const ObjectID actor_handle_id = ObjectID::ForActorHandle(actor_id);
  
  // 注册回调，当引用计数为0时触发
  reference_counter_.SetDeleteCallback(
      actor_handle_id,
      [actor_ref_deleted_callback, actor_id](const ObjectID &object_id) {
        RAY_LOG(INFO) << "Actor ref deleted: " << actor_id;
        actor_ref_deleted_callback(actor_id);
      });
}
```

---

## 8. Actor 任务路由

### 8.1 与 ActorTaskSubmitter 的协作

ActorManager 通过 ActorTaskSubmitter 管理 Actor 任务队列：

```
任务提交流程
┌──────────────┐
│ CoreWorker   │
└──────┬───────┘
       │ SubmitActorTask()
       ↓
┌──────────────────┐
│ ActorTaskSubmitter│
└──────┬───────────┘
       │ 1. 查找 Actor 队列
       ↓
┌──────────────────┐
│ ActorTaskQueue   │ 2. 添加任务到队列
└──────┬───────────┘
       │ 3. 如果 Actor 已连接
       ↓
┌──────────────────┐
│ RPC Client       │ 4. 发送 PushTask RPC
└──────┬───────────┘
       │
       ↓
┌──────────────────┐
│ Actor Worker     │ 5. 执行任务
└──────────────────┘
```

### 8.2 ConnectActor: 连接 Actor

当 Actor 变为 ALIVE 状态时调用：

```cpp
// 在 ActorTaskSubmitter 中
void ActorTaskSubmitter::ConnectActor(
    const ActorID &actor_id,
    const rpc::Address &address,
    int64_t num_restarts) {
  
  RAY_LOG(INFO) << "Connecting actor: " << actor_id
                << ", address: " << address.ip_address() << ":" << address.port()
                << ", num_restarts: " << num_restarts;
  
  absl::MutexLock lock(&mu_);
  
  auto it = actor_queues_.find(actor_id);
  if (it == actor_queues_.end()) {
    RAY_LOG(WARNING) << "Actor queue not found: " << actor_id;
    return;
  }
  
  auto &queue = it->second;
  
  // 更新 Actor 地址
  queue.rpc_address = address;
  queue.num_restarts = num_restarts;
  queue.is_connected = true;
  
  // 创建 RPC 客户端
  queue.rpc_client = GetOrCreateRpcClient(address);
  
  // 发送队列中的待处理任务
  SendPendingTasks(actor_id);
}
```

### 8.3 DisconnectActor: 断开 Actor

当 Actor 重启或死亡时调用：

```cpp
void ActorTaskSubmitter::DisconnectActor(
    const ActorID &actor_id,
    int64_t num_restarts,
    bool dead,
    const rpc::RayErrorInfo &death_cause,
    bool is_restartable) {
  
  RAY_LOG(INFO) << "Disconnecting actor: " << actor_id
                << ", dead=" << dead
                << ", restartable=" << is_restartable;
  
  absl::MutexLock lock(&mu_);
  
  auto it = actor_queues_.find(actor_id);
  if (it == actor_queues_.end()) {
    return;
  }
  
  auto &queue = it->second;
  queue.is_connected = false;
  queue.num_restarts = num_restarts;
  
  if (dead) {
    // Actor 死亡
    if (is_restartable) {
      // 可重启的 Actor，保留任务队列
      RAY_LOG(INFO) << "Actor is dead but restartable: " << actor_id;
    } else {
      // 不可重启，失败所有待处理任务
      RAY_LOG(INFO) << "Actor is permanently dead: " << actor_id;
      FailPendingTasks(actor_id, death_cause);
      
      // 删除队列
      actor_queues_.erase(it);
    }
  } else {
    // Actor 正在重启，保留任务队列
    RAY_LOG(INFO) << "Actor is restarting: " << actor_id;
  }
}
```

---

## 9. Actor 生命周期状态机

### 9.1 状态转换图

```
Actor 生命周期状态机

          ┌─────────────┐
          │   PENDING   │ (初始状态，等待调度)
          └──────┬──────┘
                 │
                 ↓
          ┌─────────────┐
          │  CREATING   │ (正在创建，Worker 已分配)
          └──────┬──────┘
                 │
                 ↓
          ┌─────────────┐
      ┌──→│   ALIVE     │ (正常运行)
      │   └──────┬──────┘
      │          │
      │          │ (失败/OOM/节点死亡)
      │          ↓
      │   ┌─────────────┐
      │   │ RESTARTING  │ (正在重启，如果配置了 max_restarts)
      │   └──────┬──────┘
      │          │
      └──────────┘
                 │
                 ↓
          ┌─────────────┐
          │    DEAD     │ (永久死亡)
          └─────────────┘

特殊转换:
- 任何状态 → DEAD (kill 操作或不可恢复的错误)
- ALIVE → RESTARTING (可重启的失败)
- RESTARTING → ALIVE (重启成功)
```

### 9.2 状态对应的操作

```cpp
// Actor 状态与操作映射
switch (actor_state) {
  case PENDING:
  case CREATING:
    // 不处理，等待 ALIVE
    break;
  
  case ALIVE:
    // 连接 Actor，开始接受任务
    actor_task_submitter_.ConnectActor(actor_id, address, num_restarts);
    break;
  
  case RESTARTING:
    // 断开连接，但保留任务队列
    actor_task_submitter_.DisconnectActor(
        actor_id, num_restarts, /*dead=*/false, death_cause, /*is_restartable=*/true);
    break;
  
  case DEAD:
    // 标记死亡，处理待处理任务
    OnActorKilled(actor_id);
    actor_task_submitter_.DisconnectActor(
        actor_id, num_restarts, /*dead=*/true, death_cause, is_restartable);
    break;
}
```

---

## 10. Actor 引用计数

### 10.1 Actor Handle 的引用管理

Actor Handle 通过 ReferenceCounter 管理生命周期：

```cpp
// 添加 Actor Handle 时
ObjectID actor_handle_id = ObjectID::ForActorHandle(actor_id);
reference_counter_.AddLocalReference(actor_handle_id, call_site);

// 移除 Actor Handle 时
reference_counter_.RemoveLocalReference(actor_handle_id);

// 注册 out-of-scope 回调
reference_counter_.AddObjectOutOfScopeOrFreedCallback(
    actor_handle_id,
    [this, actor_id](const ObjectID &object_id) {
      // Handle 超出作用域时的清理
      MarkActorKilledOrOutOfScope(GetActorHandle(actor_id));
    });
```

### 10.2 Owned vs Non-Owned Actors

```
Owned Actor (owned=true):
- 由当前进程创建的非 detached Actor
- 当所有 Handle 超出作用域时，Actor 自动销毁
- 引用计数到达0时触发 kill

Non-Owned Actor (owned=false):
- 传递来的 Actor Handle
- Detached Actor
- Named Actor
- 生命周期独立于当前进程
```

---

## 11. 性能优化

### 11.1 本地缓存

```cpp
// 缓存命名 Actor 的映射，避免频繁查询 GCS
absl::flat_hash_map<std::string, ActorID> cached_actor_name_to_ids_;

// 缓存 Actor Handle，避免重复创建
absl::flat_hash_map<ActorID, std::shared_ptr<ActorHandle>> actor_handles_;
```

### 11.2 异步订阅

```cpp
// 使用异步 GCS 订阅，不阻塞主流程
gcs_client_->Actors().AsyncSubscribe(
    actor_id,
    [this, actor_id](const rpc::ActorTableData &actor_data) {
        HandleActorStateNotification(actor_id, actor_data);
    });
```

### 11.3 批量操作

```cpp
// 获取所有 Actor Handle IDs（调试用）
std::vector<ObjectID> ActorManager::GetActorHandleIDsFromHandles() {
  std::vector<ObjectID> actor_handle_ids;
  
  absl::MutexLock lock(&mutex_);
  actor_handle_ids.reserve(actor_handles_.size());
  
  for (const auto &[actor_id, handle] : actor_handles_) {
    actor_handle_ids.push_back(ObjectID::ForActorHandle(actor_id));
  }
  
  return actor_handle_ids;
}
```

---

## 12. 与其他组件的交互

### 12.1 与 GCS 的交互

```
ActorManager ←→ GCS

Actor 创建:
  CoreWorker --CreateActor--> GCS
  GCS --分配资源--> Raylet

状态订阅:
  ActorManager --AsyncSubscribe--> GCS
  GCS --PubSub通知--> ActorManager

命名 Actor:
  ActorManager --AsyncGetByName--> GCS
  GCS --返回ActorData--> ActorManager
```

### 12.2 与 ReferenceCounter 的交互

```
ActorManager ←→ ReferenceCounter

添加 Handle:
  ActorManager --AddLocalReference--> ReferenceCounter

移除 Handle:
  ReferenceCounter --OutOfScopeCallback--> ActorManager
  ActorManager 标记 Actor 为killed
```

### 12.3 与 ActorTaskSubmitter 的交互

```
ActorManager ←→ ActorTaskSubmitter

连接 Actor:
  ActorManager --ConnectActor--> ActorTaskSubmitter
  ActorTaskSubmitter 开始发送任务

断开 Actor:
  ActorManager --DisconnectActor--> ActorTaskSubmitter
  ActorTaskSubmitter 停止发送任务
```

---

## 13. 调试和监控

### 13.1 关键日志

```cpp
// Actor 创建
RAY_LOG(INFO) << "Actor creation task finished, actor_id: " << actor_id;

// 状态变更
RAY_LOG(INFO) << "Actor " << actor_id << " state changed to " << actor_state;

// 连接/断开
RAY_LOG(INFO) << "Connecting/Disconnecting actor: " << actor_id;
```

### 13.2 使用 Ray Dashboard

```bash
# 查看 Actor 状态
http://localhost:8265/#/actors

# 查看 Actor 日志
ray logs actor --id <actor_id>
```

### 13.3 Python API 调试

```python
import ray

# 获取 Actor 状态
actor_handle = ray.get_actor("my_actor")
print(ray.get_actor_state(actor_handle))

# 列出所有 Actor
actors = ray.util.list_actors()
for actor in actors:
    print(f"Actor {actor['actor_id']}: {actor['state']}")
```

---

## 14. 常见问题

### 14.1 Actor 无法创建

**问题**: Actor 创建任务一直处于 PENDING 状态。

**原因**:
- 资源不足（CPU/内存）
- 依赖未安装
- 创建任务失败

**诊断**:
```python
# 检查资源
print(ray.available_resources())

# 查看 Actor 状态
print(ray.get_actor_state(actor_handle))
```

### 14.2 Actor 调用失败

**问题**: 对 Actor 的方法调用抛出异常。

**原因**:
- Actor 已死亡
- Actor 不可达
- 方法执行出错

**解决方案**:
```python
# 使用 try-except 捕获异常
try:
    result = ray.get(actor_handle.method.remote())
except ray.exceptions.RayActorError as e:
    print(f"Actor error: {e}")
    # 重新创建 Actor
    actor_handle = MyActor.remote()
```

### 14.3 Actor 重启过多

**问题**: Actor 反复重启，消耗资源。

**原因**:
- Actor 初始化代码有 bug
- 资源不足导致反复 OOM

**解决方案**:
```python
# 限制重启次数
@ray.remote(max_restarts=3, max_task_retries=2)
class MyActor:
    def __init__(self):
        # 初始化逻辑
        ...
```

---

## 15. 总结

ActorManager 是 Ray 中 Actor 管理的核心组件，通过精细的状态管理、高效的引用计数和可靠的故障处理，确保了 Actor 系统的正确性和高可用性。

### 核心优势

1. **完整的生命周期管理**: 从创建到销毁的全过程追踪
2. **实时状态同步**: 通过 GCS PubSub 获取 Actor 状态变更
3. **智能故障恢复**: 自动重启和故障转移
4. **命名 Actor 支持**: 便捷的全局 Actor 访问
5. **精确的引用计数**: 确保 Actor 及时清理

### 设计原则

- **异步优先**: 使用异步 GCS 操作，不阻塞主流程
- **缓存优化**: 本地缓存减少 GCS 查询
- **状态驱动**: 基于状态机的清晰状态管理
- **解耦设计**: ActorManager 只管理元数据，任务提交由 ActorTaskSubmitter 处理
- **可观测性**: 丰富的日志和状态查询接口

通过深入理解 ActorManager，您将能够更好地使用 Ray 的 Actor 系统，诊断 Actor 相关问题，并针对特定场景进行优化。

