# Raylet 对象管理详解

本文档深入解析 Ray Raylet 的对象管理机制，包括对象 Pin/Unpin、对象 Spill 触发和执行、对象 Restore 流程、与 Owner 的协调以及 IO Worker Pool 的使用。

---

## 目录

1. [对象管理概述](#1-对象管理概述)
2. [对象 Pin/Unpin 机制](#2-对象-pinunpin-机制)
3. [对象 Spill 触发和执行](#3-对象-spill-触发和执行)
4. [对象 Restore 流程](#4-对象-restore-流程)
5. [与 Owner 的协调](#5-与-owner-的协调)
6. [IO Worker Pool 的使用](#6-io-worker-pool-的使用)
7. [实战示例](#7-实战示例)

---

## 1. 对象管理概述

### 1.1 Raylet 的对象管理职责

Raylet 负责本地节点的对象内存管理：

```
┌─────────────────────────────────────────────────────────────────┐
│                    对象生命周期管理                              │
│                                                                 │
│  1. CREATE   → 任务创建对象，写入 Plasma Store                   │
│       │                                                         │
│       v                                                         │
│  2. PIN      → 对象被引用，Pin 在内存中                          │
│       │                                                         │
│       v                                                         │
│  3. UNPIN    → 引用释放，可以被 Spill                            │
│       │                                                         │
│       ├─> 内存充足 ──> 保留在内存                                │
│       │                                                         │
│       └─> 内存不足 ──> 4. SPILL (溢出到外部存储)                 │
│                             │                                   │
│                             v                                   │
│                        5. RESTORE (需要时恢复)                   │
│                             │                                   │
│                             v                                   │
│                        6. DELETE (不再需要)                      │
└─────────────────────────────────────────────────────────────────┘
```

### 1.2 核心组件

| 组件 | 职责 | 所在位置 |
|------|------|---------|
| **LocalObjectManager** | 本地对象状态管理、Pin/Unpin、Spill/Restore 调度 | Raylet |
| **IO Worker Pool** | 执行实际的 Spill/Restore I/O 操作 | Raylet |
| **Plasma Store** | 对象的内存存储 | 独立进程 |
| **External Storage** | 对象溢出的外部存储（S3/NFS等） | 外部系统 |
| **ReferenceCounter** | 对象引用计数管理 | Raylet |

### 1.3 对象内存压力

```
内存使用情况：
  ┌────────────────────────────────────────┐
  │  Plasma Store (8 GB)                   │
  ├────────────────────────────────────────┤
  │  Used: 7.5 GB (94%)                    │  ← 高压力
  │  ┌──────────────────────────────────┐ │
  │  │  Pinned Objects: 6 GB            │ │  ← 不能 Spill
  │  └──────────────────────────────────┘ │
  │  ┌──────────────────────────────────┐ │
  │  │  Unpinned Objects: 1.5 GB        │ │  ← 可以 Spill
  │  └──────────────────────────────────┘ │
  └────────────────────────────────────────┘

触发 Spill:
  - 高水位线 (high_watermark): 95%
  - 低水位线 (low_watermark): 80%
  - 目标: Spill 足够对象使内存降到 80%
```

---

## 2. 对象 Pin/Unpin 机制

### 2.1 Pin 的含义

**Pin** 表示对象正在被使用，不能从内存中移除：

```cpp
// 来源: ray/src/ray/raylet/local_object_manager.h

class LocalObjectManager {
 public:
  /// Pin 对象（增加引用计数）
  void PinObject(
      const ObjectID &object_id,
      const rpc::Address &owner_address,
      std::unique_ptr<RayObject> value);
  
  /// Unpin 对象（减少引用计数）
  void UnpinObject(const ObjectID &object_id);
  
  /// 检查对象是否被 Pin
  bool IsObjectPinned(const ObjectID &object_id) const;
  
 private:
  /// Pinned 对象的引用计数
  absl::flat_hash_map<ObjectID, int> pinned_objects_ref_count_;
  
  /// 对象的 Owner 信息
  absl::flat_hash_map<ObjectID, rpc::Address> object_owners_;
};
```

### 2.2 Pin 对象流程

```cpp
void LocalObjectManager::PinObject(
    const ObjectID &object_id,
    const rpc::Address &owner_address,
    std::unique_ptr<RayObject> value) {
  
  RAY_LOG(DEBUG) << "Pinning object: " << object_id;
  
  // 1. 增加引用计数
  pinned_objects_ref_count_[object_id]++;
  
  // 2. 记录 Owner 信息
  if (object_owners_.count(object_id) == 0) {
    object_owners_[object_id] = owner_address;
  }
  
  // 3. 如果对象值已提供，存储到 Plasma
  if (value != nullptr) {
    Status status = StoreObjectInPlasma(object_id, *value);
    
    if (!status.ok()) {
      RAY_LOG(ERROR) << "Failed to store object " << object_id 
                     << " in Plasma: " << status.message();
    }
  }
  
  // 4. 如果对象之前被 Spilled，取消 Spill 记录
  auto it = spilled_objects_.find(object_id);
  if (it != spilled_objects_.end()) {
    RAY_LOG(DEBUG) << "Object " << object_id 
                   << " was spilled, will restore on demand";
  }
  
  // 5. 通知监听器对象已 Pin
  if (object_pinned_callback_) {
    object_pinned_callback_(object_id);
  }
}
```

### 2.3 Unpin 对象流程

```cpp
void LocalObjectManager::UnpinObject(const ObjectID &object_id) {
  RAY_LOG(DEBUG) << "Unpinning object: " << object_id;
  
  // 1. 查找引用计数
  auto it = pinned_objects_ref_count_.find(object_id);
  if (it == pinned_objects_ref_count_.end()) {
    RAY_LOG(WARNING) << "Unpinning object that is not pinned: " << object_id;
    return;
  }
  
  // 2. 减少引用计数
  it->second--;
  
  // 3. 如果引用计数归零
  if (it->second <= 0) {
    pinned_objects_ref_count_.erase(it);
    
    RAY_LOG(DEBUG) << "Object " << object_id << " fully unpinned";
    
    // 4. 通知监听器对象已 Unpin（可以 Spill）
    if (object_unpinned_callback_) {
      object_unpinned_callback_(object_id);
    }
    
    // 5. 检查是否需要触发 Spill
    if (ShouldTriggerSpill()) {
      TriggerGlobalSpill();
    }
  }
}
```

### 2.4 Pin 引用计数示例

```
场景：多个任务依赖同一对象

Object X (initial ref_count = 0)
  │
  ├─> Task A 引用 X
  │   PinObject(X)  → ref_count = 1
  │
  ├─> Task B 引用 X
  │   PinObject(X)  → ref_count = 2
  │
  ├─> Task C 引用 X
  │   PinObject(X)  → ref_count = 3
  │
  ├─> Task A 完成
  │   UnpinObject(X) → ref_count = 2
  │
  ├─> Task B 完成
  │   UnpinObject(X) → ref_count = 1
  │
  └─> Task C 完成
      UnpinObject(X) → ref_count = 0
      
      → 对象现在可以被 Spill
```

---

## 3. 对象 Spill 触发和执行

### 3.1 Spill 触发条件

```cpp
bool LocalObjectManager::ShouldTriggerSpill() const {
  // 1. 获取 Plasma Store 使用情况
  int64_t used_bytes = plasma_store_provider_->GetUsedMemory();
  int64_t total_bytes = plasma_store_provider_->GetTotalMemory();
  
  double usage_ratio = static_cast<double>(used_bytes) / total_bytes;
  
  // 2. 检查是否超过高水位线
  if (usage_ratio >= spill_high_watermark_) {
    RAY_LOG(INFO) << "Plasma memory usage: " << (usage_ratio * 100) << "% "
                  << "(high watermark: " << (spill_high_watermark_ * 100) << "%)";
    return true;
  }
  
  return false;
}
```

### 3.2 全局 Spill 调度

```cpp
void LocalObjectManager::TriggerGlobalSpill() {
  RAY_LOG(INFO) << "Triggering global spill";
  
  // 1. 计算需要 Spill 的字节数
  int64_t used_bytes = plasma_store_provider_->GetUsedMemory();
  int64_t total_bytes = plasma_store_provider_->GetTotalMemory();
  
  int64_t target_bytes = total_bytes * spill_low_watermark_;
  int64_t bytes_to_spill = used_bytes - target_bytes;
  
  if (bytes_to_spill <= 0) {
    return;
  }
  
  RAY_LOG(INFO) << "Need to spill " << (bytes_to_spill / (1024 * 1024)) 
                << " MB";
  
  // 2. 选择要 Spill 的对象
  std::vector<ObjectID> objects_to_spill = SelectObjectsToSpill(bytes_to_spill);
  
  if (objects_to_spill.empty()) {
    RAY_LOG(WARNING) << "No unpinned objects to spill";
    return;
  }
  
  // 3. 执行 Spill
  SpillObjects(objects_to_spill);
}
```

### 3.3 选择 Spill 对象

```cpp
std::vector<ObjectID> LocalObjectManager::SelectObjectsToSpill(
    int64_t bytes_to_spill) {
  
  std::vector<ObjectID> candidates;
  
  // 1. 获取所有可 Spill 的对象（Unpinned）
  std::vector<std::pair<ObjectID, int64_t>> spillable_objects;
  
  for (const auto &[object_id, size] : object_sizes_) {
    // 1a. 检查是否 Pinned
    if (IsObjectPinned(object_id)) {
      continue;
    }
    
    // 1b. 检查是否已经在 Spilling
    if (objects_pending_spill_.count(object_id) > 0) {
      continue;
    }
    
    // 1c. 检查是否已经 Spilled
    if (spilled_objects_.count(object_id) > 0) {
      continue;
    }
    
    spillable_objects.push_back({object_id, size});
  }
  
  // 2. 按 LRU 策略排序（最近最少使用）
  std::sort(spillable_objects.begin(), spillable_objects.end(),
            [this](const auto &a, const auto &b) {
              return GetObjectLastAccessTime(a.first) < 
                     GetObjectLastAccessTime(b.first);
            });
  
  // 3. 选择对象直到达到目标字节数
  int64_t selected_bytes = 0;
  for (const auto &[object_id, size] : spillable_objects) {
    candidates.push_back(object_id);
    selected_bytes += size;
    
    if (selected_bytes >= bytes_to_spill) {
      break;
    }
  }
  
  RAY_LOG(INFO) << "Selected " << candidates.size() << " objects to spill ("
                << (selected_bytes / (1024 * 1024)) << " MB)";
  
  return candidates;
}
```

### 3.4 执行 Spill 操作

```cpp
void LocalObjectManager::SpillObjects(
    const std::vector<ObjectID> &object_ids) {
  
  for (const auto &object_id : object_ids) {
    // 1. 标记对象为 Spilling
    objects_pending_spill_.insert(object_id);
    
    // 2. 从 Plasma 读取对象
    std::shared_ptr<RayObject> object = GetObjectFromPlasma(object_id);
    
    if (object == nullptr) {
      RAY_LOG(ERROR) << "Failed to read object " << object_id 
                     << " from Plasma";
      objects_pending_spill_.erase(object_id);
      continue;
    }
    
    // 3. 提交到 IO Worker Pool
    io_worker_pool_->SpillObject(
        object_id,
        object,
        [this, object_id](const Status &status, const std::string &url) {
          HandleSpillComplete(object_id, status, url);
        });
  }
}
```

### 3.5 Spill 完成处理

```cpp
void LocalObjectManager::HandleSpillComplete(
    const ObjectID &object_id,
    const Status &status,
    const std::string &spilled_url) {
  
  // 1. 从 Spilling 集合移除
  objects_pending_spill_.erase(object_id);
  
  if (!status.ok()) {
    RAY_LOG(ERROR) << "Failed to spill object " << object_id 
                   << ": " << status.message();
    return;
  }
  
  RAY_LOG(INFO) << "Object " << object_id << " spilled to " << spilled_url;
  
  // 2. 记录 Spill 信息
  SpillInfo spill_info;
  spill_info.url = spilled_url;
  spill_info.spill_time_ms = current_time_ms();
  spilled_objects_[object_id] = spill_info;
  
  // 3. 从 Plasma Store 删除对象（释放内存）
  Status delete_status = plasma_store_provider_->Delete({object_id});
  
  if (!delete_status.ok()) {
    RAY_LOG(WARNING) << "Failed to delete spilled object " << object_id 
                     << " from Plasma: " << delete_status.message();
  }
  
  // 4. 通知 Owner 对象已 Spilled
  NotifyOwnerObjectSpilled(object_id, spilled_url);
  
  // 5. 更新统计
  num_objects_spilled_++;
  total_bytes_spilled_ += object_sizes_[object_id];
}
```

---

## 4. 对象 Restore 流程

### 4.1 触发 Restore

```cpp
void LocalObjectManager::PullObject(const ObjectID &object_id) {
  RAY_LOG(DEBUG) << "Pulling object: " << object_id;
  
  // 1. 检查对象是否已在本地
  if (IsObjectInPlasma(object_id)) {
    RAY_LOG(DEBUG) << "Object " << object_id << " already in Plasma";
    return;
  }
  
  // 2. 检查对象是否被 Spilled
  auto it = spilled_objects_.find(object_id);
  if (it != spilled_objects_.end()) {
    // 2a. 对象在本地被 Spilled，需要 Restore
    RAY_LOG(INFO) << "Object " << object_id << " is spilled, restoring...";
    RestoreObject(object_id, it->second.url);
    return;
  }
  
  // 3. 对象不在本地，从远程节点拉取
  object_manager_->Pull(object_id);
}
```

### 4.2 执行 Restore 操作

```cpp
void LocalObjectManager::RestoreObject(
    const ObjectID &object_id,
    const std::string &spilled_url) {
  
  RAY_LOG(INFO) << "Restoring object " << object_id 
                << " from " << spilled_url;
  
  // 1. 标记对象为 Restoring
  objects_pending_restore_.insert(object_id);
  
  // 2. 提交到 IO Worker Pool
  io_worker_pool_->RestoreObject(
      object_id,
      spilled_url,
      [this, object_id](
          const Status &status,
          std::shared_ptr<RayObject> object) {
        HandleRestoreComplete(object_id, status, object);
      });
}
```

### 4.3 Restore 完成处理

```cpp
void LocalObjectManager::HandleRestoreComplete(
    const ObjectID &object_id,
    const Status &status,
    std::shared_ptr<RayObject> object) {
  
  // 1. 从 Restoring 集合移除
  objects_pending_restore_.erase(object_id);
  
  if (!status.ok()) {
    RAY_LOG(ERROR) << "Failed to restore object " << object_id 
                   << ": " << status.message();
    
    // 触发重试或者通知失败
    HandleRestoreFailed(object_id);
    return;
  }
  
  RAY_LOG(INFO) << "Object " << object_id << " restored successfully";
  
  // 2. 写入 Plasma Store
  Status store_status = StoreObjectInPlasma(object_id, *object);
  
  if (!store_status.ok()) {
    RAY_LOG(ERROR) << "Failed to store restored object " << object_id 
                   << " in Plasma: " << store_status.message();
    return;
  }
  
  // 3. 从 Spilled 记录中移除
  spilled_objects_.erase(object_id);
  
  // 4. Pin 对象（恢复后通常需要使用）
  PinObject(object_id, object_owners_[object_id], nullptr);
  
  // 5. 更新统计
  num_objects_restored_++;
  total_bytes_restored_ += object_sizes_[object_id];
  
  // 6. 通知等待者对象已就绪
  NotifyObjectReady(object_id);
}
```

### 4.4 Restore 优化：预取

```cpp
void LocalObjectManager::PrefetchObjects(
    const std::vector<ObjectID> &object_ids) {
  
  RAY_LOG(DEBUG) << "Prefetching " << object_ids.size() << " objects";
  
  // 1. 过滤出需要预取的对象
  std::vector<ObjectID> to_prefetch;
  
  for (const auto &object_id : object_ids) {
    // 1a. 已在内存中，跳过
    if (IsObjectInPlasma(object_id)) {
      continue;
    }
    
    // 1b. 正在 Restore，跳过
    if (objects_pending_restore_.count(object_id) > 0) {
      continue;
    }
    
    // 1c. 被 Spilled，可以预取
    if (spilled_objects_.count(object_id) > 0) {
      to_prefetch.push_back(object_id);
    }
  }
  
  // 2. 按优先级排序（可选）
  // ...
  
  // 3. 批量 Restore
  for (const auto &object_id : to_prefetch) {
    const auto &url = spilled_objects_[object_id].url;
    RestoreObject(object_id, url);
  }
}
```

---

## 5. 与 Owner 的协调

### 5.1 Owner 的概念

**Owner** 是创建对象的 Worker，负责：
- 维护对象引用计数
- 决定对象何时可以删除
- 追踪对象的所有位置

### 5.2 通知 Owner 对象 Spilled

```cpp
void LocalObjectManager::NotifyOwnerObjectSpilled(
    const ObjectID &object_id,
    const std::string &spilled_url) {
  
  // 1. 查找 Owner
  auto it = object_owners_.find(object_id);
  if (it == object_owners_.end()) {
    RAY_LOG(WARNING) << "Owner not found for object " << object_id;
    return;
  }
  
  const auto &owner_address = it->second;
  
  // 2. 构造通知消息
  rpc::UpdateObjectLocationRequest request;
  request.set_object_id(object_id.Binary());
  request.set_node_id(self_node_id_.Binary());
  request.set_spilled_url(spilled_url);
  request.set_in_plasma(false);
  
  // 3. 发送到 Owner
  auto client = GetCoreWorkerClient(owner_address);
  
  client->UpdateObjectLocation(
      request,
      [object_id](const Status &status, 
                  const rpc::UpdateObjectLocationReply &reply) {
        if (!status.ok()) {
          RAY_LOG(WARNING) << "Failed to notify owner of spilled object " 
                          << object_id << ": " << status.message();
        }
      });
}
```

### 5.3 Owner 侧处理

```cpp
// 来源: ray/src/ray/core_worker/reference_count.cc

void ReferenceCounter::UpdateObjectLocation(
    const ObjectID &object_id,
    const NodeID &node_id,
    const std::string &spilled_url,
    bool in_plasma) {
  
  RAY_LOG(DEBUG) << "Updating location for object " << object_id;
  
  // 1. 更新对象位置记录
  auto &locations = object_locations_[object_id];
  
  if (in_plasma) {
    // 对象在 Plasma Store
    locations.plasma_locations.insert(node_id);
    locations.spilled_locations.erase(node_id);
    
  } else if (!spilled_url.empty()) {
    // 对象被 Spilled
    locations.spilled_locations[node_id] = spilled_url;
    locations.plasma_locations.erase(node_id);
  }
  
  // 2. 更新对象目录（如果是 Owner）
  if (IsObjectOwner(object_id)) {
    UpdateObjectDirectory(object_id, locations);
  }
}
```

### 5.4 删除协调

```cpp
void LocalObjectManager::DeleteObject(const ObjectID &object_id) {
  RAY_LOG(DEBUG) << "Deleting object: " << object_id;
  
  // 1. 检查是否是 Owner
  bool is_owner = IsLocalObjectOwner(object_id);
  
  if (is_owner) {
    // 1a. 作为 Owner，可以直接删除
    DeleteObjectLocal(object_id);
    
  } else {
    // 1b. 非 Owner，需要通知 Owner
    NotifyOwnerObjectDeleted(object_id);
  }
}

void LocalObjectManager::DeleteObjectLocal(const ObjectID &object_id) {
  // 1. 从 Plasma Store 删除
  if (IsObjectInPlasma(object_id)) {
    plasma_store_provider_->Delete({object_id});
  }
  
  // 2. 从 Spilled 存储删除
  auto it = spilled_objects_.find(object_id);
  if (it != spilled_objects_.end()) {
    DeleteSpilledObject(object_id, it->second.url);
    spilled_objects_.erase(it);
  }
  
  // 3. 清理元数据
  pinned_objects_ref_count_.erase(object_id);
  object_owners_.erase(object_id);
  object_sizes_.erase(object_id);
}
```

---

## 6. IO Worker Pool 的使用

### 6.1 IO Worker Pool 架构

```
┌─────────────────────────────────────────────────────────────────┐
│                     IO Worker Pool                              │
│                                                                 │
│  ┌──────────────┐  ┌──────────────┐  ┌──────────────┐        │
│  │ IO Worker 1  │  │ IO Worker 2  │  │ IO Worker 3  │  ...   │
│  └──────────────┘  └──────────────┘  └──────────────┘        │
│         │                 │                 │                  │
│         └─────────────────┴─────────────────┘                  │
│                        │                                        │
│                        v                                        │
│              Task Queue (Spill/Restore)                         │
└─────────────────────────────────────────────────────────────────┘
                         │
                         v
              ┌──────────────────────┐
              │  External Storage    │
              │  (S3 / NFS / Disk)   │
              └──────────────────────┘
```

### 6.2 IO Worker 初始化

```cpp
// 来源: ray/src/ray/raylet/io_worker_pool.cc

IOWorkerPool::IOWorkerPool(
    int max_io_workers,
    const std::string &spill_directory,
    WorkerPoolInterface *worker_pool)
    : max_io_workers_(max_io_workers),
      spill_directory_(spill_directory),
      worker_pool_(worker_pool) {
  
  RAY_LOG(INFO) << "Initializing IO Worker Pool with " 
                << max_io_workers << " workers";
  
  // 创建 spill 目录
  CreateSpillDirectory();
}

void IOWorkerPool::StartIOWorker() {
  if (io_workers_.size() >= max_io_workers_) {
    return;
  }
  
  RAY_LOG(DEBUG) << "Starting new IO worker";
  
  // 启动专门的 IO Worker
  auto worker = worker_pool_->StartWorkerProcess(
      Language::PYTHON,
      rpc::WorkerType::IO_WORKER,
      JobID::Nil(),
      /*status=*/nullptr);
  
  io_workers_.push_back(worker);
}
```

### 6.3 Spill 任务提交

```cpp
void IOWorkerPool::SpillObject(
    const ObjectID &object_id,
    std::shared_ptr<RayObject> object,
    SpillCallback callback) {
  
  RAY_LOG(DEBUG) << "Submitting spill task for object " << object_id;
  
  // 1. 创建 Spill 任务
  SpillTask task;
  task.object_id = object_id;
  task.object = object;
  task.callback = callback;
  task.submit_time_ms = current_time_ms();
  
  // 2. 加入队列
  spill_queue_.push(task);
  
  // 3. 确保有足够的 Worker
  if (GetIdleIOWorkerCount() == 0 && io_workers_.size() < max_io_workers_) {
    StartIOWorker();
  }
  
  // 4. 分发任务
  DispatchSpillTasks();
}
```

### 6.4 Spill 任务执行

```cpp
void IOWorkerPool::DispatchSpillTasks() {
  while (!spill_queue_.empty()) {
    // 1. 获取空闲 Worker
    auto worker = GetIdleIOWorker();
    if (worker == nullptr) {
      break;  // 没有空闲 Worker
    }
    
    // 2. 取出任务
    SpillTask task = spill_queue_.front();
    spill_queue_.pop();
    
    // 3. 生成 Spill URL
    std::string spill_url = GenerateSpillURL(task.object_id);
    
    // 4. 构造 RPC 请求
    rpc::SpillObjectRequest request;
    request.set_object_id(task.object_id.Binary());
    request.set_spill_url(spill_url);
    
    // 序列化对象数据
    request.set_data(task.object->GetData()->Data(), 
                    task.object->GetData()->Size());
    
    // 5. 发送到 IO Worker
    worker->rpc_client()->SpillObject(
        request,
        [this, task, spill_url, worker](
            const Status &status,
            const rpc::SpillObjectReply &reply) {
          
          // 6. 标记 Worker 为空闲
          MarkWorkerIdle(worker);
          
          // 7. 调用回调
          if (status.ok()) {
            task.callback(Status::OK(), spill_url);
          } else {
            task.callback(status, "");
          }
          
          // 8. 继续分发任务
          DispatchSpillTasks();
        });
    
    // 标记 Worker 为忙碌
    MarkWorkerBusy(worker);
  }
}
```

### 6.5 IO Worker 执行（Python 侧）

```python
# 来源: python/ray/_private/io_worker.py

class IOWorker:
    def __init__(self, spill_directory):
        self.spill_directory = spill_directory
        self.storage_client = self._create_storage_client()
    
    def spill_object(self, object_id, data, spill_url):
        """Spill 对象到外部存储"""
        
        try:
            # 1. 解析 URL
            parsed_url = urllib.parse.urlparse(spill_url)
            
            if parsed_url.scheme == "file":
                # 1a. 写入本地文件系统
                file_path = parsed_url.path
                with open(file_path, 'wb') as f:
                    f.write(data)
            
            elif parsed_url.scheme == "s3":
                # 1b. 写入 S3
                self.storage_client.put_object(
                    bucket=parsed_url.netloc,
                    key=parsed_url.path,
                    body=data
                )
            
            elif parsed_url.scheme == "gs":
                # 1c. 写入 GCS
                # ...
            
            logger.info(f"Spilled object {object_id} to {spill_url}")
            return True
            
        except Exception as e:
            logger.error(f"Failed to spill object {object_id}: {e}")
            return False
    
    def restore_object(self, object_id, spilled_url):
        """从外部存储恢复对象"""
        
        try:
            parsed_url = urllib.parse.urlparse(spilled_url)
            
            if parsed_url.scheme == "file":
                # 从本地文件读取
                with open(parsed_url.path, 'rb') as f:
                    data = f.read()
            
            elif parsed_url.scheme == "s3":
                # 从 S3 读取
                response = self.storage_client.get_object(
                    bucket=parsed_url.netloc,
                    key=parsed_url.path
                )
                data = response['Body'].read()
            
            logger.info(f"Restored object {object_id} from {spilled_url}")
            return data
            
        except Exception as e:
            logger.error(f"Failed to restore object {object_id}: {e}")
            return None
```

---

## 7. 实战示例

### 7.1 监控对象内存使用

```python
import ray
import time
import numpy as np

ray.init(
    object_store_memory=1 * 1024 * 1024 * 1024,  # 1 GB
    _system_config={
        "object_spilling_config": {
            "type": "filesystem",
            "params": {"directory_path": "/tmp/ray_spill"}
        }
    }
)

def monitor_object_store():
    """监控对象存储使用情况"""
    
    while True:
        # 获取对象存储统计
        try:
            from ray._private.internal_api import memory_summary
            summary = memory_summary(line_wrap=False)
            
            print("\n=== Object Store Status ===")
            print(f"Time: {time.strftime('%H:%M:%S')}")
            print(summary)
            
        except Exception as e:
            print(f"Error getting memory summary: {e}")
        
        time.sleep(5)

# 后台监控
import threading
monitor_thread = threading.Thread(target=monitor_object_store, daemon=True)
monitor_thread.start()

# 创建对象触发 Spill
@ray.remote
def create_large_object(size_mb):
    return np.random.rand(size_mb * 1024 * 1024 // 8)

# 创建超过内存限制的对象
refs = []
for i in range(15):  # 15 * 100MB > 1GB
    print(f"Creating object {i} (100 MB)...")
    ref = create_large_object.remote(100)
    refs.append(ref)
    time.sleep(1)

print("\nObjects created, some should be spilled")
time.sleep(10)
```

### 7.2 测试对象 Spill 和 Restore

```python
import ray
import numpy as np
import time

ray.init(
    object_store_memory=500 * 1024 * 1024,  # 500 MB
    _system_config={
        "object_spilling_config": {
            "type": "filesystem",
            "params": {"directory_path": "/tmp/ray_spill"}
        },
        "automatic_object_spilling_enabled": True,
        "object_spilling_threshold": 0.8  # 80% 触发 Spill
    }
)

# 创建大对象
@ray.remote
def create_object(size_mb, index):
    data = np.random.rand(size_mb * 1024 * 1024 // 8)
    print(f"Created object {index} ({size_mb} MB)")
    return data

# 创建多个对象
print("Creating objects...")
refs = []
for i in range(10):
    ref = create_object.remote(100, i)  # 100 MB each
    refs.append(ref)

print("\nWaiting for spilling...")
time.sleep(5)

# 访问对象（触发 Restore）
print("\nAccessing objects (will trigger restore)...")
for i, ref in enumerate(refs):
    start = time.time()
    data = ray.get(ref)
    elapsed = time.time() - start
    print(f"Object {i}: {data.shape}, access time: {elapsed:.3f}s")
    time.sleep(0.5)
```

### 7.3 Pin 对象防止 Spill

```python
import ray
import numpy as np

ray.init(object_store_memory=1 * 1024 * 1024 * 1024)

# 创建需要常驻内存的对象
@ray.remote
def create_critical_object():
    return np.random.rand(100 * 1024 * 1024 // 8)  # 100 MB

# 创建对象并 Pin
print("Creating critical object...")
ref = create_critical_object.remote()

# 强制 Pin（通过保持引用）
pinned_data = ray.get(ref)
print(f"Object pinned in memory: {pinned_data.shape}")

# 创建更多对象（触发 Spill）
print("\nCreating more objects to trigger spill...")
other_refs = []
for i in range(15):
    other_ref = create_critical_object.remote()
    other_refs.append(other_ref)

# 原始对象应该仍在内存中（被 Pin）
print("\nAccessing pinned object (should be fast)...")
import time
start = time.time()
_ = pinned_data[:10]  # 访问数据
elapsed = time.time() - start
print(f"Access time: {elapsed:.6f}s (should be very fast)")
```

### 7.4 自定义 Spill 策略

```python
import ray

# 配置自定义 Spill 策略
ray.init(
    object_store_memory=1 * 1024 * 1024 * 1024,
    _system_config={
        "object_spilling_config": {
            "type": "filesystem",
            "params": {
                "directory_path": "/tmp/ray_spill"
            }
        },
        # 水位线配置
        "object_spilling_threshold": 0.95,  # 95% 触发 Spill
        "object_restore_threshold": 0.90,   # 降到 90%
        
        # IO Worker 配置
        "max_io_workers": 4,
        
        # 其他配置
        "automatic_object_spilling_enabled": True,
        "object_spilling_min_bytes_to_spill": 100 * 1024 * 1024  # 100 MB
    }
)

# 验证配置
print("Ray initialized with custom spill config")
```

### 7.5 Spill 性能测试

```python
import ray
import numpy as np
import time

ray.init(
    object_store_memory=500 * 1024 * 1024,
    _system_config={
        "object_spilling_config": {
            "type": "filesystem",
            "params": {"directory_path": "/tmp/ray_spill"}
        }
    }
)

def benchmark_spill_restore():
    """测试 Spill 和 Restore 性能"""
    
    # 创建测试对象
    @ray.remote
    def create_test_object(size_mb):
        return np.random.rand(size_mb * 1024 * 1024 // 8)
    
    sizes = [10, 50, 100, 200]  # MB
    
    for size in sizes:
        print(f"\n=== Testing {size} MB object ===")
        
        # 1. 创建对象
        start = time.time()
        ref = create_test_object.remote(size)
        ray.get(ref)
        create_time = time.time() - start
        print(f"Create time: {create_time:.3f}s")
        
        # 2. 触发 Spill
        # 创建足够多的对象以触发 Spill
        dummy_refs = [create_test_object.remote(100) for _ in range(10)]
        time.sleep(5)  # 等待 Spill 完成
        
        # 3. 清空引用，触发 Restore
        del dummy_refs
        
        # 4. 测试 Restore 时间
        start = time.time()
        data = ray.get(ref)
        restore_time = time.time() - start
        print(f"Restore time: {restore_time:.3f}s")
        print(f"Overhead: {restore_time / create_time:.2f}x")

benchmark_spill_restore()
```

### 7.6 监控 Spilled 对象

```python
import ray
import os
import glob

ray.init(
    _system_config={
        "object_spilling_config": {
            "type": "filesystem",
            "params": {"directory_path": "/tmp/ray_spill"}
        }
    }
)

def monitor_spilled_objects():
    """监控 Spilled 对象"""
    
    spill_dir = "/tmp/ray_spill"
    
    if not os.path.exists(spill_dir):
        print(f"Spill directory not found: {spill_dir}")
        return
    
    # 查找 Spilled 文件
    spilled_files = glob.glob(f"{spill_dir}/**/*", recursive=True)
    spilled_files = [f for f in spilled_files if os.path.isfile(f)]
    
    print(f"\n=== Spilled Objects ({len(spilled_files)}) ===")
    
    total_size = 0
    for file_path in spilled_files:
        size = os.path.getsize(file_path)
        total_size += size
        
        print(f"  {os.path.basename(file_path)}: {size / (1024*1024):.2f} MB")
    
    print(f"\nTotal spilled size: {total_size / (1024*1024):.2f} MB")

# 创建对象并监控
@ray.remote
def create_object():
    return np.random.rand(100 * 1024 * 1024 // 8)

refs = [create_object.remote() for _ in range(10)]
time.sleep(5)

monitor_spilled_objects()
```

---

## 总结

### 对象管理关键机制

| 机制 | 实现 | 优势 |
|------|------|------|
| **Pin/Unpin** | 引用计数管理 | 精确控制对象生命周期 |
| **自动 Spill** | 高/低水位线 | 自动内存压力管理 |
| **LRU 策略** | 最近最少使用优先 Spill | 保留热数据在内存 |
| **按需 Restore** | 延迟加载 | 减少不必要的 I/O |
| **IO Worker Pool** | 专用 Worker 执行 I/O | 不阻塞任务执行 |
| **Owner 协调** | 分布式引用计数 | 正确的对象生命周期管理 |

### 最佳实践

1. **配置合适的对象存储大小**:
   ```python
   ray.init(object_store_memory=8 * 1024**3)  # 8 GB
   ```

2. **启用自动 Spill**:
   ```python
   ray.init(_system_config={
       "automatic_object_spilling_enabled": True
   })
   ```

3. **使用合适的 Spill 目录**:
   ```python
   # 使用快速 SSD
   ray.init(_system_config={
       "object_spilling_config": {
           "type": "filesystem",
           "params": {"directory_path": "/mnt/ssd/ray_spill"}
       }
   })
   ```

4. **避免创建过大的对象**:
   ```python
   # Bad: 1 个 10GB 的对象
   large_ref = ray.put(np.random.rand(10 * 1024**3 // 8))
   
   # Good: 10 个 1GB 的对象
   refs = [ray.put(np.random.rand(1 * 1024**3 // 8)) for _ in range(10)]
   ```

5. **及时释放对象引用**:
   ```python
   result = ray.get(ref)
   del ref  # 释放引用，允许对象被 Spill
   ```

---

**相关文档**：
- [Raylet_源码阅读指南.md](./Raylet_源码阅读指南.md) - Raylet 整体架构
- [ObjectManager_源码阅读指南.md](./ObjectManager_源码阅读指南.md) - 分布式对象管理
- [ObjectManager_对象传输详解.md](./ObjectManager_对象传输详解.md) - 对象传输机制
- [Raylet_Worker管理详解.md](./Raylet_Worker管理详解.md) - Worker 管理机制

