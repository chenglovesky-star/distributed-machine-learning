# Core Worker 对象管理详解

本文档深入解析 Ray Core Worker 的对象管理机制，包括 ReferenceCounter 的引用计数机制、CoreWorkerMemoryStore 的实现、Plasma Store 的交互方式以及嵌套对象的引用管理。

---

## 目录

1. [对象管理概述](#1-对象管理概述)
2. [ReferenceCounter 引用计数机制](#2-referencecounter-引用计数机制)
3. [CoreWorkerMemoryStore 实现](#3-coreworkermemorystore-实现)
4. [Plasma Store 交互方式](#4-plasma-store-交互方式)
5. [嵌套对象引用管理](#5-嵌套对象引用管理)
6. [分布式 GC 机制](#6-分布式-gc-机制)
7. [实战示例](#7-实战示例)

---

## 1. 对象管理概述

### 1.1 对象管理架构

```
Core Worker 对象管理层次：

┌─────────────────────────────────────────────────────────────────┐
│                     应用层 (Python/Java)                         │
│                 ray.put() / ray.get()                            │
└─────────────────────────────────────────────────────────────────┘
                              │
                              v
┌─────────────────────────────────────────────────────────────────┐
│                  CoreWorker 对象接口                             │
│     Put() / Get() / Wait() / Delete()                           │
└─────────────────────────────────────────────────────────────────┘
                              │
                 ┌────────────┴────────────┐
                 v                         v
┌──────────────────────────┐  ┌──────────────────────────┐
│  ReferenceCounter        │  │  CoreWorkerMemoryStore   │
│  - 引用计数管理          │  │  - 小对象内存缓存        │
│  - 对象所有权追踪        │  │  - 快速访问优化          │
│  - 分布式 GC 协调        │  │  - 容量限制管理          │
└──────────────────────────┘  └──────────────────────────┘
                              │
                              v
┌─────────────────────────────────────────────────────────────────┐
│              CoreWorkerPlasmaStoreProvider                       │
│                  - Plasma 客户端封装                             │
│                  - 大对象共享内存存储                            │
│                  - 零拷贝访问                                    │
└─────────────────────────────────────────────────────────────────┘
                              │
                              v
┌─────────────────────────────────────────────────────────────────┐
│                      Plasma Store                                │
│                   共享内存对象存储                               │
└─────────────────────────────────────────────────────────────────┘
```

### 1.2 对象存储策略

| 对象大小 | 存储位置 | 访问方式 | 特点 |
|---------|---------|---------|------|
| **小对象** (<100KB) | MemoryStore | 直接内存拷贝 | 快速，但占用 Worker 内存 |
| **中对象** (100KB-10MB) | Plasma + MemoryStore | Plasma 为主，MemoryStore 缓存 | 平衡性能和内存 |
| **大对象** (>10MB) | Plasma Store | 共享内存映射 | 零拷贝，节省内存 |

### 1.3 对象生命周期

```
创建 → 引用 → 使用 → 释放 → GC → 删除

1. 创建 (Put/Return from task)
   - 生成 ObjectID
   - 存储到 MemoryStore 或 Plasma
   - 添加到 ReferenceCounter (owned)

2. 引用 (Get/Pass as argument)
   - 增加本地引用计数
   - 可能跨 Worker 传递
   - Borrower 通知 Owner

3. 使用 (Access data)
   - 从 MemoryStore 或 Plasma 读取
   - Pin 在内存中防止驱逐

4. 释放 (del/Out of scope)
   - 减少本地引用计数
   - Borrower 通知 Owner

5. GC (Garbage Collection)
   - Owner 检查全局引用计数
   - 决定是否删除对象

6. 删除 (Delete from storage)
   - 从 MemoryStore/Plasma 移除
   - 释放存储空间
```

---

## 2. ReferenceCounter 引用计数机制

### 2.1 Reference 数据结构

```cpp
// 来源: ray/src/ray/core_worker/reference_count.h

struct Reference {
  /// 本地引用计数 (Python 变量持有)
  size_t local_ref_count = 0;
  
  /// 提交任务引用计数 (作为任务参数)
  size_t submitted_task_ref_count = 0;
  
  /// 血缘引用计数 (用于对象重建)
  size_t lineage_ref_count = 0;
  
  /// 是否由当前 Worker 拥有
  bool owned_by_us_ = false;
  
  /// Owner 地址
  rpc::Address owner_address_;
  
  /// 对象大小
  int64_t object_size_ = 0;
  
  /// 创建调用点
  std::string call_site_;
  
  /// 嵌套对象引用
  struct NestedReferenceCount {
    /// 包含的内部对象 ID
    std::unordered_set<ObjectID> contains;
    
    /// 被哪些 owned 对象包含
    std::unordered_set<ObjectID> contained_in_owned;
    
    /// 被哪些 borrowed 对象包含
    std::unordered_set<ObjectID> contained_in_borrowed_ids;
  };
  std::unique_ptr<NestedReferenceCount> nested_;
  
  /// 总引用计数
  size_t RefCount() const {
    return local_ref_count + 
           submitted_task_ref_count + 
           lineage_ref_count;
  }
  
  /// 是否应该删除
  bool ShouldDelete(bool lineage_pinning_enabled) const {
    bool no_refs = (RefCount() == 0);
    bool not_owner = !owned_by_us_;
    bool no_nested_owner = (!nested_ || 
                            nested_->contained_in_owned.empty());
    
    return no_refs && not_owner && no_nested_owner;
  }
  
  /// 是否超出作用域
  bool OutOfScope(bool lineage_pinning_enabled) const {
    size_t non_lineage_refs = local_ref_count + 
                              submitted_task_ref_count;
    return non_lineage_refs == 0;
  }
};
```

### 2.2 AddOwnedObject - 添加拥有的对象

```cpp
void ReferenceCounter::AddOwnedObject(
    const ObjectID &object_id,
    const std::vector<ObjectID> &contained_ids,
    const rpc::Address &owner_address,
    const std::string &call_site,
    const int64_t object_size,
    bool is_reconstructable,
    bool add_local_ref) {
  
  absl::MutexLock lock(&mutex_);
  
  RAY_LOG(DEBUG) << "Adding owned object " << object_id;
  
  // 1. 创建或更新引用
  auto it = object_id_refs_.find(object_id);
  if (it == object_id_refs_.end()) {
    it = object_id_refs_.emplace(
        object_id, 
        Reference(call_site, object_size)).first;
  }
  
  auto &ref = it->second;
  
  // 2. 设置所有权信息
  ref.owned_by_us_ = true;
  ref.owner_address_ = owner_address;
  ref.object_size_ = object_size;
  
  // 3. 添加本地引用
  if (add_local_ref) {
    ref.local_ref_count++;
  }
  
  // 4. 处理嵌套对象
  if (!contained_ids.empty()) {
    if (!ref.nested_) {
      ref.nested_ = std::make_unique<
          Reference::NestedReferenceCount>();
    }
    
    // 记录包含的对象
    ref.nested_->contains.insert(
        contained_ids.begin(), 
        contained_ids.end());
    
    // 更新被包含对象的引用
    for (const auto &inner_id : contained_ids) {
      auto inner_it = object_id_refs_.find(inner_id);
      if (inner_it != object_id_refs_.end()) {
        if (!inner_it->second.nested_) {
          inner_it->second.nested_ = 
              std::make_unique<Reference::NestedReferenceCount>();
        }
        inner_it->second.nested_->contained_in_owned.insert(
            object_id);
      }
    }
  }
  
  // 5. 如果可重建，记录血缘信息
  if (is_reconstructable) {
    ref.lineage_ref_count++;
    reconstructable_owned_objects_.push_back(object_id);
  }
  
  PRINT_REF_COUNT(it);
}
```

### 2.3 AddBorrowedObject - 添加借用的对象

```cpp
bool ReferenceCounter::AddBorrowedObject(
    const ObjectID &object_id,
    const ObjectID &outer_id,
    const rpc::Address &owner_address,
    bool foreign_owner_already_monitoring) {
  
  absl::MutexLock lock(&mutex_);
  
  RAY_LOG(DEBUG) << "Adding borrowed object " << object_id
                 << " (outer=" << outer_id << ")";
  
  // 1. 创建或查找引用
  auto it = object_id_refs_.find(object_id);
  if (it == object_id_refs_.end()) {
    it = object_id_refs_.emplace(
        object_id, 
        Reference("", -1)).first;
  }
  
  auto &ref = it->second;
  
  // 2. 设置 Owner 信息
  if (ref.owner_address_.worker_id().empty()) {
    ref.owner_address_ = owner_address;
    ref.owned_by_us_ = false;
  }
  
  // 3. 更新嵌套引用
  if (!outer_id.IsNil()) {
    if (!ref.nested_) {
      ref.nested_ = std::make_unique<
          Reference::NestedReferenceCount>();
    }
    ref.nested_->contained_in_borrowed_ids.insert(outer_id);
  }
  
  // 4. 通知 Owner 我们借用了对象
  if (!foreign_owner_already_monitoring) {
    PublishBorrowedObject(object_id, owner_address);
  }
  
  return true;
}
```

### 2.4 RemoveLocalReference - 移除本地引用

```cpp
void ReferenceCounter::RemoveLocalReference(
    const ObjectID &object_id,
    std::vector<ObjectID> *deleted) {
  
  if (object_id.IsNil()) return;
  
  absl::MutexLock lock(&mutex_);
  
  auto it = object_id_refs_.find(object_id);
  if (it == object_id_refs_.end()) {
    RAY_LOG(WARNING) << "Removing reference for unknown object " 
                     << object_id;
    return;
  }
  
  RAY_CHECK(it->second.local_ref_count > 0);
  
  // 1. 减少引用计数
  it->second.local_ref_count--;
  
  RAY_LOG(DEBUG) << "Remove local reference " << object_id
                 << ", remaining=" << it->second.RefCount();
  
  PRINT_REF_COUNT(it);
  
  // 2. 检查是否应该删除
  if (it->second.ShouldDelete(lineage_pinning_enabled_)) {
    DeleteReferenceInternal(it, deleted);
  }
}
```

### 2.5 DeleteReferenceInternal - 删除引用

```cpp
void ReferenceCounter::DeleteReferenceInternal(
    ReferenceTable::iterator it,
    std::vector<ObjectID> *deleted) {
  
  const ObjectID id = it->first;
  
  RAY_LOG(DEBUG) << "Deleting reference for object " << id;
  
  // 1. 如果引用计数归零且需要发布删除消息
  if (it->second.RefCount() == 0 && 
      it->second.publish_ref_removed) {
    PublishRefRemoved(id);
    it->second.publish_ref_removed = false;
  }
  
  // 2. 如果对象超出作用域
  if (it->second.OutOfScope(lineage_pinning_enabled_)) {
    // 2a. 递归处理嵌套对象
    if (it->second.nested_) {
      for (const auto &inner_id : it->second.nested_->contains) {
        auto inner_it = object_id_refs_.find(inner_id);
        if (inner_it != object_id_refs_.end()) {
          RAY_LOG(DEBUG) << "Deleting nested object " << inner_id;
          
          // 从被包含记录中移除
          if (it->second.owned_by_us_) {
            inner_it->second.nested_->contained_in_owned.erase(id);
          } else {
            inner_it->second.nested_->contained_in_borrowed_ids.erase(id);
          }
          
          // 递归删除
          DeleteReferenceInternal(inner_it, deleted);
        }
      }
    }
    
    // 2b. 触发对象超出作用域回调
    OnObjectOutOfScope(it);
    
    // 2c. 记录已删除对象
    if (deleted != nullptr) {
      deleted->push_back(id);
    }
  }
  
  // 3. 如果应该从引用表删除
  if (it->second.ShouldDelete(lineage_pinning_enabled_)) {
    RAY_LOG(DEBUG) << "Erasing reference for " << id;
    
    // 释放血缘引用
    ReleaseLineageReferences(it);
    
    // 从引用表移除
    object_id_refs_.erase(it);
    
    // 检查是否需要关闭
    ShutdownIfNeeded();
  }
}
```

---

## 3. CoreWorkerMemoryStore 实现

### 3.1 MemoryStore 数据结构

```cpp
// 来源: ray/src/ray/core_worker/memory_store.h

class CoreWorkerMemoryStore {
 public:
  CoreWorkerMemoryStore(
      std::shared_ptr<ReferenceCounter> counter,
      int64_t memory_store_limit_bytes = 0);
  
  /// 存储对象
  std::shared_ptr<RayObject> Put(
      const RayObject &object,
      const ObjectID &object_id);
  
  /// 获取对象
  std::shared_ptr<RayObject> Get(
      const ObjectID &object_id,
      bool *success);
  
  /// 异步获取
  void GetAsync(
      const ObjectID &object_id,
      std::function<void(std::shared_ptr<RayObject>)> callback);
  
  /// 删除对象
  void Delete(const absl::flat_hash_set<ObjectID> &object_ids);
  
  /// 获取内存使用量
  int64_t UsedBytes() const { return used_bytes_.load(); }
  
 private:
  /// 对象存储映射
  absl::flat_hash_map<ObjectID, std::shared_ptr<RayObject>> 
      objects_ ABSL_GUARDED_BY(mutex_);
  
  /// 引用计数器
  std::shared_ptr<ReferenceCounter> reference_counter_;
  
  /// 互斥锁
  mutable absl::Mutex mutex_;
  
  /// 内存限制
  int64_t memory_store_limit_bytes_;
  
  /// 当前使用量
  std::atomic<int64_t> used_bytes_{0};
  
  /// 异步回调
  absl::flat_hash_map<ObjectID, 
      std::vector<std::function<void(std::shared_ptr<RayObject>)>>>
      object_async_get_requests_ ABSL_GUARDED_BY(mutex_);
};
```

### 3.2 Put 实现

```cpp
std::shared_ptr<RayObject> CoreWorkerMemoryStore::Put(
    const RayObject &object,
    const ObjectID &object_id) {
  
  absl::MutexLock lock(&mutex_);
  
  RAY_LOG(DEBUG) << "Putting object " << object_id 
                 << " in memory store";
  
  // 1. 检查是否已存在
  auto it = objects_.find(object_id);
  if (it != objects_.end()) {
    RAY_LOG(DEBUG) << "Object " << object_id << " already exists";
    return it->second;
  }
  
  // 2. 检查内存限制
  int64_t object_size = object.GetSize();
  
  if (memory_store_limit_bytes_ > 0) {
    int64_t new_used = used_bytes_.load() + object_size;
    
    if (new_used > memory_store_limit_bytes_) {
      RAY_LOG(WARNING) << "Memory store limit exceeded: "
                       << new_used << " > " 
                       << memory_store_limit_bytes_;
      
      // 尝试驱逐一些对象
      EvictObjectsIfNeeded(object_size);
    }
  }
  
  // 3. 创建 RayObject 副本
  auto stored_object = std::make_shared<RayObject>(
      object.GetData(),
      object.GetMetadata(),
      std::vector<rpc::ObjectReference>());
  
  // 4. 存储对象
  objects_[object_id] = stored_object;
  
  // 5. 更新使用量
  used_bytes_ += object_size;
  
  // 6. 触发异步获取回调
  auto async_it = object_async_get_requests_.find(object_id);
  if (async_it != object_async_get_requests_.end()) {
    for (auto &callback : async_it->second) {
      callback(stored_object);
    }
    object_async_get_requests_.erase(async_it);
  }
  
  RAY_LOG(DEBUG) << "Object stored, used_bytes=" << used_bytes_;
  
  return stored_object;
}
```

### 3.3 Get 实现

```cpp
std::shared_ptr<RayObject> CoreWorkerMemoryStore::Get(
    const ObjectID &object_id,
    bool *success) {
  
  absl::MutexLock lock(&mutex_);
  
  auto it = objects_.find(object_id);
  
  if (it == objects_.end()) {
    *success = false;
    return nullptr;
  }
  
  *success = true;
  return it->second;
}
```

### 3.4 对象驱逐策略

```cpp
void CoreWorkerMemoryStore::EvictObjectsIfNeeded(
    int64_t required_bytes) {
  
  // 计算需要释放的空间
  int64_t current_used = used_bytes_.load();
  int64_t target_freed = current_used + required_bytes - 
                        memory_store_limit_bytes_;
  
  if (target_freed <= 0) {
    return;
  }
  
  RAY_LOG(INFO) << "Need to evict " << target_freed << " bytes";
  
  // LRU 驱逐策略（简化版）
  std::vector<ObjectID> candidates;
  int64_t freed_bytes = 0;
  
  for (const auto &[object_id, object] : objects_) {
    // 检查是否可以驱逐（引用计数为0）
    if (reference_counter_->RefCount(object_id) == 0) {
      candidates.push_back(object_id);
      freed_bytes += object->GetSize();
      
      if (freed_bytes >= target_freed) {
        break;
      }
    }
  }
  
  // 删除候选对象
  if (!candidates.empty()) {
    Delete(absl::flat_hash_set<ObjectID>(
        candidates.begin(), candidates.end()));
    
    RAY_LOG(INFO) << "Evicted " << candidates.size() 
                  << " objects, freed " << freed_bytes << " bytes";
  }
}
```

---

## 4. Plasma Store 交互方式

### 4.1 PlasmaStoreProvider

```cpp
// 来源: ray/src/ray/core_worker/store_provider/plasma_store_provider.h

class CoreWorkerPlasmaStoreProvider {
 public:
  /// 构造函数
  CoreWorkerPlasmaStoreProvider(
      const std::string &store_socket,
      std::shared_ptr<ReferenceCounter> reference_counter,
      bool check_signals = true);
  
  /// 创建对象
  Status Create(
      const std::shared_ptr<Buffer> &metadata,
      const size_t data_size,
      const ObjectID &object_id,
      std::shared_ptr<Buffer> *data);
  
  /// 封存对象（标记为不可变）
  Status Seal(const ObjectID &object_id);
  
  /// 获取对象
  Status Get(
      const absl::flat_hash_set<ObjectID> &object_ids,
      int64_t timeout_ms,
      const TaskID &task_id,
      absl::flat_hash_map<ObjectID, std::shared_ptr<RayObject>> *results,
      bool *got_exception);
  
  /// 删除对象
  Status Delete(const std::vector<ObjectID> &object_ids);
  
 private:
  /// Plasma 客户端
  plasma::PlasmaClient store_client_;
  
  /// 引用计数器
  std::shared_ptr<ReferenceCounter> reference_counter_;
  
  /// 是否检查信号
  bool check_signals_;
};
```

### 4.2 Create - 创建对象

```cpp
Status CoreWorkerPlasmaStoreProvider::Create(
    const std::shared_ptr<Buffer> &metadata,
    const size_t data_size,
    const ObjectID &object_id,
    std::shared_ptr<Buffer> *data) {
  
  RAY_LOG(DEBUG) << "Creating object in Plasma: " << object_id
                 << ", size=" << data_size;
  
  // 1. 转换为 Plasma ObjectID
  plasma::ObjectID plasma_id = object_id.ToPlasmaId();
  
  // 2. 在 Plasma 中创建对象
  std::shared_ptr<Buffer> plasma_data;
  
  plasma::PlasmaClient::CreateResult result = 
      store_client_.Create(
          plasma_id,
          data_size,
          metadata ? metadata->Data() : nullptr,
          metadata ? metadata->Size() : 0,
          &plasma_data);
  
  if (result == plasma::PlasmaClient::CreateResult::ObjectExists) {
    return Status::ObjectExists("Object already exists in Plasma");
  }
  
  if (result == plasma::PlasmaClient::CreateResult::OutOfMemory) {
    return Status::OutOfMemory("Plasma store out of memory");
  }
  
  if (result != plasma::PlasmaClient::CreateResult::Success) {
    return Status::IOError("Failed to create object in Plasma");
  }
  
  *data = plasma_data;
  
  RAY_LOG(DEBUG) << "Object created successfully";
  
  return Status::OK();
}
```

### 4.3 Seal - 封存对象

```cpp
Status CoreWorkerPlasmaStoreProvider::Seal(
    const ObjectID &object_id) {
  
  RAY_LOG(DEBUG) << "Sealing object in Plasma: " << object_id;
  
  plasma::ObjectID plasma_id = object_id.ToPlasmaId();
  
  // Seal 使对象变为不可变，可以被其他进程读取
  RAY_RETURN_NOT_OK(store_client_.Seal(plasma_id));
  
  // 释放创建时的独占锁
  RAY_RETURN_NOT_OK(store_client_.Release(plasma_id));
  
  RAY_LOG(DEBUG) << "Object sealed successfully";
  
  return Status::OK();
}
```

### 4.4 Get - 获取对象

```cpp
Status CoreWorkerPlasmaStoreProvider::Get(
    const absl::flat_hash_set<ObjectID> &object_ids,
    int64_t timeout_ms,
    const TaskID &task_id,
    absl::flat_hash_map<ObjectID, std::shared_ptr<RayObject>> *results,
    bool *got_exception) {
  
  RAY_LOG(DEBUG) << "Getting " << object_ids.size() 
                 << " objects from Plasma";
  
  // 1. 转换为 Plasma ObjectIDs
  std::vector<plasma::ObjectID> plasma_ids;
  for (const auto &id : object_ids) {
    plasma_ids.push_back(id.ToPlasmaId());
  }
  
  // 2. 从 Plasma 获取对象
  std::vector<plasma::ObjectBuffer> plasma_results;
  
  RAY_RETURN_NOT_OK(store_client_.Get(
      plasma_ids,
      timeout_ms,
      &plasma_results));
  
  // 3. 转换结果
  for (size_t i = 0; i < plasma_ids.size(); i++) {
    const auto &plasma_result = plasma_results[i];
    
    if (plasma_result.data_size != -1) {
      // 对象存在
      auto metadata = std::make_shared<LocalMemoryBuffer>(
          const_cast<uint8_t *>(plasma_result.metadata),
          plasma_result.metadata_size,
          /*copy_data=*/true);
      
      auto data = std::make_shared<PlasmaBuffer>(
          std::make_shared<plasma::PlasmaClient::Object>(
              plasma_result),
          plasma_result.data,
          plasma_result.data_size);
      
      auto ray_object = std::make_shared<RayObject>(
          data, metadata, std::vector<rpc::ObjectReference>());
      
      ObjectID object_id = ObjectID::FromPlasmaId(plasma_ids[i]);
      (*results)[object_id] = ray_object;
    }
  }
  
  RAY_LOG(DEBUG) << "Got " << results->size() << " objects";
  
  return Status::OK();
}
```

---

## 5. 嵌套对象引用管理

### 5.1 嵌套对象示例

```python
# Python 示例
inner1 = ray.put(data1)  # ObjectID: abc
inner2 = ray.put(data2)  # ObjectID: def

# 创建嵌套对象
outer = ray.put([inner1, inner2])  # ObjectID: xyz

引用关系：
  outer (xyz, owned)
    ├─> contains: [abc, def]
    
  inner1 (abc, borrowed)
    └─> contained_in_owned: [xyz]
    
  inner2 (def, borrowed)
    └─> contained_in_owned: [xyz]
```

### 5.2 处理嵌套引用

```cpp
void ReferenceCounter::HandleNestedObjectIds(
    const ObjectID &outer_id,
    const std::vector<ObjectID> &inner_ids) {
  
  absl::MutexLock lock(&mutex_);
  
  auto outer_it = object_id_refs_.find(outer_id);
  RAY_CHECK(outer_it != object_id_refs_.end());
  
  // 1. 初始化嵌套引用结构
  if (!outer_it->second.nested_) {
    outer_it->second.nested_ = 
        std::make_unique<Reference::NestedReferenceCount>();
  }
  
  // 2. 记录包含的对象
  outer_it->second.nested_->contains.insert(
      inner_ids.begin(), inner_ids.end());
  
  // 3. 更新内部对象的引用
  for (const auto &inner_id : inner_ids) {
    auto inner_it = object_id_refs_.find(inner_id);
    
    if (inner_it == object_id_refs_.end()) {
      // 内部对象还不存在，创建占位符
      inner_it = object_id_refs_.emplace(
          inner_id, Reference("", -1)).first;
    }
    
    if (!inner_it->second.nested_) {
      inner_it->second.nested_ = 
          std::make_unique<Reference::NestedReferenceCount>();
    }
    
    // 根据外部对象的所有权添加引用
    if (outer_it->second.owned_by_us_) {
      inner_it->second.nested_->contained_in_owned.insert(outer_id);
    } else {
      inner_it->second.nested_->contained_in_borrowed_ids.insert(outer_id);
    }
  }
}
```

### 5.3 嵌套对象的生命周期

```cpp
生命周期规则：

1. 外部对象存在时，内部对象不能被删除
   - contained_in_owned 不为空
   - 即使内部对象 RefCount() == 0

2. 外部对象删除时，递归检查内部对象
   - 从 contained_in_owned 移除外部对象ID
   - 如果内部对象的 RefCount() == 0 且 contained_in_owned 为空
   - 则可以删除内部对象

3. 示例：
   outer = ray.put([inner])
   del outer
   
   → outer RefCount() 变为 0
   → DeleteReferenceInternal(outer)
   → 遍历 outer.nested_->contains
   → 从 inner.contained_in_owned 移除 outer
   → 检查 inner 是否可删除
```

---

## 6. 分布式 GC 机制

### 6.1 Owner-Borrower 模型

```
Owner Worker (创建对象)
  ├─> 维护全局引用计数
  ├─> 追踪所有 Borrower
  ├─> 决定何时删除对象
  └─> 协调分布式 GC

Borrower Worker (使用对象)
  ├─> 通知 Owner 借用对象
  ├─> 增加本地引用计数
  ├─> 通知 Owner 释放对象
  └─> 从 Owner 拉取对象
```

### 6.2 PublishRefRemoved - 通知引用移除

```cpp
void ReferenceCounter::PublishRefRemoved(
    const ObjectID &object_id) {
  
  // 1. 构造引用移除消息
  rpc::ObjectRefRemovedMessage msg;
  msg.set_object_id(object_id.Binary());
  msg.set_worker_id(rpc_address_.worker_id());
  
  // 2. 发布到 Owner
  auto it = object_id_refs_.find(object_id);
  if (it != object_id_refs_.end() && 
      !it->second.owner_address_.worker_id().empty()) {
    
    const auto &owner_address = it->second.owner_address_;
    
    RAY_LOG(DEBUG) << "Publishing ref removed for " << object_id
                   << " to owner " << owner_address.worker_id();
    
    if (object_info_publisher_) {
      object_info_publisher_->PublishRefRemoved(
          owner_address.worker_id(),
          msg);
    }
  }
}
```

### 6.3 OnObjectRefRemoved - 接收引用移除通知

```cpp
void ReferenceCounter::OnObjectRefRemoved(
    const rpc::ObjectRefRemovedMessage &msg) {
  
  ObjectID object_id = ObjectID::FromBinary(msg.object_id());
  WorkerID borrower_id = WorkerID::FromBinary(msg.worker_id());
  
  RAY_LOG(DEBUG) << "Received ref removed for " << object_id
                 << " from borrower " << borrower_id;
  
  absl::MutexLock lock(&mutex_);
  
  // 1. 查找对象引用
  auto it = object_id_refs_.find(object_id);
  if (it == object_id_refs_.end()) {
    RAY_LOG(WARNING) << "Object " << object_id << " not found";
    return;
  }
  
  // 2. 减少远程引用计数（如果追踪）
  if (it->second.borrowers_.count(borrower_id) > 0) {
    it->second.borrowers_.erase(borrower_id);
    it->second.remote_ref_count--;
  }
  
  // 3. 检查是否可以删除
  if (it->second.RefCount() == 0 && 
      it->second.remote_ref_count == 0) {
    std::vector<ObjectID> deleted;
    DeleteReferenceInternal(it, &deleted);
  }
}
```

---

## 7. 实战示例

### 7.1 追踪对象引用计数

```python
import ray
import gc

ray.init()

# 创建对象
obj_ref = ray.put("Hello World")
print(f"Created: {obj_ref}")

# 增加引用
ref2 = obj_ref
print(f"Ref count: 2")

# 作为参数传递
@ray.remote
def use_object(x):
    return len(x)

result = use_object.remote(obj_ref)
print(f"Ref count: 3 (local + submitted)")

# 释放本地引用
del obj_ref
del ref2
gc.collect()
print(f"Local refs deleted")

# 任务完成后
ray.get(result)
print(f"Task completed, ref should be 0")
```

### 7.2 嵌套对象示例

```python
import ray

ray.init()

# 创建内部对象
inner1 = ray.put([1, 2, 3])
inner2 = ray.put([4, 5, 6])

print(f"Inner1: {inner1}")
print(f"Inner2: {inner2}")

# 创建嵌套对象
outer = ray.put([inner1, inner2])
print(f"Outer: {outer}")

# 删除外部引用（内部对象仍然存在）
del inner1
del inner2

# 获取嵌套对象
nested_data = ray.get(outer)
print(f"Nested data: {nested_data}")

# 获取内部对象（仍然可以访问）
inner_data1 = ray.get(nested_data[0])
inner_data2 = ray.get(nested_data[1])

print(f"Inner1 data: {inner_data1}")
print(f"Inner2 data: {inner_data2}")

# 删除外部对象
del outer

# 内部对象也会被清理
```

### 7.3 对象存储压力测试

```python
import ray
import numpy as np

ray.init(object_store_memory=1 * 1024**3)  # 1 GB

# 创建大量对象
refs = []
for i in range(100):
    # 每个对象 50 MB
    data = np.random.rand(50 * 1024 * 1024 // 8)
    ref = ray.put(data)
    refs.append(ref)
    
    if i % 10 == 0:
        print(f"Created {i} objects")

# 尝试访问（触发对象驱逐）
print("\nAccessing objects...")
for i, ref in enumerate(refs):
    try:
        data = ray.get(ref, timeout=1)
        print(f"Object {i}: accessible, size={data.nbytes}")
    except Exception as e:
        print(f"Object {i}: evicted or lost")
```

### 7.4 监控内存使用

```python
import ray

ray.init()

def get_memory_info():
    """获取对象存储内存信息"""
    try:
        from ray._private.internal_api import memory_summary
        return memory_summary(line_wrap=False)
    except:
        return "Memory info not available"

# 创建对象
refs = []
for i in range(10):
    data = np.random.rand(10 * 1024 * 1024 // 8)  # 10 MB
    ref = ray.put(data)
    refs.append(ref)

# 查看内存使用
print(get_memory_info())

# 释放一些对象
del refs[:5]
import gc
gc.collect()

print("\nAfter deleting 5 objects:")
print(get_memory_info())
```

---

## 总结

### 对象管理关键机制

| 机制 | 实现 | 优势 |
|------|------|------|
| **引用计数** | ReferenceCounter | 精确跟踪对象生命周期 |
| **Owner-Borrower** | 分布式引用管理 | 协调分布式 GC |
| **嵌套引用** | NestedReferenceCount | 正确处理复杂对象 |
| **两级存储** | MemoryStore + Plasma | 平衡性能和内存 |
| **零拷贝** | Plasma 共享内存 | 高效大对象传输 |

### 最佳实践

1. **及时释放引用**:
   ```python
   obj = ray.put(large_data)
   process(obj)
   del obj  # 立即释放
   ```

2. **避免循环引用**:
   ```python
   # Bad: 循环引用
   a = ray.put({"b": b_ref})
   b = ray.put({"a": a_ref})
   
   # Good: 单向引用
   a = ray.put(data_a)
   b = ray.put({"a": a})
   ```

3. **合理使用嵌套对象**:
   - 小对象不要过度嵌套
   - 大对象考虑平铺存储

4. **监控内存使用**:
   - 定期检查对象存储
   - 设置合理的内存限制
   - 处理内存不足异常

---

**相关文档**：
- [CoreWorker_源码阅读指南.md](./CoreWorker_源码阅读指南.md)
- [CoreWorker_基础架构详解.md](./CoreWorker_基础架构详解.md)
- [ObjectManager_源码阅读指南.md](./ObjectManager_源码阅读指南.md)

