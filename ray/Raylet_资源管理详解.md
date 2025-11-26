# Raylet 资源管理详解

本文档深入解析 Ray Raylet 的资源管理机制，包括资源表示和追踪、资源分配和释放、集群资源视图更新以及 Placement Group 资源预留。

---

## 目录

1. [资源管理概述](#1-资源管理概述)
2. [资源表示和追踪](#2-资源表示和追踪)
3. [资源分配和释放](#3-资源分配和释放)
4. [集群资源视图更新](#4-集群资源视图更新)
5. [Placement Group 资源预留](#5-placement-group-资源预留)
6. [资源调度优化](#6-资源调度优化)
7. [实战示例](#7-实战示例)

---

## 1. 资源管理概述

### 1.1 资源管理架构

```
┌─────────────────────────────────────────────────────────────────┐
│                      GCS 层（全局视图）                          │
│  ┌────────────────────────────────────────────────────────────┐ │
│  │          GcsResourceManager                                │ │
│  │  - 维护集群总资源视图                                      │ │
│  │  - 处理资源查询 RPC                                        │ │
│  └────────────────────────────────────────────────────────────┘ │
└─────────────────────────────────────────────────────────────────┘
                            │
                            │ 心跳 + 资源同步
                            v
┌─────────────────────────────────────────────────────────────────┐
│                   Raylet 层（节点视图）                          │
│  ┌────────────────────────────────────────────────────────────┐ │
│  │         ClusterResourceScheduler                           │ │
│  │  - 维护集群资源视图副本                                    │ │
│  │  - 调度决策（节点选择）                                    │ │
│  └────────────────────────────────────────────────────────────┘ │
│  ┌────────────────────────────────────────────────────────────┐ │
│  │         LocalResourceManager                               │ │
│  │  - 管理本地节点资源                                        │ │
│  │  - 分配/释放资源实例                                       │ │
│  │  - 资源变更通知                                            │ │
│  └────────────────────────────────────────────────────────────┘ │
└─────────────────────────────────────────────────────────────────┘
```

### 1.2 资源类型

| 资源类型 | 描述 | 单位 | 可分割性 |
|---------|------|------|---------|
| **CPU** | CPU 核心 | 核数 | 可分割（0.1核） |
| **GPU** | GPU 设备 | 个数 | 可分割（0.5个） |
| **memory** | 内存 | 字节 | 可分割 |
| **object_store_memory** | 对象存储内存 | 字节 | 可分割 |
| **自定义资源** | 用户定义（如 TPU） | 自定义 | 可配置 |

### 1.3 资源视图层次

```
1. Total Resources (总资源)
   - 节点的总资源容量
   - 启动时配置，基本不变
   
2. Available Resources (可用资源)
   - 当前未分配的资源
   - 动态变化（随任务分配/释放）
   
3. Resource Instances (资源实例)
   - 资源的细粒度表示
   - 用于精确分配和追踪
```

---

## 2. 资源表示和追踪

### 2.1 LocalResourceManager 数据结构

```cpp
// 来源: ray/src/ray/raylet/scheduling/local_resource_manager.h

class LocalResourceManager {
 public:
  /// 获取本地资源
  const NodeResourceInstances &GetLocalResources() const {
    return local_resources_;
  }
  
  /// 分配任务资源
  bool AllocateLocalTaskResources(
      const absl::flat_hash_map<std::string, double> &task_resources,
      std::shared_ptr<TaskResourceInstances> task_allocation);
  
  /// 释放任务资源
  void FreeTaskResourceInstances(
      std::shared_ptr<TaskResourceInstances> task_allocation);
  
  /// 添加资源
  void AddLocalResourceInstances(
      scheduling::ResourceID resource_id,
      const std::vector<FixedPoint> &instances);
  
  /// 删除资源
  void DeleteLocalResource(scheduling::ResourceID resource_id);
  
 private:
  /// 本地资源实例
  NodeResourceInstances local_resources_;
  
  /// 节点 ID
  scheduling::NodeID local_node_id_;
  
  /// 资源变更监听器
  std::function<void(const NodeResources &)> resource_change_listener_;
};
```

### 2.2 资源实例表示

```cpp
// 来源: ray/src/ray/common/scheduling/resource_instance_set.h

/// 资源实例容量
struct ResourceInstanceCapacities {
  /// 总容量（每个实例）
  std::vector<FixedPoint> total;
  
  /// 可用容量（每个实例）
  std::vector<FixedPoint> available;
};

/// 节点资源实例
struct NodeResourceInstances {
  /// 资源 ID 到实例的映射
  absl::flat_hash_map<ResourceID, ResourceInstanceCapacities> resources;
};

/// 任务资源实例
struct TaskResourceInstances {
  /// 分配给任务的资源实例
  absl::flat_hash_map<ResourceID, std::vector<FixedPoint>> resources;
  
  /// 调试信息
  std::string DebugString() const {
    std::stringstream ss;
    for (const auto &[resource_id, instances] : resources) {
      ss << ResourceID_ToString(resource_id) << ": [";
      for (const auto &instance : instances) {
        ss << instance.Double() << ", ";
      }
      ss << "] ";
    }
    return ss.str();
  }
};
```

### 2.3 资源实例示例

```
节点有 4 个 CPU，表示为 4 个实例：
  total: [1.0, 1.0, 1.0, 1.0]
  available: [1.0, 1.0, 1.0, 1.0]

任务 A 请求 1.5 CPU，分配：
  allocated: [1.0, 0.5]
  
节点剩余资源：
  available: [0, 0.5, 1.0, 1.0]

任务 B 请求 1.2 CPU，分配：
  allocated: [0.5, 0.7]
  
节点剩余资源：
  available: [0, 0, 0.3, 1.0]
```

### 2.4 资源追踪更新

```cpp
void LocalResourceManager::UpdateAvailableObjectStoreMemResource() {
  // 1. 获取 Object Store 使用情况
  int64_t used = get_used_object_store_memory_();
  int64_t total = local_resources_.resources[kObjectStoreMemory_ResourceId]
                      .total[0].Double();
  
  // 2. 计算可用量
  int64_t available = std::max<int64_t>(0, total - used);
  
  // 3. 更新可用资源
  local_resources_.resources[kObjectStoreMemory_ResourceId].available[0] = 
      FixedPoint(available);
  
  // 4. 触发资源变更通知
  if (resource_change_listener_) {
    NodeResources resources = ResourceInstancesToNodeResources();
    resource_change_listener_(resources);
  }
}
```

---

## 3. 资源分配和释放

### 3.1 任务资源分配流程

```
TaskSpec {CPU: 2.5, GPU: 1, memory: 1GB}
      │
      v
LocalResourceManager::AllocateLocalTaskResources()
      │
      ├─> 1. 验证资源是否足够
      │   for each (resource_id, demand):
      │     total_available = sum(available instances)
      │     if total_available < demand:
      │       return false
      │
      ├─> 2. 分配资源实例（贪心算法）
      │   for each (resource_id, demand):
      │     remaining = demand
      │     allocated_instances = []
      │     
      │     for instance in available_instances:
      │       if instance > 0 && remaining > 0:
      │         to_allocate = min(instance, remaining)
      │         allocated_instances.append(to_allocate)
      │         instance -= to_allocate
      │         remaining -= to_allocate
      │
      ├─> 3. 记录分配结果
      │   TaskResourceInstances {
      │     CPU: [1.0, 1.0, 0.5],
      │     GPU: [1.0],
      │     memory: [1073741824]
      │   }
      │
      └─> 4. 触发资源变更事件
          OnResourceOrStateChanged()
```

### 3.2 AllocateLocalTaskResources 实现

```cpp
bool LocalResourceManager::AllocateLocalTaskResources(
    const absl::flat_hash_map<std::string, double> &task_resources,
    std::shared_ptr<TaskResourceInstances> task_allocation) {
  
  // 1. 转换资源映射
  absl::flat_hash_map<ResourceID, FixedPoint> resource_demands;
  
  for (const auto &[resource_name, demand] : task_resources) {
    ResourceID resource_id = ResourceID_FromString(resource_name);
    resource_demands[resource_id] = FixedPoint(demand);
  }
  
  // 2. 验证资源是否足够
  for (const auto &[resource_id, demand] : resource_demands) {
    if (!HasSufficientResource(resource_id, demand)) {
      RAY_LOG(WARNING) << "Insufficient resource: " 
                       << ResourceID_ToString(resource_id)
                       << ", demand: " << demand.Double();
      return false;
    }
  }
  
  // 3. 执行分配
  for (const auto &[resource_id, demand] : resource_demands) {
    std::vector<FixedPoint> allocated;
    
    if (!AllocateResourceInstances(resource_id, demand, &allocated)) {
      // 分配失败，回滚之前的分配
      RollbackAllocation(task_allocation);
      return false;
    }
    
    // 记录分配的实例
    task_allocation->Set(resource_id, allocated);
  }
  
  // 4. 通知资源变更
  OnResourceOrStateChanged();
  
  return true;
}
```

### 3.3 资源实例分配算法

```cpp
bool LocalResourceManager::AllocateResourceInstances(
    ResourceID resource_id,
    FixedPoint demand,
    std::vector<FixedPoint> *allocated) {
  
  auto it = local_resources_.resources.find(resource_id);
  if (it == local_resources_.resources.end()) {
    return false;
  }
  
  auto &instances = it->second.available;
  FixedPoint remaining = demand;
  
  // 贪心算法：从第一个实例开始分配
  for (size_t i = 0; i < instances.size() && remaining > 0; i++) {
    if (instances[i] > 0) {
      // 计算从该实例分配的量
      FixedPoint to_allocate = std::min(instances[i], remaining);
      
      // 从实例中扣除
      instances[i] -= to_allocate;
      
      // 记录分配
      allocated->push_back(to_allocate);
      
      // 更新剩余需求
      remaining -= to_allocate;
    }
  }
  
  // 检查是否完全分配
  if (remaining > 0) {
    RAY_LOG(ERROR) << "Failed to allocate sufficient resource instances";
    return false;
  }
  
  return true;
}
```

### 3.4 资源释放流程

```cpp
void LocalResourceManager::FreeTaskResourceInstances(
    std::shared_ptr<TaskResourceInstances> task_allocation) {
  
  RAY_LOG(DEBUG) << "Freeing task resources: " 
                 << task_allocation->DebugString();
  
  // 1. 遍历所有分配的资源
  for (const auto &[resource_id, allocated_instances] : 
       task_allocation->Resources()) {
    
    // 2. 归还资源实例
    auto it = local_resources_.resources.find(resource_id);
    if (it == local_resources_.resources.end()) {
      RAY_LOG(WARNING) << "Resource not found: " 
                       << ResourceID_ToString(resource_id);
      continue;
    }
    
    auto &available_instances = it->second.available;
    
    // 3. 将分配的资源加回可用资源
    size_t instance_idx = 0;
    for (const auto &amount : allocated_instances) {
      // 找到可以归还的实例位置
      while (instance_idx < available_instances.size() &&
             available_instances[instance_idx] >= 
             it->second.total[instance_idx]) {
        instance_idx++;
      }
      
      if (instance_idx < available_instances.size()) {
        available_instances[instance_idx] += amount;
        instance_idx++;
      }
    }
  }
  
  // 4. 触发资源变更通知
  OnResourceOrStateChanged();
}
```

### 3.5 资源分配回滚

```cpp
void LocalResourceManager::RollbackAllocation(
    std::shared_ptr<TaskResourceInstances> task_allocation) {
  
  RAY_LOG(WARNING) << "Rolling back resource allocation";
  
  // 释放已分配的资源
  FreeTaskResourceInstances(task_allocation);
  
  // 清空分配记录
  task_allocation->Clear();
}
```

---

## 4. 集群资源视图更新

### 4.1 ClusterResourceScheduler

```cpp
// 来源: ray/src/ray/raylet/scheduling/cluster_resource_scheduler.h

class ClusterResourceScheduler {
 public:
  /// 获取集群资源管理器
  ClusterResourceManager &GetClusterResourceManager() {
    return cluster_resource_manager_;
  }
  
  /// 检查节点是否可调度
  bool IsSchedulableOnNode(
      const scheduling::NodeID &node_id,
      const ResourceRequest &resource_request) const;
  
  /// 获取最佳可调度节点
  scheduling::NodeID GetBestSchedulableNode(
      const ResourceRequest &resource_request,
      const SchedulingStrategy &strategy,
      bool actor_creation,
      bool force_spillback,
      bool *is_infeasible);
  
 private:
  /// 集群资源管理器
  ClusterResourceManager cluster_resource_manager_;
  
  /// 本地节点 ID
  scheduling::NodeID local_node_id_;
};
```

### 4.2 资源视图同步

```cpp
void Raylet::OnLocalResourcesChanged(const NodeResources &resources) {
  // 1. 更新本地集群视图
  cluster_resource_scheduler_->GetClusterResourceManager()
      .UpdateNode(
          scheduling::NodeID(self_node_id_.Binary()),
          resources);
  
  // 2. 构造资源同步消息
  syncer::ResourceViewSyncMessage sync_message;
  sync_message.set_node_id(self_node_id_.Binary());
  sync_message.set_timestamp(current_time_ms());
  
  // 3. 填充总资源
  auto *resources_total = sync_message.mutable_resources_total();
  for (const auto &[resource_id, amount] : resources.total.Resources()) {
    std::string resource_name = ResourceID_ToString(resource_id);
    (*resources_total)[resource_name] = amount.Double();
  }
  
  // 4. 填充可用资源
  auto *resources_available = sync_message.mutable_resources_available();
  for (const auto &[resource_id, amount] : resources.available.Resources()) {
    std::string resource_name = ResourceID_ToString(resource_id);
    (*resources_available)[resource_name] = amount.Double();
  }
  
  // 5. 广播到集群（通过 Ray Syncer）
  if (ray_syncer_) {
    ray_syncer_->BroadcastMessage(sync_message);
  }
  
  // 6. 发送到 GCS（心跳）
  SendResourceUpdateToGcs(resources);
}
```

### 4.3 接收远程资源更新

```cpp
void Raylet::HandleResourcesChanged(
    const syncer::ResourceViewSyncMessage &message) {
  
  NodeID node_id = NodeID::FromBinary(message.node_id());
  
  if (node_id == self_node_id_) {
    return;  // 忽略自己的消息
  }
  
  RAY_LOG(DEBUG) << "Received resource update from node: " << node_id;
  
  // 1. 构造 NodeResources
  NodeResources node_resources;
  
  for (const auto &[resource_name, amount] : message.resources_total()) {
    ResourceID resource_id = ResourceID_FromString(resource_name);
    node_resources.total.Set(resource_id, FixedPoint(amount));
  }
  
  for (const auto &[resource_name, amount] : message.resources_available()) {
    ResourceID resource_id = ResourceID_FromString(resource_name);
    node_resources.available.Set(resource_id, FixedPoint(amount));
  }
  
  // 2. 更新集群资源视图
  cluster_resource_scheduler_->GetClusterResourceManager()
      .AddOrUpdateNode(
          scheduling::NodeID(node_id.Binary()),
          node_resources);
  
  // 3. 触发重新调度（可能有等待的任务可以调度了）
  cluster_task_manager_->ScheduleAndDispatchTasks();
}
```

### 4.4 资源视图一致性

```
时刻 T0: Node A 更新资源
  ├─> Local: CPU available: 4 -> 2
  ├─> Broadcast to cluster
  └─> Report to GCS

时刻 T1: Node B 收到更新
  ├─> Update cluster view
  ├─> Node A: CPU available: 2
  └─> Trigger scheduling

时刻 T2: GCS 收到更新
  ├─> Update global view
  └─> Persist to storage

最终一致性：
  - 所有节点最终看到相同的资源状态
  - 可能有短暂不一致（网络延迟）
  - 通过心跳和重试保证收敛
```

---

## 5. Placement Group 资源预留

### 5.1 Placement Group 概念

**Placement Group (PG)** 是 Ray 的资源预留和放置约束机制：

```python
# 创建 Placement Group
pg = ray.util.placement_group([
    {"CPU": 2, "GPU": 1},  # Bundle 0
    {"CPU": 2, "GPU": 1},  # Bundle 1
    {"CPU": 4},            # Bundle 2
], strategy="STRICT_PACK")

# 在 PG 中调度任务
@ray.remote
def task():
    pass

ray.get(task.options(
    placement_group=pg,
    placement_group_bundle_index=0
).remote())
```

### 5.2 Bundle 资源预留

```cpp
// 来源: ray/src/ray/raylet/scheduling/local_resource_manager.cc

bool LocalResourceManager::PrepareBundle(
    const BundleID &bundle_id,
    const absl::flat_hash_map<std::string, double> &bundle_resources) {
  
  RAY_LOG(INFO) << "Preparing bundle: " << bundle_id.first 
                << ", " << bundle_id.second;
  
  // 1. 验证资源是否足够
  for (const auto &[resource_name, demand] : bundle_resources) {
    ResourceID resource_id = ResourceID_FromString(resource_name);
    
    if (!HasSufficientResource(resource_id, FixedPoint(demand))) {
      RAY_LOG(WARNING) << "Insufficient resource for bundle: " 
                       << resource_name;
      return false;
    }
  }
  
  // 2. 预留资源（类似任务分配）
  auto bundle_allocation = std::make_shared<TaskResourceInstances>();
  
  bool success = AllocateLocalTaskResources(
      bundle_resources,
      bundle_allocation);
  
  if (!success) {
    return false;
  }
  
  // 3. 记录 Bundle 资源
  bundle_resource_allocations_[bundle_id] = bundle_allocation;
  
  // 4. 创建 PG 专用资源标签
  CreatePlacementGroupResources(bundle_id, bundle_resources);
  
  RAY_LOG(INFO) << "Bundle prepared successfully: " << bundle_id.first;
  
  return true;
}
```

### 5.3 PG 资源标签

```cpp
void LocalResourceManager::CreatePlacementGroupResources(
    const BundleID &bundle_id,
    const absl::flat_hash_map<std::string, double> &bundle_resources) {
  
  const auto &[pg_id, bundle_index] = bundle_id;
  
  // 为每个资源创建带 PG 标签的版本
  for (const auto &[resource_name, amount] : bundle_resources) {
    // 生成 PG 资源名称
    // 格式: CPU_group_{pg_id}_{bundle_index}
    std::string pg_resource_name = FormatPlacementGroupResource(
        resource_name,
        pg_id,
        bundle_index);
    
    ResourceID pg_resource_id = ResourceID_FromString(pg_resource_name);
    
    // 创建资源实例
    std::vector<FixedPoint> instances = {FixedPoint(amount)};
    
    AddLocalResourceInstances(pg_resource_id, instances);
    
    RAY_LOG(DEBUG) << "Created PG resource: " << pg_resource_name 
                   << " = " << amount;
  }
}
```

### 5.4 Bundle 资源释放

```cpp
void LocalResourceManager::ReturnBundle(const BundleID &bundle_id) {
  RAY_LOG(INFO) << "Returning bundle: " << bundle_id.first;
  
  // 1. 查找 Bundle 分配
  auto it = bundle_resource_allocations_.find(bundle_id);
  if (it == bundle_resource_allocations_.end()) {
    RAY_LOG(WARNING) << "Bundle not found: " << bundle_id.first;
    return;
  }
  
  // 2. 释放资源实例
  FreeTaskResourceInstances(it->second);
  
  // 3. 删除 PG 专用资源
  DeletePlacementGroupResources(bundle_id);
  
  // 4. 清理记录
  bundle_resource_allocations_.erase(it);
  
  RAY_LOG(INFO) << "Bundle returned successfully: " << bundle_id.first;
}
```

### 5.5 PG 调度约束

```cpp
bool ClusterResourceScheduler::IsSchedulableOnNode(
    const scheduling::NodeID &node_id,
    const ResourceRequest &resource_request) const {
  
  const auto &node_resources = GetNodeResources(node_id);
  
  // 1. 检查普通资源
  for (const auto &[resource_id, demand] : resource_request.resources_map) {
    FixedPoint available = node_resources.available.Get(resource_id);
    
    if (available < demand) {
      return false;
    }
  }
  
  // 2. 如果指定了 Placement Group，检查 PG 资源
  if (resource_request.placement_group_id.has_value()) {
    const auto &pg_id = resource_request.placement_group_id.value();
    int bundle_index = resource_request.bundle_index;
    
    // 检查 PG 专用资源是否存在
    for (const auto &[resource_id, demand] : resource_request.resources_map) {
      std::string pg_resource_name = FormatPlacementGroupResource(
          ResourceID_ToString(resource_id),
          pg_id,
          bundle_index);
      
      ResourceID pg_resource_id = ResourceID_FromString(pg_resource_name);
      
      FixedPoint pg_available = node_resources.available.Get(pg_resource_id);
      
      if (pg_available < demand) {
        return false;  // PG 资源不足
      }
    }
  }
  
  return true;
}
```

---

## 6. 资源调度优化

### 6.1 资源碎片化问题

```
问题示例：
  节点有 8 CPU，当前状态：
    Instance 0: 0.1 available
    Instance 1: 0.2 available
    Instance 2: 0.3 available
    Instance 3: 0.1 available
    Instance 4: 0 available
    Instance 5: 0 available
    Instance 6: 0 available
    Instance 7: 0 available
  
  总可用: 0.7 CPU
  但无法满足 0.5 CPU 的请求（需要连续实例）

解决方案：
  - 定期整理碎片
  - 使用更灵活的分配算法
  - 优先分配到同一实例
```

### 6.2 资源整理

```cpp
void LocalResourceManager::DefragmentResources() {
  RAY_LOG(INFO) << "Defragmenting resources...";
  
  for (auto &[resource_id, capacities] : local_resources_.resources) {
    auto &available = capacities.available;
    auto &total = capacities.total;
    
    // 1. 计算总可用量
    FixedPoint total_available = 0;
    for (const auto &instance : available) {
      total_available += instance;
    }
    
    // 2. 重新分布到实例
    // 优先填满前面的实例
    size_t idx = 0;
    FixedPoint remaining = total_available;
    
    for (auto &instance : available) {
      if (remaining >= total[idx]) {
        instance = total[idx];
        remaining -= total[idx];
      } else {
        instance = remaining;
        remaining = 0;
      }
      idx++;
    }
  }
  
  OnResourceOrStateChanged();
}
```

### 6.3 智能资源分配

```cpp
bool LocalResourceManager::AllocateResourceInstancesSmart(
    ResourceID resource_id,
    FixedPoint demand,
    std::vector<FixedPoint> *allocated) {
  
  auto &instances = local_resources_.resources[resource_id].available;
  
  // 策略 1: 优先使用单个实例（减少碎片）
  for (size_t i = 0; i < instances.size(); i++) {
    if (instances[i] >= demand) {
      // 单个实例足够，直接分配
      instances[i] -= demand;
      allocated->push_back(demand);
      return true;
    }
  }
  
  // 策略 2: 使用最少实例数（贪心，大实例优先）
  std::vector<std::pair<size_t, FixedPoint>> sorted_instances;
  for (size_t i = 0; i < instances.size(); i++) {
    if (instances[i] > 0) {
      sorted_instances.push_back({i, instances[i]});
    }
  }
  
  // 按容量降序排序
  std::sort(sorted_instances.begin(), sorted_instances.end(),
            [](const auto &a, const auto &b) {
              return a.second > b.second;
            });
  
  FixedPoint remaining = demand;
  for (const auto &[idx, capacity] : sorted_instances) {
    if (remaining <= 0) break;
    
    FixedPoint to_allocate = std::min(capacity, remaining);
    instances[idx] -= to_allocate;
    allocated->push_back(to_allocate);
    remaining -= to_allocate;
  }
  
  return remaining <= 0;
}
```

### 6.4 资源预留策略

```cpp
// 为关键任务预留资源
void LocalResourceManager::ReserveResourcesForCriticalTasks(
    double reserve_ratio) {
  
  RAY_LOG(INFO) << "Reserving " << (reserve_ratio * 100) 
                << "% resources for critical tasks";
  
  for (auto &[resource_id, capacities] : local_resources_.resources) {
    // 计算预留量
    FixedPoint total_capacity = 0;
    for (const auto &capacity : capacities.total) {
      total_capacity += capacity;
    }
    
    FixedPoint reserved = total_capacity * reserve_ratio;
    
    // 记录预留
    reserved_resources_[resource_id] = reserved;
  }
}

bool LocalResourceManager::CanAllocateForNormalTask(
    ResourceID resource_id,
    FixedPoint demand) {
  
  // 检查是否会侵占预留资源
  auto it = reserved_resources_.find(resource_id);
  if (it == reserved_resources_.end()) {
    return true;
  }
  
  FixedPoint reserved = it->second;
  FixedPoint current_available = GetAvailableResource(resource_id);
  
  return (current_available - demand) >= reserved;
}
```

---

## 7. 实战示例

### 7.1 监控资源使用

```python
import ray
import time

ray.init(address="auto")

def monitor_resources():
    """持续监控资源使用情况"""
    
    while True:
        # 获取资源信息
        total = ray.cluster_resources()
        available = ray.available_resources()
        
        print("\n=== Resource Status ===")
        print(f"Time: {time.strftime('%H:%M:%S')}")
        
        # 计算使用率
        for resource in total:
            total_amount = total[resource]
            available_amount = available.get(resource, 0)
            used = total_amount - available_amount
            usage_pct = (used / total_amount * 100) if total_amount > 0 else 0
            
            print(f"{resource}:")
            print(f"  Total: {total_amount:.2f}")
            print(f"  Used: {used:.2f}")
            print(f"  Available: {available_amount:.2f}")
            print(f"  Usage: {usage_pct:.1f}%")
        
        time.sleep(5)

# 在后台运行监控
import threading
monitor_thread = threading.Thread(target=monitor_resources, daemon=True)
monitor_thread.start()

# 创建一些任务测试
@ray.remote(num_cpus=2)
def cpu_task():
    time.sleep(10)

tasks = [cpu_task.remote() for _ in range(4)]
ray.get(tasks)
```

### 7.2 测试资源碎片化

```python
import ray
import numpy as np

ray.init(num_cpus=8)

# 创建产生碎片的任务模式
@ray.remote(num_cpus=0.3)
def fragmenting_task(duration):
    time.sleep(duration)
    return "done"

print("Creating fragmentation...")

# 启动多个小任务
tasks = [fragmenting_task.remote(5) for _ in range(20)]

# 等待部分完成
time.sleep(2)

# 尝试分配大任务
@ray.remote(num_cpus=2)
def large_task():
    return "large task done"

print("\nAttempting to schedule large task...")
large_task_ref = large_task.remote()

# 监控调度
start = time.time()
result = ray.get(large_task_ref)
elapsed = time.time() - start

print(f"Large task completed in {elapsed:.2f}s")
print(f"Waiting time: {elapsed - 0:.2f}s")
```

### 7.3 Placement Group 使用

```python
import ray

ray.init(address="auto")

# 创建 Placement Group
pg = ray.util.placement_group([
    {"CPU": 2, "GPU": 1},  # Bundle 0
    {"CPU": 2, "GPU": 1},  # Bundle 1
], strategy="STRICT_PACK")

# 等待 PG 就绪
ray.get(pg.ready())

print(f"Placement Group created: {pg.id}")

# 在 PG 中调度任务
@ray.remote(num_cpus=1, num_gpus=0.5)
def pg_task(bundle_idx):
    import ray
    node_id = ray.get_runtime_context().get_node_id()
    return f"Task on bundle {bundle_idx}, node {node_id}"

# Bundle 0 的任务
tasks_bundle_0 = [
    pg_task.options(
        placement_group=pg,
        placement_group_bundle_index=0
    ).remote(0)
    for _ in range(2)
]

# Bundle 1 的任务
tasks_bundle_1 = [
    pg_task.options(
        placement_group=pg,
        placement_group_bundle_index=1
    ).remote(1)
    for _ in range(2)
]

# 获取结果
results = ray.get(tasks_bundle_0 + tasks_bundle_1)
print("\nResults:")
for result in results:
    print(f"  {result}")

# 清理
ray.util.remove_placement_group(pg)
```

### 7.4 自定义资源管理

```python
import ray

# 启动时定义自定义资源
ray.init(
    num_cpus=8,
    num_gpus=2,
    resources={
        "special_hardware": 4,
        "license_a": 10,
        "database_connection": 5
    }
)

# 使用自定义资源
@ray.remote(resources={"special_hardware": 1})
def use_special_hardware():
    return "Using special hardware"

@ray.remote(resources={"license_a": 1})
def use_license():
    return "Using license A"

@ray.remote(resources={"database_connection": 1})
def query_database():
    return "Querying database"

# 执行任务
hw_tasks = [use_special_hardware.remote() for _ in range(4)]
license_tasks = [use_license.remote() for _ in range(10)]
db_tasks = [query_database.remote() for _ in range(5)]

print("Special hardware tasks:", ray.get(hw_tasks))
print("License tasks:", ray.get(license_tasks))
print("Database tasks:", ray.get(db_tasks))

# 尝试超出资源限制
print("\nTrying to exceed limits...")
extra_hw_task = use_special_hardware.remote()  # 会等待

# 检查资源
print(f"Available resources: {ray.available_resources()}")
```

### 7.5 资源使用分析

```python
import ray
import time
import matplotlib.pyplot as plt

ray.init(address="auto")

def collect_resource_metrics(duration_seconds=60):
    """收集资源使用指标"""
    
    timestamps = []
    cpu_usage = []
    gpu_usage = []
    memory_usage = []
    
    start_time = time.time()
    
    while time.time() - start_time < duration_seconds:
        total = ray.cluster_resources()
        available = ray.available_resources()
        
        # 计算使用率
        cpu_total = total.get("CPU", 1)
        cpu_avail = available.get("CPU", 0)
        cpu_used_pct = (cpu_total - cpu_avail) / cpu_total * 100
        
        gpu_total = total.get("GPU", 1)
        gpu_avail = available.get("GPU", 0)
        gpu_used_pct = (gpu_total - gpu_avail) / gpu_total * 100
        
        mem_total = total.get("memory", 1)
        mem_avail = available.get("memory", 0)
        mem_used_pct = (mem_total - mem_avail) / mem_total * 100
        
        # 记录
        timestamps.append(time.time() - start_time)
        cpu_usage.append(cpu_used_pct)
        gpu_usage.append(gpu_used_pct)
        memory_usage.append(mem_used_pct)
        
        time.sleep(1)
    
    return timestamps, cpu_usage, gpu_usage, memory_usage

# 在后台运行工作负载
@ray.remote(num_cpus=2)
def workload():
    import numpy as np
    time.sleep(np.random.uniform(1, 5))
    return 1

# 持续提交任务
import threading

def submit_tasks():
    while True:
        ray.get([workload.remote() for _ in range(10)])
        time.sleep(5)

task_thread = threading.Thread(target=submit_tasks, daemon=True)
task_thread.start()

# 收集指标
print("Collecting metrics for 60 seconds...")
timestamps, cpu, gpu, memory = collect_resource_metrics(60)

# 可视化
plt.figure(figsize=(12, 6))
plt.plot(timestamps, cpu, label='CPU')
plt.plot(timestamps, gpu, label='GPU')
plt.plot(timestamps, memory, label='Memory')
plt.xlabel('Time (s)')
plt.ylabel('Usage (%)')
plt.title('Resource Usage Over Time')
plt.legend()
plt.grid(True)
plt.savefig('resource_usage.png')
print("Saved resource usage plot to resource_usage.png")
```

---

## 总结

### 资源管理关键机制

| 机制 | 实现 | 优势 |
|------|------|------|
| **资源实例** | 细粒度资源表示 | 精确分配和追踪 |
| **分布式视图** | 每个节点维护集群视图 | 本地快速调度决策 |
| **资源同步** | Ray Syncer + GCS 心跳 | 最终一致性保证 |
| **PG 预留** | 资源标签机制 | 强放置约束 |
| **智能分配** | 贪心 + 碎片整理 | 减少资源浪费 |
| **动态更新** | 实时资源变更通知 | 快速响应负载变化 |

### 最佳实践

1. **合理设置资源**:
   ```python
   # 避免过度请求
   @ray.remote(num_cpus=2)  # 实际只用 1 核
   def task():
       pass
   ```

2. **使用 Placement Group**:
   ```python
   # 需要资源保证时使用 PG
   pg = ray.util.placement_group([{"CPU": 4}])
   ```

3. **监控资源使用**:
   - 定期检查 `ray.available_resources()`
   - 使用 Dashboard 可视化
   - 设置资源告警

4. **避免资源碎片**:
   - 使用标准资源配置（如 1, 2, 4 CPU）
   - 定期重启长时间运行的集群
   - 批量释放资源

5. **自定义资源**:
   ```python
   # 为特殊硬件或配额管理使用自定义资源
   ray.init(resources={"tpu": 8})
   ```

---

**相关文档**：
- [Raylet_源码阅读指南.md](./Raylet_源码阅读指南.md) - Raylet 整体架构
- [Raylet_启动初始化详解.md](./Raylet_启动初始化详解.md) - 启动流程
- [Raylet_任务调度详解.md](./Raylet_任务调度详解.md) - 任务调度机制
- [GCS_资源管理详解.md](./GCS_资源管理详解.md) - GCS 资源管理

