# GCS 资源管理详解

本文档深入解析 Ray GCS 的资源管理机制，包括资源类型定义、资源跟踪统计、资源分配回收流程以及资源配额限制。

---

## 目录

1. [资源管理概述](#1-资源管理概述)
2. [资源类型和单位](#2-资源类型和单位)
3. [资源跟踪和统计](#3-资源跟踪和统计)
4. [资源分配和回收流程](#4-资源分配和回收流程)
5. [资源配额和限制](#5-资源配额和限制)
6. [资源视图同步机制](#6-资源视图同步机制)
7. [实战示例](#7-实战示例)

---

## 1. 资源管理概述

### 1.1 设计目标

Ray GCS 的资源管理系统旨在实现以下目标：

| 目标 | 描述 |
|------|------|
| **精确计量** | 使用定点数避免浮点误差，确保资源计算精确 |
| **高效跟踪** | 实时跟踪集群所有节点的资源使用情况 |
| **统一管理** | 统一管理 CPU、GPU、Memory、自定义资源 |
| **多层级支持** | 支持集群级、节点级、Task级资源管理 |
| **动态调整** | 支持动态添加/删除资源、更新资源容量 |
| **配额控制** | 支持节点排空（Draining）、资源配额限制 |

### 1.2 资源管理架构

```
┌─────────────────────────────────────────────────────────────────┐
│                        GCS 资源管理层                             │
│  ┌────────────────────────────────────────────────────────────┐ │
│  │           GcsResourceManager                               │ │
│  │  - HandleGetAllAvailableResources()                        │ │
│  │  - HandleGetAllTotalResources()                            │ │
│  │  - HandleGetAllResourceUsage()                             │ │
│  │  - UpdateFromResourceView()                                │ │
│  └──────────────────────────┬─────────────────────────────────┘ │
└─────────────────────────────┼───────────────────────────────────┘
                              │
                              v
┌─────────────────────────────────────────────────────────────────┐
│                   集群资源管理层                                  │
│  ┌────────────────────────────────────────────────────────────┐ │
│  │           ClusterResourceManager                           │ │
│  │  - nodes_: Map<NodeID, Node>                              │ │
│  │  - AddOrUpdateNode()                                       │ │
│  │  - RemoveNode()                                            │ │
│  │  - SubtractNodeAvailableResources()                        │ │
│  │  - AddNodeAvailableResources()                             │ │
│  └──────────────────────────┬─────────────────────────────────┘ │
└─────────────────────────────┼───────────────────────────────────┘
                              │
           ┌──────────────────┴──────────────────┐
           v                                     v
┌──────────────────────────┐        ┌──────────────────────────┐
│ Node (远程节点资源)       │        │ LocalResourceManager     │
│ - NodeResources total    │        │   (本地节点资源)          │
│ - NodeResources available│        │ - local_resources_       │
│ - labels                 │        │ - AllocateLocal          │
│                          │        │   TaskResources()        │
│                          │        │ - FreeTask               │
│                          │        │   ResourceInstances()    │
└──────────────────────────┘        └──────────────────────────┘
```

### 1.3 核心组件

| 组件 | 职责 |
|------|------|
| **GcsResourceManager** | GCS 层的资源管理器，处理资源查询 RPC，维护资源使用情况 |
| **ClusterResourceManager** | 维护整个集群的资源视图（所有节点的总资源和可用资源） |
| **LocalResourceManager** | 管理本地节点的资源，负责本地 Task 的资源分配和回收 |
| **NodeResources** | 表示单个节点的资源（total、available） |
| **ResourceSet** | 表示一组资源及其数量（如 {CPU: 4, GPU: 1}） |
| **FixedPoint** | 定点数类型，用于精确资源计量 |

---

## 2. 资源类型和单位

### 2.1 FixedPoint（定点数）

#### 2.1.1 为什么使用定点数

**问题**：浮点数（float/double）存在精度问题：
```python
# 浮点数精度问题示例
>>> 0.1 + 0.2
0.30000000000000004

# 资源计算中的问题
>>> 4.0 - 0.1 - 0.1 - 0.1 - 0.1 - 0.1 - 0.1 == 3.4
False
```

**解决方案**：使用定点数（Fixed-Point）：
- 将浮点数乘以一个固定的缩放因子（`kResourceUnitScaling = 10000`）
- 存储为整数进行计算
- 显示时再除以缩放因子

#### 2.1.2 FixedPoint 实现

```cpp
// 来源：ray/src/ray/common/scheduling/fixed_point.h

class FixedPoint {
 private:
  int64_t i_ = 0;  // 内部存储为整数

 public:
  // 构造函数：自动将 double 转换为定点数
  FixedPoint(double d) { 
    i_ = (int64_t)(d * kResourceUnitScaling);  // 10000倍
  }
  
  // 加法运算
  FixedPoint operator+(FixedPoint const &ru) const {
    FixedPoint res;
    res.i_ = i_ + ru.i_;  // 整数加法，无精度损失
    return res;
  }
  
  // 减法运算
  FixedPoint operator-(FixedPoint const &ru) const {
    FixedPoint res;
    res.i_ = i_ - ru.i_;  // 整数减法，无精度损失
    return res;
  }
  
  // 转换为 double
  double Double() const { 
    return round(i_) / kResourceUnitScaling;  // 除以10000
  }
  
  // 比较运算符
  bool operator==(FixedPoint const &ru1) const { return (i_ == ru1.i_); }
  bool operator<(FixedPoint const &ru1) const { return (i_ < ru1.i_); }
  bool operator>(FixedPoint const &ru1) const { return (i_ > ru1.i_); }
};
```

**示例**：

```cpp
// 使用 FixedPoint 避免精度问题
FixedPoint cpu(4.0);
cpu -= FixedPoint(0.1);
cpu -= FixedPoint(0.1);
cpu -= FixedPoint(0.1);
cpu -= FixedPoint(0.1);
cpu -= FixedPoint(0.1);
cpu -= FixedPoint(0.1);

// cpu.Double() == 3.4  ✓ 精确相等

// 对比浮点数
double cpu_double = 4.0;
cpu_double -= 0.1;
cpu_double -= 0.1;
cpu_double -= 0.1;
cpu_double -= 0.1;
cpu_double -= 0.1;
cpu_double -= 0.1;

// cpu_double == 3.4  ✗ 可能不相等（精度误差）
```

### 2.2 ResourceID（资源标识符）

#### 2.2.1 ResourceID 定义

```cpp
// 来源：ray/src/ray/common/scheduling/scheduling_ids.h

namespace scheduling {

// ResourceID 是资源的唯一标识符（64位整数）
// 高32位：资源名称的哈希值
// 低32位：保留（用于标识资源实例）
using ResourceID = int64_t;

}  // namespace scheduling
```

#### 2.2.2 预定义资源 ID

```cpp
// 来源：ray/src/ray/common/constants.h

// Ray 预定义的资源类型
const ResourceID kCPU_ResourceId;           // CPU
const ResourceID kGPU_ResourceId;           // GPU
const ResourceID kObjectStoreMemory_ResourceId;  // Object Store Memory
const ResourceID kMemory_ResourceId;        // Memory

// 特殊资源（用于放置组）
const ResourceID kBundle_ResourceId;        // PlacementGroup Bundle
```

#### 2.2.3 资源名称到 ResourceID 的映射

```cpp
// 来源：ray/src/ray/common/scheduling/scheduling_ids.cc

// 将资源名称转换为 ResourceID
ResourceID ResourceID_FromString(const std::string &resource_name) {
  // 使用 MurmurHash64A 计算资源名称的哈希值
  return static_cast<ResourceID>(MurmurHash64A(
      resource_name.data(), 
      resource_name.size(), 
      kMurmurHashSeed));
}

// 示例
ResourceID cpu_id = ResourceID_FromString("CPU");
ResourceID gpu_id = ResourceID_FromString("GPU");
ResourceID custom_id = ResourceID_FromString("custom_accelerator");
```

### 2.3 ResourceSet（资源集合）

#### 2.3.1 ResourceSet 定义

```cpp
// 来源：ray/src/ray/common/scheduling/resource_set.h

/// Represents a set of resources and their values.
/// If any resource value is changed to 0, the resource will be removed.
class ResourceSet {
 public:
  /// 构造函数
  explicit ResourceSet(
      const absl::flat_hash_map<std::string, double> &resource_map);
  
  /// 获取资源数量
  FixedPoint Get(ResourceID resource_id) const;
  
  /// 设置资源数量（值为0时自动移除）
  ResourceSet &Set(ResourceID resource_id, FixedPoint value);
  
  /// 检查是否包含某个资源
  bool Has(ResourceID resource_id) const;
  
  /// 资源加法
  ResourceSet operator+(const ResourceSet &other) const;
  
  /// 资源减法
  ResourceSet operator-(const ResourceSet &other) const;
  
  /// 检查是否为子集
  bool operator<=(const ResourceSet &other) const;
  
  /// 检查是否为超集
  bool operator>=(const ResourceSet &other) const;
  
  /// 判断是否为空
  bool IsEmpty() const;
  
  /// 获取资源映射
  absl::flat_hash_map<std::string, double> GetResourceMap() const;
  
 private:
  /// 内部存储：ResourceID -> FixedPoint
  absl::flat_hash_map<ResourceID, FixedPoint> resources_;
};
```

#### 2.3.2 ResourceSet 使用示例

```cpp
// 创建 ResourceSet
ResourceSet resources({
    {"CPU", 4.0},
    {"GPU", 2.0},
    {"memory", 8192.0}
});

// 添加资源
ResourceSet additional({{"CPU", 2.0}});
resources += additional;
// 现在 resources = {CPU: 6.0, GPU: 2.0, memory: 8192.0}

// 减去资源
ResourceSet used({{"CPU", 1.5}, {"GPU", 0.5}});
resources -= used;
// 现在 resources = {CPU: 4.5, GPU: 1.5, memory: 8192.0}

// 检查是否满足需求
ResourceSet demand({{"CPU", 2.0}, {"GPU", 1.0}});
bool can_satisfy = resources >= demand;  // true

// 获取某个资源的数量
double cpu_available = resources.Get(ResourceID_FromString("CPU")).Double();
```

### 2.4 NodeResources（节点资源）

#### 2.4.1 NodeResources 定义

```cpp
// 来源：ray/src/ray/common/scheduling/cluster_resource_data.h

/// Represents the resources of a node (total and available).
struct NodeResources {
  /// Total resources of the node.
  ResourceSet total;
  
  /// Available resources of the node.
  ResourceSet available;
  
  /// Node labels (for affinity scheduling).
  absl::flat_hash_map<std::string, std::string> labels;
  
  /// Whether the node is draining.
  bool is_draining = false;
  
  /// Object store memory usage.
  int64_t object_store_memory_used = 0;
};
```

#### 2.4.2 Node 结构

```cpp
// 来源：ray/src/ray/common/scheduling/cluster_resource_data.h

/// Represents a node in the cluster.
class Node {
 public:
  Node(const NodeResources &resources) : local_view_(resources) {}
  
  /// Get the local view of the node.
  const NodeResources &GetLocalView() const { return local_view_; }
  
  /// Get the mutable local view.
  NodeResources &GetMutableLocalView() { return local_view_; }
  
 private:
  /// The local view of this node's resources.
  NodeResources local_view_;
};
```

### 2.5 ResourceRequest（资源请求）

```cpp
// 来源：ray/src/ray/common/scheduling/cluster_resource_data.h

/// Represents a resource request (for a task/actor).
struct ResourceRequest {
  /// Required resources.
  absl::flat_hash_map<ResourceID, FixedPoint> resources_map;
  
  /// Whether this request requires object store memory.
  bool requires_object_store_memory = false;
  
  /// Check if the request is empty.
  bool IsEmpty() const { return resources_map.empty(); }
  
  /// Get a resource amount.
  FixedPoint Get(ResourceID resource_id) const;
};
```

---

## 3. 资源跟踪和统计

### 3.1 ClusterResourceManager（集群资源管理器）

#### 3.1.1 核心职责

```cpp
// 来源：ray/src/ray/raylet/scheduling/cluster_resource_manager.h

/// Class manages the resources view of the entire cluster.
/// This class is not thread safe.
class ClusterResourceManager {
 public:
  /// Add or update a node.
  void AddOrUpdateNode(
      scheduling::NodeID node_id,
      const NodeResources &node_resources);
  
  /// Remove a node from the cluster.
  bool RemoveNode(scheduling::NodeID node_id);
  
  /// Get the resource view of a node.
  const NodeResources &GetNodeResources(scheduling::NodeID node_id) const;
  
  /// Subtract available resources from a node.
  bool SubtractNodeAvailableResources(
      scheduling::NodeID node_id,
      const ResourceRequest &resource_request);
  
  /// Add available resources to a node.
  bool AddNodeAvailableResources(
      scheduling::NodeID node_id,
      const ResourceSet &resource_set);
  
  /// Check if a node has available resources.
  bool HasAvailableResources(
      scheduling::NodeID node_id,
      const ResourceRequest &resource_request,
      bool ignore_object_store_memory_requirement) const;
  
  /// Get all nodes in the cluster.
  const absl::flat_hash_map<scheduling::NodeID, Node> &GetResourceView() const {
    return nodes_;
  }
  
  /// Get the number of nodes.
  int64_t NumNodes() const { return nodes_.size(); }
  
 private:
  /// Map from node ID to node resources.
  absl::flat_hash_map<scheduling::NodeID, Node> nodes_;
};
```

#### 3.1.2 资源更新流程

```
Raylet 上报资源                  ClusterResourceManager
      │                                  │
      ├─> ResourceViewSyncMessage       │
      │   {                              │
      │     node_id: "node-1",          │
      │     total: {CPU: 8, GPU: 2},    │
      │     available: {CPU: 6, GPU: 1} │
      │   }                              │
      │                                  │
      v                                  v
┌─────────────────────────────────────────────────────────┐
│ UpdateNode(node_id, sync_message)                       │
│                                                          │
│ 1. 检查节点是否存在                                      │
│    if (!nodes_.contains(node_id)) {                     │
│      AddOrUpdateNode(node_id, ...);                     │
│    }                                                     │
│                                                          │
│ 2. 更新节点资源                                          │
│    auto &node = nodes_[node_id];                        │
│    node.GetMutableLocalView().total = total;            │
│    node.GetMutableLocalView().available = available;    │
│                                                          │
│ 3. 触发资源变更监听器                                    │
│    for (auto &listener : resource_changed_listeners_) { │
│      listener();                                        │
│    }                                                     │
└─────────────────────────────────────────────────────────┘
```

#### 3.1.3 资源减法实现

```cpp
// 来源：ray/src/ray/raylet/scheduling/cluster_resource_manager.cc

bool ClusterResourceManager::SubtractNodeAvailableResources(
    scheduling::NodeID node_id,
    const ResourceRequest &resource_request) {
  
  // 1. 检查节点是否存在
  auto it = nodes_.find(node_id);
  if (it == nodes_.end()) {
    return false;
  }
  
  // 2. 获取节点的可用资源
  auto &available = it->second.GetMutableLocalView().available;
  
  // 3. 遍历请求的资源，逐个减去
  for (const auto &[resource_id, demand] : resource_request.resources_map) {
    FixedPoint current = available.Get(resource_id);
    
    // 检查是否有足够的资源
    if (current < demand) {
      // 资源不足，不执行减法
      return false;
    }
    
    // 减去资源
    available.Set(resource_id, current - demand);
  }
  
  return true;
}
```

### 3.2 LocalResourceManager（本地资源管理器）

#### 3.2.1 本地资源实例

```cpp
// 来源：ray/src/ray/raylet/scheduling/local_resource_manager.h

class LocalResourceManager {
 public:
  /// Allocate local task resources.
  bool AllocateLocalTaskResources(
      const absl::flat_hash_map<std::string, double> &task_resources,
      std::shared_ptr<TaskResourceInstances> task_allocation);
  
  /// Free task resources.
  void FreeTaskResourceInstances(
      std::shared_ptr<TaskResourceInstances> task_allocation,
      bool record_idle_resource = true);
  
  /// Add local resource instances.
  void AddLocalResourceInstances(
      scheduling::ResourceID resource_id,
      const std::vector<FixedPoint> &instances);
  
  /// Delete a local resource.
  void DeleteLocalResource(scheduling::ResourceID resource_id);
  
  /// Get local resources.
  NodeResourceInstances GetLocalResources() const {
    return local_resources_;
  }
  
  /// Get available CPUs.
  double GetLocalAvailableCpus() const;
  
  /// Set node to draining state.
  void SetLocalNodeDraining(const rpc::DrainRayletRequest &drain_request);
  
  /// Check if node is draining.
  bool IsLocalNodeDraining() const { return drain_request_.has_value(); }
  
 private:
  /// Local node ID.
  scheduling::NodeID local_node_id_;
  
  /// Local node resources (at instance level).
  NodeResourceInstances local_resources_;
  
  /// Draining request (if node is draining).
  std::optional<rpc::DrainRayletRequest> drain_request_;
};
```

#### 3.2.2 资源实例（Resource Instances）

**概念**：资源可以被细分为多个实例（Instances），每个实例可以独立分配。

**示例**：
- Node 有 8 个 CPU
- 可以表示为 8 个 CPU 实例：`[1.0, 1.0, 1.0, 1.0, 1.0, 1.0, 1.0, 1.0]`
- Task 请求 2.5 CPU，分配 3 个实例：`[1.0, 1.0, 0.5]`
- 剩余 5.5 个 CPU：`[0.5, 1.0, 1.0, 1.0, 1.0]`

```cpp
// 来源：ray/src/ray/common/scheduling/resource_instance_set.h

/// Represents the instances of a resource.
struct ResourceInstanceCapacities {
  /// Total capacity of each instance.
  std::vector<FixedPoint> total;
  
  /// Available capacity of each instance.
  std::vector<FixedPoint> available;
};

struct NodeResourceInstances {
  /// Map from resource ID to instances.
  absl::flat_hash_map<ResourceID, ResourceInstanceCapacities> resources;
};
```

#### 3.2.3 本地资源分配算法

```cpp
// 来源：ray/src/ray/raylet/scheduling/local_resource_manager.cc

bool LocalResourceManager::AllocateTaskResourceInstances(
    const ResourceRequest &resource_request,
    std::shared_ptr<TaskResourceInstances> task_allocation) {
  
  for (const auto &[resource_id, demand] : resource_request.resources_map) {
    // 1. 获取该资源的所有实例
    auto &instances = local_resources_.resources[resource_id].available;
    
    // 2. 从实例中分配资源（贪心算法）
    FixedPoint remaining = demand;
    std::vector<double> allocated_instances;
    
    for (size_t i = 0; i < instances.size() && remaining > 0; ++i) {
      if (instances[i] > 0) {
        FixedPoint to_allocate = std::min(instances[i], remaining);
        
        // 从实例中减去分配的资源
        instances[i] -= to_allocate;
        
        // 记录分配的实例
        allocated_instances.push_back(to_allocate.Double());
        
        remaining -= to_allocate;
      }
    }
    
    // 3. 检查是否分配了足够的资源
    if (remaining > 0) {
      // 资源不足，回滚之前的分配
      return false;
    }
    
    // 4. 记录分配结果
    task_allocation->Set(resource_id, allocated_instances);
  }
  
  return true;
}
```

### 3.3 GcsResourceManager（GCS 资源管理器）

#### 3.3.1 核心职责

```cpp
// 来源：ray/src/ray/gcs/gcs_resource_manager.h

/// GCS resource manager is responsible for:
/// 1. Maintaining the resource view of the cluster
/// 2. Handling resource-related RPC requests (mainly from Autoscaler)
/// 3. Updating resource information from Raylet heartbeats
class GcsResourceManager {
 public:
  /// Handle get all available resources RPC.
  void HandleGetAllAvailableResources(
      rpc::GetAllAvailableResourcesRequest request,
      rpc::GetAllAvailableResourcesReply *reply,
      rpc::SendReplyCallback send_reply_callback);
  
  /// Handle get all total resources RPC.
  void HandleGetAllTotalResources(
      rpc::GetAllTotalResourcesRequest request,
      rpc::GetAllTotalResourcesReply *reply,
      rpc::SendReplyCallback send_reply_callback);
  
  /// Handle get all resource usage RPC.
  void HandleGetAllResourceUsage(
      rpc::GetAllResourceUsageRequest request,
      rpc::GetAllResourceUsageReply *reply,
      rpc::SendReplyCallback send_reply_callback);
  
  /// Update resource usage from a node.
  void UpdateFromResourceView(
      const NodeID &node_id,
      const syncer::ResourceViewSyncMessage &resource_view_sync_message);
  
  /// Update node normal task resources.
  void UpdateNodeNormalTaskResources(
      const NodeID &node_id,
      const rpc::ResourcesData &heartbeat);
  
 private:
  /// Cluster resource manager.
  ClusterResourceManager &cluster_resource_manager_;
  
  /// Node resource usage data.
  absl::flat_hash_map<NodeID, rpc::ResourcesData> node_resource_usages_;
};
```

#### 3.3.2 资源查询实现

```cpp
// 来源：ray/src/ray/gcs/gcs_resource_manager.cc

void GcsResourceManager::HandleGetAllAvailableResources(
    rpc::GetAllAvailableResourcesRequest request,
    rpc::GetAllAvailableResourcesReply *reply,
    rpc::SendReplyCallback send_reply_callback) {
  
  // 1. 遍历所有节点
  for (const auto &[node_id, node] : cluster_resource_manager_.GetResourceView()) {
    // 2. 获取节点的可用资源
    const auto &available = node.GetLocalView().available;
    
    // 3. 添加到 reply
    auto *resources = reply->add_resources_normal();
    
    // 4. 设置节点 ID
    resources->set_node_id(node_id.Binary());
    
    // 5. 设置可用资源
    for (const auto &[resource_id, amount] : available.Resources()) {
      auto *resource_map = resources->mutable_resources_available();
      std::string resource_name = ResourceID_ToString(resource_id);
      (*resource_map)[resource_name] = amount.Double();
    }
  }
  
  send_reply_callback(Status::OK(), nullptr, nullptr);
}
```

---

## 4. 资源分配和回收流程

### 4.1 Task 资源分配流程

```
Task 提交                      LocalResourceManager           ClusterResourceScheduler
    │                                  │                              │
    ├─> Task {CPU: 2, GPU: 1}         │                              │
    │                                  │                              │
    v                                  v                              │
┌─────────────────────────────────────────────────────────────────────┐
│ 1. 调度决策：选择节点                                                │
│    node_id = GetBestSchedulableNode(task_resources)                 │
│       │                                  │                          │
│       v                                  │                          │
│    返回 node_id (可能是本地或远程节点)    │                          │
└───────────────┬─────────────────────────────────────────────────────┘
                │
                v
┌───────────────────────────────────────────────────────────────────────┐
│ 2a. 本地节点分配（LocalResourceManager）                              │
│                                                                       │
│  AllocateLocalTaskResources(task_resources, task_allocation)         │
│    │                                                                  │
│    ├─> 为每个资源分配实例                                             │
│    │   CPU: 2.0 -> 分配 [1.0, 1.0]                                   │
│    │   GPU: 1.0 -> 分配 [1.0]                                        │
│    │                                                                  │
│    ├─> 更新 available instances                                      │
│    │   CPU instances: [1, 1, 1, 1, 1, 1] -> [0, 0, 1, 1, 1, 1]      │
│    │   GPU instances: [1, 1] -> [0, 1]                               │
│    │                                                                  │
│    └─> 记录 task_allocation                                          │
│        TaskResourceInstances {                                       │
│          CPU: [1.0, 1.0],                                            │
│          GPU: [1.0]                                                  │
│        }                                                              │
└───────────────────────────────────────────────────────────────────────┘
                │
                v
┌───────────────────────────────────────────────────────────────────────┐
│ 2b. 远程节点分配（ClusterResourceManager）                            │
│                                                                       │
│  SubtractNodeAvailableResources(node_id, task_resources)             │
│    │                                                                  │
│    ├─> 减去节点的可用资源                                             │
│    │   node.available.CPU -= 2.0                                     │
│    │   node.available.GPU -= 1.0                                     │
│    │                                                                  │
│    └─> 更新节点资源视图                                               │
│        Node resources: {                                             │
│          total: {CPU: 8, GPU: 2},                                    │
│          available: {CPU: 4, GPU: 0}  // 更新后                      │
│        }                                                              │
└───────────────────────────────────────────────────────────────────────┘
                │
                v
┌───────────────────────────────────────────────────────────────────────┐
│ 3. Task 执行                                                          │
│    - Worker 获得分配的资源                                            │
│    - 执行 Task                                                        │
└───────────────────────────────────────────────────────────────────────┘
```

### 4.2 Task 资源回收流程

```
Task 完成                    LocalResourceManager           ClusterResourceManager
    │                                │                              │
    ├─> Task完成，释放资源            │                              │
    │   task_allocation:              │                              │
    │   {CPU: [1.0, 1.0], GPU: [1.0]} │                              │
    │                                  │                              │
    v                                  v                              │
┌───────────────────────────────────────────────────────────────────────┐
│ 1a. 本地资源回收（LocalResourceManager）                              │
│                                                                       │
│  FreeTaskResourceInstances(task_allocation)                          │
│    │                                                                  │
│    ├─> 归还资源实例                                                   │
│    │   for each (resource_id, instances) in task_allocation:        │
│    │     AddResourceInstances(resource_id, instances)                │
│    │                                                                  │
│    ├─> 更新 available instances                                      │
│    │   CPU instances: [0, 0, 1, 1, 1, 1] -> [1, 1, 1, 1, 1, 1]      │
│    │   GPU instances: [0, 1] -> [1, 1]                               │
│    │                                                                  │
│    └─> 触发资源变更事件                                               │
│        OnResourceOrStateChanged()                                    │
└───────────────────────────────────────────────────────────────────────┘
                │
                v
┌───────────────────────────────────────────────────────────────────────┐
│ 1b. 远程资源回收（ClusterResourceManager）                            │
│                                                                       │
│  AddNodeAvailableResources(node_id, resource_set)                    │
│    │                                                                  │
│    ├─> 归还节点可用资源                                               │
│    │   node.available.CPU += 2.0                                     │
│    │   node.available.GPU += 1.0                                     │
│    │                                                                  │
│    └─> 更新节点资源视图                                               │
│        Node resources: {                                             │
│          total: {CPU: 8, GPU: 2},                                    │
│          available: {CPU: 6, GPU: 1}  // 回收后                      │
│        }                                                              │
└───────────────────────────────────────────────────────────────────────┘
                │
                v
┌───────────────────────────────────────────────────────────────────────┐
│ 2. 触发待调度任务的调度                                               │
│    - ScheduleAndGrantLeases()                                        │
│    - 尝试调度队列中的待处理任务                                       │
└───────────────────────────────────────────────────────────────────────┘
```

### 4.3 PlacementGroup 资源管理

#### 4.3.1 PlacementGroup 资源模型

PlacementGroup 使用 **资源标签（Resource Tagging）** 机制：

```
原始节点资源: {CPU: 8, GPU: 2}

创建 PlacementGroup (pg_123) with 2 Bundles:
  - Bundle 0: {CPU: 2, GPU: 1}
  - Bundle 1: {CPU: 2}

资源标签转换:
  Bundle 0 在 node-1:
    CPU_group_pg_123: 2.0  (原始 CPU 的一部分)
    GPU_group_pg_123: 1.0  (原始 GPU 的一部分)
  
  Bundle 1 在 node-2:
    CPU_group_pg_123: 2.0

节点资源视图:
  node-1: {
    CPU: 6,  // 8 - 2
    GPU: 1,  // 2 - 1
    CPU_group_pg_123: 2,
    GPU_group_pg_123: 1
  }
  
  node-2: {
    CPU: 6,  // 8 - 2
    GPU: 2,
    CPU_group_pg_123: 2
  }
```

#### 4.3.2 PlacementGroup 资源分配

```cpp
// 来源：ray/src/ray/gcs/gcs_placement_group_scheduler.cc

void GcsPlacementGroupScheduler::CommitBundleResources(...) {
  // 1. Raylet 收到 Commit 请求后，创建 PG 专用资源
  for (const auto &bundle : bundles) {
    PlacementGroupID pg_id = bundle.GetPlacementGroupID();
    int64_t bundle_index = bundle.GetBundleIndex();
    
    // 2. 为每个资源创建带 PG 标签的资源
    for (const auto &[resource_name, amount] : bundle.GetRequiredResources()) {
      // 原始资源名：CPU
      // PG 资源名：CPU_group_{pg_id}_{bundle_index}
      std::string pg_resource_name = FormatPlacementGroupResource(
          resource_name, pg_id, bundle_index);
      
      // 3. 从原始资源池中减去
      SubtractAvailableResources(resource_name, amount);
      
      // 4. 添加到 PG 资源池
      AddAvailableResources(pg_resource_name, amount);
    }
  }
}
```

#### 4.3.3 PlacementGroup 资源回收

```cpp
void GcsPlacementGroupScheduler::DestroyPlacementGroupBundleResources(
    const PlacementGroupID &placement_group_id) {
  
  // 1. 获取所有 Bundle 位置
  auto bundle_locations = GetBundleLocations(placement_group_id);
  
  for (const auto &[bundle_id, node_id] : bundle_locations) {
    // 2. 向 Raylet 发送 CancelResourceReserve 请求
    CancelResourceReserve(bundle_id.second, node_id);
  }
}

// Raylet 处理资源取消
void Raylet::HandleCancelResourceReserve(...) {
  // 1. 删除 PG 专用资源
  for (const auto &[pg_resource_name, amount] : bundle.GetRequiredResources()) {
    // 删除 CPU_group_{pg_id}_{bundle_index}
    DeleteResource(pg_resource_name);
    
    // 2. 归还原始资源
    std::string original_resource = ExtractOriginalResourceName(pg_resource_name);
    AddAvailableResources(original_resource, amount);
  }
}
```

---

## 5. 资源配额和限制

### 5.1 节点排空（Node Draining）

#### 5.1.1 Draining 概念

**节点排空（Draining）**：将节点标记为"正在排空"状态，不再接受新的 Task/Actor，等待现有工作负载完成后优雅下线。

**使用场景**：
- 节点维护
- 集群缩容
- 节点升级

#### 5.1.2 Draining API

```python
# Python API 示例
import ray

# 标记节点为 Draining 状态
ray.autoscaler.sdk.drain_node(
    node_id="node-123",
    reason=ray.autoscaler.sdk.DrainNodeReason.IDLE_TERMINATION,
    reason_message="Node is idle for 10 minutes",
    deadline_timestamp_ms=int(time.time() * 1000) + 60000  # 1分钟后强制下线
)
```

#### 5.1.3 Draining 实现

```cpp
// 来源：ray/src/ray/raylet/scheduling/local_resource_manager.cc

void LocalResourceManager::SetLocalNodeDraining(
    const rpc::DrainRayletRequest &drain_request) {
  
  // 1. 记录 Drain 请求
  drain_request_ = drain_request;
  
  // 2. 通知资源变更
  OnResourceOrStateChanged();
  
  // 3. 日志记录
  RAY_LOG(INFO) << "Node is draining. Reason: " 
                << DrainNodeReason_Name(drain_request.reason())
                << ", Deadline: " << drain_request.deadline_timestamp_ms();
}

bool LocalResourceManager::IsLocalNodeDraining() const {
  return drain_request_.has_value();
}
```

#### 5.1.4 Draining 对调度的影响

```cpp
// 来源：ray/src/ray/raylet/scheduling/cluster_resource_scheduler.cc

scheduling::NodeID ClusterResourceScheduler::GetBestSchedulableNode(...) {
  std::vector<scheduling::NodeID> candidate_nodes;
  
  for (const auto &node_id : cluster_resource_manager_.GetAllNodes()) {
    // 1. 跳过正在排空的节点
    if (cluster_resource_manager_.IsNodeDraining(node_id)) {
      RAY_LOG(DEBUG) << "Skipping draining node: " << node_id;
      continue;
    }
    
    // 2. 检查资源是否满足
    if (IsSchedulable(resource_request, node_id)) {
      candidate_nodes.push_back(node_id);
    }
  }
  
  // 3. 从候选节点中选择最佳节点
  return SelectBestNode(candidate_nodes);
}
```

#### 5.1.5 Draining 超时处理

```cpp
// 来源：ray/src/ray/raylet/scheduling/local_resource_manager.cc

void LocalResourceManager::CheckDrainingDeadline() {
  if (!IsLocalNodeDraining()) {
    return;
  }
  
  int64_t now_ms = current_sys_time_ms();
  int64_t deadline_ms = drain_request_->deadline_timestamp_ms();
  
  // 1. 检查是否超过 Deadline
  if (now_ms >= deadline_ms) {
    RAY_LOG(WARNING) << "Draining deadline exceeded. Shutting down gracefully.";
    
    // 2. 生成 NodeDeathInfo
    rpc::NodeDeathInfo death_info = DeathInfoFromDrainRequest();
    
    // 3. 调用优雅关闭回调
    shutdown_raylet_gracefully_(death_info);
  }
}
```

### 5.2 Object Store Memory 限制

#### 5.2.1 Object Store Memory 管理

```cpp
// 来源：ray/src/ray/raylet/scheduling/local_resource_manager.cc

void LocalResourceManager::UpdateAvailableObjectStoreMemResource() {
  // 1. 获取已使用的 Object Store Memory
  int64_t used = get_used_object_store_memory_();
  
  // 2. 获取总容量
  int64_t total = local_resources_.resources[kObjectStoreMemory_ResourceId]
                      .total[0].Double();
  
  // 3. 计算可用量
  int64_t available = std::max(0L, total - used);
  
  // 4. 更新可用资源
  local_resources_.resources[kObjectStoreMemory_ResourceId].available[0] = 
      FixedPoint(available);
  
  // 5. 触发资源变更事件
  OnResourceOrStateChanged();
}
```

#### 5.2.2 Object Store Memory 调度约束

```cpp
bool ClusterResourceScheduler::IsSchedulableOnNode(
    scheduling::NodeID node_id,
    const absl::flat_hash_map<std::string, double> &shape,
    const LabelSelector &label_selector,
    bool requires_object_store_memory) {
  
  // ... 其他资源检查 ...
  
  // Object Store Memory 特殊处理
  if (requires_object_store_memory) {
    double object_store_demand = shape.count("object_store_memory") > 0
                                   ? shape.at("object_store_memory")
                                   : 0.0;
    
    const auto &node_resources = GetNodeResources(node_id);
    double object_store_available = 
        node_resources.available.Get(kObjectStoreMemory_ResourceId).Double();
    
    // 检查是否有足够的 Object Store Memory
    if (object_store_available < object_store_demand) {
      return false;
    }
    
    // 检查 Pull Manager 是否已满
    if (get_pull_manager_at_capacity_()) {
      return false;
    }
  }
  
  return true;
}
```

### 5.3 资源配额（Resource Quotas）

#### 5.3.1 Per-Job 资源配额（未来特性）

虽然 Ray 当前没有显式的 Per-Job 资源配额，但可以通过以下方式实现：

```python
# 通过 PlacementGroup 实现 Job 资源配额
import ray

# Job 1: 最多使用 4 CPU + 1 GPU
pg_job1 = ray.util.placement_group([
    {"CPU": 4, "GPU": 1}
], strategy="STRICT_PACK", lifetime="detached", name="job1_quota")

# Job 1 的所有 Task/Actor 必须在这个 PlacementGroup 中
@ray.remote(
    scheduling_strategy=ray.PlacementGroupSchedulingStrategy(
        placement_group=pg_job1
    )
)
def task_in_job1():
    pass

# Job 2: 最多使用 8 CPU
pg_job2 = ray.util.placement_group([
    {"CPU": 8}
], strategy="STRICT_PACK", lifetime="detached", name="job2_quota")
```

#### 5.3.2 自定义资源配额

```python
# 为不同用户设置不同的自定义资源配额
import ray

# 启动集群时定义自定义资源
# ray start --head --resources='{"user_alice": 10, "user_bob": 5}'

# User Alice 的 Task（最多使用 10 个配额）
@ray.remote(resources={"user_alice": 1})
def alice_task():
    pass

# User Bob 的 Task（最多使用 5 个配额）
@ray.remote(resources={"user_bob": 1})
def bob_task():
    pass

# Alice 可以并发运行 10 个 Task
alice_tasks = [alice_task.remote() for _ in range(10)]

# Bob 只能并发运行 5 个 Task
bob_tasks = [bob_task.remote() for _ in range(5)]
```

---

## 6. 资源视图同步机制

### 6.1 资源同步协议

```
Raylet                            GCS Server
  │                                    │
  ├─> 定期发送 ResourceViewSyncMessage │
  │   {                                │
  │     node_id: "node-1",            │
  │     total: {CPU: 8, GPU: 2},      │
  │     available: {CPU: 5.5, GPU: 1},│
  │     resources_load: [...],        │
  │     is_draining: false             │
  │   }                                │
  │                                    │
  │<────────────────────────────────────┤
  │            ACK                      │
  │                                    │
  v                                    v
┌──────────────────────────────────────────────────────────────┐
│ GcsResourceManager::UpdateFromResourceView()                 │
│   │                                                           │
│   ├─> ClusterResourceManager::UpdateNode()                   │
│   │      └─> 更新节点资源视图                                │
│   │                                                           │
│   ├─> 触发资源变更监听器                                      │
│   │      └─> GcsActorScheduler::OnResourceChanged()          │
│   │      └─> ClusterLeaseManager::OnResourceChanged()        │
│   │                                                           │
│   └─> 更新 node_resource_usages_ (for Autoscaler)           │
└──────────────────────────────────────────────────────────────┘
```

### 6.2 ResourceViewSyncMessage 结构

```protobuf
// 来源：ray/src/ray/protobuf/ray_syncer.proto

message ResourceViewSyncMessage {
  // 节点 ID
  bytes node_id = 1;
  
  // 总资源
  map<string, double> resources_total = 2;
  
  // 可用资源
  map<string, double> resources_available = 3;
  
  // 节点标签
  map<string, string> labels = 4;
  
  // 是否正在排空
  bool is_draining = 5;
  
  // 排空 Deadline
  int64 draining_deadline_timestamp_ms = 6;
  
  // Object Store Memory 使用量
  int64 object_store_memory_used = 7;
  
  // 资源负载信息
  repeated ResourceLoad resources_load = 8;
}
```

### 6.3 资源同步频率

```cpp
// 来源：ray/src/ray/common/constants.h

// Raylet 向 GCS 发送资源更新的频率
constexpr int kResourceUpdatePeriodMs = 100;  // 100ms

// GCS 向 Autoscaler 报告资源使用的频率
constexpr int kAutoscalerResourceUpdatePeriodMs = 1000;  // 1s
```

---

## 7. 实战示例

### 7.1 监控集群资源

```python
import ray
import time

ray.init(address="auto")

def print_cluster_resources():
    # 获取集群总资源
    total_resources = ray.cluster_resources()
    print("\n=== Total Cluster Resources ===")
    for resource, amount in sorted(total_resources.items()):
        print(f"{resource}: {amount}")
    
    # 获取可用资源
    available_resources = ray.available_resources()
    print("\n=== Available Resources ===")
    for resource, amount in sorted(available_resources.items()):
        print(f"{resource}: {amount}")
    
    # 计算资源利用率
    print("\n=== Resource Utilization ===")
    for resource in total_resources:
        if resource in available_resources:
            total = total_resources[resource]
            available = available_resources[resource]
            used = total - available
            utilization = (used / total) * 100 if total > 0 else 0
            print(f"{resource}: {utilization:.1f}% ({used:.1f}/{total:.1f})")

# 初始状态
print_cluster_resources()

# 创建一些 Task 消耗资源
@ray.remote(num_cpus=2, num_gpus=0.5)
def resource_intensive_task():
    time.sleep(5)
    return "Done"

tasks = [resource_intensive_task.remote() for _ in range(5)]

print("\n\nAfter creating 5 tasks (2 CPU + 0.5 GPU each):")
print_cluster_resources()

# 等待 Task 完成
ray.get(tasks)

print("\n\nAfter tasks completed:")
print_cluster_resources()
```

### 7.2 自定义资源管理

```python
import ray

# 启动集群时定义自定义资源
# ray start --head --resources='{"special_hardware": 4, "license_a": 10}'

ray.init(address="auto")

# 示例 1: 使用特殊硬件资源
@ray.remote(resources={"special_hardware": 1})
class SpecialHardwareActor:
    def compute(self, data):
        # 使用特殊硬件进行计算
        return f"Processed {data} on special hardware"

# 创建 4 个 Actor（消耗所有 special_hardware）
actors = [SpecialHardwareActor.remote() for _ in range(4)]

# 第5个 Actor 会等待，因为 special_hardware 已耗尽
actor5 = SpecialHardwareActor.remote()

# 示例 2: 软件许可证配额
@ray.remote(resources={"license_a": 1})
def task_with_license():
    # 使用许可证 A
    return "Task completed with license A"

# 最多 10 个 Task 并发运行（许可证限制）
tasks = [task_with_license.remote() for _ in range(20)]

# 前 10 个 Task 会立即运行
# 后 10 个 Task 需要等待前面的完成后才能运行
results = ray.get(tasks)
```

### 7.3 节点排空示例

```python
import ray
from ray.autoscaler.sdk import drain_node
from ray.autoscaler.v2.schema import DrainNodeReason
import time

ray.init(address="auto")

# 获取所有节点
nodes = ray.nodes()
print("All nodes:")
for node in nodes:
    print(f"  - Node {node['NodeID']}: {node['Alive']}")

# 选择一个节点进行排空（假设有多个节点）
if len(nodes) > 1:
    target_node = nodes[1]['NodeID']
    
    # 标记节点为 Draining 状态
    drain_node(
        node_id=target_node,
        reason=DrainNodeReason.IDLE_TERMINATION,
        reason_message="Node is being drained for testing",
        deadline_timestamp_ms=int(time.time() * 1000) + 60000  # 1分钟后强制下线
    )
    
    print(f"\nNode {target_node} is now draining.")
    
    # 创建一些 Task，观察它们不会调度到 draining 节点
    @ray.remote(num_cpus=1)
    def test_task():
        node_id = ray.get_runtime_context().get_node_id()
        return node_id
    
    # 创建 10 个 Task
    tasks = [test_task.remote() for _ in range(10)]
    node_ids = ray.get(tasks)
    
    # 统计 Task 分布
    from collections import Counter
    distribution = Counter(node_ids)
    
    print("\nTask distribution:")
    for node_id, count in distribution.items():
        is_draining = " (DRAINING)" if node_id == target_node else ""
        print(f"  Node {node_id}: {count} tasks{is_draining}")
    
    # 验证没有 Task 调度到 draining 节点
    assert target_node not in node_ids, "Tasks should not be scheduled to draining node"
    print("\n✓ Verified: No tasks scheduled to draining node")
```

### 7.4 资源实例分配示例

```python
import ray

ray.init(address="auto", num_cpus=8)

# 示例：观察 CPU 实例分配
@ray.remote(num_cpus=2.5)
def cpu_task():
    import time
    time.sleep(5)
    return ray.get_runtime_context().get_assigned_resources()

# 创建 3 个 Task（每个 2.5 CPU）
# Node 有 8 CPU，可以表示为 8 个实例：[1, 1, 1, 1, 1, 1, 1, 1]
# Task 1: 分配 [1, 1, 0.5]，剩余 [0.5, 1, 1, 1, 1, 1]
# Task 2: 分配 [0.5, 1, 1]，剩余 [0, 1, 1, 1]
# Task 3: 分配 [1, 1, 0.5]，剩余 [0.5, 1]

tasks = [cpu_task.remote() for _ in range(3)]

# 获取每个 Task 分配的资源实例
for i, task in enumerate(tasks):
    try:
        resources = ray.get(task, timeout=10)
        print(f"Task {i} resources: {resources}")
    except Exception as e:
        print(f"Task {i} failed: {e}")
```

### 7.5 PlacementGroup 资源隔离

```python
import ray

ray.init(address="auto")

# 创建 PlacementGroup
pg = ray.util.placement_group([
    {"CPU": 4, "GPU": 1},
    {"CPU": 4, "GPU": 1}
], strategy="STRICT_PACK", name="training_pg")

ray.get(pg.ready())

# 在 PlacementGroup 中创建 Actor
@ray.remote(num_cpus=2, num_gpus=0.5)
class TrainingWorker:
    def train(self, data):
        # 训练逻辑
        return f"Trained on {data}"

# 4 个 Worker，每个使用 2 CPU + 0.5 GPU
# 总共 8 CPU + 2 GPU，正好占满 PlacementGroup
workers = [
    TrainingWorker.options(
        scheduling_strategy=ray.PlacementGroupSchedulingStrategy(
            placement_group=pg,
            placement_group_bundle_index=i // 2  # 每个 Bundle 2 个 Worker
        )
    ).remote()
    for i in range(4)
]

# 这些 Worker 的资源是从 PlacementGroup 分配的
# 不会影响集群中其他 Job 的资源

# 训练
results = ray.get([worker.train.remote(f"data_{i}") for i, worker in enumerate(workers)])
print(results)

# 清理
ray.util.remove_placement_group(pg)
```

---

## 总结

### 资源管理关键特性

| 特性 | 实现 |
|------|------|
| **资源类型** | FixedPoint、ResourceID、ResourceSet、NodeResources |
| **精确计量** | 使用定点数避免浮点误差 |
| **多层级管理** | GcsResourceManager、ClusterResourceManager、LocalResourceManager |
| **实例级分配** | 本地节点使用资源实例（Resource Instances）进行精细化管理 |
| **资源标签** | PlacementGroup 通过资源标签实现资源隔离 |
| **配额控制** | 节点排空（Draining）、Object Store Memory 限制 |
| **实时同步** | Raylet 每 100ms 向 GCS 同步资源视图 |

### 最佳实践

1. **合理设置资源需求**：
   - 避免过度请求资源（导致资源浪费）
   - 避免请求过少资源（导致 OOM 或性能问题）

2. **使用自定义资源实现配额**：
   - 为不同用户/团队分配不同的自定义资源
   - 通过资源请求控制并发度

3. **监控资源利用率**：
   - 定期检查 `ray.cluster_resources()` 和 `ray.available_resources()`
   - 使用 Prometheus 收集资源指标

4. **优雅下线节点**：
   - 使用 `drain_node` API 而不是直接 kill
   - 设置合理的 Deadline

5. **合理使用 PlacementGroup**：
   - 为分布式训练等场景创建 PlacementGroup
   - 避免创建过多小型 PlacementGroup（增加调度开销）

---

**相关文档**：
- [GCS_调度策略详解.md](./GCS_调度策略详解.md)
- [GCS_故障恢复详解.md](./GCS_故障恢复详解.md)
- [GCS_元数据管理详解.md](./GCS_元数据管理详解.md)

