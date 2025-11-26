# GCS 调度策略详解

本文档深入解析 Ray GCS 的调度策略，包括调度单元定义、资源匹配算法、亲和性规则以及租约机制。

---

## 目录

1. [调度系统概述](#1-调度系统概述)
2. [调度单元](#2-调度单元)
3. [资源匹配算法](#3-资源匹配算法)
4. [亲和性和反亲和性](#4-亲和性和反亲和性)
5. [租约和预留机制](#5-租约和预留机制)
6. [调度策略实现](#6-调度策略实现)
7. [实战示例](#7-实战示例)

---

## 1. 调度系统概述

### 1.1 设计目标

Ray GCS 的调度系统旨在实现以下目标：

| 目标 | 描述 |
|------|------|
| **高效调度** | 快速为 Actor、Task、PlacementGroup 找到合适的节点 |
| **资源最优化** | 最大化资源利用率，避免资源碎片化 |
| **策略灵活性** | 支持多种调度策略（HybridPolicy、Spread、Pack、Random） |
| **亲和性支持** | 支持节点亲和性、反亲和性，满足应用的位置约束 |
| **租约管理** | 通过租约机制确保资源原子性分配，避免竞态条件 |
| **可扩展性** | 支持大规模集群（数千节点）的高效调度 |

### 1.2 调度系统架构

```
┌─────────────────────────────────────────────────────────────────┐
│                        调度请求入口                               │
│  ┌─────────────────┐  ┌──────────────────┐  ┌───────────────┐  │
│  │  GcsActorMgr    │  │  GcsPGManager    │  │  Raylet       │  │
│  │  (Actor调度)    │  │  (PG调度)        │  │  (Task调度)   │  │
│  └────────┬────────┘  └────────┬─────────┘  └───────┬───────┘  │
└───────────┼────────────────────┼────────────────────┼───────────┘
            │                    │                    │
            v                    v                    v
┌─────────────────────────────────────────────────────────────────┐
│                        调度器层                                   │
│  ┌─────────────────┐  ┌──────────────────┐  ┌───────────────┐  │
│  │ GcsActorScheduler│  │GcsPGScheduler    │  │ClusterLeaseMgr│  │
│  │ - Schedule()    │  │ - Schedule()     │  │ - Queue&      │  │
│  │ - LeaseWorker   │  │ - 2PC (Prepare+  │  │   Schedule()  │  │
│  │                 │  │   Commit)        │  │               │  │
│  └────────┬────────┘  └────────┬─────────┘  └───────┬───────┘  │
└───────────┼────────────────────┼────────────────────┼───────────┘
            │                    │                    │
            └────────────────────┼────────────────────┘
                                 v
┌─────────────────────────────────────────────────────────────────┐
│                  资源调度和策略层                                 │
│  ┌────────────────────────────────────────────────────────────┐ │
│  │           ClusterResourceScheduler                         │ │
│  │  ┌──────────────────────┐  ┌──────────────────────────┐   │ │
│  │  │ GetBestSchedulable   │  │ Schedule()               │   │ │
│  │  │ Node()               │  │ (Bundle Scheduling)      │   │ │
│  │  └──────────┬───────────┘  └───────────┬──────────────┘   │ │
│  └─────────────┼─────────────────────────┼────────────────────┘ │
│                │                          │                      │
│                v                          v                      │
│  ┌─────────────────────────┐  ┌─────────────────────────────┐  │
│  │ HybridSchedulingPolicy  │  │ SpreadSchedulingPolicy      │  │
│  │ RandomSchedulingPolicy  │  │ PackSchedulingPolicy        │  │
│  └─────────────────────────┘  └─────────────────────────────┘  │
└──────────────────────────┬──────────────────────────────────────┘
                           │
                           v
┌─────────────────────────────────────────────────────────────────┐
│                  资源管理层                                       │
│  ┌────────────────────────────────────────────────────────────┐ │
│  │           ClusterResourceManager                           │ │
│  │  - 维护集群所有节点的资源视图                               │ │
│  │  - AddNodeAvailableResources()                             │ │
│  │  - SubtractNodeAvailableResources()                        │ │
│  │  - GetNodeResources()                                      │ │
│  └────────────────────────────────────────────────────────────┘ │
│  ┌────────────────────────────────────────────────────────────┐ │
│  │           LocalResourceManager                             │ │
│  │  - 管理本地节点的资源                                       │ │
│  │  - AllocateLocalTaskResources()                            │ │
│  │  - FreeTaskResources()                                     │ │
│  └────────────────────────────────────────────────────────────┘ │
└─────────────────────────────────────────────────────────────────┘
```

### 1.3 核心组件

| 组件 | 职责 |
|------|------|
| **GcsActorScheduler** | 为 Actor 选择合适的节点并申请 Worker 租约 |
| **GcsPlacementGroupScheduler** | 为 PlacementGroup 的 Bundles 选择节点（支持多种放置策略） |
| **ClusterLeaseManager** | 管理 Task 的租约队列，调度 Task 到节点 |
| **ClusterResourceScheduler** | 核心调度器，实现资源匹配算法和策略选择 |
| **ClusterResourceManager** | 维护集群资源视图，跟踪每个节点的资源状态 |
| **LocalResourceManager** | 管理本地节点的资源分配和回收 |

---

## 2. 调度单元

### 2.1 Actor 调度单元

#### 2.1.1 Actor 定义

```cpp
// 来源：ray/src/ray/gcs/gcs_actor.h

class GcsActor {
 public:
  // Actor 的资源需求
  const ResourceRequest &GetResourceRequest() const;
  
  // Actor 的调度状态
  rpc::ActorTableData::ActorState GetState() const;
  
  // Actor 所在的节点
  NodeID GetNodeID() const;
  
  // Actor 使用的 Worker
  WorkerID GetWorkerID() const;
  
  // Actor 已获取的资源
  const ResourceRequest &GetAcquiredResources() const;
  void SetAcquiredResources(ResourceRequest &&resource_request);
};
```

#### 2.1.2 Actor 调度流程

```
1. GcsActorManager::Schedule(actor)
      │
      v
2. GcsActorScheduler::Schedule(actor)
      │
      ├─> ScheduleByGcs(actor)  [GCS调度模式]
      │      │
      │      v
      │   ClusterResourceScheduler::GetBestSchedulableNode()
      │      │
      │      v
      │   LeaseWorkerFromNode(actor, node)
      │      │
      │      v
      │   ClusterLeaseManager::QueueAndScheduleLease()
      │      │
      │      v
      │   [租约成功] HandleWorkerLeaseGrantedReply()
      │      │
      │      v
      │   CreateActorOnWorker(actor, worker)
      │      │
      │      v
      │   [RPC] raylet_client->PushActorCreationTask()
      │      │
      │      v
      │   [成功] schedule_success_handler(actor)
      │
      └─> ScheduleByRaylet(actor)  [Raylet调度模式]
             │
             v
          选择目标 Raylet（Owner节点或随机节点）
             │
             v
          [RPC] raylet_client->RequestWorkerLease()
             │
             v
          Raylet 本地调度并返回 Worker
```

**关键代码**：

```cpp
// 来源：ray/src/ray/gcs/gcs_actor_scheduler.cc

void GcsActorScheduler::Schedule(std::shared_ptr<GcsActor> actor) {
  if (RayConfig::instance().gcs_actor_scheduling_enabled()) {
    // GCS 调度模式：GCS 直接选择节点
    ScheduleByGcs(actor);
  } else {
    // Raylet 调度模式：转发给 Raylet 调度
    ScheduleByRaylet(actor);
  }
}

void GcsActorScheduler::ScheduleByGcs(std::shared_ptr<GcsActor> actor) {
  // 创建租约规格
  auto lease_spec = actor->GetLeaseSpecification();
  
  // 通过 ClusterLeaseManager 排队并调度
  cluster_lease_manager_.QueueAndScheduleLease(
      lease_spec,
      /*grant_or_reject=*/false,
      /*is_selected_based_on_locality=*/false,
      reply,
      [this, actor, reply](Status status, ...) {
        if (status.ok()) {
          // 租约成功，创建 Actor
          HandleWorkerLeaseGrantedReply(actor, reply);
        } else {
          // 租约失败，重试或报告失败
          schedule_failure_handler_(actor, failure_type, message);
        }
      });
}
```

### 2.2 PlacementGroup 调度单元

#### 2.2.1 PlacementGroup Bundle 定义

```protobuf
// 来源：ray/src/ray/protobuf/common.proto

message Bundle {
  // Bundle 的资源需求
  map<string, double> unit_resources = 1;
  // Bundle 所在的节点
  bytes node_id = 2;
  // Bundle 在 PlacementGroup 中的索引
  int64 bundle_id = 3;
}

message PlacementGroupSpec {
  // PlacementGroup ID
  bytes placement_group_id = 1;
  // Bundle 列表
  repeated Bundle bundles = 2;
  // 放置策略
  PlacementStrategy strategy = 3;
  // 软目标节点（亲和性）
  bytes soft_target_node_id = 4;
}

enum PlacementStrategy {
  UNSPECIFIED = 0;
  STRICT_PACK = 1;    // 所有 Bundle 尽量在同一节点
  PACK = 2;           // 尽量打包，但可以跨节点
  STRICT_SPREAD = 3;  // 所有 Bundle 必须在不同节点
  SPREAD = 4;         // 尽量分散，但可以共享节点
}
```

#### 2.2.2 PlacementGroup 调度流程

```
1. GcsPGManager::SchedulePendingPlacementGroups()
      │
      v
2. GcsPGScheduler::ScheduleUnplacedBundles(request)
      │
      v
3. 创建 SchedulingOptions（根据 strategy）
      │
      v
4. ClusterResourceScheduler::Schedule(bundles, options)
      │
      ├─> SpreadSchedulingPolicy::Schedule()  [STRICT_SPREAD]
      │      └─> 每个 Bundle 选择不同的节点
      │
      ├─> PackSchedulingPolicy::Schedule()    [STRICT_PACK]
      │      └─> 所有 Bundle 选择同一节点
      │
      └─> HybridSchedulingPolicy::Schedule()  [PACK / SPREAD]
             └─> 平衡资源利用和分散性
      │
      v
5. [两阶段提交 - Phase 1: PREPARE]
   PrepareResources(bundles, node)
      │
      v
   [RPC] raylet_client->PrepareBundleResources()
      │
      └─> Raylet 锁定资源（不真正分配）
      │
      v
   LeaseStatusTracker::MarkPrepareRequestReturned()
      │
      v
   [所有 PREPARE 请求成功]
      │
      v
6. [两阶段提交 - Phase 2: COMMIT]
   CommitResources(bundles, node)
      │
      v
   [RPC] raylet_client->CommitBundleResources()
      │
      └─> Raylet 真正分配资源
      │
      v
   LeaseStatusTracker::MarkCommitRequestReturned()
      │
      v
   [所有 COMMIT 请求成功]
      │
      v
7. placement_group->UpdateState(CREATED)
   success_callback(placement_group)
```

**关键代码**：

```cpp
// 来源：ray/src/ray/gcs/gcs_placement_group_scheduler.cc

void GcsPlacementGroupScheduler::ScheduleUnplacedBundles(
    const SchedulePgRequest &request) {
  auto placement_group = request.placement_group;
  
  // 1. 获取未放置的 Bundles
  auto unplaced_bundles = placement_group->GetUnplacedBundles();
  
  // 2. 创建调度选项
  auto options = CreateSchedulingOptions(
      placement_group->GetPlacementGroupID(),
      placement_group->GetStrategy(),
      placement_group->GetSoftTargetNode());
  
  // 3. 调用资源调度器进行调度
  auto result = cluster_resource_scheduler_.Schedule(
      GetResourceRequestsForBundles(unplaced_bundles),
      options);
  
  if (result.status.IsInfeasible()) {
    // 不可行，报告失败
    request.failure_callback(placement_group, /*is_feasible=*/false);
    return;
  }
  
  if (result.status.IsFailed()) {
    // 暂时失败，稍后重试
    request.failure_callback(placement_group, /*is_feasible=*/true);
    return;
  }
  
  // 4. 调度成功，创建 Lease Status Tracker
  auto lease_status_tracker = std::make_shared<LeaseStatusTracker>(
      placement_group, unplaced_bundles, schedule_map);
  
  placement_group_leasing_in_progress_[placement_group->GetPlacementGroupID()] =
      lease_status_tracker;
  
  // 5. Phase 1: PREPARE - 向所有节点发送 Prepare 请求
  for (const auto &[node_id, bundles_on_node] : grouped_bundles) {
    PrepareResources(
        bundles_on_node,
        gcs_node_manager_.GetAliveNode(node_id),
        [this, lease_status_tracker, bundle](Status status) {
          lease_status_tracker->MarkPrepareRequestReturned(node_id, bundle, status);
          
          if (lease_status_tracker->AllPrepareRequestsReturned()) {
            OnAllBundlePrepareRequestReturned(
                lease_status_tracker,
                request.failure_callback,
                request.success_callback);
          }
        });
  }
}
```

### 2.3 Task 调度单元

#### 2.3.1 Task 定义

```cpp
// Task 的资源需求由 TaskSpecification 描述
class TaskSpecification {
 public:
  // Task 需要的资源
  const ResourceSet &GetRequiredResources() const;
  
  // Task 的调度策略
  const rpc::SchedulingStrategy &GetSchedulingStrategy() const;
  
  // Task 是否是 Actor 创建任务
  bool IsActorCreationTask() const;
};
```

#### 2.3.2 Task 调度流程

```
1. Raylet 收到 Task
      │
      v
2. ClusterLeaseManager::QueueAndScheduleLease(lease)
      │
      v
3. 将 lease 加入 leases_to_schedule_ 队列
      │
      v
4. ScheduleAndGrantLeases()
      │
      v
5. ClusterResourceScheduler::GetBestSchedulableNode(lease)
      │
      ├─> 检查 SchedulingStrategy
      │     │
      │     ├─> NodeAffinitySchedulingStrategy
      │     │      └─> 优先选择指定节点
      │     │
      │     ├─> PlacementGroupSchedulingStrategy
      │     │      └─> 调度到 PlacementGroup 的某个 Bundle
      │     │
      │     └─> DefaultSchedulingStrategy
      │            └─> 使用 HybridPolicy 选择节点
      │
      v
6. 找到合适的节点
      │
      ├─> 本地节点: ScheduleOnNode(local_node_id, work)
      │      └─> local_lease_manager_.GrantLease()
      │
      └─> 远程节点: ScheduleOnNode(remote_node_id, work)
             └─> [Spillback] 发送给远程 Raylet 调度
```

### 2.4 调度单元对比

| 特性 | Actor | PlacementGroup Bundle | Task |
|------|-------|----------------------|------|
| **调度入口** | GcsActorScheduler | GcsPGScheduler | ClusterLeaseManager |
| **调度位置** | GCS (可选 Raylet) | GCS | Raylet |
| **资源粒度** | CPU、GPU、Memory、Custom | CPU、GPU、Memory、Custom | CPU、GPU、Memory、Custom |
| **持久化** | ✅ 持久化到 Redis | ✅ 持久化到 Redis | ❌ 不持久化 |
| **故障恢复** | ✅ 自动重启 | ✅ 自动重调度 | ✅ 重试（有限次数） |
| **调度策略** | Hybrid/Random | Spread/Pack/Hybrid | Hybrid/NodeAffinity/PGAffinity |
| **租约机制** | ✅ Worker Lease | ✅ 2PC (Prepare+Commit) | ✅ Worker Lease |

---

## 3. 资源匹配算法

### 3.1 资源模型

#### 3.1.1 资源类型

Ray 支持多种资源类型：

| 资源类型 | 描述 | 示例 |
|---------|------|------|
| **预定义资源** | Ray 内置的资源类型 | `CPU`, `GPU`, `memory`, `object_store_memory` |
| **自定义资源** | 用户定义的资源 | `TPU`, `custom_accelerator`, `licenses` |
| **节点标签** | 节点的标签（用于亲和性） | `node_type: worker`, `zone: us-west-1a` |

#### 3.1.2 资源表示

```cpp
// 来源：ray/common/scheduling/resource_set.h

class ResourceRequest {
 public:
  // 资源需求：资源名 -> 数量
  absl::flat_hash_map<std::string, double> resource_demand;
  
  // 是否满足资源需求
  bool IsEmpty() const { return resource_demand.empty(); }
  
  // 获取特定资源的需求量
  double Get(const std::string &resource_name) const;
};

class ResourceSet {
 public:
  // 资源集合：资源名 -> 数量
  absl::flat_hash_map<std::string, double> resources;
  
  // 检查是否能满足另一个资源请求
  bool IsSupersetOf(const ResourceRequest &other) const;
  
  // 减去资源
  void SubtractResourcesStrict(const ResourceRequest &other);
  
  // 添加资源
  void AddResourcesStrict(const ResourceRequest &other);
};
```

### 3.2 资源视图

#### 3.2.1 集群资源管理

```cpp
// 来源：ray/src/ray/raylet/scheduling/cluster_resource_manager.h

class ClusterResourceManager {
 public:
  // 添加或更新节点
  void AddOrUpdateNode(
      scheduling::NodeID node_id,
      const absl::flat_hash_map<std::string, double> &resource_map);
  
  // 删除节点
  void RemoveNode(scheduling::NodeID node_id);
  
  // 更新节点可用资源
  void AddNodeAvailableResources(
      scheduling::NodeID node_id,
      const ResourceSet &resource_set);
  
  void SubtractNodeAvailableResources(
      scheduling::NodeID node_id,
      const ResourceRequest &resource_request);
  
  // 获取节点资源
  const NodeResources *GetNodeResources(scheduling::NodeID node_id) const;
  
  // 获取所有节点 ID
  std::vector<scheduling::NodeID> GetAllNodes() const;
  
 private:
  // 每个节点的资源视图
  absl::flat_hash_map<scheduling::NodeID, NodeResources> nodes_;
};

struct NodeResources {
  // 总资源
  ResourceSet total;
  // 可用资源
  ResourceSet available;
  // 节点标签
  absl::flat_hash_map<std::string, std::string> labels;
};
```

### 3.3 调度算法

#### 3.3.1 IsSchedulable 检查

```cpp
// 来源：ray/src/ray/raylet/scheduling/cluster_resource_scheduler.cc

bool ClusterResourceScheduler::IsSchedulable(
    const ResourceRequest &resource_request,
    scheduling::NodeID node_id) const {
  // 1. 获取节点资源
  const auto *node_resources = 
      cluster_resource_manager_->GetNodeResources(node_id);
  if (node_resources == nullptr) {
    return false;
  }
  
  // 2. 检查节点是否可用
  if (!NodeAvailable(node_id)) {
    return false;
  }
  
  // 3. 检查可用资源是否满足需求
  for (const auto &[resource_name, demand] : resource_request.resource_demand) {
    double available = node_resources->available.Get(resource_name);
    if (available < demand) {
      return false;  // 资源不足
    }
  }
  
  return true;  // 资源充足
}
```

#### 3.3.2 GetBestSchedulableNode 核心算法

```cpp
// 来源：ray/src/ray/raylet/scheduling/cluster_resource_scheduler.cc

scheduling::NodeID ClusterResourceScheduler::GetBestSchedulableNode(
    const ResourceRequest &resource_request,
    const rpc::SchedulingStrategy &scheduling_strategy,
    bool actor_creation,
    bool force_spillback,
    const std::string &preferred_node_id,
    int64_t *violations,
    bool *is_infeasible) {
  
  // 1. 处理特殊调度策略
  if (scheduling_strategy.has_node_affinity_scheduling_strategy()) {
    // NodeAffinity 策略：强制调度到指定节点
    auto target_node_id = scheduling::NodeID(
        scheduling_strategy.node_affinity_scheduling_strategy().node_id());
    
    if (IsSchedulable(resource_request, target_node_id)) {
      *violations = 0;
      return target_node_id;
    } else {
      *is_infeasible = true;
      return scheduling::NodeID::Nil();
    }
  }
  
  if (scheduling_strategy.has_placement_group_scheduling_strategy()) {
    // PlacementGroup 策略：调度到 PG 的指定 Bundle
    return GetBestSchedulableNodeForPlacementGroup(
        resource_request,
        scheduling_strategy.placement_group_scheduling_strategy());
  }
  
  // 2. 使用调度策略选择节点
  SchedulingOptions options;
  options.avoid_local_node = force_spillback;
  options.require_available = true;
  options.avoid_gpu_nodes = !resource_request.RequiresGPU();
  
  // 3. 调用策略的 Schedule 方法
  auto node_id = scheduling_policy_->Schedule(resource_request, options);
  
  if (node_id.IsNil()) {
    // 没有找到合适的节点，检查是否是不可行的
    *is_infeasible = IsInfeasible(resource_request);
  }
  
  return node_id;
}
```

### 3.4 资源分配流程

```
┌─────────────────────────────────────────────────────────────┐
│ 1. 调度请求到达                                             │
│    ResourceRequest: {CPU: 2, GPU: 1, Memory: 4GB}          │
└────────────────────┬────────────────────────────────────────┘
                     │
                     v
┌─────────────────────────────────────────────────────────────┐
│ 2. 遍历所有可用节点                                         │
│    for each node in cluster_resource_manager_.GetAllNodes() │
└────────────────────┬────────────────────────────────────────┘
                     │
                     v
┌─────────────────────────────────────────────────────────────┐
│ 3. 检查节点可用性                                           │
│    - 节点是否 ALIVE                                         │
│    - 节点是否被排除 (force_spillback)                       │
└────────────────────┬────────────────────────────────────────┘
                     │
                     v
┌─────────────────────────────────────────────────────────────┐
│ 4. 检查资源是否满足                                         │
│    IsSchedulable(resource_request, node_id)                 │
│    - CPU: node.available.CPU >= 2 ✓                        │
│    - GPU: node.available.GPU >= 1 ✓                        │
│    - Memory: node.available.Memory >= 4GB ✓                │
└────────────────────┬────────────────────────────────────────┘
                     │
                     v
┌─────────────────────────────────────────────────────────────┐
│ 5. 应用调度策略选择最佳节点                                 │
│    HybridPolicy / SpreadPolicy / RandomPolicy              │
└────────────────────┬────────────────────────────────────────┘
                     │
                     v
┌─────────────────────────────────────────────────────────────┐
│ 6. 分配资源                                                 │
│    SubtractNodeAvailableResources(node_id, request)        │
│    - node.available.CPU -= 2                               │
│    - node.available.GPU -= 1                               │
│    - node.available.Memory -= 4GB                          │
└────────────────────┬────────────────────────────────────────┘
                     │
                     v
┌─────────────────────────────────────────────────────────────┐
│ 7. 返回调度结果                                             │
│    return node_id                                           │
└─────────────────────────────────────────────────────────────┘
```

---

## 4. 亲和性和反亲和性

### 4.1 亲和性类型

| 亲和性类型 | 描述 | 应用场景 |
|-----------|------|---------|
| **节点亲和性 (Node Affinity)** | 将任务调度到指定节点或具有特定标签的节点 | GPU 任务、数据本地性 |
| **PlacementGroup 亲和性** | 将任务调度到 PlacementGroup 的某个 Bundle | Gang Scheduling、分布式训练 |
| **软亲和性 (Soft Target Node)** | 优先选择某个节点，但不强制 | Owner Actor 优先在创建者节点 |
| **反亲和性 (Anti-Affinity)** | 确保实体分散到不同节点 | 高可用、容错 |

### 4.2 NodeAffinity 调度策略

#### 4.2.1 API 定义

```python
# Python API 示例
import ray

# 1. Hard Node Affinity（硬亲和性）
@ray.remote(scheduling_strategy=ray.NodeAffinitySchedulingStrategy(
    node_id="node-123",
    soft=False  # 强制调度到指定节点
))
def hard_affinity_task():
    return "Running on node-123"

# 2. Soft Node Affinity（软亲和性）
@ray.remote(scheduling_strategy=ray.NodeAffinitySchedulingStrategy(
    node_id="node-123",
    soft=True  # 优先选择指定节点，但可以调度到其他节点
))
def soft_affinity_task():
    return "Prefer node-123, but can run elsewhere"

# 3. 使用节点标签
@ray.remote(scheduling_strategy=ray.LabelMatchingSchedulingStrategy(
    label_selector={"node_type": "gpu", "zone": "us-west-1a"}
))
def label_affinity_task():
    return "Running on GPU node in us-west-1a"
```

#### 4.2.2 实现细节

```cpp
// 来源：ray/src/ray/raylet/scheduling/cluster_resource_scheduler.cc

scheduling::NodeID ClusterResourceScheduler::GetBestSchedulableNode(...) {
  // 处理 NodeAffinity 策略
  if (scheduling_strategy.has_node_affinity_scheduling_strategy()) {
    auto &node_affinity = scheduling_strategy.node_affinity_scheduling_strategy();
    auto target_node_id = scheduling::NodeID(node_affinity.node_id());
    
    // 检查目标节点是否可调度
    if (IsSchedulable(resource_request, target_node_id)) {
      return target_node_id;
    }
    
    // Soft Affinity：如果目标节点不可用，回退到普通调度
    if (node_affinity.soft()) {
      RAY_LOG(DEBUG) << "Soft node affinity: target node " << target_node_id
                     << " is not available, falling back to normal scheduling";
      // 继续使用普通调度策略
    } else {
      // Hard Affinity：目标节点不可用则失败
      *is_infeasible = true;
      return scheduling::NodeID::Nil();
    }
  }
  
  // ... 其他调度逻辑
}
```

### 4.3 PlacementGroup 放置策略

#### 4.3.1 STRICT_PACK 策略（亲和性）

**目标**：将所有 Bundle 打包到同一个节点上。

```cpp
// 伪代码逻辑

SchedulingResult PackSchedulingPolicy::Schedule(
    const std::vector<const ResourceRequest *> &resource_request_list,
    SchedulingOptions options) {
  
  // 1. 合并所有 Bundle 的资源需求
  ResourceRequest total_request;
  for (const auto *request : resource_request_list) {
    total_request.Add(*request);
  }
  
  // 2. 查找单个节点能满足所有需求
  for (const auto &node_id : cluster_resource_manager_.GetAllNodes()) {
    if (IsSchedulable(total_request, node_id)) {
      // 找到合适的节点，所有 Bundle 都调度到这个节点
      std::vector<scheduling::NodeID> selected_nodes(
          resource_request_list.size(), node_id);
      return SchedulingResult::Success(std::move(selected_nodes));
    }
  }
  
  // 没有单个节点能满足所有需求
  return SchedulingResult::Infeasible();
}
```

**示例**：

```python
import ray

# 创建 STRICT_PACK PlacementGroup
pg = ray.util.placement_group([
    {"CPU": 2, "GPU": 1},
    {"CPU": 2, "GPU": 1},
    {"CPU": 2, "GPU": 1},
], strategy="STRICT_PACK")

ray.get(pg.ready())

# 所有 Bundle 必须在同一节点
# 如果没有单个节点能满足 6 CPU + 3 GPU，则创建失败
```

#### 4.3.2 STRICT_SPREAD 策略（反亲和性）

**目标**：将所有 Bundle 分散到不同的节点上。

```cpp
// 伪代码逻辑

SchedulingResult SpreadSchedulingPolicy::Schedule(
    const std::vector<const ResourceRequest *> &resource_request_list,
    SchedulingOptions options) {
  
  std::vector<scheduling::NodeID> selected_nodes;
  absl::flat_hash_set<scheduling::NodeID> used_nodes;
  
  // 为每个 Bundle 选择一个未使用的节点
  for (const auto *request : resource_request_list) {
    scheduling::NodeID best_node = scheduling::NodeID::Nil();
    
    for (const auto &node_id : cluster_resource_manager_.GetAllNodes()) {
      // 跳过已使用的节点
      if (used_nodes.contains(node_id)) {
        continue;
      }
      
      if (IsSchedulable(*request, node_id)) {
        best_node = node_id;
        break;
      }
    }
    
    if (best_node.IsNil()) {
      // 没有找到合适的节点，调度失败
      return SchedulingResult::Infeasible();
    }
    
    selected_nodes.push_back(best_node);
    used_nodes.insert(best_node);
  }
  
  return SchedulingResult::Success(std::move(selected_nodes));
}
```

**示例**：

```python
import ray

# 创建 STRICT_SPREAD PlacementGroup
pg = ray.util.placement_group([
    {"CPU": 2},
    {"CPU": 2},
    {"CPU": 2},
], strategy="STRICT_SPREAD")

ray.get(pg.ready())

# 每个 Bundle 必须在不同节点
# 如果集群节点数 < 3，则创建失败
```

#### 4.3.3 PACK 和 SPREAD 策略（软约束）

| 策略 | 硬约束 | 软约束 |
|------|--------|--------|
| **STRICT_PACK** | 所有 Bundle 必须在同一节点 | N/A |
| **PACK** | N/A | 尽量打包到少数节点，但可以跨节点 |
| **STRICT_SPREAD** | 所有 Bundle 必须在不同节点 | N/A |
| **SPREAD** | N/A | 尽量分散到不同节点，但可以共享节点 |

### 4.4 soft_target_node（软亲和性）

#### 4.4.1 使用场景

```python
import ray

# Owner Actor 创建 Child Actor
@ray.remote
class OwnerActor:
    def create_child(self):
        # Child Actor 优先在 Owner 所在节点创建
        # 通过 soft_target_node 实现
        child = ChildActor.remote()
        return child

@ray.remote
class ChildActor:
    pass
```

#### 4.4.2 实现细节

```cpp
// 来源：ray/src/ray/gcs/gcs_placement_group_scheduler.cc

SchedulingOptions GcsPlacementGroupScheduler::CreateSchedulingOptions(
    const PlacementGroupID &placement_group_id,
    rpc::PlacementStrategy strategy,
    NodeID soft_target_node_id) {
  
  SchedulingOptions options;
  
  // 设置策略
  options.strategy = strategy;
  
  // 设置软目标节点
  if (!soft_target_node_id.IsNil()) {
    options.soft_target_node_id =
        soft_target_node_id.IsNil() ? scheduling::NodeID::Nil()
                                     : scheduling::NodeID(soft_target_node_id.Binary());
  }
  
  return options;
}
```

**调度器处理软亲和性**：

```cpp
scheduling::NodeID SelectNodeWithSoftAffinity(
    const ResourceRequest &request,
    scheduling::NodeID soft_target_node) {
  
  // 1. 优先尝试软目标节点
  if (!soft_target_node.IsNil() && IsSchedulable(request, soft_target_node)) {
    return soft_target_node;
  }
  
  // 2. 软目标节点不可用，回退到普通调度
  return GetBestSchedulableNode(request, /*default_strategy=*/HYBRID);
}
```

---

## 5. 租约和预留机制

### 5.1 租约（Lease）概念

**租约 (Lease)** 是一种资源预留机制，用于确保：
1. **原子性**：资源的申请和分配是原子操作
2. **避免竞态条件**：防止多个调度请求同时分配同一份资源
3. **超时管理**：租约有有效期，过期后自动释放

### 5.2 Actor Worker 租约

#### 5.2.1 租约流程

```
GcsActorScheduler                 ClusterLeaseManager                 Raylet
      │                                  │                              │
      ├─> LeaseWorkerFromNode()         │                              │
      │        │                         │                              │
      │        v                         │                              │
      │   创建 LeaseSpecification        │                              │
      │        │                         │                              │
      │        v                         │                              │
      │   QueueAndScheduleLease() ─────>│                              │
      │                                  │                              │
      │                                  ├─> 将 Lease 加入队列          │
      │                                  │                              │
      │                                  ├─> ScheduleAndGrantLeases()   │
      │                                  │        │                     │
      │                                  │        v                     │
      │                                  │   选择最佳节点                │
      │                                  │        │                     │
      │                                  │        v                     │
      │                                  │   ScheduleOnNode()           │
      │                                  │        │                     │
      │                                  │        ├─> 本地节点           │
      │                                  │        │   GrantLease()      │
      │                                  │        │                     │
      │                                  │        └─> 远程节点           │
      │                                  │            [RPC] ──────────>│
      │                                  │         RequestWorkerLease() │
      │                                  │                              │
      │                                  │<─────────────────────────────┤
      │                                  │     WorkerLeaseReply         │
      │                                  │                              │
      │<─────────────────────────────────┤                              │
      │    Lease Granted Callback        │                              │
      │        │                         │                              │
      │        v                         │                              │
      │   CreateActorOnWorker()          │                              │
      │        │                         │                              │
      │        v                         │                              │
      │   [RPC] PushActorCreationTask()  ─────────────────────────────>│
      │                                  │                              │
      │<──────────────────────────────────────────────────────────────  │
      │                                  │   PushTaskReply              │
      │        │                         │                              │
      │        v                         │                              │
      │   Actor 创建成功                  │                              │
```

#### 5.2.2 LeaseSpecification 定义

```cpp
// 来源：ray/common/lease/lease.h

struct LeaseSpecification {
  // 租约 ID
  LeaseID lease_id;
  // Task 规格
  TaskSpecification task_spec;
  // 是否授予或拒绝（无 Spillback）
  bool grant_or_reject;
  // 是否基于本地性选择
  bool is_selected_based_on_locality;
};

class RayLease {
 public:
  RayLease(LeaseSpecification spec,
           rpc::RequestWorkerLeaseReply *reply,
           rpc::SendReplyCallback callback)
      : spec_(std::move(spec)),
        reply_(reply),
        callback_(std::move(callback)) {}
  
  const LeaseSpecification &GetSpec() const { return spec_; }
  
  // 授予租约
  void Grant(const rpc::Address &worker_address);
  
  // 拒绝租约
  void Reject(rpc::RequestWorkerLeaseReply::SchedulingFailureType failure_type,
              const std::string &message);
  
 private:
  LeaseSpecification spec_;
  rpc::RequestWorkerLeaseReply *reply_;
  rpc::SendReplyCallback callback_;
};
```

#### 5.2.3 Lease 队列管理

```cpp
// 来源：ray/src/ray/raylet/scheduling/cluster_lease_manager.h

class ClusterLeaseManager {
 private:
  // 待调度的租约队列
  std::deque<std::shared_ptr<internal::Work>> leases_to_schedule_;
  
  // 不可行的租约队列
  std::deque<std::shared_ptr<internal::Work>> infeasible_leases_;
  
  // 正在进行的租约（Lease ID -> Work）
  absl::flat_hash_map<LeaseID, std::shared_ptr<internal::Work>> leases_in_flight_;
};
```

### 5.3 PlacementGroup 两阶段提交（2PC）

#### 5.3.1 为什么需要 2PC

**问题**：如果直接分配资源，可能出现部分成功、部分失败的情况：
- Node A: Bundle 0 成功分配
- Node B: Bundle 1 失败（资源不足）
- 结果：PlacementGroup 部分创建，需要回滚 Node A 的资源

**解决方案**：两阶段提交 (2PC)
1. **Phase 1: PREPARE**：所有节点锁定资源（不真正分配）
2. **Phase 2: COMMIT**：所有节点确认后，才真正分配资源

#### 5.3.2 PREPARE 阶段

```cpp
// 来源：ray/src/ray/gcs/gcs_placement_group_scheduler.cc

void GcsPlacementGroupScheduler::PrepareResources(
    const std::vector<std::shared_ptr<const BundleSpecification>> &bundles,
    const std::optional<std::shared_ptr<ray::rpc::GcsNodeInfo>> &node,
    const StatusCallback &callback) {
  
  if (!node.has_value()) {
    callback(Status::Invalid("Node not found"));
    return;
  }
  
  // 获取 Raylet 客户端
  auto raylet_client = GetRayletClientFromNode(*node);
  
  // 构建 PREPARE 请求
  rpc::PrepareBundleResourcesRequest request;
  for (const auto &bundle : bundles) {
    auto *bundle_spec = request.add_bundle_specs();
    bundle_spec->CopyFrom(bundle->GetMessage());
  }
  
  // 发送 RPC 请求
  raylet_client->PrepareBundleResources(
      request,
      [callback](Status status, const rpc::PrepareBundleResourcesReply &reply) {
        if (status.ok() && reply.success()) {
          callback(Status::OK());
        } else {
          callback(Status::Invalid("Prepare failed"));
        }
      });
}
```

**Raylet 处理 PREPARE**：

```cpp
// Raylet 端伪代码

void Raylet::HandlePrepareBundleResources(
    const PrepareBundleResourcesRequest &request,
    PrepareBundleResourcesReply *reply) {
  
  // 1. 检查资源是否充足
  for (const auto &bundle_spec : request.bundle_specs()) {
    if (!HasSufficientResources(bundle_spec.unit_resources())) {
      reply->set_success(false);
      return;
    }
  }
  
  // 2. 锁定资源（加入 prepared_bundles_）
  for (const auto &bundle_spec : request.bundle_specs()) {
    prepared_bundles_[bundle_spec.bundle_id()] = bundle_spec;
    
    // 从可用资源中减去（但不真正分配）
    SubtractAvailableResources(bundle_spec.unit_resources());
  }
  
  reply->set_success(true);
}
```

#### 5.3.3 COMMIT 阶段

```cpp
// 来源：ray/src/ray/gcs/gcs_placement_group_scheduler.cc

void GcsPlacementGroupScheduler::CommitResources(
    const std::vector<std::shared_ptr<const BundleSpecification>> &bundles,
    const std::optional<std::shared_ptr<ray::rpc::GcsNodeInfo>> &node,
    const StatusCallback callback) {
  
  auto raylet_client = GetRayletClientFromNode(*node);
  
  // 构建 COMMIT 请求
  rpc::CommitBundleResourcesRequest request;
  for (const auto &bundle : bundles) {
    auto *bundle_spec = request.add_bundle_specs();
    bundle_spec->CopyFrom(bundle->GetMessage());
  }
  
  // 发送 RPC 请求
  raylet_client->CommitBundleResources(
      request,
      [callback](Status status, const rpc::CommitBundleResourcesReply &reply) {
        if (status.ok() && reply.success()) {
          callback(Status::OK());
        } else {
          callback(Status::Invalid("Commit failed"));
        }
      });
}
```

**Raylet 处理 COMMIT**：

```cpp
// Raylet 端伪代码

void Raylet::HandleCommitBundleResources(
    const CommitBundleResourcesRequest &request,
    CommitBundleResourcesReply *reply) {
  
  // 1. 验证 Bundle 是否已 PREPARE
  for (const auto &bundle_spec : request.bundle_specs()) {
    if (!prepared_bundles_.contains(bundle_spec.bundle_id())) {
      reply->set_success(false);
      return;
    }
  }
  
  // 2. 真正分配资源
  for (const auto &bundle_spec : request.bundle_specs()) {
    // 从 prepared 移到 committed
    prepared_bundles_.erase(bundle_spec.bundle_id());
    committed_bundles_[bundle_spec.bundle_id()] = bundle_spec;
    
    // 更新资源标签（创建 PG 专用资源）
    CreatePlacementGroupResources(bundle_spec);
  }
  
  reply->set_success(true);
}
```

#### 5.3.4 CANCEL（回滚）

如果 PREPARE 阶段失败，需要取消已锁定的资源：

```cpp
void GcsPlacementGroupScheduler::CancelResourceReserve(
    const std::shared_ptr<const BundleSpecification> &bundle_spec,
    const std::optional<std::shared_ptr<ray::rpc::GcsNodeInfo>> &node,
    int max_retry,
    int current_retry_cnt) {
  
  auto raylet_client = GetRayletClientFromNode(*node);
  
  // 构建 CANCEL 请求
  rpc::CancelResourceReserveRequest request;
  request.mutable_bundle_spec()->CopyFrom(bundle_spec->GetMessage());
  
  // 发送 RPC 请求
  raylet_client->CancelResourceReserve(
      request,
      [this, bundle_spec, node, max_retry, current_retry_cnt](
          Status status, const rpc::CancelResourceReserveReply &reply) {
        if (!status.ok() && current_retry_cnt < max_retry) {
          // 失败则重试
          CancelResourceReserve(
              bundle_spec, node, max_retry, current_retry_cnt + 1);
        }
      });
}
```

#### 5.3.5 2PC 完整流程图

```
GcsPGScheduler              Raylet A          Raylet B          Raylet C
      │                        │                 │                 │
      ├─> [Phase 1: PREPARE]  │                 │                 │
      │                        │                 │                 │
      ├─> PrepareResources() ─┼────────────────>│                 │
      │   (Bundle 0)           │                 │                 │
      ├─> PrepareResources() ─┼─────────────────┼────────────────>│
      │   (Bundle 1)           │                 │                 │
      ├─> PrepareResources() ─┼>                │                 │
      │   (Bundle 2)           │                 │                 │
      │                        │                 │                 │
      │<────────────────────── │  OK             │                 │
      │<───────────────────────┼─────────────────┤  OK             │
      │<───────────────────────┼─────────────────┼─────────────────┤  OK
      │                        │                 │                 │
      ├─> [所有 PREPARE 成功]  │                 │                 │
      │                        │                 │                 │
      ├─> [Phase 2: COMMIT]   │                 │                 │
      │                        │                 │                 │
      ├─> CommitResources() ──┼────────────────>│                 │
      │   (Bundle 0)           │                 │                 │
      ├─> CommitResources() ──┼─────────────────┼────────────────>│
      │   (Bundle 1)           │                 │                 │
      ├─> CommitResources() ──┼>                │                 │
      │   (Bundle 2)           │                 │                 │
      │                        │                 │                 │
      │<───────────────────────│  OK             │                 │
      │<───────────────────────┼─────────────────┤  OK             │
      │<───────────────────────┼─────────────────┼─────────────────┤  OK
      │                        │                 │                 │
      ├─> [所有 COMMIT 成功]   │                 │                 │
      │                        │                 │                 │
      v                        v                 v                 v
  PlacementGroup          Bundle 0          Bundle 1          Bundle 2
    CREATED              已分配资源         已分配资源         已分配资源
```

### 5.4 LeaseStatusTracker

#### 5.4.1 状态跟踪

```cpp
// 来源：ray/src/ray/gcs/gcs_placement_group_scheduler.h

class LeaseStatusTracker {
 public:
  // 标记 PREPARE 阶段开始
  bool MarkPreparePhaseStarted(
      const NodeID &node_id,
      const std::shared_ptr<const BundleSpecification> &bundle);
  
  // 标记 PREPARE 请求返回
  void MarkPrepareRequestReturned(
      const NodeID &node_id,
      const std::shared_ptr<const BundleSpecification> &bundle,
      const Status &status);
  
  // 检查所有 PREPARE 请求是否已返回
  bool AllPrepareRequestsReturned() const;
  
  // 检查所有 PREPARE 请求是否成功
  bool AllPrepareRequestsSuccessful() const;
  
  // 标记 COMMIT 阶段开始
  void MarkCommitPhaseStarted();
  
  // 标记 COMMIT 请求返回
  void MarkCommitRequestReturned(
      const NodeID &node_id,
      const std::shared_ptr<const BundleSpecification> &bundle,
      const Status &status);
  
  // 检查所有 COMMIT 请求是否已返回
  bool AllCommitRequestReturned() const;
  
  // 检查所有 COMMIT 请求是否成功
  bool AllCommitRequestsSuccessful() const;
  
  // 获取租约状态
  LeasingState GetLeasingState() const;
  
 private:
  // PlacementGroup
  std::shared_ptr<GcsPlacementGroup> placement_group_;
  
  // 正在 PREPARE 的 Bundle 位置
  std::shared_ptr<BundleLocations> preparing_bundle_locations_;
  
  // PREPARE 请求返回计数
  size_t prepare_request_returned_count_ = 0;
  
  // COMMIT 请求返回计数
  size_t commit_request_returned_count_ = 0;
  
  // 未提交的 Bundle 位置
  std::shared_ptr<BundleLocations> uncommitted_bundle_locations_;
  
  // 已提交的 Bundle 位置
  std::shared_ptr<BundleLocations> committed_bundle_locations_;
  
  // 租约状态
  LeasingState leasing_state_ = LeasingState::PREPARING;
};

enum class LeasingState {
  PREPARING,   // PREPARE 阶段
  COMMITTING,  // COMMIT 阶段
  CANCELLED    // 已取消
};
```

---

## 6. 调度策略实现

### 6.1 HybridSchedulingPolicy（混合策略）

**设计目标**：平衡本地优先和负载均衡

```cpp
// 来源：ray/src/ray/raylet/scheduling/policy/hybrid_scheduling_policy.cc

scheduling::NodeID HybridSchedulingPolicy::Schedule(
    const ResourceRequest &resource_request,
    SchedulingOptions options) {
  
  // 1. 如果不排除本地节点，优先尝试本地节点
  if (!options.avoid_local_node) {
    if (IsSchedulable(resource_request, local_node_id_)) {
      return local_node_id_;
    }
  }
  
  // 2. 本地节点不可用，选择远程节点
  std::vector<scheduling::NodeID> candidate_nodes;
  
  for (const auto &node_id : cluster_resource_manager_->GetAllNodes()) {
    if (node_id == local_node_id_) {
      continue;  // 跳过本地节点
    }
    
    if (!NodeAvailable(node_id)) {
      continue;  // 跳过不可用节点
    }
    
    if (IsSchedulable(resource_request, node_id)) {
      candidate_nodes.push_back(node_id);
    }
  }
  
  if (candidate_nodes.empty()) {
    return scheduling::NodeID::Nil();  // 没有合适的节点
  }
  
  // 3. 从候选节点中选择负载最低的节点
  scheduling::NodeID best_node = scheduling::NodeID::Nil();
  double min_load = std::numeric_limits<double>::max();
  
  for (const auto &node_id : candidate_nodes) {
    double load = CalculateNodeLoad(node_id);
    if (load < min_load) {
      min_load = load;
      best_node = node_id;
    }
  }
  
  return best_node;
}

double HybridSchedulingPolicy::CalculateNodeLoad(scheduling::NodeID node_id) {
  auto *node_resources = cluster_resource_manager_->GetNodeResources(node_id);
  
  // 计算资源利用率
  double cpu_utilization = 1.0 - (node_resources->available.Get("CPU") /
                                  node_resources->total.Get("CPU"));
  double memory_utilization = 1.0 - (node_resources->available.Get("memory") /
                                     node_resources->total.Get("memory"));
  
  // 返回平均利用率
  return (cpu_utilization + memory_utilization) / 2.0;
}
```

### 6.2 SpreadSchedulingPolicy（分散策略）

**设计目标**：将 Bundles 尽量分散到不同节点

```cpp
// 来源：ray/src/ray/raylet/scheduling/policy/spread_scheduling_policy.cc

SchedulingResult SpreadSchedulingPolicy::Schedule(
    const std::vector<const ResourceRequest *> &resource_request_list,
    SchedulingOptions options) {
  
  std::vector<scheduling::NodeID> selected_nodes;
  absl::flat_hash_set<scheduling::NodeID> used_nodes;
  
  // 获取所有可用节点
  auto all_nodes = cluster_resource_manager_->GetAllNodes();
  
  // 按负载排序节点（负载低的优先）
  std::sort(all_nodes.begin(), all_nodes.end(), [this](auto a, auto b) {
    return CalculateNodeLoad(a) < CalculateNodeLoad(b);
  });
  
  // 为每个 Bundle 选择一个未使用的节点
  for (const auto *request : resource_request_list) {
    scheduling::NodeID best_node = scheduling::NodeID::Nil();
    
    for (const auto &node_id : all_nodes) {
      // STRICT_SPREAD: 跳过已使用的节点
      if (options.require_available && used_nodes.contains(node_id)) {
        continue;
      }
      
      if (NodeAvailable(node_id) && IsSchedulable(*request, node_id)) {
        best_node = node_id;
        break;
      }
    }
    
    if (best_node.IsNil()) {
      // 没有找到合适的节点
      if (options.require_available) {
        // STRICT_SPREAD: 必须所有 Bundle 在不同节点
        return SchedulingResult::Infeasible();
      } else {
        // SPREAD: 允许共享节点
        return SchedulingResult::PartialSuccess(std::move(selected_nodes));
      }
    }
    
    selected_nodes.push_back(best_node);
    used_nodes.insert(best_node);
  }
  
  return SchedulingResult::Success(std::move(selected_nodes));
}
```

### 6.3 RandomSchedulingPolicy（随机策略）

**设计目标**：简单快速，随机选择节点

```cpp
// 来源：ray/src/ray/raylet/scheduling/policy/random_scheduling_policy.cc

scheduling::NodeID RandomSchedulingPolicy::Schedule(
    const ResourceRequest &resource_request,
    SchedulingOptions options) {
  
  // 收集所有可调度的节点
  std::vector<scheduling::NodeID> schedulable_nodes;
  
  for (const auto &node_id : cluster_resource_manager_->GetAllNodes()) {
    if (options.avoid_local_node && node_id == local_node_id_) {
      continue;
    }
    
    if (NodeAvailable(node_id) && IsSchedulable(resource_request, node_id)) {
      schedulable_nodes.push_back(node_id);
    }
  }
  
  if (schedulable_nodes.empty()) {
    return scheduling::NodeID::Nil();
  }
  
  // 随机选择一个节点
  std::random_device rd;
  std::mt19937 gen(rd());
  std::uniform_int_distribution<> dis(0, schedulable_nodes.size() - 1);
  
  return schedulable_nodes[dis(gen)];
}
```

### 6.4 调度策略对比

| 策略 | 优点 | 缺点 | 适用场景 |
|------|------|------|---------|
| **Hybrid** | 平衡本地优先和负载均衡，通用性强 | 实现复杂 | Actor、Task（默认策略） |
| **Spread** | 提高容错性，避免单点故障 | 可能导致资源碎片化 | PlacementGroup SPREAD 策略 |
| **Pack** | 资源利用率高，减少碎片 | 容错性低，单点故障风险 | PlacementGroup PACK 策略 |
| **Random** | 实现简单，开销小 | 不考虑负载，可能不均衡 | 测试、简单场景 |

---

## 7. 实战示例

### 7.1 Actor 调度示例

```python
import ray
import time

ray.init(address="auto")

# 示例 1: 默认调度（Hybrid Policy）
@ray.remote(num_cpus=2, num_gpus=1)
class DefaultActor:
    def get_node(self):
        return ray.get_runtime_context().get_node_id()

# 创建 Actor
actor1 = DefaultActor.remote()
actor2 = DefaultActor.remote()

print(f"Actor 1 on node: {ray.get(actor1.get_node.remote())}")
print(f"Actor 2 on node: {ray.get(actor2.get_node.remote())}")

# 示例 2: 节点亲和性调度
target_node_id = ray.get_runtime_context().get_node_id()

@ray.remote(
    num_cpus=1,
    scheduling_strategy=ray.NodeAffinitySchedulingStrategy(
        node_id=target_node_id,
        soft=False
    )
)
class AffinityActor:
    def get_node(self):
        return ray.get_runtime_context().get_node_id()

affinity_actor = AffinityActor.remote()
print(f"Affinity Actor on node: {ray.get(affinity_actor.get_node.remote())}")
assert ray.get(affinity_actor.get_node.remote()) == target_node_id

# 示例 3: 软亲和性调度（允许回退）
@ray.remote(
    num_cpus=1,
    scheduling_strategy=ray.NodeAffinitySchedulingStrategy(
        node_id="non-existent-node",
        soft=True  # 软亲和性，目标节点不存在时回退到其他节点
    )
)
class SoftAffinityActor:
    def get_node(self):
        return ray.get_runtime_context().get_node_id()

soft_actor = SoftAffinityActor.remote()
print(f"Soft Affinity Actor on node: {ray.get(soft_actor.get_node.remote())}")
# Actor 会被调度到其他节点（因为目标节点不存在）
```

### 7.2 PlacementGroup 调度示例

```python
import ray
from ray.util.placement_group import placement_group, placement_group_table

ray.init(address="auto")

# 示例 1: STRICT_PACK（所有 Bundle 在同一节点）
pg_pack = placement_group([
    {"CPU": 2, "memory": 1024 * 1024 * 1024},  # 1GB
    {"CPU": 2, "memory": 1024 * 1024 * 1024},
    {"CPU": 2, "memory": 1024 * 1024 * 1024},
], strategy="STRICT_PACK", name="pack_pg")

ray.get(pg_pack.ready())

# 查看 PlacementGroup 状态
table = placement_group_table(pg_pack)
print(f"STRICT_PACK PlacementGroup: {table['state']}")
print(f"Bundles: {table['bundles']}")

# 所有 Bundle 应该在同一节点
bundle_nodes = [bundle['node_id'] for bundle in table['bundles'].values()]
assert len(set(bundle_nodes)) == 1, "All bundles should be on the same node"

# 示例 2: STRICT_SPREAD（所有 Bundle 在不同节点）
pg_spread = placement_group([
    {"CPU": 1},
    {"CPU": 1},
    {"CPU": 1},
], strategy="STRICT_SPREAD", name="spread_pg")

ray.get(pg_spread.ready())

table = placement_group_table(pg_spread)
print(f"STRICT_SPREAD PlacementGroup: {table['state']}")

# 所有 Bundle 应该在不同节点
bundle_nodes = [bundle['node_id'] for bundle in table['bundles'].values()]
assert len(set(bundle_nodes)) == 3, "All bundles should be on different nodes"

# 示例 3: 使用 PlacementGroup 调度 Actor
@ray.remote(num_cpus=1)
class PGActor:
    def get_bundle_index(self):
        return ray.get_runtime_context().get_placement_group_bundle_index()
    
    def get_node(self):
        return ray.get_runtime_context().get_node_id()

# 在 PlacementGroup 的不同 Bundle 上创建 Actor
actors = [
    PGActor.options(
        scheduling_strategy=ray.PlacementGroupSchedulingStrategy(
            placement_group=pg_spread,
            placement_group_bundle_index=i
        )
    ).remote()
    for i in range(3)
]

for i, actor in enumerate(actors):
    bundle_index = ray.get(actor.get_bundle_index.remote())
    node_id = ray.get(actor.get_node.remote())
    print(f"Actor {i} on Bundle {bundle_index}, Node {node_id}")
```

### 7.3 自定义资源调度示例

```python
import ray

# 启动集群时定义自定义资源
# ray start --head --resources='{"GPU_V100": 4, "custom_accelerator": 8}'

ray.init(address="auto")

# 示例 1: 使用自定义资源
@ray.remote(resources={"GPU_V100": 1, "custom_accelerator": 2})
class CustomResourceActor:
    def compute(self):
        return "Using GPU_V100 and custom_accelerator"

actor = CustomResourceActor.remote()
print(ray.get(actor.compute.remote()))

# 示例 2: 动态资源需求
@ray.remote(num_cpus=1)
def dynamic_task(num_gpus):
    # 动态调整资源需求
    return f"Task with {num_gpus} GPUs"

# 不同的资源需求
task1 = dynamic_task.options(num_gpus=1).remote(1)
task2 = dynamic_task.options(num_gpus=2).remote(2)

print(ray.get([task1, task2]))
```

### 7.4 监控调度状态

```python
import ray
import time

ray.init(address="auto")

# 获取集群资源状态
def print_cluster_resources():
    resources = ray.cluster_resources()
    print("\n=== Cluster Resources ===")
    for resource, amount in resources.items():
        print(f"{resource}: {amount}")
    
    available = ray.available_resources()
    print("\n=== Available Resources ===")
    for resource, amount in available.items():
        print(f"{resource}: {amount}")

print_cluster_resources()

# 创建大量 Actor，观察资源变化
@ray.remote(num_cpus=1, num_gpus=0.5)
class ResourceMonitorActor:
    def work(self):
        time.sleep(10)
        return "Done"

actors = [ResourceMonitorActor.remote() for _ in range(10)]

print("\nAfter creating 10 actors:")
print_cluster_resources()

# 等待 Actor 完成
ray.get([actor.work.remote() for actor in actors])

print("\nAfter actors completed:")
print_cluster_resources()

# 查看调度统计
from ray.util.state import get_actor
from ray._private.state import state_get_api

# 查看所有 Actor 的状态
actors_state = list_actors()
for actor in actors_state:
    print(f"Actor {actor['actor_id']}: State={actor['state']}, "
          f"Node={actor['node_id']}, "
          f"Resources={actor['required_resources']}")
```

### 7.5 调度失败处理

```python
import ray

ray.init(address="auto")

# 示例 1: 资源不足导致调度失败
@ray.remote(num_cpus=1000)  # 请求超过集群总资源
class InfeasibleActor:
    pass

try:
    actor = InfeasibleActor.remote()
    ray.get(actor.__ray_ready__.remote(), timeout=5)
except ray.exceptions.GetTimeoutError:
    print("Actor scheduling timeout (infeasible)")

# 示例 2: 使用 max_retries 处理临时失败
@ray.remote(num_cpus=2, max_restarts=-1)  # 无限重启
class ResilientActor:
    def __init__(self):
        self.counter = 0
    
    def increment(self):
        self.counter += 1
        return self.counter

actor = ResilientActor.remote()

# 即使节点故障，Actor 也会自动重启
for i in range(100):
    try:
        result = ray.get(actor.increment.remote())
        print(f"Counter: {result}")
        time.sleep(0.5)
    except Exception as e:
        print(f"Error: {e}, Actor will restart automatically")
```

---

## 总结

### 调度系统关键特性

| 特性 | 实现 |
|------|------|
| **调度单元** | Actor、PlacementGroup Bundle、Task |
| **资源匹配** | ClusterResourceScheduler + 多种策略（Hybrid、Spread、Pack、Random） |
| **亲和性** | NodeAffinity、PlacementGroupAffinity、SoftTargetNode |
| **反亲和性** | STRICT_SPREAD 策略 |
| **租约机制** | Worker Lease（Actor/Task）、2PC（PlacementGroup） |
| **故障处理** | 自动重调度、资源回收、Lease 取消 |

### 最佳实践

1. **选择合适的调度策略**：
   - 通用场景：使用 Hybrid Policy（默认）
   - 高可用场景：使用 STRICT_SPREAD PlacementGroup
   - 资源紧张场景：使用 STRICT_PACK PlacementGroup

2. **合理使用亲和性**：
   - 数据本地性：使用 soft_target_node
   - 硬件要求：使用 NodeAffinity + 节点标签
   - Gang Scheduling：使用 PlacementGroup

3. **避免资源碎片化**：
   - 使用 PlacementGroup 打包相关 Actor
   - 合理设置资源需求（避免过度请求）

4. **监控调度性能**：
   - 跟踪 `ray_gcs_actor_scheduling_latency_ms`
   - 监控 `infeasible_queue_size` 和 `pending_queue_size`
   - 使用 `ray status` 查看集群资源状态

---

**相关文档**：
- [GCS_元数据管理详解.md](./GCS_元数据管理详解.md)
- [GCS_故障恢复详解.md](./GCS_故障恢复详解.md)
- [GCS_资源管理详解.md](./GCS_资源管理详解.md)（待创建）

