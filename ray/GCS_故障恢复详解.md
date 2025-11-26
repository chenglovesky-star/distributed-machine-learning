# GCS 故障恢复详解

本文档深入解析 Ray GCS 的故障恢复机制，包括如何识别可恢复组件、实现自动重启、资源清理以及级联故障防护。

---

## 目录

1. [故障恢复概述](#1-故障恢复概述)
2. [可恢复的组件和状态](#2-可恢复的组件和状态)
3. [自动重启逻辑](#3-自动重启逻辑)
4. [资源清理流程](#4-资源清理流程)
5. [级联故障防护](#5-级联故障防护)
6. [GCS Server 自身恢复](#6-gcs-server-自身恢复)
7. [实战示例](#7-实战示例)

---

## 1. 故障恢复概述

### 1.1 设计目标

Ray GCS 的故障恢复机制旨在实现以下目标：

| 目标 | 描述 |
|------|------|
| **高可用性** | 组件故障后能够自动恢复，最小化服务中断时间 |
| **状态一致性** | 确保恢复后的状态与故障前一致，避免数据丢失或损坏 |
| **级联防护** | 防止单个组件故障导致整个系统崩溃 |
| **资源回收** | 及时清理故障组件占用的资源，避免资源泄漏 |
| **可观测性** | 提供详细的恢复日志和指标，便于监控和调试 |

### 1.2 故障恢复架构

```
┌─────────────────────────────────────────────────────────────────┐
│                        故障检测层                                  │
│  ┌──────────────────┐  ┌──────────────────┐  ┌──────────────┐   │
│  │ GcsHealthCheck   │  │  Worker Failure  │  │ Owner Failure│   │
│  │    Manager       │  │    Detection     │  │  Detection   │   │
│  └──────────────────┘  └──────────────────┘  └──────────────┘   │
└──────────────┬──────────────────┬───────────────────┬───────────┘
               │                  │                   │
               v                  v                   v
┌─────────────────────────────────────────────────────────────────┐
│                        故障恢复决策层                              │
│  ┌──────────────────────────────────────────────────────────┐   │
│  │              GcsNodeManager::OnNodeFailure               │   │
│  │    ┌──────────────┐  ┌──────────────┐  ┌──────────────┐ │   │
│  │    │ Actor        │  │ PlacementGrp │  │ Resource     │ │   │
│  │    │ Recovery     │  │ Reschedule   │  │ Cleanup      │ │   │
│  │    └──────────────┘  └──────────────┘  └──────────────┘ │   │
│  └──────────────────────────────────────────────────────────┘   │
└──────────────┬──────────────────┬───────────────────┬───────────┘
               │                  │                   │
               v                  v                   v
┌─────────────────────────────────────────────────────────────────┐
│                        故障恢复执行层                              │
│  ┌────────────────────┐  ┌──────────────┐  ┌──────────────────┐│
│  │ GcsActorManager::  │  │ GcsPGManager │  │ GcsResourceMgr:: ││
│  │   RestartActor     │  │::OnNodeDead  │  │ ReleaseResources ││
│  └────────────────────┘  └──────────────┘  └──────────────────┘│
└──────────────┬──────────────────┬───────────────────┬───────────┘
               │                  │                   │
               v                  v                   v
┌─────────────────────────────────────────────────────────────────┐
│                      状态持久化 & 通知层                           │
│  ┌────────────────┐  ┌──────────────┐  ┌─────────────────────┐ │
│  │ GcsTableStorage│  │ GcsPublisher │  │ Ray Event Recorder  │ │
│  │   (Redis)      │  │  (Pub/Sub)   │  │                     │ │
│  └────────────────┘  └──────────────┘  └─────────────────────┘ │
└─────────────────────────────────────────────────────────────────┘
```

### 1.3 核心组件

| 组件 | 职责 |
|------|------|
| **GcsActorManager** | 管理 Actor 的重启和恢复逻辑 |
| **GcsPlacementGroupManager** | 管理 PlacementGroup 的重新调度 |
| **GcsNodeManager** | 协调节点故障后的级联恢复流程 |
| **GcsResourceManager** | 回收和重新分配故障节点/Actor 的资源 |
| **GcsInitData** | GCS Server 重启后从持久化存储恢复状态 |

---

## 2. 可恢复的组件和状态

### 2.1 Actor 恢复

#### 2.1.1 Actor 状态机

```
初始状态                       故障检测                    重启决策
   |                            |                           |
   v                            v                           v
DEPENDENCIES_UNREADY ──> PENDING_CREATION ──> ALIVE ──> RESTARTING
   |                            |               |           |
   |                            |               |           v
   |                            v               v         ALIVE
   └────────────────────────> DEAD <───────── DEAD       (恢复成功)
                                  ^             ^
                                  |             |
                              不可恢复       重启次数耗尽
```

**说明**：
- **0**: 注册 Actor (`RegisterActor`)
- **1**: 创建 Actor (`CreateActor`)，从 `DEPENDENCIES_UNREADY` → `PENDING_CREATION`
- **2**: 成功调度，`PENDING_CREATION` → `ALIVE`
- **3**: Worker/Node 故障，如果 `remaining_restarts > 0`，则 `ALIVE` → `RESTARTING`
- **4**: 重启成功，`RESTARTING` → `ALIVE`
- **5-8**: 各种失败路径导致 Actor 进入 `DEAD` 状态

#### 2.1.2 可恢复条件

Actor 能否恢复取决于以下条件：

```cpp
// 来源：ray/src/ray/gcs/gcs_actor_manager.cc

// 计算剩余重启次数
int64_t max_restarts = mutable_actor_table_data->max_restarts();
uint64_t num_restarts = mutable_actor_table_data->num_restarts();
uint64_t num_restarts_due_to_node_preemption =
    mutable_actor_table_data->num_restarts_due_to_node_preemption();

int64_t remaining_restarts;
if (!need_reschedule) {
  // 显式不重调度（例如：Worker 故障但 Actor 代码有 BUG）
  remaining_restarts = 0;
} else if (max_restarts == -1) {
  // 无限重启
  remaining_restarts = -1;
} else {
  // 有限重启：节点抢占导致的重启不计入 max_restarts
  const auto effective_restarts = num_restarts - num_restarts_due_to_node_preemption;
  int64_t remaining = max_restarts - static_cast<int64_t>(effective_restarts);
  remaining_restarts = std::max(remaining, static_cast<int64_t>(0));
}

// 决策
if (remaining_restarts != 0 ||
    (need_reschedule && max_restarts > 0 && mutable_actor_table_data->preempted())) {
  // 可以重启
  actor->UpdateState(rpc::ActorTableData::RESTARTING);
  gcs_actor_scheduler_->Schedule(actor);
} else {
  // 不可重启，标记为 DEAD
  actor->UpdateState(rpc::ActorTableData::DEAD);
}
```

**恢复条件总结**：

| 条件 | 可恢复 | 说明 |
|------|--------|------|
| `max_restarts == -1` | ✅ | 无限重启 |
| `remaining_restarts > 0` | ✅ | 还有重启额度 |
| `preempted && max_restarts > 0` | ✅ | 节点抢占导致的故障，即使重启次数耗尽也可以再次尝试 |
| `remaining_restarts == 0` | ❌ | 重启次数耗尽 |
| `need_reschedule == false` | ❌ | 显式标记为不可重调度 |

#### 2.1.3 重启计数逻辑

```cpp
if (mutable_actor_table_data->preempted()) {
  // 节点抢占导致的重启单独计数
  mutable_actor_table_data->set_num_restarts_due_to_node_preemption(
      num_restarts_due_to_node_preemption + 1);
}
mutable_actor_table_data->set_num_restarts(num_restarts + 1);
```

**为什么区分普通重启和抢占重启**：
- **普通重启**：可能是 Actor 代码 BUG 导致的崩溃，应该限制重启次数
- **抢占重启**：是集群资源调度导致的，不应该计入用户设置的 `max_restarts`

### 2.2 PlacementGroup 恢复

#### 2.2.1 PlacementGroup 状态机

```
PENDING ──> PREPARED ──> CREATED ──> RESCHEDULING ──> CREATED
   |           |            |            ^                |
   |           |            |            |                |
   v           v            v            └────────────────┘
REMOVED     REMOVED      REMOVED                    (节点故障)
```

#### 2.2.2 节点故障处理

当检测到节点故障时，GCS 会重新调度该节点上的所有 PlacementGroup bundles：

```cpp
// 来源：ray/src/ray/gcs/gcs_placement_group_manager.cc

void GcsPlacementGroupManager::OnNodeDead(const NodeID &node_id) {
  RAY_LOG(INFO).WithField(node_id)
      << "Node is dead, rescheduling the placement groups on the dead node.";
  
  // 获取并移除死亡节点上的所有 bundles
  auto bundles = gcs_placement_group_scheduler_->GetAndRemoveBundlesOnNode(node_id);
  
  for (const auto &bundle : bundles) {
    auto iter = registered_placement_groups_.find(bundle.first);
    if (iter != registered_placement_groups_.end()) {
      // 清除 bundle 的节点绑定
      for (const auto &bundle_index : bundle.second) {
        iter->second->GetMutableBundle(bundle_index)->clear_node_id();
        RAY_LOG(INFO) << "Rescheduling a bundle when a node dies, "
                      << "placement group id:" << iter->second->GetPlacementGroupID()
                      << " bundle index:" << bundle_index;
      }
      
      // 只有 CREATED 状态的 PlacementGroup 需要更新状态
      if (iter->second->GetState() == rpc::PlacementGroupTableData::CREATED) {
        // 更新为 RESCHEDULING 状态
        iter->second->UpdateState(rpc::PlacementGroupTableData::RESCHEDULING);
        iter->second->GetMutableStats()->set_scheduling_state(
            rpc::PlacementGroupStats::QUEUED);
        
        // 添加到待调度队列（优先级最高，rank=0）
        AddToPendingQueue(iter->second, 0);
        
        // 持久化状态
        gcs_table_storage_->PlacementGroupTable().Put(
            iter->second->GetPlacementGroupID(),
            iter->second->GetPlacementGroupTableData(),
            {[this](Status status) { SchedulePendingPlacementGroups(); }, io_context_});
      }
    }
  }
}
```

**重调度优先级**：
- **RESCHEDULING 状态的 PlacementGroup**：优先级最高（`rank=0`）
- **PENDING 状态的 PlacementGroup**：普通优先级
- **REMOVED 状态的 PlacementGroup**：等待清理

#### 2.2.3 新节点加入处理

当新节点加入时，尝试调度之前不可行的 PlacementGroups：

```cpp
void GcsPlacementGroupManager::OnNodeAdd(const NodeID &node_id) {
  RAY_LOG(DEBUG).WithField(node_id)
      << "A new node has been added, trying to schedule pending placement groups.";

  // 将所有不可行的 PlacementGroups 移动到待调度队列
  if (infeasible_placement_groups_.size() > 0) {
    for (auto &pg : infeasible_placement_groups_) {
      AddToPendingQueue(std::move(pg));
    }
    infeasible_placement_groups_.clear();
  }
  SchedulePendingPlacementGroups();
}
```

### 2.3 Task 恢复

Ray 的 Task 不像 Actor 那样有显式的重启机制，而是依赖于：

1. **Worker 级别的重试**：如果 Worker 崩溃，Task 会在新的 Worker 上重试
2. **对象重建（Lineage Reconstruction）**：如果 Task 的输出对象丢失，Ray 可以通过 Lineage 重新执行 Task

### 2.4 状态持久化

所有可恢复的组件状态都持久化到 Redis（或内存存储）：

| 组件 | 持久化表 | 关键字段 |
|------|---------|---------|
| **Actor** | `ActorTable` | `state`, `num_restarts`, `max_restarts`, `address` |
| **PlacementGroup** | `PlacementGroupTable` | `state`, `bundles`, `strategy` |
| **Node** | `NodeTable` | `state`, `resources`, `death_info` |
| **Job** | `JobTable` | `state`, `config` |

---

## 3. 自动重启逻辑

### 3.1 Actor 重启流程

#### 3.1.1 完整流程图

```
┌──────────────────┐
│ 故障检测触发     │
│ (OnNodeDead/     │
│  OnWorkerFailure)│
└────────┬─────────┘
         │
         v
┌──────────────────────────────────────┐
│ RestartActor(actor_id,               │
│              need_reschedule,        │
│              death_cause)            │
└────────┬─────────────────────────────┘
         │
         v
┌──────────────────────────────────────┐
│ 1. 检查 Actor 是否已注销            │
│    if (registered_actors_.find(id)   │
│        == end) return;               │
└────────┬─────────────────────────────┘
         │
         v
┌──────────────────────────────────────┐
│ 2. 销毁 Actor 拥有的 PlacementGroup │
│    destroy_owned_placement_group_    │
│    if_needed_(actor_id)              │
└────────┬─────────────────────────────┘
         │
         v
┌──────────────────────────────────────┐
│ 3. 计算剩余重启次数                 │
│    remaining_restarts =              │
│      max_restarts - effective_       │
│      restarts                        │
└────────┬─────────────────────────────┘
         │
         v
     remaining_restarts > 0?
         │         │
    Yes  │         │ No
         v         v
┌────────────┐  ┌────────────────────┐
│ 可以重启   │  │ 不可重启           │
└─────┬──────┘  └─────┬──────────────┘
      │               │
      v               v
┌────────────────┐  ┌──────────────────┐
│ 4a. 更新状态   │  │ 4b. 标记为 DEAD  │
│ state=RESTARTING│  │ state=DEAD       │
│ num_restarts++  │  │ death_cause设置  │
└─────┬──────────┘  └─────┬────────────┘
      │                   │
      v                   v
┌────────────────────┐  ┌──────────────────┐
│ 5a. 清理资源       │  │ 5b. 持久化状态   │
│ clear_address()    │  │ ActorTable.Put() │
│ clear_resource_    │  │                  │
│   mapping()        │  │                  │
└─────┬──────────────┘  └─────┬────────────┘
      │                       │
      v                       v
┌────────────────────┐  ┌────────────────────┐
│ 6a. 持久化到Redis  │  │ 6b. 发布死亡事件   │
│ ActorTable.Put()   │  │ PublishActor()     │
└─────┬──────────────┘  └─────┬──────────────┘
      │                       │
      v                       v
┌────────────────────┐  ┌────────────────────┐
│ 7a. 重新调度       │  │ 7b. 删除 TaskSpec  │
│ gcs_actor_scheduler│  │ ActorTaskSpecTable │
│   ->Schedule(actor)│  │   .Delete()        │
└────────────────────┘  └────────────────────┘
```

#### 3.1.2 核心代码实现

```cpp
// 来源：ray/src/ray/gcs/gcs_actor_manager.cc

void GcsActorManager::RestartActor(const ActorID &actor_id,
                                   bool need_reschedule,
                                   const rpc::ActorDeathCause &death_cause,
                                   std::function<void()> done_callback) {
  // 步骤1: 检查 Actor 是否已注销
  auto iter = registered_actors_.find(actor_id);
  if (iter == registered_actors_.end()) {
    RAY_LOG(DEBUG).WithField(actor_id.JobId()).WithField(actor_id)
        << "Actor is destroyed before restart";
    if (done_callback) {
      done_callback();
    }
    return;
  }

  auto &actor = iter->second;
  auto node_id = actor->GetNodeID();
  auto worker_id = actor->GetWorkerID();
  auto mutable_actor_table_data = actor->GetMutableActorTableData();
  
  // 步骤2: 销毁 Actor 拥有的 PlacementGroup
  destroy_owned_placement_group_if_needed_(actor_id);
  
  // 步骤3: 计算剩余重启次数
  int64_t max_restarts = mutable_actor_table_data->max_restarts();
  uint64_t num_restarts = mutable_actor_table_data->num_restarts();
  uint64_t num_restarts_due_to_node_preemption =
      mutable_actor_table_data->num_restarts_due_to_node_preemption();

  int64_t remaining_restarts;
  if (!need_reschedule) {
    remaining_restarts = 0;
  } else if (max_restarts == -1) {
    remaining_restarts = -1;
  } else {
    const auto effective_restarts = num_restarts - num_restarts_due_to_node_preemption;
    int64_t remaining = max_restarts - static_cast<int64_t>(effective_restarts);
    remaining_restarts = std::max(remaining, static_cast<int64_t>(0));
  }

  RAY_LOG(INFO).WithField(actor_id.JobId()).WithField(actor_id)
      << "Actor is failed on worker " << worker_id << " at node " << node_id
      << ", need_reschedule = " << need_reschedule
      << ", death context type = " << GetActorDeathCauseString(death_cause)
      << ", remaining_restarts = " << remaining_restarts
      << ", num_restarts = " << num_restarts
      << ", num_restarts_due_to_node_preemption = " << num_restarts_due_to_node_preemption
      << ", preempted = " << mutable_actor_table_data->preempted();

  // 步骤4-7: 根据 remaining_restarts 决策
  if (remaining_restarts != 0 ||
      (need_reschedule && max_restarts > 0 && mutable_actor_table_data->preempted())) {
    // 可以重启路径 (4a-7a)
    if (mutable_actor_table_data->preempted()) {
      mutable_actor_table_data->set_num_restarts_due_to_node_preemption(
          num_restarts_due_to_node_preemption + 1);
    }
    mutable_actor_table_data->set_num_restarts(num_restarts + 1);
    actor->UpdateState(rpc::ActorTableData::RESTARTING);
    
    // 清理旧的地址和资源映射
    actor->UpdateAddress(rpc::Address());
    mutable_actor_table_data->clear_resource_mapping();
    
    // 持久化到 Redis
    gcs_table_storage_->ActorTable().Put(
        actor_id,
        *mutable_actor_table_data,
        {[this, actor, actor_id, mutable_actor_table_data, done_callback](Status status) {
           if (done_callback) {
             done_callback();
           }
           // 发布 Actor 状态变更事件
           gcs_publisher_->PublishActor(
               actor_id, GenActorDataOnlyWithStates(*mutable_actor_table_data));
           actor->WriteActorExportEvent();
         },
         io_context_});
    
    // 重新调度
    gcs_actor_scheduler_->Schedule(actor);
  } else {
    // 不可重启路径 (4b-7b)
    actor->UpdateState(rpc::ActorTableData::DEAD);
    mutable_actor_table_data->mutable_death_cause()->CopyFrom(death_cause);
    auto time = current_sys_time_ms();
    mutable_actor_table_data->set_end_time(time);
    mutable_actor_table_data->set_timestamp(time);

    // 持久化到 Redis
    gcs_table_storage_->ActorTable().Put(
        actor_id,
        *mutable_actor_table_data,
        {[this, actor, actor_id, mutable_actor_table_data, death_cause, done_callback](
             Status status) {
           // 如果是 detached Actor，显式销毁
           if (actor->IsDetached()) {
             DestroyActor(actor_id, death_cause);
           }
           if (done_callback) {
             done_callback();
           }
           // 发布死亡事件
           gcs_publisher_->PublishActor(
               actor_id, GenActorDataOnlyWithStates(*mutable_actor_table_data));
           // 删除 TaskSpec
           gcs_table_storage_->ActorTaskSpecTable().Delete(actor_id,
                                                           {[](auto) {}, io_context_});
           actor->WriteActorExportEvent();
         },
         io_context_});
  }
}
```

### 3.2 节点故障触发的批量重启

当节点故障时，`GcsActorManager::OnNodeDead` 会触发该节点上所有 Actor 的重启：

```cpp
void GcsActorManager::OnNodeDead(std::shared_ptr<rpc::GcsNodeInfo> node,
                                 const std::string node_ip_address) {
  const auto node_id = NodeID::FromBinary(node->node_id());
  RAY_LOG(INFO).WithField(node_id) << "Node is dead, reconstructing actors.";
  
  // 1. 杀死所有在死亡节点上的 Owner Actor 的子 Actor
  const auto it = owners_.find(node_id);
  if (it != owners_.end()) {
    absl::flat_hash_map<WorkerID, ActorID> children_ids;
    for (const auto &owner : it->second) {
      for (const auto &child_id : owner.second.children_actor_ids_) {
        children_ids.emplace(owner.first, child_id);
      }
    }
    for (const auto &[owner_id, child_id] : children_ids) {
      DestroyActor(child_id,
                   GenOwnerDiedCause(GetActor(child_id),
                                     owner_id,
                                     rpc::WorkerExitType::SYSTEM_ERROR,
                                     "Owner's node has crashed.",
                                     node_ip_address));
    }
  }

  // 2. 取消正在调度但尚未创建的 Actor
  auto scheduling_actor_ids = gcs_actor_scheduler_->CancelOnNode(node_id);
  for (auto &actor_id : scheduling_actor_ids) {
    RestartActor(actor_id,
                 /*need_reschedule=*/true,
                 GenNodeDiedCause(GetActor(actor_id), node));
  }

  // 3. 重启所有已创建的 Actor
  auto iter = created_actors_.find(node_id);
  if (iter != created_actors_.end()) {
    auto created_actors = std::move(iter->second);
    created_actors_.erase(iter);
    for (auto &entry : created_actors) {
      RestartActor(entry.second,
                   /*need_reschedule=*/true,
                   GenNodeDiedCause(GetActor(entry.second), node));
    }
  }

  // 4. 销毁依赖未解析的 Actor（它们的 Creator 节点已死）
  // ...（省略详细代码）
}
```

### 3.3 重启策略配置

用户可以在创建 Actor 时配置重启策略：

```python
# Python API 示例

import ray

@ray.remote(max_restarts=3, max_task_retries=2)
class MyActor:
    def __init__(self):
        self.state = 0
    
    def increment(self):
        self.state += 1
        return self.state

# 创建 Actor
actor = MyActor.remote()

# 调用方法
result = ray.get(actor.increment.remote())
```

**配置参数**：

| 参数 | 默认值 | 说明 |
|------|--------|------|
| `max_restarts` | `0` | 最大重启次数。`-1` 表示无限重启 |
| `max_task_retries` | `0` | Task 失败时的最大重试次数 |
| `max_concurrency` | `1` | Actor 可以并发处理的最大 Task 数 |

---

## 4. 资源清理流程

### 4.1 资源清理触发时机

| 触发场景 | 清理对象 | 触发组件 |
|---------|---------|---------|
| **Actor 死亡** | CPU、GPU、Memory、Custom Resources | `GcsActorScheduler::OnActorDestruction` |
| **PlacementGroup 移除** | Bundle 占用的资源 | `GcsPlacementGroupScheduler` |
| **节点下线** | 节点上的所有资源 | `GcsResourceManager::OnNodeDead` |
| **Worker 崩溃** | Worker 占用的资源 | `GcsActorManager::OnWorkerFailure` |

### 4.2 Actor 资源清理

```cpp
// 来源：ray/src/ray/gcs/gcs_actor_scheduler.cc

void GcsActorScheduler::OnActorDestruction(std::shared_ptr<GcsActor> actor) {
  if (!actor->GetAcquiredResources().IsEmpty()) {
    // 返还 Actor 占用的资源
    ReturnActorAcquiredResources(actor);
    // 触发待调度的 Actor/Task 的调度
    cluster_lease_manager_.ScheduleAndGrantLeases();
  }
}

void GcsActorScheduler::ReturnActorAcquiredResources(std::shared_ptr<GcsActor> actor) {
  auto &cluster_resource_manager =
      cluster_lease_manager_.GetClusterResourceScheduler().GetClusterResourceManager();
  
  // 将资源归还给集群资源管理器
  cluster_resource_manager.AddNodeAvailableResources(
      scheduling::NodeID(actor->GetNodeID().Binary()),
      actor->GetAcquiredResources().GetResourceSet());
  
  // 清空 Actor 的已获取资源记录
  actor->SetAcquiredResources(ResourceRequest());
}
```

### 4.3 节点资源清理

当节点下线时，GCS 会清理该节点的所有资源：

```cpp
// 来源：ray/src/ray/gcs/gcs_node_manager.cc

std::shared_ptr<rpc::GcsNodeInfo> GcsNodeManager::RemoveNode(
    const NodeID &node_id, const rpc::NodeDeathInfo &death_info) {
  RAY_LOG(INFO).WithField(node_id) << "Removing node from cluster.";
  
  // 1. 从 alive_nodes_ 中移除
  auto iter = alive_nodes_.find(node_id);
  if (iter == alive_nodes_.end()) {
    return nullptr;
  }
  auto removed_node = std::move(iter->second);
  alive_nodes_.erase(iter);
  
  // 2. 设置死亡信息
  removed_node->mutable_death_info()->CopyFrom(death_info);
  cluster_resource_manager_->OnNodeDead(node_id);
  
  // 3. 发布错误信息
  if (removed_node->state() != rpc::GcsNodeInfo::DEAD) {
    std::ostringstream error_message;
    error_message << "Node " << node_id << " failed";
    const auto &death_info_reason = removed_node->death_info().reason();
    if (!death_info_reason.empty()) {
      error_message << " due to " << death_info_reason;
    }
    RAY_LOG(WARNING) << error_message.str();
    auto error_data = CreateErrorTableData(
        "node_failure", error_message.str(), absl::FromUnixMillis(current_time_ms()));
    gcs_publisher_->PublishError(node_id.Hex(), std::move(error_data));
  }
  
  // 4. 通知所有监听器
  for (auto &listener : node_removed_listeners_) {
    listener(removed_node);
  }
  
  return removed_node;
}
```

### 4.4 资源清理的级联效应

```
节点下线
   │
   ├─> GcsNodeManager::RemoveNode
   │      │
   │      ├─> cluster_resource_manager_->OnNodeDead(node_id)
   │      │      └─> 清理节点的所有资源
   │      │
   │      └─> 通知所有 node_removed_listeners_
   │             │
   │             ├─> GcsActorManager::OnNodeDead
   │             │      └─> RestartActor (清理 Actor 资源)
   │             │
   │             ├─> GcsPlacementGroupManager::OnNodeDead
   │             │      └─> Reschedule bundles (清理 PG 资源)
   │             │
   │             └─> GcsResourceManager::OnNodeDead
   │                    └─> 更新资源视图
   │
   └─> GcsPublisher::PublishNodeInfo
          └─> 通知所有订阅者（Raylet、Driver）
```

---

## 5. 级联故障防护

### 5.1 级联故障场景

| 场景 | 描述 | 风险 |
|------|------|------|
| **Owner Actor 死亡** | Owner Actor 拥有的所有子 Actor 都会被销毁 | 大规模 Actor 失败 |
| **Node 批量下线** | 多个节点同时故障 | 资源不足，无法重启 Actor/PG |
| **Redis 故障** | GCS 无法持久化状态 | 数据丢失，GCS Server 崩溃 |
| **GCS Server 重启** | 所有连接断开 | 集群暂时不可用 |

### 5.2 Owner-Child Actor 级联处理

#### 5.2.1 设计原则

- **Owner 死亡 → Child 必须死亡**：防止孤儿 Actor 泄漏
- **Child 死亡 → Owner 不受影响**：隔离故障

#### 5.2.2 实现细节

```cpp
// 来源：ray/src/ray/gcs/gcs_actor_manager.cc

void GcsActorManager::OnNodeDead(std::shared_ptr<rpc::GcsNodeInfo> node,
                                 const std::string node_ip_address) {
  const auto node_id = NodeID::FromBinary(node->node_id());
  
  // 1. 杀死所有在死亡节点上的 Owner Actor 的子 Actor
  const auto it = owners_.find(node_id);
  if (it != owners_.end()) {
    absl::flat_hash_map<WorkerID, ActorID> children_ids;
    // 收集所有子 Actor IDs
    for (const auto &owner : it->second) {
      for (const auto &child_id : owner.second.children_actor_ids_) {
        children_ids.emplace(owner.first, child_id);
      }
    }
    // 销毁所有子 Actor
    for (const auto &[owner_id, child_id] : children_ids) {
      DestroyActor(child_id,
                   GenOwnerDiedCause(GetActor(child_id),
                                     owner_id,
                                     rpc::WorkerExitType::SYSTEM_ERROR,
                                     "Owner's node has crashed.",
                                     node_ip_address));
    }
  }
  
  // 2. 之后才处理其他 Actor 的重启
  // ...
}
```

### 5.3 PlacementGroup 级联处理

#### 5.3.1 Actor 死亡清理 PlacementGroup

```cpp
void GcsActorManager::RestartActor(const ActorID &actor_id, ...) {
  // ...
  // 销毁 Actor 拥有的 PlacementGroup
  destroy_owned_placement_group_if_needed_(actor_id);
  // ...
}
```

**设计原则**：
- Actor 拥有的 PlacementGroup 随 Actor 一起清理
- 共享的 PlacementGroup 由 Job 或显式 API 控制生命周期

### 5.4 Redis 故障防护

#### 5.4.1 定期健康检查

```cpp
// 来源：ray/src/ray/gcs/gcs_server.cc

// Health check Redis periodically and crash if it becomes unavailable.
periodical_runner_->RunFnPeriodically(
    [redis_store_client, &io_context] {
      redis_store_client->AsyncCheckHealth(
          {[](const Status &status) {
             RAY_CHECK_OK(status) << "Redis connection failed unexpectedly.";
           },
           io_context});
    },
    RayConfig::instance().gcs_redis_heartbeat_interval_milliseconds(),
    "GCSServer.redis_health_check");
```

**策略**：
- 如果 Redis 不可用，GCS Server 主动崩溃
- 通过外部监控（如 Kubernetes）自动重启 GCS Server
- 重启后通过 `GcsInitData` 从 Redis 恢复状态

#### 5.4.2 Redis 操作序列化

```cpp
// 来源：ray/src/ray/gcs/store_client/redis_store_client.h

// Consistency:
// - All Put/Get/Delete operations to a same (table, key) pair are serialized, see #35123.
// - For MultiGet/BatchDelete operations, they are subject to *all* keys in the operation,
//      i.e. only after it's at the queue front of all keys, it will be processed.
```

**防止竞态条件**：
- 同一个 key 的所有操作串行化
- 避免并发写导致的数据不一致

### 5.5 GCS Server 重启防护

#### 5.5.1 通知 Raylet 重新订阅

```cpp
// 来源：ray/src/ray/gcs/gcs_node_manager.cc

void GcsNodeManager::Initialize(const GcsInitData &gcs_init_data) {
  for (const auto &[node_id, node_info] : gcs_init_data.Nodes()) {
    if (node_info.state() == rpc::GcsNodeInfo::ALIVE) {
      AddNode(std::make_shared<rpc::GcsNodeInfo>(node_info));

      // Ask the raylet to do initialization in case of GCS restart.
      auto remote_address = rpc::RayletClientPool::GenerateRayletAddress(
          node_id, node_info.node_manager_address(), node_info.node_manager_port());
      auto raylet_client = raylet_client_pool_->GetOrConnectByAddress(remote_address);
      raylet_client->NotifyGCSRestart(nullptr);
    }
  }
}
```

**协议**：
1. Raylet 注册节点时：
   - 写入 `NodeTable`
   - 设置订阅
2. GCS Server 重启后：
   - 从 `NodeTable` 恢复节点信息
   - 通知所有 Raylet 重新订阅

### 5.6 批量故障的背压机制

#### 5.6.1 PlacementGroup 调度队列

```cpp
// 来源：ray/src/ray/gcs/gcs_placement_group_manager.h

// 待调度队列：按时间排序的 multimap
absl::btree_multimap<int64_t,
                     std::pair<ExponentialBackoff, std::shared_ptr<GcsPlacementGroup>>>
    pending_placement_groups_;

// 不可行队列：资源不足时的缓冲
std::deque<std::shared_ptr<GcsPlacementGroup>> infeasible_placement_groups_;
```

**策略**：
- RESCHEDULING 优先级最高（rank=0）
- 失败的 PlacementGroup 使用指数退避重试
- 资源不足时移入 `infeasible_placement_groups_`，避免无限重试

#### 5.6.2 Actor 调度队列

类似地，Actor 也有待调度队列和不可行队列。

---

## 6. GCS Server 自身恢复

### 6.1 GCS Server 启动流程

```
启动 GCS Server
   │
   v
┌─────────────────────────────────────┐
│ 1. 创建 GcsTableStorage             │
│    - 根据配置选择 Redis/InMemory   │
│    - 启动 Redis 健康检查            │
└─────────┬───────────────────────────┘
          │
          v
┌─────────────────────────────────────┐
│ 2. AsyncLoad GcsInitData            │
│    - JobTable                       │
│    - NodeTable                      │
│    - ActorTable                     │
│    - ActorTaskSpecTable             │
│    - PlacementGroupTable            │
└─────────┬───────────────────────────┘
          │
          v
┌─────────────────────────────────────┐
│ 3. GetOrGenerateClusterId           │
│    - 从 KV 存储获取或生成新 ID     │
└─────────┬───────────────────────────┘
          │
          v
┌─────────────────────────────────────┐
│ 4. DoStart(gcs_init_data)           │
│    4.1 InitClusterResourceScheduler │
│    4.2 InitGcsNodeManager           │
│    4.3 InitGcsResourceManager       │
│    4.4 InitGcsHealthCheckManager    │
│    4.5 InitGcsActorManager          │
│    4.6 InitGcsPlacementGroupManager │
│    4.7 InstallEventListeners        │
│    4.8 启动 RPC Server              │
│    4.9 启动周期性任务               │
└─────────────────────────────────────┘
```

### 6.2 GcsInitData 加载

```cpp
// 来源：ray/src/ray/gcs/gcs_init_data.cc

void GcsInitData::AsyncLoad(Postable<void()> on_done) {
  // 有 5 种表数据需要加载
  auto count_down = std::make_shared<int>(5);
  auto on_load_finished = Postable<void()>(
      [count_down, on_done]() mutable {
        if (--(*count_down) == 0) {
          std::move(on_done).Dispatch("GcsInitData::AsyncLoad");
        }
      },
      on_done.io_context());

  AsyncLoadJobTableData(on_load_finished);
  AsyncLoadNodeTableData(on_load_finished);
  AsyncLoadActorTableData(on_load_finished);
  AsyncLoadActorTaskSpecTableData(on_load_finished);
  AsyncLoadPlacementGroupTableData(on_load_finished);
}
```

**并行加载**：
- 5 个表并行加载，提高启动速度
- 使用 `count_down` 信号量等待所有表加载完成

### 6.3 各 Manager 的 Initialize

```cpp
// 示例：GcsActorManager::Initialize

void GcsActorManager::Initialize(const GcsInitData &gcs_init_data) {
  const auto &jobs = gcs_init_data.Jobs();
  const auto &actors = gcs_init_data.Actors();
  
  // 重建 Actor 状态
  for (const auto &[actor_id, actor_table_data] : actors) {
    if (actor_table_data.state() != rpc::ActorTableData::DEAD) {
      // 创建 GcsActor 对象
      auto actor = std::make_shared<GcsActor>(actor_table_data, gcs_actor_table_);
      
      // 注册到 registered_actors_
      registered_actors_.emplace(actor_id, actor);
      
      // 恢复调度状态
      if (actor_table_data.state() == rpc::ActorTableData::PENDING_CREATION ||
          actor_table_data.state() == rpc::ActorTableData::RESTARTING) {
        // 重新调度
        gcs_actor_scheduler_->Schedule(actor);
      } else if (actor_table_data.state() == rpc::ActorTableData::ALIVE) {
        // 恢复 created_actors_ 映射
        created_actors_[NodeID::FromBinary(actor->GetNodeID())][actor->GetWorkerID()] =
            actor_id;
      }
    }
  }
}
```

**恢复逻辑**：
1. **ALIVE 状态的 Actor**：恢复到 `created_actors_` 映射
2. **PENDING_CREATION/RESTARTING 状态的 Actor**：重新调度
3. **DEAD 状态的 Actor**：忽略（不加载到内存）

### 6.4 通知 Raylet 重新连接

如前所述，GCS Server 重启后会通知所有 Raylet 节点：

```cpp
raylet_client->NotifyGCSRestart(nullptr);
```

Raylet 收到通知后会：
1. 重新订阅 GCS Pub/Sub 频道
2. 重新上报节点资源
3. 重新注册所有 Worker

---

## 7. 实战示例

### 7.1 模拟 Actor 故障和恢复

```python
import ray
import time
import os
import signal

ray.init(address="auto")

@ray.remote(max_restarts=3)
class FaultTolerantActor:
    def __init__(self):
        self.counter = 0
        self.restart_count = 0
    
    def increment(self):
        self.counter += 1
        return self.counter
    
    def get_pid(self):
        return os.getpid()
    
    def simulate_crash(self):
        # 模拟崩溃
        os.kill(os.getpid(), signal.SIGKILL)

# 创建 Actor
actor = FaultTolerantActor.remote()

# 正常调用
print(f"Counter: {ray.get(actor.increment.remote())}")  # 输出: 1
pid1 = ray.get(actor.get_pid.remote())
print(f"Actor PID: {pid1}")

# 模拟崩溃
try:
    ray.get(actor.simulate_crash.remote())
except ray.exceptions.RayActorError as e:
    print(f"Actor crashed: {e}")

# 等待 Actor 重启
time.sleep(2)

# 重启后，状态被重置（counter 归零）
print(f"Counter after restart: {ray.get(actor.increment.remote())}")  # 输出: 1
pid2 = ray.get(actor.get_pid.remote())
print(f"New Actor PID: {pid2}")
print(f"PID changed: {pid1 != pid2}")  # 输出: True
```

**输出示例**：
```
Counter: 1
Actor PID: 12345
Actor crashed: The actor died unexpectedly before finishing this task.
Counter after restart: 1
New Actor PID: 67890
PID changed: True
```

### 7.2 监控 Actor 重启次数

```python
import ray

@ray.remote(max_restarts=5)
class MonitoredActor:
    def __init__(self):
        self.restart_count = ray.get_runtime_context().get_actor_id()
    
    def get_restart_info(self):
        return {
            "actor_id": ray.get_runtime_context().get_actor_id(),
            "node_id": ray.get_runtime_context().get_node_id(),
        }

actor = MonitoredActor.remote()
info = ray.get(actor.get_restart_info.remote())
print(f"Actor ID: {info['actor_id']}")
print(f"Node ID: {info['node_id']}")
```

### 7.3 模拟节点故障和 PlacementGroup 重调度

```python
import ray
from ray.util.placement_group import placement_group, placement_group_table

ray.init(address="auto")

# 创建 PlacementGroup
pg = placement_group([{"CPU": 1}, {"CPU": 1}], strategy="STRICT_SPREAD")
ray.get(pg.ready())

# 查看 PlacementGroup 状态
table = placement_group_table(pg)
print(f"PlacementGroup state: {table['state']}")
print(f"Bundles: {table['bundles']}")

# 模拟节点故障（需要手动 kill 一个 Raylet 节点）
# 假设你在另一个终端执行：ray stop --force

# 等待重调度
import time
time.sleep(5)

# 再次查看状态
table = placement_group_table(pg)
print(f"PlacementGroup state after node failure: {table['state']}")
```

### 7.4 GCS Server 重启测试

#### 步骤 1：启动集群

```bash
ray start --head --port=6379 --redis-password='' --num-cpus=4
```

#### 步骤 2：运行应用

```python
import ray
import time

ray.init(address="auto")

@ray.remote(max_restarts=-1)  # 无限重启
class PersistentActor:
    def __init__(self):
        self.value = 0
    
    def increment(self):
        self.value += 1
        return self.value

actor = PersistentActor.remote()

for i in range(100):
    try:
        result = ray.get(actor.increment.remote())
        print(f"Iteration {i}: {result}")
        time.sleep(1)
    except Exception as e:
        print(f"Error: {e}")
        time.sleep(2)  # 等待 GCS 恢复
```

#### 步骤 3：重启 GCS Server

在另一个终端：

```bash
# 查找 GCS Server 进程
ps aux | grep gcs_server

# 杀死 GCS Server（模拟崩溃）
kill -9 <GCS_PID>

# GCS Server 会自动重启（如果由 Ray 守护进程管理）
# 或者手动重启：
ray start --head --port=6379 --redis-password='' --num-cpus=4
```

**预期行为**：
- GCS Server 重启期间，应用会短暂暂停
- GCS Server 恢复后，Actor 会继续执行
- Actor 状态从 Redis 恢复

### 7.5 观察故障恢复日志

```bash
# GCS Server 日志
tail -f /tmp/ray/session_latest/logs/gcs_server.out

# Raylet 日志
tail -f /tmp/ray/session_latest/logs/raylet.out
```

**关键日志**：

```
# Actor 重启
[INFO] Actor is failed on worker <worker_id> at node <node_id>, 
       need_reschedule = 1, 
       remaining_restarts = 2, 
       num_restarts = 1

# PlacementGroup 重调度
[INFO] Node <node_id> is dead, rescheduling the placement groups on the dead node.
[INFO] Rescheduling a bundle when a node dies, 
       placement group id:<pg_id> bundle index:0

# GCS Server 恢复
[INFO] Loading GCS tables from storage...
[INFO] Loaded 10 actors, 3 nodes, 2 placement groups
[INFO] Notifying Raylets to resubscribe...
```

---

## 总结

### 故障恢复机制总结

| 组件 | 恢复策略 | 状态持久化 | 重试策略 |
|------|---------|-----------|---------|
| **Actor** | 自动重启（基于 `max_restarts`） | ✅ Redis | 指数退避 + 失败阈值 |
| **PlacementGroup** | 自动重调度 | ✅ Redis | 优先级队列 + 指数退避 |
| **Task** | Worker 级别重试 | ❌ 不持久化 | 配置重试次数 |
| **Node** | 手动/自动（通过 Autoscaler） | ✅ Redis | N/A |
| **GCS Server** | 外部监控重启 | ✅ Redis | 从 Redis 恢复全部状态 |

### 关键设计原则

1. **有界重试**：避免无限重试导致资源耗尽
2. **状态持久化**：所有关键状态写入 Redis
3. **级联防护**：Owner-Child 关系、PlacementGroup 生命周期绑定
4. **资源回收**：故障后及时释放资源，避免泄漏
5. **可观测性**：详细的日志、指标、事件记录

### 最佳实践

1. **合理配置 `max_restarts`**：
   - 生产环境建议 `3-5` 次
   - 短期任务可以设置 `-1`（无限重启）
   
2. **使用 Detached Actor**：
   - 避免 Owner 死亡导致的级联失败
   
3. **监控故障恢复指标**：
   - `ray_gcs_actor_restart_total`
   - `ray_gcs_placement_group_reschedule_total`
   
4. **定期备份 Redis**：
   - 防止 Redis 故障导致的数据丢失
   
5. **使用 Autoscaler**：
   - 节点故障后自动补充新节点
   
6. **测试故障场景**：
   - 定期进行 Chaos Engineering 测试

---

**相关文档**：
- [GCS_故障检测详解.md](./GCS_故障检测详解.md)
- [GCS_元数据管理详解.md](./GCS_元数据管理详解.md)
- [GCS_事件系统详解.md](./GCS_事件系统详解.md)

