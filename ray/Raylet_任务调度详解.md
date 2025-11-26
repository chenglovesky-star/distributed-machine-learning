# Raylet 任务调度详解

本文档深入解析 Ray Raylet 的任务调度机制，包括 RPC 请求处理、ClusterTaskManager 调度逻辑、LocalTaskManager 本地调度、调度策略选择以及任务依赖处理。

---

## 目录

1. [任务调度概述](#1-任务调度概述)
2. [RPC 请求处理流程](#2-rpc-请求处理流程)
3. [ClusterTaskManager 集群调度](#3-clustertaskmanager-集群调度)
4. [LocalTaskManager 本地调度](#4-localtaskmanager-本地调度)
5. [调度策略](#5-调度策略)
6. [任务依赖处理](#6-任务依赖处理)
7. [实战示例](#7-实战示例)

---

## 1. 任务调度概述

### 1.1 调度层次

Ray 的任务调度采用**两层调度架构**：

```
┌─────────────────────────────────────────────────────────────────┐
│                     应用层 (Driver/Worker)                       │
│              ray.remote(func).remote(args)                      │
└─────────────────────────────────────────────────────────────────┘
                            │
                            v
┌─────────────────────────────────────────────────────────────────┐
│                  全局调度层 (GCS Scheduler)                      │
│  - Placement Group 调度                                         │
│  - Actor 初始调度                                               │
│  - 资源预留                                                     │
└─────────────────────────────────────────────────────────────────┘
                            │
                            v
┌─────────────────────────────────────────────────────────────────┐
│              集群调度层 (ClusterTaskManager)                     │
│  - 分布式调度决策                                               │
│  - 节点选择 (Hybrid Scheduling)                                 │
│  - 任务分发                                                     │
└─────────────────────────────────────────────────────────────────┘
                            │
                            v
┌─────────────────────────────────────────────────────────────────┐
│               本地调度层 (LocalTaskManager)                      │
│  - 本地任务队列管理                                             │
│  - Worker 分配                                                  │
│  - 任务执行                                                     │
└─────────────────────────────────────────────────────────────────┘
```

### 1.2 任务状态机

```
┌─────────┐
│ PENDING │  (任务提交，等待调度)
└────┬────┘
     │
     │ ScheduleTask()
     v
┌─────────────┐
│  WAITING    │  (等待依赖对象就绪)
│ DEPENDENCIES│
└────┬────────┘
     │
     │ Dependencies Ready
     v
┌──────────┐
│ WAITING  │  (等待 Worker)
│  WORKER  │
└────┬─────┘
     │
     │ Worker Available
     v
┌─────────┐
│ RUNNING │  (正在执行)
└────┬────┘
     │
     │ Task Completed
     v
┌──────────┐
│ FINISHED │  (执行完成)
└──────────┘
```

### 1.3 核心组件

| 组件 | 职责 | 所在层 |
|------|------|--------|
| **ClusterTaskManager** | 集群级任务调度、节点选择 | Raylet |
| **LocalTaskManager** | 本地任务队列、Worker 分配 | Raylet |
| **ClusterResourceScheduler** | 资源感知调度、最优节点选择 | Raylet |
| **TaskDependencyManager** | 依赖追踪、对象拉取 | Raylet |
| **WorkerPool** | Worker 生命周期管理 | Raylet |
| **GcsActorScheduler** | Actor 放置决策 | GCS |

---

## 2. RPC 请求处理流程

### 2.1 SubmitTask RPC

```cpp
// 来源: ray/src/ray/raylet/node_manager.cc

void NodeManager::HandleSubmitTask(
    rpc::SubmitTaskRequest request,
    rpc::SubmitTaskReply *reply,
    rpc::SendReplyCallback send_reply_callback) {
  
  // 1. 解析任务规范
  TaskSpecification task_spec(request.task_spec());
  
  RAY_LOG(DEBUG) << "Received task: " << task_spec.TaskId()
                 << " from " << task_spec.CallerAddress().worker_id();
  
  // 2. 验证任务
  if (!ValidateTask(task_spec)) {
    reply->set_status(rpc::SubmitTaskReply::INVALID_TASK);
    send_reply_callback(Status::Invalid("Invalid task specification"),
                        nullptr, nullptr);
    return;
  }
  
  // 3. 提交任务到调度器
  cluster_task_manager_->QueueAndScheduleTask(
      task_spec,
      /*grant_or_reject=*/false,
      /*is_selected_based_on_locality=*/false,
      reply,
      [send_reply_callback](
          Status status,
          rpc::SubmitTaskReply *reply_ptr) {
        send_reply_callback(status, nullptr, nullptr);
      });
}
```

### 2.2 RequestWorkerLease RPC

```cpp
void NodeManager::HandleRequestWorkerLease(
    rpc::RequestWorkerLeaseRequest request,
    rpc::RequestWorkerLeaseReply *reply,
    rpc::SendReplyCallback send_reply_callback) {
  
  // 1. 解析任务规范
  TaskSpecification task_spec(request.resource_spec());
  
  RAY_LOG(DEBUG) << "Worker lease request for task: " << task_spec.TaskId();
  
  // 2. 检查是否应该在本地调度
  bool is_spillback = request.is_spillback();
  
  if (is_spillback) {
    // 这是一个 spillback 任务（从其他节点溢出过来）
    RAY_LOG(DEBUG) << "Task " << task_spec.TaskId() << " is spillback";
  }
  
  // 3. 尝试本地调度
  cluster_task_manager_->QueueAndScheduleTask(
      task_spec,
      /*grant_or_reject=*/true,  // 请求 Worker Lease
      /*is_selected_based_on_locality=*/!is_spillback,
      reply,
      send_reply_callback);
}
```

### 2.3 RPC 处理时序图

```
Driver/Worker                  Raylet (Node A)                  Raylet (Node B)
      │                              │                                │
      ├─> SubmitTask RPC             │                                │
      │   {task_spec}                │                                │
      │                              │                                │
      │                              v                                │
      │                    ┌──────────────────┐                      │
      │                    │ HandleSubmitTask │                      │
      │                    └────────┬─────────┘                      │
      │                             │                                │
      │                             v                                │
      │                    QueueAndScheduleTask()                    │
      │                             │                                │
      │                ┌────────────┴────────────┐                  │
      │                │                         │                  │
      │           本地调度?                 远程调度?                │
      │                │                         │                  │
      │                v                         v                  │
      │    LocalTaskManager::QueueTask()   选择最佳节点 (Node B)     │
      │                                          │                  │
      │                                          │                  │
      │                                          ├──> RequestWorkerLease RPC
      │                                          │                  │
      │                                          │                  v
      │                                          │      HandleRequestWorkerLease()
      │                                          │                  │
      │                                          │                  v
      │◄──────────────── WorkerLeaseGranted ────┴─────────────────┘
      │   {worker_address}                                         
      │                                                             
      v                                                             
  PushTask to Worker                                                
```

---

## 3. ClusterTaskManager 集群调度

### 3.1 核心数据结构

```cpp
// 来源: ray/src/ray/raylet/scheduling/cluster_task_manager.h

class ClusterTaskManager {
 private:
  /// 待调度任务队列（按优先级组织）
  std::deque<RayTask> tasks_to_schedule_;
  
  /// 正在等待 Worker 的任务
  absl::flat_hash_map<TaskID, RayTask> waiting_tasks_;
  
  /// 正在等待依赖的任务
  absl::flat_hash_map<TaskID, RayTask> waiting_task_dependencies_;
  
  /// 不可调度任务（资源不足）
  absl::flat_hash_map<TaskID, RayTask> infeasible_tasks_;
  
  /// 集群资源调度器
  std::shared_ptr<ClusterResourceScheduler> cluster_resource_scheduler_;
  
  /// 任务依赖管理器
  std::shared_ptr<TaskDependencyManager> task_dependency_manager_;
};
```

### 3.2 QueueAndScheduleTask 流程

```cpp
void ClusterTaskManager::QueueAndScheduleTask(
    const RayTask &task,
    bool grant_or_reject,
    bool is_selected_based_on_locality,
    rpc::RequestWorkerLeaseReply *reply,
    rpc::SendReplyCallback send_reply_callback) {
  
  RAY_LOG(DEBUG) << "Queueing task: " << task.GetTaskSpecification().TaskId();
  
  // ==================== 阶段 1: 检查任务依赖 ====================
  const auto &task_spec = task.GetTaskSpecification();
  const auto &dependencies = task_spec.GetDependencies();
  
  if (!dependencies.empty()) {
    // 检查依赖是否就绪
    bool dependencies_ready = CheckDependenciesReady(dependencies);
    
    if (!dependencies_ready) {
      RAY_LOG(DEBUG) << "Task " << task_spec.TaskId() 
                     << " waiting for " << dependencies.size() 
                     << " dependencies";
      
      // 加入等待依赖队列
      waiting_task_dependencies_[task_spec.TaskId()] = task;
      
      // 订阅依赖对象
      SubscribeDependencies(task, reply, send_reply_callback);
      return;
    }
  }
  
  // ==================== 阶段 2: 加入调度队列 ====================
  tasks_to_schedule_.push_back(task);
  
  // 记录回调
  if (grant_or_reject) {
    task_to_reply_[task_spec.TaskId()] = {reply, send_reply_callback};
  }
  
  // ==================== 阶段 3: 触发调度 ====================
  ScheduleAndDispatchTasks();
}
```

### 3.3 调度决策流程

```cpp
void ClusterTaskManager::ScheduleAndDispatchTasks() {
  // 1. 遍历待调度任务
  auto it = tasks_to_schedule_.begin();
  
  while (it != tasks_to_schedule_.end()) {
    const auto &task = *it;
    const auto &task_spec = task.GetTaskSpecification();
    
    RAY_LOG(DEBUG) << "Scheduling task: " << task_spec.TaskId();
    
    // 2. 选择调度策略
    NodeID best_node_id;
    bool is_infeasible = false;
    
    if (ShouldScheduleLocally(task)) {
      // 2a. 本地调度
      best_node_id = self_node_id_;
      
    } else {
      // 2b. 混合调度（Hybrid Scheduling）
      SchedulingResult result = ScheduleTask(task);
      
      best_node_id = result.selected_node_id;
      is_infeasible = result.is_infeasible;
    }
    
    // 3. 处理调度结果
    if (is_infeasible) {
      // 任务不可调度（资源不足）
      HandleInfeasibleTask(task);
      it = tasks_to_schedule_.erase(it);
      continue;
    }
    
    if (best_node_id == self_node_id_) {
      // 4. 本地执行
      DispatchTaskToLocal(task);
      it = tasks_to_schedule_.erase(it);
      
    } else if (!best_node_id.IsNil()) {
      // 5. 远程执行
      DispatchTaskToRemote(task, best_node_id);
      it = tasks_to_schedule_.erase(it);
      
    } else {
      // 6. 暂时无可用节点，保留在队列中
      ++it;
    }
  }
}
```

### 3.4 Hybrid Scheduling 算法

```cpp
SchedulingResult ClusterTaskManager::ScheduleTask(const RayTask &task) {
  const auto &task_spec = task.GetTaskSpecification();
  
  SchedulingResult result;
  result.is_infeasible = false;
  
  // 1. 获取任务资源需求
  ResourceRequest resource_request = 
      ResourceMapToResourceRequest(task_spec.GetRequiredResources());
  
  // 2. 检查本地是否可调度
  bool local_available = cluster_resource_scheduler_->IsSchedulableOnNode(
      self_node_id_,
      resource_request);
  
  if (local_available) {
    // 本地有资源，优先本地调度
    result.selected_node_id = self_node_id_;
    return result;
  }
  
  // 3. 选择最佳远程节点
  NodeID best_node = cluster_resource_scheduler_->GetBestSchedulableNode(
      resource_request,
      /*scheduling_strategy=*/task_spec.GetSchedulingStrategy(),
      /*actor_creation=*/false,
      /*force_spillback=*/false,
      &result.is_infeasible);
  
  if (best_node.IsNil() && !result.is_infeasible) {
    // 没有可用节点，但任务可行（可能暂时资源不足）
    RAY_LOG(DEBUG) << "No available node for task " << task_spec.TaskId()
                   << ", will retry later";
  }
  
  result.selected_node_id = best_node;
  return result;
}
```

### 3.5 任务分发

```cpp
void ClusterTaskManager::DispatchTaskToLocal(const RayTask &task) {
  const auto &task_spec = task.GetTaskSpecification();
  
  RAY_LOG(DEBUG) << "Dispatching task " << task_spec.TaskId() << " to local";
  
  // 1. 提交到本地调度器
  local_task_manager_->QueueTask(
      task,
      [this, task_spec](const Status &status) {
        if (!status.ok()) {
          RAY_LOG(WARNING) << "Failed to queue local task " 
                          << task_spec.TaskId() << ": " << status.message();
        }
      });
  
  // 2. 更新统计
  num_tasks_dispatched_to_local_++;
}

void ClusterTaskManager::DispatchTaskToRemote(
    const RayTask &task,
    const NodeID &node_id) {
  
  const auto &task_spec = task.GetTaskSpecification();
  
  RAY_LOG(DEBUG) << "Dispatching task " << task_spec.TaskId() 
                 << " to remote node " << node_id;
  
  // 1. 构造 RPC 请求
  rpc::RequestWorkerLeaseRequest request;
  request.mutable_resource_spec()->CopyFrom(task_spec.GetMessage());
  request.set_is_spillback(true);
  
  // 2. 发送到远程节点
  auto client = GetOrConnectClient(node_id);
  
  client->RequestWorkerLease(
      request,
      [this, task_spec, node_id](
          const Status &status,
          const rpc::RequestWorkerLeaseReply &reply) {
        
        if (!status.ok()) {
          RAY_LOG(WARNING) << "Failed to dispatch task " << task_spec.TaskId()
                          << " to node " << node_id << ": " << status.message();
          
          // 重新调度
          RetryTask(task_spec.TaskId());
          return;
        }
        
        // 任务成功分发到远程节点
        OnTaskDispatched(task_spec.TaskId(), node_id);
      });
  
  // 3. 更新统计
  num_tasks_dispatched_to_remote_++;
}
```

---

## 4. LocalTaskManager 本地调度

### 4.1 本地任务队列

```cpp
// 来源: ray/src/ray/raylet/scheduling/local_task_manager.h

class LocalTaskManager {
 private:
  /// 等待 Worker 的任务队列（按优先级）
  std::map<TaskPriority, std::deque<RayTask>> waiting_tasks_by_priority_;
  
  /// 正在执行的任务
  absl::flat_hash_map<TaskID, WorkerID> executing_tasks_;
  
  /// 任务到 Worker 的映射
  absl::flat_hash_map<WorkerID, TaskID> worker_to_task_;
  
  /// 待分配的 Worker
  std::deque<std::shared_ptr<WorkerInterface>> idle_workers_;
};
```

### 4.2 QueueTask 流程

```cpp
void LocalTaskManager::QueueTask(
    const RayTask &task,
    std::function<void(const Status &)> callback) {
  
  const auto &task_spec = task.GetTaskSpecification();
  
  RAY_LOG(DEBUG) << "Queueing local task: " << task_spec.TaskId();
  
  // 1. 确定任务优先级
  TaskPriority priority = GetTaskPriority(task_spec);
  
  // 2. 加入对应优先级队列
  waiting_tasks_by_priority_[priority].push_back(task);
  
  // 3. 尝试立即调度
  DispatchTasks();
  
  // 4. 调用回调
  callback(Status::OK());
}
```

### 4.3 Worker 分配

```cpp
void LocalTaskManager::DispatchTasks() {
  // 1. 检查是否有可用 Worker
  if (idle_workers_.empty()) {
    RAY_LOG(DEBUG) << "No idle workers, tasks remain queued";
    return;
  }
  
  // 2. 按优先级分配任务
  for (auto &[priority, task_queue] : waiting_tasks_by_priority_) {
    while (!task_queue.empty() && !idle_workers_.empty()) {
      // 2a. 取出最高优先级任务
      RayTask task = task_queue.front();
      task_queue.pop_front();
      
      const auto &task_spec = task.GetTaskSpecification();
      
      // 2b. 分配 Worker
      auto worker = idle_workers_.front();
      idle_workers_.pop_front();
      
      RAY_LOG(DEBUG) << "Assigning task " << task_spec.TaskId() 
                     << " to worker " << worker->WorkerId();
      
      // 2c. 分配资源
      AllocateResourcesForTask(task_spec, worker);
      
      // 2d. 推送任务到 Worker
      PushTaskToWorker(worker, task);
      
      // 2e. 记录执行状态
      executing_tasks_[task_spec.TaskId()] = worker->WorkerId();
      worker_to_task_[worker->WorkerId()] = task_spec.TaskId();
    }
  }
}
```

### 4.4 资源分配

```cpp
void LocalTaskManager::AllocateResourcesForTask(
    const TaskSpecification &task_spec,
    std::shared_ptr<WorkerInterface> worker) {
  
  // 1. 获取任务资源需求
  const auto &required_resources = task_spec.GetRequiredResources();
  
  // 2. 分配本地资源
  auto allocated_resources = std::make_shared<TaskResourceInstances>();
  
  bool success = local_resource_manager_->AllocateLocalTaskResources(
      required_resources,
      allocated_resources);
  
  if (!success) {
    RAY_LOG(ERROR) << "Failed to allocate resources for task " 
                   << task_spec.TaskId();
    return;
  }
  
  // 3. 记录分配信息
  worker->SetAllocatedInstances(allocated_resources);
  task_resource_allocations_[task_spec.TaskId()] = allocated_resources;
  
  RAY_LOG(DEBUG) << "Allocated resources for task " << task_spec.TaskId()
                 << ": " << allocated_resources->DebugString();
}
```

### 4.5 推送任务到 Worker

```cpp
void LocalTaskManager::PushTaskToWorker(
    std::shared_ptr<WorkerInterface> worker,
    const RayTask &task) {
  
  const auto &task_spec = task.GetTaskSpecification();
  
  // 1. 构造 PushTask RPC 请求
  rpc::PushTaskRequest request;
  request.mutable_task_spec()->CopyFrom(task_spec.GetMessage());
  
  // 2. 发送 RPC
  auto client = worker->rpc_client();
  
  client->PushTask(
      request,
      [this, task_spec, worker](
          const Status &status,
          const rpc::PushTaskReply &reply) {
        
        if (!status.ok()) {
          RAY_LOG(ERROR) << "Failed to push task " << task_spec.TaskId()
                        << " to worker: " << status.message();
          
          // 任务失败处理
          HandleTaskFailed(task_spec.TaskId(), worker);
          return;
        }
        
        RAY_LOG(DEBUG) << "Task " << task_spec.TaskId() 
                       << " pushed to worker successfully";
      });
}
```

### 4.6 任务完成处理

```cpp
void LocalTaskManager::HandleTaskFinished(
    const TaskID &task_id,
    const WorkerID &worker_id) {
  
  RAY_LOG(DEBUG) << "Task " << task_id << " finished on worker " << worker_id;
  
  // 1. 释放资源
  auto it = task_resource_allocations_.find(task_id);
  if (it != task_resource_allocations_.end()) {
    local_resource_manager_->FreeTaskResourceInstances(it->second);
    task_resource_allocations_.erase(it);
  }
  
  // 2. 移除执行记录
  executing_tasks_.erase(task_id);
  worker_to_task_.erase(worker_id);
  
  // 3. 归还 Worker 到空闲池
  auto worker = GetWorker(worker_id);
  if (worker != nullptr) {
    idle_workers_.push_back(worker);
  }
  
  // 4. 尝试调度更多任务
  DispatchTasks();
}
```

---

## 5. 调度策略

### 5.1 调度策略类型

```cpp
// 来源: ray/src/ray/common/scheduling/scheduling_ids.h

enum class SchedulingStrategy {
  /// 默认策略：混合调度
  DEFAULT,
  
  /// 总是在特定节点调度
  NODE_AFFINITY,
  
  /// Placement Group 调度
  PLACEMENT_GROUP,
  
  /// Spread 策略：分散到不同节点
  SPREAD,
  
  /// 总是在本地调度
  LOCAL_ONLY,
};
```

### 5.2 节点选择算法

```cpp
// 来源: ray/src/ray/raylet/scheduling/cluster_resource_scheduler.cc

NodeID ClusterResourceScheduler::GetBestSchedulableNode(
    const ResourceRequest &resource_request,
    const SchedulingStrategy &strategy,
    bool actor_creation,
    bool force_spillback,
    bool *is_infeasible) {
  
  *is_infeasible = false;
  
  // 1. 根据策略选择候选节点
  std::vector<NodeID> candidate_nodes;
  
  switch (strategy) {
    case SchedulingStrategy::NODE_AFFINITY:
      candidate_nodes = GetNodeAffinityCandidates(resource_request);
      break;
    
    case SchedulingStrategy::SPREAD:
      candidate_nodes = GetSpreadCandidates(resource_request);
      break;
    
    case SchedulingStrategy::LOCAL_ONLY:
      candidate_nodes = {self_node_id_};
      break;
    
    default:  // DEFAULT
      candidate_nodes = GetAllSchedulableNodes(resource_request);
      break;
  }
  
  // 2. 过滤不可调度节点
  std::vector<NodeID> feasible_nodes;
  
  for (const auto &node_id : candidate_nodes) {
    if (IsSchedulableOnNode(node_id, resource_request)) {
      feasible_nodes.push_back(node_id);
    }
  }
  
  // 3. 如果没有可行节点
  if (feasible_nodes.empty()) {
    *is_infeasible = !AnyNodeCouldSchedule(resource_request);
    return NodeID::Nil();
  }
  
  // 4. 从可行节点中选择最佳节点
  return SelectBestNode(feasible_nodes, resource_request, actor_creation);
}
```

### 5.3 最佳节点选择

```cpp
NodeID ClusterResourceScheduler::SelectBestNode(
    const std::vector<NodeID> &feasible_nodes,
    const ResourceRequest &resource_request,
    bool actor_creation) {
  
  if (feasible_nodes.size() == 1) {
    return feasible_nodes[0];
  }
  
  // 1. 计算每个节点的得分
  struct NodeScore {
    NodeID node_id;
    double score;
  };
  
  std::vector<NodeScore> node_scores;
  
  for (const auto &node_id : feasible_nodes) {
    double score = CalculateNodeScore(
        node_id,
        resource_request,
        actor_creation);
    
    node_scores.push_back({node_id, score});
  }
  
  // 2. 按得分排序（降序）
  std::sort(node_scores.begin(), node_scores.end(),
            [](const NodeScore &a, const NodeScore &b) {
              return a.score > b.score;
            });
  
  // 3. 返回得分最高的节点
  return node_scores[0].node_id;
}
```

### 5.4 节点评分算法

```cpp
double ClusterResourceScheduler::CalculateNodeScore(
    const NodeID &node_id,
    const ResourceRequest &resource_request,
    bool actor_creation) {
  
  double score = 0.0;
  
  const auto &node_resources = GetNodeResources(node_id);
  
  // 1. 资源利用率得分（倾向于资源利用率高的节点）
  double total_resources = 0.0;
  double used_resources = 0.0;
  
  for (const auto &[resource_id, capacity] : node_resources.total.Resources()) {
    total_resources += capacity.Double();
    
    double available = node_resources.available.Get(resource_id).Double();
    used_resources += (capacity.Double() - available);
  }
  
  if (total_resources > 0) {
    double utilization = used_resources / total_resources;
    score += utilization * 1000.0;  // 权重: 1000
  }
  
  // 2. 剩余资源得分（确保有足够余量）
  double min_resource_ratio = 1.0;
  
  for (const auto &[resource_id, demand] : resource_request.resources_map) {
    double available = node_resources.available.Get(resource_id).Double();
    double total = node_resources.total.Get(resource_id).Double();
    
    if (total > 0) {
      double ratio = available / total;
      min_resource_ratio = std::min(min_resource_ratio, ratio);
    }
  }
  
  score += min_resource_ratio * 100.0;  // 权重: 100
  
  // 3. 本地性得分（本地节点优先）
  if (node_id == self_node_id_) {
    score += 10.0;  // 权重: 10
  }
  
  // 4. Actor 创建的特殊考虑
  if (actor_creation) {
    // Actor 倾向于负载较低的节点
    double load = GetNodeLoad(node_id);
    score -= load * 50.0;  // 权重: -50
  }
  
  return score;
}
```

### 5.5 Spread 调度策略

```cpp
std::vector<NodeID> ClusterResourceScheduler::GetSpreadCandidates(
    const ResourceRequest &resource_request) {
  
  // 1. 获取所有可调度节点
  auto all_nodes = GetAllSchedulableNodes(resource_request);
  
  // 2. 按当前任务数排序（升序）
  std::sort(all_nodes.begin(), all_nodes.end(),
            [this](const NodeID &a, const NodeID &b) {
              return GetNodeLoad(a) < GetNodeLoad(b);
            });
  
  // 3. 返回负载最低的节点
  return all_nodes;
}
```

---

## 6. 任务依赖处理

### 6.1 TaskDependencyManager

```cpp
// 来源: ray/src/ray/raylet/scheduling/task_dependency_manager.h

class TaskDependencyManager {
 public:
  /// 订阅任务依赖
  void SubscribeDependencies(
      const TaskID &task_id,
      const std::vector<ObjectID> &dependencies,
      std::function<void()> on_dependencies_ready);
  
  /// 处理对象就绪
  void HandleObjectReady(const ObjectID &object_id);
  
  /// 取消依赖订阅
  void UnsubscribeDependencies(const TaskID &task_id);
  
 private:
  /// 任务依赖映射
  absl::flat_hash_map<TaskID, TaskDependencies> task_dependencies_;
  
  /// 对象到等待任务的映射
  absl::flat_hash_map<ObjectID, std::unordered_set<TaskID>> 
      object_to_waiting_tasks_;
};
```

### 6.2 订阅依赖

```cpp
void TaskDependencyManager::SubscribeDependencies(
    const TaskID &task_id,
    const std::vector<ObjectID> &dependencies,
    std::function<void()> on_dependencies_ready) {
  
  RAY_LOG(DEBUG) << "Subscribing dependencies for task " << task_id
                 << ", num dependencies: " << dependencies.size();
  
  // 1. 创建依赖记录
  TaskDependencies task_deps;
  task_deps.task_id = task_id;
  task_deps.on_ready_callback = on_dependencies_ready;
  
  // 2. 检查每个依赖对象
  for (const auto &object_id : dependencies) {
    if (IsObjectReady(object_id)) {
      // 对象已就绪
      task_deps.num_ready++;
    } else {
      // 对象未就绪，订阅
      task_deps.pending_objects.insert(object_id);
      object_to_waiting_tasks_[object_id].insert(task_id);
      
      // 拉取对象
      PullObject(object_id, task_id);
    }
  }
  
  // 3. 保存依赖信息
  task_dependencies_[task_id] = task_deps;
  
  // 4. 如果所有依赖都已就绪，立即回调
  if (task_deps.pending_objects.empty()) {
    RAY_LOG(DEBUG) << "All dependencies ready for task " << task_id;
    on_dependencies_ready();
  }
}
```

### 6.3 依赖就绪处理

```cpp
void TaskDependencyManager::HandleObjectReady(const ObjectID &object_id) {
  RAY_LOG(DEBUG) << "Object ready: " << object_id;
  
  // 1. 查找等待该对象的任务
  auto it = object_to_waiting_tasks_.find(object_id);
  if (it == object_to_waiting_tasks_.end()) {
    return;  // 没有任务在等待
  }
  
  // 2. 通知所有等待的任务
  for (const auto &task_id : it->second) {
    auto task_it = task_dependencies_.find(task_id);
    if (task_it == task_dependencies_.end()) {
      continue;
    }
    
    auto &task_deps = task_it->second;
    
    // 3. 移除该依赖
    task_deps.pending_objects.erase(object_id);
    task_deps.num_ready++;
    
    // 4. 检查是否所有依赖都已就绪
    if (task_deps.pending_objects.empty()) {
      RAY_LOG(DEBUG) << "All dependencies ready for task " << task_id;
      
      // 5. 调用就绪回调
      if (task_deps.on_ready_callback) {
        task_deps.on_ready_callback();
      }
      
      // 6. 清理依赖记录
      task_dependencies_.erase(task_it);
    }
  }
  
  // 7. 清理对象到任务的映射
  object_to_waiting_tasks_.erase(it);
}
```

### 6.4 对象拉取

```cpp
void TaskDependencyManager::PullObject(
    const ObjectID &object_id,
    const TaskID &task_id) {
  
  RAY_LOG(DEBUG) << "Pulling object " << object_id 
                 << " for task " << task_id;
  
  // 1. 构造 object reference
  rpc::ObjectReference object_ref;
  object_ref.set_object_id(object_id.Binary());
  
  // 2. 设置优先级（TASK_ARGS 高优先级）
  BundlePriority priority = BundlePriority::TASK_ARGS;
  
  // 3. 调用 ObjectManager Pull
  object_manager_->Pull(
      {object_ref},
      priority,
      /*task_key=*/TaskKey(task_id));
  
  // 4. 记录拉取请求
  pending_pulls_[object_id].insert(task_id);
}
```

### 6.5 依赖超时处理

```cpp
void TaskDependencyManager::CheckDependencyTimeouts() {
  int64_t now_ms = current_time_ms();
  
  std::vector<TaskID> timed_out_tasks;
  
  // 1. 检查所有等待依赖的任务
  for (const auto &[task_id, task_deps] : task_dependencies_) {
    // 2. 检查是否超时
    if (task_deps.subscription_time_ms + dependency_timeout_ms_ < now_ms) {
      RAY_LOG(WARNING) << "Task " << task_id 
                       << " dependency timeout after " 
                       << (now_ms - task_deps.subscription_time_ms) << "ms";
      
      timed_out_tasks.push_back(task_id);
    }
  }
  
  // 3. 处理超时任务
  for (const auto &task_id : timed_out_tasks) {
    HandleDependencyTimeout(task_id);
  }
}

void TaskDependencyManager::HandleDependencyTimeout(const TaskID &task_id) {
  auto it = task_dependencies_.find(task_id);
  if (it == task_dependencies_.end()) {
    return;
  }
  
  auto &task_deps = it->second;
  
  RAY_LOG(ERROR) << "Task " << task_id << " has " 
                 << task_deps.pending_objects.size() 
                 << " unresolved dependencies after timeout";
  
  // 调用失败回调
  if (task_deps.on_timeout_callback) {
    task_deps.on_timeout_callback();
  }
  
  // 清理
  UnsubscribeDependencies(task_id);
}
```

---

## 7. 实战示例

### 7.1 监控任务调度

```python
import ray
import time

ray.init(address="auto")

# 创建一些任务
@ray.remote
def simple_task(x):
    time.sleep(0.1)
    return x * 2

# 提交任务
task_refs = [simple_task.remote(i) for i in range(100)]

# 监控调度状态
print("Monitoring task scheduling...")

for i in range(10):
    # 获取集群状态
    state = ray.global_state.cluster_resources()
    
    print(f"\n=== Iteration {i + 1} ===")
    print(f"Cluster Resources: {state}")
    
    # 检查任务完成情况
    ready, not_ready = ray.wait(task_refs, num_returns=len(task_refs), timeout=0)
    
    print(f"Completed tasks: {len(ready)}")
    print(f"Pending tasks: {len(not_ready)}")
    
    time.sleep(1)

# 等待所有任务完成
results = ray.get(task_refs)
print(f"\nAll tasks completed, results: {len(results)}")
```

### 7.2 测试调度策略

```python
import ray

ray.init(address="auto")

# 测试 NODE_AFFINITY 策略
@ray.remote(scheduling_strategy="NODE_AFFINITY:node-id-123")
def affinity_task():
    import ray
    return ray.get_runtime_context().get_node_id()

# 测试 SPREAD 策略
@ray.remote(scheduling_strategy="SPREAD")
def spread_task():
    import ray
    return ray.get_runtime_context().get_node_id()

# 执行任务
affinity_results = ray.get([affinity_task.remote() for _ in range(10)])
spread_results = ray.get([spread_task.remote() for _ in range(10)])

# 分析分布
from collections import Counter

print("NODE_AFFINITY distribution:")
print(Counter(affinity_results))

print("\nSPREAD distribution:")
print(Counter(spread_results))
```

### 7.3 依赖任务调度

```python
import ray
import numpy as np

ray.init(address="auto")

# 创建依赖链
@ray.remote
def task_a():
    print("Task A executing")
    return np.random.rand(1000, 1000)

@ray.remote
def task_b(data_from_a):
    print("Task B executing")
    return data_from_a.sum()

@ray.remote
def task_c(result_from_b):
    print("Task C executing")
    return result_from_b * 2

# 创建依赖链: A -> B -> C
ref_a = task_a.remote()
ref_b = task_b.remote(ref_a)
ref_c = task_c.remote(ref_b)

print("Dependency chain created")
print(f"Task A ref: {ref_a}")
print(f"Task B ref: {ref_b}")
print(f"Task C ref: {ref_c}")

# 获取最终结果（会自动触发依赖解析）
result = ray.get(ref_c)
print(f"\nFinal result: {result}")
```

### 7.4 调度性能测试

```python
import ray
import time
import numpy as np

ray.init(address="auto")

def benchmark_scheduling(num_tasks, task_duration):
    """测试调度性能"""
    
    @ray.remote
    def benchmark_task(duration):
        time.sleep(duration)
        return 1
    
    # 提交任务
    start_time = time.time()
    
    task_refs = [
        benchmark_task.remote(task_duration)
        for _ in range(num_tasks)
    ]
    
    submission_time = time.time() - start_time
    
    # 等待完成
    ray.get(task_refs)
    
    total_time = time.time() - start_time
    
    return {
        "num_tasks": num_tasks,
        "submission_time": submission_time,
        "total_time": total_time,
        "throughput": num_tasks / total_time
    }

# 测试不同规模
test_cases = [
    (100, 0.01),   # 100 tasks, 10ms each
    (1000, 0.01),  # 1000 tasks, 10ms each
    (10000, 0.01), # 10000 tasks, 10ms each
]

print("=== Scheduling Performance Benchmark ===\n")

for num_tasks, duration in test_cases:
    result = benchmark_scheduling(num_tasks, duration)
    
    print(f"Tasks: {result['num_tasks']}")
    print(f"  Submission: {result['submission_time']:.3f}s")
    print(f"  Total: {result['total_time']:.3f}s")
    print(f"  Throughput: {result['throughput']:.1f} tasks/s")
    print()
```

### 7.5 远程任务 Spillback

```python
import ray
import time

# 启动多节点集群
ray.init(address="auto")

@ray.remote(num_cpus=4)  # 要求 4 个 CPU
def resource_intensive_task(i):
    time.sleep(1)
    node_id = ray.get_runtime_context().get_node_id()
    return f"Task {i} on node {node_id}"

# 提交超过单节点容量的任务
# 如果单节点只有 8 个 CPU，这些任务会 spillback 到其他节点
tasks = [resource_intensive_task.remote(i) for i in range(10)]

# 获取结果
results = ray.get(tasks)

# 分析任务分布
from collections import Counter
node_distribution = Counter([r.split()[-1] for r in results])

print("Task distribution across nodes:")
for node_id, count in node_distribution.items():
    print(f"  {node_id}: {count} tasks")
```

### 7.6 调度延迟分析

```python
import ray
import time
import statistics

ray.init(address="auto")

def measure_scheduling_latency(num_samples=100):
    """测量调度延迟"""
    
    latencies = []
    
    for i in range(num_samples):
        # 记录提交时间
        submit_time = time.time()
        
        @ray.remote
        def timestamped_task():
            # 记录开始执行时间
            start_time = time.time()
            return start_time
        
        task_ref = timestamped_task.remote()
        start_time = ray.get(task_ref)
        
        # 计算调度延迟
        latency = (start_time - submit_time) * 1000  # 转换为毫秒
        latencies.append(latency)
    
    return {
        "mean": statistics.mean(latencies),
        "median": statistics.median(latencies),
        "p95": sorted(latencies)[int(len(latencies) * 0.95)],
        "p99": sorted(latencies)[int(len(latencies) * 0.99)],
        "min": min(latencies),
        "max": max(latencies)
    }

# 测量调度延迟
print("Measuring scheduling latency...")
stats = measure_scheduling_latency(100)

print("\n=== Scheduling Latency (ms) ===")
print(f"Mean:   {stats['mean']:.2f}")
print(f"Median: {stats['median']:.2f}")
print(f"P95:    {stats['p95']:.2f}")
print(f"P99:    {stats['p99']:.2f}")
print(f"Min:    {stats['min']:.2f}")
print(f"Max:    {stats['max']:.2f}")
```

---

## 总结

### 调度关键机制

| 机制 | 实现 | 优势 |
|------|------|------|
| **两层调度** | 集群调度 + 本地调度 | 分布式决策，减少中心瓶颈 |
| **Hybrid Scheduling** | 本地优先 + 远程 spillback | 平衡负载和局部性 |
| **优先级队列** | 多优先级任务队列 | 保证关键任务及时执行 |
| **依赖追踪** | TaskDependencyManager | 自动处理数据依赖 |
| **资源感知** | ClusterResourceScheduler | 避免资源不足导致调度失败 |
| **弹性调度** | 动态 Worker Pool | 自适应负载变化 |

### 最佳实践

1. **合理设置资源需求**:
   ```python
   @ray.remote(num_cpus=2, num_gpus=0.5)
   def task():
       pass
   ```

2. **使用合适的调度策略**:
   ```python
   # Spread 策略，分散负载
   @ray.remote(scheduling_strategy="SPREAD")
   def spread_task():
       pass
   ```

3. **避免过多小任务**:
   - 合并小任务减少调度开销
   - 使用 ray.wait() 批量处理

4. **监控调度性能**:
   - 调度延迟
   - 任务排队时间
   - 节点负载分布

5. **优化依赖链**:
   - 减少依赖深度
   - 使用 ray.wait() 并行化
   - 避免不必要的数据传输

---

**相关文档**：
- [Raylet_源码阅读指南.md](./Raylet_源码阅读指南.md) - Raylet 整体架构
- [Raylet_启动初始化详解.md](./Raylet_启动初始化详解.md) - 启动流程
- [Raylet_资源管理详解.md](./Raylet_资源管理详解.md) - 资源管理机制
- [GCS_调度策略详解.md](./GCS_调度策略详解.md) - GCS 调度策略

