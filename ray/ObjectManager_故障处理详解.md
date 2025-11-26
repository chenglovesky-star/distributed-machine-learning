# ObjectManager 故障处理详解

本文档深入解析 Ray ObjectManager 的故障处理机制，包括节点故障处理、传输失败重试、对象丢失检测、超时处理以及故障恢复策略。

---

## 目录

1. [故障处理概述](#1-故障处理概述)
2. [节点故障处理](#2-节点故障处理)
3. [传输失败与重试机制](#3-传输失败与重试机制)
4. [对象丢失检测](#4-对象丢失检测)
5. [超时处理机制](#5-超时处理机制)
6. [故障恢复策略](#6-故障恢复策略)
7. [实战示例](#7-实战示例)

---

## 1. 故障处理概述

### 1.1 故障类型分类

在分布式对象管理系统中，可能遇到以下类型的故障：

| 故障类型 | 描述 | 影响范围 | 恢复策略 |
|---------|------|---------|---------|
| **节点故障** | 节点崩溃、网络分区 | 该节点上的所有对象不可用 | 对象重建、位置更新 |
| **传输失败** | 网络超时、连接断开 | 单个对象传输失败 | 重试、切换节点 |
| **对象丢失** | 所有副本都不可用 | 单个或多个对象 | 重建对象、通知上层 |
| **内存不足** | Plasma Store 空间耗尽 | 无法接收新对象 | 对象溢出、拒绝传输 |
| **Owner 故障** | 对象 Owner Worker 崩溃 | 无法追踪对象位置 | GCS 接管位置管理 |

### 1.2 故障处理架构

```
┌─────────────────────────────────────────────────────────────────┐
│                   故障检测层                                      │
│  ┌──────────────┐  ┌──────────────┐  ┌──────────────┐          │
│  │ GCS 心跳检测 │  │ RPC 超时检测 │  │ Pull 超时检测│          │
│  └──────────────┘  └──────────────┘  └──────────────┘          │
└─────────────────────────────────────────────────────────────────┘
                            │
                            v
┌─────────────────────────────────────────────────────────────────┐
│                   故障处理层                                      │
│  ┌──────────────────────────────────────────────────────────┐  │
│  │              ObjectManager::HandleNodeRemoved()          │  │
│  │  - 清理 Push/Pull 状态                                   │  │
│  │  - 更新对象位置                                          │  │
│  │  - 触发重试逻辑                                          │  │
│  └──────────────────────────────────────────────────────────┘  │
│  ┌──────────────────────────────────────────────────────────┐  │
│  │              PullManager::OnLocationChange()             │  │
│  │  - 检测对象是否丢失                                      │  │
│  │  - 标记为 pending_creation                               │  │
│  │  - 设置超时时间                                          │  │
│  └──────────────────────────────────────────────────────────┘  │
└─────────────────────────────────────────────────────────────────┘
                            │
                            v
┌─────────────────────────────────────────────────────────────────┐
│                   故障恢复层                                      │
│  ┌──────────────────────────────────────────────────────────┐  │
│  │              Task 重试机制 (Ray Core)                    │  │
│  │  - 重新执行生成对象的任务                                │  │
│  │  - 重建对象 lineage                                      │  │
│  └──────────────────────────────────────────────────────────┘  │
│  ┌──────────────────────────────────────────────────────────┐  │
│  │              对象溢出恢复                                 │  │
│  │  - 从磁盘/云存储恢复对象                                 │  │
│  └──────────────────────────────────────────────────────────┘  │
└─────────────────────────────────────────────────────────────────┘
```

### 1.3 故障处理原则

1. **快速失败（Fail Fast）**: 尽早检测故障，避免级联失败
2. **自动重试（Auto Retry）**: 瞬时故障自动重试，避免误报
3. **优雅降级（Graceful Degradation）**: 部分故障不影响整体服务
4. **透明恢复（Transparent Recovery）**: 上层应用无感知恢复
5. **状态一致性（State Consistency）**: 确保分布式状态最终一致

---

## 2. 节点故障处理

### 2.1 节点故障检测

#### 2.1.1 GCS 心跳机制

```cpp
// 来源: ray/src/ray/gcs/gcs_server/gcs_node_manager.cc

void GcsNodeManager::CheckDeadNodes() {
  // 1. 获取当前时间
  int64_t now_ms = current_time_ms();
  
  // 2. 遍历所有活跃节点
  for (const auto &[node_id, node_info] : alive_nodes_) {
    // 3. 检查最后心跳时间
    int64_t last_heartbeat_ms = node_info.last_heartbeat_timestamp_ms();
    int64_t elapsed_ms = now_ms - last_heartbeat_ms;
    
    // 4. 如果超时，标记为死亡
    if (elapsed_ms > kNodeFailureDetectionMs) {
      RAY_LOG(WARNING) << "Node " << node_id << " timed out, marking as dead. "
                       << "Last heartbeat was " << elapsed_ms << "ms ago.";
      
      // 5. 触发节点移除
      OnNodeFailure(node_id);
    }
  }
}

// 默认心跳超时时间: 120 秒
constexpr int64_t kNodeFailureDetectionMs = 120 * 1000;
```

#### 2.1.2 节点故障通知流程

```
GCS 检测到节点故障
      │
      ├─> GcsNodeManager::OnNodeFailure()
      │
      ├─> 更新节点状态为 DEAD
      │
      ├─> 发布节点移除事件到 Pub/Sub
      │   rpc::NodeDeathInfo {
      │     node_id: "dead-node-123",
      │     reason: TIMEOUT / CRASH,
      │     timestamp_ms: 1234567890
      │   }
      │
      v
所有订阅者收到通知
      │
      ├─> Raylet::HandleNodeRemoved()
      ├─> ObjectManager::HandleNodeRemoved()
      ├─> Actor Manager::HandleNodeRemoved()
      └─> Task Manager::HandleNodeRemoved()
```

### 2.2 ObjectManager 节点故障处理

#### 2.2.1 HandleNodeRemoved 实现

```cpp
// 来源: ray/src/ray/object_manager/object_manager.cc

void ObjectManager::HandleNodeRemoved(const NodeID &node_id) {
  RAY_LOG(INFO) << "Node removed: " << node_id;
  
  // 1. 清理 Push 状态
  HandleNodeRemovedFromPushManager(node_id);
  
  // 2. 更新对象位置信息
  HandleNodeRemovedFromObjectDirectory(node_id);
  
  // 3. 清理 RPC 客户端
  HandleNodeRemovedFromRpcClients(node_id);
  
  // 4. 通知 Pull Manager
  // Pull Manager 会自动处理位置变更
}
```

#### 2.2.2 清理 Push 状态

```cpp
void ObjectManager::HandleNodeRemovedFromPushManager(const NodeID &node_id) {
  // 1. 获取所有到该节点的推送请求
  auto ongoing_pushes = push_manager_->GetOngoingPushes(node_id);
  
  for (const auto &object_id : ongoing_pushes) {
    RAY_LOG(DEBUG) << "Cancelling push of object " << object_id 
                   << " to failed node " << node_id;
    
    // 2. 取消推送
    push_manager_->CancelPush(object_id, node_id);
    
    // 3. 更新统计信息
    num_push_requests_cancelled_++;
  }
  
  // 4. 清理节点的推送状态
  push_manager_->RemoveNode(node_id);
}
```

#### 2.2.3 更新对象位置

```cpp
void ObjectManager::HandleNodeRemovedFromObjectDirectory(
    const NodeID &node_id) {
  
  // 1. 通知 Object Directory
  object_directory_->HandleNodeRemoved(node_id);
  
  // ObjectDirectory 内部实现:
  // - 遍历所有 LocationListenerState
  // - 从 current_object_locations 移除 node_id
  // - 触发所有注册的回调函数
  // - 回调 PullManager::OnLocationChange()
}
```

#### 2.2.4 清理 RPC 客户端

```cpp
void ObjectManager::HandleNodeRemovedFromRpcClients(const NodeID &node_id) {
  // 1. 查找 RPC 客户端
  auto it = remote_object_manager_clients_.find(node_id);
  if (it == remote_object_manager_clients_.end()) {
    return;
  }
  
  // 2. 关闭连接
  auto &client = it->second;
  client->Shutdown();
  
  // 3. 移除客户端
  remote_object_manager_clients_.erase(it);
  
  RAY_LOG(DEBUG) << "Removed RPC client for node: " << node_id;
}
```

### 2.3 Pull Manager 的故障处理

#### 2.3.1 OnLocationChange 处理节点故障

```cpp
// 来源: ray/src/ray/object_manager/pull_manager.cc

void PullManager::OnLocationChange(
    const ObjectID &object_id,
    const std::unordered_set<NodeID> &client_ids,
    const std::string &spilled_url,
    const NodeID &spilled_node_id,
    bool pending_creation,
    size_t object_size) {
  
  // 1. 查找 Pull 请求
  auto it = object_pull_requests_.find(object_id);
  if (it == object_pull_requests_.end()) {
    return;  // 没有活跃的 Pull 请求
  }
  
  auto &request = it->second;
  
  // 2. 更新位置信息
  request.client_locations = client_ids;
  request.spilled_url = spilled_url;
  request.spilled_node_id = spilled_node_id;
  request.object_size = object_size;
  
  // 3. 检查对象是否丢失
  bool is_lost = client_ids.empty() && 
                 spilled_url.empty() && 
                 !pending_creation;
  
  if (is_lost) {
    // 对象完全丢失
    HandleObjectLost(object_id);
    return;
  }
  
  // 4. 检查对象是否正在创建
  if (pending_creation) {
    RAY_LOG(DEBUG) << "Object " << object_id << " is pending creation";
    
    // 设置超时时间
    request.expiration_time_seconds = 
        current_time_s() + pull_timeout_seconds_;
    
    return;
  }
  
  // 5. 对象可用，尝试拉取
  if (!client_ids.empty() || !spilled_url.empty()) {
    TryToMakeObjectLocal(object_id);
  }
}
```

#### 2.3.2 处理对象丢失

```cpp
void PullManager::HandleObjectLost(const ObjectID &object_id) {
  auto it = object_pull_requests_.find(object_id);
  if (it == object_pull_requests_.end()) {
    return;
  }
  
  auto &request = it->second;
  
  RAY_LOG(WARNING) << "Object " << object_id << " is lost. "
                   << "All replicas are unavailable.";
  
  // 1. 设置超时时间（等待可能的重建）
  request.expiration_time_seconds = 
      current_time_s() + object_lost_timeout_seconds_;
  
  // 2. 增加失败计数
  request.num_failed_attempts++;
  
  // 3. 如果超过最大重试次数，通知上层
  if (request.num_failed_attempts > max_object_reconstruction_attempts_) {
    RAY_LOG(ERROR) << "Object " << object_id 
                   << " cannot be reconstructed after " 
                   << request.num_failed_attempts << " attempts.";
    
    // 调用失败回调
    if (on_object_lost_) {
      on_object_lost_(object_id);
    }
    
    // 取消 Pull 请求
    CancelPullRequest(object_id);
  }
}
```

### 2.4 Owner Worker 故障处理

#### 2.4.1 Owner 故障的影响

**Owner Worker 的作用**:
- 维护对象的所有副本位置
- 接收其他节点的位置更新
- 通过 Pub/Sub 广播位置变更

**Owner 故障后的问题**:
- 无法更新对象位置
- 无法订阅对象位置变更
- 位置信息可能过期

#### 2.4.2 GCS 接管位置管理

```cpp
// 来源: ray/src/ray/object_manager/ownership_object_directory.cc

void OwnershipBasedObjectDirectory::HandleOwnerFailure(
    const WorkerID &owner_worker_id) {
  
  RAY_LOG(WARNING) << "Owner worker failed: " << owner_worker_id;
  
  // 1. 清理待发送的位置更新
  auto it = location_buffers_.find(owner_worker_id);
  if (it != location_buffers_.end()) {
    RAY_LOG(DEBUG) << "Discarding " << it->second.first.size() 
                   << " pending location updates for failed owner";
    location_buffers_.erase(it);
  }
  
  // 2. 清理飞行中的请求
  in_flight_requests_.erase(owner_worker_id);
  
  // 3. 切换到 GCS 模式（如果配置允许）
  // 某些对象可能切换为由 GCS 管理位置信息
  if (use_gcs_fallback_) {
    SwitchToGcsMode(owner_worker_id);
  }
}
```

---

## 3. 传输失败与重试机制

### 3.1 传输失败的类型

```cpp
// 来源: ray/src/ray/object_manager/object_manager.h

enum class TransferFailureReason {
  /// RPC 超时
  TIMEOUT,
  
  /// 网络连接断开
  CONNECTION_LOST,
  
  /// 远程节点内存不足
  OUT_OF_MEMORY,
  
  /// 对象在远程节点不存在
  OBJECT_NOT_FOUND,
  
  /// 传输被取消
  CANCELLED,
  
  /// 其他错误
  UNKNOWN
};
```

### 3.2 Push 传输失败处理

#### 3.2.1 SendObjectChunk 失败回调

```cpp
// 来源: ray/src/ray/object_manager/object_manager.cc

void ObjectManager::SendObjectChunk(
    const ObjectID &object_id,
    const NodeID &node_id,
    uint64_t chunk_index,
    std::function<void(const Status &)> on_complete) {
  
  // 构造 RPC 请求...
  
  // 发送 RPC
  auto client = GetRpcClient(node_id);
  client->Push(
      request,
      [this, object_id, node_id, chunk_index, on_complete](
          const Status &status, 
          const rpc::PushReply &reply) {
        
        // 1. 检查 RPC 状态
        if (!status.ok()) {
          RAY_LOG(WARNING) << "Failed to push chunk " << chunk_index 
                          << " of object " << object_id 
                          << " to node " << node_id 
                          << ": " << status.message();
          
          // 2. 处理失败
          HandlePushFailure(object_id, node_id, status);
          
          // 3. 调用完成回调
          on_complete(status);
          return;
        }
        
        // 4. 检查远程节点返回的状态
        if (reply.status() != 0) {
          Status error_status = Status::Invalid(reply.error_message());
          HandlePushFailure(object_id, node_id, error_status);
          on_complete(error_status);
          return;
        }
        
        // 5. 成功
        on_complete(Status::OK());
      });
}
```

#### 3.2.2 HandlePushFailure 实现

```cpp
void ObjectManager::HandlePushFailure(
    const ObjectID &object_id,
    const NodeID &node_id,
    const Status &error) {
  
  // 1. 记录失败统计
  num_push_requests_failed_++;
  
  // 2. 分析失败原因
  TransferFailureReason reason = ClassifyFailureReason(error);
  
  // 3. 根据原因决定是否重试
  bool should_retry = ShouldRetryPush(reason);
  
  if (!should_retry) {
    RAY_LOG(ERROR) << "Push of object " << object_id 
                   << " to node " << node_id 
                   << " failed permanently: " << error.message();
    
    // 清理推送状态
    push_manager_->CancelPush(object_id, node_id);
    return;
  }
  
  // 4. 重试推送
  SchedulePushRetry(object_id, node_id);
}

bool ObjectManager::ShouldRetryPush(TransferFailureReason reason) {
  switch (reason) {
    case TransferFailureReason::TIMEOUT:
    case TransferFailureReason::CONNECTION_LOST:
      // 网络瞬时故障，可以重试
      return true;
    
    case TransferFailureReason::OUT_OF_MEMORY:
      // 远程节点内存不足，暂时不重试
      return false;
    
    case TransferFailureReason::OBJECT_NOT_FOUND:
      // 对象不存在，不重试
      return false;
    
    case TransferFailureReason::CANCELLED:
      // 已取消，不重试
      return false;
    
    default:
      return false;
  }
}
```

#### 3.2.3 Push 重试调度

```cpp
void ObjectManager::SchedulePushRetry(
    const ObjectID &object_id,
    const NodeID &node_id) {
  
  // 1. 获取重试计数
  auto retry_key = std::make_pair(object_id, node_id);
  int retry_count = push_retry_counts_[retry_key]++;
  
  // 2. 检查是否超过最大重试次数
  if (retry_count >= max_push_retries_) {
    RAY_LOG(ERROR) << "Push of object " << object_id 
                   << " to node " << node_id 
                   << " failed after " << retry_count << " retries";
    
    push_manager_->CancelPush(object_id, node_id);
    push_retry_counts_.erase(retry_key);
    return;
  }
  
  // 3. 计算退避时间（指数退避）
  int backoff_ms = CalculateBackoffMs(retry_count);
  
  RAY_LOG(INFO) << "Retrying push of object " << object_id 
                << " to node " << node_id 
                << " in " << backoff_ms << "ms (attempt " 
                << retry_count + 1 << ")";
  
  // 4. 调度重试
  main_service_->post(
      [this, object_id, node_id]() {
        Push(object_id, node_id);
      },
      boost::posix_time::milliseconds(backoff_ms));
}

int ObjectManager::CalculateBackoffMs(int retry_count) {
  // 指数退避: 100ms, 200ms, 400ms, 800ms, ...
  // 最大 30 秒
  int backoff_ms = 100 * (1 << retry_count);
  return std::min(backoff_ms, 30000);
}
```

### 3.3 Pull 传输失败处理

#### 3.3.1 Pull 请求超时检测

```cpp
// 来源: ray/src/ray/object_manager/pull_manager.cc

void PullManager::Tick() {
  // 1. 检查超时的 Pull 请求
  int64_t now_s = current_time_s();
  
  std::vector<ObjectID> timed_out_objects;
  
  for (auto &[object_id, request] : object_pull_requests_) {
    // 2. 检查是否设置了超时
    if (request.retry_timer_set && 
        request.next_pull_time_s <= now_s) {
      
      RAY_LOG(DEBUG) << "Pull request for object " << object_id 
                     << " timed out, retrying...";
      
      timed_out_objects.push_back(object_id);
    }
  }
  
  // 3. 重试超时的请求
  for (const auto &object_id : timed_out_objects) {
    RetryPullRequest(object_id);
  }
}
```

#### 3.3.2 Pull 重试逻辑

```cpp
void PullManager::RetryPullRequest(const ObjectID &object_id) {
  auto it = object_pull_requests_.find(object_id);
  if (it == object_pull_requests_.end()) {
    return;
  }
  
  auto &request = it->second;
  
  // 1. 增加重试计数
  request.num_retries++;
  
  // 2. 检查是否超过最大重试次数
  if (request.num_retries > max_pull_retries_) {
    RAY_LOG(ERROR) << "Pull request for object " << object_id 
                   << " failed after " << request.num_retries 
                   << " retries";
    
    // 标记为失败
    HandlePullFailure(object_id);
    return;
  }
  
  // 3. 如果对象位置为空，重新订阅
  if (request.client_locations.empty() && 
      request.spilled_url.empty()) {
    
    RAY_LOG(DEBUG) << "Object " << object_id 
                   << " has no known locations, resubscribing...";
    
    // 重新订阅位置
    ResubscribeObjectLocation(object_id);
    return;
  }
  
  // 4. 尝试从不同的节点拉取
  TryToMakeObjectLocal(object_id);
}
```

#### 3.3.3 Pull 失败回退策略

```cpp
void PullManager::TryToMakeObjectLocal(const ObjectID &object_id) {
  auto it = object_pull_requests_.find(object_id);
  if (it == object_pull_requests_.end()) {
    return;
  }
  
  auto &request = it->second;
  
  // 1. 优先从溢出存储恢复
  if (!request.spilled_url.empty()) {
    RAY_LOG(DEBUG) << "Restoring object " << object_id 
                   << " from spilled storage: " << request.spilled_url;
    
    restore_spilled_object_(
        object_id,
        request.spilled_url,
        [this, object_id](const Status &status) {
          if (!status.ok()) {
            RAY_LOG(WARNING) << "Failed to restore spilled object " 
                            << object_id << ": " << status.message();
            
            // 恢复失败，尝试从远程节点拉取
            PullFromRemoteNodes(object_id);
          }
        });
    
    return;
  }
  
  // 2. 从远程节点拉取
  if (!request.client_locations.empty()) {
    PullFromRemoteNodes(object_id);
    return;
  }
  
  // 3. 无可用位置
  RAY_LOG(WARNING) << "Object " << object_id 
                   << " has no available locations";
}

void PullManager::PullFromRemoteNodes(const ObjectID &object_id) {
  auto it = object_pull_requests_.find(object_id);
  if (it == object_pull_requests_.end()) {
    return;
  }
  
  auto &request = it->second;
  
  // 1. 选择一个节点（避免重复选择失败的节点）
  NodeID selected_node;
  bool found = SelectBestNodeForPull(request, &selected_node);
  
  if (!found) {
    RAY_LOG(WARNING) << "No available node to pull object " << object_id;
    
    // 设置重试定时器
    UpdateRetryTimer(request, object_id);
    return;
  }
  
  // 2. 发送 Pull 请求
  RAY_LOG(DEBUG) << "Pulling object " << object_id 
                 << " from node " << selected_node;
  
  send_pull_request_(object_id, selected_node);
  
  // 3. 记录尝试的节点（避免立即重试相同节点）
  request.attempted_nodes.insert(selected_node);
  
  // 4. 设置超时时间
  UpdateRetryTimer(request, object_id);
}

bool PullManager::SelectBestNodeForPull(
    const ObjectPullRequest &request,
    NodeID *selected_node) {
  
  std::vector<NodeID> available_nodes;
  
  // 1. 筛选未尝试过的节点
  for (const auto &node_id : request.client_locations) {
    if (request.attempted_nodes.find(node_id) == 
        request.attempted_nodes.end()) {
      available_nodes.push_back(node_id);
    }
  }
  
  // 2. 如果所有节点都尝试过，清空尝试记录重新开始
  if (available_nodes.empty()) {
    available_nodes.assign(
        request.client_locations.begin(),
        request.client_locations.end());
    
    // 清空尝试记录（除非已超过最大重试次数）
    if (request.num_retries < max_pull_retries_) {
      request.attempted_nodes.clear();
    }
  }
  
  // 3. 随机选择一个节点
  if (!available_nodes.empty()) {
    std::uniform_int_distribution<> dist(0, available_nodes.size() - 1);
    *selected_node = available_nodes[dist(gen_)];
    return true;
  }
  
  return false;
}
```

---

## 4. 对象丢失检测

### 4.1 对象丢失的定义

**对象丢失的条件**:
1. 所有已知副本所在的节点都已故障
2. 对象没有溢出到外部存储
3. 对象不在创建中（pending_creation = false）

### 4.2 丢失检测流程

```
节点 A, B, C 都持有对象 obj_123
      │
      ├─> 节点 A 故障
      │   └─> OnLocationChange([B, C])
      │
      ├─> 节点 B 故障
      │   └─> OnLocationChange([C])
      │
      └─> 节点 C 故障
          └─> OnLocationChange([])  ← 对象丢失!
              │
              ├─> client_locations.empty() ✓
              ├─> spilled_url.empty() ✓
              ├─> !pending_creation ✓
              │
              v
          HandleObjectLost(obj_123)
```

### 4.3 丢失检测实现

```cpp
// 来源: ray/src/ray/object_manager/pull_manager.cc

void PullManager::OnLocationChange(
    const ObjectID &object_id,
    const std::unordered_set<NodeID> &client_ids,
    const std::string &spilled_url,
    const NodeID &spilled_node_id,
    bool pending_creation,
    size_t object_size) {
  
  auto it = object_pull_requests_.find(object_id);
  if (it == object_pull_requests_.end()) {
    return;
  }
  
  auto &request = it->second;
  
  // 更新位置信息
  request.client_locations = client_ids;
  request.spilled_url = spilled_url;
  request.spilled_node_id = spilled_node_id;
  
  // 检测对象是否丢失
  bool is_lost = client_ids.empty() && 
                 spilled_url.empty() && 
                 !pending_creation;
  
  if (is_lost) {
    RAY_LOG(WARNING) << "Object " << object_id << " is lost!";
    HandleObjectLost(object_id);
  }
}

void PullManager::HandleObjectLost(const ObjectID &object_id) {
  auto it = object_pull_requests_.find(object_id);
  if (it == object_pull_requests_.end()) {
    return;
  }
  
  auto &request = it->second;
  
  // 1. 记录对象丢失事件
  num_objects_lost_++;
  
  // 2. 判断是否可以重建
  if (object_can_be_reconstructed_(object_id)) {
    RAY_LOG(INFO) << "Object " << object_id 
                  << " is lost but can be reconstructed";
    
    // 设置为 pending_creation 状态
    request.pending_creation = true;
    
    // 设置超时时间（等待重建）
    request.expiration_time_seconds = 
        current_time_s() + reconstruction_timeout_seconds_;
    
    // 触发重建（通过 lineage）
    TriggerObjectReconstruction(object_id);
    
  } else {
    RAY_LOG(ERROR) << "Object " << object_id 
                   << " is lost and cannot be reconstructed";
    
    // 调用失败回调
    if (on_object_lost_) {
      on_object_lost_(object_id);
    }
    
    // 取消 Pull 请求
    CancelPullRequest(object_id);
  }
}
```

### 4.4 对象重建触发

```cpp
void PullManager::TriggerObjectReconstruction(const ObjectID &object_id) {
  // 1. 检查重建次数
  auto it = object_reconstruction_attempts_.find(object_id);
  int attempts = 0;
  
  if (it != object_reconstruction_attempts_.end()) {
    attempts = ++it->second;
  } else {
    object_reconstruction_attempts_[object_id] = 1;
    attempts = 1;
  }
  
  // 2. 检查是否超过最大重建次数
  if (attempts > max_reconstruction_attempts_) {
    RAY_LOG(ERROR) << "Object " << object_id 
                   << " cannot be reconstructed after " 
                   << attempts << " attempts";
    return;
  }
  
  RAY_LOG(INFO) << "Triggering reconstruction for object " << object_id
                << " (attempt " << attempts << ")";
  
  // 3. 通知 Core Worker 重建对象
  // Core Worker 会根据 lineage 重新执行任务
  if (trigger_reconstruction_) {
    trigger_reconstruction_(object_id);
  }
}
```

---

## 5. 超时处理机制

### 5.1 超时类型

| 超时类型 | 默认值 | 用途 | 超时后动作 |
|---------|--------|------|-----------|
| **Pull 超时** | 60秒 | 单次 Pull 请求 | 重试 Pull |
| **Push 超时** | 60秒 | 单次 Push 请求 | 取消 Push |
| **重建超时** | 300秒 | 等待对象重建 | 标记为永久失败 |
| **RPC 超时** | 30秒 | gRPC 调用 | 返回超时错误 |
| **心跳超时** | 120秒 | 节点存活检测 | 标记节点为故障 |

### 5.2 Pull 超时处理

#### 5.2.1 设置超时定时器

```cpp
// 来源: ray/src/ray/object_manager/pull_manager.cc

void PullManager::UpdateRetryTimer(
    ObjectPullRequest &request,
    const ObjectID &object_id) {
  
  // 1. 计算下次重试时间
  int64_t now_s = current_time_s();
  int64_t timeout_s = pull_timeout_seconds_;
  
  request.next_pull_time_s = now_s + timeout_s;
  request.retry_timer_set = true;
  
  RAY_LOG(DEBUG) << "Set pull retry timer for object " << object_id
                 << ", will retry at " << request.next_pull_time_s;
}
```

#### 5.2.2 Tick 检查超时

```cpp
void PullManager::Tick() {
  int64_t now_s = current_time_s();
  
  // 1. 检查 Pull 请求超时
  for (auto &[object_id, request] : object_pull_requests_) {
    if (request.retry_timer_set && 
        request.next_pull_time_s <= now_s) {
      
      RAY_LOG(DEBUG) << "Pull request for object " << object_id 
                     << " timed out";
      
      // 重置定时器标志
      request.retry_timer_set = false;
      
      // 重试拉取
      RetryPullRequest(object_id);
    }
  }
  
  // 2. 检查重建超时
  for (auto &[object_id, request] : object_pull_requests_) {
    if (request.pending_creation && 
        request.expiration_time_seconds > 0 &&
        request.expiration_time_seconds <= now_s) {
      
      RAY_LOG(WARNING) << "Object " << object_id 
                       << " reconstruction timed out after " 
                       << (now_s - (request.expiration_time_seconds - 
                                    reconstruction_timeout_seconds_))
                       << " seconds";
      
      // 标记为永久失败
      HandleReconstructionTimeout(object_id);
    }
  }
  
  // 3. 调度下一次 Tick
  ScheduleNextTick();
}
```

### 5.3 Push 超时处理

```cpp
void ObjectManager::SendObjectChunk(
    const ObjectID &object_id,
    const NodeID &node_id,
    uint64_t chunk_index) {
  
  // 1. 设置 RPC 超时
  rpc::ClientCallOptions options;
  options.timeout_ms = push_timeout_ms_;  // 默认 60000ms
  
  // 2. 发送 RPC
  auto client = GetRpcClient(node_id);
  client->Push(
      request,
      options,
      [this, object_id, node_id, chunk_index](
          const Status &status, 
          const rpc::PushReply &reply) {
        
        // 3. 检查是否超时
        if (status.IsTimedOut()) {
          RAY_LOG(WARNING) << "Push chunk " << chunk_index 
                          << " of object " << object_id 
                          << " to node " << node_id 
                          << " timed out after " << push_timeout_ms_ << "ms";
          
          // 处理超时
          HandlePushTimeout(object_id, node_id, chunk_index);
        }
      });
}

void ObjectManager::HandlePushTimeout(
    const ObjectID &object_id,
    const NodeID &node_id,
    uint64_t chunk_index) {
  
  // 1. 增加超时计数
  num_push_timeouts_++;
  
  // 2. 检查是否应该重试
  auto retry_key = std::make_pair(object_id, node_id);
  int retry_count = push_retry_counts_[retry_key];
  
  if (retry_count < max_push_retries_) {
    // 重试
    SchedulePushRetry(object_id, node_id);
  } else {
    // 超过最大重试次数，取消推送
    RAY_LOG(ERROR) << "Push of object " << object_id 
                   << " to node " << node_id 
                   << " timed out after " << retry_count << " attempts";
    
    push_manager_->CancelPush(object_id, node_id);
    push_retry_counts_.erase(retry_key);
  }
}
```

### 5.4 重建超时处理

```cpp
void PullManager::HandleReconstructionTimeout(const ObjectID &object_id) {
  auto it = object_pull_requests_.find(object_id);
  if (it == object_pull_requests_.end()) {
    return;
  }
  
  auto &request = it->second;
  
  RAY_LOG(ERROR) << "Object " << object_id 
                 << " reconstruction timed out";
  
  // 1. 清除 pending_creation 标志
  request.pending_creation = false;
  
  // 2. 增加失败计数
  request.num_failed_attempts++;
  
  // 3. 检查是否超过最大失败次数
  if (request.num_failed_attempts > max_object_reconstruction_attempts_) {
    RAY_LOG(ERROR) << "Object " << object_id 
                   << " failed reconstruction after " 
                   << request.num_failed_attempts << " attempts";
    
    // 调用失败回调
    if (on_object_lost_) {
      on_object_lost_(object_id);
    }
    
    // 取消 Pull 请求
    CancelPullRequest(object_id);
    
  } else {
    // 再次触发重建
    TriggerObjectReconstruction(object_id);
  }
}
```

---

## 6. 故障恢复策略

### 6.1 对象副本冗余策略

#### 6.1.1 主动复制

```cpp
// Ray 支持配置对象的副本数量
// 来源: ray/src/ray/core_worker/core_worker.cc

void CoreWorker::PutObjectWithReplication(
    const RayObject &object,
    const ObjectID &object_id,
    int num_replicas) {
  
  // 1. 在本地创建对象
  Status status = object_interface_.Put(object, object_id);
  if (!status.ok()) {
    RAY_LOG(ERROR) << "Failed to put object: " << status.message();
    return;
  }
  
  // 2. 如果需要多个副本，主动推送到其他节点
  if (num_replicas > 1) {
    std::vector<NodeID> target_nodes = 
        SelectNodesForReplication(num_replicas - 1);
    
    for (const auto &node_id : target_nodes) {
      RAY_LOG(DEBUG) << "Replicating object " << object_id 
                     << " to node " << node_id;
      
      // 主动推送
      object_manager_.Push(object_id, node_id);
    }
  }
}
```

#### 6.1.2 被动复制（基于访问模式）

```cpp
// 当对象被频繁访问时，自动创建副本
void ObjectManager::MaybeReplicateObject(const ObjectID &object_id) {
  // 1. 检查对象访问计数
  int access_count = object_access_counts_[object_id];
  
  // 2. 如果访问频繁且副本少，创建新副本
  if (access_count > replication_threshold_ && 
      GetNumReplicas(object_id) < max_replicas_) {
    
    // 选择目标节点
    NodeID target_node = SelectNodeForReplication(object_id);
    
    RAY_LOG(INFO) << "Auto-replicating hot object " << object_id 
                  << " to node " << target_node;
    
    // 推送副本
    Push(object_id, target_node);
  }
}
```

### 6.2 对象重建策略

#### 6.2.1 基于 Lineage 的重建

```
原始任务图:
  task_1() -> obj_A -> task_2(obj_A) -> obj_B
                         │
                         └─> obj_B 丢失!

重建流程:
1. 检测到 obj_B 丢失
2. 查找生成 obj_B 的任务: task_2
3. 检查 task_2 的依赖: obj_A
4. 如果 obj_A 也丢失，递归重建 obj_A
5. 重新执行 task_2(obj_A)
6. 生成新的 obj_B
```

#### 6.2.2 重建实现

```cpp
// 来源: ray/src/ray/core_worker/task_manager.cc

void TaskManager::ReconstructObject(const ObjectID &object_id) {
  RAY_LOG(INFO) << "Reconstructing object: " << object_id;
  
  // 1. 查找生成该对象的任务
  TaskID task_id = GetTaskIdForObject(object_id);
  
  if (task_id.IsNil()) {
    RAY_LOG(ERROR) << "Cannot reconstruct object " << object_id 
                   << ": no task lineage found";
    return;
  }
  
  // 2. 获取任务规范
  auto task_spec = GetTaskSpec(task_id);
  
  // 3. 检查任务的依赖对象
  for (const auto &dep_id : task_spec.GetDependencies()) {
    if (!IsObjectAvailable(dep_id)) {
      RAY_LOG(DEBUG) << "Dependency " << dep_id 
                     << " not available, reconstructing...";
      
      // 递归重建依赖
      ReconstructObject(dep_id);
    }
  }
  
  // 4. 重新提交任务
  RAY_LOG(INFO) << "Resubmitting task " << task_id 
                << " to reconstruct object " << object_id;
  
  ResubmitTask(task_spec);
}
```

### 6.3 优雅降级策略

#### 6.3.1 部分故障容忍

```python
# Python API 支持部分成功的批量操作
import ray

# 批量获取对象，部分失败不影响其他
@ray.remote
def get_with_timeout(obj_ref, timeout=60):
    try:
        return ray.get(obj_ref, timeout=timeout)
    except ray.exceptions.GetTimeoutError:
        return None  # 返回默认值
    except ray.exceptions.ObjectLostError:
        return None  # 对象丢失，返回默认值

object_refs = [task.remote() for _ in range(100)]

# 容忍部分失败
results = ray.get([
    get_with_timeout.remote(ref) for ref in object_refs
])

# 过滤掉失败的结果
valid_results = [r for r in results if r is not None]
print(f"Got {len(valid_results)} out of {len(object_refs)} results")
```

#### 6.3.2 降级存储策略

```cpp
// 内存不足时，降级到磁盘存储
void ObjectManager::HandleOutOfMemory(const ObjectID &object_id) {
  RAY_LOG(WARNING) << "Out of memory when creating object " << object_id
                   << ", spilling to disk";
  
  // 1. 选择对象进行溢出
  std::vector<ObjectID> objects_to_spill = 
      SelectObjectsForSpilling(/* required_bytes */ object_size);
  
  // 2. 溢出对象到磁盘
  for (const auto &obj_id : objects_to_spill) {
    SpillObject(obj_id);
  }
  
  // 3. 重试创建对象
  RetryCreateObject(object_id);
}
```

### 6.4 快速故障切换

#### 6.4.1 预测性故障检测

```cpp
// 基于历史数据预测节点故障
class NodeHealthPredictor {
 public:
  bool IsPotentiallyFailing(const NodeID &node_id) {
    // 1. 检查最近的心跳延迟
    double avg_heartbeat_latency = GetAverageHeartbeatLatency(node_id);
    if (avg_heartbeat_latency > warning_threshold_) {
      return true;
    }
    
    // 2. 检查 RPC 失败率
    double rpc_failure_rate = GetRpcFailureRate(node_id);
    if (rpc_failure_rate > failure_rate_threshold_) {
      return true;
    }
    
    // 3. 检查资源使用率
    double memory_usage = GetMemoryUsageRatio(node_id);
    if (memory_usage > 0.95) {  // 95% 内存使用
      return true;
    }
    
    return false;
  }
  
 private:
  double warning_threshold_ = 5000.0;  // 5秒
  double failure_rate_threshold_ = 0.1;  // 10% 失败率
};
```

#### 6.4.2 主动切换策略

```cpp
void PullManager::SelectNodeWithFailoverConsideration(
    const ObjectPullRequest &request,
    NodeID *selected_node) {
  
  std::vector<NodeID> healthy_nodes;
  std::vector<NodeID> warning_nodes;
  
  // 1. 根据节点健康状况分类
  for (const auto &node_id : request.client_locations) {
    if (health_predictor_.IsPotentiallyFailing(node_id)) {
      warning_nodes.push_back(node_id);
    } else {
      healthy_nodes.push_back(node_id);
    }
  }
  
  // 2. 优先选择健康节点
  if (!healthy_nodes.empty()) {
    *selected_node = SelectRandomNode(healthy_nodes);
    return;
  }
  
  // 3. 如果只有潜在故障节点，仍然尝试
  if (!warning_nodes.empty()) {
    RAY_LOG(WARNING) << "Only potentially failing nodes available for object";
    *selected_node = SelectRandomNode(warning_nodes);
    return;
  }
}
```

---

## 7. 实战示例

### 7.1 模拟节点故障

```python
import ray
import time
import subprocess

ray.init(address="auto")

# 创建对象
@ray.remote
def create_object():
    return {"data": "important", "size": 1024}

obj_ref = create_object.remote()
obj = ray.get(obj_ref)
print(f"Object created: {obj}")

# 获取对象所在节点
def get_object_location(obj_ref):
    from ray._private.worker import global_worker
    object_id = obj_ref._id()
    locations = global_worker.core_worker.get_object_locations(
        [object_id], timeout_ms=1000)
    return locations

locations = get_object_location(obj_ref)
print(f"Object locations: {locations}")

# 模拟节点故障（需要多节点集群）
# 注意：这会真的杀死 raylet 进程！
def simulate_node_failure(node_id):
    # 找到 raylet 进程
    cmd = f"ps aux | grep 'raylet.*{node_id}' | grep -v grep | awk '{{print $2}}'"
    try:
        pid = subprocess.check_output(cmd, shell=True).decode().strip()
        if pid:
            print(f"Killing raylet process {pid} on node {node_id}")
            subprocess.run(["kill", "-9", pid])
    except Exception as e:
        print(f"Failed to kill node: {e}")

# 在实际场景中，你可以这样模拟故障：
# simulate_node_failure(node_id)

# 尝试再次获取对象
try:
    obj = ray.get(obj_ref, timeout=10)
    print(f"Object still available: {obj}")
except ray.exceptions.GetTimeoutError:
    print("Object unavailable after node failure")
```

### 7.2 测试传输失败重试

```python
import ray
import numpy as np

ray.init(address="auto")

# 创建大对象（增加传输失败概率）
@ray.remote
def create_large_object(size_mb):
    data = np.random.rand(size_mb * 1024 * 1024 // 8)
    return data

# 创建对象
obj_ref = create_large_object.remote(100)  # 100MB

# 在另一个节点访问（触发传输）
@ray.remote
def process_object(obj):
    print(f"Received object of size: {obj.nbytes / 1024 / 1024:.2f} MB")
    return obj.sum()

# 监控传输过程
start_time = time.time()

try:
    result = ray.get(process_object.remote(obj_ref), timeout=120)
    elapsed = time.time() - start_time
    print(f"Transfer completed in {elapsed:.2f}s, result: {result}")
    
except ray.exceptions.GetTimeoutError:
    print("Transfer failed: timeout")
except ray.exceptions.RayTaskError as e:
    print(f"Transfer failed: {e}")
```

### 7.3 测试对象丢失检测

```python
import ray
import time

ray.init(address="auto")

# 创建仅在一个节点的对象
@ray.remote
def create_object_no_replication():
    return {"value": 42}

obj_ref = create_object_no_replication.remote()

# 等待对象创建
ray.get(obj_ref)

# 获取对象位置
locations = get_object_location(obj_ref)
print(f"Object initially at: {locations}")

# 删除对象（模拟丢失）
# 注意：这是内部 API，仅用于测试
from ray._private.worker import global_worker
global_worker.core_worker.delete_objects([obj_ref._id()], local_only=True)

print("Object deleted locally")

# 尝试在另一个节点访问
@ray.remote
def try_access_lost_object(obj):
    return obj

try:
    result = ray.get(
        try_access_lost_object.remote(obj_ref),
        timeout=60
    )
    print(f"Object recovered: {result}")
    
except ray.exceptions.ObjectLostError:
    print("Object is lost and cannot be recovered")
    
except ray.exceptions.GetTimeoutError:
    print("Timeout waiting for object")
```

### 7.4 超时配置优化

```python
import ray

# 自定义超时配置
ray.init(
    address="auto",
    _system_config={
        # Pull 超时时间（毫秒）
        "object_manager_pull_timeout_ms": 120000,  # 2分钟
        
        # Push 超时时间（毫秒）
        "object_manager_push_timeout_ms": 120000,  # 2分钟
        
        # 最大重试次数
        "object_manager_max_pull_retries": 5,
        "object_manager_max_push_retries": 3,
        
        # 对象重建超时（秒）
        "object_reconstruction_timeout_s": 600,  # 10分钟
        
        # 最大重建尝试次数
        "max_direct_call_object_reconstruction_attempts": 5,
    }
)

# 创建和传输对象
@ray.remote
def long_running_task():
    import time
    time.sleep(60)  # 模拟长时间运行
    return "completed"

obj_ref = long_running_task.remote()

# 使用自定义超时获取对象
try:
    result = ray.get(obj_ref, timeout=180)  # 3分钟超时
    print(f"Result: {result}")
except ray.exceptions.GetTimeoutError:
    print("Task timed out")
```

### 7.5 实现自定义故障恢复

```python
import ray
import time
from typing import Optional

class RobustObjectManager:
    """带故障恢复的对象管理器"""
    
    def __init__(self, max_retries=3, retry_delay=5):
        self.max_retries = max_retries
        self.retry_delay = retry_delay
        self.object_cache = {}
    
    def get_with_retry(self, obj_ref, timeout=60) -> Optional[any]:
        """带重试的对象获取"""
        for attempt in range(self.max_retries):
            try:
                print(f"Attempt {attempt + 1} to get object...")
                result = ray.get(obj_ref, timeout=timeout)
                
                # 缓存结果
                self.object_cache[obj_ref] = result
                return result
                
            except ray.exceptions.GetTimeoutError:
                print(f"Attempt {attempt + 1} timed out")
                if attempt < self.max_retries - 1:
                    time.sleep(self.retry_delay)
                    
            except ray.exceptions.ObjectLostError:
                print(f"Object lost on attempt {attempt + 1}")
                
                # 尝试从缓存恢复
                if obj_ref in self.object_cache:
                    print("Recovering from cache")
                    return self.object_cache[obj_ref]
                
                if attempt < self.max_retries - 1:
                    time.sleep(self.retry_delay)
        
        print(f"Failed to get object after {self.max_retries} attempts")
        return None
    
    def batch_get_with_partial_failure(self, obj_refs, timeout=60):
        """批量获取，容忍部分失败"""
        results = {}
        failed = []
        
        for obj_ref in obj_refs:
            result = self.get_with_retry(obj_ref, timeout)
            if result is not None:
                results[obj_ref] = result
            else:
                failed.append(obj_ref)
        
        success_rate = len(results) / len(obj_refs) * 100
        print(f"Success rate: {success_rate:.1f}% "
              f"({len(results)}/{len(obj_refs)})")
        
        return results, failed

# 使用示例
ray.init(address="auto")

manager = RobustObjectManager(max_retries=5, retry_delay=3)

# 创建多个任务
@ray.remote
def unreliable_task(i):
    import random
    time.sleep(random.uniform(0.1, 2))
    
    # 10% 概率失败
    if random.random() < 0.1:
        raise Exception("Random failure")
    
    return f"Result {i}"

# 批量执行
obj_refs = [unreliable_task.remote(i) for i in range(20)]

# 使用容错管理器获取结果
results, failed = manager.batch_get_with_partial_failure(obj_refs, timeout=30)

print(f"\nSuccessful results: {len(results)}")
print(f"Failed objects: {len(failed)}")

# 对失败的对象进行重试
if failed:
    print("\nRetrying failed objects...")
    retry_results, still_failed = manager.batch_get_with_partial_failure(
        failed, timeout=60)
    
    results.update(retry_results)
    print(f"\nFinal success rate: "
          f"{len(results) / len(obj_refs) * 100:.1f}%")
```

### 7.6 监控故障指标

```python
import ray
import time

ray.init(address="auto")

def monitor_object_manager_health():
    """监控 Object Manager 健康状况"""
    
    # 获取集群状态
    cluster_resources = ray.cluster_resources()
    available_resources = ray.available_resources()
    
    print("=== Cluster Resources ===")
    print(f"Total object_store_memory: "
          f"{cluster_resources.get('object_store_memory', 0) / 1e9:.2f} GB")
    print(f"Available object_store_memory: "
          f"{available_resources.get('object_store_memory', 0) / 1e9:.2f} GB")
    
    # 计算使用率
    total = cluster_resources.get('object_store_memory', 1)
    available = available_resources.get('object_store_memory', 0)
    usage = (total - available) / total * 100
    
    print(f"Object Store Usage: {usage:.1f}%")
    
    # 健康状态评估
    if usage > 95:
        print("⚠️  WARNING: Object store is almost full!")
    elif usage > 80:
        print("⚡ CAUTION: Object store usage is high")
    else:
        print("✅ Object store is healthy")
    
    return usage

# 持续监控
print("Starting health monitoring...")
for i in range(10):
    print(f"\n--- Check {i + 1} ---")
    usage = monitor_object_manager_health()
    time.sleep(5)
```

---

## 总结

### 故障处理关键机制

| 机制 | 实现方式 | 优势 |
|------|---------|------|
| **快速故障检测** | GCS 心跳、RPC 超时 | 及时发现故障，减少影响时间 |
| **自动重试** | 指数退避、多节点轮询 | 应对瞬时故障，提高成功率 |
| **对象重建** | Lineage-based 重建 | 从源头恢复数据，保证正确性 |
| **副本冗余** | 主动/被动复制 | 提高可用性，降低丢失风险 |
| **优雅降级** | 分层存储、部分成功 | 保证服务连续性 |
| **状态清理** | HandleNodeRemoved | 防止资源泄漏，保持一致性 |

### 最佳实践

1. **合理设置超时**:
   ```python
   # 根据对象大小和网络状况调整
   ray.init(_system_config={
       "object_manager_pull_timeout_ms": 120000,  # 大对象用更长超时
   })
   ```

2. **启用对象复制**:
   ```python
   # 为重要对象创建多个副本
   ray.put(important_data, _owner=owner, _replication=3)
   ```

3. **监控故障指标**:
   - Object store 使用率
   - 传输失败率
   - 对象重建次数
   - 节点故障频率

4. **实现应用层容错**:
   - 使用 try-except 捕获异常
   - 实现重试逻辑
   - 容忍部分失败

5. **及时清理资源**:
   ```python
   # 不再需要的对象及时删除
   del obj_ref
   ray.internal.free([obj_ref])
   ```

---

**相关文档**：
- [ObjectManager_源码阅读指南.md](./ObjectManager_源码阅读指南.md)
- [ObjectManager_对象传输详解.md](./ObjectManager_对象传输详解.md)
- [GCS_故障检测详解.md](./GCS_故障检测详解.md)
- [Raylet_源码阅读指南.md](./Raylet_源码阅读指南.md)

