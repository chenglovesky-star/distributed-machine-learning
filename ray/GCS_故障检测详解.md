# GCS 故障检测详解

本文档详细介绍 Ray GCS（Global Control Service）的故障检测机制，包括心跳和健康检查实现、故障检测策略、故障通知流程以及指标记录。

---

## 目录

1. [故障检测概览](#1-故障检测概览)
2. [健康检查机制](#2-健康检查机制)
3. [故障检测策略](#3-故障检测策略)
4. [故障通知流程](#4-故障通知流程)
5. [故障原因和指标](#5-故障原因和指标)
6. [配置和调优](#6-配置和调优)
7. [实战示例](#7-实战示例)

---

## 1. 故障检测概览

### 1.1 设计目标

Ray GCS 的故障检测机制旨在：

- ✅ **及时性**：快速检测节点故障，避免任务挂起
- ✅ **准确性**：区分真实故障和网络抖动
- ✅ **可靠性**：确保故障通知不丢失
- ✅ **可扩展性**：支持大规模集群（数千节点）
- ✅ **可观测性**：记录详细的故障指标和日志

### 1.2 故障检测架构

```
┌────────────────────────────────────────────────────────────┐
│                     GCS Server                              │
│  ┌──────────────────────────────────────────────────────┐  │
│  │       GcsHealthCheckManager                          │  │
│  │  - 监控所有 Raylet 节点                              │  │
│  │  - 定期发送健康检查 RPC                              │  │
│  │  - 跟踪失败次数                                      │  │
│  │  - 判定节点死亡                                      │  │
│  └───────────────────┬──────────────────────────────────┘  │
│                      │ on_node_death_callback               │
│                      ▼                                      │
│  ┌──────────────────────────────────────────────────────┐  │
│  │       GcsNodeManager                                 │  │
│  │  - 处理节点失败                                      │  │
│  │  - 更新节点状态（DEAD）                              │  │
│  │  - 持久化到存储                                      │  │
│  │  - 发布节点死亡事件                                  │  │
│  └───────────────────┬──────────────────────────────────┘  │
│                      │ node_removed_listeners               │
│                      ▼                                      │
│  ┌──────────────────────────────────────────────────────┐  │
│  │       级联通知                                       │  │
│  │  - GcsActorManager (重启 Actor)                      │  │
│  │  - GcsPlacementGroupManager (重新调度)               │  │
│  │  - GcsResourceManager (回收资源)                     │  │
│  │  - GcsJobManager (标记 Job 失败)                     │  │
│  │  - RayletClientPool (断开连接)                       │  │
│  │  - GcsPublisher (发布事件)                           │  │
│  └──────────────────────────────────────────────────────┘  │
└────────────────────────────────────────────────────────────┘
                      │ gRPC Health Check
                      ▼
┌────────────────────────────────────────────────────────────┐
│                   Raylet Nodes                              │
│  ┌──────────────┐  ┌──────────────┐  ┌──────────────────┐ │
│  │   Raylet 1   │  │   Raylet 2   │  │   Raylet 3       │ │
│  │  (健康检查   │  │  (健康检查   │  │  (健康检查服务)  │ │
│  │   服务)      │  │   服务)      │  │                  │ │
│  └──────────────┘  └──────────────┘  └──────────────────┘ │
└────────────────────────────────────────────────────────────┘
```

### 1.3 核心组件

| 组件 | 职责 | 位置 |
|------|------|------|
| **GcsHealthCheckManager** | 健康检查管理器，监控所有节点 | `ray/src/ray/gcs/gcs_health_check_manager.h` |
| **HealthCheckContext** | 单个节点的健康检查上下文 | `ray/src/ray/gcs/gcs_health_check_manager.h` |
| **GcsNodeManager** | 节点管理器，处理节点失败 | `ray/src/ray/gcs/gcs_node_manager.h` |
| **grpc::health::v1::Health** | 标准 gRPC 健康检查服务 | Protocol Buffers |

---

## 2. 健康检查机制

### 2.1 拉取式（Pull-Based）健康检查

Ray GCS 采用 **拉取式健康检查**，即 GCS 主动向 Raylet 发送健康检查请求。

#### 2.1.1 为什么选择拉取式？

| 方式 | 优势 | 劣势 | Ray 的选择 |
|------|------|------|------------|
| **拉取式（Pull）** | GCS 完全控制检查频率；易于实现超时检测；便于调试 | GCS 负载略高 | ✅ 采用 |
| **推送式（Push/心跳）** | Raylet 负载分散；实时性更好 | 需要处理重复心跳；网络抖动时误判 | ❌ 未采用 |

#### 2.1.2 健康检查流程

```
GcsHealthCheckManager                    Raylet (Node 1)
   │                                          │
   ├──1. AddNode(node_1, channel)            │
   │      └─→ 创建 HealthCheckContext        │
   │                                          │
   ├──2. 等待 initial_delay_ms (10s)         │
   │                                          │
   ├──3. StartHealthCheck()                  │
   │      └─→ 发送 gRPC Health Check ────────>│
   │          (超时时间: timeout_ms=10s)      │
   │                                          │
   │                                     [处理请求]
   │                                          │
   │<─────────── 返回 SERVING ────────────────┤
   │                                          │
   ├──4. 收到响应                             │
   │      ├─→ 成功: health_check_remaining_ = threshold
   │      └─→ 失败: health_check_remaining_ -= 1
   │                                          │
   ├──5. 判断                                 │
   │      ├─→ remaining > 0: 等待 period_ms (10s) 后重复步骤3
   │      └─→ remaining == 0: FailNode()     │
   │                                          │
   ├──6. FailNode()                           │
   │      ├─→ on_node_death_callback_()       │
   │      └─→ 停止监控该节点                  │
   │                                          │
   ▼                                          ▼
```

### 2.2 GcsHealthCheckManager 实现

```cpp
// 位置: ray/src/ray/gcs/gcs_health_check_manager.h

class GcsHealthCheckManager : public std::enable_shared_from_this<GcsHealthCheckManager> {
 public:
  /// 创建健康检查管理器
  /// \param io_service IO 服务上下文（所有操作在此线程执行）
  /// \param on_node_death_callback 节点死亡回调
  /// \param initial_delay_ms 首次检查延迟（默认 10 秒）
  /// \param timeout_ms 每次检查超时时间（默认 10 秒）
  /// \param period_ms 检查间隔（默认 10 秒）
  /// \param failure_threshold 失败阈值（默认 5 次）
  static std::shared_ptr<GcsHealthCheckManager> Create(
      instrumented_io_context &io_service,
      std::function<void(const NodeID &)> on_node_death_callback,
      int64_t initial_delay_ms = RayConfig::instance().health_check_initial_delay_ms(),
      int64_t timeout_ms = RayConfig::instance().health_check_timeout_ms(),
      int64_t period_ms = RayConfig::instance().health_check_period_ms(),
      int64_t failure_threshold = RayConfig::instance().health_check_failure_threshold());

  /// 开始监控节点
  void AddNode(const NodeID &node_id, std::shared_ptr<grpc::Channel> channel);

  /// 停止监控节点
  void RemoveNode(const NodeID &node_id);

  /// 标记节点为健康（优化：避免不必要的检查）
  void MarkNodeHealthy(const NodeID &node_id);

  /// 获取所有被监控的节点
  std::vector<NodeID> GetAllNodes() const;

 private:
  /// 节点失败处理
  void FailNode(const NodeID &node_id);

  /// 单个节点的健康检查上下文
  class HealthCheckContext {
   public:
    HealthCheckContext(std::shared_ptr<GcsHealthCheckManager> manager,
                       std::shared_ptr<grpc::Channel> channel,
                       NodeID node_id);

    void StartHealthCheck();  // 发起健康检查
    void Stop();              // 停止检查

    void SetLatestHealthTimestamp(absl::Time ts);  // 更新健康时间戳

   private:
    std::weak_ptr<GcsHealthCheckManager> manager_;  // 父管理器
    NodeID node_id_;                                // 节点 ID
    absl::Time latest_known_healthy_timestamp_;     // 最后健康时间
    bool stopped_ = false;                          // 是否已停止
    std::unique_ptr<::grpc::health::v1::Health::Stub> stub_;  // gRPC 存根
    ::grpc::health::v1::HealthCheckRequest request_;          // 请求
    Timer timer_;                                   // 定时器
    int64_t health_check_remaining_;                // 剩余检查次数
  };

  instrumented_io_context &io_service_;                      // IO 服务
  std::function<void(const NodeID &)> on_node_death_callback_;  // 死亡回调
  absl::flat_hash_map<NodeID, HealthCheckContext *> health_check_contexts_;  // 上下文映射
  
  // 配置参数
  const int64_t initial_delay_ms_;    // 首次检查延迟
  const int64_t timeout_ms_;          // 检查超时
  const int64_t period_ms_;           // 检查间隔
  const int64_t failure_threshold_;   // 失败阈值
};
```

### 2.3 健康检查实现细节

#### 2.3.1 发起健康检查

```cpp
// 位置: ray/src/ray/gcs/gcs_health_check_manager.cc

void GcsHealthCheckManager::HealthCheckContext::StartHealthCheck() {
  using ::grpc::health::v1::HealthCheckResponse;

  auto manager = manager_.lock();
  if (manager == nullptr) {
    delete this;  // 管理器已销毁
    return;
  }

  // 如果已停止，清理自身
  if (stopped_) {
    delete this;
    return;
  }

  // ========== 优化：检查最近健康状态 ==========
  const auto now = absl::Now();
  absl::Time next_check_time =
      latest_known_healthy_timestamp_ + absl::Milliseconds(manager->period_ms_);
  
  if (now <= next_check_time) {
    // 最近有收到健康消息（如资源上报），跳过本次检查
    int64_t next_schedule_millisec = (next_check_time - now) / absl::Milliseconds(1);
    timer_.expires_from_now(boost::posix_time::milliseconds(next_schedule_millisec));
    timer_.async_wait([this](auto) { StartHealthCheck(); });
    return;
  }

  // ========== 准备 gRPC 请求 ==========
  auto context = std::make_shared<grpc::ClientContext>();
  auto response = std::make_shared<HealthCheckResponse>();

  // 设置超时
  const auto deadline = now + absl::Milliseconds(manager->timeout_ms_);
  context->set_deadline(absl::ToChronoTime(deadline));

  // ========== 异步发送健康检查 ==========
  auto *context_ptr = context.get();
  auto *response_ptr = response.get();

  stub_->async()->Check(
      context_ptr,
      &request_,
      response_ptr,
      [this, start = now, context = std::move(context), response = std::move(response)](
          ::grpc::Status status) {
        // ========== 回调在 gRPC 线程池中执行 ==========
        
        auto gcs_health_check_manager = manager_.lock();
        if (gcs_health_check_manager == nullptr) {
          delete this;
          return;
        }

        // 记录延迟指标
        STATS_health_check_rpc_latency_ms.Record(
            absl::ToInt64Milliseconds(absl::Now() - start));

        // ========== 转到 IO 线程处理结果 ==========
        gcs_health_check_manager->io_service_.post(
            [this, status, response = std::move(response)]() {
              HandleHealthCheckResult(status, *response);
            },
            "HealthCheck");
      });
}

void GcsHealthCheckManager::HealthCheckContext::HandleHealthCheckResult(
    const ::grpc::Status &status,
    const HealthCheckResponse &response) {
  
  if (stopped_) {
    delete this;
    return;
  }
  
  auto mgr = manager_.lock();
  if (mgr == nullptr) {
    delete this;
    return;
  }

  RAY_LOG(DEBUG) << "Health check status: "
                 << HealthCheckResponse_ServingStatus_Name(response.status());

  // ========== 判断健康状态 ==========
  if (status.ok() && response.status() == HealthCheckResponse::SERVING) {
    // 健康检查通过：重置失败计数
    health_check_remaining_ = mgr->failure_threshold_;
  } else {
    // 健康检查失败：递减失败计数
    --health_check_remaining_;
    RAY_LOG(WARNING)
        << "Health check failed for node " << node_id_
        << ", remaining checks " << health_check_remaining_
        << ", status code " << status.error_code()
        << ", response status " << response.status()
        << ", status message " << status.error_message();
  }

  // ========== 判断是否失败 ==========
  if (health_check_remaining_ == 0) {
    // 连续失败达到阈值，判定节点死亡
    mgr->FailNode(node_id_);
    delete this;
  } else {
    // 继续下一次检查
    timer_.expires_from_now(boost::posix_time::milliseconds(mgr->period_ms_));
    timer_.async_wait([this](auto) { StartHealthCheck(); });
  }
}
```

#### 2.3.2 节点失败处理

```cpp
// 位置: ray/src/ray/gcs/gcs_health_check_manager.cc

void GcsHealthCheckManager::FailNode(const NodeID &node_id) {
  RAY_LOG(WARNING).WithField(node_id) 
      << "Node is dead because the health check failed.";
  
  RAY_CHECK(thread_checker_.IsOnSameThread());
  
  auto iter = health_check_contexts_.find(node_id);
  if (iter != health_check_contexts_.end()) {
    // 1. 调用死亡回调（通知 GcsNodeManager）
    on_node_death_callback_(node_id);
    
    // 2. 清理健康检查上下文
    health_check_contexts_.erase(iter);
  }
}
```

#### 2.3.3 优化：标记节点健康

```cpp
// 位置: ray/src/ray/gcs/gcs_health_check_manager.cc

void GcsHealthCheckManager::MarkNodeHealthy(const NodeID &node_id) {
  io_service_.dispatch(
      [this, node_id]() {
        auto iter = health_check_contexts_.find(node_id);
        if (iter == health_check_contexts_.end()) {
          return;
        }

        auto *ctx = iter->second;
        // 更新最后健康时间戳
        ctx->SetLatestHealthTimestamp(absl::Now());
        
        // 下次 StartHealthCheck() 会检查这个时间戳
        // 如果足够新，会跳过 gRPC 调用
      },
      "GcsHealthCheckManager::MarkNodeHealthy");
}
```

**使用场景**：Raylet 定期向 GCS 上报资源使用情况，GCS 可以利用这些消息作为"隐式心跳"，减少健康检查 RPC 的数量。

---

## 3. 故障检测策略

### 3.1 失败阈值策略

Ray GCS 使用 **连续失败计数** 来判断节点是否死亡：

```
健康检查结果       剩余次数 (health_check_remaining_)
──────────────────────────────────────────────
初始状态           5 (failure_threshold)
第 1 次失败        4
第 2 次失败        3
第 3 次成功        5 (重置)
第 4 次失败        4
第 5 次失败        3
第 6 次失败        2
第 7 次失败        1
第 8 次失败        0 → 判定节点死亡
```

**设计原理**：

- ✅ **容忍网络抖动**：偶尔的失败不会导致误判
- ✅ **快速检测真实故障**：连续失败能快速识别
- ✅ **可配置**：通过 `failure_threshold` 调整容忍度

### 3.2 超时策略

#### 3.2.1 三层超时

| 超时类型 | 默认值 | 说明 |
|----------|--------|------|
| **timeout_ms** | 10 秒 | 单次健康检查超时 |
| **period_ms** | 10 秒 | 两次检查之间的间隔 |
| **total_detection_time** | ~50 秒 | 总检测时间 = period_ms × failure_threshold |

**计算示例**：

```
假设:
- timeout_ms = 10s
- period_ms = 10s
- failure_threshold = 5

最坏情况下的检测时间:
= period_ms × failure_threshold
= 10s × 5
= 50s

即节点真实死亡后，GCS 最多 50 秒后才检测到
```

#### 3.2.2 gRPC 健康检查协议

Ray 使用标准的 gRPC 健康检查协议：

```protobuf
// 位置: src/proto/grpc/health/v1/health.proto

service Health {
  rpc Check(HealthCheckRequest) returns (HealthCheckResponse);
}

message HealthCheckRequest {
  string service = 1;  // 服务名称（Ray 使用 node_id）
}

message HealthCheckResponse {
  enum ServingStatus {
    UNKNOWN = 0;
    SERVING = 1;           // 健康
    NOT_SERVING = 2;       // 不健康
    SERVICE_UNKNOWN = 3;   // 服务不存在
  }
  ServingStatus status = 1;
}
```

### 3.3 故障分类

```cpp
// 位置: ray/src/ray/protobuf/gcs.proto

message NodeDeathInfo {
  enum Reason {
    UNSPECIFIED = 0;                // 未指定
    EXPECTED_TERMINATION = 1;       // 正常终止（如用户停止）
    UNEXPECTED_TERMINATION = 2;     // 异常终止（如健康检查失败）
    AUTOSCALER_DRAIN_PREEMPTED = 3; // 被自动扩缩容抢占
    AUTOSCALER_DRAIN_IDLE = 4;      // 自动扩缩容因空闲而排空
  }
  
  Reason reason = 1;              // 死亡原因
  string reason_message = 2;      // 详细信息
  int64 timestamp = 3;            // 死亡时间戳
}
```

### 3.4 推断故障原因

```cpp
// 位置: ray/src/ray/gcs/gcs_node_manager.cc

rpc::NodeDeathInfo GcsNodeManager::InferDeathInfo(const NodeID &node_id) {
  rpc::NodeDeathInfo death_info;
  
  // 如果节点在排空列表中，原因是自动扩缩容
  if (draining_nodes_.contains(node_id)) {
    auto &draining_request = draining_nodes_[node_id];
    if (draining_request->reason() == 
        rpc::autoscaler::DrainNodeReason::DRAIN_NODE_REASON_PREEMPTION) {
      death_info.set_reason(rpc::NodeDeathInfo::AUTOSCALER_DRAIN_PREEMPTED);
    } else if (draining_request->reason() == 
               rpc::autoscaler::DrainNodeReason::DRAIN_NODE_REASON_IDLE_TERMINATION) {
      death_info.set_reason(rpc::NodeDeathInfo::AUTOSCALER_DRAIN_IDLE);
    }
  } else {
    // 否则是意外终止（健康检查失败）
    death_info.set_reason(rpc::NodeDeathInfo::UNEXPECTED_TERMINATION);
    death_info.set_reason_message(
        "The node has been marked dead because the detector "
        "has missed too many heartbeats from it.");
  }
  
  death_info.set_timestamp(current_sys_time_ms());
  return death_info;
}
```

---

## 4. 故障通知流程

### 4.1 节点失败处理流程

```
GcsHealthCheckManager
   │
   ├─→ 1. FailNode(node_id)
   │      └─→ on_node_death_callback_(node_id)
   │
   ▼
GcsNodeManager::OnNodeFailure()
   │
   ├─→ 2. 推断死亡原因
   │      └─→ InferDeathInfo(node_id)
   │
   ├─→ 3. 从存活节点移除
   │      └─→ RemoveNode(node_id, death_info)
   │          ├─→ 设置节点状态为 DEAD
   │          ├─→ 移动到 dead_nodes_
   │          ├─→ 记录指标 (ray_metric_node_failures_total_)
   │          └─→ 发布错误事件（如果是意外终止）
   │
   ├─→ 4. 持久化节点状态
   │      └─→ gcs_table_storage_->NodeTable().Put(node_id, node_info)
   │
   ├─→ 5. 发布节点死亡事件
   │      └─→ gcs_publisher_->PublishNodeInfo(node_id, node_info_delta)
   │
   └─→ 6. 触发级联通知
          └─→ 调用所有 node_removed_listeners_
```

### 4.2 GcsNodeManager 处理节点失败

```cpp
// 位置: ray/src/ray/gcs/gcs_node_manager.cc

void GcsNodeManager::OnNodeFailure(
    const NodeID &node_id, 
    const std::function<void()> &node_table_updated_callback) {
  
  auto maybe_node = GetAliveNode(node_id);
  if (!maybe_node.has_value()) {
    // 节点已经不在存活列表中
    if (node_table_updated_callback != nullptr) {
      node_table_updated_callback();
    }
    return;
  }

  // ========== 1. 推断死亡原因 ==========
  rpc::NodeDeathInfo death_info = InferDeathInfo(node_id);

  // ========== 2. 从存活节点移除 ==========
  auto node = RemoveNode(node_id, death_info);
  node->set_state(rpc::GcsNodeInfo::DEAD);
  node->set_end_time_ms(current_sys_time_ms());

  // ========== 3. 加入死亡节点缓存 ==========
  AddDeadNodeToCache(node);

  // ========== 4. 构建增量更新数据 ==========
  rpc::GcsNodeInfo node_info_delta;
  node_info_delta.set_node_id(node->node_id());
  node_info_delta.set_state(node->state());
  node_info_delta.set_end_time_ms(node->end_time_ms());
  node_info_delta.mutable_death_info()->CopyFrom(node->death_info());

  // ========== 5. 持久化 + 发布 ==========
  auto on_done = [this,
                  node_id,
                  node_table_updated_callback,
                  node_info_delta = std::move(node_info_delta),
                  node](const Status &status) mutable {
    // 写入导出事件
    WriteNodeExportEvent(*node, /*is_register_event=*/false);
    
    // 调用回调
    if (node_table_updated_callback != nullptr) {
      node_table_updated_callback();
    }
    
    // 发布节点死亡事件
    gcs_publisher_->PublishNodeInfo(node_id, std::move(node_info_delta));
  };

  // 持久化到存储
  gcs_table_storage_->NodeTable().Put(
      node_id, *node, {std::move(on_done), io_context_});
}
```

### 4.3 RemoveNode 实现

```cpp
// 位置: ray/src/ray/gcs/gcs_node_manager.cc

std::shared_ptr<rpc::GcsNodeInfo> GcsNodeManager::RemoveNode(
    const NodeID &node_id, 
    const rpc::NodeDeathInfo &node_death_info) {
  
  std::shared_ptr<rpc::GcsNodeInfo> removed_node;
  auto iter = alive_nodes_.find(node_id);
  
  if (iter == alive_nodes_.end()) {
    return nullptr;  // 节点不存在
  }

  removed_node = std::move(iter->second);

  // ========== 1. 设置死亡信息 ==========
  auto death_info = removed_node->mutable_death_info();
  death_info->CopyFrom(node_death_info);

  RAY_LOG(INFO).WithField(node_id).WithField("node_name", removed_node->node_name())
      << ", death reason = " << rpc::NodeDeathInfo_Reason_Name(death_info->reason())
      << ", death message = " << death_info->reason_message();

  // ========== 2. 记录指标 ==========
  ray_metric_node_failures_total_.Record(1);

  // ========== 3. 从存活列表移除 ==========
  alive_nodes_.erase(iter);

  // ========== 4. 从排空列表移除（如果存在）==========
  draining_nodes_.erase(node_id);

  // ========== 5. 发布错误事件（如果是意外终止）==========
  if (death_info->reason() == rpc::NodeDeathInfo::UNEXPECTED_TERMINATION) {
    std::ostringstream error_message;
    error_message << "The node with node id: " << node_id
                  << " and address: " << removed_node->node_manager_address()
                  << " and node name: " << removed_node->node_name()
                  << " has been marked dead because the detector"
                  << " has missed too many heartbeats from it. This can happen when:\n"
                  << "\t(1) raylet crashes unexpectedly (OOM, etc.)\n"
                  << "\t(2) raylet has lagging heartbeats due to slow network or busy workload.";
    
    // 发送到所有 Driver
    RAY_EVENT(ERROR, "RAY_NODE_REMOVED")
        .WithField("node_id", node_id.Hex())
        .WithField("ip", removed_node->node_manager_address())
        << error_message.str();
    
    // 发布错误信息
    auto error_data = CreateErrorTableData(
        "node_removed", 
        error_message.str(), 
        absl::FromUnixMillis(current_time_ms()));
    gcs_publisher_->PublishError(node_id.Hex(), std::move(error_data));
  }

  // ========== 6. 通知所有监听器 ==========
  for (auto &listener : node_removed_listeners_) {
    listener(removed_node);
  }

  return removed_node;
}
```

### 4.4 级联通知

```cpp
// 位置: ray/src/ray/gcs/gcs_server.cc

void GcsServer::InitNodeManagement(...) {
  // 注册节点移除监听器
  gcs_node_manager_->AddNodeRemovedListener(
      [this](const std::shared_ptr<rpc::GcsNodeInfo> &node) {
        auto node_id = NodeID::FromBinary(node->node_id());
        const auto node_ip_address = node->node_manager_address();
        
        // ========== 级联通知所有相关组件 ==========
        
        // 1. 资源管理器：回收节点资源
        gcs_resource_manager_->OnNodeDead(node_id);
        
        // 2. PlacementGroup 管理器：重新调度 PG
        gcs_placement_group_manager_->OnNodeDead(node_id);
        
        // 3. Actor 管理器：重启 Actor
        gcs_actor_manager_->OnNodeDead(node, node_ip_address);
        
        // 4. Job 管理器：标记 Job 失败（如果适用）
        gcs_job_manager_->OnNodeDead(node_id);
        
        // 5. 客户端连接池：断开连接
        raylet_client_pool_.Disconnect(node_id);
        worker_client_pool_.Disconnect(node_id);
        
        // 6. 健康检查管理器：停止监控
        gcs_healthcheck_manager_->RemoveNode(node_id);
        
        // 7. PubSub 处理器：移除订阅者
        pubsub_handler_->AsyncRemoveSubscriberFrom(node_id.Binary());
        
        // 8. Autoscaler 状态管理器：更新集群状态
        gcs_autoscaler_state_manager_->OnNodeDead(node_id);
      });
}
```

### 4.5 Actor 重启示例

```cpp
// 位置: ray/src/ray/gcs/gcs_actor_manager.cc

void GcsActorManager::OnNodeDead(
    const std::shared_ptr<rpc::GcsNodeInfo> &node,
    const std::string &node_ip_address) {
  
  NodeID node_id = NodeID::FromBinary(node->node_id());
  
  RAY_LOG(INFO) << "Node " << node_id << " is dead, processing actors...";

  // ========== 1. 找到该节点上的所有 Actor ==========
  std::vector<std::shared_ptr<GcsActor>> actors_on_dead_node;
  
  for (auto &[actor_id, actor] : registered_actors_) {
    if (actor->GetNodeID() == node_id) {
      actors_on_dead_node.push_back(actor);
    }
  }

  RAY_LOG(INFO) << "Found " << actors_on_dead_node.size() 
                << " actors on dead node " << node_id;

  // ========== 2. 处理每个 Actor ==========
  for (auto &actor : actors_on_dead_node) {
    const auto actor_id = actor->GetActorID();
    
    // 检查是否可以重启
    if (actor->GetMaxRestarts() == 0) {
      // 不可重启，标记为 DEAD
      RAY_LOG(INFO) << "Actor " << actor_id << " cannot be restarted";
      DestroyActor(actor_id, rpc::ActorDeathCause::WORKER_DIED);
    } else if (actor->GetRemainingRestarts() > 0) {
      // 可以重启
      RAY_LOG(INFO) << "Restarting actor " << actor_id 
                    << ", remaining restarts: " << actor->GetRemainingRestarts();
      
      // 更新状态为 RESTARTING
      actor->UpdateState(rpc::ActorTableData::RESTARTING);
      actor->IncrementRestarts();
      
      // 重新调度 Actor
      ScheduleActor(actor);
      
      // 发布 Actor 状态变更
      gcs_publisher_->PublishActor(actor_id, actor->GetActorTableData(), nullptr);
    } else {
      // 超过重启次数
      RAY_LOG(WARNING) << "Actor " << actor_id 
                       << " exceeded max restarts, marking as DEAD";
      DestroyActor(actor_id, rpc::ActorDeathCause::MAX_RESTARTS_EXCEEDED);
    }
  }
}
```

---

## 5. 故障原因和指标

### 5.1 故障原因记录

#### 5.1.1 NodeDeathInfo 详解

```protobuf
// 位置: ray/src/ray/protobuf/gcs.proto

message NodeDeathInfo {
  enum Reason {
    UNSPECIFIED = 0;
    
    // 正常终止
    EXPECTED_TERMINATION = 1;
    
    // 异常终止（健康检查失败、OOM、崩溃等）
    UNEXPECTED_TERMINATION = 2;
    
    // 自动扩缩容：节点被抢占
    AUTOSCALER_DRAIN_PREEMPTED = 3;
    
    // 自动扩缩容：节点空闲被回收
    AUTOSCALER_DRAIN_IDLE = 4;
  }
  
  Reason reason = 1;              // 死亡原因枚举
  string reason_message = 2;      // 详细描述
  int64 timestamp = 3;            // 死亡时间戳（毫秒）
}
```

#### 5.1.2 常见故障原因

| 原因 | 说明 | 触发条件 | 处理方式 |
|------|------|----------|----------|
| **UNEXPECTED_TERMINATION** | 意外终止 | 健康检查连续失败 | 重启 Actor，发布错误事件 |
| **EXPECTED_TERMINATION** | 正常终止 | 用户主动停止节点 | 优雅下线，不发布错误 |
| **AUTOSCALER_DRAIN_PREEMPTED** | 抢占式排空 | Spot 实例被抢占 | 重新调度任务 |
| **AUTOSCALER_DRAIN_IDLE** | 空闲排空 | 节点空闲超时 | 回收资源 |

### 5.2 故障指标记录

#### 5.2.1 健康检查延迟

```cpp
// 位置: ray/src/ray/gcs/gcs_health_check_manager.cc

DEFINE_stats(health_check_rpc_latency_ms,
             "Latency of rpc request for health check.",
             (),
             ({1, 10, 100, 1000, 10000}),  // 分桶：1ms, 10ms, 100ms, 1s, 10s
             ray::stats::HISTOGRAM);

// 使用
STATS_health_check_rpc_latency_ms.Record(
    absl::ToInt64Milliseconds(absl::Now() - start_time));
```

#### 5.2.2 节点失败计数

```cpp
// 位置: ray/src/ray/gcs/gcs_node_manager.h

class GcsNodeManager {
 private:
  /// Prometheus 指标：节点失败总数
  ray::stats::Counter ray_metric_node_failures_total_ = 
      ray::stats::Counter(
          "ray_gcs_node_failures_total",
          "Total number of node failures detected by GCS.");
};

// 使用
ray_metric_node_failures_total_.Record(1);
```

#### 5.2.3 节点状态指标

| 指标名称 | 类型 | 说明 |
|----------|------|------|
| `ray_gcs_node_failures_total` | Counter | 节点失败总数 |
| `ray_gcs_health_check_rpc_latency_ms` | Histogram | 健康检查 RPC 延迟分布 |
| `ray_gcs_alive_nodes` | Gauge | 当前存活节点数 |
| `ray_gcs_dead_nodes` | Gauge | 当前死亡节点数 |
| `ray_gcs_draining_nodes` | Gauge | 当前排空节点数 |

### 5.3 日志记录

#### 5.3.1 健康检查失败日志

```cpp
// 示例日志
RAY_LOG(WARNING)
    << "Health check failed for node " << node_id
    << ", remaining checks " << health_check_remaining_
    << ", status code " << status.error_code()
    << ", response status " << response.status()
    << ", status message " << status.error_message();

// 输出示例:
// [WARNING] Health check failed for node 1234567890abcdef, 
//           remaining checks 2, status code 4, response status NOT_SERVING, 
//           status message Connection refused
```

#### 5.3.2 节点死亡日志

```cpp
// 示例日志
RAY_LOG(WARNING).WithField(node_id) 
    << "Node is dead because the health check failed.";

RAY_LOG(INFO).WithField(node_id).WithField("node_name", node_name)
    << ", death reason = " << rpc::NodeDeathInfo_Reason_Name(death_reason)
    << ", death message = " << death_message;

// 输出示例:
// [WARNING] [node_id=1234567890abcdef] Node is dead because the health check failed.
// [INFO] [node_id=1234567890abcdef] [node_name=worker-1] 
//        death reason = UNEXPECTED_TERMINATION, 
//        death message = The node has been marked dead because...
```

#### 5.3.3 Ray Event 系统

```cpp
// 位置: ray/src/ray/gcs/gcs_node_manager.cc

RAY_EVENT(ERROR, "RAY_NODE_REMOVED")
    .WithField("node_id", node_id.Hex())
    .WithField("ip", node_ip_address)
    << "The node with node id: " << node_id
    << " has been marked dead because the detector has missed too many heartbeats.";
```

这些事件会被记录到 Ray 的事件系统，可以通过 Dashboard 和 CLI 查看。

---

## 6. 配置和调优

### 6.1 配置参数

```python
# 位置: python/ray/_private/ray_constants.py

# ========== 健康检查配置 ==========

# 首次健康检查延迟（毫秒）
# 节点注册后等待多久才开始第一次检查
health_check_initial_delay_ms = 10000  # 10 秒

# 健康检查超时（毫秒）
# 单次健康检查 RPC 的超时时间
health_check_timeout_ms = 10000  # 10 秒

# 健康检查间隔（毫秒）
# 两次健康检查之间的间隔
health_check_period_ms = 10000  # 10 秒

# 失败阈值
# 连续失败多少次后判定节点死亡
health_check_failure_threshold = 5  # 5 次

# ========== 计算总检测时间 ==========
# 最坏情况: period_ms × failure_threshold = 10s × 5 = 50s
```

### 6.2 调优建议

#### 6.2.1 根据集群规模调优

| 集群规模 | 建议配置 | 原因 |
|----------|----------|------|
| **小型（< 100 节点）** | `period_ms=5000`, `threshold=3` | 快速检测，总时间 15s |
| **中型（100-500 节点）** | `period_ms=10000`, `threshold=5` | 平衡检测速度和 GCS 负载，总时间 50s |
| **大型（> 500 节点）** | `period_ms=15000`, `threshold=7` | 减少 GCS 负载，总时间 105s |

#### 6.2.2 根据网络质量调优

| 网络质量 | 建议配置 | 原因 |
|----------|----------|------|
| **稳定（数据中心）** | `threshold=3`, `timeout_ms=5000` | 快速检测真实故障 |
| **不稳定（跨区域）** | `threshold=10`, `timeout_ms=30000` | 容忍网络抖动 |
| **极不稳定（跨大洋）** | `threshold=15`, `timeout_ms=60000` | 避免误判 |

#### 6.2.3 根据工作负载调优

| 工作负载 | 建议配置 | 原因 |
|----------|----------|------|
| **低延迟要求** | `period_ms=5000`, `threshold=2` | 快速故障转移 |
| **长任务（数小时）** | `period_ms=30000`, `threshold=5` | 减少检查开销 |
| **高可用要求** | `threshold=2`, `enable_backup=true` | 快速检测+备份节点 |

### 6.3 生产环境最佳实践

```python
# ========== 生产环境推荐配置 ==========

ray.init(
    _system_config={
        # 健康检查配置
        "health_check_initial_delay_ms": 10000,
        "health_check_timeout_ms": 10000,
        "health_check_period_ms": 10000,
        "health_check_failure_threshold": 5,
        
        # 节点死亡后的清理配置
        "num_heartbeats_timeout": 10,  # Raylet 心跳超时
        "raylet_death_check_interval_milliseconds": 1000,
        
        # 重试配置
        "gcs_rpc_server_reconnect_timeout_s": 60,
        "gcs_server_request_timeout_seconds": 30,
    }
)
```

### 6.4 监控和告警

#### 6.4.1 Prometheus 查询

```promql
# 节点失败率（每分钟）
rate(ray_gcs_node_failures_total[1m])

# 健康检查延迟 P99
histogram_quantile(0.99, 
  rate(ray_gcs_health_check_rpc_latency_ms_bucket[5m]))

# 存活节点数
ray_gcs_alive_nodes

# 健康检查失败率
rate(ray_gcs_health_check_failures_total[5m]) / 
rate(ray_gcs_health_check_total[5m])
```

#### 6.4.2 告警规则

```yaml
# Prometheus 告警规则

groups:
- name: ray_gcs_health_check
  rules:
  # 节点失败率过高
  - alert: HighNodeFailureRate
    expr: rate(ray_gcs_node_failures_total[5m]) > 0.1
    for: 5m
    annotations:
      summary: "Ray 集群节点失败率过高"
      description: "过去 5 分钟节点失败率超过 0.1/s"
  
  # 健康检查延迟过高
  - alert: HighHealthCheckLatency
    expr: histogram_quantile(0.99, 
            rate(ray_gcs_health_check_rpc_latency_ms_bucket[5m])) > 5000
    for: 10m
    annotations:
      summary: "健康检查延迟过高"
      description: "P99 延迟超过 5 秒"
  
  # 存活节点数突降
  - alert: NodesDroppedSuddenly
    expr: |
      (
        ray_gcs_alive_nodes 
        - 
        ray_gcs_alive_nodes offset 5m
      ) < -5
    annotations:
      summary: "大量节点突然下线"
      description: "5 分钟内掉线超过 5 个节点"
```

---

## 7. 实战示例

### 7.1 完整的健康检查流程

```cpp
// ========== GCS Server 启动时 ==========

void GcsServer::InitGcsHealthCheckManager(const GcsInitData &gcs_init_data) {
  // 定义节点死亡回调
  auto node_death_callback = [this](const NodeID &node_id) {
    this->io_context_provider_.GetDefaultIOContext().post(
        [this, node_id] { 
          return gcs_node_manager_->OnNodeFailure(node_id, nullptr); 
        },
        "GcsServer.NodeDeathCallback");
  };

  // 创建健康检查管理器
  gcs_healthcheck_manager_ = GcsHealthCheckManager::Create(
      io_context_provider_.GetDefaultIOContext(), 
      node_death_callback);
  
  // 为所有现有的存活节点启动健康检查
  for (const auto &[node_id, node_info] : gcs_init_data.Nodes()) {
    if (node_info.state() == rpc::GcsNodeInfo::ALIVE) {
      // 获取到节点的 gRPC Channel
      auto remote_address = rpc::RayletClientPool::GenerateRayletAddress(
          node_id,
          node_info.node_manager_address(),
          node_info.node_manager_port());
      
      auto raylet_client =
          raylet_client_pool_.GetOrConnectByAddress(std::move(remote_address));
      
      // 开始监控节点
      gcs_healthcheck_manager_->AddNode(node_id, raylet_client->GetChannel());
      
      RAY_LOG(INFO) << "Started health check for node " << node_id;
    }
  }
}


// ========== 新节点注册时 ==========

void GcsNodeManager::HandleRegisterNode(const rpc::RegisterNodeRequest &request,
                                       rpc::RegisterNodeReply *reply,
                                       rpc::SendReplyCallback send_reply_callback) {
  auto node_info = std::make_shared<rpc::GcsNodeInfo>(request.node_info());
  NodeID node_id = NodeID::FromBinary(node_info->node_id());
  
  // 添加到存活节点
  AddNode(node_info);
  
  // 启动健康检查
  auto raylet_client = raylet_client_pool_.GetOrConnectByAddress(...);
  gcs_healthcheck_manager_->AddNode(node_id, raylet_client->GetChannel());
  
  // 返回成功
  GCS_RPC_SEND_REPLY(send_reply_callback, reply, Status::OK());
}
```

### 7.2 模拟节点故障

```python
# ========== 模拟脚本 ==========

import ray
import time

# 启动 Ray
ray.init()

# 获取所有节点
nodes = ray.nodes()
print(f"集群有 {len(nodes)} 个节点")

# 找到一个 Worker 节点
worker_node = None
for node in nodes:
    if not node['Alive']:
        continue
    if 'node:' in node['Resources'] and node['Resources']['node:'] > 0:
        worker_node = node
        break

if worker_node:
    node_id = worker_node['NodeID']
    print(f"将杀死节点: {node_id}")
    
    # 杀死 Raylet 进程
    import subprocess
    subprocess.run(['ray', 'stop', '--force'])
    
    # 等待 GCS 检测到故障
    print("等待 GCS 检测故障...")
    time.sleep(60)  # 等待 ~50 秒（5 次失败 × 10 秒间隔）
    
    # 检查节点状态
    nodes = ray.nodes()
    for node in nodes:
        if node['NodeID'] == node_id:
            print(f"节点状态: Alive={node['Alive']}")
            break
```

### 7.3 自定义健康检查策略

```python
# ========== 自定义配置示例 ==========

import ray

# 场景 1: 快速检测（适合短任务）
ray.init(
    _system_config={
        "health_check_initial_delay_ms": 5000,   # 5 秒后开始
        "health_check_period_ms": 5000,          # 5 秒间隔
        "health_check_timeout_ms": 3000,         # 3 秒超时
        "health_check_failure_threshold": 2,     # 2 次失败判死亡
    }
)
# 总检测时间: 5s × 2 = 10s

# 场景 2: 容忍网络抖动（适合跨区域集群）
ray.init(
    _system_config={
        "health_check_initial_delay_ms": 30000,  # 30 秒后开始
        "health_check_period_ms": 15000,         # 15 秒间隔
        "health_check_timeout_ms": 30000,        # 30 秒超时
        "health_check_failure_threshold": 10,    # 10 次失败判死亡
    }
)
# 总检测时间: 15s × 10 = 150s

# 场景 3: 生产环境推荐配置
ray.init(
    _system_config={
        "health_check_initial_delay_ms": 10000,
        "health_check_period_ms": 10000,
        "health_check_timeout_ms": 10000,
        "health_check_failure_threshold": 5,
    }
)
# 总检测时间: 10s × 5 = 50s
```

### 7.4 监控和调试

```python
# ========== 监控脚本 ==========

import ray
import time

ray.init(address='auto')

while True:
    # 获取集群状态
    nodes = ray.nodes()
    alive_count = sum(1 for n in nodes if n['Alive'])
    dead_count = sum(1 for n in nodes if not n['Alive'])
    
    print(f"[{time.strftime('%Y-%m-%d %H:%M:%S')}] "
          f"存活节点: {alive_count}, 死亡节点: {dead_count}")
    
    # 检查是否有节点最近死亡
    for node in nodes:
        if not node['Alive']:
            print(f"  - 死亡节点: {node['NodeID']}, "
                  f"地址: {node.get('NodeManagerAddress', 'N/A')}")
    
    time.sleep(10)
```

---

## 总结

### 故障检测四大核心

1. **健康检查机制**：拉取式 gRPC 健康检查，定期主动探测节点状态
2. **故障检测策略**：连续失败计数 + 超时检测，容忍网络抖动
3. **故障通知流程**：节点失败 → 持久化 → 发布事件 → 级联通知
4. **指标和日志**：完整的 Prometheus 指标 + 结构化日志 + Ray Event

### 关键设计亮点

- **准确性**：通过失败阈值避免网络抖动导致的误判
- **及时性**：可配置的检查频率，快速检测真实故障
- **可靠性**：级联通知机制确保所有组件感知节点失败
- **可观测性**：详细的指标和日志，便于调试和监控
- **可扩展性**：支持大规模集群，健康检查负载可控
- **优化**：利用资源上报作为隐式心跳，减少 RPC 开销

### 扩展阅读

- [GCS 事件系统详解](./GCS_事件系统详解.md)
- [GCS 通信协议详解](./GCS_通信协议详解.md)
- [GCS 数据持久化详解](./GCS_数据持久化详解.md)
- [GCS 元数据管理详解](./GCS_元数据管理详解.md)
- [GCS 源码阅读指南](./GCS_源码阅读指南.md)
- [gRPC Health Checking Protocol](https://github.com/grpc/grpc/blob/master/doc/health-checking.md)

---

**文档版本**: 1.0  
**最后更新**: 2024-10  
**维护者**: Ray 社区

