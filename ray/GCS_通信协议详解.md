# GCS 通信协议详解

本文档详细介绍 Ray GCS（Global Control Service）的通信协议设计与实现，涵盖 RPC 框架选择、接口定义、异步通信机制以及重试和超时策略。

---

## 目录

1. [RPC 框架选择](#1-rpc-框架选择)
2. [API 接口和消息格式](#2-api-接口和消息格式)
3. [异步非阻塞通信](#3-异步非阻塞通信)
4. [重试和超时策略](#4-重试和超时策略)
5. [完整通信流程](#5-完整通信流程)
6. [配置参数](#6-配置参数)
7. [实战示例](#7-实战示例)

---

## 1. RPC 框架选择

### 1.1 为什么选择 gRPC？

Ray GCS 选择了 **gRPC** 作为其核心 RPC 框架，主要原因包括：

#### 优势分析

| 特性 | gRPC | Thrift | REST |
|------|------|--------|------|
| **性能** | 高（HTTP/2 + Protobuf） | 高 | 中（HTTP/1.1） |
| **流式传输** | 支持双向流 | 部分支持 | 不支持 |
| **跨语言支持** | 优秀（自动生成代码） | 良好 | 需手动实现 |
| **生态系统** | 丰富（Google 支持） | 成熟但较老 | 通用但低效 |
| **类型安全** | 强类型（Protobuf） | 强类型 | 弱类型（JSON） |
| **连接管理** | 长连接 + 多路复用 | 连接池 | 短连接 |

#### Ray 的具体需求匹配

```cpp
// 位置: ray/src/ray/rpc/grpc_client.h

// 1. 高性能要求
// GCS 需要处理大量并发请求（Actor 创建、节点注册、资源更新等）
// gRPC 的 HTTP/2 多路复用能力可在单连接上处理多个请求

// 2. 双向通信需求
// GCS 需要支持订阅-发布模式（如节点状态变更通知）
// gRPC 的流式 RPC 非常适合

// 3. 跨语言互操作
// Ray 支持 Python、Java、C++ 等多种语言
// gRPC 可自动生成各语言的客户端/服务端代码
```

### 1.2 gRPC 在 Ray 中的应用架构

```
┌─────────────────────────────────────────────────────────────┐
│                      GCS Server (C++)                        │
│  ┌─────────────────────────────────────────────────────┐    │
│  │         gRPC Server Implementation                   │    │
│  │  ┌──────────┐  ┌──────────┐  ┌──────────────────┐  │    │
│  │  │ Job Info │  │Actor Info│  │ Node Info Service│  │    │
│  │  │ Service  │  │ Service  │  │                  │  │    │
│  │  └──────────┘  └──────────┘  └──────────────────┘  │    │
│  └─────────────────────────────────────────────────────┘    │
│                          ↕ gRPC (HTTP/2)                     │
└─────────────────────────────────────────────────────────────┘
                           ↕
┌─────────────────────────────────────────────────────────────┐
│                    GCS Clients (多语言)                       │
│  ┌─────────────┐  ┌─────────────┐  ┌─────────────────────┐ │
│  │  Raylet     │  │ Core Worker │  │  Python Driver      │ │
│  │  (C++)      │  │  (C++)      │  │  (gRPC Python Stub) │ │
│  └─────────────┘  └─────────────┘  └─────────────────────┘ │
└─────────────────────────────────────────────────────────────┘
```

### 1.3 核心实现文件

```bash
# Protocol Buffers 定义
ray/src/ray/protobuf/
├── gcs_service.proto      # GCS 所有服务的 RPC 接口定义
├── gcs.proto              # GCS 数据结构定义（表、状态等）
└── common.proto           # 通用数据类型定义

# gRPC 客户端实现
ray/src/ray/rpc/
├── grpc_client.h          # 通用 gRPC 客户端模板
├── retryable_grpc_client.h # 带重试机制的 gRPC 客户端
└── client_call.h          # 单次 RPC 调用封装

# GCS 专用客户端
ray/src/ray/gcs_client/
├── rpc_client.h           # GCS RPC 客户端（封装所有 GCS 服务）
└── gcs_client.cc          # GCS 客户端主入口
```

---

## 2. API 接口和消息格式

### 2.1 服务分类

GCS 将功能划分为多个独立的 gRPC 服务，每个服务负责特定类型的元数据管理：

```protobuf
// 位置: ray/src/ray/protobuf/gcs_service.proto

// ========== 核心服务 ==========

// 1. 作业管理服务
service JobInfoGcsService {
  rpc AddJob(AddJobRequest) returns (AddJobReply);
  rpc MarkJobFinished(MarkJobFinishedRequest) returns (MarkJobFinishedReply);
  rpc GetAllJobInfo(GetAllJobInfoRequest) returns (GetAllJobInfoReply);
  rpc ReportJobError(ReportJobErrorRequest) returns (ReportJobErrorReply);
  rpc GetNextJobID(GetNextJobIDRequest) returns (GetNextJobIDReply);
}

// 2. Actor 管理服务
service ActorInfoGcsService {
  rpc RegisterActor(RegisterActorRequest) returns (RegisterActorReply);
  rpc CreateActor(CreateActorRequest) returns (CreateActorReply);
  rpc GetActorInfo(GetActorInfoRequest) returns (GetActorInfoReply);
  rpc GetNamedActorInfo(GetNamedActorInfoRequest) returns (GetNamedActorInfoReply);
  rpc ListNamedActors(ListNamedActorsRequest) returns (ListNamedActorsReply);
  rpc GetAllActorInfo(GetAllActorInfoRequest) returns (GetAllActorInfoReply);
  rpc KillActorViaGcs(KillActorViaGcsRequest) returns (KillActorViaGcsReply);
}

// 3. 节点管理服务
service NodeInfoGcsService {
  rpc GetClusterId(GetClusterIdRequest) returns (GetClusterIdReply);
  rpc RegisterNode(RegisterNodeRequest) returns (RegisterNodeReply);
  rpc UnregisterNode(UnregisterNodeRequest) returns (UnregisterNodeReply);
  rpc DrainNode(DrainNodeRequest) returns (DrainNodeReply);
  rpc GetAllNodeInfo(GetAllNodeInfoRequest) returns (GetAllNodeInfoReply);
  rpc CheckAlive(CheckAliveRequest) returns (CheckAliveReply);
}

// 4. Worker 管理服务
service WorkerInfoGcsService {
  rpc ReportWorkerFailure(ReportWorkerFailureRequest) returns (ReportWorkerFailureReply);
  rpc GetWorkerInfo(GetWorkerInfoRequest) returns (GetWorkerInfoReply);
  rpc GetAllWorkerInfo(GetAllWorkerInfoRequest) returns (GetAllWorkerInfoReply);
  rpc AddWorkerInfo(AddWorkerInfoRequest) returns (AddWorkerInfoReply);
  rpc UpdateWorkerDebuggerPort(UpdateWorkerDebuggerPortRequest) returns (UpdateWorkerDebuggerPortReply);
}

// 5. PlacementGroup 管理服务
service PlacementGroupInfoGcsService {
  rpc CreatePlacementGroup(CreatePlacementGroupRequest) returns (CreatePlacementGroupReply);
  rpc RemovePlacementGroup(RemovePlacementGroupRequest) returns (RemovePlacementGroupReply);
  rpc GetPlacementGroup(GetPlacementGroupRequest) returns (GetPlacementGroupReply);
  rpc GetAllPlacementGroup(GetAllPlacementGroupRequest) returns (GetAllPlacementGroupReply);
}

// 6. 资源管理服务
service NodeResourceInfoGcsService {
  rpc GetAllAvailableResources(GetAllAvailableResourcesRequest) returns (GetAllAvailableResourcesReply);
  rpc GetAllTotalResources(GetAllTotalResourcesRequest) returns (GetAllTotalResourcesReply);
  rpc GetAllResourceUsage(GetAllResourceUsageRequest) returns (GetAllResourceUsageReply);
  rpc GetDrainingNodes(GetDrainingNodesRequest) returns (GetDrainingNodesReply);
}

// ========== 辅助服务 ==========

// 7. 键值存储服务
service InternalKVGcsService {
  rpc InternalKVGet(InternalKVGetRequest) returns (InternalKVGetReply);
  rpc InternalKVMultiGet(InternalKVMultiGetRequest) returns (InternalKVMultiGetReply);
  rpc InternalKVPut(InternalKVPutRequest) returns (InternalKVPutReply);
  rpc InternalKVDel(InternalKVDelRequest) returns (InternalKVDelReply);
  rpc InternalKVKeys(InternalKVKeysRequest) returns (InternalKVKeysReply);
  rpc InternalKVExists(InternalKVExistsRequest) returns (InternalKVExistsReply);
}

// 8. 发布订阅服务
service InternalPubSubGcsService {
  rpc GcsPublish(GcsPublishRequest) returns (GcsPublishReply);
  rpc GcsSubscriberPoll(GcsSubscriberPollRequest) returns (GcsSubscriberPollReply);  // 长轮询
  rpc GcsSubscriberCommandBatch(GcsSubscriberCommandBatchRequest) returns (GcsSubscriberCommandBatchReply);
}

// 9. 任务事件服务
service TaskInfoGcsService {
  rpc AddTaskEventData(AddTaskEventDataRequest) returns (AddTaskEventDataReply);
  rpc GetTaskEvents(GetTaskEventsRequest) returns (GetTaskEventsReply);
}

// 10. 运行环境服务
service RuntimeEnvGcsService {
  rpc PinRuntimeEnvUri(PinRuntimeEnvUriRequest) returns (PinRuntimeEnvUriReply);
}
```

### 2.2 消息格式设计原则

#### 2.2.1 请求-响应对称设计

每个 RPC 方法都遵循统一的命名和结构约定：

```protobuf
// 请求消息格式: <MethodName>Request
message RegisterNodeRequest {
  GcsNodeInfo node_info = 1;  // 核心业务数据
}

// 响应消息格式: <MethodName>Reply
message RegisterNodeReply {
  GcsStatus status = 1;       // 通用状态码（必有字段）
  // 可选：返回的业务数据
}
```

#### 2.2.2 统一状态码设计

所有 Reply 消息都包含 `GcsStatus`，用于标识操作结果：

```protobuf
message GcsStatus {
  int32 code = 1;      // 状态码（0 = 成功，非 0 = 各种错误）
  string message = 2;  // 错误详情（用于调试）
}

// 使用示例
enum StatusCode {
  OK = 0;
  UNKNOWN = 1;
  INVALID_ARGUMENT = 2;
  DEADLINE_EXCEEDED = 3;
  NOT_FOUND = 4;
  ALREADY_EXISTS = 5;
  PERMISSION_DENIED = 6;
  RESOURCE_EXHAUSTED = 7;
  FAILED_PRECONDITION = 8;
  ABORTED = 9;
  OUT_OF_RANGE = 10;
  UNIMPLEMENTED = 11;
  INTERNAL = 12;
  UNAVAILABLE = 13;
  DATA_LOSS = 14;
}
```

#### 2.2.3 核心数据结构示例

```protobuf
// Actor 元数据
message ActorTableData {
  enum ActorState {
    DEPENDENCIES_UNREADY = 0;  // 依赖未准备好
    PENDING_CREATION = 1;      // 创建中
    ALIVE = 2;                 // 存活
    RESTARTING = 3;            // 重启中
    DEAD = 4;                  // 已死亡
  }
  
  bytes actor_id = 1;              // Actor ID
  bytes parent_id = 2;             // 父 Actor ID
  bytes job_id = 4;                // 所属 Job ID
  ActorState state = 6;            // 当前状态
  uint64 max_restarts = 7;         // 最大重启次数
  uint64 num_restarts = 8;         // 已重启次数
  Address address = 9;             // 运行地址（节点 + Worker）
  bytes owner_address = 10;        // 所有者地址
  TaskSpec creation_task_spec = 11; // 创建任务规格
  // ... 更多字段
}

// 节点元数据
message GcsNodeInfo {
  enum GcsNodeState {
    ALIVE = 0;
    DEAD = 1;
  }
  
  bytes node_id = 1;                        // 节点 ID
  string node_manager_address = 2;          // 节点管理器地址
  int32 node_manager_port = 3;              // 节点管理器端口
  string node_manager_hostname = 4;         // 节点主机名
  int64 node_manager_start_time_ms = 11;    // 启动时间
  GcsNodeState state = 5;                   // 节点状态
  map<string, double> resources_total = 6;  // 总资源
  // ... 更多字段
}
```

### 2.3 Protobuf 编译流程

```bash
# 1. 定义 .proto 文件
ray/src/ray/protobuf/gcs_service.proto

# 2. Bazel 自动编译生成代码
bazel build //ray/src/ray/protobuf:gcs_proto

# 3. 生成的文件（C++ 示例）
bazel-bin/ray/src/ray/protobuf/
├── gcs_service.pb.h           # 消息类定义
├── gcs_service.pb.cc          # 消息类实现
├── gcs_service.grpc.pb.h      # gRPC 服务接口
└── gcs_service.grpc.pb.cc     # gRPC 服务实现

# 4. 在代码中使用
#include "ray/protobuf/gcs_service.pb.h"
#include "ray/protobuf/gcs_service.grpc.pb.h"
```

---

## 3. 异步非阻塞通信

### 3.1 异步通信架构

Ray GCS 采用 **完全异步非阻塞** 的通信模型，避免了同步调用对系统性能的影响。

#### 3.1.1 核心组件

```
┌────────────────────────────────────────────────────────────┐
│                  Async RPC Communication                    │
└────────────────────────────────────────────────────────────┘
                           │
        ┌──────────────────┼──────────────────┐
        │                  │                  │
        ▼                  ▼                  ▼
┌──────────────┐  ┌──────────────┐  ┌──────────────────┐
│   IO Context │  │  Client Call │  │  Callback Queue  │
│ (Boost.Asio) │  │   Manager    │  │                  │
└──────────────┘  └──────────────┘  └──────────────────┘
        │                  │                  │
        └──────────────────┴──────────────────┘
                           │
                    Event Loop (单线程)
```

#### 3.1.2 ClientCallManager 实现

```cpp
// 位置: ray/src/ray/rpc/client_call.h

class ClientCallManager {
 public:
  explicit ClientCallManager(instrumented_io_context &io_service,
                             bool record_stats = true,
                             ClusterID cluster_id = ClusterID::Nil())
      : main_service_(io_service),
        record_stats_(record_stats),
        cluster_id_(cluster_id) {}

  // 创建异步 RPC 调用
  template <typename GrpcService, typename Request, typename Reply>
  std::shared_ptr<ClientCall<Reply>> CreateCall(
      typename GrpcService::Stub &stub,
      PrepareAsyncFunction<GrpcService, Request, Reply> prepare_function,
      const Request &request,
      const ClientCallback<Reply> &callback,
      std::string call_name,
      int64_t method_timeout_ms = -1) {
    
    // 1. 创建 ClientCall 对象（封装单次 RPC）
    auto call = std::make_shared<ClientCall<Reply>>(
        *this, callback, std::move(call_name), method_timeout_ms);
    
    // 2. 准备 gRPC 异步调用
    call->context_.set_deadline(
        std::chrono::system_clock::now() + 
        std::chrono::milliseconds(GetTimeout(method_timeout_ms)));
    
    // 3. 发起异步调用（非阻塞）
    auto reader = (stub.*prepare_function)(
        &call->context_, request, &call->cq_);
    
    // 4. 设置回调完成通知
    reader->Finish(&call->reply_, &call->status_, call.get());
    
    // 5. 监听完成队列（在 IO 线程中处理）
    MonitorCompletionQueue(call);
    
    return call;
  }

 private:
  instrumented_io_context &main_service_;  // Boost.Asio IO 上下文
  bool record_stats_;                      // 是否记录统计
  ClusterID cluster_id_;                   // 集群 ID
};
```

#### 3.1.3 异步回调机制

```cpp
// 位置: ray/src/ray/rpc/client_call.h

template <typename Reply>
class ClientCall {
 public:
  ClientCall(ClientCallManager &manager,
             const ClientCallback<Reply> &callback,
             std::string call_name,
             int64_t timeout_ms)
      : manager_(manager),
        callback_(callback),
        call_name_(std::move(call_name)),
        timeout_ms_(timeout_ms),
        start_time_(absl::Now()) {}

  // gRPC 完成后自动调用
  void OnComplete() {
    auto elapsed_ms = absl::ToInt64Milliseconds(absl::Now() - start_time_);
    
    // 1. 检查 gRPC 状态
    Status ray_status;
    if (!status_.ok()) {
      ray_status = Status::RpcError(status_.error_message(), 
                                    status_.error_code());
    }
    
    // 2. 检查超时
    if (timeout_ms_ > 0 && elapsed_ms > timeout_ms_) {
      ray_status = Status::TimedOut("RPC timeout");
    }
    
    // 3. 在 IO 线程中执行用户回调
    manager_.GetMainService().post(
        [callback = callback_, 
         status = ray_status, 
         reply = std::move(reply_)]() mutable {
          callback(status, std::move(reply));
        },
        call_name_);
    
    // 4. 记录统计信息
    if (manager_.ShouldRecordStats()) {
      stats::RecordRpcLatency(call_name_, elapsed_ms);
    }
  }

 private:
  ClientCallManager &manager_;
  ClientCallback<Reply> callback_;
  std::string call_name_;
  int64_t timeout_ms_;
  absl::Time start_time_;
  
  grpc::CompletionQueue cq_;    // gRPC 完成队列
  grpc::ClientContext context_; // gRPC 上下文（超时、元数据等）
  grpc::Status status_;         // gRPC 状态
  Reply reply_;                 // 响应数据
};
```

### 3.2 GCS 客户端异步调用示例

```cpp
// 位置: ray/src/ray/gcs_client/accessor.cc

// 示例：异步创建 Actor
void ActorInfoAccessor::AsyncCreateActor(
    const TaskSpecification &task_spec,
    const StatusCallback &callback) {
  
  // 1. 构建请求
  rpc::CreateActorRequest request;
  request.mutable_task_spec()->CopyFrom(task_spec.GetMessage());
  
  // 2. 发起异步 RPC 调用
  client_impl_->GetGcsRpcClient().CreateActor(
      request,
      [callback](const Status &status, const rpc::CreateActorReply &reply) {
        // 3. RPC 完成后自动执行此回调（在 IO 线程中）
        if (!status.ok()) {
          RAY_LOG(ERROR) << "Failed to create actor: " << status.ToString();
        }
        callback(status);
      });
}

// 调用方代码（完全非阻塞）
actor_accessor_->AsyncCreateActor(
    task_spec,
    [](const Status &status) {
      if (status.ok()) {
        std::cout << "Actor created successfully!" << std::endl;
      }
    });
// 函数立即返回，不等待 RPC 完成
```

### 3.3 同步 vs 异步性能对比

```cpp
// ❌ 同步调用（阻塞，性能差）
for (int i = 0; i < 1000; i++) {
  auto reply = gcs_client_->SyncCreateActor(request);  // 每次等待 ~10ms
  // 总耗时: 1000 * 10ms = 10 秒
}

// ✅ 异步调用（非阻塞，性能优）
for (int i = 0; i < 1000; i++) {
  gcs_client_->AsyncCreateActor(request, callback);  // 立即返回
  // 总耗时: ~50ms（所有请求并发）
}
```

---

## 4. 重试和超时策略

### 4.1 超时机制

#### 4.1.1 三级超时配置

Ray GCS 支持 **三级超时控制**，优先级从高到低：

```cpp
// 优先级 1: 单次调用级别超时（最高优先级）
gcs_client_->CreateActor(
    request,
    callback,
    /*timeout_ms=*/5000);  // 仅此次调用超时 5 秒

// 优先级 2: 方法级别超时（通过宏定义）
VOID_GCS_RPC_CLIENT_METHOD(
    ActorInfoGcsService,
    CreateActor,
    actor_info_grpc_client_,
    /*method_timeout_ms=*/10000);  // 所有 CreateActor 默认 10 秒

// 优先级 3: 服务级别超时（全局配置）
RayConfig::instance().gcs_server_request_timeout_seconds() = 30;  // 所有 RPC 默认 30 秒
```

#### 4.1.2 超时处理流程

```cpp
// 位置: ray/src/ray/rpc/client_call.h

// 超时检测在 ClientCall::OnComplete() 中进行
void ClientCall<Reply>::OnComplete() {
  auto elapsed_ms = absl::ToInt64Milliseconds(absl::Now() - start_time_);
  
  if (timeout_ms_ > 0 && elapsed_ms > timeout_ms_) {
    // 超时处理
    Status timeout_status = Status::TimedOut(
        absl::StrFormat("RPC %s timed out after %d ms", 
                       call_name_, elapsed_ms));
    callback_(timeout_status, Reply{});
    return;
  }
  
  // 正常处理
  callback_(Status::OK(), std::move(reply_));
}
```

#### 4.1.3 关键超时配置参数

```cpp
// 位置: ray/src/ray/common/ray_config_def.h

// GCS 服务器连接超时
RAY_CONFIG(int64_t, gcs_rpc_server_connect_timeout_s, 60)
    "Maximum time to wait for GCS server to connect before giving up."

// GCS 服务器重连超时
RAY_CONFIG(int64_t, gcs_rpc_server_reconnect_timeout_s, 60)
    "If GCS server is unavailable for this long, exit the process."

// gRPC keepalive 超时
RAY_CONFIG(int64_t, grpc_client_keepalive_timeout_ms, 10000)
    "After sending a keepalive ping, wait this long for an ack."

// gRPC 空闲超时
RAY_CONFIG(int64_t, grpc_client_idle_timeout_ms, 30000)
    "If there's no activity for this long, close the connection."

// 最大消息大小
RAY_CONFIG(int64_t, max_grpc_message_size, 500 * 1024 * 1024)  // 500 MB
    "Maximum gRPC message size."
```

### 4.2 重试机制

#### 4.2.1 RetryableGrpcClient 架构

Ray GCS 使用 `RetryableGrpcClient` 实现透明重试，对用户代码无感知。

```
┌────────────────────────────────────────────────────────┐
│               User Code                                 │
│   gcs_client_->CreateActor(request, callback);         │
└────────────────────────────────────────────────────────┘
                     │
                     ▼
┌────────────────────────────────────────────────────────┐
│         RetryableGrpcClient                            │
│  ┌─────────────────────────────────────────────────┐  │
│  │  1. 尝试发送 RPC                                │  │
│  │     ↓                                           │  │
│  │  2. 检查是否失败 (IsGrpcRetryableStatus)        │  │
│  │     ↓                                           │  │
│  │  3. 失败 → 加入重试队列 (pending_requests_)     │  │
│  │     ↓                                           │  │
│  │  4. 定期检查连接状态 (CheckChannelStatus)       │  │
│  │     ↓                                           │  │
│  │  5. 连接恢复 → 重发队列中的请求                 │  │
│  └─────────────────────────────────────────────────┘  │
└────────────────────────────────────────────────────────┘
                     │
                     ▼
┌────────────────────────────────────────────────────────┐
│                gRPC Channel                            │
│         (READY / CONNECTING / TRANSIENT_FAILURE)       │
└────────────────────────────────────────────────────────┘
```

#### 4.2.2 可重试错误判定

```cpp
// 位置: ray/src/ray/rpc/common.h

inline bool IsGrpcRetryableStatus(const Status &status) {
  // 仅在以下 gRPC 错误时重试：
  return status.IsRpcError() && 
         (status.rpc_code() == grpc::StatusCode::UNAVAILABLE ||      // 服务不可用
          status.rpc_code() == grpc::StatusCode::UNKNOWN ||          // 未知错误
          status.rpc_code() == grpc::StatusCode::DEADLINE_EXCEEDED); // 超时
  
  // 不重试的错误（业务逻辑错误，重试无意义）：
  // - INVALID_ARGUMENT（参数错误）
  // - NOT_FOUND（资源不存在）
  // - ALREADY_EXISTS（资源已存在）
  // - PERMISSION_DENIED（权限错误）
}
```

#### 4.2.3 重试流程实现

```cpp
// 位置: ray/src/ray/rpc/retryable_grpc_client.cc

void RetryableGrpcClient::Retry(std::shared_ptr<RetryableGrpcRequest> request) {
  const auto now = absl::Now();
  const auto request_bytes = request->GetRequestBytes();
  
  // ========== 1. 背压控制（防止内存溢出）==========
  if (pending_requests_bytes_ + request_bytes > max_pending_requests_bytes_) {
    RAY_LOG(WARNING) << "Pending queue full, blocking until network recovers...";
    
    // 阻塞等待连接恢复（极端情况）
    while (server_unavailable_timeout_time_.has_value()) {
      std::this_thread::sleep_for(
          std::chrono::milliseconds(check_channel_status_interval_milliseconds_));
      CheckChannelStatus(false);
    }
    
    request->CallMethod();  // 连接恢复后立即发送
    return;
  }
  
  // ========== 2. 加入重试队列 ==========
  pending_requests_bytes_ += request_bytes;
  
  // 计算请求超时时间
  const auto timeout = request->GetTimeoutMs() == -1
                           ? absl::InfiniteFuture()
                           : now + absl::Milliseconds(request->GetTimeoutMs());
  
  pending_requests_.emplace(timeout, std::move(request));
  
  // ========== 3. 启动连接状态检查定时器 ==========
  if (!server_unavailable_timeout_time_.has_value()) {
    server_unavailable_timeout_time_ =
        now + absl::Seconds(server_unavailable_timeout_seconds_);
    SetupCheckTimer();
  }
}

// 定期检查连接状态
void RetryableGrpcClient::CheckChannelStatus(bool reset_timer) {
  const auto now = absl::Now();
  
  // ========== 1. 清理超时的请求 ==========
  while (!pending_requests_.empty()) {
    auto iter = pending_requests_.begin();
    if (iter->first > now) break;  // 未超时
    
    // 超时失败回调
    iter->second->Fail(Status::TimedOut(
        "Timed out while waiting for server to become available."));
    
    pending_requests_bytes_ -= iter->second->GetRequestBytes();
    pending_requests_.erase(iter);
  }
  
  if (pending_requests_.empty()) {
    server_unavailable_timeout_time_ = std::nullopt;
    return;
  }
  
  // ========== 2. 检查 gRPC Channel 状态 ==========
  auto status = channel_->GetState(false);
  
  switch (status) {
    case GRPC_CHANNEL_READY:
    case GRPC_CHANNEL_IDLE:
      // 连接恢复 → 重发所有待处理请求
      while (!pending_requests_.empty()) {
        pending_requests_.begin()->second->CallMethod();
        pending_requests_.erase(pending_requests_.begin());
      }
      pending_requests_bytes_ = 0;
      server_unavailable_timeout_time_ = std::nullopt;
      break;
      
    case GRPC_CHANNEL_TRANSIENT_FAILURE:
    case GRPC_CHANNEL_CONNECTING:
      // 检查是否超过服务不可用超时
      if (server_unavailable_timeout_time_ < now) {
        RAY_LOG(ERROR) << "Server unavailable for too long, exiting...";
        server_unavailable_timeout_callback_();  // 通常会退出进程
      }
      if (reset_timer) SetupCheckTimer();
      break;
      
    case GRPC_CHANNEL_SHUTDOWN:
      RAY_LOG(FATAL) << "Channel should never be shutdown!";
      break;
  }
}
```

#### 4.2.4 重试配置参数

```cpp
// 位置: ray/src/ray/gcs_client/rpc_client.h

retryable_grpc_client_ = RetryableGrpcClient::Create(
    channel_,
    client_call_manager.GetMainService(),
    
    // 最大待重试请求字节数（防止内存溢出）
    /*max_pending_requests_bytes=*/
    ::RayConfig::instance().gcs_grpc_max_request_queued_max_bytes(),  // 默认 100 MB
    
    // 连接状态检查间隔
    /*check_channel_status_interval_milliseconds=*/
    ::RayConfig::instance().grpc_client_check_connection_status_interval_milliseconds(),  // 默认 100 ms
    
    // 服务不可用超时（超过此时间会退出进程）
    /*server_unavailable_timeout_seconds=*/
    ::RayConfig::instance().gcs_rpc_server_reconnect_timeout_s(),  // 默认 60 秒
    
    // 服务不可用超时回调（通常会退出进程）
    /*server_unavailable_timeout_callback=*/
    []() {
      RAY_LOG(ERROR) << "GCS unavailable for too long, terminating...";
      std::_Exit(EXIT_FAILURE);
    },
    
    /*server_name=*/"GCS");
```

### 4.3 重试策略总结

| 场景 | 策略 | 说明 |
|------|------|------|
| **网络瞬断** | 自动重试 | 请求加入队列，连接恢复后自动重发 |
| **GCS 重启** | 自动重连 | gRPC Channel 自动重连，队列中的请求重发 |
| **请求超时** | 失败回调 | 超过单次调用超时时间，执行失败回调 |
| **长时间不可用** | 进程退出 | 超过 60 秒（可配置）仍无法连接，进程退出 |
| **队列满** | 阻塞线程 | 待重试请求超过 100 MB（可配置），阻塞直到连接恢复 |
| **业务逻辑错误** | 不重试 | 如 INVALID_ARGUMENT、NOT_FOUND 等，直接返回错误 |

---

## 5. 完整通信流程

### 5.1 客户端发起请求流程

```
用户代码
   │
   ├─→ 1. 构建请求消息
   │      CreateActorRequest request;
   │      request.set_xxx(...);
   │
   ├─→ 2. 调用 GCS 客户端接口
   │      gcs_client_->CreateActor(request, callback);
   │
   ├─→ 3. 进入 RetryableGrpcClient
   │      └─→ 创建 RetryableGrpcRequest
   │          └─→ 包装原始 callback
   │
   ├─→ 4. 调用底层 GrpcClient::CallMethod
   │      ├─→ 创建 ClientCall 对象
   │      ├─→ 设置超时 (context_.set_deadline)
   │      ├─→ 调用 gRPC PrepareAsyncCreateActor
   │      └─→ reader->Finish(..., ClientCall*)
   │
   ├─→ 5. gRPC 发送网络请求（非阻塞）
   │      └─→ 用户函数立即返回
   │
   │   ========== 网络传输 ==========
   │
   ├─→ 6. gRPC 完成队列通知
   │      └─→ ClientCall::OnComplete() 被调用
   │
   ├─→ 7. 检查状态并决定重试或回调
   │      ├─→ 如果成功: 执行用户 callback(OK, reply)
   │      ├─→ 如果可重试错误: 加入 pending_requests_
   │      └─→ 如果不可重试错误: 执行 callback(Error, {})
   │
   └─→ 8. 用户回调在 IO 线程中执行
          callback(status, reply);
```

### 5.2 服务端处理请求流程

```
GCS Server
   │
   ├─→ 1. gRPC 接收请求
   │      └─→ ActorInfoGcsServiceImpl::CreateActor() 被调用
   │
   ├─→ 2. 提取请求数据
   │      const auto &task_spec = request->task_spec();
   │
   ├─→ 3. 调用业务逻辑层
   │      gcs_actor_manager_->CreateActor(
   │          task_spec,
   │          [reply, send_reply_callback](Status status) {
   │              if (status.ok()) {
   │                  reply->mutable_status()->set_code(0);
   │              } else {
   │                  reply->mutable_status()->set_code(status.code());
   │                  reply->mutable_status()->set_message(status.message());
   │              }
   │              send_reply_callback(Status::OK(), nullptr, nullptr);
   │          });
   │
   ├─→ 4. ActorManager 处理
   │      ├─→ 分配 Actor ID
   │      ├─→ 更新内存索引
   │      ├─→ 持久化到 Redis
   │      └─→ 触发调度
   │
   ├─→ 5. 异步回调 send_reply_callback
   │      └─→ gRPC 发送响应给客户端
   │
   └─→ 6. 客户端接收响应
          └─→ 返回到 "客户端流程步骤 6"
```

### 5.3 完整时序图

```
Client                 RetryableGrpcClient      GrpcClient          gRPC           GCS Server
  │                            │                    │                │                 │
  ├──CreateActor(req, cb)──────>│                   │                │                 │
  │                            │                    │                │                 │
  │                            ├─CreateCall()────────>│               │                 │
  │                            │                    │                │                 │
  │                            │                    ├─PrepareAsync────>│                │
  │                            │                    │                │                 │
  │<────return (non-blocking)──┤                    │                │                 │
  │                            │                    │                ├──HTTP/2 REQ────>│
  │                            │                    │                │                 │
  │                            │                    │                │                 ├─Business Logic
  │                            │                    │                │                 │
  │                            │                    │                │<─HTTP/2 REPLY──┤
  │                            │                    │                │                 │
  │                            │                    │<─OnComplete()──┤                 │
  │                            │                    │                │                 │
  │                            │<──Check Status─────┤                │                 │
  │                            │                    │                │                 │
  │                            ├─Is Retryable?      │                │                 │
  │                            │   ├─Yes: AddToQueue│                │                 │
  │                            │   └─No: Callback   │                │                 │
  │                            │                    │                │                 │
  │<─────callback(status, reply)───────────────────────────────────────────────────────┤
  │                            │                    │                │                 │
```

---

## 6. 配置参数

### 6.1 核心配置汇总

```python
# 位置: python/ray/_private/ray_constants.py

# ========== 连接超时 ==========
gcs_rpc_server_connect_timeout_s = 60          # 初始连接超时
gcs_rpc_server_reconnect_timeout_s = 60        # 重连超时（超过会退出）

# ========== 请求超时 ==========
gcs_server_request_timeout_seconds = 30        # 默认 RPC 请求超时

# ========== 重试配置 ==========
gcs_grpc_max_request_queued_max_bytes = 100 * 1024 * 1024  # 100 MB 重试队列限制
grpc_client_check_connection_status_interval_milliseconds = 100  # 连接检查间隔

# ========== gRPC Channel 配置 ==========
max_grpc_message_size = 500 * 1024 * 1024      # 500 MB 最大消息大小
grpc_stream_buffer_size = 1 * 1024 * 1024      # 1 MB 流缓冲区大小
grpc_enable_http_proxy = False                 # 是否启用 HTTP 代理

# ========== Keepalive 配置 ==========
grpc_client_keepalive_time_ms = 10000          # 10 秒发送一次 keepalive ping
grpc_client_keepalive_timeout_ms = 10000       # 10 秒等待 keepalive ack
grpc_client_idle_timeout_ms = 30000            # 30 秒空闲后关闭连接

# ========== TLS 配置 ==========
USE_TLS = False                                # 是否启用 TLS
TLS_SERVER_CERT = ""                           # 服务端证书路径
TLS_SERVER_KEY = ""                            # 服务端私钥路径
TLS_CA_CERT = ""                               # CA 证书路径
```

### 6.2 性能调优建议

| 场景 | 调优参数 | 建议值 |
|------|----------|--------|
| **高并发场景** | `max_grpc_message_size` | 提高到 1 GB |
|  | `grpc_stream_buffer_size` | 提高到 10 MB |
| **网络不稳定** | `gcs_rpc_server_reconnect_timeout_s` | 提高到 120 秒 |
|  | `grpc_client_check_connection_status_interval_milliseconds` | 降低到 50 毫秒 |
| **内存受限** | `gcs_grpc_max_request_queued_max_bytes` | 降低到 50 MB |
| **低延迟要求** | `grpc_client_keepalive_time_ms` | 降低到 1000 毫秒 |
| **大规模集群** | `gcs_server_request_timeout_seconds` | 提高到 60 秒 |

---

## 7. 实战示例

### 7.1 创建 Actor（完整流程）

```cpp
// ========== 客户端代码 ==========

#include "ray/gcs_client/gcs_client.h"

// 1. 初始化 GCS 客户端
GcsClientOptions options("127.0.0.1", 6379);
GcsClient gcs_client(options);

instrumented_io_context io_context;
gcs_client.Connect(io_context);

// 2. 构建 Actor 创建请求
TaskSpecification task_spec = ...;  // 定义 Actor 规格

// 3. 异步创建 Actor
gcs_client.Actors().AsyncCreateActor(
    task_spec,
    [](const Status &status) {
      if (status.ok()) {
        std::cout << "✅ Actor created successfully!" << std::endl;
      } else {
        std::cerr << "❌ Failed to create actor: " << status.ToString() << std::endl;
      }
    });

// 4. 运行 IO 事件循环
io_context.run();


// ========== 服务端代码 ==========

// 位置: ray/src/ray/gcs/gcs_server/gcs_actor_manager.cc

void GcsActorManager::HandleCreateActor(
    const rpc::CreateActorRequest &request,
    rpc::CreateActorReply *reply,
    rpc::SendReplyCallback send_reply_callback) {
  
  // 1. 提取任务规格
  const auto &task_spec = request.task_spec();
  ActorID actor_id = ActorID::FromBinary(task_spec.actor_id());
  
  RAY_LOG(INFO) << "Creating actor " << actor_id;
  
  // 2. 调用业务逻辑
  CreateActor(
      task_spec,
      [reply, send_reply_callback](const Status &status, const Address &address) {
        // 3. 填充响应
        if (status.ok()) {
          reply->mutable_status()->set_code(0);
          reply->mutable_actor_address()->CopyFrom(address);
        } else {
          reply->mutable_status()->set_code(status.code());
          reply->mutable_status()->set_message(status.message());
        }
        
        // 4. 发送响应
        send_reply_callback(Status::OK(), nullptr, nullptr);
      });
}
```

### 7.2 节点注册（带重试）

```cpp
// 模拟网络故障场景

void RegisterNode() {
  rpc::RegisterNodeRequest request;
  request.mutable_node_info()->set_node_id("node-123");
  request.mutable_node_info()->set_node_manager_address("192.168.1.100");
  request.mutable_node_info()->set_node_manager_port(12345);
  
  // 调用（内部自动处理重试）
  gcs_client.Nodes().AsyncRegisterNode(
      request.node_info(),
      [](const Status &status) {
        if (status.ok()) {
          std::cout << "Node registered!" << std::endl;
        } else if (status.IsTimedOut()) {
          std::cerr << "Timeout after retries" << std::endl;
        } else {
          std::cerr << "Permanent failure: " << status.ToString() << std::endl;
        }
      });
}

// ========== 可能的执行流程 ==========
// 第 1 次尝试: UNAVAILABLE（GCS 正在重启）→ 加入重试队列
// 第 2 次尝试（5 秒后）: DEADLINE_EXCEEDED（GCS 过载）→ 继续重试
// 第 3 次尝试（10 秒后）: OK → 执行成功回调
```

### 7.3 订阅 Actor 状态变更（发布订阅）

```cpp
// ========== 订阅端 ==========

// 订阅所有 Actor 状态变更
gcs_client.Actors().AsyncSubscribeAll(
    [](const ActorID &actor_id, const rpc::ActorTableData &data) {
      std::cout << "Actor " << actor_id << " state changed to " 
                << data.state() << std::endl;
    },
    [](Status status) {
      std::cout << "Subscription established: " << status.ToString() << std::endl;
    });


// ========== 发布端 ==========

// 当 Actor 状态改变时，GCS 自动发布
void GcsActorManager::OnActorStateChange(const ActorID &actor_id,
                                         const rpc::ActorTableData &data) {
  // 持久化到 Redis
  gcs_table_storage_->ActorTable().Put(actor_id, data, ...);
  
  // 发布到所有订阅者
  gcs_publisher_->PublishActor(actor_id, data, [](Status status) {
    RAY_CHECK(status.ok()) << "Failed to publish actor state";
  });
}
```

### 7.4 Python 客户端调用

```python
# 位置: python/ray/_private/gcs_utils.py

import ray
from ray._raylet import GcsClient

# 1. 创建客户端
gcs_client = GcsClient(address="127.0.0.1:6379")

# 2. 获取所有节点信息
nodes = gcs_client.get_all_node_info()
for node in nodes:
    print(f"Node {node.node_id}: {node.state}")

# 3. 获取所有 Actor 信息
actors = gcs_client.get_all_actor_info()
for actor in actors:
    print(f"Actor {actor.actor_id}: {actor.state}")

# 4. 内部键值存储
gcs_client.internal_kv_put(b"my_key", b"my_value", overwrite=True)
value = gcs_client.internal_kv_get(b"my_key")
print(f"Value: {value}")
```

---

## 总结

### 通信协议四大核心

1. **RPC 框架**：gRPC（HTTP/2 + Protobuf）提供高性能、类型安全的跨语言通信
2. **API 接口**：10+ 个专用服务，200+ 个 RPC 方法，统一的请求-响应格式
3. **异步通信**：基于 Boost.Asio 的事件驱动架构，完全非阻塞
4. **容错机制**：三级超时控制 + 自动重试 + 连接状态管理

### 关键设计亮点

- **透明重试**：网络故障自动恢复，用户无感知
- **背压控制**：队列限制防止内存溢出
- **高可用**：GCS 重启时请求不丢失
- **可观测**：RPC 调用统计、延迟监控
- **安全性**：可选 TLS 加密传输

### 扩展阅读

- [gRPC 官方文档](https://grpc.io/docs/)
- [Protocol Buffers 语言指南](https://protobuf.dev/programming-guides/proto3/)
- [Ray 架构文档](https://docs.ray.io/en/latest/ray-core/architecture.html)
- [GCS 元数据管理详解](./GCS_元数据管理详解.md)
- [GCS 源码阅读指南](./GCS_源码阅读指南.md)

---

**文档版本**: 1.0  
**最后更新**: 2024-10  
**维护者**: Ray 社区

