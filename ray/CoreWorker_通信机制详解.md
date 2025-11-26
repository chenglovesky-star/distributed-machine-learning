# Ray Core Worker 通信机制详解

## 1. 概述

Ray Core Worker 的通信机制是整个分布式系统的神经网络，负责 Worker 之间、Worker 与 Raylet、Worker 与 GCS 之间的所有通信。Ray 使用 gRPC 作为底层通信协议，通过精心设计的 RPC 接口和优化策略，实现了高效、可靠的分布式通信。

### 1.1 通信架构

```
Ray 分布式通信架构

┌──────────────────────────────────────────────────────────┐
│                       GCS Cluster                        │
│  (全局协调服务 - 元数据管理、资源调度、Actor管理)          │
└───────────────────┬──────────────────────────────────────┘
                    │ gRPC
        ┌───────────┼───────────┐
        │           │           │
┌───────▼────┐ ┌────▼─────┐ ┌──▼────────┐
│  Raylet 1  │ │ Raylet 2 │ │ Raylet N  │
│ (本地调度) │ │ (本地调度)│ │ (本地调度)│
└───┬────┬───┘ └────┬──┬──┘ └───┬───┬───┘
    │    │          │  │        │   │
    │    │ gRPC     │  │        │   │
┌───▼┐ ┌─▼──┐   ┌──▼┐┌▼─┐  ┌──▼┐┌──▼┐
│ W1 │ │ W2 │   │W3 ││W4│  │W5 ││W6 │
└────┘ └────┘   └───┘└──┘  └───┘└───┘
  │      │         │   │      │    │
  └──────┼─────────┼───┼──────┼────┘
         │  P2P gRPC (Worker-Worker 直接通信)
         └─────────────────────────┘

通信类型:
1. Worker ←→ Raylet: 任务调度、对象管理
2. Worker ←→ GCS: 元数据查询、Actor管理
3. Worker ←→ Worker: 对象传输、Actor调用
4. Raylet ←→ GCS: 资源上报、任务调度
```

### 1.2 核心特性

- **gRPC 通信**: 高性能、跨语言的 RPC 框架
- **连接池管理**: 复用连接，减少连接开销
- **异步调用**: 非阻塞 RPC，提高并发能力
- **批量操作**: 减少 RPC 次数，提高吞吐量
- **流式传输**: 支持大对象的分块传输
- **超时和重试**: 可靠的故障处理机制

---

## 2. gRPC 服务架构

### 2.1 CoreWorker gRPC 服务

```cpp
// ray/src/ray/core_worker/core_worker.h

class CoreWorker {
 public:
  // 启动 gRPC 服务器
  void StartGrpcServer(const std::string &ip, int port);

 private:
  // gRPC 服务器
  std::unique_ptr<rpc::GrpcServer> core_worker_server_;
  
  // gRPC 服务实现
  std::unique_ptr<rpc::CoreWorkerGrpcService> core_worker_service_;
  
  // RPC 客户端池
  std::shared_ptr<rpc::CoreWorkerClientPool> core_worker_client_pool_;
};
```

### 2.2 gRPC 服务定义

```protobuf
// ray/src/ray/protobuf/core_worker.proto

service CoreWorkerService {
  // 任务执行
  rpc PushTask(PushTaskRequest) returns (PushTaskReply);
  
  // 对象操作
  rpc GetObject(GetObjectRequest) returns (stream GetObjectReply);
  rpc PushObject(PushObjectRequest) returns (PushObjectReply);
  
  // Actor 调用
  rpc PushActorTask(PushTaskRequest) returns (PushTaskReply);
  
  // 依赖等待
  rpc WaitForObjectEviction(WaitForObjectEvictionRequest) 
      returns (WaitForObjectEvictionReply);
  
  // 对象位置更新
  rpc UpdateObjectLocationBatch(UpdateObjectLocationBatchRequest) 
      returns (UpdateObjectLocationBatchReply);
  
  // 资源报告
  rpc ReportGeneratorItemReturns(ReportGeneratorItemReturnsRequest) 
      returns (ReportGeneratorItemReturnsReply);
}
```

---

## 3. gRPC 服务器管理

### 3.1 启动 gRPC 服务器

```cpp
void CoreWorker::StartGrpcServer(const std::string &ip, int port) {
  RAY_LOG(INFO) << "Starting CoreWorker gRPC server on " << ip << ":" << port;
  
  // 1. 创建 gRPC 服务实现
  core_worker_service_ = std::make_unique<rpc::CoreWorkerGrpcService>(
      main_io_service_,
      *this);  // 将 CoreWorker 自身传递给服务
  
  // 2. 创建 gRPC 服务器
  core_worker_server_ = std::make_unique<rpc::GrpcServer>(
      "CoreWorker",
      port,
      ip == "0.0.0.0");  // 是否绑定所有接口
  
  // 3. 注册服务
  core_worker_server_->RegisterService(*core_worker_service_);
  
  // 4. 启动服务器
  core_worker_server_->Run();
  
  // 5. 获取实际端口（如果 port=0，系统会自动分配）
  int actual_port = core_worker_server_->GetPort();
  
  RAY_LOG(INFO) << "CoreWorker gRPC server started on port " << actual_port;
  
  // 6. 更新 Worker 地址
  rpc_address_.set_ip_address(ip);
  rpc_address_.set_port(actual_port);
  rpc_address_.set_worker_id(worker_context_.GetWorkerID().Binary());
}
```

### 3.2 gRPC 服务实现示例

```cpp
// ray/src/ray/rpc/core_worker_server.cc

class CoreWorkerGrpcService : public rpc::CoreWorkerService::Service {
 public:
  CoreWorkerGrpcService(boost::asio::io_service &io_service,
                        CoreWorker &core_worker)
      : io_service_(io_service),
        core_worker_(core_worker) {}

  // 实现 PushTask RPC
  grpc::Status PushTask(
      grpc::ServerContext *context,
      const PushTaskRequest *request,
      PushTaskReply *reply) override {
    
    // 在 IO 线程上异步处理
    io_service_.post([this, request = *request, reply]() {
      core_worker_.HandlePushTask(request, reply,
          [reply](Status status, std::function<void()> success,
                  std::function<void()> failure) {
            if (status.ok()) {
              success();
            } else {
              failure();
            }
          });
    });
    
    return grpc::Status::OK;
  }

  // 实现 GetObject RPC (流式返回)
  grpc::Status GetObject(
      grpc::ServerContext *context,
      const GetObjectRequest *request,
      grpc::ServerWriter<GetObjectReply> *writer) override {
    
    const ObjectID object_id = ObjectID::FromBinary(request->object_id());
    
    // 从内存存储获取对象
    std::shared_ptr<RayObject> ray_object;
    Status status = core_worker_.GetObjectFromMemoryStore(object_id, &ray_object);
    
    if (!status.ok()) {
      return grpc::Status(grpc::StatusCode::NOT_FOUND, status.message());
    }
    
    // 分块发送对象数据
    const size_t chunk_size = RayConfig::instance().max_grpc_message_size();
    const auto &data = ray_object->GetData();
    size_t offset = 0;
    
    while (offset < data->Size()) {
      GetObjectReply reply;
      size_t bytes_to_send = std::min(chunk_size, data->Size() - offset);
      
      reply.set_data(
          reinterpret_cast<const char *>(data->Data() + offset),
          bytes_to_send);
      
      if (!writer->Write(reply)) {
        return grpc::Status(grpc::StatusCode::CANCELLED, "Write failed");
      }
      
      offset += bytes_to_send;
    }
    
    return grpc::Status::OK;
  }

 private:
  boost::asio::io_service &io_service_;
  CoreWorker &core_worker_;
};
```

---

## 4. RPC 客户端管理

### 4.1 CoreWorkerClientPool

```cpp
// ray/src/ray/rpc/core_worker_client_pool.h

class CoreWorkerClientPool {
 public:
  CoreWorkerClientPool(rpc::ClientCallManager &client_call_manager)
      : client_call_manager_(client_call_manager) {}

  // 获取或创建客户端
  std::shared_ptr<CoreWorkerClient> GetOrConnect(const rpc::Address &address);

  // 断开客户端
  void Disconnect(const WorkerID &worker_id);

 private:
  // 客户端映射 (worker_id -> client)
  absl::Mutex mutex_;
  absl::flat_hash_map<WorkerID, std::shared_ptr<CoreWorkerClient>> client_map_
      ABSL_GUARDED_BY(mutex_);

  // 客户端调用管理器
  rpc::ClientCallManager &client_call_manager_;
};
```

### 4.2 获取或创建客户端

```cpp
std::shared_ptr<CoreWorkerClient> CoreWorkerClientPool::GetOrConnect(
    const rpc::Address &address) {
  
  const WorkerID worker_id = WorkerID::FromBinary(address.worker_id());
  
  absl::MutexLock lock(&mutex_);
  
  // 1. 检查缓存
  auto it = client_map_.find(worker_id);
  if (it != client_map_.end()) {
    return it->second;
  }
  
  // 2. 创建新客户端
  std::string ip_address = address.ip_address();
  int port = address.port();
  
  RAY_LOG(DEBUG) << "Creating new CoreWorkerClient for " 
                 << worker_id << " at " << ip_address << ":" << port;
  
  auto client = std::make_shared<CoreWorkerClient>(
      ip_address,
      port,
      client_call_manager_);
  
  // 3. 添加到缓存
  client_map_[worker_id] = client;
  
  return client;
}
```

### 4.3 断开客户端

```cpp
void CoreWorkerClientPool::Disconnect(const WorkerID &worker_id) {
  absl::MutexLock lock(&mutex_);
  
  auto it = client_map_.find(worker_id);
  if (it != client_map_.end()) {
    RAY_LOG(DEBUG) << "Disconnecting CoreWorkerClient for " << worker_id;
    
    // 关闭连接
    it->second->Close();
    
    // 从缓存移除
    client_map_.erase(it);
  }
}
```

---

## 5. 与 Raylet 的通信

### 5.1 Raylet Client

```cpp
// ray/src/ray/core_worker/core_worker.h

class CoreWorker {
 private:
  // Raylet 客户端
  std::unique_ptr<raylet::RayletClient> raylet_client_;
  
  // 与 Raylet 的连接信息
  std::string raylet_ip_address_;
  int raylet_port_;
};
```

### 5.2 连接到 Raylet

```cpp
void CoreWorker::ConnectToRaylet() {
  RAY_LOG(INFO) << "Connecting to Raylet at " 
                << raylet_ip_address_ << ":" << raylet_port_;
  
  // 创建 Raylet 客户端
  raylet_client_ = std::make_unique<raylet::RayletClient>(
      main_io_service_,
      raylet_ip_address_,
      raylet_port_,
      worker_context_.GetWorkerID(),
      worker_type_,
      worker_context_.GetJobID(),
      runtime_env_hash_,
      Language::PYTHON,
      worker_context_.GetWorkerID().Binary());
  
  // 向 Raylet 注册
  Status status = raylet_client_->RegisterWorker(
      worker_type_,
      worker_context_.GetJobID(),
      worker_context_.GetWorkerID(),
      [this](const rpc::WorkerAssignTask &task) {
        // 接收任务的回调
        HandleAssignTask(task);
      });
  
  RAY_CHECK(status.ok()) << "Failed to register with Raylet: " << status.message();
  
  RAY_LOG(INFO) << "Successfully connected to Raylet";
}
```

### 5.3 核心 Raylet RPC

```cpp
// 请求 Worker Lease（执行任务）
Status RayletClient::RequestWorkerLease(
    const TaskSpecification &task_spec,
    bool grant_or_reject,
    std::function<void(std::shared_ptr<grpc::ClientContext>,
                       const rpc::RequestWorkerLeaseReply &)> callback);

// 返回 Worker
Status RayletClient::ReturnWorker(int worker_port, const WorkerID &worker_id);

// 报告任务完成
Status RayletClient::ReportTaskFinished(
    const TaskID &task_id,
    const rpc::PushTaskReply &reply);

// Pin 对象
Status RayletClient::PinObjectIDs(
    const rpc::Address &caller_address,
    const std::vector<ObjectID> &object_ids,
    const ObjectID &generator_id,
    std::function<void(const Status &)> callback);
```

---

## 6. 与 GCS 的通信

### 6.1 GCS Client

```cpp
// ray/src/ray/gcs_client/gcs_client.h

class GcsClient {
 public:
  // 连接到 GCS
  Status Connect(const std::string &address, int port);

  // 各类子客户端
  ActorInfoAccessor &Actors() { return *actor_accessor_; }
  JobInfoAccessor &Jobs() { return *job_accessor_; }
  NodeInfoAccessor &Nodes() { return *node_accessor_; }
  ObjectInfoAccessor &Objects() { return *object_accessor_; }

 private:
  std::unique_ptr<ActorInfoAccessor> actor_accessor_;
  std::unique_ptr<JobInfoAccessor> job_accessor_;
  std::unique_ptr<NodeInfoAccessor> node_accessor_;
  std::unique_ptr<ObjectInfoAccessor> object_accessor_;
  
  // gRPC stub
  std::unique_ptr<rpc::GcsService::Stub> gcs_stub_;
};
```

### 6.2 Actor 相关 RPC

```cpp
// 创建 Actor
Status GcsClient::Actors().AsyncCreateActor(
    const TaskSpecification &task_spec,
    std::function<void(Status, const ActorID &)> callback);

// 获取 Actor 信息
Status GcsClient::Actors().AsyncGet(
    const ActorID &actor_id,
    std::function<void(Status, const std::optional<rpc::ActorTableData> &)> callback);

// 订阅 Actor 状态
Status GcsClient::Actors().AsyncSubscribe(
    const ActorID &actor_id,
    std::function<void(const rpc::ActorTableData &)> subscribe_callback);

// 通过名称获取 Actor
Status GcsClient::Actors().AsyncGetByName(
    const std::string &name,
    const std::string &ray_namespace,
    std::function<void(Status, const std::optional<rpc::ActorTableData> &)> callback);
```

### 6.3 资源和节点 RPC

```cpp
// 获取节点信息
Status GcsClient::Nodes().AsyncGetAll(
    std::function<void(Status, const std::vector<rpc::GcsNodeInfo> &)> callback);

// 订阅节点变更
Status GcsClient::Nodes().AsyncSubscribeToNodeChange(
    std::function<void(const rpc::GcsNodeInfo &)> subscribe_callback);

// 报告资源使用
Status GcsClient::Nodes().AsyncReportResourceUsage(
    const rpc::ResourceUsageBatchData &resource_usage,
    std::function<void(Status)> callback);
```

---

## 7. Worker 间直接通信

### 7.1 对象传输

Worker 之间可以直接传输对象，无需经过 Raylet：

```cpp
// 请求对象
void CoreWorker::GetObjectFromRemoteWorker(
    const ObjectID &object_id,
    const rpc::Address &owner_address,
    std::function<void(const std::shared_ptr<RayObject> &)> callback) {
  
  // 1. 获取对象所有者的客户端
  auto client = core_worker_client_pool_->GetOrConnect(owner_address);
  
  // 2. 创建请求
  rpc::GetObjectRequest request;
  request.set_object_id(object_id.Binary());
  
  // 3. 发送异步 RPC
  client->GetObject(
      request,
      [this, object_id, callback](
          Status status,
          const rpc::GetObjectReply &reply) {
        
        if (!status.ok()) {
          RAY_LOG(WARNING) << "Failed to get object " << object_id 
                          << ": " << status.message();
          callback(nullptr);
          return;
        }
        
        // 4. 重建对象
        auto ray_object = std::make_shared<RayObject>(
            std::make_shared<LocalMemoryBuffer>(
                reinterpret_cast<uint8_t *>(const_cast<char *>(reply.data().data())),
                reply.data().size(),
                /*copy_data=*/true),
            nullptr,
            std::vector<rpc::ObjectReference>());
        
        // 5. 调用回调
        callback(ray_object);
      });
}
```

### 7.2 Actor 任务调用

```cpp
// 直接调用 Actor 方法
void CoreWorker::SubmitActorTask(
    const ActorID &actor_id,
    const TaskSpecification &task_spec) {
  
  // 1. 获取 Actor 地址
  auto actor_handle = actor_manager_->GetActorHandle(actor_id);
  if (actor_handle == nullptr) {
    RAY_LOG(ERROR) << "Actor handle not found: " << actor_id;
    return;
  }
  
  const rpc::Address &actor_address = actor_handle->GetAddress();
  
  // 2. 获取 Actor Worker 的客户端
  auto client = core_worker_client_pool_->GetOrConnect(actor_address);
  
  // 3. 创建 PushTask 请求
  rpc::PushTaskRequest request;
  request.set_intended_worker_id(actor_address.worker_id());
  *request.mutable_task_spec() = task_spec.GetMessage();
  
  // 4. 发送异步 RPC
  client->PushTask(
      request,
      [this, task_spec](Status status, const rpc::PushTaskReply &reply) {
        if (!status.ok()) {
          RAY_LOG(WARNING) << "Failed to push actor task " << task_spec.TaskId()
                          << ": " << status.message();
          // 处理任务失败
          task_manager_->PendingTaskFailed(
              task_spec.TaskId(),
              rpc::ErrorType::ACTOR_DIED);
          return;
        }
        
        // 处理任务完成
        task_manager_->CompletePendingTask(
            task_spec.TaskId(),
            reply,
            actor_address,
            /*is_application_level_error=*/false);
      });
}
```

---

## 8. 批量 RPC 优化

### 8.1 UpdateObjectLocationBatch

批量更新对象位置信息：

```cpp
void CoreWorker::UpdateObjectLocationBatch(
    const std::vector<ObjectID> &object_ids) {
  
  if (object_ids.empty()) {
    return;
  }
  
  // 1. 按 Owner 分组
  absl::flat_hash_map<WorkerID, std::vector<ObjectID>> owner_to_objects;
  for (const auto &object_id : object_ids) {
    WorkerID owner_id = reference_counter_->GetOwner(object_id);
    owner_to_objects[owner_id].push_back(object_id);
  }
  
  // 2. 批量发送给每个 Owner
  for (const auto &[owner_id, objects] : owner_to_objects) {
    rpc::Address owner_address = reference_counter_->GetOwnerAddress(owner_id);
    auto client = core_worker_client_pool_->GetOrConnect(owner_address);
    
    // 创建批量请求
    rpc::UpdateObjectLocationBatchRequest request;
    for (const auto &object_id : objects) {
      auto *location = request.add_object_location_updates();
      location->set_object_id(object_id.Binary());
      location->set_node_id(worker_context_.GetNodeID().Binary());
      location->set_worker_id(worker_context_.GetWorkerID().Binary());
    }
    
    // 发送
    client->UpdateObjectLocationBatch(
        request,
        [objects](Status status, const rpc::UpdateObjectLocationBatchReply &reply) {
          if (!status.ok()) {
            RAY_LOG(WARNING) << "Failed to update object locations for " 
                            << objects.size() << " objects";
          }
        });
  }
}
```

### 8.2 批量对象 Pin/Unpin

```cpp
void CoreWorker::PinObjectsBatch(const std::vector<ObjectID> &object_ids) {
  rpc::PinObjectIDsRequest request;
  
  for (const auto &object_id : object_ids) {
    request.add_object_ids(object_id.Binary());
  }
  
  request.mutable_owner_address()->CopyFrom(rpc_address_);
  
  raylet_client_->PinObjectIDs(
      rpc_address_,
      object_ids,
      ObjectID::Nil(),
      [object_ids](const Status &status) {
        if (!status.ok()) {
          RAY_LOG(WARNING) << "Failed to pin " << object_ids.size() << " objects";
        }
      });
}
```

---

## 9. 异步 RPC 模式

### 9.1 异步回调

```cpp
// 异步 RPC 调用示例
void CoreWorker::AsyncRpcExample(const ObjectID &object_id) {
  // 1. 准备请求
  rpc::SomeRequest request;
  request.set_object_id(object_id.Binary());
  
  // 2. 发送异步 RPC
  some_client_->SomeMethod(
      request,
      [this, object_id](Status status, const rpc::SomeReply &reply) {
        // 3. 在回调中处理响应
        if (!status.ok()) {
          RAY_LOG(ERROR) << "RPC failed: " << status.message();
          return;
        }
        
        // 4. 处理业务逻辑
        ProcessReply(object_id, reply);
      });
  
  // 5. 立即返回，不阻塞
}
```

### 9.2 Promise/Future 模式

```cpp
// 使用 Promise/Future 等待结果
std::shared_ptr<RayObject> CoreWorker::GetObjectSync(const ObjectID &object_id) {
  auto promise = std::make_shared<std::promise<std::shared_ptr<RayObject>>>();
  auto future = promise->get_future();
  
  // 发送异步 RPC
  GetObjectFromRemoteWorker(
      object_id,
      owner_address,
      [promise](const std::shared_ptr<RayObject> &object) {
        promise->set_value(object);
      });
  
  // 等待结果
  return future.get();
}
```

---

## 10. 超时和重试机制

### 10.1 RPC 超时

```cpp
// 设置 RPC 超时
void CoreWorkerClient::CallWithTimeout(
    const rpc::SomeRequest &request,
    std::function<void(Status, const rpc::SomeReply &)> callback,
    int64_t timeout_ms) {
  
  // 创建 gRPC Context 并设置超时
  auto context = std::make_shared<grpc::ClientContext>();
  auto deadline = std::chrono::system_clock::now() + 
                  std::chrono::milliseconds(timeout_ms);
  context->set_deadline(deadline);
  
  // 发送 RPC
  stub_->async()->SomeMethod(
      context.get(),
      &request,
      &reply,
      [callback, context](grpc::Status status) {
        if (status.error_code() == grpc::StatusCode::DEADLINE_EXCEEDED) {
          callback(Status::TimedOut("RPC timeout"), rpc::SomeReply());
        } else if (status.ok()) {
          callback(Status::OK(), reply);
        } else {
          callback(Status::IOError(status.error_message()), rpc::SomeReply());
        }
      });
}
```

### 10.2 RPC 重试

```cpp
void CoreWorker::CallWithRetry(
    const rpc::SomeRequest &request,
    std::function<void(Status, const rpc::SomeReply &)> callback,
    int max_retries = 3) {
  
  auto retry_callback = std::make_shared<std::function<void(int)>>();
  
  *retry_callback = [this, request, callback, max_retries, retry_callback](
      int attempt) {
    
    some_client_->SomeMethod(
        request,
        [this, request, callback, max_retries, attempt, retry_callback](
            Status status, const rpc::SomeReply &reply) {
          
          if (status.ok()) {
            // 成功
            callback(status, reply);
            return;
          }
          
          if (attempt < max_retries) {
            // 重试
            RAY_LOG(WARNING) << "RPC failed (attempt " << attempt 
                            << "/" << max_retries << "), retrying...";
            
            // 指数退避
            int64_t backoff_ms = 100 * (1 << attempt);
            
            // 延迟重试
            main_io_service_.post([retry_callback, attempt]() {
              std::this_thread::sleep_for(std::chrono::milliseconds(backoff_ms));
              (*retry_callback)(attempt + 1);
            });
          } else {
            // 达到最大重试次数
            RAY_LOG(ERROR) << "RPC failed after " << max_retries << " retries";
            callback(status, reply);
          }
        });
  };
  
  // 开始第一次尝试
  (*retry_callback)(0);
}
```

---

## 11. 流式 RPC

### 11.1 流式对象传输

```cpp
// 客户端：流式接收对象
void CoreWorker::StreamGetObject(
    const ObjectID &object_id,
    const rpc::Address &owner_address,
    std::function<void(const std::shared_ptr<RayObject> &)> callback) {
  
  auto client = core_worker_client_pool_->GetOrConnect(owner_address);
  
  rpc::GetObjectRequest request;
  request.set_object_id(object_id.Binary());
  
  // 创建流式读取器
  auto stream_reader = client->StreamGetObject(request);
  
  // 累积数据
  std::vector<uint8_t> accumulated_data;
  
  rpc::GetObjectReply reply;
  while (stream_reader->Read(&reply)) {
    // 追加数据块
    const auto &data = reply.data();
    accumulated_data.insert(
        accumulated_data.end(),
        data.begin(),
        data.end());
  }
  
  // 检查流状态
  grpc::Status status = stream_reader->Finish();
  if (!status.ok()) {
    RAY_LOG(ERROR) << "Stream failed: " << status.error_message();
    callback(nullptr);
    return;
  }
  
  // 创建对象
  auto ray_object = std::make_shared<RayObject>(
      std::make_shared<LocalMemoryBuffer>(
          accumulated_data.data(),
          accumulated_data.size(),
          /*copy_data=*/true),
      nullptr,
      std::vector<rpc::ObjectReference>());
  
  callback(ray_object);
}
```

---

## 12. 性能优化

### 12.1 连接复用

```cpp
// CoreWorkerClientPool 自动管理连接池
auto client = core_worker_client_pool_->GetOrConnect(address);

// 多次调用复用同一连接
client->Method1(...);
client->Method2(...);
client->Method3(...);
```

### 12.2 批量操作

```cpp
// 批量更新对象位置
UpdateObjectLocationBatch(object_ids);  // 一次 RPC 处理多个对象

// 批量 Pin 对象
PinObjectsBatch(object_ids);
```

### 12.3 并发 RPC

```cpp
// 并发发送多个 RPC
std::vector<std::future<Status>> futures;

for (const auto &object_id : object_ids) {
  auto promise = std::make_shared<std::promise<Status>>();
  futures.push_back(promise->get_future());
  
  AsyncGetObject(object_id, [promise](Status status, ...) {
    promise->set_value(status);
  });
}

// 等待所有完成
for (auto &future : futures) {
  future.wait();
}
```

---

## 13. 监控和调试

### 13.1 RPC 日志

```cpp
// 启用详细 RPC 日志
RAY_LOG(DEBUG) << "Sending RPC to " << address.ip_address() << ":" << address.port();
RAY_LOG(DEBUG) << "RPC completed in " << elapsed_ms << "ms";
```

### 13.2 RPC Metrics

```cpp
// 记录 RPC 延迟
metrics::rpc_latency_ms.Record(elapsed_ms);

// 记录 RPC 成功/失败
metrics::rpc_success_total.Increment();
metrics::rpc_failure_total.Increment();
```

### 13.3 调试技巧

```bash
# 查看 gRPC 详细日志
export GRPC_VERBOSITY=DEBUG
export GRPC_TRACE=all

# 使用 Ray Dashboard 查看 RPC 统计
http://localhost:8265/#/metrics
```

---

## 14. 总结

Ray Core Worker 的通信机制通过 gRPC 实现了高效、可靠的分布式通信。核心特性包括：

- **高性能**: gRPC 的高效序列化和 HTTP/2 多路复用
- **可靠性**: 超时、重试和故障处理机制
- **灵活性**: 支持同步/异步、单次/流式多种模式
- **可扩展**: 连接池、批量操作提升性能

通过深入理解通信机制，您可以更好地优化 Ray 应用的网络性能，诊断通信相关问题。

