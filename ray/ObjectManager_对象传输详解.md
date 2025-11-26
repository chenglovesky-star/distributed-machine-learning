# ObjectManager 对象传输详解

本文档深入解析 Ray ObjectManager 的对象传输机制，包括 Push/Pull 协议、分块传输、对象位置追踪、流量控制以及对象生命周期管理。

---

## 目录

1. [对象传输概述](#1-对象传输概述)
2. [对象传输协议](#2-对象传输协议)
3. [对象位置追踪](#3-对象位置追踪)
4. [对象生命周期管理](#4-对象生命周期管理)
5. [流量控制和优化](#5-流量控制和优化)
6. [传输性能分析](#6-传输性能分析)
7. [实战示例](#7-实战示例)

---

## 1. 对象传输概述

### 1.1 设计目标

Ray ObjectManager 的对象传输系统旨在实现以下目标：

| 目标 | 描述 |
|------|------|
| **高吞吐** | 充分利用网络带宽，支持 GB/s 级别的传输速度 |
| **低延迟** | 小对象快速传输，大对象尽早开始传输 |
| **零拷贝** | 同节点进程通过共享内存直接访问，跨节点最小化拷贝 |
| **流量控制** | 防止接收方过载，实现背压机制 |
| **容错性** | 支持传输失败重试，节点故障恢复 |
| **位置追踪** | 分布式追踪对象在集群中的位置 |

### 1.2 对象传输架构

```
┌─────────────────────────────────────────────────────────────────┐
│                    ObjectManager 架构                            │
│                                                                 │
│  ┌────────────────────────────────────────────────────────────┐ │
│  │                   ObjectManager                            │ │
│  │  ┌──────────────┐  ┌──────────────┐  ┌─────────────────┐ │ │
│  │  │ Pull Manager │  │ Push Manager │  │ Object Directory│ │ │
│  │  │- Pull队列    │  │- Push队列    │  │- 位置订阅       │ │ │
│  │  │- 优先级管理  │  │- 流量控制    │  │- 位置发布       │ │ │
│  │  │- 内存感知    │  │- 去重        │  │- 批量更新       │ │ │
│  │  └──────────────┘  └──────────────┘  └─────────────────┘ │ │
│  │  ┌───────────────────────────────────────────────────────┐│ │
│  │  │          ObjectBufferPool (缓冲池)                    ││ │
│  │  │  - CreateChunk() / WriteChunk()                       ││ │
│  │  │  - 分块读写对象                                        ││ │
│  │  └───────────────────────────────────────────────────────┘│ │
│  └────────────────────────────────────────────────────────────┘ │
│                              │                                  │
│                              v                                  │
│  ┌────────────────────────────────────────────────────────────┐ │
│  │              Plasma Store (共享内存)                        │ │
│  │  - Create/Seal/Delete Object                              │ │
│  │  - 零拷贝读写                                              │ │
│  └────────────────────────────────────────────────────────────┘ │
└─────────────────────────────────────────────────────────────────┘
                              │
                  gRPC 流式传输 (Push/Pull)
                              │
                              v
                       远程 ObjectManager
```

### 1.3 核心组件

| 组件 | 职责 |
|------|------|
| **ObjectManager** | 对象传输的总协调器，处理 Push/Pull RPC |
| **PullManager** | 管理对象拉取请求，优先级调度，内存容量感知 |
| **PushManager** | 管理对象推送请求，流量控制，去重 |
| **ObjectDirectory** | 追踪对象在集群中的位置，订阅/发布位置变更 |
| **ObjectBufferPool** | 管理对象传输的缓冲区，分块读写 |
| **ChunkObjectReader** | 从 Plasma Store 或磁盘读取对象 chunks |
| **Plasma Store** | 共享内存对象存储，提供零拷贝访问 |

---

## 2. 对象传输协议

### 2.1 Push 协议

#### 2.1.1 Push 协议概述

**Push 模式**：主动推送对象到远程节点

```
发送方                                    接收方
  │                                         │
  ├─> Push RPC (stream)                     │
  │                                         │
  ├─> PushRequest (chunk 0) ────────────────►
  │   {                                     │
  │     object_id: xxx,                     │
  │     chunk_index: 0,                     │
  │     data: [chunk_0_data],               │
  │     data_size: 1000000,                 │
  │     metadata_size: 100,                 │
  │     owner_address: {...}                │
  │   }                                     │
  │                                         │
  ├─> PushRequest (chunk 1) ────────────────►
  │   {chunk_index: 1, data: [...]}        │
  │                                         │
  ├─> PushRequest (chunk 2) ────────────────►
  │   {chunk_index: 2, data: [...]}        │
  │                                         │
  │   ...更多 chunks...                     │
  │                                         │
  ├─> PushRequest (最后一个 chunk) ─────────►
  │                                         │
  │◄─────────────── PushReply ──────────────┤
  │   {status: OK}                          │
  v                                         v
```

#### 2.1.2 Push 协议 Protobuf 定义

```protobuf
// 来源: ray/src/ray/protobuf/object_manager.proto

service ObjectManagerService {
  // Push 对象（流式传输）
  rpc Push(stream PushRequest) returns (PushReply);
}

message PushRequest {
  // 对象 ID
  bytes object_id = 1;
  
  // Chunk 索引（从 0 开始）
  uint64 chunk_index = 2;
  
  // Chunk 数据
  bytes data = 3;
  
  // 对象总大小（data + metadata）
  uint64 data_size = 4;
  
  // 元数据大小
  uint64 metadata_size = 5;
  
  // 对象所有者地址
  Address owner_address = 6;
}

message PushReply {
  // 状态码
  int32 status = 1;
  
  // 错误信息（如果失败）
  string error_message = 2;
}
```

#### 2.1.3 Push 实现流程

```cpp
// 来源: ray/src/ray/object_manager/object_manager.cc

void ObjectManager::Push(const ObjectID &object_id, const NodeID &node_id) {
  // 1. 检查是否需要推送
  if (ShouldSkipPush(object_id, node_id)) {
    return;  // 对象已在远程节点，跳过
  }
  
  // 2. 确定对象来源
  std::string spilled_url = get_spilled_object_url_(object_id);
  if (!spilled_url.empty()) {
    // 从磁盘推送
    PushFromFilesystem(object_id, node_id, spilled_url);
  } else if (local_objects_.count(object_id) > 0) {
    // 从本地 Plasma Store 推送
    PushLocalObject(object_id, node_id);
  }
}

void ObjectManager::PushLocalObject(
    const ObjectID &object_id, 
    const NodeID &node_id) {
  
  // 1. 创建对象读取器
  auto [object_reader, status] = 
      buffer_pool_.CreateObjectReader(object_id, owner_address);
  
  if (!status.ok()) {
    RAY_LOG(ERROR) << "Failed to create object reader: " << status;
    return;
  }
  
  // 2. 推送对象
  PushObjectInternal(object_id, node_id, object_reader, /*from_disk=*/false);
}

void ObjectManager::PushObjectInternal(
    const ObjectID &object_id,
    const NodeID &node_id,
    std::shared_ptr<ChunkObjectReader> chunk_reader,
    bool from_disk) {
  
  // 1. 计算 chunk 数量
  uint64_t data_size = chunk_reader->GetDataSize();
  uint64_t metadata_size = chunk_reader->GetMetadataSize();
  uint64_t num_chunks = buffer_pool_.GetNumChunks(data_size + metadata_size);
  
  // 2. 创建推送 ID
  UniqueID push_id = UniqueID::FromRandom();
  
  // 3. 获取 RPC 客户端
  auto rpc_client = GetRpcClient(node_id);
  
  // 4. 定义 chunk 发送函数
  auto send_chunk_fn = [=](int64_t chunk_index) {
    SendObjectChunk(
        push_id, 
        object_id, 
        node_id, 
        chunk_index, 
        rpc_client,
        /*on_complete=*/[this](const Status &status) {
          HandleSendFinished(object_id, node_id, status);
        },
        chunk_reader,
        from_disk);
  };
  
  // 5. 通过 PushManager 启动推送（带流量控制）
  push_manager_->StartPush(node_id, object_id, num_chunks, send_chunk_fn);
}
```

#### 2.1.4 SendObjectChunk 实现

```cpp
void ObjectManager::SendObjectChunk(
    const UniqueID &push_id,
    const ObjectID &object_id,
    const NodeID &node_id,
    uint64_t chunk_index,
    std::shared_ptr<rpc::ObjectManagerClientInterface> rpc_client,
    std::function<void(const Status &)> on_complete,
    std::shared_ptr<ChunkObjectReader> chunk_reader,
    bool from_disk) {
  
  // 1. 构造 PushRequest
  rpc::PushRequest request;
  request.set_object_id(object_id.Binary());
  request.set_chunk_index(chunk_index);
  request.set_data_size(chunk_reader->GetDataSize());
  request.set_metadata_size(chunk_reader->GetMetadataSize());
  
  // 2. 读取 chunk 数据
  std::string chunk_data;
  Status read_status = chunk_reader->ReadChunk(chunk_index, &chunk_data);
  
  if (!read_status.ok()) {
    on_complete(read_status);
    return;
  }
  
  request.set_data(std::move(chunk_data));
  
  // 3. 记录开始时间
  double start_time = current_time_us();
  
  // 4. 发送 RPC
  rpc_client->Push(
      request,
      [=](const Status &status, const rpc::PushReply &reply) {
        double end_time = current_time_us();
        
        // 5. 记录指标
        if (from_disk) {
          num_bytes_pushed_from_disk_ += chunk_data.size();
        } else {
          num_bytes_pushed_from_plasma_ += chunk_data.size();
        }
        
        // 6. 调用完成回调
        on_complete(status);
        
        // 7. 通知 PushManager 可以发送下一个 chunk
        push_manager_->OnChunkComplete();
      });
}
```

### 2.2 Pull 协议

#### 2.2.1 Pull 协议概述

**Pull 模式**：请求远程节点推送对象

```
请求方                                    持有方
  │                                         │
  ├─> Pull RPC ──────────────────────────────►
  │   {                                     │
  │     object_id: xxx                      │
  │   }                                     │
  │                                         │
  │◄────────────── PullReply ───────────────┤
  │   {status: OK}                          │
  │                                         │
  │   （持有方主动 Push）                   │
  │                                         │
  │◄────────── Push RPC (stream) ───────────┤
  │   {chunk 0 data}                        │
  │◄────────────────────────────────────────┤
  │   {chunk 1 data}                        │
  │◄────────────────────────────────────────┤
  │   ...                                   │
  v                                         v
```

#### 2.2.2 Pull 协议 Protobuf 定义

```protobuf
// 来源: ray/src/ray/protobuf/object_manager.proto

service ObjectManagerService {
  // Pull 对象（请求远程节点推送）
  rpc Pull(PullRequest) returns (PullReply);
}

message PullRequest {
  // 对象 ID
  bytes object_id = 1;
  
  // 请求者节点 ID
  bytes node_id = 2;
}

message PullReply {
  // 状态码
  int32 status = 1;
  
  // 对象是否已在远程节点
  bool object_found = 2;
}
```

#### 2.2.3 Pull 实现流程

```cpp
// 来源: ray/src/ray/object_manager/object_manager.cc

uint64_t ObjectManager::Pull(
    const std::vector<rpc::ObjectReference> &object_refs,
    BundlePriority prio,
    const TaskMetricsKey &task_key) {
  
  // 1. 创建拉取请求
  std::vector<rpc::ObjectReference> objects_to_locate;
  uint64_t request_id = pull_manager_->Pull(
      object_refs, 
      prio, 
      task_key,
      &objects_to_locate);
  
  // 2. 订阅对象位置
  for (const auto &obj_ref : objects_to_locate) {
    ObjectID object_id = ObjectID::FromBinary(obj_ref.object_id());
    rpc::Address owner_address = obj_ref.owner_address();
    
    object_directory_->SubscribeObjectLocations(
        object_directory_pull_callback_id_,
        object_id,
        owner_address,
        [this](const ObjectID &object_id,
               const std::unordered_set<NodeID> &client_ids,
               const std::string &spilled_url,
               const NodeID &spilled_node_id,
               bool pending_creation,
               size_t object_size) {
          // 3. 收到位置信息后通知 PullManager
          pull_manager_->OnLocationChange(
              object_id, 
              client_ids, 
              spilled_url,
              spilled_node_id,
              pending_creation,
              object_size);
        });
  }
  
  return request_id;
}

// PullManager 尝试拉取对象
void PullManager::TryToMakeObjectLocal(const ObjectID &object_id) {
  auto it = object_pull_requests_.find(object_id);
  if (it == object_pull_requests_.end()) {
    return;
  }
  
  auto &request = it->second;
  
  // 1. 如果对象已溢出到磁盘，恢复它
  if (!request.spilled_url.empty()) {
    restore_spilled_object_(
        object_id, 
        request.object_size,
        request.spilled_url,
        [](const Status &status) {
          // 恢复完成回调
        });
    return;
  }
  
  // 2. 如果对象在远程节点，拉取它
  if (!request.client_locations.empty()) {
    PullFromRandomLocation(object_id);
  }
}

bool PullManager::PullFromRandomLocation(const ObjectID &object_id) {
  auto it = object_pull_requests_.find(object_id);
  if (it == object_pull_requests_.end()) {
    return false;
  }
  
  auto &request = it->second;
  if (request.client_locations.empty()) {
    return false;
  }
  
  // 1. 随机选择一个位置
  std::uniform_int_distribution<> dist(0, request.client_locations.size() - 1);
  int index = dist(gen_);
  NodeID node_id = request.client_locations[index];
  
  // 2. 发送 Pull 请求
  send_pull_request_(object_id, node_id);
  
  // 3. 更新重试时间
  UpdateRetryTimer(request, object_id);
  
  return true;
}
```

#### 2.2.4 HandlePull 实现（接收方）

```cpp
// 来源: ray/src/ray/object_manager/object_manager.cc

void ObjectManager::HandlePull(
    rpc::PullRequest request,
    rpc::PullReply *reply,
    rpc::SendReplyCallback send_reply_callback) {
  
  ObjectID object_id = ObjectID::FromBinary(request.object_id());
  NodeID node_id = NodeID::FromBinary(request.node_id());
  
  // 1. 检查对象是否在本地
  if (local_objects_.count(object_id) == 0) {
    reply->set_object_found(false);
    send_reply_callback(Status::OK(), nullptr, nullptr);
    return;
  }
  
  // 2. 对象存在，准备推送
  reply->set_object_found(true);
  send_reply_callback(Status::OK(), nullptr, nullptr);
  
  // 3. 主动推送对象到请求方
  Push(object_id, node_id);
}
```

### 2.3 分块传输机制

#### 2.3.1 为什么需要分块传输？

**原因**:
1. **并行传输**: 多个小块可以并行发送，提高吞吐量
2. **流量控制**: 限制飞行中的 chunks 数量，避免接收方过载
3. **失败重试**: 单个 chunk 失败只需重传该 chunk，而非整个对象
4. **降低延迟**: 接收方可以在接收完整对象前就开始处理已到达的 chunks

#### 2.3.2 分块参数配置

```cpp
// 来源: ray/src/ray/object_manager/object_manager.h

struct ObjectManagerConfig {
  /// Object chunk size（默认 64KB）
  uint64_t object_chunk_size = 64 * 1024;
  
  /// Max bytes in flight（默认 100MB）
  uint64_t max_bytes_in_flight = 100 * 1024 * 1024;
  
  /// Push timeout（推送超时时间）
  int push_timeout_ms = 60000;
  
  /// Pull timeout（拉取超时时间）
  unsigned int pull_timeout_ms = 60000;
};
```

#### 2.3.3 Chunk 数量计算

```cpp
// 来源: ray/src/ray/object_manager/object_buffer_pool.cc

uint64_t ObjectBufferPool::GetNumChunks(uint64_t data_size) const {
  // 计算需要多少个 chunks
  // chunk_size 默认 64KB
  return (data_size + default_chunk_size_ - 1) / default_chunk_size_;
}

// 示例：
// 对象大小 1MB：GetNumChunks(1048576) = 16 chunks
// 对象大小 100KB：GetNumChunks(102400) = 2 chunks
// 对象大小 32KB：GetNumChunks(32768) = 1 chunk
```

#### 2.3.4 Chunk 读取实现

```cpp
// 来源: ray/src/ray/object_manager/chunk_object_reader.h

class ChunkObjectReader {
 public:
  virtual ~ChunkObjectReader() = default;
  
  /// 获取对象数据大小
  virtual uint64_t GetDataSize() const = 0;
  
  /// 获取元数据大小
  virtual uint64_t GetMetadataSize() const = 0;
  
  /// 读取指定 chunk
  virtual Status ReadChunk(uint64_t chunk_index, std::string *data) = 0;
};

// 从内存读取
class MemoryObjectReader : public ChunkObjectReader {
 public:
  Status ReadChunk(uint64_t chunk_index, std::string *data) override {
    // 1. 计算 chunk 在对象中的偏移
    uint64_t offset = chunk_index * chunk_size_;
    
    // 2. 计算 chunk 大小
    uint64_t total_size = data_size_ + metadata_size_;
    uint64_t chunk_length = std::min(chunk_size_, total_size - offset);
    
    // 3. 从共享内存拷贝数据
    data->assign(
        reinterpret_cast<const char*>(object_data_) + offset,
        chunk_length);
    
    return Status::OK();
  }
  
 private:
  const uint8_t *object_data_;  // 指向共享内存的指针
  uint64_t data_size_;
  uint64_t metadata_size_;
  uint64_t chunk_size_;
};
```

#### 2.3.5 Chunk 写入实现

```cpp
// 来源: ray/src/ray/object_manager/object_buffer_pool.cc

void ObjectBufferPool::WriteChunk(
    const ObjectID &object_id,
    uint64_t data_size,
    uint64_t metadata_size,
    uint64_t chunk_index,
    const std::string &data) {
  
  absl::MutexLock lock(&pool_mutex_);
  
  // 1. 获取对象的 buffer 状态
  auto it = create_buffer_state_.find(object_id);
  if (it == create_buffer_state_.end()) {
    RAY_LOG(ERROR) << "Object not found: " << object_id;
    return;
  }
  
  auto &buffer_state = it->second;
  auto &chunk_info = buffer_state.chunk_info_[chunk_index];
  
  // 2. 检查 chunk 状态
  if (buffer_state.chunk_state_[chunk_index] != CreateChunkState::REFERENCED) {
    RAY_LOG(ERROR) << "Invalid chunk state";
    return;
  }
  
  // 3. 写入数据到共享内存
  std::memcpy(chunk_info.data_, data.data(), data.size());
  
  // 4. 标记 chunk 为已密封
  buffer_state.chunk_state_[chunk_index] = CreateChunkState::SEALED;
  buffer_state.num_seals_remaining_--;
  
  // 5. 如果所有 chunks 都已写入，Seal 对象
  if (buffer_state.num_seals_remaining_ == 0) {
    store_client_->Seal(object_id);
    
    // 清理 buffer 状态
    create_buffer_state_.erase(object_id);
    
    RAY_LOG(DEBUG) << "Object sealed: " << object_id;
  }
}
```

---

## 3. 对象位置追踪

### 3.1 Object Directory 概述

**Object Directory** 负责追踪对象在集群中的位置。

#### 3.1.1 Object Directory 接口

```cpp
// 来源: ray/src/ray/object_manager/object_directory.h

class IObjectDirectory {
 public:
  /// 订阅对象位置
  virtual Status SubscribeObjectLocations(
      const UniqueID &callback_id,
      const ObjectID &object_id,
      const rpc::Address &owner_address,
      const OnLocationsFound &callback) = 0;
  
  /// 取消订阅
  virtual Status UnsubscribeObjectLocations(
      const UniqueID &callback_id,
      const ObjectID &object_id) = 0;
  
  /// 报告对象添加
  virtual void ReportObjectAdded(
      const ObjectID &object_id,
      const NodeID &node_id,
      const ObjectInfo &object_info) = 0;
  
  /// 报告对象移除
  virtual void ReportObjectRemoved(
      const ObjectID &object_id,
      const NodeID &node_id,
      const ObjectInfo &object_info) = 0;
  
  /// 报告对象溢出
  virtual void ReportObjectSpilled(
      const ObjectID &object_id,
      const NodeID &node_id,
      const rpc::Address &owner_address,
      const std::string &spilled_url,
      const ObjectID &generator_id,
      const bool spilled_to_local_storage) = 0;
  
  /// 处理节点移除
  virtual void HandleNodeRemoved(const NodeID &node_id) = 0;
};
```

### 3.2 Ownership-Based Object Directory

#### 3.2.1 所有权模型

**核心思想**: 每个对象都有一个 Owner（创建者），Owner 负责追踪对象的所有副本位置。

```
┌─────────────────────────────────────────────────────────────────┐
│                   Ownership-Based 模型                          │
│                                                                 │
│  对象创建                                                        │
│    │                                                            │
│    v                                                            │
│  ┌─────────────┐                                               │
│  │   Owner     │  <───┐                                        │
│  │ Worker/Task │      │                                        │
│  │             │      │ 拥有对象                               │
│  │  locations: │      │                                        │
│  │  {obj_123:  │      │                                        │
│  │   [node-1,  │◄─────┘                                        │
│  │    node-2,  │                                               │
│  │    node-3]} │                                               │
│  └─────────────┘                                               │
│         ▲                                                      │
│         │                                                      │
│         │ UpdateObjectLocationBatch RPC                       │
│         │                                                      │
│    ┌────┴──────┬──────────┬──────────┐                       │
│    │           │          │          │                        │
│  node-1      node-2    node-3     node-4                      │
│  [对象在]    [对象在]  [对象在]   [需要对象]                   │
│    │           │          │          │                        │
│    └───────────┴──────────┴──────────┘                        │
│                                       │                        │
│                                       │ Subscribe + Pull       │
│                                       v                        │
│                                  获取位置并拉取                 │
└─────────────────────────────────────────────────────────────────┘
```

#### 3.2.2 位置更新流程

```
Node-1 创建对象                     Owner Worker
  │                                      │
  ├─> 对象写入 Plasma Store              │
  │                                      │
  ├─> ObjectManager::HandleObjectAdded() │
  │                                      │
  ├─> ObjectDirectory::ReportObjectAdded()
  │                                      │
  └─> UpdateObjectLocationBatch RPC ──────►
      {                                  │
        object_id: obj_123,              │
        node_id: node-1,                 │
        object_size: 1048576             │
      }                                  │
                                         │
                                         v
                                ┌────────────────────┐
                                │ Owner 更新位置表   │
                                │ locations[obj_123] │
                                │   = [node-1]       │
                                └────────────────────┘
                                         │
                                         v
                                ┌────────────────────┐
                                │ 发布位置变更事件   │
                                │ (Pub/Sub)          │
                                └────────────────────┘
                                         │
                                         v
                                  所有订阅者收到通知
```

#### 3.2.3 位置订阅流程

```
Node-2 需要对象                         Owner Worker
  │                                           │
  ├─> ObjectManager::Pull(obj_123)           │
  │                                           │
  ├─> ObjectDirectory::SubscribeObjectLocations()
  │                                           │
  └─> Pub/Sub Subscribe ───────────────────────►
      {                                       │
        object_id: obj_123,                   │
        callback_id: xxx                      │
      }                                       │
                                              │
                                              v
                                     ┌─────────────────┐
                                     │ Owner 返回位置  │
                                     │ [node-1]        │
                                     └─────────────────┘
                                              │
                                              v
                                     通过 Pub/Sub 推送
                                              │
                                              v
Node-2 收到位置 ◄─────────────────────────────┘
  │
  ├─> OnLocationChange(obj_123, [node-1])
  │
  └─> Pull from node-1
```

#### 3.2.4 批量位置更新实现

```cpp
// 来源: ray/src/ray/object_manager/ownership_object_directory.cc

void OwnershipBasedObjectDirectory::ReportObjectAdded(
    const ObjectID &object_id,
    const NodeID &node_id,
    const ObjectInfo &object_info) {
  
  const WorkerID owner_worker_id = 
      WorkerID::FromBinary(object_info.owner_worker_id);
  
  // 1. 构造位置更新
  rpc::ObjectLocationUpdate update;
  update.set_object_id(object_id.Binary());
  update.add_node_ids(node_id.Binary());
  update.set_object_size(object_info.data_size + object_info.metadata_size);
  
  // 2. 加入批量更新缓冲区
  auto &[queue, updates_map] = location_buffers_[owner_worker_id];
  
  // 如果是新对象，加入队列（FIFO）
  if (updates_map.find(object_id) == updates_map.end()) {
    queue.push_back(object_id);
  }
  
  // 更新或添加到 map
  updates_map[object_id] = update;
  
  // 3. 如果需要，发送批量更新
  SendObjectLocationUpdateBatchIfNeeded(
      owner_worker_id, 
      node_id,
      object_info.owner_address);
}

void OwnershipBasedObjectDirectory::SendObjectLocationUpdateBatchIfNeeded(
    const WorkerID &worker_id,
    const NodeID &node_id,
    const rpc::Address &owner_address) {
  
  // 1. 检查是否已有飞行中的请求（背压控制）
  if (in_flight_requests_.count(worker_id) > 0) {
    return;  // 等待当前请求完成
  }
  
  auto &[queue, updates_map] = location_buffers_[worker_id];
  
  // 2. 检查是否有待发送的更新
  if (queue.empty()) {
    return;
  }
  
  // 3. 构造批量更新请求
  rpc::UpdateObjectLocationBatchRequest request;
  request.set_node_id(node_id.Binary());
  
  int count = 0;
  while (!queue.empty() && count < kMaxObjectReportBatchSize) {
    ObjectID object_id = queue.front();
    queue.pop_front();
    
    auto it = updates_map.find(object_id);
    if (it != updates_map.end()) {
      *request.add_object_location_updates() = it->second;
      updates_map.erase(it);
      count++;
    }
  }
  
  // 4. 标记为飞行中
  in_flight_requests_.insert(worker_id);
  
  // 5. 发送 RPC
  auto client = GetClient(owner_address);
  client->UpdateObjectLocationBatch(
      request,
      [this, worker_id](
          const Status &status,
          const rpc::UpdateObjectLocationBatchReply &reply) {
        
        // 6. 清除飞行中标记
        in_flight_requests_.erase(worker_id);
        
        // 7. 如果还有待发送的，继续发送
        if (!location_buffers_[worker_id].first.empty()) {
          SendObjectLocationUpdateBatchIfNeeded(...);
        }
      });
}
```

### 3.3 对象位置状态机

```
┌──────────────────────────────────────────────────────────────┐
│                   对象位置状态机                             │
│                                                              │
│   ┌──────────┐                                              │
│   │ UNKNOWN  │  (对象位置未知)                              │
│   └────┬─────┘                                              │
│        │                                                    │
│        │ Subscribe                                          │
│        v                                                    │
│   ┌──────────┐                                              │
│   │SUBSCRIBING (订阅中，等待位置信息)                        │
│   └────┬─────┘                                              │
│        │                                                    │
│        │ OnLocationChange (empty locations)                │
│        v                                                    │
│   ┌──────────┐                                              │
│   │ PENDING  │  (对象正在创建，暂无位置)                     │
│   └────┬─────┘                                              │
│        │                                                    │
│        │ OnLocationChange (with locations)                 │
│        v                                                    │
│   ┌──────────┐                                              │
│   │ AVAILABLE│  (对象在某些节点可用)                        │
│   └────┬─────┘                                              │
│        │                                                    │
│        │ OnLocationChange (spilled_url)                    │
│        v                                                    │
│   ┌──────────┐                                              │
│   │ SPILLED  │  (对象已溢出到磁盘/云)                       │
│   └────┬─────┘                                              │
│        │                                                    │
│        │ OnLocationChange (empty + not pending)            │
│        v                                                    │
│   ┌──────────┐                                              │
│   │  LOST    │  (对象丢失，所有副本都不可用)                 │
│   └──────────┘                                              │
└──────────────────────────────────────────────────────────────┘
```

---

## 4. 对象生命周期管理

### 4.1 对象创建 (Create)

#### 4.1.1 Plasma Store 创建对象

```cpp
// 来源: ray/src/ray/object_manager/plasma/store.cc

Status PlasmaStore::CreateObject(
    const ObjectID &object_id,
    int64_t data_size,
    int64_t metadata_size,
    const plasma::flatbuf::ObjectSource source,
    PlasmaObject *result) {
  
  // 1. 检查对象是否已存在
  if (object_table_.count(object_id) > 0) {
    return Status::ObjectExists("Object already exists");
  }
  
  // 2. 计算总大小
  int64_t total_size = data_size + metadata_size + sizeof(PlasmaObjectHeader);
  
  // 3. 分配共享内存
  uint8_t *pointer = allocator_->Allocate(total_size, &result->fallback_allocated);
  
  if (pointer == nullptr) {
    // 内存不足，触发溢出
    TriggerObjectSpilling();
    return Status::ObjectStoreFull("Out of memory");
  }
  
  // 4. 初始化对象头
  PlasmaObjectHeader *header = reinterpret_cast<PlasmaObjectHeader*>(pointer);
  header->Init();
  header->version = 0;
  header->is_sealed = false;
  
  // 5. 创建 LocalObject
  auto local_object = std::make_unique<LocalObject>();
  local_object->object_id = object_id;
  local_object->data_size = data_size;
  local_object->metadata_size = metadata_size;
  local_object->data = pointer + sizeof(PlasmaObjectHeader);
  local_object->metadata = local_object->data + data_size;
  local_object->state = ObjectState::UNSEALED;
  local_object->create_time = std::chrono::system_clock::now();
  
  // 6. 添加到对象表
  object_table_[object_id] = std::move(local_object);
  
  // 7. 返回对象指针
  result->handle.store_fd = fd_;
  result->handle.mmap_size = total_size;
  result->data_offset = pointer - mmap_base_;
  result->data_size = data_size;
  result->metadata_offset = result->data_offset + data_size;
  result->metadata_size = metadata_size;
  
  return Status::OK();
}
```

### 4.2 对象密封 (Seal)

#### 4.2.1 Seal 的作用

**Seal** 表示对象已写入完成，不可再修改，可以被其他进程读取。

```cpp
// 来源: ray/src/ray/object_manager/plasma/store.cc

Status PlasmaStore::SealObject(const ObjectID &object_id) {
  // 1. 查找对象
  auto it = object_table_.find(object_id);
  if (it == object_table_.end()) {
    return Status::ObjectNotFound("Object not found");
  }
  
  auto &local_object = it->second;
  
  // 2. 检查状态
  if (local_object->state == ObjectState::SEALED) {
    return Status::OK();  // 已经 sealed
  }
  
  if (local_object->state != ObjectState::UNSEALED) {
    return Status::Invalid("Object is not in UNSEALED state");
  }
  
  // 3. 更新对象状态
  local_object->state = ObjectState::SEALED;
  
  // 4. 更新对象头
  PlasmaObjectHeader *header = GetObjectHeader(local_object.get());
  header->is_sealed = true;
  header->version = 1;
  
  // 5. 触发对象添加回调
  add_object_callback_(ObjectInfo{
      .object_id = object_id,
      .data_size = local_object->data_size,
      .metadata_size = local_object->metadata_size,
      // ... 其他字段
  });
  
  // 6. 通知等待的 Get 请求
  NotifyWaiters(object_id);
  
  return Status::OK();
}
```

### 4.3 对象 Pin (防止驱逐)

#### 4.3.1 Pin 机制

**Pin** 用于防止对象被 Plasma Store 驱逐或溢出。

```cpp
// 来源: ray/src/ray/raylet/local_object_manager.cc

void LocalObjectManager::PinObjectsAndWaitForFree(
    const std::vector<ObjectID> &object_ids,
    std::vector<std::unique_ptr<RayObject>> &&objects,
    const rpc::Address &owner_address,
    const ObjectID &generator_id) {
  
  for (size_t i = 0; i < object_ids.size(); i++) {
    const auto &object_id = object_ids[i];
    auto &object = objects[i];
    
    // 1. 记录 pinned 对象
    auto [it, inserted] = pinned_objects_.emplace(
        object_id, 
        std::make_unique<PinnedObject>());
    
    if (!inserted) {
      // 对象已 pinned
      continue;
    }
    
    auto &pinned = it->second;
    pinned->object = std::move(object);
    pinned->owner_address = owner_address;
    pinned->generator_id = generator_id;
    
    // 2. 订阅 owner 的释放通知
    core_worker_subscriber_->SubscribeWaitForObjectRefRemoved(
        object_id,
        owner_address,
        [this, object_id](const Status &status) {
          // 3. Owner 允许释放时的回调
          OnObjectRefRemoved(object_id);
        });
    
    // 4. 向 owner 报告对象位置
    object_directory_->ReportObjectAdded(
        object_id,
        self_node_id_,
        pinned->object->GetObjectInfo());
  }
}
```

### 4.4 对象 Unpin (允许驱逐)

```cpp
void LocalObjectManager::OnObjectRefRemoved(const ObjectID &object_id) {
  // 1. 查找 pinned 对象
  auto it = pinned_objects_.find(object_id);
  if (it == pinned_objects_.end()) {
    return;
  }
  
  // 2. 移除 pin
  pinned_objects_.erase(it);
  
  // 3. 对象现在可以被驱逐或溢出
  RAY_LOG(DEBUG) << "Object unpinned: " << object_id;
}
```

### 4.5 对象溢出 (Spill)

#### 4.5.1 Spill 触发条件

```
触发条件:
1. Plasma Store 内存不足
2. Create 新对象失败
3. 触发 spill_objects_callback
```

#### 4.5.2 Spill 流程

```
LocalObjectManager                          IO Worker Pool
  │                                               │
  ├─> SpillObjectUptoMaxThroughput()             │
  │                                               │
  ├─> 选择可溢出的对象                            │
  │   - is_plasma_object_spillable_()            │
  │   - 优先选择大对象                            │
  │                                               │
  ├─> PopSpillWorker() ─────────────────────────────►
  │                                               │
  │◄──────────────────── worker ──────────────────┤
  │                                               │
  ├─> SpilledObjectReader::ReadObject()          │
  │   - 从 Plasma Store 读取对象                  │
  │                                               │
  ├─> 写入外部存储                                 │
  │   - 本地磁盘: /path/to/spill/{object_id}     │
  │   - 云存储: s3://bucket/spill/{object_id}    │
  │                                               │
  ├─> 获取 spilled_url                            │
  │                                               │
  ├─> ObjectDirectory::ReportObjectSpilled()     │
  │   - 通知 owner 对象已溢出                     │
  │                                               │
  ├─> store_client_.Delete(object_id)            │
  │   - 从 Plasma Store 删除对象                  │
  │                                               │
  └─> PushSpillWorker(worker) ──────────────────────►
      归还 IO Worker                              │
```

### 4.6 对象恢复 (Restore)

#### 4.6.1 Restore 流程

```
LocalObjectManager                          IO Worker Pool
  │                                               │
  ├─> AsyncRestoreSpilledObject()                │
  │   (object_id, spilled_url)                   │
  │                                               │
  ├─> PopRestoreWorker() ────────────────────────────►
  │                                               │
  │◄──────────────────── worker ──────────────────┤
  │                                               │
  ├─> 从外部存储读取对象                           │
  │   - 本地磁盘: /path/to/spill/{object_id}     │
  │   - 云存储: s3://bucket/spill/{object_id}    │
  │                                               │
  ├─> store_client_.Create(object_id, size)      │
  │   - 在 Plasma Store 创建新对象                │
  │                                               │
  ├─> 写入对象数据到 Plasma Store                  │
  │                                               │
  ├─> store_client_.Seal(object_id)              │
  │   - Seal 对象                                 │
  │                                               │
  ├─> ObjectDirectory::ReportObjectAdded()       │
  │   - 通知 owner 对象已恢复                     │
  │                                               │
  ├─> 删除磁盘文件 (可选)                          │
  │                                               │
  └─> PushRestoreWorker(worker) ─────────────────────►
      归还 IO Worker                              │
```

### 4.7 对象删除 (Delete)

```cpp
// 来源: ray/src/ray/object_manager/object_manager.cc

void ObjectManager::FreeObjects(
    const std::vector<ObjectID> &object_ids,
    bool local_only) {
  
  if (local_only) {
    // 1. 只在本地删除
    for (const auto &object_id : object_ids) {
      buffer_pool_.FreeObjects({object_id});
      local_objects_.erase(object_id);
    }
  } else {
    // 2. 广播到所有节点删除
    SpreadFreeObjectsRequest(object_ids, GetAllRpcClients());
    
    // 3. 本地也删除
    FreeObjects(object_ids, /*local_only=*/true);
  }
}

void ObjectManager::SpreadFreeObjectsRequest(
    const std::vector<ObjectID> &object_ids,
    const std::vector<std::pair<NodeID, RpcClientPtr>> &rpc_clients) {
  
  // 构造请求
  rpc::FreeObjectsRequest request;
  for (const auto &object_id : object_ids) {
    request.add_object_ids(object_id.Binary());
  }
  
  // 向所有节点发送
  for (const auto &[node_id, client] : rpc_clients) {
    client->FreeObjects(
        request,
        [](const Status &status, const rpc::FreeObjectsReply &reply) {
          // 回调
        });
  }
}
```

---

## 5. 流量控制和优化

### 5.1 PushManager 流量控制

#### 5.1.1 为什么需要流量控制？

**问题**：
1. 接收方内存不足时无法接收对象
2. 大量并发推送导致网络拥塞
3. 单个推送占用过多带宽影响其他传输

**解决方案**：
- 限制 **飞行中的字节数** (`max_bytes_in_flight`)
- 限制 **飞行中的 chunks 数量** (`max_chunks_in_flight`)
- 按 **节点** 进行流量控制

#### 5.1.2 PushManager 数据结构

```cpp
// 来源: ray/src/ray/object_manager/push_manager.h

class PushManager {
 public:
  void StartPush(
      const NodeID &node_id,
      const ObjectID &object_id,
      int64_t num_chunks,
      std::function<void(int64_t)> send_chunk_fn);
  
  void OnChunkComplete();
  
 private:
  /// 每个节点的推送状态
  struct NodePushState {
    /// 飞行中的字节数
    int64_t bytes_in_flight = 0;
    
    /// 飞行中的 chunks 数量
    int64_t chunks_in_flight = 0;
    
    /// 待发送的 chunks 队列
    std::deque<ChunkEntry> chunks_to_send;
  };
  
  /// 飞行中的 chunk 信息
  struct ChunkEntry {
    ObjectID object_id;
    int64_t chunk_index;
    int64_t chunk_size;
    std::function<void(int64_t)> send_fn;
  };
  
  /// 每个节点的状态 map
  absl::flat_hash_map<NodeID, NodePushState> node_push_states_;
  
  /// 配置：最大飞行字节数
  const int64_t max_bytes_in_flight_;
  
  /// 配置：最大飞行 chunks 数
  const int64_t max_chunks_in_flight_;
};
```

#### 5.1.3 StartPush 实现

```cpp
void PushManager::StartPush(
    const NodeID &node_id,
    const ObjectID &object_id,
    int64_t num_chunks,
    std::function<void(int64_t)> send_chunk_fn) {
  
  // 1. 获取节点状态
  auto &node_state = node_push_states_[node_id];
  
  // 2. 将所有 chunks 加入队列
  for (int64_t i = 0; i < num_chunks; i++) {
    ChunkEntry entry;
    entry.object_id = object_id;
    entry.chunk_index = i;
    entry.chunk_size = chunk_size_;
    entry.send_fn = send_chunk_fn;
    
    node_state.chunks_to_send.push_back(entry);
  }
  
  // 3. 尽可能发送 chunks（受流量控制限制）
  SendNextChunks(node_id);
}
```

#### 5.1.4 SendNextChunks 实现（流量控制核心）

```cpp
void PushManager::SendNextChunks(const NodeID &node_id) {
  auto &node_state = node_push_states_[node_id];
  
  // 1. 检查流量控制条件
  while (!node_state.chunks_to_send.empty()) {
    // 1a. 检查是否超过飞行字节数限制
    if (node_state.bytes_in_flight >= max_bytes_in_flight_) {
      RAY_LOG(DEBUG) << "Max bytes in flight reached for node: " << node_id;
      break;
    }
    
    // 1b. 检查是否超过飞行 chunks 数限制
    if (node_state.chunks_in_flight >= max_chunks_in_flight_) {
      RAY_LOG(DEBUG) << "Max chunks in flight reached for node: " << node_id;
      break;
    }
    
    // 2. 取出下一个 chunk
    ChunkEntry chunk = node_state.chunks_to_send.front();
    node_state.chunks_to_send.pop_front();
    
    // 3. 更新飞行中统计
    node_state.bytes_in_flight += chunk.chunk_size;
    node_state.chunks_in_flight += 1;
    
    // 4. 发送 chunk
    chunk.send_fn(chunk.chunk_index);
  }
}
```

#### 5.1.5 OnChunkComplete 实现（背压释放）

```cpp
void PushManager::OnChunkComplete() {
  // 1. 减少飞行中统计
  node_state.bytes_in_flight -= chunk_size;
  node_state.chunks_in_flight -= 1;
  
  // 2. 尝试发送下一批 chunks
  SendNextChunks(node_id);
}
```

### 5.2 PullManager 优先级调度

#### 5.2.1 Pull 请求优先级

Ray 根据任务紧急程度为 Pull 请求分配优先级：

```cpp
// 来源: ray/src/ray/common/scheduling/scheduling_ids.h

enum class BundlePriority {
  /// 最高优先级：GET_REQUEST（用户调用 ray.get）
  GET_REQUEST = 0,
  
  /// 高优先级：TASK_ARGS（任务参数）
  TASK_ARGS = 1,
  
  /// 中优先级：PLACEMENT_GROUP（PlacementGroup 创建）
  PLACEMENT_GROUP = 2,
  
  /// 低优先级：NORMAL（普通任务依赖）
  NORMAL = 3,
  
  /// 最低优先级：RETRY（重试）
  RETRY = 4
};
```

#### 5.2.2 PullManager 优先级队列

```cpp
// 来源: ray/src/ray/object_manager/pull_manager.h

class PullManager {
 private:
  /// 按优先级组织的 Pull 请求
  struct PullRequest {
    ObjectID object_id;
    BundlePriority priority;
    std::unordered_set<NodeID> client_locations;
    std::string spilled_url;
    NodeID spilled_node_id;
    size_t object_size;
    int num_retries;
    
    // 重试计时器
    std::shared_ptr<boost::asio::deadline_timer> retry_timer;
  };
  
  /// 所有 Pull 请求
  absl::flat_hash_map<ObjectID, PullRequest> object_pull_requests_;
  
  /// 按优先级排序的待处理队列
  std::priority_queue<
      std::pair<BundlePriority, ObjectID>,
      std::vector<std::pair<BundlePriority, ObjectID>>,
      std::greater<std::pair<BundlePriority, ObjectID>>
  > pull_request_queue_;
};
```

#### 5.2.3 优先级调度实现

```cpp
void PullManager::Tick() {
  // 1. 检查是否还有容量拉取对象
  if (IsAtCapacity()) {
    return;  // 内存不足，等待
  }
  
  // 2. 从优先级队列取出最高优先级的请求
  while (!pull_request_queue_.empty() && !IsAtCapacity()) {
    auto [priority, object_id] = pull_request_queue_.top();
    pull_request_queue_.pop();
    
    // 3. 检查请求是否仍然有效
    auto it = object_pull_requests_.find(object_id);
    if (it == object_pull_requests_.end()) {
      continue;  // 请求已取消
    }
    
    // 4. 尝试拉取对象
    TryToMakeObjectLocal(object_id);
  }
}
```

### 5.3 内存容量感知调度

#### 5.3.1 IsAtCapacity 检查

```cpp
// 来源: ray/src/ray/object_manager/pull_manager.cc

bool PullManager::IsAtCapacity() const {
  // 1. 检查 Plasma Store 使用率
  int64_t used_memory = get_plasma_bytes_used_();
  int64_t total_memory = get_plasma_bytes_capacity_();
  
  double usage_ratio = static_cast<double>(used_memory) / total_memory;
  
  // 2. 如果使用率超过阈值，停止拉取
  if (usage_ratio >= kMaxMemoryUsageRatioForPull) {
    RAY_LOG(DEBUG) << "Object store at capacity: " 
                   << usage_ratio * 100 << "%";
    return true;
  }
  
  // 3. 检查飞行中的字节数
  int64_t bytes_in_flight = num_bytes_being_pulled_;
  if (bytes_in_flight >= max_bytes_being_pulled_) {
    RAY_LOG(DEBUG) << "Max bytes being pulled reached: " << bytes_in_flight;
    return true;
  }
  
  return false;
}

// 配置
constexpr double kMaxMemoryUsageRatioForPull = 0.95;  // 95%
```

#### 5.3.2 动态调整拉取速率

```cpp
void PullManager::UpdateBytesBeingPulled(const ObjectID &object_id, int64_t delta) {
  num_bytes_being_pulled_ += delta;
  
  // 如果拉取速率下降，尝试拉取更多对象
  if (delta < 0) {
    // 触发下一轮拉取
    SchedulePull();
  }
}
```

### 5.4 传输去重

#### 5.4.1 为什么需要去重？

**场景**：多个任务同时需要同一个对象，可能触发重复 Pull。

**解决方案**：
- 在 **PullManager** 中合并相同对象的 Pull 请求
- 在 **PushManager** 中检测重复 Push，跳过已在传输中的对象

#### 5.4.2 Pull 去重实现

```cpp
uint64_t PullManager::Pull(
    const std::vector<rpc::ObjectReference> &object_refs,
    BundlePriority prio) {
  
  uint64_t request_id = NextRequestID();
  
  for (const auto &ref : object_refs) {
    ObjectID object_id = ObjectID::FromBinary(ref.object_id());
    
    // 1. 检查是否已有 Pull 请求
    auto it = object_pull_requests_.find(object_id);
    
    if (it != object_pull_requests_.end()) {
      // 2. 合并请求：更新优先级（取最高）
      it->second.priority = std::min(it->second.priority, prio);
      
      RAY_LOG(DEBUG) << "Pull request merged for " << object_id;
      continue;
    }
    
    // 3. 创建新请求
    PullRequest request;
    request.object_id = object_id;
    request.priority = prio;
    
    object_pull_requests_[object_id] = request;
    pull_request_queue_.push({prio, object_id});
  }
  
  return request_id;
}
```

#### 5.4.3 Push 去重实现

```cpp
bool ObjectManager::ShouldSkipPush(
    const ObjectID &object_id,
    const NodeID &node_id) {
  
  // 1. 检查是否已在推送中
  auto push_key = std::make_pair(object_id, node_id);
  if (ongoing_pushes_.count(push_key) > 0) {
    RAY_LOG(DEBUG) << "Push already in progress: " << object_id;
    return true;
  }
  
  // 2. 标记为推送中
  ongoing_pushes_.insert(push_key);
  
  return false;
}
```

---

## 6. 传输性能分析

### 6.1 关键性能指标

| 指标 | 说明 | 获取方式 |
|------|------|---------|
| **传输吞吐量** | MB/s，网络利用率 | `num_bytes_pushed_ / elapsed_time` |
| **传输延迟** | 对象从请求到可用的时间 | `object_available_time - pull_request_time` |
| **Chunk 大小** | 默认 64KB，影响延迟和吞吐量平衡 | 配置参数 |
| **飞行中字节数** | 当前正在传输的数据量 | `bytes_in_flight` |
| **内存利用率** | Plasma Store 使用率 | `used / capacity` |
| **溢出速率** | 对象溢出到磁盘的速度 | `spilled_bytes / time` |

### 6.2 传输性能瓶颈

#### 6.2.1 网络带宽瓶颈

**现象**：
- 传输吞吐量接近网络带宽上限
- 多个节点同时传输时速度下降

**优化**：
```cpp
// 增加 chunk 大小，减少 RPC 开销
object_manager_config.object_chunk_size = 256 * 1024;  // 256KB

// 增加飞行中字节数，提高并发度
object_manager_config.max_bytes_in_flight = 500 * 1024 * 1024;  // 500MB
```

#### 6.2.2 内存瓶颈

**现象**：
- Plasma Store 使用率接近 100%
- 频繁触发对象溢出
- Pull 请求被阻塞

**优化**：
```python
# 增加 Plasma Store 容量
ray.init(object_store_memory=10 * 1024 * 1024 * 1024)  # 10GB

# 启用对象溢出
ray.init(
    object_store_memory=5 * 1024 * 1024 * 1024,
    _system_config={
        "object_spilling_config": json.dumps({
            "type": "filesystem",
            "params": {"directory_path": "/tmp/ray_spill"}
        })
    }
)
```

#### 6.2.3 小对象传输开销

**现象**：
- 传输大量小对象时吞吐量低
- RPC 开销占比高

**优化**：
- 批量传输多个小对象（未来特性）
- 减少 chunk 大小以降低延迟

```cpp
// 对于小对象，使用更小的 chunk
if (object_size < 64 * 1024) {
  chunk_size = 16 * 1024;  // 16KB
}
```

### 6.3 传输指标收集

```cpp
// 来源: ray/src/ray/object_manager/object_manager.cc

void ObjectManager::RecordMetrics() {
  // 1. Push 指标
  stats::OutboundHeartbeatSizeKB.Record(
      num_bytes_pushed_ / 1024.0,
      {{stats::ValueTypeKey, "plasma"}, {stats::NodeAddressKey, node_id_}});
  
  stats::OutboundHeartbeatSizeKB.Record(
      num_bytes_pushed_from_disk_ / 1024.0,
      {{stats::ValueTypeKey, "disk"}, {stats::NodeAddressKey, node_id_}});
  
  // 2. Pull 指标
  stats::InboundHeartbeatSizeKB.Record(
      num_bytes_received_ / 1024.0,
      {{stats::NodeAddressKey, node_id_}});
  
  // 3. Spill/Restore 指标
  stats::ObjectStoreAvailableMemory.Record(
      get_available_memory_(),
      {{stats::NodeAddressKey, node_id_}});
  
  stats::ObjectStoreUsedMemory.Record(
      get_used_memory_(),
      {{stats::NodeAddressKey, node_id_}});
  
  stats::NumObjectSpilled.Record(
      num_objects_spilled_,
      {{stats::NodeAddressKey, node_id_}});
  
  stats::NumObjectRestored.Record(
      num_objects_restored_,
      {{stats::NodeAddressKey, node_id_}});
}
```

---

## 7. 实战示例

### 7.1 基本对象传输示例

```python
import ray
import numpy as np

ray.init(address="auto")

# 节点 1：创建对象
@ray.remote
def create_large_array():
    # 创建 1GB 数组
    arr = np.random.rand(125_000_000)  # 1GB
    return arr

# 创建对象（在某个节点）
obj_ref = create_large_array.remote()

# 节点 2：访问对象（触发 Pull）
@ray.remote
def process_array(arr):
    print(f"Received array of size: {arr.nbytes / 1024 / 1024:.2f} MB")
    return arr.sum()

# 这会触发对象传输
result = ray.get(process_array.remote(obj_ref))
print(f"Result: {result}")
```

### 7.2 监控对象传输性能

```python
import ray
import time

ray.init(address="auto")

# 创建大对象
@ray.remote
def create_object(size_mb):
    data = np.random.rand(size_mb * 1024 * 1024 // 8)
    return data

# 测量传输时间
def measure_transfer_time(size_mb):
    # 在远程节点创建对象
    obj_ref = create_object.remote(size_mb)
    
    # 等待对象创建完成
    ray.get(obj_ref)
    
    # 测量传输时间
    start_time = time.time()
    
    # 在另一个节点访问
    @ray.remote
    def access_object(obj):
        return len(obj)
    
    ray.get(access_object.remote(obj_ref))
    
    elapsed = time.time() - start_time
    throughput = size_mb / elapsed
    
    print(f"Size: {size_mb} MB, Time: {elapsed:.2f}s, Throughput: {throughput:.2f} MB/s")

# 测试不同大小
for size in [10, 50, 100, 500, 1000]:
    measure_transfer_time(size)
```

### 7.3 对象溢出和恢复示例

```python
import ray
import numpy as np

# 配置对象溢出
ray.init(
    object_store_memory=1 * 1024 * 1024 * 1024,  # 1GB
    _system_config={
        "object_spilling_config": json.dumps({
            "type": "filesystem",
            "params": {"directory_path": "/tmp/ray_spill"}
        }),
        "max_io_workers": 4,
        "object_spilling_threshold": 0.8  # 80% 触发溢出
    }
)

# 创建大量对象，触发溢出
@ray.remote
def create_large_object(i):
    # 每个对象 100MB
    data = np.random.rand(100 * 1024 * 1024 // 8)
    return (i, data)

# 创建 20 个对象（总共 2GB，超过 1GB 容量）
object_refs = [create_large_object.remote(i) for i in range(20)]

# 等待所有对象创建（部分会溢出）
print("Creating objects...")
ray.get(object_refs)

print("All objects created (some spilled to disk)")

# 访问被溢出的对象（触发恢复）
@ray.remote
def access_spilled_object(obj):
    i, data = obj
    print(f"Accessed object {i}, size: {data.nbytes / 1024 / 1024:.2f} MB")
    return i

# 依次访问所有对象
print("Accessing objects...")
for ref in object_refs:
    ray.get(access_spilled_object.remote(ref))
    time.sleep(0.5)

print("Done!")
```

### 7.4 对象位置追踪示例

```python
import ray

ray.init(address="auto")

# 创建对象
@ray.remote
def create_object():
    return np.random.rand(1000000)

obj_ref = create_object.remote()

# 获取对象位置
def get_object_locations(obj_ref):
    # 通过 WorkerContext 获取对象信息
    from ray._private.worker import global_worker
    
    object_id = obj_ref.object_ref()._id()
    
    # 从 Owner 获取位置信息（内部 API）
    locations = global_worker.core_worker.get_object_locations(
        [object_id], timeout_ms=1000)
    
    return locations

# 获取并打印位置
locations = get_object_locations(obj_ref)
print(f"Object locations: {locations}")

# 在多个节点访问对象
@ray.remote
def access_on_node(obj):
    import ray
    node_id = ray.get_runtime_context().get_node_id()
    print(f"Accessed on node: {node_id}")
    return node_id

# 在 3 个不同节点访问
tasks = [access_on_node.remote(obj_ref) for _ in range(3)]
node_ids = ray.get(tasks)

# 再次获取位置（应该有 3 个副本）
locations = get_object_locations(obj_ref)
print(f"Object locations after access: {locations}")
```

### 7.5 优化大规模对象传输

```python
import ray
import numpy as np

ray.init(
    address="auto",
    object_store_memory=10 * 1024 * 1024 * 1024,  # 10GB
    _system_config={
        # 增加 chunk 大小
        "object_manager_default_chunk_size": 256 * 1024,  # 256KB
        
        # 增加并发传输
        "object_manager_max_bytes_in_flight": 500 * 1024 * 1024,  # 500MB
        
        # 优化拉取
        "object_manager_pull_timeout_ms": 300000,  # 5分钟
        
        # 溢出配置
        "object_spilling_config": json.dumps({
            "type": "filesystem",
            "params": {"directory_path": "/mnt/fast_ssd/ray_spill"}
        }),
    }
)

# 分布式训练场景：传输大量梯度
@ray.remote(num_gpus=1)
class ParameterServer:
    def __init__(self, dim):
        self.params = np.zeros(dim)
    
    def get_params(self):
        return self.params
    
    def update_params(self, gradients):
        self.params += gradients

@ray.remote(num_gpus=1)
class Worker:
    def __init__(self, ps):
        self.ps = ps
    
    def compute_gradients(self):
        # 模拟计算梯度
        params = ray.get(self.ps.get_params.remote())
        gradients = np.random.randn(*params.shape) * 0.01
        return gradients
    
    def train_step(self):
        grads = self.compute_gradients()
        self.ps.update_params.remote(grads)

# 创建 PS 和 Workers
dim = 100_000_000  # 100M 参数 = 800MB
ps = ParameterServer.remote(dim)
workers = [Worker.remote(ps) for _ in range(8)]

# 训练循环
print("Starting training...")
for step in range(100):
    start = time.time()
    
    # 所有 Worker 并行训练
    ray.get([w.train_step.remote() for w in workers])
    
    elapsed = time.time() - start
    print(f"Step {step}, Time: {elapsed:.2f}s")

print("Training completed!")
```

### 7.6 调试对象传输问题

```python
import ray
import logging

# 启用详细日志
ray.init(
    address="auto",
    logging_level=logging.DEBUG,
    _system_config={
        # 启用对象管理器日志
        "object_manager_log_level": "debug",
        
        # 启用 Pull Manager 日志
        "pull_manager_log_level": "debug",
    }
)

# 创建对象
@ray.remote
def create_obj():
    import time
    time.sleep(1)  # 模拟创建延迟
    return np.random.rand(1000000)

obj_ref = create_obj.remote()

# 监控对象状态
def monitor_object_status(obj_ref):
    from ray._private.worker import global_worker
    
    while True:
        try:
            # 尝试获取对象（带超时）
            result = ray.get(obj_ref, timeout=1.0)
            print("Object ready!")
            break
        except ray.exceptions.GetTimeoutError:
            # 获取对象状态
            object_id = obj_ref.object_ref()._id()
            
            # 打印当前状态
            print(f"Object {object_id} still not ready...")
            time.sleep(0.5)

monitor_object_status(obj_ref)
```

---

## 总结

### 对象传输关键特性

| 特性 | 实现 |
|------|------|
| **传输协议** | Push/Pull 双向协议，基于 gRPC 流式传输 |
| **分块传输** | 默认 64KB chunks，支持并行传输和失败重试 |
| **零拷贝** | 本地通过 Plasma 共享内存，跨节点最小化拷贝 |
| **位置追踪** | Ownership-based Object Directory |
| **流量控制** | 限制飞行中字节数和 chunks 数量 |
| **优先级调度** | Pull 请求按优先级排序（GET > TASK_ARGS > NORMAL） |
| **内存感知** | 根据 Plasma Store 使用率动态调整拉取速率 |
| **对象溢出** | 内存不足时溢出到磁盘/云存储 |
| **去重** | Pull/Push 请求去重，避免重复传输 |

### 性能优化建议

1. **增加 Chunk 大小**（高带宽场景）：
   ```python
   _system_config={"object_manager_default_chunk_size": 256 * 1024}
   ```

2. **增加并发传输**：
   ```python
   _system_config={"object_manager_max_bytes_in_flight": 500 * 1024 * 1024}
   ```

3. **配置对象溢出**：
   ```python
   _system_config={
       "object_spilling_config": json.dumps({
           "type": "filesystem",
           "params": {"directory_path": "/fast_ssd/spill"}
       })
   }
   ```

4. **增加 Plasma Store 容量**：
   ```python
   ray.init(object_store_memory=20 * 1024 * 1024 * 1024)
   ```

5. **优化小对象传输**：
   - 尽量批量创建对象
   - 考虑合并小对象为大对象

### 故障排查

1. **对象传输慢**：
   - 检查网络带宽
   - 增加 `max_bytes_in_flight`
   - 检查是否频繁溢出

2. **内存不足**：
   - 增加 `object_store_memory`
   - 启用对象溢出
   - 及时删除不需要的对象

3. **对象丢失**：
   - 检查节点是否故障
   - 查看 Owner Worker 是否存活
   - 检查是否超过对象重建深度限制

---

**相关文档**：
- [ObjectManager_源码阅读指南.md](./ObjectManager_源码阅读指南.md) - Object Manager 整体架构和源码阅读路径
- [ObjectManager_故障处理详解.md](./ObjectManager_故障处理详解.md) - 节点故障、传输失败、对象丢失等故障处理机制
- [GCS_资源管理详解.md](./GCS_资源管理详解.md) - GCS 资源管理详解
- [Raylet_源码阅读指南.md](./Raylet_源码阅读指南.md) - Raylet 源码阅读指南

