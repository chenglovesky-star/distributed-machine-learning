# GCS 事件系统详解

本文档详细介绍 Ray GCS（Global Control Service）的事件系统设计与实现，包括事件类型定义、发布订阅机制、事件监听器接口以及事件顺序性和可靠性保证。

---

## 目录

1. [事件系统概览](#1-事件系统概览)
2. [事件类型定义](#2-事件类型定义)
3. [发布订阅机制](#3-发布订阅机制)
4. [事件监听器接口](#4-事件监听器接口)
5. [事件顺序性和可靠性](#5-事件顺序性和可靠性)
6. [长轮询机制](#6-长轮询机制)
7. [实战示例](#7-实战示例)

---

## 1. 事件系统概览

### 1.1 设计目标

Ray GCS 的事件系统旨在实现：

- ✅ **解耦**：GCS 内部组件与外部订阅者解耦
- ✅ **实时性**：状态变更实时推送给订阅者
- ✅ **可靠性**：保证消息不丢失、有序传递
- ✅ **可扩展**：支持多种事件类型和订阅模式
- ✅ **高性能**：使用长轮询减少网络开销

### 1.2 整体架构

```
┌────────────────────────────────────────────────────────────────┐
│                        GCS Server                              │
│  ┌──────────────────────────────────────────────────────────┐  │
│  │               GCS Components (Managers)                   │  │
│  │  ┌──────────────┐  ┌──────────────┐  ┌──────────────┐   │  │
│  │  │ Actor Manager│  │ Job Manager  │  │ Node Manager │   │  │
│  │  └──────┬───────┘  └──────┬───────┘  └──────┬───────┘   │  │
│  │         │                  │                  │           │  │
│  │         └──────────────────┴──────────────────┘           │  │
│  │                            │ Publish Events               │  │
│  │                            ▼                              │  │
│  │  ┌──────────────────────────────────────────────────┐    │  │
│  │  │            GcsPublisher                          │    │  │
│  │  │  ┌────────────────────────────────────────────┐  │    │  │
│  │  │  │         pubsub::Publisher                  │  │    │  │
│  │  │  │  - Actor Channel                           │  │    │  │
│  │  │  │  - Job Channel                             │  │    │  │
│  │  │  │  - Node Channel                            │  │    │  │
│  │  │  │  - Worker Channel                          │  │    │  │
│  │  │  │  - Error Channel                           │  │    │  │
│  │  │  │  - Log Channel                             │  │    │  │
│  │  │  │  - Resource Usage Channel                  │  │    │  │
│  │  │  └────────────────────────────────────────────┘  │    │  │
│  │  └──────────────────────────────────────────────────┘    │  │
│  └──────────────────────┬───────────────────────────────────┘  │
│                         │ Long Polling                         │
└─────────────────────────┼──────────────────────────────────────┘
                          │ gRPC (InternalPubSubGcsService)
                          │
┌─────────────────────────┼──────────────────────────────────────┐
│                         │                                       │
│          ┌──────────────┴──────────┬─────────────────┐         │
│          ▼                         ▼                 ▼         │
│  ┌──────────────┐         ┌──────────────┐  ┌──────────────┐  │
│  │   Raylet     │         │  Dashboard   │  │ Core Worker  │  │
│  │  (Subscriber)│         │ (Subscriber) │  │ (Subscriber) │  │
│  └──────────────┘         └──────────────┘  └──────────────┘  │
│                        Subscribers                             │
└────────────────────────────────────────────────────────────────┘
```

### 1.3 核心组件

| 组件 | 职责 | 位置 |
|------|------|------|
| **Publisher** | 管理订阅者、发布消息、长轮询处理 | `ray/src/ray/pubsub/publisher.h` |
| **GcsPublisher** | GCS 专用发布器封装，提供类型化发布接口 | `ray/src/ray/pubsub/gcs_publisher.h` |
| **InternalPubSubHandler** | gRPC 服务端处理器，处理订阅/发布请求 | `ray/src/ray/gcs/pubsub_handler.h` |
| **Subscriber** | 客户端订阅器，管理订阅、接收消息 | `ray/src/ray/pubsub/subscriber.h` |
| **SubscriberChannel** | 单个频道的订阅管理 | `ray/src/ray/pubsub/subscriber.h` |

---

## 2. 事件类型定义

### 2.1 频道类型（ChannelType）

```protobuf
// 位置: ray/src/ray/protobuf/pubsub.proto

/// 每个频道按组件前缀命名
/// 例如: WORKER_ 前缀表示由 Core Worker 使用的频道
enum ChannelType {
  /// Worker 相关频道（用于对象管理）
  WORKER_OBJECT_EVICTION = 0;           // 对象驱逐通知
  WORKER_REF_REMOVED_CHANNEL = 1;       // 引用删除通知
  WORKER_OBJECT_LOCATIONS_CHANNEL = 2;  // 对象位置更新
  
  /// GCS 相关频道（用于集群状态更新）
  GCS_ACTOR_CHANNEL = 3;                // Actor 状态变更
  GCS_JOB_CHANNEL = 4;                  // 作业状态变更
  GCS_NODE_INFO_CHANNEL = 5;            // 节点信息变更
  GCS_WORKER_DELTA_CHANNEL = 6;         // Worker 变更（主要是失败）
  
  /// Ray 系统频道（用于错误和日志）
  RAY_ERROR_INFO_CHANNEL = 7;           // 错误信息
  RAY_LOG_CHANNEL = 8;                  // 日志信息
  RAY_NODE_RESOURCE_USAGE_CHANNEL = 9;  // 节点资源使用情况
}
```

### 2.2 消息格式

所有事件消息统一使用 `PubMessage` 格式：

```protobuf
// 位置: ray/src/ray/protobuf/pubsub.proto

message PubMessage {
  /// 频道类型
  ChannelType channel_type = 1;
  
  /// 实体 ID（如 ActorID、JobID、NodeID）
  bytes key_id = 2;
  
  /// 具体消息内容（至少设置一个）
  oneof inner_message {
    WorkerObjectEvictionMessage worker_object_eviction_message = 3;
    WorkerRefRemovedMessage worker_ref_removed_message = 4;
    WorkerObjectLocationsPubMessage worker_object_locations_message = 5;
    FailureMessage failure_message = 6;
    ActorTableData actor_message = 7;           // Actor 数据
    JobTableData job_message = 8;               // Job 数据
    GcsNodeInfo node_info_message = 9;          // Node 数据
    WorkerDeltaData worker_delta_message = 10;  // Worker 数据
    ErrorTableData error_info_message = 11;     // 错误信息
    LogBatch log_batch_message = 12;            // 日志批次
    NodeResourceUsage node_resource_usage_message = 13;  // 资源使用
  }
  
  /// 单调递增的序列号（由发布者生成）
  int64 sequence_id = 14;
}
```

### 2.3 GCS 频道详解

#### 2.3.1 Actor 频道 (GCS_ACTOR_CHANNEL)

**用途**：通知 Actor 状态变更

**消息内容**：`ActorTableData`

**订阅者**：
- Dashboard（展示 Actor 状态）
- Core Worker（依赖的 Actor 状态监控）
- 用户 Driver（等待 Actor 创建完成）

**事件触发场景**：
```cpp
// 位置: ray/src/ray/gcs/gcs_actor_manager.cc

// 1. Actor 创建成功
void GcsActorManager::OnActorCreationSuccess(std::shared_ptr<GcsActor> actor) {
  actor->UpdateState(rpc::ActorTableData::ALIVE);
  // 发布 Actor 状态变更
  gcs_publisher_->PublishActor(
      actor->GetActorID(),
      actor->GetActorTableData(),
      nullptr);
}

// 2. Actor 死亡
void GcsActorManager::DestroyActor(const ActorID &actor_id) {
  auto actor = GetActor(actor_id);
  actor->UpdateState(rpc::ActorTableData::DEAD);
  // 发布 Actor 状态变更
  gcs_publisher_->PublishActor(
      actor_id,
      actor->GetActorTableData(),
      nullptr);
}

// 3. Actor 重启
void GcsActorManager::OnActorRestartBegin(std::shared_ptr<GcsActor> actor) {
  actor->UpdateState(rpc::ActorTableData::RESTARTING);
  // 发布 Actor 状态变更
  gcs_publisher_->PublishActor(
      actor->GetActorID(),
      actor->GetActorTableData(),
      nullptr);
}
```

#### 2.3.2 Job 频道 (GCS_JOB_CHANNEL)

**用途**：通知作业状态变更

**消息内容**：`JobTableData`

**订阅者**：
- Dashboard（展示 Job 列表）
- CLI 工具（等待 Job 完成）

**事件触发场景**：
```cpp
// 位置: ray/src/ray/gcs/gcs_job_manager.cc

// 1. Job 开始
void GcsJobManager::HandleAddJob(const AddJobRequest &request, ...) {
  auto job_table_data = GenJobTableData(request);
  job_table_data.set_is_dead(false);
  
  // 持久化并发布
  gcs_table_storage_->JobTable().Put(
      job_id,
      job_table_data,
      [this, job_id, job_table_data](Status status) {
        // 发布 Job 创建事件
        gcs_publisher_.PublishJob(job_id, std::move(job_table_data));
      });
}

// 2. Job 结束
void GcsJobManager::MarkJobFinished(const JobID &job_id) {
  auto job_data = job_table_data_[job_id];
  job_data.set_is_dead(true);
  job_data.set_end_time(current_time_ms());
  
  // 发布 Job 结束事件
  gcs_publisher_.PublishJob(job_id, job_table_data);
}
```

#### 2.3.3 Node 频道 (GCS_NODE_INFO_CHANNEL)

**用途**：通知节点信息变更

**消息内容**：`GcsNodeInfo`

**订阅者**：
- Dashboard（展示集群拓扑）
- Raylet（感知其他节点状态）
- Autoscaler（自动扩缩容决策）

**事件触发场景**：
```cpp
// 位置: ray/src/ray/gcs/gcs_node_manager.cc

// 1. 节点注册
void GcsNodeManager::HandleRegisterNode(const RegisterNodeRequest &request, ...) {
  auto node_info = std::make_shared<rpc::GcsNodeInfo>(request.node_info());
  node_info->set_state(rpc::GcsNodeInfo::ALIVE);
  
  // 发布节点上线事件
  gcs_publisher_->PublishNodeInfo(node_id, std::move(*node_info));
}

// 2. 节点下线
void GcsNodeManager::OnNodeDead(const NodeID &node_id) {
  auto node_info = alive_nodes_[node_id];
  node_info->set_state(rpc::GcsNodeInfo::DEAD);
  node_info->set_end_time_ms(current_sys_time_ms());
  
  // 发布节点下线事件
  gcs_publisher_->PublishNodeInfo(node_id, std::move(*node_info));
}

// 3. 节点资源更新
void GcsNodeManager::UpdateNodeResources(const NodeID &node_id, ...) {
  auto node_info_delta = BuildNodeInfoDelta(node_id, resources);
  
  // 发布节点资源更新事件
  gcs_publisher_->PublishNodeInfo(node_id, std::move(*node_info_delta));
}
```

#### 2.3.4 Worker 频道 (GCS_WORKER_DELTA_CHANNEL)

**用途**：通知 Worker 状态变更（主要是失败）

**消息内容**：`WorkerDeltaData`

**订阅者**：
- Dashboard（展示 Worker 健康状态）

#### 2.3.5 错误频道 (RAY_ERROR_INFO_CHANNEL)

**用途**：系统错误通知

**消息内容**：`ErrorTableData`

**订阅者**：
- Driver（接收任务失败错误）
- Dashboard（展示错误日志）

#### 2.3.6 日志频道 (RAY_LOG_CHANNEL)

**用途**：系统日志推送

**消息内容**：`LogBatch`

**订阅者**：
- Dashboard（实时日志查看）

#### 2.3.7 资源使用频道 (RAY_NODE_RESOURCE_USAGE_CHANNEL)

**用途**：节点资源使用情况推送

**消息内容**：`NodeResourceUsage`

**订阅者**：
- Dashboard（资源监控）
- Autoscaler（扩缩容决策）

---

## 3. 发布订阅机制

### 3.1 Publisher 架构

```cpp
// 位置: ray/src/ray/pubsub/publisher.h

class Publisher : public PublisherInterface {
 public:
  /// 构造函数
  /// \param channels 支持的频道列表
  /// \param periodical_runner 定期运行器（用于检查死订阅者）
  /// \param get_time_ms 获取当前时间的回调
  /// \param subscriber_timeout_ms 订阅者超时时间
  /// \param publish_batch_size 发布批次大小
  Publisher(const std::vector<rpc::ChannelType> &channels,
            PeriodicalRunnerInterface &periodical_runner,
            std::function<double()> get_time_ms,
            const uint64_t subscriber_timeout_ms,
            int64_t publish_batch_size,
            UniqueID publisher_id = NodeID::FromRandom());

  /// 连接订阅者（长轮询）
  void ConnectToSubscriber(
      const rpc::PubsubLongPollingRequest &request,
      std::string *publisher_id,
      google::protobuf::RepeatedPtrField<rpc::PubMessage> *pub_messages,
      rpc::SendReplyCallback send_reply_callback) override;

  /// 注册订阅
  /// \param channel_type 频道类型
  /// \param subscriber_id 订阅者 ID
  /// \param key_id 实体 ID（空表示订阅所有实体）
  void RegisterSubscription(const rpc::ChannelType channel_type,
                            const UniqueID &subscriber_id,
                            const std::optional<std::string> &key_id) override;

  /// 发布消息
  void Publish(rpc::PubMessage pub_message) override;

  /// 取消订阅
  void UnregisterSubscription(const rpc::ChannelType channel_type,
                              const UniqueID &subscriber_id,
                              const std::optional<std::string> &key_id) override;

  /// 取消订阅者（取消所有订阅）
  void UnregisterSubscriber(const UniqueID &subscriber_id) override;

 private:
  /// 定期检查死订阅者
  void CheckDeadSubscribers();

  /// 频道类型 -> 订阅索引的映射
  absl::flat_hash_map<rpc::ChannelType, SubscriptionIndex> subscription_index_map_;

  /// 订阅者 ID -> 订阅者状态的映射
  absl::flat_hash_map<UniqueID, std::unique_ptr<SubscriberState>> subscribers_;

  /// 定期运行器（用于检查超时）
  PeriodicalRunnerInterface *periodical_runner_;

  /// 获取当前时间
  std::function<double()> get_time_ms_;

  /// 订阅者超时时间
  uint64_t subscriber_timeout_ms_;

  /// 发布批次大小
  int64_t publish_batch_size_;

  /// 发布者 ID
  UniqueID publisher_id_;
};
```

### 3.2 订阅索引（SubscriptionIndex）

为每个频道维护一个订阅索引，支持两种订阅模式：

```cpp
// 位置: ray/src/ray/pubsub/publisher.h

class SubscriptionIndex {
 public:
  explicit SubscriptionIndex(rpc::ChannelType channel_type);

  /// 发布消息到相关订阅者
  /// \return 如果有订阅者监听此实体，返回 true
  bool Publish(const std::shared_ptr<rpc::PubMessage> &pub_message, size_t msg_size);

  /// 添加订阅
  /// \param key_id 实体 ID（空表示订阅所有实体）
  /// \param subscriber 订阅者状态
  void AddEntry(const std::string &key_id, SubscriberState *subscriber);

  /// 删除订阅
  void EraseEntry(const std::string &key_id, const UniqueID &subscriber_id);

 private:
  // 频道类型
  rpc::ChannelType channel_type_;
  
  // 订阅所有实体的订阅者
  std::unique_ptr<EntityState> subscribers_to_all_;
  
  // 实体 ID -> 实体状态（包含该实体的订阅者列表）
  absl::flat_hash_map<std::string, std::unique_ptr<EntityState>> entities_;
  
  // 订阅者 ID -> 订阅的实体 ID 集合（反向索引）
  absl::flat_hash_map<UniqueID, absl::flat_hash_set<std::string>> subscribers_to_key_id_;
};
```

**订阅模式示例**：

```cpp
// 模式 1: 订阅特定实体
// 订阅 Actor "actor_123" 的状态变更
publisher.RegisterSubscription(
    rpc::ChannelType::GCS_ACTOR_CHANNEL,
    subscriber_id,
    "actor_123");  // 只接收 actor_123 的消息

// 模式 2: 订阅所有实体
// 订阅所有 Actor 的状态变更
publisher.RegisterSubscription(
    rpc::ChannelType::GCS_ACTOR_CHANNEL,
    subscriber_id,
    std::nullopt);  // 接收所有 Actor 的消息
```

### 3.3 订阅者状态（SubscriberState）

每个订阅者维护一个状态对象：

```cpp
// 位置: ray/src/ray/pubsub/publisher.h

class SubscriberState {
 public:
  SubscriberState(UniqueID subscriber_id,
                  std::function<double()> get_time_ms,
                  uint64_t connection_timeout_ms,
                  int64_t publish_batch_size,
                  UniqueID publisher_id);

  /// 连接订阅者（保存长轮询连接）
  void ConnectToSubscriber(
      const rpc::PubsubLongPollingRequest &request,
      std::string *publisher_id,
      google::protobuf::RepeatedPtrField<rpc::PubMessage> *pub_messages,
      rpc::SendReplyCallback send_reply_callback);

  /// 将消息加入队列
  void QueueMessage(const std::shared_ptr<rpc::PubMessage> &pub_message);

  /// 如果可能，发布所有队列中的消息
  /// \param force_noop 如果为 true，即使没有消息也回复（用于关闭连接）
  void PublishIfPossible(bool force_noop);

  /// 是否存在长轮询连接
  bool ConnectionExists() const;

  /// 订阅者是否活跃
  bool IsActive() const;

 private:
  UniqueID subscriber_id_;                                        // 订阅者 ID
  std::unique_ptr<LongPollConnection> long_polling_connection_;   // 长轮询连接
  std::deque<std::shared_ptr<rpc::PubMessage>> mailbox_;         // 消息队列
  std::function<double()> get_time_ms_;                           // 获取时间
  uint64_t connection_timeout_ms_;                                // 连接超时
  int64_t publish_batch_size_;                                    // 批次大小
  double last_connection_update_time_ms_;                         // 最后连接时间
  std::string publisher_id_binary_;                               // 发布者 ID
};
```

### 3.4 GcsPublisher 封装

```cpp
// 位置: ray/src/ray/pubsub/gcs_publisher.h

class GcsPublisher {
 public:
  explicit GcsPublisher(std::unique_ptr<pubsub::PublisherInterface> publisher)
      : publisher_(std::move(publisher)) {}

  /// 获取底层 Publisher
  pubsub::PublisherInterface &GetPublisher() const { return *publisher_; }

  /// 类型化发布接口

  /// 发布 Actor 状态
  void PublishActor(const ActorID &id, rpc::ActorTableData message) {
    rpc::PubMessage pub_message;
    pub_message.set_channel_type(rpc::ChannelType::GCS_ACTOR_CHANNEL);
    pub_message.set_key_id(id.Binary());
    *pub_message.mutable_actor_message() = std::move(message);
    publisher_->Publish(std::move(pub_message));
  }

  /// 发布 Job 状态
  void PublishJob(const JobID &id, rpc::JobTableData message) {
    rpc::PubMessage pub_message;
    pub_message.set_channel_type(rpc::ChannelType::GCS_JOB_CHANNEL);
    pub_message.set_key_id(id.Binary());
    *pub_message.mutable_job_message() = std::move(message);
    publisher_->Publish(std::move(pub_message));
  }

  /// 发布 Node 信息
  void PublishNodeInfo(const NodeID &id, rpc::GcsNodeInfo message) {
    rpc::PubMessage pub_message;
    pub_message.set_channel_type(rpc::ChannelType::GCS_NODE_INFO_CHANNEL);
    pub_message.set_key_id(id.Binary());
    *pub_message.mutable_node_info_message() = std::move(message);
    publisher_->Publish(std::move(pub_message));
  }

  /// 发布 Worker 失败
  void PublishWorkerFailure(const WorkerID &id, rpc::WorkerDeltaData message) {
    rpc::PubMessage pub_message;
    pub_message.set_channel_type(rpc::ChannelType::GCS_WORKER_DELTA_CHANNEL);
    pub_message.set_key_id(id.Binary());
    *pub_message.mutable_worker_delta_message() = std::move(message);
    publisher_->Publish(std::move(pub_message));
  }

  /// 发布错误信息
  void PublishError(std::string id, rpc::ErrorTableData message) {
    rpc::PubMessage pub_message;
    pub_message.set_channel_type(rpc::ChannelType::RAY_ERROR_INFO_CHANNEL);
    pub_message.set_key_id(std::move(id));
    *pub_message.mutable_error_info_message() = std::move(message);
    publisher_->Publish(std::move(pub_message));
  }

 private:
  const std::unique_ptr<pubsub::PublisherInterface> publisher_;
};
```

### 3.5 发布流程

```
Manager (e.g., GcsActorManager)
   │
   ├─→ 1. 状态变更
   │      actor->UpdateState(ALIVE)
   │
   ├─→ 2. 调用 GcsPublisher
   │      gcs_publisher_->PublishActor(actor_id, actor_data)
   │
   ├─→ 3. 构造 PubMessage
   │      pub_message.set_channel_type(GCS_ACTOR_CHANNEL)
   │      pub_message.set_key_id(actor_id)
   │      pub_message.set_actor_message(actor_data)
   │      pub_message.set_sequence_id(next_seq_id++)
   │
   ├─→ 4. 调用 Publisher::Publish()
   │      └─→ 查找订阅索引 (subscription_index_map_[GCS_ACTOR_CHANNEL])
   │
   ├─→ 5. 找到订阅者
   │      ├─→ 订阅所有 Actor 的订阅者
   │      └─→ 订阅特定 actor_id 的订阅者
   │
   ├─→ 6. 加入订阅者的消息队列
   │      subscriber_state->QueueMessage(pub_message)
   │
   └─→ 7. 尝试立即发送
          subscriber_state->PublishIfPossible(false)
          ├─→ 如果有长轮询连接 → 立即发送
          └─→ 否则 → 等待下次长轮询
```

---

## 4. 事件监听器接口

### 4.1 Subscriber 架构

```cpp
// 位置: ray/src/ray/pubsub/subscriber.h

class Subscriber : public SubscriberInterface {
 public:
  /// 构造函数
  /// \param subscriber_id 订阅者 ID
  /// \param channels 订阅的频道列表
  /// \param max_command_batch_size 最大命令批次大小
  /// \param get_client 获取 gRPC 客户端的回调
  /// \param callback_service 回调执行的 IO 服务
  Subscriber(
      const UniqueID &subscriber_id,
      const std::vector<rpc::ChannelType> &channels,
      int64_t max_command_batch_size,
      std::function<std::shared_ptr<rpc::GcsSubscriberClient>(const rpc::Address &)>
          get_client,
      instrumented_io_context *callback_service);

  /// 订阅特定实体
  /// \param publisher_address 发布者地址
  /// \param channel_type 频道类型
  /// \param publisher_id 发布者 ID
  /// \param key_id 实体 ID（空表示订阅所有）
  /// \param subscription_callback 接收消息的回调
  /// \param subscription_failure_callback 失败回调
  /// \return 是否成功订阅
  bool Subscribe(const rpc::Address &publisher_address,
                 const rpc::ChannelType channel_type,
                 const rpc::Address &subscriber_address,
                 const std::string &key_id,
                 SubscriptionItemCallback subscription_callback,
                 SubscriptionFailureCallback subscription_failure_callback) override;

  /// 取消订阅
  bool Unsubscribe(const rpc::ChannelType channel_type,
                   const rpc::Address &publisher_address,
                   const std::string &key_id) override;

 private:
  /// 订阅者 ID
  const UniqueID subscriber_id_;

  /// 频道类型 -> 订阅频道的映射
  absl::flat_hash_map<rpc::ChannelType, std::unique_ptr<SubscriberChannel>> channels_;

  /// 获取 gRPC 客户端
  std::function<std::shared_ptr<rpc::GcsSubscriberClient>(const rpc::Address &)>
      get_client_;

  /// 回调执行的 IO 服务
  instrumented_io_context *callback_service_;

  /// 最大命令批次大小
  int64_t max_command_batch_size_;
};
```

### 4.2 订阅回调接口

```cpp
// 位置: ray/src/ray/pubsub/subscriber_interface.h

/// 接收单条消息的回调
/// \param pub_message 发布的消息
using SubscriptionItemCallback =
    std::function<void(const rpc::PubMessage &pub_message)>;

/// 订阅失败的回调
/// \param status 失败状态
using SubscriptionFailureCallback = std::function<void(const Status &status)>;
```

### 4.3 订阅示例

```cpp
// ========== Dashboard 订阅所有 Actor 状态 ==========

subscriber_->Subscribe(
    gcs_address,                         // GCS 地址
    rpc::ChannelType::GCS_ACTOR_CHANNEL, // Actor 频道
    subscriber_address,                  // 订阅者地址
    "",                                  // 空表示订阅所有 Actor
    // 消息回调
    [this](const rpc::PubMessage &msg) {
      const auto &actor_data = msg.actor_message();
      ActorID actor_id = ActorID::FromBinary(msg.key_id());
      
      // 更新 Dashboard 显示
      UpdateActorInfo(actor_id, actor_data);
      
      RAY_LOG(DEBUG) << "Received actor update: " << actor_id
                     << ", state = " << actor_data.state();
    },
    // 失败回调
    [](const Status &status) {
      RAY_LOG(ERROR) << "Actor subscription failed: " << status.ToString();
    });


// ========== Core Worker 订阅特定 Actor ==========

subscriber_->Subscribe(
    gcs_address,
    rpc::ChannelType::GCS_ACTOR_CHANNEL,
    worker_address,
    dependency_actor_id.Binary(),  // 只订阅依赖的 Actor
    // 消息回调
    [this, dependency_actor_id](const rpc::PubMessage &msg) {
      const auto &actor_data = msg.actor_message();
      
      if (actor_data.state() == rpc::ActorTableData::ALIVE) {
        // Actor 已就绪，可以发送任务
        OnDependencyActorReady(dependency_actor_id);
      } else if (actor_data.state() == rpc::ActorTableData::DEAD) {
        // Actor 已死亡，处理失败
        OnDependencyActorFailed(dependency_actor_id);
      }
    },
    // 失败回调
    [dependency_actor_id](const Status &status) {
      RAY_LOG(WARNING) << "Lost subscription to actor " << dependency_actor_id;
    });
```

---

## 5. 事件顺序性和可靠性

### 5.1 顺序性保证

#### 5.1.1 序列号机制

```cpp
// 每个发布者为每条消息分配单调递增的序列号
class Publisher {
 private:
  std::atomic<int64_t> next_sequence_id_ = 0;

 public:
  void Publish(rpc::PubMessage pub_message) override {
    // 分配序列号
    pub_message.set_sequence_id(next_sequence_id_++);
    
    // 发布到订阅者
    auto &index = subscription_index_map_[pub_message.channel_type()];
    index.Publish(std::make_shared<rpc::PubMessage>(std::move(pub_message)), ...);
  }
};
```

#### 5.1.2 订阅者确认机制

```cpp
// 位置: ray/src/ray/pubsub/subscriber.cc

// 订阅者跟踪已处理的最大序列号
class SubscriberChannel {
 private:
  // 发布者 ID -> 已处理的最大序列号
  absl::flat_hash_map<UniqueID, int64_t> max_processed_sequence_id_;

 public:
  void HandlePublishedMessage(const rpc::Address &publisher_address,
                              rpc::PubMessage &&pub_message) {
    auto publisher_id = UniqueID::FromBinary(publisher_address.worker_id());
    int64_t sequence_id = pub_message.sequence_id();
    
    // 检查顺序性
    auto &max_seq = max_processed_sequence_id_[publisher_id];
    if (sequence_id <= max_seq) {
      RAY_LOG(WARNING) << "Received out-of-order message, ignoring. "
                       << "Expected > " << max_seq << ", got " << sequence_id;
      return;
    }
    
    // 更新已处理序列号
    max_seq = sequence_id;
    
    // 调用用户回调
    auto callback = GetSubscriptionItemCallback(publisher_address, pub_message.key_id());
    if (callback.has_value()) {
      (*callback)(pub_message);
    }
  }
};
```

### 5.2 可靠性保证

#### 5.2.1 消息缓冲

```cpp
// 位置: ray/src/ray/pubsub/publisher.h

class EntityState {
 private:
  // 缓冲未送达的消息
  std::queue<std::pair<std::weak_ptr<rpc::PubMessage>, size_t>> pending_messages_;
  
  // 最大缓冲字节数（防止内存溢出）
  const int64_t max_buffered_bytes_;
  
  // 当前缓冲大小
  size_t total_size_ = 0;

 public:
  bool Publish(const std::shared_ptr<rpc::PubMessage> &pub_message, size_t msg_size) {
    // 检查消息大小
    if (msg_size > max_message_size_bytes_) {
      RAY_LOG(ERROR) << "Message too large: " << msg_size << " bytes, dropping";
      return false;
    }
    
    // 检查缓冲限制
    if (max_buffered_bytes_ > 0 && total_size_ + msg_size > max_buffered_bytes_) {
      RAY_LOG(WARNING) << "Message buffer full, dropping oldest messages";
      // 删除最旧的消息
      while (!pending_messages_.empty() && 
             total_size_ + msg_size > max_buffered_bytes_) {
        auto &oldest = pending_messages_.front();
        total_size_ -= oldest.second;
        pending_messages_.pop();
      }
    }
    
    // 加入缓冲
    pending_messages_.emplace(pub_message, msg_size);
    total_size_ += msg_size;
    
    // 发送给所有订阅者
    for (auto &[sub_id, subscriber] : subscribers_) {
      subscriber->QueueMessage(pub_message);
      subscriber->PublishIfPossible(false);
    }
    
    return true;
  }
};
```

#### 5.2.2 自动重连机制

```cpp
// 位置: ray/src/ray/pubsub/subscriber.cc

class SubscriberChannel {
 private:
  /// 定期检查并重连断开的发布者
  void MaintainConnection() {
    for (auto &[publisher_id, subscriptions] : subscription_map_) {
      // 如果连接断开，重新发送订阅命令
      if (!IsConnected(publisher_id)) {
        ResubscribeAll(publisher_id);
      }
    }
  }

  void ResubscribeAll(const UniqueID &publisher_id) {
    auto &subscriptions = subscription_map_[publisher_id];
    
    // 重新订阅所有实体
    for (auto &[key_id, subscription_info] : subscriptions.per_entity_subscription) {
      SendSubscribeCommand(publisher_id, key_id);
    }
    
    // 重新订阅所有实体模式
    if (subscriptions.all_entities_subscription != nullptr) {
      SendSubscribeCommand(publisher_id, std::nullopt);
    }
  }
};
```

#### 5.2.3 死订阅者检测

```cpp
// 位置: ray/src/ray/pubsub/publisher.cc

void Publisher::CheckDeadSubscribers() {
  const auto now = get_time_ms_();
  std::vector<UniqueID> dead_subscribers;
  
  // 检查所有订阅者
  for (auto &[subscriber_id, subscriber] : subscribers_) {
    if (!subscriber->IsActive()) {
      RAY_LOG(WARNING) << "Subscriber " << subscriber_id << " is inactive, removing";
      dead_subscribers.push_back(subscriber_id);
    }
  }
  
  // 清理死订阅者
  for (auto &subscriber_id : dead_subscribers) {
    UnregisterSubscriber(subscriber_id);
  }
}

bool SubscriberState::IsActive() const {
  // 如果最后一次连接时间超过超时时间，认为不活跃
  return (get_time_ms_() - last_connection_update_time_ms_) < connection_timeout_ms_;
}
```

### 5.3 容错机制总结

| 机制 | 目的 | 实现方式 |
|------|------|----------|
| **序列号** | 保证消息顺序 | 单调递增 ID，订阅者检查顺序 |
| **消息缓冲** | 处理短暂网络延迟 | 发布者缓冲未送达消息 |
| **自动重连** | 恢复断开的订阅 | 订阅者定期检查并重连 |
| **死订阅者检测** | 清理失效订阅者 | 发布者定期检查超时订阅者 |
| **批量发送** | 减少网络开销 | 批量打包多条消息 |
| **长轮询** | 减少轮询开销 | 连接挂起直到有消息或超时 |

---

## 6. 长轮询机制

### 6.1 长轮询原理

```
订阅者                        发布者 (GCS)
   │                              │
   ├──────长轮询请求───────────────>│
   │  (GcsSubscriberPoll)          │
   │                              │
   │                           [挂起请求]
   │                              │
   │                        [等待新消息...]
   │                              │
   │  (可能等待几秒到几分钟)       │
   │                              │
   │                           [有新消息]
   │                              │
   │<──────批量消息回复─────────────┤
   │  (pub_messages[])             │
   │                              │
   ├──────立即发送下一个长轮询──────>│
   │                              │
```

### 6.2 长轮询实现

#### 6.2.1 订阅者发起长轮询

```cpp
// 位置: ray/src/ray/pubsub/subscriber.cc

void SubscriberChannel::MaintainLongPolling() {
  for (auto &[publisher_id, subscriptions] : subscription_map_) {
    // 构建长轮询请求
    rpc::GcsSubscriberPollRequest request;
    request.set_subscriber_id(subscriber_id_.Binary());
    request.set_publisher_id(publisher_id.Binary());
    request.set_max_processed_sequence_id(max_processed_sequence_id_[publisher_id]);
    
    // 发送长轮询请求
    auto client = GetClient(publisher_id);
    client->GcsSubscriberPoll(
        request,
        [this, publisher_id](Status status, 
                             const rpc::GcsSubscriberPollReply &reply) {
          if (!status.ok()) {
            HandlePublisherFailure(publisher_id, status);
            return;
          }
          
          // 处理接收到的消息
          for (const auto &pub_message : reply.pub_messages()) {
            HandlePublishedMessage(publisher_address, std::move(pub_message));
          }
          
          // 立即发起下一次长轮询
          MaintainLongPolling();
        });
  }
}
```

#### 6.2.2 发布者处理长轮询

```cpp
// 位置: ray/src/ray/pubsub/publisher.cc

void Publisher::ConnectToSubscriber(
    const rpc::PubsubLongPollingRequest &request,
    std::string *publisher_id,
    google::protobuf::RepeatedPtrField<rpc::PubMessage> *pub_messages,
    rpc::SendReplyCallback send_reply_callback) {
  
  auto subscriber_id = UniqueID::FromBinary(request.subscriber_id());
  
  // 获取或创建订阅者状态
  auto it = subscribers_.find(subscriber_id);
  if (it == subscribers_.end()) {
    auto subscriber = std::make_unique<SubscriberState>(
        subscriber_id, get_time_ms_, subscriber_timeout_ms_,
        publish_batch_size_, publisher_id_);
    it = subscribers_.emplace(subscriber_id, std::move(subscriber)).first;
  }
  
  // 保存长轮询连接
  it->second->ConnectToSubscriber(request, publisher_id, pub_messages,
                                  std::move(send_reply_callback));
  
  // 尝试立即发送队列中的消息
  it->second->PublishIfPossible(false);
}

void SubscriberState::PublishIfPossible(bool force_noop) {
  // 如果没有长轮询连接，无法发送
  if (!long_polling_connection_) {
    return;
  }
  
  // 如果有消息或强制发送
  if (!mailbox_.empty() || force_noop) {
    // 批量打包消息（最多 publish_batch_size_ 条）
    int batch_count = 0;
    while (!mailbox_.empty() && batch_count < publish_batch_size_) {
      auto *msg = long_polling_connection_->pub_messages_->Add();
      *msg = std::move(*mailbox_.front());
      mailbox_.pop_front();
      batch_count++;
    }
    
    // 设置发布者 ID
    *long_polling_connection_->publisher_id_ = publisher_id_binary_;
    
    // 回复长轮询请求
    long_polling_connection_->send_reply_callback_(Status::OK(), nullptr, nullptr);
    
    // 清除连接（等待下一次长轮询）
    long_polling_connection_.reset();
    
    // 更新最后连接时间
    last_connection_update_time_ms_ = get_time_ms_();
  }
}
```

### 6.3 长轮询配置

```cpp
// 位置: python/ray/_private/ray_constants.py

# 订阅者超时时间（毫秒）
# 如果订阅者在此时间内没有发送长轮询请求，将被视为死亡
subscriber_timeout_ms = 30000  # 30 秒

# 发布批次大小
# 每次长轮询回复最多发送的消息数
publish_batch_size = 1000  # 最多 1000 条消息

# 长轮询超时时间
# 如果此时间内没有新消息，回复空消息
long_poll_timeout_ms = 10000  # 10 秒
```

---

## 7. 实战示例

### 7.1 完整订阅流程：监控 Actor 状态

```cpp
// ========== 订阅端（Dashboard） ==========

class ActorMonitor {
 public:
  ActorMonitor(std::shared_ptr<Subscriber> subscriber,
               const rpc::Address &gcs_address)
      : subscriber_(subscriber), gcs_address_(gcs_address) {}

  void Start() {
    // 订阅所有 Actor 状态变更
    bool success = subscriber_->Subscribe(
        gcs_address_,
        rpc::ChannelType::GCS_ACTOR_CHANNEL,
        GetSelfAddress(),
        "",  // 空字符串表示订阅所有 Actor
        // 消息回调
        [this](const rpc::PubMessage &msg) {
          HandleActorUpdate(msg);
        },
        // 失败回调
        [this](const Status &status) {
          RAY_LOG(ERROR) << "Actor subscription failed: " << status;
          // 重新订阅
          ReconnectAfterDelay();
        });
    
    RAY_CHECK(success) << "Failed to subscribe to actor channel";
  }

  void HandleActorUpdate(const rpc::PubMessage &msg) {
    ActorID actor_id = ActorID::FromBinary(msg.key_id());
    const auto &actor_data = msg.actor_message();
    
    RAY_LOG(INFO) << "Actor " << actor_id << " state changed to "
                  << rpc::ActorTableData::ActorState_Name(actor_data.state());
    
    // 更新内存缓存
    {
      absl::MutexLock lock(&mutex_);
      actor_states_[actor_id] = actor_data;
    }
    
    // 根据状态触发不同逻辑
    switch (actor_data.state()) {
      case rpc::ActorTableData::ALIVE:
        OnActorCreated(actor_id, actor_data);
        break;
      case rpc::ActorTableData::DEAD:
        OnActorDied(actor_id, actor_data);
        break;
      case rpc::ActorTableData::RESTARTING:
        OnActorRestarting(actor_id, actor_data);
        break;
      default:
        break;
    }
    
    // 通知 Web UI
    NotifyWebUI(actor_id, actor_data);
  }

  void OnActorCreated(const ActorID &actor_id, 
                     const rpc::ActorTableData &data) {
    metrics_.IncrementActorCreated();
    RAY_LOG(INFO) << "Actor " << actor_id << " created on node "
                  << NodeID::FromBinary(data.address().raylet_id());
  }

  void OnActorDied(const ActorID &actor_id, 
                   const rpc::ActorTableData &data) {
    metrics_.IncrementActorDied();
    RAY_LOG(WARNING) << "Actor " << actor_id << " died";
  }

 private:
  std::shared_ptr<Subscriber> subscriber_;
  rpc::Address gcs_address_;
  absl::Mutex mutex_;
  absl::flat_hash_map<ActorID, rpc::ActorTableData> actor_states_ 
      ABSL_GUARDED_BY(mutex_);
};


// ========== 发布端（GCS ActorManager） ==========

void GcsActorManager::OnActorCreationSuccess(std::shared_ptr<GcsActor> actor) {
  const auto actor_id = actor->GetActorID();
  
  // 1. 更新内存状态
  actor->UpdateState(rpc::ActorTableData::ALIVE);
  
  // 2. 持久化到存储
  gcs_table_storage_->ActorTable().Put(
      actor_id,
      actor->GetActorTableData(),
      [this, actor_id, actor](Status status) {
        if (!status.ok()) {
          RAY_LOG(ERROR) << "Failed to persist actor " << actor_id;
          return;
        }
        
        // 3. 发布 Actor 创建事件
        gcs_publisher_->PublishActor(
            actor_id,
            actor->GetActorTableData(),
            [actor_id](Status status) {
              if (status.ok()) {
                RAY_LOG(DEBUG) << "Published actor creation: " << actor_id;
              } else {
                RAY_LOG(ERROR) << "Failed to publish actor: " << actor_id;
              }
            });
      });
  
  // 4. 记录指标
  stats::RecordActorCreated();
}
```

### 7.2 节点状态监控

```cpp
// ========== Autoscaler 监控节点状态 ==========

class NodeMonitor {
 public:
  void Start() {
    subscriber_->Subscribe(
        gcs_address_,
        rpc::ChannelType::GCS_NODE_INFO_CHANNEL,
        GetSelfAddress(),
        "",  // 订阅所有节点
        [this](const rpc::PubMessage &msg) {
          const auto &node_info = msg.node_info_message();
          NodeID node_id = NodeID::FromBinary(msg.key_id());
          
          if (node_info.state() == rpc::GcsNodeInfo::ALIVE) {
            OnNodeAdded(node_id, node_info);
          } else if (node_info.state() == rpc::GcsNodeInfo::DEAD) {
            OnNodeRemoved(node_id, node_info);
          }
        },
        [](const Status &status) {
          RAY_LOG(ERROR) << "Node subscription failed";
        });
  }

  void OnNodeAdded(const NodeID &node_id, const rpc::GcsNodeInfo &info) {
    RAY_LOG(INFO) << "Node added: " << node_id;
    
    // 更新集群容量统计
    {
      absl::MutexLock lock(&mutex_);
      total_cpus_ += GetResource(info, "CPU");
      total_memory_ += GetResource(info, "memory");
      active_nodes_.insert(node_id);
    }
    
    // 检查是否需要缩容
    CheckScaleDown();
  }

  void OnNodeRemoved(const NodeID &node_id, const rpc::GcsNodeInfo &info) {
    RAY_LOG(WARNING) << "Node removed: " << node_id;
    
    // 更新集群容量统计
    {
      absl::MutexLock lock(&mutex_);
      total_cpus_ -= GetResource(info, "CPU");
      total_memory_ -= GetResource(info, "memory");
      active_nodes_.erase(node_id);
    }
    
    // 检查是否需要扩容
    CheckScaleUp();
  }

 private:
  std::shared_ptr<Subscriber> subscriber_;
  absl::Mutex mutex_;
  double total_cpus_ ABSL_GUARDED_BY(mutex_) = 0;
  double total_memory_ ABSL_GUARDED_BY(mutex_) = 0;
  absl::flat_hash_set<NodeID> active_nodes_ ABSL_GUARDED_BY(mutex_);
};
```

### 7.3 资源使用监控

```cpp
// ========== Dashboard 监控资源使用 ==========

class ResourceMonitor {
 public:
  void Start() {
    subscriber_->Subscribe(
        gcs_address_,
        rpc::ChannelType::RAY_NODE_RESOURCE_USAGE_CHANNEL,
        GetSelfAddress(),
        "",  // 订阅所有节点的资源使用
        [this](const rpc::PubMessage &msg) {
          const auto &usage = msg.node_resource_usage_message();
          NodeID node_id = NodeID::FromBinary(msg.key_id());
          
          UpdateResourceUsage(node_id, usage);
        },
        [](const Status &status) {
          RAY_LOG(ERROR) << "Resource usage subscription failed";
        });
  }

  void UpdateResourceUsage(const NodeID &node_id,
                           const rpc::NodeResourceUsage &usage) {
    // 提取 CPU 使用率
    double cpu_usage = 0;
    for (const auto &[resource_name, amount] : usage.resources_available()) {
      if (resource_name == "CPU") {
        double total = usage.resources_total().at("CPU");
        cpu_usage = (total - amount) / total * 100;
      }
    }
    
    // 提取内存使用率
    double memory_usage = 0;
    if (usage.resources_available().contains("memory")) {
      double total = usage.resources_total().at("memory");
      double available = usage.resources_available().at("memory");
      memory_usage = (total - available) / total * 100;
    }
    
    // 记录指标
    metrics_.RecordCPUUsage(node_id, cpu_usage);
    metrics_.RecordMemoryUsage(node_id, memory_usage);
    
    // 检查告警阈值
    if (cpu_usage > 90 || memory_usage > 90) {
      RAY_LOG(WARNING) << "High resource usage on node " << node_id
                       << ": CPU=" << cpu_usage << "%, Memory=" << memory_usage << "%";
      TriggerAlert(node_id, cpu_usage, memory_usage);
    }
    
    // 更新 Dashboard 显示
    UpdateDashboard(node_id, cpu_usage, memory_usage);
  }
};
```

### 7.4 错误监听

```cpp
// ========== Driver 监听任务错误 ==========

class ErrorListener {
 public:
  void ListenToJobErrors(const JobID &job_id) {
    subscriber_->Subscribe(
        gcs_address_,
        rpc::ChannelType::RAY_ERROR_INFO_CHANNEL,
        GetSelfAddress(),
        job_id.Binary(),  // 只订阅当前 Job 的错误
        [this, job_id](const rpc::PubMessage &msg) {
          const auto &error_info = msg.error_info_message();
          HandleError(job_id, error_info);
        },
        [job_id](const Status &status) {
          RAY_LOG(ERROR) << "Error subscription failed for job " << job_id;
        });
  }

  void HandleError(const JobID &job_id, const rpc::ErrorTableData &error_info) {
    // 解析错误类型
    std::string error_type = error_info.type();
    std::string error_message = error_info.error_message();
    
    RAY_LOG(ERROR) << "Job " << job_id << " error: "
                   << error_type << " - " << error_message;
    
    // 根据错误类型处理
    if (error_type == "task_failed") {
      HandleTaskFailure(job_id, error_info);
    } else if (error_type == "actor_died") {
      HandleActorDeath(job_id, error_info);
    } else if (error_type == "node_died") {
      HandleNodeFailure(job_id, error_info);
    }
    
    // 将错误传递给用户代码
    PropagateErrorToUser(error_info);
  }

  void HandleTaskFailure(const JobID &job_id, 
                         const rpc::ErrorTableData &error_info) {
    // 提取任务 ID
    TaskID task_id = TaskID::FromBinary(error_info.job_id());
    
    // 记录失败任务
    failed_tasks_[task_id] = error_info;
    
    // 检查是否需要重试
    if (ShouldRetry(task_id)) {
      RetryTask(task_id);
    } else {
      // 标记 Job 失败
      MarkJobFailed(job_id, error_info);
    }
  }
};
```

---

## 总结

### 事件系统四大核心

1. **事件类型**：7 个频道支持 Actor、Job、Node、Worker、Error、Log、Resource 的状态更新
2. **发布订阅**：基于 Publisher/Subscriber 模式，支持全订阅和精确订阅
3. **事件监听**：类型化的回调接口，支持成功和失败处理
4. **顺序可靠**：序列号保证顺序、消息缓冲保证可靠、长轮询提高效率

### 关键设计亮点

- **解耦设计**：GCS 组件与订阅者完全解耦，通过事件通信
- **长轮询优化**：减少网络开销，提高实时性
- **批量传输**：批量打包多条消息，提高吞吐量
- **自动重连**：网络故障自动恢复，透明处理
- **死订阅者检测**：定期清理失效订阅者，防止资源泄漏
- **灵活订阅**：支持订阅所有实体或特定实体

### 扩展阅读

- [GCS 通信协议详解](./GCS_通信协议详解.md)
- [GCS 数据持久化详解](./GCS_数据持久化详解.md)
- [GCS 元数据管理详解](./GCS_元数据管理详解.md)
- [GCS 源码阅读指南](./GCS_源码阅读指南.md)
- [发布订阅模式](https://en.wikipedia.org/wiki/Publish%E2%80%93subscribe_pattern)

---

**文档版本**: 1.0  
**最后更新**: 2024-10  
**维护者**: Ray 社区

