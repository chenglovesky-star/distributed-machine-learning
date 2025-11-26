# GCS 数据持久化详解

本文档详细介绍 Ray GCS（Global Control Service）的数据持久化机制，包括存储后端选择、数据模型设计、异步持久化实现以及状态恢复策略。

---

## 目录

1. [存储后端选择](#1-存储后端选择)
2. [数据模型和 Schema 设计](#2-数据模型和-schema-设计)
3. [异步持久化逻辑](#3-异步持久化逻辑)
4. [状态恢复机制](#4-状态恢复机制)
5. [存储优化策略](#5-存储优化策略)
6. [实战示例](#6-实战示例)

---

## 1. 存储后端选择

### 1.1 存储架构概览

Ray GCS 采用 **可插拔的存储后端架构**，通过抽象的 `StoreClient` 接口支持多种存储实现：

```
┌─────────────────────────────────────────────────────────┐
│                  GCS Table Storage                      │
│  ┌─────────┐  ┌──────────┐  ┌──────────────────────┐  │
│  │Job Table│  │Actor Table│  │PlacementGroup Table │  │
│  └─────────┘  └──────────┘  └──────────────────────┘  │
└───────────────────────┬─────────────────────────────────┘
                        │ StoreClient 接口
        ┌───────────────┼───────────────┐
        │               │               │
        ▼               ▼               ▼
┌──────────────┐ ┌──────────────┐ ┌──────────────────┐
│   Redis      │ │  In-Memory   │ │  Observable      │
│ StoreClient  │ │ StoreClient  │ │  StoreClient     │
└──────────────┘ └──────────────┘ └──────────────────┘
        │               │               │
        ▼               ▼               ▼
┌──────────────┐ ┌──────────────┐ ┌──────────────────┐
│  Redis       │ │  C++ HashMap │ │  Wrapper Layer   │
│  Server      │ │  (内存)      │ │  (监控、日志)    │
└──────────────┘ └──────────────┘ └──────────────────┘
```

### 1.2 StoreClient 接口设计

```cpp
// 位置: ray/src/ray/gcs/store_client/store_client.h

/// 抽象的存储客户端接口
class StoreClient {
 public:
  virtual ~StoreClient() = default;

  /// 异步写入数据
  /// \param table_name 表名
  /// \param key 键（通常是 ID 的二进制表示）
  /// \param data 值（序列化后的 Protobuf 字符串）
  /// \param overwrite 是否覆盖已有值
  /// \param callback 回调函数，返回是否成功添加新条目（覆盖返回 false）
  virtual void AsyncPut(const std::string &table_name,
                        const std::string &key,
                        std::string data,
                        bool overwrite,
                        Postable<void(bool)> callback) = 0;

  /// 异步读取单条数据
  /// \param table_name 表名
  /// \param key 键
  /// \param callback 返回 Status 和可选的值
  virtual void AsyncGet(const std::string &table_name,
                        const std::string &key,
                        ToPostable<OptionalItemCallback<std::string>> callback) = 0;

  /// 异步读取所有数据
  /// \param table_name 表名
  /// \param callback 返回键值对映射
  virtual void AsyncGetAll(
      const std::string &table_name,
      Postable<void(absl::flat_hash_map<std::string, std::string>)> callback) = 0;

  /// 异步批量读取
  /// \param table_name 表名
  /// \param keys 要读取的键列表
  /// \param callback 返回找到的键值对映射
  virtual void AsyncMultiGet(
      const std::string &table_name,
      const std::vector<std::string> &keys,
      Postable<void(absl::flat_hash_map<std::string, std::string>)> callback) = 0;

  /// 异步删除单条数据
  virtual void AsyncDelete(const std::string &table_name,
                           const std::string &key,
                           Postable<void(bool)> callback) = 0;

  /// 异步批量删除
  virtual void AsyncBatchDelete(const std::string &table_name,
                                const std::vector<std::string> &keys,
                                Postable<void(int64_t)> callback) = 0;

  /// 获取下一个 Job ID（自增）
  virtual void AsyncGetNextJobID(Postable<void(int)> callback) = 0;

  /// 获取匹配前缀的所有键
  virtual void AsyncGetKeys(const std::string &table_name,
                            const std::string &prefix,
                            Postable<void(std::vector<std::string>)> callback) = 0;

  /// 检查键是否存在
  virtual void AsyncExists(const std::string &table_name,
                           const std::string &key,
                           Postable<void(bool)> callback) = 0;
};
```

### 1.3 存储后端对比

#### 1.3.1 Redis 存储后端

**位置**: `ray/src/ray/gcs/store_client/redis_store_client.h`

**优势**：
- ✅ **持久化**：支持 AOF 和 RDB 持久化，数据不会因 GCS 重启而丢失
- ✅ **高可用**：支持 Redis Sentinel/Cluster，提供故障转移
- ✅ **性能优秀**：单线程模型，高吞吐量低延迟
- ✅ **生产级**：成熟稳定，广泛应用于生产环境

**劣势**：
- ❌ **外部依赖**：需要额外部署和维护 Redis 服务
- ❌ **网络开销**：需要网络 I/O，比内存存储慢

**Redis Schema 设计**：

```cpp
// 位置: ray/src/ray/gcs/store_client/redis_store_client.h

// Schema:
// - 每个表是一个 Redis HASH
// - HASH 的键为: "RAY" + external_storage_namespace + "@" + table_name
//   示例: "RAY864b004c-6305-42e3-ac46-adfa8eb6f752@ACTOR"
// - HASH 中的每个字段（field）是表中的 key
// - HASH 中的每个值（value）是序列化的 Protobuf 数据

// 示例 Redis 命令：
// HSET RAY864b004c@ACTOR <actor_id_binary> <serialized_actor_data>
// HGET RAY864b004c@ACTOR <actor_id_binary>
// HGETALL RAY864b004c@ACTOR
// HDEL RAY864b004c@ACTOR <actor_id_binary>

std::string RedisKey::ToString() const {
  // 格式: RAY<namespace>@<table_name>
  return absl::StrCat("RAY", external_storage_namespace, "@", table_name);
}
```

**并发控制**：

```cpp
// 位置: ray/src/ray/gcs/store_client/redis_store_client.h (注释)

// Consistency:
// - 对同一 (table, key) 的所有 Put/Get/Delete 操作都被序列化（见 #35123）
// - MultiGet/BatchDelete 操作需要等待所有相关键的操作完成
// - GetAll 和 AsyncGetKeys 不序列化（仅在 RPC 调用或 GCS 初始化时使用）

// 实现机制：
// - 使用 RedisConcurrencyKey (table_name, key) 作为并发控制的粒度
// - 每个键维护一个请求队列
// - 只有在队列头部的请求才会被发送到 Redis
```

**连接管理**：

```cpp
struct RedisClientOptions {
  std::string ip;              // Redis 服务器地址
  int port;                    // Redis 端口
  std::string username;        // 用户名
  std::string password;        // 密码
  bool enable_ssl = false;     // 是否启用 TLS
};

// 健康检查：后台定期检查 Redis 连接
// 如果无法连接，GCS 进程会崩溃（确保数据一致性）
```

#### 1.3.2 内存存储后端

**位置**: `ray/src/ray/gcs/store_client/in_memory_store_client.h`

**优势**：
- ✅ **零延迟**：所有操作都在内存中完成，无网络开销
- ✅ **零依赖**：不需要外部服务
- ✅ **简单易用**：适合开发和测试

**劣势**：
- ❌ **无持久化**：GCS 重启后数据丢失
- ❌ **无高可用**：单点故障
- ❌ **不适合生产**：仅用于测试环境

**实现**：

```cpp
// 位置: ray/src/ray/gcs/store_client/in_memory_store_client.h

class InMemoryStoreClient : public StoreClient {
 private:
  // 所有表的数据
  // 外层 map: table_name -> 内层 map
  // 内层 map: key -> value
  absl::node_hash_map<std::string, ConcurrentFlatMap<std::string, std::string>> 
      tables_ ABSL_GUARDED_BY(mutex_);
  
  // Job ID 自增计数器
  std::atomic<int> job_id_ = 1;
  
  // 线程安全保护
  absl::Mutex mutex_;
};

// 所有操作都是同步的，立即返回
// 通过 Postable 在 IO 上下文中异步调度回调
```

#### 1.3.3 可观测存储后端

**位置**: `ray/src/ray/gcs/store_client/observable_store_client.h`

这是一个 **装饰器模式** 的包装器，用于在实际存储操作前后添加监控、日志等功能：

```cpp
class ObservableStoreClient : public StoreClient {
 public:
  explicit ObservableStoreClient(std::shared_ptr<StoreClient> delegate)
      : delegate_(std::move(delegate)) {}

  void AsyncPut(...) override {
    auto start_time = absl::Now();
    delegate_->AsyncPut(..., [callback, start_time](bool result) {
      auto elapsed = absl::Now() - start_time;
      stats::RecordStoragePutLatency(elapsed);
      callback(result);
    });
  }

 private:
  std::shared_ptr<StoreClient> delegate_;  // 实际的存储实现
};
```

### 1.4 存储选择策略

| 环境 | 推荐存储 | 原因 |
|------|----------|------|
| **生产环境** | Redis | 数据持久化、高可用、故障恢复 |
| **开发环境** | In-Memory | 快速启动、零配置 |
| **单元测试** | In-Memory | 快速、可重复、隔离 |
| **集成测试** | Redis | 测试真实的持久化逻辑 |
| **性能测试** | Redis | 模拟真实场景 |

### 1.5 存储配置

```python
# 位置: python/ray/_private/ray_constants.py

# GCS 存储配置
REDIS_ADDRESS = "127.0.0.1:6379"           # Redis 地址
REDIS_PASSWORD = ""                        # Redis 密码
EXTERNAL_STORAGE_NAMESPACE = ""            # 命名空间（用于多集群隔离）
USE_REDIS_EXTERNAL_STORAGE = True          # 是否使用 Redis（False 时使用内存）

# Redis 持久化配置
REDIS_AOF_ENABLED = True                   # 启用 AOF 持久化
REDIS_SAVE = "900 1 300 10 60 10000"       # RDB 快照策略
REDIS_MAX_MEMORY = "10gb"                  # 最大内存
REDIS_MAX_MEMORY_POLICY = "allkeys-lru"    # 内存淘汰策略
```

---

## 2. 数据模型和 Schema 设计

### 2.1 表的分层设计

GCS 采用 **模板化的表抽象**，分为两大类：

```cpp
// 位置: ray/src/ray/gcs/gcs_table_storage.h

// ========== 基础表（不关联 Job）==========
template <typename Key, typename Data>
class GcsTable {
  // 适用于: Job、Node、PlacementGroup、Worker 等
  // 特点: 数据的生命周期独立于 Job
};

// ========== Job 关联表（关联 Job）==========
template <typename Key, typename Data>
class GcsTableWithJobId : public GcsTable<Key, Data> {
  // 适用于: Actor、ActorTaskSpec 等
  // 特点: 
  // 1. 数据的生命周期与 Job 绑定
  // 2. 内存中维护 Job ID 到 Key 的索引（快速按 Job 查询）
  // 3. 支持按 Job ID 批量查询和删除
};
```

### 2.2 GcsTableStorage 统一管理

```cpp
// 位置: ray/src/ray/gcs/gcs_table_storage.h

class GcsTableStorage {
 public:
  explicit GcsTableStorage(std::shared_ptr<StoreClient> store_client)
      : store_client_(std::move(store_client)) {
    // 初始化所有表
    job_table_ = std::make_unique<GcsJobTable>(store_client_);
    actor_table_ = std::make_unique<GcsActorTable>(store_client_);
    actor_task_spec_table_ = std::make_unique<GcsActorTaskSpecTable>(store_client_);
    placement_group_table_ = std::make_unique<GcsPlacementGroupTable>(store_client_);
    node_table_ = std::make_unique<GcsNodeTable>(store_client_);
    worker_table_ = std::make_unique<GcsWorkerTable>(store_client_);
  }

  // 提供访问接口
  GcsJobTable &JobTable();
  GcsActorTable &ActorTable();
  GcsActorTaskSpecTable &ActorTaskSpecTable();
  GcsPlacementGroupTable &PlacementGroupTable();
  GcsNodeTable &NodeTable();
  GcsWorkerTable &WorkerTable();

 private:
  std::shared_ptr<StoreClient> store_client_;
  std::unique_ptr<GcsJobTable> job_table_;
  std::unique_ptr<GcsActorTable> actor_table_;
  std::unique_ptr<GcsActorTaskSpecTable> actor_task_spec_table_;
  std::unique_ptr<GcsPlacementGroupTable> placement_group_table_;
  std::unique_ptr<GcsNodeTable> node_table_;
  std::unique_ptr<GcsWorkerTable> worker_table_;
};
```

### 2.3 表定义详解

#### 2.3.1 Job 表

```cpp
class GcsJobTable : public GcsTable<JobID, rpc::JobTableData> {
 public:
  explicit GcsJobTable(std::shared_ptr<StoreClient> store_client)
      : GcsTable(std::move(store_client)) {
    table_name_ = "JOB";  // Redis 中的表名
  }
};

// 数据结构（来自 gcs.proto）
message JobTableData {
  bytes job_id = 1;              // Job ID
  bool is_dead = 2;              // 是否已结束
  int64 timestamp = 3;           // 创建时间戳
  string driver_ip_address = 4;  // Driver IP
  int64 driver_pid = 5;          // Driver 进程 ID
  JobConfig config = 6;          // Job 配置（环境变量、资源等）
}

// Redis 存储示例：
// Key:   "RAY<namespace>@JOB"
// Field: <job_id_binary>
// Value: <serialized_JobTableData>
```

#### 2.3.2 Actor 表

```cpp
class GcsActorTable : public GcsTableWithJobId<ActorID, rpc::ActorTableData> {
 public:
  explicit GcsActorTable(std::shared_ptr<StoreClient> store_client)
      : GcsTableWithJobId(std::move(store_client)) {
    table_name_ = "ACTOR";
  }

 private:
  // 从 ActorID 提取 Job ID（用于索引）
  JobID GetJobIdFromKey(const ActorID &key) override { 
    return key.JobId(); 
  }
};

// 数据结构
message ActorTableData {
  enum ActorState {
    DEPENDENCIES_UNREADY = 0;  // 依赖未就绪
    PENDING_CREATION = 1;      // 等待创建
    ALIVE = 2;                 // 存活中
    RESTARTING = 3;            // 重启中
    DEAD = 4;                  // 已死亡
  }
  
  bytes actor_id = 1;              // Actor ID
  bytes parent_id = 2;             // 父 Actor ID
  bytes job_id = 4;                // 所属 Job ID
  ActorState state = 6;            // 状态
  uint64 max_restarts = 7;         // 最大重启次数
  uint64 num_restarts = 8;         // 当前重启次数
  Address address = 9;             // 运行地址（Node + Worker）
  bytes owner_address = 10;        // 所有者地址
  TaskSpec creation_task_spec = 11;// 创建任务规格
  string class_name = 12;          // Actor 类名
  string ray_namespace = 13;       // 命名空间
  // ... 更多字段
}

// 内存索引：
// index_[job_id] = {actor_id_1, actor_id_2, ...}
// 用途：快速查询某个 Job 的所有 Actor
```

#### 2.3.3 Node 表

```cpp
class GcsNodeTable : public GcsTable<NodeID, rpc::GcsNodeInfo> {
 public:
  explicit GcsNodeTable(std::shared_ptr<StoreClient> store_client)
      : GcsTable(std::move(store_client)) {
    table_name_ = "NODE";
  }
};

// 数据结构
message GcsNodeInfo {
  enum GcsNodeState {
    ALIVE = 0;
    DEAD = 1;
  }
  
  bytes node_id = 1;                        // 节点 ID
  string node_manager_address = 2;          // Raylet 地址
  int32 node_manager_port = 3;              // Raylet 端口
  string node_manager_hostname = 4;         // 主机名
  int64 node_manager_start_time_ms = 11;    // 启动时间
  GcsNodeState state = 5;                   // 节点状态
  map<string, double> resources_total = 6;  // 总资源
  map<string, string> labels = 7;           // 节点标签
  // ... 更多字段
}
```

#### 2.3.4 PlacementGroup 表

```cpp
class GcsPlacementGroupTable
    : public GcsTable<PlacementGroupID, rpc::PlacementGroupTableData> {
 public:
  explicit GcsPlacementGroupTable(std::shared_ptr<StoreClient> store_client)
      : GcsTable(std::move(store_client)) {
    table_name_ = "PLACEMENT_GROUP";
  }
};

// 数据结构
message PlacementGroupTableData {
  enum PlacementGroupState {
    PENDING = 0;       // 等待调度
    CREATED = 1;       // 已创建
    REMOVED = 2;       // 已删除
    RESCHEDULING = 3;  // 重新调度中
  }
  
  bytes placement_group_id = 1;           // Placement Group ID
  string name = 2;                        // 名称
  repeated Bundle bundles = 3;            // Bundle 列表
  PlacementStrategy strategy = 4;         // 放置策略（PACK/SPREAD/STRICT_PACK/STRICT_SPREAD）
  PlacementGroupState state = 5;          // 状态
  map<int64, repeated Bundle> committed_bundle_location = 6;  // 已分配的 Bundle 位置
}
```

#### 2.3.5 Worker 表

```cpp
class GcsWorkerTable : public GcsTable<WorkerID, rpc::WorkerTableData> {
 public:
  explicit GcsWorkerTable(std::shared_ptr<StoreClient> store_client)
      : GcsTable(std::move(store_client)) {
    table_name_ = "WORKERS";
  }
};

// 数据结构
message WorkerTableData {
  bytes worker_address = 1;      // Worker 地址
  int32 worker_port = 2;         // Worker 端口
  bool is_alive = 3;             // 是否存活
  int64 timestamp = 4;           // 最后心跳时间
}
```

### 2.4 表名映射

```protobuf
// 位置: ray/src/ray/protobuf/gcs.proto

// 表名枚举（映射到 Redis Key）
enum TablePrefix {
  TABLE_PREFIX_MIN = 0;
  UNUSED = 1;
  TASK = 2;
  RAYLET_TASK = 3;
  NODE = 4;                      // "NODE"
  OBJECT = 5;
  ACTOR = 6;                     // "ACTOR"
  FUNCTION = 7;
  TASK_RECONSTRUCTION = 8;
  RESOURCE_USAGE_BATCH = 9;
  JOB = 10;                      // "JOB"
  TASK_LEASE = 12;
  NODE_RESOURCE = 13;
  DIRECT_ACTOR = 14;
  WORKERS = 15;                  // "WORKERS"
  PLACEMENT_GROUP_SCHEDULE = 16;
  PLACEMENT_GROUP = 17;          // "PLACEMENT_GROUP"
  KV = 18;
  ACTOR_TASK_SPEC = 19;          // "ACTOR_TASK_SPEC"
}

// 使用示例
table_name_ = rpc::TablePrefix_Name(rpc::TablePrefix::ACTOR);  // "ACTOR"
```

---

## 3. 异步持久化逻辑

### 3.1 异步持久化架构

GCS 的所有存储操作都是 **完全异步** 的，确保不阻塞主线程：

```
用户调用
   │
   ├─→ 1. GcsActorManager::UpdateActorState()
   │      └─→ 更新内存状态
   │
   ├─→ 2. gcs_table_storage_->ActorTable().Put()
   │      └─→ 序列化 Protobuf
   │
   ├─→ 3. store_client_->AsyncPut()
   │      ├─→ [Redis] 将命令加入发送队列
   │      └─→ [In-Memory] 直接写入内存
   │
   ├─→ 4. 用户函数立即返回
   │      └─→ 主线程继续处理其他请求
   │
   │   ========== 异步执行 ==========
   │
   ├─→ 5. [Redis] 网络发送 + 接收响应
   │      [In-Memory] 在 IO 线程调度回调
   │
   └─→ 6. 回调执行
          └─→ 处理成功/失败逻辑
```

### 3.2 GcsTable 持久化实现

#### 3.2.1 Put 操作

```cpp
// 位置: ray/src/ray/gcs/gcs_table_storage.cc

template <typename Key, typename Data>
void GcsTable<Key, Data>::Put(const Key &key,
                              const Data &value,
                              Postable<void(ray::Status)> callback) {
  // 1. 序列化 Protobuf 为字符串
  std::string serialized = value.SerializeAsString();
  
  // 2. 转换 Key 为二进制字符串
  std::string key_binary = key.Binary();
  
  // 3. 调用底层存储的异步 Put
  store_client_->AsyncPut(
      table_name_,           // 表名（如 "ACTOR"）
      key_binary,            // 键（如 Actor ID）
      std::move(serialized), // 值（序列化的 ActorTableData）
      /*overwrite=*/true,    // 覆盖已有值
      // 4. 回调适配（bool -> Status）
      std::move(callback).TransformArg([](bool added) { 
        return Status::OK(); 
      }));
  
  // 5. 立即返回（不等待存储完成）
}
```

#### 3.2.2 Get 操作

```cpp
template <typename Key, typename Data>
void GcsTable<Key, Data>::Get(const Key &key,
                              Postable<void(Status, std::optional<Data>)> callback) {
  store_client_->AsyncGet(
      table_name_, 
      key.Binary(), 
      // 回调适配：string -> Data
      std::move(callback).Rebind([](auto cb) {
        return [cb = std::move(cb)](Status status, std::optional<std::string> result) {
          std::optional<Data> value;
          if (result) {
            // 反序列化 Protobuf
            Data data;
            data.ParseFromString(*result);
            value = std::move(data);
          }
          cb(status, std::move(value));
        };
      }));
}
```

#### 3.2.3 GetAll 操作

```cpp
template <typename Key, typename Data>
void GcsTable<Key, Data>::GetAll(
    Postable<void(absl::flat_hash_map<Key, Data>)> callback) {
  store_client_->AsyncGetAll(
      table_name_,
      std::move(callback).TransformArg(
          [](absl::flat_hash_map<std::string, std::string> result) {
            // 批量反序列化
            absl::flat_hash_map<Key, Data> values;
            values.reserve(result.size());
            for (auto &item : result) {
              if (!item.second.empty()) {
                Key key = Key::FromBinary(item.first);
                Data data;
                data.ParseFromString(item.second);
                values[key] = std::move(data);
              }
            }
            return values;
          }));
}
```

### 3.3 GcsTableWithJobId 的索引维护

```cpp
// 位置: ray/src/ray/gcs/gcs_table_storage.cc

template <typename Key, typename Data>
void GcsTableWithJobId<Key, Data>::Put(const Key &key,
                                       const Data &value,
                                       Postable<void(ray::Status)> callback) {
  // 1. 先更新内存索引
  {
    absl::MutexLock lock(&mutex_);
    index_[GetJobIdFromKey(key)].insert(key);
  }
  
  // 2. 再异步持久化到存储
  this->store_client_->AsyncPut(
      this->table_name_,
      key.Binary(),
      value.SerializeAsString(),
      /*overwrite=*/true,
      std::move(callback).TransformArg([](bool) { return Status::OK(); }));
}

// 按 Job ID 查询
template <typename Key, typename Data>
void GcsTableWithJobId<Key, Data>::GetByJobId(
    const JobID &job_id, 
    Postable<void(absl::flat_hash_map<Key, Data>)> callback) {
  
  // 1. 从内存索引获取该 Job 的所有 Key
  std::vector<std::string> keys;
  {
    absl::MutexLock lock(&mutex_);
    auto &key_set = index_[job_id];
    for (auto &key : key_set) {
      keys.push_back(key.Binary());
    }
  }
  
  // 2. 批量从存储读取
  this->store_client_->AsyncMultiGet(
      this->table_name_,
      keys,
      std::move(callback).TransformArg(...));  // 反序列化
}

// 按 Job ID 删除
template <typename Key, typename Data>
void GcsTableWithJobId<Key, Data>::DeleteByJobId(
    const JobID &job_id,
    Postable<void(ray::Status)> callback) {
  
  // 1. 从索引获取所有 Key
  std::vector<Key> keys;
  {
    absl::MutexLock lock(&mutex_);
    auto &key_set = index_[job_id];
    for (auto &key : key_set) {
      keys.push_back(key);
    }
  }
  
  // 2. 批量删除
  BatchDelete(keys, std::move(callback));
}

// BatchDelete 实现
template <typename Key, typename Data>
void GcsTableWithJobId<Key, Data>::BatchDelete(
    const std::vector<Key> &keys,
    Postable<void(ray::Status)> callback) {
  
  // 转换为二进制字符串
  std::vector<std::string> keys_to_delete;
  for (auto &key : keys) {
    keys_to_delete.push_back(key.Binary());
  }
  
  // 异步批量删除
  this->store_client_->AsyncBatchDelete(
      this->table_name_,
      keys_to_delete,
      std::move(callback).TransformArg([this, keys](int64_t deleted_count) {
        // 删除成功后清理内存索引
        {
          absl::MutexLock lock(&mutex_);
          for (auto &key : keys) {
            index_[GetJobIdFromKey(key)].erase(key);
          }
        }
        return Status::OK();
      }));
}
```

### 3.4 Redis 存储的批处理优化

```cpp
// 位置: ray/src/ray/gcs/store_client/redis_store_client.cc

// 批处理策略：避免单个命令包含过多参数
std::vector<RedisCommand> GenCommandsBatched(
    const std::string &command,
    const RedisKey &redis_key,
    const std::vector<std::string> &args) {
  
  std::vector<RedisCommand> batched_requests;
  
  // 按 maximum_gcs_storage_operation_batch_size 分批
  for (auto &arg : args) {
    if (batched_requests.empty() ||
        batched_requests.back().args.size() >= 
            RayConfig::instance().maximum_gcs_storage_operation_batch_size()) {
      // 创建新批次
      batched_requests.emplace_back(RedisCommand{command, redis_key, {}});
    }
    batched_requests.back().args.push_back(arg);
  }
  
  return batched_requests;
}

// 使用示例：批量删除
void RedisStoreClient::AsyncBatchDelete(
    const std::string &table_name,
    const std::vector<std::string> &keys,
    Postable<void(int64_t)> callback) {
  
  // 1. 分批（每批最多 1000 个 key）
  auto batched_commands = GenCommandsBatched(
      "HDEL", 
      RedisKey{external_storage_namespace_, table_name}, 
      keys);
  
  // 2. 并发发送所有批次
  auto total_count = batched_commands.size();
  auto finished_count = std::make_shared<size_t>(0);
  auto deleted_count = std::make_shared<int64_t>(0);
  
  for (auto &command : batched_commands) {
    SendRedisCmdArgsAsKeys(
        std::move(command),
        [finished_count, total_count, deleted_count, callback](
            const std::shared_ptr<CallbackReply> &reply) {
          *deleted_count += reply->ReadAsInteger();
          ++(*finished_count);
          
          // 所有批次完成后调用回调
          if (*finished_count == total_count) {
            std::move(callback).Dispatch("BatchDelete", *deleted_count);
          }
        });
  }
}
```

---

## 4. 状态恢复机制

### 4.1 状态恢复流程

GCS 服务器重启时，需要从存储中恢复所有元数据以恢复集群状态：

```
GCS Server 启动
   │
   ├─→ 1. 连接存储后端（Redis/In-Memory）
   │      └─→ 创建 StoreClient
   │
   ├─→ 2. 创建 GcsTableStorage
   │      └─→ 初始化所有表对象
   │
   ├─→ 3. 创建 GcsInitData
   │      └─→ 准备数据加载器
   │
   ├─→ 4. AsyncLoad() 并发加载所有表
   │      ├─→ AsyncLoadJobTableData()
   │      ├─→ AsyncLoadNodeTableData()
   │      ├─→ AsyncLoadActorTableData()         [并发]
   │      ├─→ AsyncLoadActorTaskSpecTableData()
   │      └─→ AsyncLoadPlacementGroupTableData()
   │
   ├─→ 5. 等待所有表加载完成（CountDown）
   │
   ├─→ 6. 初始化各个 Manager
   │      ├─→ GcsJobManager::Initialize(gcs_init_data)
   │      ├─→ GcsNodeManager::Initialize(gcs_init_data)
   │      ├─→ GcsActorManager::Initialize(gcs_init_data)
   │      └─→ GcsPlacementGroupManager::Initialize(gcs_init_data)
   │
   └─→ 7. GCS Server 就绪
          └─→ 开始接受 RPC 请求
```

### 4.2 GcsInitData 实现

```cpp
// 位置: ray/src/ray/gcs/gcs_init_data.cc

void GcsInitData::AsyncLoad(Postable<void()> on_done) {
  // 需要加载 5 种表数据
  auto count_down = std::make_shared<int>(5);
  
  // CountDown 回调：所有加载完成后调用 on_done
  auto on_load_finished = Postable<void()>(
      [count_down, on_done]() mutable {
        if (--(*count_down) == 0) {
          std::move(on_done).Dispatch("GcsInitData::AsyncLoad");
        }
      },
      on_done.io_context());

  // 并发启动所有加载任务
  AsyncLoadJobTableData(on_load_finished);
  AsyncLoadNodeTableData(on_load_finished);
  AsyncLoadActorTableData(on_load_finished);
  AsyncLoadActorTaskSpecTableData(on_load_finished);
  AsyncLoadPlacementGroupTableData(on_load_finished);
}

// 加载 Job 表
void GcsInitData::AsyncLoadJobTableData(Postable<void()> on_done) {
  RAY_LOG(INFO) << "Loading job table data.";
  
  gcs_table_storage_.JobTable().GetAll(
      std::move(on_done).TransformArg(
          [this](absl::flat_hash_map<JobID, rpc::JobTableData> result) {
            job_table_data_ = std::move(result);
            RAY_LOG(INFO) << "Finished loading job table data, size = "
                          << job_table_data_.size();
          }));
}

// 加载 Actor 表（需要重建索引）
void GcsInitData::AsyncLoadActorTableData(Postable<void()> on_done) {
  RAY_LOG(INFO) << "Loading actor table data.";
  
  gcs_table_storage_.ActorTable().AsyncRebuildIndexAndGetAll(
      std::move(on_done).TransformArg(
          [this](absl::flat_hash_map<ActorID, rpc::ActorTableData> result) {
            actor_table_data_ = std::move(result);
            RAY_LOG(INFO) << "Finished loading actor table data, size = "
                          << actor_table_data_.size();
          }));
}
```

### 4.3 索引重建

对于 `GcsTableWithJobId`，需要在启动时重建内存索引：

```cpp
// 位置: ray/src/ray/gcs/gcs_table_storage.cc

template <typename Key, typename Data>
void GcsTableWithJobId<Key, Data>::AsyncRebuildIndexAndGetAll(
    Postable<void(absl::flat_hash_map<Key, Data>)> callback) {
  
  // 1. 获取所有数据
  this->GetAll(
      std::move(callback).TransformArg(
          [this](absl::flat_hash_map<Key, Data> result) mutable {
            // 2. 重建索引
            absl::MutexLock lock(&this->mutex_);
            this->index_.clear();
            
            for (auto &item : result) {
              auto key = item.first;
              // 从 Key 提取 Job ID，建立索引
              this->index_[GetJobIdFromKey(key)].insert(key);
            }
            
            RAY_LOG(INFO) << "Rebuilt index for table " << this->table_name_
                          << ", total keys = " << result.size()
                          << ", total jobs = " << this->index_.size();
            
            return result;
          }));
}

// 索引结构示例：
// index_[job_1] = {actor_1, actor_2, actor_3}
// index_[job_2] = {actor_4, actor_5}
```

### 4.4 Manager 初始化

各个 Manager 从 `GcsInitData` 获取数据并恢复状态：

```cpp
// 位置: ray/src/ray/gcs/gcs_actor_manager.cc (简化示例)

void GcsActorManager::Initialize(const GcsInitData &gcs_init_data) {
  const auto &actors = gcs_init_data.Actors();
  const auto &actor_task_specs = gcs_init_data.ActorTaskSpecs();
  
  // 遍历所有 Actor，恢复到内存
  for (const auto &[actor_id, actor_table_data] : actors) {
    // 判断是否应该加载（见 OnInitializeActorShouldLoad）
    if (!OnInitializeActorShouldLoad(gcs_init_data, actor_id)) {
      continue;
    }
    
    // 创建 GcsActor 对象
    auto actor = std::make_shared<GcsActor>(
        actor_task_specs.at(actor_id),
        actor_table_data);
    
    // 根据状态决定处理方式
    if (actor->GetState() == rpc::ActorTableData::ALIVE) {
      // 存活的 Actor：注册到 registered_actors_
      registered_actors_.emplace(actor_id, actor);
    } else if (actor->GetState() == rpc::ActorTableData::PENDING_CREATION) {
      // 待创建的 Actor：重新调度
      ScheduleActor(actor);
    } else if (actor->GetState() == rpc::ActorTableData::RESTARTING) {
      // 重启中的 Actor：继续重启流程
      RestartActor(actor);
    }
  }
  
  RAY_LOG(INFO) << "Initialized GcsActorManager with " 
                << registered_actors_.size() << " actors";
}

// 判断是否应该加载的逻辑
bool OnInitializeActorShouldLoad(const GcsInitData &gcs_init_data,
                                 ActorID actor_id) {
  const auto &jobs = gcs_init_data.Jobs();
  const auto &actors = gcs_init_data.Actors();
  
  const auto &actor_data = actors.at(actor_id);
  
  // 1. 已死亡且不可重启的 Actor：不加载
  if (actor_data.state() == rpc::ActorTableData::DEAD &&
      actor_data.max_restarts() == 0) {
    return false;
  }
  
  // 2. 所属 Job 已结束：不加载
  JobID job_id = ActorID::FromBinary(actor_id.Binary()).JobId();
  auto job_iter = jobs.find(job_id);
  if (job_iter != jobs.end() && job_iter->second.is_dead()) {
    return false;
  }
  
  // 3. 其他情况：加载
  return true;
}
```

### 4.5 状态恢复的挑战与解决方案

#### 挑战 1：数据一致性

**问题**：GCS 崩溃时，内存状态可能比存储中的新。

**解决方案**：
```cpp
// 所有状态变更都立即持久化
void GcsActorManager::OnActorCreationSuccess(const GcsActor &actor) {
  // 1. 更新内存
  actor->UpdateState(rpc::ActorTableData::ALIVE);
  
  // 2. 立即持久化
  gcs_table_storage_->ActorTable().Put(
      actor->GetActorID(),
      actor->GetActorTableData(),
      [](Status status) {
        RAY_CHECK(status.ok()) << "Failed to persist actor state";
      });
}
```

#### 挑战 2：重复操作

**问题**：恢复时可能重复调度已分配的资源。

**解决方案**：
```cpp
// 通过状态检查避免重复操作
void GcsActorManager::Initialize(const GcsInitData &gcs_init_data) {
  for (auto &[actor_id, actor_data] : gcs_init_data.Actors()) {
    if (actor_data.state() == rpc::ActorTableData::ALIVE) {
      // 已分配资源的 Actor：只注册，不重新调度
      registered_actors_.emplace(actor_id, CreateGcsActor(actor_data));
    } else if (actor_data.state() == rpc::ActorTableData::PENDING_CREATION) {
      // 未分配资源的 Actor：重新调度
      ScheduleActor(CreateGcsActor(actor_data));
    }
  }
}
```

#### 挑战 3：大规模数据加载性能

**问题**：集群规模大时，加载所有数据可能很慢。

**解决方案**：
```cpp
// 1. 并发加载多个表
void GcsInitData::AsyncLoad(Postable<void()> on_done) {
  // 5 个表并发加载
  AsyncLoadJobTableData(on_load_finished);
  AsyncLoadNodeTableData(on_load_finished);
  AsyncLoadActorTableData(on_load_finished);
  // ...
}

// 2. Redis HSCAN 分批扫描（避免阻塞 Redis）
class RedisScanner {
  void Scan() {
    // 每次扫描最多 batch_size 条记录
    const int batch_size = RayConfig::instance()
        .maximum_gcs_storage_operation_batch_size();
    // 使用游标继续扫描
    ScanNextBatch(cursor_, batch_size);
  }
};
```

---

## 5. 存储优化策略

### 5.1 数据压缩

```cpp
// 可选：对大型数据启用压缩
std::string CompressData(const std::string &data) {
  // 使用 Snappy/LZ4 压缩
  return snappy::Compress(data);
}

void GcsTable::Put(...) {
  std::string serialized = value.SerializeAsString();
  if (serialized.size() > kCompressionThreshold) {
    serialized = CompressData(serialized);
  }
  store_client_->AsyncPut(..., serialized, ...);
}
```

### 5.2 定期清理

```cpp
// 定期清理已结束 Job 的数据
void GcsJobManager::OnJobFinished(const JobID &job_id) {
  // 1. 标记 Job 为已结束
  MarkJobFinished(job_id);
  
  // 2. 延迟清理（给客户端时间查询最终状态）
  io_context_.post(
      [this, job_id]() {
        // 删除该 Job 的所有 Actor
        gcs_table_storage_->ActorTable().DeleteByJobId(job_id, ...);
        
        // 删除 Job 记录
        gcs_table_storage_->JobTable().Delete(job_id, ...);
      },
      "CleanupJob",
      /*delay_ms=*/60000);  // 1 分钟后清理
}
```

### 5.3 监控指标

```cpp
// 记录存储操作指标
void ObservableStoreClient::AsyncPut(...) {
  auto start = absl::Now();
  
  delegate_->AsyncPut(..., [callback, start](bool result) {
    auto latency = absl::Now() - start;
    
    // 记录指标
    stats::RecordStorageWriteLatency(latency);
    stats::RecordStorageWriteCount(1);
    
    callback(result);
  });
}
```

---

## 6. 实战示例

### 6.1 创建 Actor 的完整持久化流程

```cpp
// ========== GCS Server 端 ==========

void GcsActorManager::HandleCreateActor(
    const rpc::CreateActorRequest &request,
    rpc::CreateActorReply *reply,
    rpc::SendReplyCallback send_reply_callback) {
  
  const auto &task_spec = request.task_spec();
  ActorID actor_id = ActorID::FromBinary(task_spec.actor_id());
  
  // 1. 创建 GcsActor 对象
  auto actor = std::make_shared<GcsActor>(task_spec);
  actor->UpdateState(rpc::ActorTableData::DEPENDENCIES_UNREADY);
  
  // 2. 注册到内存
  registered_actors_[actor_id] = actor;
  
  // 3. 持久化到存储（异步）
  gcs_table_storage_->ActorTable().Put(
      actor_id,
      actor->GetActorTableData(),
      [this, actor_id, reply, send_reply_callback](Status status) {
        if (!status.ok()) {
          RAY_LOG(ERROR) << "Failed to persist actor " << actor_id;
          reply->mutable_status()->set_code(status.code());
          send_reply_callback(status, nullptr, nullptr);
          return;
        }
        
        // 4. 持久化成功，继续调度
        RAY_LOG(INFO) << "Actor " << actor_id << " persisted successfully";
        ScheduleActor(actor_id);
        
        reply->mutable_status()->set_code(0);
        send_reply_callback(Status::OK(), nullptr, nullptr);
      });
  
  // 函数立即返回，持久化在后台进行
}
```

### 6.2 节点失败的状态更新

```cpp
void GcsNodeManager::OnNodeDead(const NodeID &node_id) {
  RAY_LOG(WARNING) << "Node " << node_id << " is dead";
  
  // 1. 更新内存中的节点状态
  auto iter = alive_nodes_.find(node_id);
  if (iter == alive_nodes_.end()) {
    return;
  }
  
  auto node_info = iter->second;
  node_info->set_state(rpc::GcsNodeInfo::DEAD);
  node_info->set_end_time_ms(current_sys_time_ms());
  
  // 2. 从存活列表移到死亡列表
  alive_nodes_.erase(iter);
  dead_nodes_[node_id] = node_info;
  
  // 3. 持久化到存储
  gcs_table_storage_->NodeTable().Put(
      node_id,
      *node_info,
      [node_id](Status status) {
        if (status.ok()) {
          RAY_LOG(INFO) << "Node " << node_id << " state persisted as DEAD";
        } else {
          RAY_LOG(ERROR) << "Failed to persist node " << node_id << " death";
        }
      });
  
  // 4. 通知订阅者（发布-订阅）
  gcs_publisher_->PublishNodeInfo(node_id, *node_info, nullptr);
  
  // 5. 清理该节点上的 Actor
  OnNodeDeadCleanupActors(node_id);
}
```

### 6.3 按 Job 清理数据

```cpp
void GcsJobManager::OnJobFinished(const JobID &job_id) {
  RAY_LOG(INFO) << "Job " << job_id << " finished, starting cleanup...";
  
  // 1. 标记 Job 为已结束
  auto job_data = job_table_data_[job_id];
  job_data.set_is_dead(true);
  job_data.set_end_time(current_time_ms());
  
  // 2. 持久化 Job 状态
  gcs_table_storage_->JobTable().Put(
      job_id,
      job_data,
      [this, job_id](Status status) {
        RAY_CHECK(status.ok()) << "Failed to persist job finish";
        
        // 3. 延迟清理（给客户端时间查询）
        io_context_.post(
            [this, job_id]() {
              CleanupJobData(job_id);
            },
            "CleanupJob",
            kJobCleanupDelayMs);
      });
}

void GcsJobManager::CleanupJobData(const JobID &job_id) {
  // 清理该 Job 的所有 Actor
  gcs_table_storage_->ActorTable().DeleteByJobId(
      job_id,
      [this, job_id](Status status) {
        RAY_LOG(INFO) << "Deleted actors for job " << job_id;
        
        // 清理 Actor Task Spec
        gcs_table_storage_->ActorTaskSpecTable().DeleteByJobId(
            job_id,
            [job_id](Status status) {
              RAY_LOG(INFO) << "Deleted actor task specs for job " << job_id;
            });
      });
  
  // 可选：清理 Job 记录本身
  // gcs_table_storage_->JobTable().Delete(job_id, ...);
}
```

### 6.4 状态恢复后的健康检查

```cpp
void GcsServer::Start() {
  // 1. 加载数据
  gcs_init_data_ = std::make_unique<GcsInitData>(*gcs_table_storage_);
  gcs_init_data_->AsyncLoad(Postable<void()>(
      [this]() {
        // 2. 初始化所有 Manager
        InitializeManagers();
        
        // 3. 验证数据一致性
        ValidateRestoredState();
        
        // 4. 启动 gRPC 服务
        rpc_server_.Run();
        
        RAY_LOG(INFO) << "GCS Server started successfully";
      },
      main_service_));
}

void GcsServer::ValidateRestoredState() {
  // 验证节点状态
  for (const auto &[node_id, node_info] : gcs_init_data_->Nodes()) {
    if (node_info.state() == rpc::GcsNodeInfo::ALIVE) {
      // 检查节点是否真的存活
      SendHealthCheck(node_id);
    }
  }
  
  // 验证 Actor 状态
  for (const auto &[actor_id, actor_data] : gcs_init_data_->Actors()) {
    if (actor_data.state() == rpc::ActorTableData::ALIVE) {
      // 验证 Actor 所在节点是否存活
      NodeID node_id = NodeID::FromBinary(actor_data.address().raylet_id());
      if (!IsNodeAlive(node_id)) {
        RAY_LOG(WARNING) << "Actor " << actor_id 
                         << " is marked ALIVE but node " << node_id << " is dead";
        // 触发 Actor 重建
        HandleActorReconstruction(actor_id);
      }
    }
  }
}
```

---

## 总结

### 数据持久化四大核心

1. **存储后端**：Redis（生产）、In-Memory（开发/测试）、Observable（监控）
2. **数据模型**：分层表设计（基础表 + Job 关联表）+ 内存索引
3. **异步持久化**：完全非阻塞，确保 GCS 高吞吐
4. **状态恢复**：并发加载 + 索引重建 + 一致性验证

### 关键设计亮点

- **可插拔架构**：通过 StoreClient 接口支持多种存储后端
- **模板化表抽象**：统一的 Put/Get/Delete 接口，减少重复代码
- **内存索引优化**：GcsTableWithJobId 支持快速按 Job 查询/删除
- **批处理优化**：大规模操作自动分批，避免阻塞存储
- **异步 + 回调**：所有操作非阻塞，确保 GCS 性能
- **并发加载**：GCS 启动时并发加载多个表，减少恢复时间

### 扩展阅读

- [GCS 通信协议详解](./GCS_通信协议详解.md)
- [GCS 元数据管理详解](./GCS_元数据管理详解.md)
- [GCS 源码阅读指南](./GCS_源码阅读指南.md)
- [Redis 官方文档](https://redis.io/docs/)
- [Protocol Buffers 序列化](https://protobuf.dev/)

---

**文档版本**: 1.0  
**最后更新**: 2024-10  
**维护者**: Ray 社区

