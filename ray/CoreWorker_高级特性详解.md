# Ray Core Worker 高级特性详解

## 1. 概述

Ray Core Worker 除了基础的任务执行和对象管理功能外，还实现了多项高级特性来提升系统的性能、可靠性和易用性。本文档深入讲解这些高级特性的实现原理和使用方法。

### 1.1 高级特性概览

```
Core Worker 高级特性
├── 对象重建和恢复
│   ├── 基于谱系的对象重建
│   ├── 对象溢出到磁盘
│   └── 对象恢复机制
├── Worker Lease 管理
│   ├── Lease 请求和分配
│   ├── Lease 续约
│   └── Lease 释放
├── Future 和异步执行
│   ├── ObjectRef 异步解析
│   ├── ray.get() 的阻塞等待
│   └── ray.wait() 的条件等待
├── 运行时环境 (Runtime Environment)
│   ├── 动态依赖安装
│   ├── 环境隔离
│   └── 容器化支持
├── 流式生成器
│   ├── Streaming Generator 支持
│   ├── 中间结果流式返回
│   └── 背压控制
└── 性能监控和统计
    ├── Task Event Buffer
    ├── Metrics 收集
    └── Profiling 支持
```

---

## 2. 对象重建和恢复

### 2.1 基于谱系的对象重建

当对象丢失时，Ray 可以通过重新执行生成该对象的任务来重建对象：

```cpp
// ray/src/ray/core_worker/task_manager.cc

std::optional<rpc::ErrorType> TaskManager::ResubmitTaskIfLost(
    const ObjectID &object_id) {
  
  RAY_LOG(INFO) << "Attempting to rebuild lost object: " << object_id;
  
  TaskSpecification spec;
  std::vector<ObjectID> task_deps;
  
  {
    absl::MutexLock lock(&mu_);
    
    // 1. 查找生成该对象的任务
    TaskID task_id = object_id.TaskId();
    auto it = submissible_tasks_.find(task_id);
    
    if (it == submissible_tasks_.end()) {
      RAY_LOG(WARNING) << "Cannot rebuild object: task not found";
      return rpc::ErrorType::OBJECT_LOST;
    }
    
    auto &task_entry = it->second;
    
    // 2. 检查任务是否可重试
    if (!task_entry.spec_.IsRetriable()) {
      RAY_LOG(WARNING) << "Cannot rebuild object: task not retriable";
      return rpc::ErrorType::OBJECT_UNRECONSTRUCTABLE;
    }
    
    // 3. 设置任务重新提交
    SetupTaskEntryForResubmit(task_entry);
    spec = task_entry.spec_;
    CollectTaskDependencies(spec, &task_deps);
  }
  
  // 4. 更新依赖引用
  UpdateReferencesForResubmit(spec, &task_deps);
  
  // 5. 重新提交任务
  RAY_LOG(INFO) << "Resubmitting task for object reconstruction: " 
                << spec.DebugString();
  async_retry_task_callback_(spec, /*delay_ms=*/0);
  
  return std::nullopt;  // 成功
}
```

**对象重建流程**:

```
对象重建流程

1. 检测对象丢失
   ↓
2. 查找生成该对象的任务
   ↓
3. 检查任务是否可重建
   ├─ 任务不可重试 → 返回 OBJECT_UNRECONSTRUCTABLE
   └─ 任务可重试 → 继续
   ↓
4. 收集任务依赖
   ↓
5. 检查依赖对象是否存在
   ├─ 依赖丢失 → 递归重建依赖
   └─ 依赖存在 → 继续
   ↓
6. 重新提交任务
   ↓
7. 等待任务执行完成
   ↓
8. 对象重建成功
```

### 2.2 对象溢出 (Spilling)

当内存不足时，Ray 可以将对象溢出到磁盘：

```cpp
// ray/src/ray/core_worker/core_worker.cc

Status CoreWorker::SpillObjects(const std::vector<ObjectID> &object_ids) {
  RAY_LOG(DEBUG) << "Spilling " << object_ids.size() << " objects to disk";
  
  for (const auto &object_id : object_ids) {
    // 1. 从内存存储获取对象
    std::shared_ptr<RayObject> ray_object;
    Status status = memory_store_->Get(object_id, &ray_object);
    
    if (!status.ok()) {
      RAY_LOG(WARNING) << "Object not found in memory store: " << object_id;
      continue;
    }
    
    // 2. 序列化对象
    std::string serialized_data;
    SerializeObject(ray_object, &serialized_data);
    
    // 3. 写入磁盘
    std::string file_path = GetSpillFilePath(object_id);
    Status write_status = WriteObjectToFile(file_path, serialized_data);
    
    if (!write_status.ok()) {
      RAY_LOG(ERROR) << "Failed to spill object " << object_id 
                    << ": " << write_status.message();
      continue;
    }
    
    // 4. 从内存移除
    memory_store_->Delete({object_id});
    
    // 5. 记录溢出位置
    spilled_objects_[object_id] = file_path;
    
    RAY_LOG(DEBUG) << "Spilled object " << object_id << " to " << file_path;
  }
  
  return Status::OK();
}
```

### 2.3 对象恢复 (Restore)

从磁盘恢复溢出的对象：

```cpp
Status CoreWorker::RestoreSpilledObject(const ObjectID &object_id) {
  RAY_LOG(DEBUG) << "Restoring spilled object: " << object_id;
  
  // 1. 查找溢出位置
  auto it = spilled_objects_.find(object_id);
  if (it == spilled_objects_.end()) {
    return Status::KeyError("Object not spilled");
  }
  
  const std::string &file_path = it->second;
  
  // 2. 从磁盘读取
  std::string serialized_data;
  Status read_status = ReadObjectFromFile(file_path, &serialized_data);
  
  if (!read_status.ok()) {
    RAY_LOG(ERROR) << "Failed to read spilled object: " << read_status.message();
    return read_status;
  }
  
  // 3. 反序列化对象
  std::shared_ptr<RayObject> ray_object;
  Status deserialize_status = DeserializeObject(serialized_data, &ray_object);
  
  if (!deserialize_status.ok()) {
    return deserialize_status;
  }
  
  // 4. 放回内存存储
  bool stored = memory_store_->Put(ray_object, object_id);
  if (!stored) {
    return Status::ObjectStoreFull("Failed to restore object to memory");
  }
  
  // 5. 删除磁盘文件（可选）
  // std::remove(file_path.c_str());
  // spilled_objects_.erase(it);
  
  RAY_LOG(DEBUG) << "Restored object " << object_id << " from disk";
  return Status::OK();
}
```

---

## 3. Worker Lease 管理

### 3.1 Lease 请求

```cpp
// ray/src/ray/core_worker/core_worker.cc

void CoreWorker::RequestWorkerLease(
    const TaskSpecification &task_spec,
    std::function<void(const rpc::RequestWorkerLeaseReply &)> callback) {
  
  RAY_LOG(DEBUG) << "Requesting worker lease for task: " << task_spec.TaskId();
  
  // 1. 创建 Lease 请求
  rpc::RequestWorkerLeaseRequest request;
  *request.mutable_resource_spec() = task_spec.GetMessage().required_resources();
  *request.mutable_task_spec() = task_spec.GetMessage();
  
  // 2. 发送请求到 Raylet
  raylet_client_->RequestWorkerLease(
      task_spec,
      /*grant_or_reject=*/true,
      [this, task_spec, callback](
          std::shared_ptr<grpc::ClientContext> context,
          const rpc::RequestWorkerLeaseReply &reply) {
        
        if (reply.canceled()) {
          RAY_LOG(WARNING) << "Worker lease request canceled for task: " 
                          << task_spec.TaskId();
          return;
        }
        
        if (!reply.worker_address().ip_address().empty()) {
          RAY_LOG(DEBUG) << "Worker lease granted: " 
                        << reply.worker_address().ip_address() << ":"
                        << reply.worker_address().port();
          
          // 3. Lease 已授予，执行回调
          callback(reply);
        } else {
          RAY_LOG(WARNING) << "Worker lease rejected for task: " 
                          << task_spec.TaskId();
        }
      });
}
```

### 3.2 Lease 生命周期

```
Worker Lease 生命周期

┌─────────┐
│ Request │ (请求 Lease)
└────┬────┘
     │
     ↓
┌─────────┐
│ Pending │ (等待分配)
└────┬────┘
     │
     ↓
┌─────────┐
│ Granted │ (已授予，Worker 可用)
└────┬────┘
     │
     ├─→ [执行任务] ─→ [任务完成] ─┐
     │                           │
     ├─→ [续约] ────────────────┘
     │
     ↓
┌─────────┐
│ Return  │ (归还 Worker)
└─────────┘
```

### 3.3 返回 Worker

```cpp
void CoreWorker::ReturnWorker(
    const rpc::Address &worker_address,
    const TaskID &task_id) {
  
  const WorkerID worker_id = WorkerID::FromBinary(worker_address.worker_id());
  
  RAY_LOG(DEBUG) << "Returning worker " << worker_id 
                 << " for task " << task_id;
  
  // 通知 Raylet 归还 Worker
  Status status = raylet_client_->ReturnWorker(
      worker_address.port(),
      worker_id);
  
  if (!status.ok()) {
    RAY_LOG(WARNING) << "Failed to return worker: " << status.message();
  }
  
  // 断开与 Worker 的连接
  core_worker_client_pool_->Disconnect(worker_id);
}
```

---

## 4. Future 和异步执行

### 4.1 ObjectRef 的异步解析

```cpp
// Python 层
@ray.remote
def task():
    return 42

# 返回 ObjectRef (Future)
ref = task.remote()

# 异步等待
result = ray.get(ref)  # 阻塞直到结果可用
```

**C++ 实现**:

```cpp
// ray/src/ray/core_worker/core_worker.cc

Status CoreWorker::Get(
    const std::vector<ObjectID> &object_ids,
    int64_t timeout_ms,
    std::vector<std::shared_ptr<RayObject>> *results) {
  
  RAY_LOG(DEBUG) << "Getting " << object_ids.size() << " objects";
  
  results->resize(object_ids.size());
  std::vector<bool> got(object_ids.size(), false);
  
  auto start_time = absl::GetCurrentTimeNanos();
  
  while (true) {
    // 1. 尝试从本地内存获取
    for (size_t i = 0; i < object_ids.size(); i++) {
      if (got[i]) continue;
      
      std::shared_ptr<RayObject> ray_object;
      Status status = memory_store_->Get(object_ids[i], &ray_object);
      
      if (status.ok()) {
        (*results)[i] = ray_object;
        got[i] = true;
      }
    }
    
    // 2. 检查是否全部获取成功
    bool all_got = std::all_of(got.begin(), got.end(), [](bool b) { return b; });
    if (all_got) {
      return Status::OK();
    }
    
    // 3. 检查超时
    if (timeout_ms >= 0) {
      auto elapsed_ns = absl::GetCurrentTimeNanos() - start_time;
      if (elapsed_ns / 1e6 >= timeout_ms) {
        return Status::TimedOut("Get timed out");
      }
    }
    
    // 4. 等待对象可用
    std::vector<ObjectID> remaining_ids;
    for (size_t i = 0; i < object_ids.size(); i++) {
      if (!got[i]) {
        remaining_ids.push_back(object_ids[i]);
      }
    }
    
    WaitForObjects(remaining_ids, /*num_returns=*/1, timeout_ms);
  }
}
```

### 4.2 ray.wait() 实现

```cpp
Status CoreWorker::Wait(
    const std::vector<ObjectID> &object_ids,
    int num_returns,
    int64_t timeout_ms,
    std::vector<bool> *results) {
  
  RAY_LOG(DEBUG) << "Waiting for " << num_returns << " of " 
                 << object_ids.size() << " objects";
  
  results->resize(object_ids.size(), false);
  int num_ready = 0;
  
  auto start_time = absl::GetCurrentTimeNanos();
  
  while (num_ready < num_returns) {
    // 1. 检查哪些对象已就绪
    for (size_t i = 0; i < object_ids.size(); i++) {
      if ((*results)[i]) continue;
      
      if (memory_store_->Contains(object_ids[i])) {
        (*results)[i] = true;
        num_ready++;
      }
    }
    
    // 2. 如果达到要求数量，返回
    if (num_ready >= num_returns) {
      return Status::OK();
    }
    
    // 3. 检查超时
    if (timeout_ms >= 0) {
      auto elapsed_ns = absl::GetCurrentTimeNanos() - start_time;
      if (elapsed_ns / 1e6 >= timeout_ms) {
        break;  // 超时，返回当前结果
      }
    }
    
    // 4. 短暂休眠
    std::this_thread::sleep_for(std::chrono::milliseconds(10));
  }
  
  return Status::OK();
}
```

---

## 5. 运行时环境 (Runtime Environment)

### 5.1 运行时环境定义

```python
# Python API
runtime_env = {
    "pip": ["requests", "numpy==1.19.0"],
    "env_vars": {"MY_VAR": "value"},
    "working_dir": "./my_project",
    "py_modules": ["./my_module.py"],
}

@ray.remote(runtime_env=runtime_env)
def my_task():
    import requests
    return requests.get("https://example.com").text
```

### 5.2 C++ 运行时环境管理

```cpp
// ray/src/ray/core_worker/core_worker.cc

Status CoreWorker::SetupRuntimeEnv(
    const rpc::RuntimeEnvInfo &runtime_env_info) {
  
  RAY_LOG(INFO) << "Setting up runtime environment";
  
  // 1. 解析运行时环境配置
  const auto &runtime_env = runtime_env_info.serialized_runtime_env();
  
  // 2. 安装 pip 依赖
  if (runtime_env.has_pip_packages()) {
    Status status = InstallPipPackages(runtime_env.pip_packages());
    if (!status.ok()) {
      return status;
    }
  }
  
  // 3. 设置环境变量
  if (runtime_env.has_env_vars()) {
    for (const auto &[key, value] : runtime_env.env_vars()) {
      setenv(key.c_str(), value.c_str(), 1);
      RAY_LOG(DEBUG) << "Set env var: " << key << "=" << value;
    }
  }
  
  // 4. 设置工作目录
  if (runtime_env.has_working_dir()) {
    const std::string &working_dir = runtime_env.working_dir();
    if (chdir(working_dir.c_str()) != 0) {
      return Status::IOError("Failed to change working directory");
    }
    RAY_LOG(DEBUG) << "Changed working directory to: " << working_dir;
  }
  
  // 5. 加载 Python 模块
  if (runtime_env.has_py_modules()) {
    Status status = LoadPythonModules(runtime_env.py_modules());
    if (!status.ok()) {
      return status;
    }
  }
  
  RAY_LOG(INFO) << "Runtime environment setup complete";
  return Status::OK();
}
```

### 5.3 运行时环境隔离

```
运行时环境隔离方案

方案1: 虚拟环境 (virtualenv)
  - 每个运行时环境创建独立的 Python 虚拟环境
  - 轻量级，启动快
  - 同一机器上的环境可以共享

方案2: 容器化 (Docker/Podman)
  - 每个运行时环境运行在独立容器中
  - 完全隔离，资源限制严格
  - 启动较慢，资源开销大

方案3: 混合方案
  - 默认使用虚拟环境
  - 特殊需求使用容器化
```

---

## 6. 流式生成器 (Streaming Generator)

### 6.1 Streaming Generator API

```python
# Python API
@ray.remote
def streaming_task():
    for i in range(10):
        yield i
        time.sleep(0.1)

# 流式获取结果
gen = streaming_task.remote()
for item in gen:
    print(item)  # 逐个打印 0-9
```

### 6.2 C++ 流式生成器实现

```cpp
// ray/src/ray/core_worker/core_worker.cc

Status CoreWorker::ReportGeneratorItemReturns(
    const TaskID &task_id,
    const std::vector<ObjectID> &object_ids,
    int64_t item_index) {
  
  RAY_LOG(DEBUG) << "Reporting generator item returns for task " << task_id
                 << ", index: " << item_index;
  
  // 1. 获取 ObjectRefStream
  auto stream = task_manager_->GetObjectRefStream(task_id);
  if (stream == nullptr) {
    return Status::KeyError("Stream not found");
  }
  
  // 2. 将对象插入流
  for (const auto &object_id : object_ids) {
    bool inserted = stream->InsertToStream(object_id, item_index);
    if (!inserted) {
      RAY_LOG(WARNING) << "Failed to insert object " << object_id 
                      << " to stream at index " << item_index;
    }
  }
  
  // 3. 通知订阅者
  NotifyStreamSubscribers(task_id);
  
  return Status::OK();
}
```

### 6.3 流式消费

```cpp
Status CoreWorker::ConsumeGeneratorStream(
    const ObjectID &generator_id,
    std::function<void(const ObjectID &)> item_callback) {
  
  const TaskID task_id = generator_id.TaskId();
  
  // 获取流
  auto stream = task_manager_->GetObjectRefStream(task_id);
  if (stream == nullptr) {
    return Status::KeyError("Stream not found");
  }
  
  // 逐个读取
  while (!stream->IsFinished()) {
    ObjectID next_object_id;
    Status status = stream->TryReadNextItem(&next_object_id);
    
    if (status.IsKeyError()) {
      // 到达流末尾
      break;
    }
    
    if (!status.ok()) {
      return status;
    }
    
    if (next_object_id.IsNil()) {
      // 下一个对象尚未就绪，等待
      std::this_thread::sleep_for(std::chrono::milliseconds(10));
      continue;
    }
    
    // 调用回调处理对象
    item_callback(next_object_id);
  }
  
  return Status::OK();
}
```

---

## 7. 性能监控和统计

### 7.1 Task Event Buffer

```cpp
// ray/src/ray/core_worker/task_event_buffer.h

class TaskEventBuffer {
 public:
  // 添加任务事件
  void AddTaskEvent(worker::TaskStatusEvent &&task_event);

  // 获取统计信息
  TaskEventBufferStats GetStats() const;

  // 刷新事件到 GCS
  void FlushToGCS();

 private:
  // 事件缓冲区
  std::deque<worker::TaskStatusEvent> task_events_;
  
  // 最大缓冲大小
  size_t max_buffer_size_;
  
  // 统计信息
  std::atomic<int64_t> num_task_events_dropped_{0};
  std::atomic<int64_t> num_task_events_sent_{0};
};
```

### 7.2 Metrics 收集

```cpp
// ray/src/ray/stats/metric_defs.h

// 任务相关指标
DEFINE_stats(tasks_total, "Total number of tasks", (), (1));
DEFINE_stats(tasks_finished, "Number of finished tasks", (), (1));
DEFINE_stats(tasks_failed, "Number of failed tasks", (), (1));
DEFINE_stats(task_execution_time_ms, "Task execution time", ("task_name",), ());

// 对象相关指标
DEFINE_stats(objects_created, "Number of objects created", (), (1));
DEFINE_stats(objects_spilled, "Number of objects spilled", (), (1));
DEFINE_stats(object_store_memory_used, "Object store memory used", (), ());

// RPC 相关指标
DEFINE_stats(rpc_latency_ms, "RPC latency", ("rpc_method",), ());
DEFINE_stats(rpc_success_total, "Successful RPCs", ("rpc_method",), (1));
DEFINE_stats(rpc_failure_total, "Failed RPCs", ("rpc_method",), (1));
```

### 7.3 使用 Metrics

```cpp
void CoreWorker::RecordMetrics() {
  // 记录任务执行时间
  int64_t execution_time_ms = GetTaskExecutionTime();
  stats::task_execution_time_ms.Record(execution_time_ms, {{"task_name", "my_task"}});
  
  // 记录对象创建
  stats::objects_created.Record(1);
  
  // 记录 RPC 成功
  stats::rpc_success_total.Record(1, {{"rpc_method", "PushTask"}});
}
```

---

## 8. 调试和 Profiling

### 8.1 启用调试日志

```cpp
// 设置日志级别
export RAY_BACKEND_LOG_LEVEL=debug

// C++ 代码
RAY_LOG(DEBUG) << "Debug message";
RAY_LOG(INFO) << "Info message";
RAY_LOG(WARNING) << "Warning message";
RAY_LOG(ERROR) << "Error message";
```

### 8.2 Profiling 支持

```python
# Python Profiling
import ray

@ray.remote
def profiled_task():
    # 任务逻辑
    ...

# 启用 Profiling
ray.init(_enable_object_reconstruction=True, _internal_config=json.dumps({
    "enable_timeline": True,
    "profiling": True
}))

# 查看 Timeline
# 访问 http://localhost:8265/#/metrics
```

### 8.3 使用 Ray Timeline

```cpp
// C++ 时间线事件记录
auto event = worker::TaskStatusEvent::TaskStatusEventBuilder()
    .SetTaskID(task_id)
    .SetStatus(rpc::TaskStatus::RUNNING)
    .SetTimestamp(absl::GetCurrentTimeNanos())
    .Build();

task_event_buffer_->AddTaskEvent(std::move(event));
```

---

## 9. 高级配置选项

### 9.1 Core Worker 配置

```cpp
// ray/src/ray/common/ray_config.h

RAY_CONFIG(int64_t, max_lineage_bytes, 1024 * 1024 * 1024);  // 1GB
RAY_CONFIG(int64_t, max_grpc_message_size, 100 * 1024 * 1024);  // 100MB
RAY_CONFIG(int64_t, object_spilling_threshold, 0.8);  // 80%
RAY_CONFIG(int32_t, max_task_retries, 3);
RAY_CONFIG(int32_t, task_retry_delay_ms, 1000);
RAY_CONFIG(int32_t, task_oom_retry_delay_base_ms, 100);
RAY_CONFIG(bool, enable_object_reconstruction, true);
```

### 9.2 Python 配置

```python
import ray

ray.init(
    # 对象溢出配置
    object_spilling_config={
        "type": "filesystem",
        "params": {"directory_path": "/tmp/ray_spill"}
    },
    
    # 资源配置
    num_cpus=8,
    num_gpus=2,
    
    # 日志配置
    logging_level="DEBUG",
    log_to_driver=True,
    
    # 高级配置
    _internal_config=json.dumps({
        "max_lineage_bytes": 2 * 1024 ** 3,  # 2GB
        "enable_object_reconstruction": True,
    })
)
```

---

## 10. 最佳实践

### 10.1 对象生命周期管理

```python
# ✅ 好的做法：及时释放不需要的对象
@ray.remote
def process_data(data_ref):
    data = ray.get(data_ref)
    result = heavy_processing(data)
    return result

# 使用完后立即删除
result_ref = process_data.remote(data_ref)
result = ray.get(result_ref)
del result_ref  # 释放引用

# ❌ 坏的做法：持有大量对象引用
refs = []
for i in range(10000):
    refs.append(task.remote())  # 内存占用持续增长
```

### 10.2 任务重试策略

```python
# 为不同场景设置合适的重试策略

# 幂等任务：可以无限重试
@ray.remote(max_retries=-1)
def idempotent_task():
    ...

# 非幂等任务：限制重试次数
@ray.remote(max_retries=3)
def non_idempotent_task():
    ...

# OOM 敏感任务：增加 OOM 重试
@ray.remote(max_retries=3, max_task_retries=5)
def memory_intensive_task():
    ...
```

### 10.3 Actor 使用建议

```python
# ✅ 好的做法：使用 Actor 管理状态
@ray.remote
class StatefulService:
    def __init__(self):
        self.state = {}
    
    def update(self, key, value):
        self.state[key] = value
    
    def get(self, key):
        return self.state.get(key)

service = StatefulService.remote()
ray.get(service.update.remote("key", "value"))

# ❌ 坏的做法：在无状态任务中频繁创建 Actor
@ray.remote
def process_item(item):
    actor = MyActor.remote()  # 每次都创建，开销大
    return ray.get(actor.process.remote(item))
```

---

## 11. 故障排查

### 11.1 常见问题

#### 对象丢失

**问题**: `RayObjectLostError: The object is lost.`

**原因**:
- 节点故障导致对象丢失
- 对象被驱逐且无法重建

**解决方案**:
```python
# 启用对象重建
ray.init(_enable_object_reconstruction=True)

# 确保任务可重试
@ray.remote(max_retries=3)
def task():
    ...
```

#### OOM (Out of Memory)

**问题**: 任务或 Actor 因内存不足被杀死

**诊断**:
```bash
# 查看内存使用
ray memory

# 查看对象存储状态
ray status
```

**解决方案**:
```python
# 增加内存资源
@ray.remote(memory=4 * 1024 ** 3)  # 4GB
def memory_intensive_task():
    ...

# 启用对象溢出
ray.init(object_spilling_config={...})
```

#### Worker 泄漏

**问题**: Worker 进程没有被正确回收

**诊断**:
```bash
# 查看 Worker 列表
ps aux | grep ray::

# 使用 Ray Dashboard
http://localhost:8265/#/cluster
```

**解决方案**:
- 检查 Actor 是否正确终止
- 确保任务完成后释放资源

---

## 12. 总结

Ray Core Worker 的高级特性极大地增强了系统的能力：

- **对象重建**: 提供容错能力，确保任务可以从失败中恢复
- **对象溢出**: 突破内存限制，支持更大规模的数据处理
- **Lease 管理**: 高效的 Worker 资源分配和调度
- **Future 支持**: 简洁的异步编程模型
- **运行时环境**: 灵活的依赖管理和环境隔离
- **流式生成器**: 支持流式数据处理场景
- **性能监控**: 全面的可观测性支持

通过合理使用这些高级特性，您可以构建更加健壮、高效和可扩展的 Ray 应用。

