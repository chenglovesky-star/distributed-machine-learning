# Raylet 故障处理详解

本文档深入解析 Ray Raylet 的故障处理机制，包括 Worker 故障检测和处理、节点故障处理、任务重试机制以及 Actor 故障恢复。

---

## 目录

1. [故障处理概述](#1-故障处理概述)
2. [Worker 故障检测和处理](#2-worker-故障检测和处理)
3. [节点故障处理](#3-节点故障处理)
4. [任务重试机制](#4-任务重试机制)
5. [Actor 故障恢复](#5-actor-故障恢复)
6. [实战示例](#6-实战示例)

---

## 1. 故障处理概述

### 1.1 故障类型分类

```
Ray 系统中的故障类型：

┌─────────────────────────────────────────────────────────────────┐
│  1. Worker 故障                                                  │
│     - 进程崩溃 (Crash)                                           │
│     - 超时 (Timeout)                                             │
│     - OOM (Out of Memory)                                        │
│                                                                 │
│  2. 节点故障                                                     │
│     - 节点宕机                                                   │
│     - 网络分区                                                   │
│     - Raylet 进程崩溃                                            │
│                                                                 │
│  3. 任务故障                                                     │
│     - 执行失败                                                   │
│     - 依赖缺失                                                   │
│     - 资源不足                                                   │
│                                                                 │
│  4. Actor 故障                                                   │
│     - Actor Worker 崩溃                                          │
│     - 所在节点故障                                               │
│     - 状态损坏                                                   │
└─────────────────────────────────────────────────────────────────┘
```

### 1.2 故障处理策略

| 故障类型 | 检测机制 | 处理策略 | 恢复时间 |
|---------|---------|---------|---------|
| **Worker 崩溃** | 进程监控 | 重启 Worker、重试任务 | 秒级 |
| **Worker 超时** | 心跳超时 | Kill + 重启、任务重调度 | 秒级 |
| **节点故障** | GCS 心跳 | 任务重调度到其他节点 | 秒到分钟 |
| **任务失败** | 异常捕获 | 指数退避重试 | 毫秒到秒 |
| **Actor 故障** | Owner 监控 | 按配置重启或失败 | 秒级 |

---

## 2. Worker 故障检测和处理

### 2.1 Worker 进程监控

```cpp
// 来源: ray/src/ray/raylet/worker_pool.cc

void WorkerPool::MonitorWorkerProcesses() {
  std::vector<std::shared_ptr<WorkerInterface>> dead_workers;
  
  // 1. 检查所有Worker进程
  for (auto &worker : GetAllWorkers()) {
    pid_t pid = worker->GetProcess().GetId();
    
    // 检查进程是否存在
    int status = 0;
    pid_t result = waitpid(pid, &status, WNOHANG);
    
    if (result == pid) {
      // 进程已退出
      RAY_LOG(WARNING) << "Worker " << worker->WorkerId() 
                       << " (PID " << pid << ") has exited";
      
      if (WIFEXITED(status)) {
        int exit_code = WEXITSTATUS(status);
        RAY_LOG(INFO) << "Exit code: " << exit_code;
      } else if (WIFSIGNALED(status)) {
        int signal = WTERMSIG(status);
        RAY_LOG(WARNING) << "Killed by signal: " << signal;
      }
      
      dead_workers.push_back(worker);
    }
  }
  
  // 2. 处理死亡的Worker
  for (const auto &worker : dead_workers) {
    HandleWorkerDead(worker, /*intentional=*/false);
  }
}
```

### 2.2 Worker 心跳检测

```cpp
void NodeManager::CheckWorkerHeartbeat() {
  int64_t now_ms = current_time_ms();
  
  std::vector<std::shared_ptr<WorkerInterface>> timed_out_workers;
  
  for (const auto &worker : worker_pool_->GetBusyWorkers()) {
    // 检查心跳超时
    int64_t last_heartbeat = worker->GetLastHeartbeatTime();
    
    if (now_ms - last_heartbeat > worker_heartbeat_timeout_ms_) {
      RAY_LOG(WARNING) << "Worker " << worker->WorkerId() 
                       << " heartbeat timeout ("
                       << (now_ms - last_heartbeat) << "ms)";
      
      timed_out_workers.push_back(worker);
    }
  }
  
  // 处理超时Worker
  for (const auto &worker : timed_out_workers) {
    HandleWorkerTimeout(worker);
  }
}

void NodeManager::HandleWorkerTimeout(
    std::shared_ptr<WorkerInterface> worker) {
  
  // 1. 强制Kill Worker
  RAY_LOG(WARNING) << "Killing timed-out worker " << worker->WorkerId();
  
  Process &process = worker->GetProcess();
  process.Kill();
  
  // 2. 获取正在执行的任务
  TaskID task_id = worker->GetAssignedTaskId();
  
  // 3. 标记Worker为死亡
  worker_pool_->DisconnectWorker(worker, /*intentional=*/false);
  
  // 4. 重新调度任务
  if (!task_id.IsNil()) {
    RetryTask(task_id, /*worker_died=*/true);
  }
}
```

### 2.3 OOM 处理

```cpp
void NodeManager::HandleWorkerOOM(
    std::shared_ptr<WorkerInterface> worker) {
  
  RAY_LOG(ERROR) << "Worker " << worker->WorkerId() << " OOM";
  
  // 1. 记录OOM事件
  num_worker_oom_++;
  
  // 2. Kill Worker
  worker->GetProcess().Kill();
  
  // 3. 获取任务
  TaskID task_id = worker->GetAssignedTaskId();
  
  // 4. 标记Worker死亡
  worker_pool_->DisconnectWorker(worker, /*intentional=*/false);
  
  // 5. 不重试（OOM通常是任务本身问题）
  if (!task_id.IsNil()) {
    FailTask(task_id, rpc::ErrorType::OUT_OF_MEMORY);
  }
  
  // 6. 触发对象Spill（释放内存）
  local_object_manager_->TriggerGlobalSpill();
}
```

---

## 3. 节点故障处理

### 3.1 节点故障检测

```cpp
// 来源: ray/src/ray/gcs/gcs_server/gcs_node_manager.cc

void GcsNodeManager::CheckNodeAliveness() {
  int64_t now_ms = current_time_ms();
  
  std::vector<NodeID> dead_nodes;
  
  for (const auto &[node_id, node_info] : alive_nodes_) {
    int64_t last_heartbeat_ms = node_heartbeats_[node_id];
    
    // 检查心跳超时
    if (now_ms - last_heartbeat_ms > node_heartbeat_timeout_ms_) {
      RAY_LOG(WARNING) << "Node " << node_id << " heartbeat timeout";
      dead_nodes.push_back(node_id);
    }
  }
  
  // 处理死亡节点
  for (const auto &node_id : dead_nodes) {
    HandleNodeDead(node_id);
  }
}
```

### 3.2 节点故障传播

```cpp
void GcsNodeManager::HandleNodeDead(const NodeID &node_id) {
  RAY_LOG(WARNING) << "Node " << node_id << " is dead";
  
  // 1. 更新节点状态
  auto &node_info = alive_nodes_[node_id];
  node_info.set_state(rpc::GcsNodeInfo::DEAD);
  node_info.set_timestamp(current_time_ms());
  
  // 2. 移出存活列表
  alive_nodes_.erase(node_id);
  dead_nodes_[node_id] = node_info;
  
  // 3. 广播节点死亡事件
  rpc::NodeDeathInfo death_info;
  death_info.set_node_id(node_id.Binary());
  death_info.set_reason("Heartbeat timeout");
  
  gcs_pub_sub_->Publish(
      NODE_DEATH_CHANNEL,
      node_id.Hex(),
      death_info.SerializeAsString(),
      nullptr);
  
  // 4. 处理该节点上的资源
  gcs_resource_manager_->OnNodeDead(node_id);
  
  // 5. 处理该节点上的Actor
  gcs_actor_manager_->OnNodeDead(node_id);
  
  // 6. 处理该节点上的Placement Group
  gcs_placement_group_manager_->OnNodeDead(node_id);
}
```

### 3.3 Raylet 接收节点故障

```cpp
void Raylet::HandleNodeRemoved(const NodeID &node_id) {
  RAY_LOG(WARNING) << "Received node removed notification: " << node_id;
  
  // 1. 更新集群资源视图
  cluster_resource_scheduler_->GetClusterResourceManager()
      .RemoveNode(scheduling::NodeID(node_id.Binary()));
  
  // 2. 通知ObjectManager
  object_manager_->HandleNodeRemoved(node_id);
  
  // 3. 重新调度等待该节点资源的任务
  cluster_task_manager_->HandleNodeRemoved(node_id);
  
  // 4. 清理该节点的连接
  DisconnectFromNode(node_id);
}
```

### 3.4 任务重新调度

```cpp
void ClusterTaskManager::HandleNodeRemoved(const NodeID &node_id) {
  RAY_LOG(INFO) << "Handling node removed: " << node_id;
  
  // 1. 查找在该节点上运行的任务
  std::vector<TaskID> tasks_on_node;
  
  for (const auto &[task_id, node] : task_to_node_) {
    if (node == node_id) {
      tasks_on_node.push_back(task_id);
    }
  }
  
  RAY_LOG(WARNING) << "Found " << tasks_on_node.size() 
                   << " tasks on dead node";
  
  // 2. 重新调度这些任务
  for (const auto &task_id : tasks_on_node) {
    // 清理旧的调度信息
    task_to_node_.erase(task_id);
    
    // 加回调度队列
    auto it = task_info_.find(task_id);
    if (it != task_info_.end()) {
      RAY_LOG(INFO) << "Rescheduling task " << task_id;
      tasks_to_schedule_.push_back(it->second.task);
    }
  }
  
  // 3. 触发重新调度
  ScheduleAndDispatchTasks();
}
```

---

## 4. 任务重试机制

### 4.1 任务重试配置

```python
# Python API
@ray.remote(max_retries=3, retry_exceptions=True)
def task():
    pass

# Actor
@ray.remote(max_restarts=3, max_task_retries=-1)
class Actor:
    pass
```

### 4.2 任务重试逻辑

```cpp
void TaskManager::RetryTask(
    const TaskID &task_id,
    bool worker_died) {
  
  auto it = task_retry_info_.find(task_id);
  if (it == task_retry_info_.end()) {
    // 首次失败，创建重试信息
    TaskRetryInfo retry_info;
    retry_info.num_retries = 0;
    retry_info.max_retries = GetTaskMaxRetries(task_id);
    task_retry_info_[task_id] = retry_info;
    it = task_retry_info_.find(task_id);
  }
  
  auto &retry_info = it->second;
  
  // 1. 检查是否还可以重试
  if (retry_info.num_retries >= retry_info.max_retries) {
    RAY_LOG(ERROR) << "Task " << task_id << " exceeded max retries ("
                   << retry_info.max_retries << ")";
    
    FailTask(task_id, rpc::ErrorType::TASK_EXECUTION_EXCEPTION);
    task_retry_info_.erase(it);
    return;
  }
  
  // 2. 增加重试计数
  retry_info.num_retries++;
  
  // 3. 计算退避延迟（指数退避）
  int64_t delay_ms = CalculateBackoffDelay(retry_info.num_retries);
  
  RAY_LOG(INFO) << "Retrying task " << task_id 
                << " (attempt " << retry_info.num_retries + 1 << "/"
                << retry_info.max_retries + 1 << ")"
                << " after " << delay_ms << "ms";
  
  // 4. 调度重试
  ScheduleRetry(task_id, delay_ms);
}

int64_t TaskManager::CalculateBackoffDelay(int num_retries) {
  // 指数退避: 100ms, 200ms, 400ms, 800ms, ...
  int64_t base_delay_ms = 100;
  int64_t max_delay_ms = 30000;  // 最大30秒
  
  int64_t delay_ms = base_delay_ms * (1 << num_retries);
  return std::min(delay_ms, max_delay_ms);
}
```

### 4.3 任务失败通知

```cpp
void TaskManager::FailTask(
    const TaskID &task_id,
    rpc::ErrorType error_type) {
  
  RAY_LOG(ERROR) << "Task " << task_id << " failed permanently";
  
  // 1. 获取任务信息
  const auto &task_spec = GetTaskSpec(task_id);
  
  // 2. 构造错误
  rpc::RayErrorInfo error_info;
  error_info.set_error_type(error_type);
  error_info.set_error_message("Task execution failed");
  
  // 3. 通知调用者（通过回复RPC或设置对象错误）
  if (task_spec.IsActorTask()) {
    // Actor任务 - 通知Owner
    NotifyActorTaskFailed(task_id, error_info);
  } else {
    // 普通任务 - 设置返回对象为错误
    for (const auto &return_id : task_spec.ReturnIds()) {
      SetObjectError(return_id, error_info);
    }
  }
  
  // 4. 清理任务状态
  CleanupTaskState(task_id);
}
```

---

## 5. Actor 故障恢复

### 5.1 Actor 重启配置

```cpp
struct ActorCreationOptions {
  /// 最大重启次数（-1 = 无限）
  int max_restarts = 0;
  
  /// 最大任务重试次数
  int max_task_retries = 0;
  
  /// 重启延迟（秒）
  double restart_delay_seconds = 0.0;
};
```

### 5.2 Actor 故障检测

```cpp
void GcsActorManager::HandleWorkerDead(
    const WorkerID &worker_id,
    const NodeID &node_id) {
  
  // 1. 查找该Worker上的Actor
  ActorID actor_id = worker_to_actor_[worker_id];
  
  if (actor_id.IsNil()) {
    return;  // 不是Actor Worker
  }
  
  RAY_LOG(WARNING) << "Actor " << actor_id << " worker died";
  
  // 2. 获取Actor信息
  auto &actor_info = registered_actors_[actor_id];
  
  // 3. 更新Actor状态
  actor_info.set_state(rpc::ActorTableData::DEAD);
  
  // 4. 检查是否可以重启
  if (ShouldRestartActor(actor_id)) {
    RestartActor(actor_id);
  } else {
    FailActor(actor_id);
  }
}
```

### 5.3 Actor 重启流程

```cpp
bool GcsActorManager::ShouldRestartActor(const ActorID &actor_id) {
  auto &actor_info = registered_actors_[actor_id];
  
  // 1. 获取重启配置
  int max_restarts = actor_info.max_restarts();
  int num_restarts = actor_info.num_restarts();
  
  // 2. 检查重启次数
  if (max_restarts >= 0 && num_restarts >= max_restarts) {
    RAY_LOG(WARNING) << "Actor " << actor_id 
                     << " exceeded max restarts (" << max_restarts << ")";
    return false;
  }
  
  return true;
}

void GcsActorManager::RestartActor(const ActorID &actor_id) {
  RAY_LOG(INFO) << "Restarting actor " << actor_id;
  
  auto &actor_info = registered_actors_[actor_id];
  
  // 1. 增加重启计数
  actor_info.set_num_restarts(actor_info.num_restarts() + 1);
  
  // 2. 清理旧的Worker信息
  actor_info.clear_address();
  
  // 3. 更新状态为PENDING_RESTART
  actor_info.set_state(rpc::ActorTableData::PENDING_RESTART);
  
  // 4. 计算重启延迟
  double delay_seconds = actor_info.restart_delay_seconds();
  
  if (delay_seconds > 0) {
    // 延迟重启
    ScheduleActorRestart(actor_id, delay_seconds);
  } else {
    // 立即重启
    RescheduleActor(actor_id);
  }
}

void GcsActorManager::RescheduleActor(const ActorID &actor_id) {
  auto &actor_info = registered_actors_[actor_id];
  
  // 1. 更新状态
  actor_info.set_state(rpc::ActorTableData::PENDING_CREATION);
  
  // 2. 重新调度Actor创建
  gcs_actor_scheduler_->Schedule(
      actor_id,
      [this, actor_id](Status status, const NodeID &node_id) {
        if (status.ok()) {
          OnActorRestartSuccess(actor_id, node_id);
        } else {
          OnActorRestartFailure(actor_id, status);
        }
      });
}
```

### 5.4 Actor 状态恢复

```cpp
void CoreWorker::HandleActorRestarted(const ActorID &actor_id) {
  RAY_LOG(INFO) << "Actor " << actor_id << " restarted";
  
  // 1. 获取Actor句柄
  auto it = actor_handles_.find(actor_id);
  if (it == actor_handles_.end()) {
    return;
  }
  
  ActorHandle &handle = it->second;
  
  // 2. 清除旧的调用状态
  handle.ClearPendingCalls();
  
  // 3. 重新提交失败的任务
  for (const auto &task_spec : handle.GetFailedTasks()) {
    RAY_LOG(INFO) << "Resubmitting failed task to restarted actor";
    
    SubmitActorTask(task_spec);
  }
  
  // 4. 更新Actor地址
  UpdateActorAddress(actor_id, handle.GetNewAddress());
}
```

---

## 6. 实战示例

### 6.1 模拟Worker崩溃

```python
import ray
import os
import signal

ray.init()

@ray.remote(max_retries=3)
def crashing_task(should_crash):
    if should_crash:
        # 模拟崩溃
        os.kill(os.getpid(), signal.SIGKILL)
    return "success"

# 第一次调用会崩溃，但会重试
try:
    result = ray.get(crashing_task.remote(True), timeout=10)
except Exception as e:
    print(f"Task failed after retries: {e}")

# 第二次调用成功
result = ray.get(crashing_task.remote(False))
print(f"Task succeeded: {result}")
```

### 6.2 Actor自动重启

```python
import ray
import os
import signal

ray.init()

@ray.remote(max_restarts=3, max_task_retries=-1)
class ResilientActor:
    def __init__(self):
        self.counter = 0
        print(f"Actor initialized (restart #{self.counter})")
    
    def increment(self):
        self.counter += 1
        return self.counter
    
    def crash(self):
        print("Actor crashing...")
        os.kill(os.getpid(), signal.SIGKILL)

# 创建Actor
actor = ResilientActor.remote()

# 正常调用
print(ray.get(actor.increment.remote()))  # 1
print(ray.get(actor.increment.remote()))  # 2

# 触发崩溃
try:
    actor.crash.remote()
    time.sleep(2)  # 等待重启
except:
    pass

# Actor应该已重启，计数器重置
print(ray.get(actor.increment.remote()))  # 1 (重启后)
```

### 6.3 任务重试监控

```python
import ray
import random

ray.init()

@ray.remote(max_retries=5, retry_exceptions=True)
def flaky_task(task_id):
    # 50%概率失败
    if random.random() < 0.5:
        raise Exception(f"Task {task_id} failed randomly")
    return f"Task {task_id} succeeded"

# 提交多个任务
refs = [flaky_task.remote(i) for i in range(10)]

# 等待完成
results = []
for i, ref in enumerate(refs):
    try:
        result = ray.get(ref)
        results.append(result)
        print(f"✓ {result}")
    except Exception as e:
        print(f"✗ Task {i} failed permanently: {e}")

print(f"\nSuccess rate: {len(results)}/10")
```

### 6.4 节点故障模拟

```python
import ray
import subprocess
import time

# 启动多节点集群
ray.init(address="auto")

@ray.remote(num_cpus=1)
def long_running_task(duration):
    import time
    start = time.time()
    time.sleep(duration)
    return time.time() - start

# 获取所有节点
nodes = ray.nodes()
print(f"Cluster has {len(nodes)} nodes")

# 在不同节点上启动任务
tasks = []
for i in range(10):
    task = long_running_task.remote(30)
    tasks.append(task)

# 等待5秒
time.sleep(5)

# 模拟节点故障（Kill一个Raylet进程）
# 注意：实际环境中请勿这样做！
if len(nodes) > 1:
    # 找到非head节点
    for node in nodes:
        if not node.get('Alive', True):
            continue
        if node.get('NodeManagerAddress') != ray.get_runtime_context().get_node_ip():
            raylet_pid = node.get('raylet_pid')
            if raylet_pid:
                print(f"Killing Raylet on node (PID: {raylet_pid})...")
                # subprocess.run(['kill', '-9', str(raylet_pid)])
                print("(Skipped for safety)")
                break

# 等待任务完成（应该会重新调度）
for i, task in enumerate(tasks):
    try:
        result = ray.get(task, timeout=60)
        print(f"Task {i}: {result:.2f}s")
    except Exception as e:
        print(f"Task {i} failed: {e}")
```

### 6.5 故障恢复性能测试

```python
import ray
import time
import numpy as np

ray.init()

@ray.remote(max_retries=3)
class FailoverBenchmark:
    def __init__(self):
        self.data = np.random.rand(10000, 10000)
        self.crash_count = 0
    
    def compute(self, should_crash_at=None):
        # 模拟计算
        result = np.sum(self.data)
        
        # 在指定次数时崩溃
        if should_crash_at == self.crash_count:
            self.crash_count += 1
            import os, signal
            os.kill(os.getpid(), signal.SIGKILL)
        
        return result

# 测试无故障性能
actor = FailoverBenchmark.remote()

start = time.time()
for i in range(10):
    ray.get(actor.compute.remote())
baseline_time = time.time() - start

print(f"Baseline (no failures): {baseline_time:.2f}s")

# 测试有故障性能
actor_with_failures = FailoverBenchmark.remote()

start = time.time()
for i in range(10):
    try:
        # 在第5次调用时触发崩溃
        ray.get(actor_with_failures.compute.remote(should_crash_at=5))
    except:
        time.sleep(2)  # 等待重启
        pass

failover_time = time.time() - start

print(f"With 1 failure: {failover_time:.2f}s")
print(f"Overhead: {(failover_time/baseline_time - 1) * 100:.1f}%")
```

---

## 总结

### 故障处理关键机制

| 机制 | 检测方式 | 恢复策略 | 恢复时间 |
|------|---------|---------|---------|
| **Worker监控** | 进程退出检测 | 重启Worker + 任务重调度 | <1s |
| **心跳检测** | 定期心跳 | 超时Kill + 重试 | 1-5s |
| **节点故障** | GCS心跳 | 任务重新调度到其他节点 | 5-30s |
| **任务重试** | 异常捕获 | 指数退避重试 | ms-30s |
| **Actor重启** | Worker死亡通知 | 按配置重新创建Actor | 1-10s |

### 最佳实践

1. **合理设置重试次数**:
   ```python
   @ray.remote(max_retries=3)  # 普通任务
   def task():
       pass
   
   @ray.remote(max_restarts=-1)  # Actor无限重启
   class Actor:
       pass
   ```

2. **使用异常重试**:
   ```python
   @ray.remote(retry_exceptions=[ConnectionError, TimeoutError])
   def network_task():
       pass
   ```

3. **监控故障率**:
   - 追踪任务失败率
   - 监控Actor重启频率
   - 告警异常故障模式

4. **设计容错应用**:
   - 幂等任务设计
   - 状态检查点
   - 优雅降级

5. **测试故障场景**:
   - 定期混沌测试
   - 故障注入测试
   - 恢复时间验证

---

**相关文档**：
- [Raylet_源码阅读指南.md](./Raylet_源码阅读指南.md) - Raylet整体架构
- [Raylet_Worker管理详解.md](./Raylet_Worker管理详解.md) - Worker管理
- [GCS_故障检测详解.md](./GCS_故障检测详解.md) - GCS故障检测机制

