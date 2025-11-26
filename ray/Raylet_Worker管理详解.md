# Raylet Worker 管理详解

本文档深入解析 Ray Raylet 的 Worker 管理机制，包括 Worker 启动流程、注册和状态管理、WorkerPool 管理策略、Runtime Environment 创建以及 Worker 复用机制。

---

## 目录

1. [Worker 管理概述](#1-worker-管理概述)
2. [Worker 启动流程](#2-worker-启动流程)
3. [Worker 注册和状态管理](#3-worker-注册和状态管理)
4. [WorkerPool 管理策略](#4-workerpool-管理策略)
5. [Runtime Environment 创建](#5-runtime-environment-创建)
6. [Worker 复用机制](#6-worker-复用机制)
7. [实战示例](#7-实战示例)

---

## 1. Worker 管理概述

### 1.1 Worker 角色

**Worker** 是 Ray 中实际执行任务的进程：

```
┌─────────────────────────────────────────────────────────────────┐
│                        Worker 生命周期                           │
│                                                                 │
│  1. START    → WorkerPool 启动 Worker 进程                      │
│       │                                                         │
│       v                                                         │
│  2. REGISTER → Worker 连接 Raylet 并注册                        │
│       │                                                         │
│       v                                                         │
│  3. IDLE     → 等待分配任务                                      │
│       │                                                         │
│       v                                                         │
│  4. BUSY     → 执行任务                                          │
│       │                                                         │
│       ├──> 任务完成 ──> 返回 IDLE (复用)                         │
│       │                                                         │
│       └──> 故障/退出 ──> DEAD                                    │
└─────────────────────────────────────────────────────────────────┘
```

### 1.2 Worker 类型

| Worker 类型 | 用途 | 生命周期 | 特点 |
|-----------|------|---------|------|
| **Worker** | 执行普通任务 | 可复用 | 进程池管理 |
| **Actor Worker** | 执行 Actor 方法 | 长期运行 | 一对一绑定 |
| **Driver** | 运行主程序 | 持续到程序结束 | 不在 WorkerPool |
| **IO Worker** | 执行 I/O 操作 | 可复用 | 独立的池 |

### 1.3 核心组件

```cpp
// 来源: ray/src/ray/raylet/worker_pool.h

class WorkerPool {
 public:
  /// 启动新 Worker
  Process StartWorkerProcess(
      const Language &language,
      const rpc::WorkerType worker_type,
      const JobID &job_id,
      PopWorkerStatus *status);
  
  /// 获取空闲 Worker
  std::shared_ptr<WorkerInterface> PopWorker(const TaskSpecification &task_spec);
  
  /// 归还 Worker 到池中
  void PushWorker(std::shared_ptr<WorkerInterface> worker);
  
 private:
  /// 各状态的 Worker 列表
  std::unordered_map<WorkerState, std::vector<std::shared_ptr<WorkerInterface>>> 
      workers_by_state_;
  
  /// 启动中的 Worker
  std::unordered_map<StartupToken, Process> starting_workers_;
};
```

---

## 2. Worker 启动流程

### 2.1 启动触发

```cpp
// 来源: ray/src/ray/raylet/worker_pool.cc

std::shared_ptr<WorkerInterface> WorkerPool::PopWorker(
    const TaskSpecification &task_spec) {
  
  // 1. 查找匹配的空闲 Worker
  auto worker = FindIdleWorker(task_spec);
  
  if (worker != nullptr) {
    // 找到空闲 Worker，直接返回
    return worker;
  }
  
  // 2. 没有空闲 Worker，检查是否可以启动新的
  if (CanStartMoreWorkers()) {
    // 启动新 Worker
    StartWorkerProcess(
        task_spec.GetLanguage(),
        rpc::WorkerType::WORKER,
        task_spec.JobId(),
        /*status=*/nullptr);
  }
  
  // 3. 返回 nullptr，任务需要等待
  return nullptr;
}
```

### 2.2 Worker 进程创建

```cpp
Process WorkerPool::StartWorkerProcess(
    const Language &language,
    const rpc::WorkerType worker_type,
    const JobID &job_id,
    PopWorkerStatus *status) {
  
  RAY_LOG(DEBUG) << "Starting new worker process for job " << job_id;
  
  // 1. 生成启动令牌（唯一标识这次启动）
  StartupToken startup_token = StartupToken::NextStartupToken();
  
  // 2. 构建命令行
  std::vector<std::string> worker_command = BuildWorkerCommand(
      language,
      worker_type,
      job_id,
      startup_token);
  
  // 3. 设置环境变量
  ProcessEnvironment env = BuildWorkerEnvironment(job_id);
  
  // 4. 启动进程
  Process process(worker_command, env);
  process.Start();
  
  // 5. 记录启动信息
  starting_workers_[startup_token] = process;
  num_workers_starting_++;
  
  // 6. 设置超时检查
  ScheduleStartupTimeout(startup_token);
  
  RAY_LOG(INFO) << "Started worker process with PID: " << process.GetId()
                << ", startup token: " << startup_token;
  
  return process;
}
```

### 2.3 构建 Worker 命令

```cpp
std::vector<std::string> WorkerPool::BuildWorkerCommand(
    const Language &language,
    const rpc::WorkerType worker_type,
    const JobID &job_id,
    const StartupToken &startup_token) {
  
  std::vector<std::string> command;
  
  switch (language) {
    case Language::PYTHON: {
      // Python Worker 命令
      command.push_back(python_executable_);
      command.push_back("-u");  // 无缓冲输出
      command.push_back("-m");
      command.push_back("ray.workers.default_worker");
      
      // 添加参数
      command.push_back("--node-ip-address=" + node_manager_address_);
      command.push_back("--node-manager-port=" + 
                       std::to_string(node_manager_port_));
      command.push_back("--raylet-socket-name=" + raylet_socket_name_);
      command.push_back("--plasma-store-socket-name=" + 
                       plasma_store_socket_name_);
      command.push_back("--startup-token=" + std::to_string(startup_token));
      command.push_back("--worker-type=" + 
                       rpc::WorkerType_Name(worker_type));
      
      break;
    }
    
    case Language::JAVA: {
      // Java Worker 命令
      command.push_back("java");
      command.push_back("-classpath");
      command.push_back(java_worker_classpath_);
      command.push_back("io.ray.runtime.runner.worker.DefaultWorker");
      // ... 类似的参数
      break;
    }
    
    case Language::CPP: {
      // C++ Worker 命令
      command.push_back(cpp_worker_executable_);
      // ... 参数
      break;
    }
  }
  
  return command;
}
```

### 2.4 Worker 初始化（Worker 侧）

```python
# 来源: python/ray/workers/default_worker.py

def main():
    # 1. 解析命令行参数
    parser = argparse.ArgumentParser()
    parser.add_argument("--node-ip-address", required=True)
    parser.add_argument("--node-manager-port", type=int, required=True)
    parser.add_argument("--raylet-socket-name", required=True)
    parser.add_argument("--plasma-store-socket-name", required=True)
    parser.add_argument("--startup-token", type=int, required=True)
    parser.add_argument("--worker-type", required=True)
    args = parser.parse_args()
    
    # 2. 连接到 Plasma Store
    plasma_client = plasma.connect(
        args.plasma_store_socket_name,
        timeout_ms=1000)
    
    # 3. 创建 Core Worker
    core_worker = ray._private.worker.Worker()
    
    # 4. 连接到 Raylet
    core_worker.connect(
        node_ip_address=args.node_ip_address,
        raylet_socket_name=args.raylet_socket_name,
        startup_token=args.startup_token,
        worker_type=args.worker_type)
    
    # 5. 进入事件循环
    core_worker.run_event_loop()
```

---

## 3. Worker 注册和状态管理

### 3.1 Worker 注册流程

```cpp
// 来源: ray/src/ray/raylet/node_manager.cc

void NodeManager::HandleRegisterWorker(
    rpc::RegisterWorkerRequest request,
    rpc::RegisterWorkerReply *reply,
    rpc::SendReplyCallback send_reply_callback) {
  
  // 1. 提取注册信息
  WorkerID worker_id = WorkerID::FromBinary(request.worker_id());
  pid_t worker_pid = request.worker_pid();
  StartupToken startup_token = request.startup_token();
  Language language = request.language();
  
  RAY_LOG(INFO) << "Worker " << worker_id << " registering, PID: " << worker_pid;
  
  // 2. 验证启动令牌
  if (!worker_pool_->ValidateStartupToken(startup_token)) {
    RAY_LOG(ERROR) << "Invalid startup token: " << startup_token;
    reply->set_success(false);
    send_reply_callback(Status::Invalid("Invalid startup token"), 
                       nullptr, nullptr);
    return;
  }
  
  // 3. 创建 Worker 对象
  auto worker = std::make_shared<Worker>(
      worker_id,
      worker_pid,
      language,
      node_manager_port_,
      GetWorkerRpcClient(request.worker_address()));
  
  // 4. 注册到 WorkerPool
  worker_pool_->RegisterWorker(worker, startup_token);
  
  // 5. 返回配置信息
  reply->set_success(true);
  reply->set_worker_type(rpc::WorkerType::WORKER);
  
  // 6. 发送回复
  send_reply_callback(Status::OK(), nullptr, nullptr);
  
  RAY_LOG(INFO) << "Worker " << worker_id << " registered successfully";
}
```

### 3.2 Worker 状态转换

```cpp
enum class WorkerState {
  /// Worker 正在启动
  STARTING,
  
  /// Worker 已注册，空闲中
  IDLE,
  
  /// Worker 正在执行任务
  BUSY,
  
  /// Worker 已死亡或退出
  DEAD
};

void WorkerPool::TransitionWorkerState(
    std::shared_ptr<WorkerInterface> worker,
    WorkerState new_state) {
  
  WorkerState old_state = worker->GetState();
  
  RAY_LOG(DEBUG) << "Worker " << worker->WorkerId() 
                 << " state: " << WorkerStateToString(old_state)
                 << " -> " << WorkerStateToString(new_state);
  
  // 1. 从旧状态列表移除
  auto &old_list = workers_by_state_[old_state];
  auto it = std::find(old_list.begin(), old_list.end(), worker);
  if (it != old_list.end()) {
    old_list.erase(it);
  }
  
  // 2. 更新 Worker 状态
  worker->SetState(new_state);
  
  // 3. 加入新状态列表
  if (new_state != WorkerState::DEAD) {
    workers_by_state_[new_state].push_back(worker);
  }
  
  // 4. 触发状态变更回调
  if (state_change_callback_) {
    state_change_callback_(worker, old_state, new_state);
  }
}
```

### 3.3 Worker 心跳监控

```cpp
void WorkerPool::CheckWorkerHealth() {
  int64_t now_ms = current_time_ms();
  
  std::vector<std::shared_ptr<WorkerInterface>> dead_workers;
  
  // 1. 检查所有 BUSY 状态的 Worker
  for (const auto &worker : workers_by_state_[WorkerState::BUSY]) {
    int64_t last_heartbeat_ms = worker->GetLastHeartbeatTime();
    
    // 2. 如果超过超时时间没有心跳
    if (now_ms - last_heartbeat_ms > worker_timeout_ms_) {
      RAY_LOG(WARNING) << "Worker " << worker->WorkerId() 
                       << " timed out (no heartbeat for "
                       << (now_ms - last_heartbeat_ms) << "ms)";
      
      dead_workers.push_back(worker);
    }
  }
  
  // 3. 处理超时的 Worker
  for (const auto &worker : dead_workers) {
    HandleWorkerDead(worker, /*intentional=*/false);
  }
}
```

---

## 4. WorkerPool 管理策略

### 4.1 软限制和硬限制

```cpp
// 来源: ray/src/ray/raylet/worker_pool.h

struct WorkerPoolConfig {
  /// 软限制：目标 Worker 数量
  int num_workers_soft_limit = 0;
  
  /// 硬限制：最大 Worker 数量
  int maximum_startup_concurrency = 10;
  
  /// 每种语言的最大 Worker 数
  std::unordered_map<Language, int> max_workers_per_language;
  
  /// Worker 启动超时（毫秒）
  int starting_worker_timeout_ms = 60000;
};
```

### 4.2 启动策略

```cpp
bool WorkerPool::CanStartMoreWorkers() const {
  // 1. 检查正在启动的 Worker 数量
  if (num_workers_starting_ >= maximum_startup_concurrency_) {
    RAY_LOG(DEBUG) << "Too many workers starting ("
                   << num_workers_starting_ << ")";
    return false;
  }
  
  // 2. 检查总 Worker 数量
  int total_workers = GetTotalWorkerCount();
  if (max_workers_per_node_ > 0 && 
      total_workers >= max_workers_per_node_) {
    RAY_LOG(DEBUG) << "Reached max workers per node (" 
                   << max_workers_per_node_ << ")";
    return false;
  }
  
  // 3. 检查语言特定限制
  // ...
  
  return true;
}
```

### 4.3 预热策略

```cpp
void WorkerPool::WarmupWorkerPool() {
  RAY_LOG(INFO) << "Warming up worker pool with " 
                << num_workers_soft_limit_ << " workers";
  
  // 为每种语言启动初始 Worker
  for (const auto &[language, target_count] : workers_per_language_) {
    int current_count = GetWorkerCount(language);
    int to_start = std::max(0, target_count - current_count);
    
    for (int i = 0; i < to_start && CanStartMoreWorkers(); i++) {
      StartWorkerProcess(
          language,
          rpc::WorkerType::WORKER,
          JobID::Nil(),  // 不绑定特定 Job
          /*status=*/nullptr);
    }
  }
}
```

### 4.4 动态调整

```cpp
void WorkerPool::AdjustWorkerPool() {
  // 1. 统计需求
  int demand = GetPendingTaskCount();
  int supply = GetIdleWorkerCount();
  int gap = demand - supply;
  
  if (gap > 0) {
    // 2. 需要更多 Worker
    int to_start = std::min(gap, maximum_startup_concurrency_);
    
    RAY_LOG(INFO) << "Starting " << to_start << " workers to meet demand";
    
    for (int i = 0; i < to_start && CanStartMoreWorkers(); i++) {
      StartWorkerProcess(
          Language::PYTHON,  // 根据需求选择语言
          rpc::WorkerType::WORKER,
          JobID::Nil(),
          /*status=*/nullptr);
    }
    
  } else if (gap < -worker_idle_threshold_) {
    // 3. Worker 过多，考虑回收
    int to_kill = std::min(-gap - worker_idle_threshold_, 
                          GetIdleWorkerCount());
    
    RAY_LOG(INFO) << "Killing " << to_kill << " idle workers";
    
    KillIdleWorkers(to_kill);
  }
}
```

### 4.5 Worker 回收

```cpp
void WorkerPool::KillIdleWorkers(int count) {
  auto &idle_workers = workers_by_state_[WorkerState::IDLE];
  
  int killed = 0;
  auto it = idle_workers.begin();
  
  while (it != idle_workers.end() && killed < count) {
    auto worker = *it;
    
    // 保留一些基本 Worker
    if (GetIdleWorkerCount() <= num_workers_soft_limit_) {
      break;
    }
    
    RAY_LOG(DEBUG) << "Killing idle worker: " << worker->WorkerId();
    
    // 发送退出信号
    rpc::ExitWorkerRequest request;
    worker->rpc_client()->Exit(
        request,
        [](const Status &status, const rpc::ExitWorkerReply &reply) {
          // 回调
        });
    
    // 从池中移除
    it = idle_workers.erase(it);
    killed++;
  }
}
```

---

## 5. Runtime Environment 创建

### 5.1 Runtime Environment 概念

**Runtime Environment** 定义了任务/Actor 的执行环境：

```python
# Python 示例
runtime_env = {
    "pip": ["requests==2.28.0", "numpy"],
    "env_vars": {"MY_VAR": "value"},
    "working_dir": "/path/to/code",
    "conda": "my_conda_env",
    "container": {"image": "rayproject/ray:latest"}
}

@ray.remote(runtime_env=runtime_env)
def task():
    import requests
    return requests.__version__
```

### 5.2 Runtime Environment 创建流程

```cpp
// 来源: ray/src/ray/raylet/agent_manager.cc

void AgentManager::CreateRuntimeEnv(
    const JobID &job_id,
    const rpc::RuntimeEnv &runtime_env_pb,
    CreateRuntimeEnvCallback callback) {
  
  RAY_LOG(INFO) << "Creating runtime env for job " << job_id;
  
  // 1. 序列化 Runtime Env
  std::string serialized_runtime_env = 
      runtime_env_pb.SerializeAsString();
  
  // 2. 发送到 Dashboard Agent
  rpc::CreateRuntimeEnvRequest request;
  request.set_job_id(job_id.Binary());
  request.set_serialized_runtime_env(serialized_runtime_env);
  
  agent_client_->CreateRuntimeEnv(
      request,
      [this, job_id, callback](
          const Status &status,
          const rpc::CreateRuntimeEnvReply &reply) {
        
        if (!status.ok()) {
          RAY_LOG(ERROR) << "Failed to create runtime env: " 
                        << status.message();
          callback(status, "");
          return;
        }
        
        // 3. 获取 Runtime Env URI
        std::string runtime_env_uri = reply.runtime_env_uri();
        
        RAY_LOG(INFO) << "Runtime env created: " << runtime_env_uri;
        
        // 4. 缓存结果
        runtime_env_cache_[job_id] = runtime_env_uri;
        
        callback(Status::OK(), runtime_env_uri);
      });
}
```

### 5.3 Worker 启动时的 Runtime Env

```cpp
Process WorkerPool::StartWorkerProcessWithRuntimeEnv(
    const TaskSpecification &task_spec) {
  
  const auto &runtime_env = task_spec.RuntimeEnv();
  
  if (runtime_env.has_value()) {
    // 1. 等待 Runtime Env 创建完成
    std::string runtime_env_uri = WaitForRuntimeEnv(
        task_spec.JobId(),
        runtime_env.value());
    
    // 2. 使用 Runtime Env 启动 Worker
    ProcessEnvironment env = BuildWorkerEnvironment(task_spec.JobId());
    env["RAY_RUNTIME_ENV_URI"] = runtime_env_uri;
    
    // 3. 如果是容器环境
    if (runtime_env.value().has_container()) {
      return StartWorkerInContainer(task_spec, env);
    }
  }
  
  // 4. 正常启动
  return StartWorkerProcess(
      task_spec.GetLanguage(),
      rpc::WorkerType::WORKER,
      task_spec.JobId(),
      /*status=*/nullptr);
}
```

### 5.4 Runtime Env 缓存

```cpp
class RuntimeEnvManager {
 public:
  /// 获取或创建 Runtime Env
  void GetOrCreate(
      const JobID &job_id,
      const rpc::RuntimeEnv &runtime_env,
      std::function<void(const std::string &uri)> callback) {
    
    // 1. 计算 Runtime Env hash
    std::string env_hash = ComputeRuntimeEnvHash(runtime_env);
    
    // 2. 检查缓存
    auto it = runtime_env_cache_.find(env_hash);
    if (it != runtime_env_cache_.end()) {
      RAY_LOG(DEBUG) << "Runtime env cache hit: " << env_hash;
      callback(it->second);
      return;
    }
    
    // 3. 缓存未命中，创建新的
    CreateRuntimeEnv(
        job_id,
        runtime_env,
        [this, env_hash, callback](
            const Status &status,
            const std::string &uri) {
          
          if (status.ok()) {
            // 4. 加入缓存
            runtime_env_cache_[env_hash] = uri;
          }
          
          callback(uri);
        });
  }
  
 private:
  /// Runtime Env 缓存（hash -> URI）
  std::unordered_map<std::string, std::string> runtime_env_cache_;
};
```

---

## 6. Worker 复用机制

### 6.1 Worker 复用策略

```cpp
std::shared_ptr<WorkerInterface> WorkerPool::FindIdleWorker(
    const TaskSpecification &task_spec) {
  
  auto &idle_workers = workers_by_state_[WorkerState::IDLE];
  
  // 1. 按优先级查找匹配的 Worker
  for (auto &worker : idle_workers) {
    // 1a. 检查语言匹配
    if (worker->GetLanguage() != task_spec.GetLanguage()) {
      continue;
    }
    
    // 1b. 检查 Job ID 匹配（优先复用同 Job 的 Worker）
    if (worker->GetAssignedJobId() == task_spec.JobId()) {
      RAY_LOG(DEBUG) << "Reusing worker " << worker->WorkerId() 
                     << " for job " << task_spec.JobId();
      return worker;
    }
  }
  
  // 2. 如果没有完全匹配，查找可重用的 Worker
  for (auto &worker : idle_workers) {
    if (worker->GetLanguage() != task_spec.GetLanguage()) {
      continue;
    }
    
    // 2a. 检查是否可以切换到新 Job
    if (CanReuseWorkerForDifferentJob(worker, task_spec)) {
      // 2b. 准备 Worker（可能需要清理状态）
      PrepareWorkerForNewJob(worker, task_spec.JobId());
      return worker;
    }
  }
  
  // 3. 没有找到可复用的 Worker
  return nullptr;
}
```

### 6.2 Worker 状态清理

```cpp
void WorkerPool::PrepareWorkerForNewJob(
    std::shared_ptr<WorkerInterface> worker,
    const JobID &new_job_id) {
  
  RAY_LOG(DEBUG) << "Preparing worker " << worker->WorkerId() 
                 << " for new job " << new_job_id;
  
  // 1. 更新 Worker 的 Job ID
  worker->AssignJobId(new_job_id);
  
  // 2. 清理旧的任务状态
  worker->ClearAllocatedInstances();
  
  // 3. 如果需要，清理 Runtime Env
  if (worker->GetRuntimeEnvHash() != "") {
    // 通知 Worker 切换 Runtime Env
    rpc::SwitchRuntimeEnvRequest request;
    request.set_job_id(new_job_id.Binary());
    
    worker->rpc_client()->SwitchRuntimeEnv(
        request,
        [](const Status &status, const rpc::SwitchRuntimeEnvReply &reply) {
          // 回调
        });
  }
}
```

### 6.3 任务完成后的 Worker 处理

```cpp
void NodeManager::HandleTaskFinished(
    const TaskID &task_id,
    std::shared_ptr<WorkerInterface> worker) {
  
  RAY_LOG(DEBUG) << "Task " << task_id << " finished on worker " 
                 << worker->WorkerId();
  
  // 1. 释放资源
  local_resource_manager_->FreeTaskResourceInstances(
      worker->GetAllocatedInstances());
  
  worker->ClearAllocatedInstances();
  
  // 2. 清理任务状态
  worker->SetAssignedTaskId(TaskID::Nil());
  
  // 3. 决定是否复用 Worker
  bool should_reuse = ShouldReuseWorker(worker);
  
  if (should_reuse) {
    // 3a. 归还到 Worker Pool
    worker_pool_->PushWorker(worker);
    
    // 3b. 尝试分配新任务
    local_task_manager_->DispatchTasks();
    
  } else {
    // 3c. 退出 Worker
    RAY_LOG(DEBUG) << "Worker " << worker->WorkerId() 
                   << " will not be reused";
    
    worker_pool_->DisconnectWorker(
        worker,
        /*intentional=*/true);
  }
}
```

### 6.4 复用决策

```cpp
bool NodeManager::ShouldReuseWorker(
    std::shared_ptr<WorkerInterface> worker) const {
  
  // 1. Actor Worker 不复用（一直运行直到 Actor 销毁）
  if (worker->GetWorkerType() == rpc::WorkerType::ACTOR) {
    return false;
  }
  
  // 2. 检查 Worker 运行时间
  int64_t runtime_ms = worker->GetTotalRuntime();
  if (runtime_ms > max_worker_lifetime_ms_) {
    RAY_LOG(DEBUG) << "Worker lifetime exceeded: " << runtime_ms << "ms";
    return false;
  }
  
  // 3. 检查 Worker 执行的任务数
  int num_tasks = worker->GetNumTasksExecuted();
  if (num_tasks > max_tasks_per_worker_) {
    RAY_LOG(DEBUG) << "Worker task count exceeded: " << num_tasks;
    return false;
  }
  
  // 4. 检查内存使用（防止内存泄漏）
  int64_t memory_mb = worker->GetMemoryUsage() / (1024 * 1024);
  if (memory_mb > max_worker_memory_mb_) {
    RAY_LOG(WARNING) << "Worker memory usage too high: " << memory_mb << " MB";
    return false;
  }
  
  // 5. 默认复用
  return true;
}
```

---

## 7. 实战示例

### 7.1 监控 Worker Pool

```python
import ray
import time

ray.init(address="auto")

def monitor_worker_pool():
    """监控 Worker Pool 状态"""
    
    while True:
        # 使用内部 API 获取 Worker 信息
        from ray._private.worker import global_worker
        
        print("\n=== Worker Pool Status ===")
        print(f"Time: {time.strftime('%H:%M:%S')}")
        
        # 获取节点信息
        nodes = ray.nodes()
        for node in nodes:
            if node['Alive']:
                print(f"\nNode: {node['NodeID']}")
                print(f"  Raylet PID: {node.get('raylet_pid', 'N/A')}")
                
                # 注意：这些是内部指标，可能随版本变化
                if 'WorkersStarted' in node:
                    print(f"  Workers Started: {node['WorkersStarted']}")
                if 'WorkersIdle' in node:
                    print(f"  Workers Idle: {node['WorkersIdle']}")
        
        time.sleep(5)

# 在后台运行监控
import threading
monitor_thread = threading.Thread(target=monitor_worker_pool, daemon=True)
monitor_thread.start()

# 创建一些任务
@ray.remote
def task(i):
    time.sleep(1)
    return i

results = ray.get([task.remote(i) for i in range(20)])
```

### 7.2 测试 Worker 复用

```python
import ray
import os

ray.init(num_cpus=4)

# 记录 Worker PID
worker_pids = set()

@ray.remote
def get_worker_pid():
    return os.getpid()

# 执行多个任务
for i in range(10):
    pid = ray.get(get_worker_pid.remote())
    worker_pids.add(pid)
    print(f"Task {i}: Worker PID {pid}")
    time.sleep(0.5)

print(f"\nTotal unique workers used: {len(worker_pids)}")
print("Worker PIDs:", worker_pids)

# 验证 Worker 复用
if len(worker_pids) < 10:
    print("✓ Workers were reused!")
else:
    print("✗ No worker reuse detected")
```

### 7.3 Runtime Environment 示例

```python
import ray

ray.init()

# 定义不同的 Runtime Environments
runtime_env_1 = {
    "pip": ["requests==2.28.0"],
    "env_vars": {"ENV": "prod"}
}

runtime_env_2 = {
    "pip": ["numpy==1.23.0"],
    "env_vars": {"ENV": "dev"}
}

# 使用不同 Runtime Env 的任务
@ray.remote(runtime_env=runtime_env_1)
def task_with_requests():
    import requests
    import os
    return {
        "requests_version": requests.__version__,
        "env": os.environ.get("ENV"),
        "pid": os.getpid()
    }

@ray.remote(runtime_env=runtime_env_2)
def task_with_numpy():
    import numpy
    import os
    return {
        "numpy_version": numpy.__version__,
        "env": os.environ.get("ENV"),
        "pid": os.getpid()
    }

# 执行任务
result1 = ray.get(task_with_requests.remote())
result2 = ray.get(task_with_numpy.remote())

print("Task 1 (requests):", result1)
print("Task 2 (numpy):", result2)

# 验证不同的 Runtime Env 使用不同的 Worker
if result1["pid"] != result2["pid"]:
    print("✓ Different runtime envs use different workers")
```

### 7.4 Worker 生命周期测试

```python
import ray
import time

ray.init()

# 配置 Worker 生命周期限制
# 注意：这些是内部配置，实际使用可能需要通过环境变量设置

@ray.remote
class WorkerLifecycleMonitor:
    def __init__(self):
        self.start_time = time.time()
        self.task_count = 0
    
    def execute_task(self):
        self.task_count += 1
        lifetime = time.time() - self.start_time
        return {
            "task_count": self.task_count,
            "lifetime_seconds": lifetime,
            "pid": os.getpid()
        }

# 创建 Actor
monitor = WorkerLifecycleMonitor.remote()

# 多次调用
for i in range(50):
    result = ray.get(monitor.execute_task.remote())
    print(f"Call {i}: {result}")
    time.sleep(0.1)
```

### 7.5 Worker 预热

```python
import ray
import time

def warmup_worker_pool(num_workers=10):
    """预热 Worker Pool"""
    
    print(f"Warming up {num_workers} workers...")
    
    @ray.remote
    def warmup_task():
        import sys
        return sys.executable
    
    # 并发启动多个任务以触发 Worker 创建
    start_time = time.time()
    refs = [warmup_task.remote() for _ in range(num_workers)]
    ray.get(refs)
    
    elapsed = time.time() - start_time
    print(f"Worker pool warmed up in {elapsed:.2f}s")
    
    return elapsed

ray.init()

# 预热
warmup_time = warmup_worker_pool(10)

# 测试预热后的性能
@ray.remote
def test_task():
    return 1

# 预热后任务应该立即执行
start = time.time()
ray.get([test_task.remote() for _ in range(10)])
execution_time = time.time() - start

print(f"Post-warmup execution time: {execution_time:.2f}s")
```

### 7.6 Worker 故障恢复测试

```python
import ray
import os
import signal

ray.init()

@ray.remote
class SelfDestructingActor:
    def __init__(self):
        self.call_count = 0
    
    def increment(self):
        self.call_count += 1
        
        # 第 5 次调用时自杀
        if self.call_count == 5:
            print("Actor self-destructing...")
            os.kill(os.getpid(), signal.SIGKILL)
        
        return self.call_count

# 创建 Actor（启用重启）
actor = SelfDestructingActor.options(
    max_restarts=3,
    max_task_retries=-1  # 无限重试
).remote()

# 多次调用
try:
    for i in range(10):
        result = ray.get(actor.increment.remote())
        print(f"Call {i}: count = {result}")
        time.sleep(0.5)
except Exception as e:
    print(f"Error: {e}")

print("Actor survived and was restarted!")
```

---

## 总结

### Worker 管理关键机制

| 机制 | 实现 | 优势 |
|------|------|------|
| **进程池管理** | WorkerPool 统一管理 | 高效复用，减少启动开销 |
| **软硬限制** | 软限制 + 硬限制 | 平衡性能和资源使用 |
| **状态机** | STARTING → IDLE → BUSY | 清晰的生命周期管理 |
| **Runtime Env** | 环境隔离 | 支持多种依赖配置 |
| **智能复用** | 生命周期/内存检查 | 防止资源泄漏 |
| **预热机制** | 提前启动 Worker | 降低首次任务延迟 |

### 最佳实践

1. **合理设置 Worker 数量**:
   ```bash
   ray start --num-workers=8  # 根据 CPU 核心数
   ```

2. **使用 Runtime Env 隔离环境**:
   ```python
   @ray.remote(runtime_env={"pip": ["requests"]})
   def task():
       pass
   ```

3. **监控 Worker 健康**:
   - 检查 Worker 启动失败
   - 监控 Worker 内存使用
   - 追踪 Worker 复用率

4. **优化 Worker 生命周期**:
   - 设置合理的 Worker 超时
   - 定期回收空闲 Worker
   - 限制单个 Worker 执行的任务数

5. **处理 Worker 故障**:
   ```python
   # 启用自动重启
   @ray.remote(max_restarts=3)
   class Actor:
       pass
   ```

---

**相关文档**：
- [Raylet_源码阅读指南.md](./Raylet_源码阅读指南.md) - Raylet 整体架构
- [Raylet_启动初始化详解.md](./Raylet_启动初始化详解.md) - 启动流程
- [Raylet_任务调度详解.md](./Raylet_任务调度详解.md) - 任务调度机制
- [Raylet_资源管理详解.md](./Raylet_资源管理详解.md) - 资源管理机制

