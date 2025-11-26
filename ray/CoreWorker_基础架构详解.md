# Core Worker 基础架构详解

本文档深入解析 Ray Core Worker 的基础架构，包括 CoreWorker 类的整体结构、CoreWorkerProcess 的生命周期、Worker 的启动和注册流程，以及与 Raylet 的连接过程。

---

## 目录

1. [基础架构概述](#1-基础架构概述)
2. [CoreWorker 类的整体结构](#2-coreworker-类的整体结构)
3. [CoreWorkerProcess 生命周期](#3-coreworkerprocess-生命周期)
4. [Worker 启动和注册流程](#4-worker-启动和注册流程)
5. [与 Raylet 的连接过程](#5-与-raylet-的连接过程)
6. [实战示例](#6-实战示例)

---

## 1. 基础架构概述

### 1.1 Core Worker 在 Ray 中的角色

```
Ray 分布式架构中的 Core Worker：

                    ┌─────────────────┐
                    │   GCS Cluster   │
                    │  (元数据中心)    │
                    └────────┬────────┘
                             │
                    ┌────────┴────────┐
                    │     Raylet      │
                    │  (节点调度器)    │
                    └────────┬────────┘
                             │
        ┌────────────────────┼────────────────────┐
        │                    │                    │
        v                    v                    v
  ┌──────────┐         ┌──────────┐         ┌──────────┐
  │CoreWorker│         │CoreWorker│         │CoreWorker│
  │(Driver)  │         │(Worker)  │         │(Worker)  │
  └──────────┘         └──────────┘         └──────────┘
   主程序进程            任务执行进程          任务执行进程
```

### 1.2 Core Worker 的核心职责

| 职责 | 描述 | 涉及组件 |
|------|------|---------|
| **进程管理** | 管理 Worker 进程的生命周期 | CoreWorkerProcess |
| **任务执行** | 接收和执行分布式任务 | TaskExecutionInterface |
| **对象管理** | 管理分布式对象的创建和访问 | ReferenceCounter, MemoryStore |
| **Actor 管理** | 管理有状态 Actor 的生命周期 | ActorManager |
| **通信协调** | 与其他组件进行 RPC 通信 | gRPC Server/Clients |

### 1.3 Core Worker 类型

```cpp
// 来源: ray/src/ray/common/task/task_common.h

enum class WorkerType : int {
  /// Driver 进程 (ray.init() 的进程)
  DRIVER = 0,
  
  /// Worker 进程 (执行普通任务)
  WORKER = 1,
  
  /// Spill Worker (对象溢出操作)
  SPILL_WORKER = 2,
  
  /// Restore Worker (对象恢复操作)
  RESTORE_WORKER = 3
};
```

---

## 2. CoreWorker 类的整体结构

### 2.1 CoreWorker 类定义

```cpp
// 来源: ray/src/ray/core_worker/core_worker.h

class CoreWorker {
 public:
  /// 构造函数
  CoreWorker(
      CoreWorkerOptions options,
      std::unique_ptr<WorkerContext> worker_context,
      instrumented_io_context &io_service,
      std::unique_ptr<rpc::ClientCallManager> client_call_manager,
      std::shared_ptr<rpc::CoreWorkerClientPool> core_worker_client_pool,
      std::shared_ptr<rpc::RayletClientPool> raylet_client_pool,
      std::shared_ptr<PeriodicalRunnerInterface> periodical_runner,
      std::unique_ptr<rpc::GrpcServer> core_worker_server,
      rpc::Address rpc_address,
      std::shared_ptr<gcs::GcsClient> gcs_client,
      // ... 更多参数
  );
  
  /// 析构函数
  ~CoreWorker();
  
  // ==================== 公共接口 ====================
  
  /// 连接到 Raylet
  Status ConnectToRaylet();
  
  /// 断开连接
  void Disconnect();
  
  /// 启动 RPC 服务
  void StartExecutingTasks();
  
  // ==================== 任务接口 ====================
  
  /// 提交普通任务
  Status SubmitTask(
      const RayFunction &function,
      const std::vector<std::unique_ptr<TaskArg>> &args,
      const TaskOptions &task_options,
      std::vector<rpc::ObjectReference> *return_refs,
      int max_retries);
  
  /// 提交 Actor 任务
  Status SubmitActorTask(
      const ActorID &actor_id,
      const RayFunction &function,
      const std::vector<std::unique_ptr<TaskArg>> &args,
      const TaskOptions &task_options,
      std::vector<rpc::ObjectReference> *return_refs);
  
  // ==================== 对象接口 ====================
  
  /// 存储对象
  Status Put(
      const RayObject &object,
      const std::vector<ObjectID> &contained_object_ids,
      ObjectID *object_id);
  
  /// 获取对象
  Status Get(
      const std::vector<ObjectID> &ids,
      int64_t timeout_ms,
      std::vector<std::shared_ptr<RayObject>> *results);
  
  // ==================== Actor 接口 ====================
  
  /// 创建 Actor
  Status CreateActor(
      const RayFunction &function,
      const std::vector<std::unique_ptr<TaskArg>> &args,
      const ActorCreationOptions &actor_creation_options,
      ActorID *return_actor_id);
  
 private:
  // ==================== 核心成员变量 ====================
  
  /// Worker 配置选项
  CoreWorkerOptions options_;
  
  /// Worker 上下文
  std::unique_ptr<WorkerContext> worker_context_;
  
  /// IO 事件循环
  instrumented_io_context &io_service_;
  
  /// RPC 客户端管理器
  std::unique_ptr<rpc::ClientCallManager> client_call_manager_;
  
  /// Core Worker 客户端池
  std::shared_ptr<rpc::CoreWorkerClientPool> core_worker_client_pool_;
  
  /// Raylet 客户端池
  std::shared_ptr<rpc::RayletClientPool> raylet_client_pool_;
  
  /// 定期任务运行器
  std::shared_ptr<PeriodicalRunnerInterface> periodical_runner_;
  
  /// gRPC 服务器
  std::unique_ptr<rpc::GrpcServer> core_worker_server_;
  
  /// RPC 地址
  rpc::Address rpc_address_;
  
  /// GCS 客户端
  std::shared_ptr<gcs::GcsClient> gcs_client_;
  
  /// 本地 Raylet 客户端
  std::shared_ptr<RayletClientInterface> local_raylet_rpc_client_;
  
  /// IO 线程
  boost::thread &io_thread_;
  
  /// 引用计数器
  std::shared_ptr<ReferenceCounter> reference_counter_;
  
  /// 内存对象存储
  std::shared_ptr<CoreWorkerMemoryStore> memory_store_;
  
  /// Plasma Store 提供者
  std::shared_ptr<CoreWorkerPlasmaStoreProvider> plasma_store_provider_;
  
  /// 任务管理器
  std::shared_ptr<TaskManager> task_manager_;
  
  /// Actor 管理器
  std::unique_ptr<ActorManager> actor_manager_;
  
  /// 普通任务提交器
  std::unique_ptr<NormalTaskSubmitter> normal_task_submitter_;
  
  /// Actor 任务提交器
  std::unique_ptr<ActorTaskSubmitter> actor_task_submitter_;
};
```

### 2.2 CoreWorkerOptions 配置

```cpp
// 来源: ray/src/ray/core_worker/common.h

struct CoreWorkerOptions {
  /// Worker 类型
  WorkerType worker_type = WorkerType::WORKER;
  
  /// 编程语言
  Language language = Language::PYTHON;
  
  /// Worker 的 IP 地址
  std::string node_ip_address;
  
  /// Worker 监听端口
  int node_manager_port = 0;
  
  /// Raylet socket 路径
  std::string raylet_socket_name;
  
  /// Plasma store socket 路径
  std::string store_socket;
  
  /// Job ID
  JobID job_id;
  
  /// GCS 配置
  gcs::GcsClientOptions gcs_options;
  
  /// 任务执行回调
  TaskExecutionCallback task_execution_callback;
  
  /// 资源配置
  std::unordered_map<std::string, double> resource_ids;
  
  /// 是否启用日志
  bool enable_logging = true;
  
  /// 日志目录
  std::string log_dir;
  
  /// Metrics 导出端口
  int metrics_agent_port = -1;
  
  /// 是否是本地模式
  bool is_local_mode = false;
  
  /// 对象存储内存限制
  int64_t object_store_memory = 0;
};
```

### 2.3 核心子组件

```
CoreWorker 内部组件架构：

┌─────────────────────────────────────────────────────────────────┐
│                        CoreWorker                                │
│                                                                  │
│  ┌────────────────────┐  ┌────────────────────┐                │
│  │ ReferenceCounter   │  │  MemoryStore       │ 对象管理       │
│  │ - 引用计数         │  │  - 内存缓存        │                │
│  │ - GC 管理          │  │  - 快速访问        │                │
│  └────────────────────┘  └────────────────────┘                │
│                                                                  │
│  ┌────────────────────┐  ┌────────────────────┐                │
│  │ TaskManager        │  │ ActorManager       │ 任务/Actor     │
│  │ - 任务追踪         │  │ - Actor 状态       │                │
│  │ - 依赖管理         │  │ - 调用管理         │                │
│  └────────────────────┘  └────────────────────┘                │
│                                                                  │
│  ┌────────────────────┐  ┌────────────────────┐                │
│  │NormalTaskSubmitter │  │ActorTaskSubmitter  │ 任务提交       │
│  │ - 普通任务         │  │ - Actor 方法       │                │
│  └────────────────────┘  └────────────────────┘                │
│                                                                  │
│  ┌────────────────────┐  ┌────────────────────┐                │
│  │ gRPC Server        │  │ RPC Client Pool    │ 网络通信       │
│  │ - 接收请求         │  │ - 发送请求         │                │
│  └────────────────────┘  └────────────────────┘                │
└─────────────────────────────────────────────────────────────────┘
```

---

## 3. CoreWorkerProcess 生命周期

### 3.1 CoreWorkerProcess 类

```cpp
// 来源: ray/src/ray/core_worker/core_worker_process.h

class CoreWorkerProcess {
 public:
  /// 初始化 Core Worker 进程
  static void Initialize(const CoreWorkerOptions &options);
  
  /// 获取 Core Worker 实例
  static CoreWorker &GetCoreWorker();
  
  /// 尝试获取 Core Worker
  static std::shared_ptr<CoreWorker> TryGetWorker();
  
  /// 检查是否已初始化
  static bool IsInitialized();
  
  /// 关闭 (Driver 专用)
  static void Shutdown();
  
  /// 运行任务执行循环 (Worker 专用)
  static void RunTaskExecutionLoop();
};
```

### 3.2 进程初始化流程

```
Python: ray.init() 或 ray 启动 Worker
      │
      v
┌─────────────────────────────────────────────────────────────────┐
│  1. CoreWorkerProcess::Initialize()                             │
│     - 创建全局 CoreWorkerProcess 实例                           │
│     - 解析 CoreWorkerOptions                                    │
│     - 设置信号处理器                                             │
└─────────────────────────────────────────────────────────────────┘
      │
      v
┌─────────────────────────────────────────────────────────────────┐
│  2. CoreWorkerProcessImpl 构造                                  │
│     - 创建 IO 线程                                               │
│     - 初始化 IO service                                          │
│     - 创建 GCS 客户端                                            │
└─────────────────────────────────────────────────────────────────┘
      │
      v
┌─────────────────────────────────────────────────────────────────┐
│  3. CreateCoreWorker()                                          │
│     - 生成 WorkerID                                              │
│     - 创建 WorkerContext                                         │
│     - 初始化所有子组件                                           │
│     - 构造 CoreWorker 实例                                       │
└─────────────────────────────────────────────────────────────────┘
      │
      v
┌─────────────────────────────────────────────────────────────────┐
│  4. 连接到 Raylet                                               │
│     - CoreWorker::ConnectToRaylet()                             │
│     - 注册 Worker 信息                                          │
└─────────────────────────────────────────────────────────────────┘
      │
      v
┌─────────────────────────────────────────────────────────────────┐
│  5. 启动服务 (根据 Worker 类型)                                 │
│     Driver:  返回控制权给用户程序                                │
│     Worker:  RunTaskExecutionLoop() - 进入任务执行循环          │
└─────────────────────────────────────────────────────────────────┘
```

### 3.3 初始化代码实现

```cpp
// 来源: ray/src/ray/core_worker/core_worker_process.cc

void CoreWorkerProcess::Initialize(const CoreWorkerOptions &options) {
  RAY_CHECK(!core_worker_process) << "Core worker process already initialized";
  
  // 1. 创建全局 CoreWorkerProcess 实例
  core_worker_process.reset(new CoreWorkerProcessImpl(options));
  
  // 2. 设置 atexit 处理器
  auto shutdown = []() {
    if (core_worker_process) {
      RAY_LOG(INFO) << "Core worker process shutdown";
      core_worker_process.reset();
    }
  };
  
  // 3. 注册信号处理器
  signal(SIGTERM, [](int) { CoreWorkerProcess::Shutdown(); });
  
  RAY_LOG(INFO) << "Core worker process initialized";
}

CoreWorkerProcessImpl::CoreWorkerProcessImpl(
    const CoreWorkerOptions &options)
    : options_(options) {
  
  // 1. 创建 IO 服务和线程
  io_work_.reset(new boost::asio::io_service::work(io_service_));
  
  io_thread_ = std::thread([this]() {
    SetThreadName("io_service");
    io_service_.run();
  });
  
  // 2. 初始化系统配置
  InitializeSystemConfig();
  
  // 3. 创建 GCS 客户端
  gcs_client_ = std::make_shared<gcs::GcsClient>(options_.gcs_options);
  RAY_CHECK_OK(gcs_client_->Connect(io_service_));
  
  // 4. 根据 Worker 类型创建 Core Worker
  if (options_.worker_type == WorkerType::DRIVER) {
    // Driver 立即创建
    CreateCoreWorker(options_, WorkerID::FromRandom());
  }
  // Worker 类型在 RunTaskExecutionLoop 时创建
}
```

### 3.4 CoreWorker 创建

```cpp
std::shared_ptr<CoreWorker> CoreWorkerProcessImpl::CreateCoreWorker(
    CoreWorkerOptions options,
    const WorkerID &worker_id) {
  
  RAY_LOG(INFO) << "Creating core worker, worker_id=" << worker_id;
  
  // 1. 创建 Worker 上下文
  auto worker_context = std::make_unique<WorkerContext>(
      options.worker_type,
      worker_id,
      GetProcessJobID(options));
  
  // 2. 创建各种管理器和客户端
  auto client_call_manager = std::make_unique<rpc::ClientCallManager>(
      io_service_, /*record_stats=*/false);
  
  auto periodical_runner = PeriodicalRunner::Create(io_service_);
  
  auto core_worker_client_pool = 
      std::make_shared<rpc::CoreWorkerClientPool>(
          [](const rpc::Address &addr) {
            return std::make_shared<rpc::CoreWorkerClient>(
                addr.ip_address(), addr.port());
          });
  
  auto raylet_client_pool = std::make_shared<rpc::RayletClientPool>();
  
  // 3. 创建引用计数器
  auto reference_counter = std::make_shared<ReferenceCounter>(
      rpc_address_,
      object_info_publisher.get(),
      object_info_subscriber.get(),
      /*is_node_dead=*/[this](const NodeID &node_id) {
        return gcs_client_->Nodes().IsRemoved(node_id);
      });
  
  // 4. 创建内存存储
  auto memory_store = std::make_shared<CoreWorkerMemoryStore>(
      reference_counter,
      options.object_store_memory);
  
  // 5. 创建 Plasma Store 提供者
  auto plasma_store_provider = 
      std::make_shared<CoreWorkerPlasmaStoreProvider>(
          options.store_socket,
          reference_counter,
          /*check_signals=*/options.check_signals);
  
  // 6. 创建任务管理器
  auto task_manager = std::make_shared<TaskManager>(
      memory_store,
      reference_counter,
      /*retry_task_callback=*/[](TaskSpecification &spec) {
        return false;  // 默认不重试
      });
  
  // 7. 创建 Actor 管理器
  auto actor_manager = std::make_unique<ActorManager>(
      gcs_client_,
      /*execute_out_of_order_actor_task=*/[](const TaskSpecification &spec) {
        // Actor 任务执行回调
      });
  
  // 8. 创建任务提交器
  auto normal_task_submitter = std::make_unique<NormalTaskSubmitter>(
      rpc_address_,
      raylet_client_pool,
      client_call_manager.get());
  
  auto actor_task_submitter = std::make_unique<ActorTaskSubmitter>(
      core_worker_client_pool,
      memory_store,
      task_manager,
      reference_counter);
  
  // 9. 创建 gRPC 服务器
  auto grpc_service = std::make_unique<rpc::CoreWorkerGrpcService>(
      io_service_,
      task_execution_service_,
      *this);
  
  auto core_worker_server = std::make_unique<rpc::GrpcServer>(
      "CoreWorker",
      options.node_manager_port,
      options.num_grpc_threads);
  
  core_worker_server->RegisterService(*grpc_service);
  core_worker_server->Run();
  
  // 10. 构造 CoreWorker
  auto core_worker = std::make_shared<CoreWorker>(
      options,
      std::move(worker_context),
      io_service_,
      std::move(client_call_manager),
      core_worker_client_pool,
      raylet_client_pool,
      periodical_runner,
      std::move(core_worker_server),
      rpc_address_,
      gcs_client_,
      raylet_ipc_client_,
      local_raylet_rpc_client_,
      io_thread_,
      reference_counter,
      memory_store,
      plasma_store_provider,
      experimental_mutable_object_provider,
      std::move(future_resolver),
      task_manager,
      std::move(actor_creator),
      std::move(actor_task_submitter),
      std::move(object_info_publisher),
      std::move(object_info_subscriber),
      std::move(lease_request_rate_limiter),
      std::move(normal_task_submitter),
      std::move(object_recovery_manager),
      std::move(actor_manager),
      task_execution_service_,
      std::move(task_event_buffer),
      getpid(),
      task_by_state_counter);
  
  RAY_LOG(INFO) << "Core worker created successfully";
  
  return core_worker;
}
```

---

## 4. Worker 启动和注册流程

### 4.1 Worker 启动时序

```
Raylet 启动 Worker 进程
      │
      v
┌─────────────────────────────────────────────────────────────────┐
│  1. 执行 Worker 可执行文件                                       │
│     Python: python -m ray.workers.default_worker                │
│     命令行参数:                                                  │
│     --node-ip-address=<ip>                                      │
│     --node-manager-port=<port>                                  │
│     --raylet-socket-name=<socket>                               │
│     --plasma-store-socket-name=<socket>                         │
│     --startup-token=<token>                                     │
└─────────────────────────────────────────────────────────────────┘
      │
      v
┌─────────────────────────────────────────────────────────────────┐
│  2. Worker 进程 main() 入口                                      │
│     - 解析命令行参数                                             │
│     - 设置环境变量                                               │
│     - 初始化日志系统                                             │
└─────────────────────────────────────────────────────────────────┘
      │
      v
┌─────────────────────────────────────────────────────────────────┐
│  3. CoreWorkerProcess::Initialize()                             │
│     - 构建 CoreWorkerOptions                                    │
│     - 设置 Worker 类型为 WORKER                                  │
│     - 设置连接参数                                               │
└─────────────────────────────────────────────────────────────────┘
      │
      v
┌─────────────────────────────────────────────────────────────────┐
│  4. CoreWorker 创建和初始化                                      │
│     - CreateCoreWorker()                                        │
│     - 初始化所有子组件                                           │
└─────────────────────────────────────────────────────────────────┘
      │
      v
┌─────────────────────────────────────────────────────────────────┐
│  5. 连接到 Raylet                                               │
│     - CoreWorker::ConnectToRaylet()                             │
│     - 建立 gRPC 连接                                            │
└─────────────────────────────────────────────────────────────────┘
      │
      v
┌─────────────────────────────────────────────────────────────────┐
│  6. 注册 Worker 到 Raylet                                       │
│     - RegisterToRaylet()                                        │
│     - 发送 RegisterWorkerRequest                                │
└─────────────────────────────────────────────────────────────────┘
      │
      v
┌─────────────────────────────────────────────────────────────────┐
│  7. 进入任务执行循环                                             │
│     - RunTaskExecutionLoop()                                    │
│     - 等待任务，执行任务，返回结果                               │
└─────────────────────────────────────────────────────────────────┘
```

### 4.2 Worker main() 实现

```python
# 来源: python/ray/workers/default_worker.py

def main():
    """Worker 进程的主函数"""
    
    # 1. 解析命令行参数
    parser = argparse.ArgumentParser()
    parser.add_argument("--node-ip-address", required=True)
    parser.add_argument("--node-manager-port", type=int, required=True)
    parser.add_argument("--raylet-socket-name", required=True)
    parser.add_argument("--plasma-store-socket-name", required=True)
    parser.add_argument("--startup-token", type=int, required=True)
    parser.add_argument("--worker-type", required=True)
    args = parser.parse_args()
    
    # 2. 设置环境变量
    os.environ["RAY_NODE_IP_ADDRESS"] = args.node_ip_address
    os.environ["RAY_RAYLET_SOCKET_NAME"] = args.raylet_socket_name
    
    # 3. 初始化日志
    ray._private.ray_logging.setup_logger(
        logging_level=logging.INFO,
        logging_format=ray_constants.LOGGER_FORMAT)
    
    # 4. 创建 Core Worker
    ray._private.worker.connect(
        node_ip_address=args.node_ip_address,
        node_manager_port=args.node_manager_port,
        raylet_socket_name=args.raylet_socket_name,
        plasma_store_socket_name=args.plasma_store_socket_name,
        worker_type=args.worker_type,
        startup_token=args.startup_token)
    
    # 5. 进入事件循环
    ray._private.worker.run_worker_event_loop()
```

### 4.3 连接到 Raylet

```cpp
// 来源: ray/src/ray/core_worker/core_worker.cc

Status CoreWorker::ConnectToRaylet() {
  RAY_LOG(INFO) << "Connecting to raylet...";
  
  // 1. 创建 Raylet 客户端
  if (options_.raylet_socket_name.empty()) {
    return Status::Invalid("Raylet socket name is empty");
  }
  
  // 2. 连接 IPC 客户端（用于快速本地通信）
  if (raylet_ipc_client_) {
    RAY_RETURN_NOT_OK(raylet_ipc_client_->Connect(
        options_.raylet_socket_name));
  }
  
  // 3. 连接 gRPC 客户端（用于远程通信）
  if (local_raylet_rpc_client_) {
    RAY_RETURN_NOT_OK(local_raylet_rpc_client_->Connect(
        options_.node_ip_address,
        options_.node_manager_port));
  }
  
  // 4. 注册 Worker
  RAY_RETURN_NOT_OK(RegisterToRaylet());
  
  // 5. 启动心跳
  StartPeriodicHeartbeat();
  
  connected_ = true;
  
  RAY_LOG(INFO) << "Connected to raylet successfully";
  
  return Status::OK();
}
```

### 4.4 注册到 Raylet

```cpp
Status CoreWorker::RegisterToRaylet() {
  RAY_LOG(INFO) << "Registering worker to raylet, worker_id=" 
                << worker_context_->GetWorkerID();
  
  // 1. 构造注册请求
  rpc::RegisterWorkerRequest request;
  request.set_worker_id(worker_context_->GetWorkerID().Binary());
  request.set_worker_type(static_cast<int>(options_.worker_type));
  request.set_language(static_cast<int>(options_.language));
  request.set_worker_pid(getpid());
  request.set_startup_token(options_.startup_token);
  
  // 设置 Worker 地址
  request.mutable_worker_address()->set_ip_address(
      options_.node_ip_address);
  request.mutable_worker_address()->set_port(
      rpc_address_.port());
  request.mutable_worker_address()->set_worker_id(
      worker_context_->GetWorkerID().Binary());
  request.mutable_worker_address()->set_raylet_id(
      NodeID::Nil().Binary());  // 将由 Raylet 填充
  
  // 设置 Job ID
  request.set_job_id(options_.job_id.Binary());
  
  // 2. 发送注册请求（同步）
  rpc::RegisterWorkerReply reply;
  
  Status status = local_raylet_rpc_client_->RegisterWorker(
      request,
      &reply);
  
  if (!status.ok()) {
    RAY_LOG(ERROR) << "Failed to register worker: " << status.message();
    return status;
  }
  
  // 3. 处理注册回复
  if (reply.success()) {
    RAY_LOG(INFO) << "Worker registered successfully";
    
    // 保存 Raylet 分配的信息
    if (reply.has_raylet_id()) {
      NodeID raylet_id = NodeID::FromBinary(reply.raylet_id());
      rpc_address_.set_raylet_id(raylet_id.Binary());
    }
    
    return Status::OK();
  } else {
    return Status::Invalid("Raylet rejected worker registration");
  }
}
```

---

## 5. 与 Raylet 的连接过程

### 5.1 连接建立流程

```
Core Worker ────────────> Raylet
      │                     │
      │  1. Connect         │
      ├──────────────────>  │
      │     (IPC Socket)    │
      │  2. gRPC Connect    │
      ├──────────────────>  │
      │     (TCP)           │
      │  3. RegisterWorker  │
      ├──────────────────>  │
      │   (worker_id, type) │
      │                     │
      │  4. RegisterReply   │
      │  <──────────────────┤
      │   (raylet_id, ok)   │
      │                     │
      │  5. Start Heartbeat │
      ├─────────────────>   │
      │   (periodic)        │
      │                     │
      v                     v
  连接建立完成，开始接收任务
```

### 5.2 双通道通信

```cpp
Core Worker 与 Raylet 的两种通信方式：

1. IPC Socket (Unix Domain Socket)
   - 用途：本地快速通信
   - 场景：对象查询、Plasma Store 操作
   - 优势：低延迟、高吞吐
   
   实现: RayletIpcClient
   
2. gRPC (TCP)
   - 用途：可靠的 RPC 通信
   - 场景：任务提交、Worker 注册、心跳
   - 优势：跨节点支持、错误处理完善
   
   实现: RayletClient
```

### 5.3 IPC 客户端实现

```cpp
// 来源: ray/src/ray/raylet_client/raylet_client.h

class RayletIpcClient : public RayletIpcClientInterface {
 public:
  /// 连接到 Raylet
  Status Connect(const std::string &raylet_socket);
  
  /// 获取对象
  Status GetObject(
      const std::vector<ObjectID> &object_ids,
      int64_t timeout_ms,
      const TaskID &current_task_id,
      bool mark_worker_blocked,
      std::vector<std::shared_ptr<RayObject>> *results);
  
  /// 通知任务完成
  Status NotifyUnblocked(const TaskID &current_task_id);
  
  /// 等待对象就绪
  Status Wait(
      const std::vector<ObjectID> &object_ids,
      int num_returns,
      int64_t timeout_ms,
      const TaskID &current_task_id,
      bool mark_worker_blocked,
      WaitResultPair *result);
  
 private:
  /// Unix socket 连接
  local_stream_socket socket_;
  
  /// 消息序列号
  uint64_t next_request_sequence_number_ = 0;
};

// 连接实现
Status RayletIpcClient::Connect(const std::string &raylet_socket) {
  RAY_LOG(DEBUG) << "Connecting to raylet via IPC: " << raylet_socket;
  
  local_stream_socket::endpoint endpoint(raylet_socket);
  
  boost::system::error_code ec;
  socket_.connect(endpoint, ec);
  
  if (ec) {
    return Status::IOError("Failed to connect to raylet: " + ec.message());
  }
  
  RAY_LOG(DEBUG) << "IPC connection established";
  
  return Status::OK();
}
```

### 5.4 gRPC 客户端实现

```cpp
// 来源: ray/src/ray/raylet_client/raylet_client.h

class RayletClient : public RayletClientInterface {
 public:
  /// 连接到 Raylet
  Status Connect(const std::string &ip_address, int port);
  
  /// 注册 Worker
  Status RegisterWorker(
      const rpc::RegisterWorkerRequest &request,
      rpc::RegisterWorkerReply *reply);
  
  /// 请求 Worker Lease
  Status RequestWorkerLease(
      const rpc::RequestWorkerLeaseRequest &request,
      const ClientCallback<rpc::RequestWorkerLeaseReply> &callback);
  
  /// 归还 Worker
  Status ReturnWorker(
      const rpc::ReturnWorkerRequest &request,
      const ClientCallback<rpc::ReturnWorkerReply> &callback);
  
  /// 发送心跳
  Status ReportWorkerHeartbeat(
      const rpc::ReportWorkerHeartbeatRequest &request,
      const ClientCallback<rpc::ReportWorkerHeartbeatReply> &callback);
  
 private:
  /// gRPC stub
  std::unique_ptr<rpc::NodeManagerService::Stub> stub_;
  
  /// gRPC 通道
  std::shared_ptr<grpc::Channel> channel_;
};

// 连接实现
Status RayletClient::Connect(const std::string &ip_address, int port) {
  RAY_LOG(DEBUG) << "Connecting to raylet via gRPC: " 
                 << ip_address << ":" << port;
  
  std::string server_address = ip_address + ":" + std::to_string(port);
  
  // 创建 gRPC 通道
  grpc::ChannelArguments arguments;
  arguments.SetMaxReceiveMessageSize(-1);  // 无限制
  arguments.SetMaxSendMessageSize(-1);
  
  channel_ = grpc::CreateCustomChannel(
      server_address,
      grpc::InsecureChannelCredentials(),
      arguments);
  
  // 创建 stub
  stub_ = rpc::NodeManagerService::NewStub(channel_);
  
  // 验证连接
  grpc::ClientContext context;
  context.set_deadline(std::chrono::system_clock::now() + 
                      std::chrono::seconds(5));
  
  rpc::PingRequest ping_request;
  rpc::PingReply ping_reply;
  
  grpc::Status status = stub_->Ping(&context, ping_request, &ping_reply);
  
  if (!status.ok()) {
    return Status::IOError("Failed to connect: " + status.error_message());
  }
  
  RAY_LOG(DEBUG) << "gRPC connection established";
  
  return Status::OK();
}
```

### 5.5 心跳机制

```cpp
void CoreWorker::StartPeriodicHeartbeat() {
  // 每 1 秒发送一次心跳
  const int heartbeat_period_ms = 1000;
  
  periodical_runner_->RunFnPeriodically(
      [this]() {
        SendHeartbeatToRaylet();
      },
      heartbeat_period_ms,
      "CoreWorker.HeartbeatToRaylet");
}

void CoreWorker::SendHeartbeatToRaylet() {
  RAY_LOG(DEBUG) << "Sending heartbeat to raylet";
  
  // 构造心跳请求
  rpc::ReportWorkerHeartbeatRequest request;
  request.set_worker_id(worker_context_->GetWorkerID().Binary());
  request.set_timestamp(current_time_ms());
  
  // 添加资源使用情况
  // ...
  
  // 异步发送
  local_raylet_rpc_client_->ReportWorkerHeartbeat(
      request,
      [](const Status &status, const rpc::ReportWorkerHeartbeatReply &reply) {
        if (!status.ok()) {
          RAY_LOG(WARNING) << "Failed to send heartbeat: " 
                          << status.message();
        }
      });
}
```

---

## 6. 实战示例

### 6.1 查看 Worker 连接状态

```python
import ray
import time

ray.init()

# 获取 Worker 信息
@ray.remote
def get_worker_info():
    import os
    import ray._private.worker as worker
    
    core_worker = worker.global_worker
    
    return {
        "worker_id": core_worker.worker_id,
        "worker_type": core_worker.worker_type,
        "node_ip": core_worker.node_ip_address,
        "pid": os.getpid(),
        "connected": True  # 能执行说明已连接
    }

# 执行并查看结果
info = ray.get(get_worker_info.remote())
print(f"Worker Info: {info}")
```

### 6.2 监控 Worker 启动

```python
import ray
import subprocess
import time

# 启动 Ray
ray.init(num_cpus=4)

# 创建任务以触发 Worker 启动
@ray.remote
def dummy_task(i):
    import os
    time.sleep(0.1)
    return {
        "task_id": i,
        "pid": os.getpid(),
        "timestamp": time.time()
    }

# 记录 Worker 启动
worker_pids = set()
start_times = []

for i in range(20):
    start = time.time()
    result = ray.get(dummy_task.remote(i))
    elapsed = time.time() - start
    
    pid = result["pid"]
    if pid not in worker_pids:
        worker_pids.add(pid)
        print(f"New worker started: PID={pid}, startup_time={elapsed:.3f}s")
        start_times.append(elapsed)
    
    print(f"Task {i}: PID={pid}, time={elapsed:.3f}s")

print(f"\nTotal workers: {len(worker_pids)}")
if start_times:
    print(f"Avg startup time: {sum(start_times)/len(start_times):.3f}s")
```

### 6.3 测试连接恢复

```python
import ray
import time

ray.init()

@ray.remote
class ConnectionMonitor:
    def __init__(self):
        self.call_count = 0
    
    def ping(self):
        self.call_count += 1
        return {
            "call_count": self.call_count,
            "timestamp": time.time()
        }

# 创建 Actor
monitor = ConnectionMonitor.remote()

# 持续调用
for i in range(100):
    try:
        result = ray.get(monitor.ping.remote(), timeout=5)
        print(f"Call {i}: {result}")
    except Exception as e:
        print(f"Call {i} failed: {e}")
    
    time.sleep(1)
```

### 6.4 自定义 Worker 启动

```bash
# 手动启动 Worker 进程（调试用）

# 1. 获取 Ray 集群信息
ray start --head --port=6379

# 2. 查看 Ray 环境变量
env | grep RAY

# 3. 手动启动 Worker
python -m ray.workers.default_worker \
    --node-ip-address=127.0.0.1 \
    --node-manager-port=12345 \
    --raylet-socket-name=/tmp/ray/session_xxx/sockets/raylet \
    --plasma-store-socket-name=/tmp/ray/session_xxx/sockets/plasma_store \
    --startup-token=1234 \
    --worker-type=WORKER
```

---

## 总结

### 基础架构关键点

| 组件 | 职责 | 关键实现 |
|------|------|---------|
| **CoreWorker** | 核心功能协调 | 管理所有子组件，提供统一接口 |
| **CoreWorkerProcess** | 进程生命周期 | 单例管理，初始化和关闭 |
| **WorkerContext** | Worker 上下文 | 保存 WorkerID、JobID、状态 |
| **IPC Client** | 本地快速通信 | Unix Socket，低延迟 |
| **gRPC Client** | 可靠远程通信 | TCP，跨节点支持 |

### 最佳实践

1. **理解 Worker 类型**:
   - Driver: 用户程序，长期运行
   - Worker: 任务执行，可复用
   - 特殊 Worker: Spill/Restore

2. **监控连接状态**:
   - 检查心跳
   - 监控注册过程
   - 追踪连接错误

3. **优化启动时间**:
   - 预热 Worker Pool
   - 减少初始化开销
   - 复用 Worker 进程

4. **处理连接失败**:
   - 实现重试逻辑
   - 设置合理超时
   - 记录详细日志

---

**相关文档**：
- [CoreWorker_源码阅读指南.md](./CoreWorker_源码阅读指南.md) - Core Worker 整体架构
- [Raylet_源码阅读指南.md](./Raylet_源码阅读指南.md) - Raylet 架构
- [Ray_gRPC服务架构详解.md](./Ray_gRPC服务架构详解.md) - gRPC 通信

希望这份文档能帮助您深入理解 Ray Core Worker 的基础架构！🚀

