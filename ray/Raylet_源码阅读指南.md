# Ray Raylet 源码阅读指南

## 1. Raylet 简介

Raylet 是 Ray 分布式框架中的**核心调度组件**，它是每个工作节点上运行的守护进程，承担着**任务调度、资源管理、对象管理和进程管理**的关键职责。Raylet 将原来分离的"Local Scheduler"和"Object Manager"统一到同一个进程中，提供了更高效的本地调度和对象传输能力。

### 核心职责

1. **任务调度 (Task Scheduling)**:
   - 接收来自 Driver 和其他 Worker 的任务提交请求
   - 基于资源需求选择合适的节点执行任务
   - 管理任务的生命周期（排队、调度、执行、完成）
   - 支持多种调度策略（亲和性、放置组、Hybrid 等）

2. **资源管理 (Resource Management)**:
   - 管理本地节点的 CPU、GPU、内存等资源
   - 跟踪资源的使用和可用情况
   - 支持自定义资源类型
   - 实现资源的分配和释放

3. **对象管理 (Object Management)**:
   - 管理本地 Plasma Store 中的对象
   - 协调对象的 Pin/Unpin（防止被驱逐）
   - 处理对象的溢出（Spilling）到磁盘
   - 处理对象的恢复（Restoration）从磁盘

4. **进程管理 (Worker Pool Management)**:
   - 维护 Worker 进程池
   - 按需启动新的 Worker 进程
   - 管理 Worker 的注册和注销
   - 处理 Worker 的故障和重启
   - 管理不同语言（Python、Java、C++）的 Worker

5. **分布式协调 (Distributed Coordination)**:
   - 与 GCS 通信，同步全局状态
   - 与其他 Raylet 通信，进行任务转发（Spillback）
   - 与 Worker 通信，分配任务和获取结果
   - 与 Object Manager 通信，传输对象

## 2. Raylet 核心模块概览

Raylet 源码位于 `ray/src/ray/raylet` 目录下，主要包含以下核心组件:

### 2.1 核心组件

*   **Raylet (`raylet.h`, `raylet.cc`)**: 
    - Raylet 进程的主入口点
    - 初始化所有子组件（NodeManager、ObjectManager 等）
    - 监听来自本地客户端的连接（Unix Domain Socket）
    - 负责启动和停止 Raylet 服务

*   **NodeManager (`node_manager.h`, `node_manager.cc`)**: 
    - Raylet 的核心管理器，处理所有 RPC 请求
    - 协调各个子组件的工作
    - 处理客户端消息（任务提交、对象获取、等待操作等）
    - 订阅 GCS 的各种事件（节点变化、作业变化等）
    - 实现 `NodeManagerServiceHandler` RPC 服务接口

### 2.2 调度子系统

*   **ClusterResourceScheduler (`scheduling/cluster_resource_scheduler.h/.cc`)**: 
    - 集群级别的资源调度器
    - 基于资源需求选择最佳节点
    - 实现多种调度策略（Hybrid、NodeAffinity、PlacementGroup 等）
    - 管理全局资源视图

*   **LocalResourceManager (`scheduling/local_resource_manager.h/.cc`)**: 
    - 本地资源管理器
    - 跟踪本地节点的资源使用情况
    - 实现资源的分配和释放
    - 支持资源的预留和取消预留

*   **ClusterResourceManager (`scheduling/cluster_resource_manager.h/.cc`)**: 
    - 集群资源管理器
    - 维护集群中所有节点的资源信息
    - 处理节点资源的更新和同步

*   **ClusterLeaseManager (`scheduling/cluster_lease_manager.h/.cc`)**: 
    - 集群级别的租约管理器
    - 负责任务的分布式调度
    - 决定任务应该在哪个节点执行
    - 处理任务的转发（Spillback）到其他节点

*   **LocalLeaseManager (`local_lease_manager.h`, `local_lease_manager.cc`)**: 
    - 本地租约管理器
    - 管理本地任务的执行
    - 处理任务依赖的拉取
    - 分配 Worker 给任务
    - 处理租约的授予和释放

### 2.3 调度策略

位于 `scheduling/policy/` 目录下，实现了多种调度策略:

*   **CompositeSchedulingPolicy**: 组合调度策略，将多个策略组合使用
*   **HybridSchedulingPolicy**: 混合调度策略，优先本地节点，然后按负载均衡选择
*   **NodeAffinitySchedulingPolicy**: 节点亲和性策略，调度到指定节点
*   **AffinityWithBundleSchedulingPolicy**: 与 Bundle 亲和的策略
*   **NodeLabelSchedulingPolicy**: 基于节点标签的调度
*   **RandomSchedulingPolicy**: 随机选择节点
*   **SpreadSchedulingPolicy**: 分散调度，尽量分散到不同节点

### 2.4 Worker 管理

*   **WorkerPool (`worker_pool.h`, `worker_pool.cc`)**: 
    - Worker 进程池管理器
    - 按需启动新的 Worker 进程
    - 维护空闲 Worker 队列
    - 处理 Worker 的注册和注销
    - 管理不同类型的 Worker（普通任务、Actor、IO Worker）
    - 管理不同语言的 Worker（Python、Java、C++）

*   **Worker (`worker.h`, `worker.cc`)**: 
    - Worker 进程的抽象
    - 维护 Worker 的状态（空闲、忙碌等）
    - 记录 Worker 正在执行的任务
    - 处理 Worker 的资源使用

*   **IOWorkerPool**: 
    - 专门用于 IO 操作的 Worker 池
    - 处理对象溢出（Spill）
    - 处理对象恢复（Restore）
    - 处理对象删除

### 2.5 对象管理

*   **LocalObjectManager (`local_object_manager.h`, `local_object_manager.cc`)**: 
    - 本地对象生命周期管理
    - Pin 对象（防止被驱逐）
    - Spill 对象到磁盘
    - Restore 对象从磁盘
    - 管理对象的释放
    - 与对象 owner 通信，协调对象的生命周期

*   **ObjectManager** (来自 object_manager 模块):
    - 对象的传输和位置追踪
    - Pull/Push 对象
    - 详见 `ObjectManager_源码阅读指南.md`

### 2.6 其他组件

*   **WaitManager (`wait_manager.h`, `wait_manager.cc`)**: 
    - 处理 `ray.wait()` 操作
    - 等待对象变为可用
    - 支持超时和部分等待

*   **LeaseDependencyManager (`lease_dependency_manager.h/.cc`)**: 
    - 管理任务依赖关系
    - 追踪任务需要的对象
    - 协调对象的拉取

*   **AgentManager (`agent_manager.h`, `agent_manager.cc`)**: 
    - 管理 Dashboard Agent 和 Runtime Env Agent 进程
    - 监控 Agent 的健康状态
    - 在 Agent 故障时重启

*   **RuntimeEnvAgentClient (`runtime_env_agent_client.h/.cc`)**: 
    - 与 Runtime Env Agent 通信
    - 创建和删除运行时环境

*   **PlacementGroupResourceManager (`placement_group_resource_manager.h/.cc`)**: 
    - 管理 Placement Group 的资源
    - 预留和释放 Bundle 资源

*   **WorkerKillingPolicy**: 
    - 内存不足时选择要杀死的 Worker
    - 支持多种策略（FIFO、按 Owner 分组等）

## 3. 建议的源码阅读路径

### 阶段一: 理解整体架构

1. **从启动入口开始**:
   - 阅读 `main.cc` 了解 Raylet 的启动流程
   - 理解命令行参数的解析
   - 了解各个组件的初始化顺序

2. **理解核心类**:
   - 阅读 `raylet.h` 了解 Raylet 的核心接口
   - 阅读 `node_manager.h` 了解 NodeManager 的职责
   - 理解 Raylet 和 NodeManager 的关系

3. **理解配置**:
   - 阅读 `NodeManagerConfig` 结构体
   - 了解 Raylet 的各种配置参数

### 阶段二: 深入任务调度

4. **理解资源调度器**:
   - 阅读 `scheduling/cluster_resource_scheduler.h`
   - 理解 `GetBestSchedulableNode()` 方法
   - 了解调度策略的选择逻辑

5. **理解调度策略**:
   - 阅读 `scheduling/policy/hybrid_scheduling_policy.h`
   - 理解本地优先和负载均衡的逻辑
   - 阅读其他调度策略，了解不同场景

6. **理解租约管理**:
   - 阅读 `scheduling/cluster_lease_manager.h`
   - 理解任务如何排队和调度
   - 阅读 `local_lease_manager.h`
   - 理解本地任务如何获取 Worker

7. **追踪任务调度流程**:
   - 从 `NodeManager::HandleRequestWorkerLease()` 开始
   - 追踪任务如何被调度到节点
   - 追踪 Worker 如何被分配给任务

### 阶段三: 深入 Worker 管理

8. **理解 WorkerPool**:
   - 阅读 `worker_pool.h` 的接口定义
   - 理解 `PopWorker()` 和 `PushWorker()` 的逻辑
   - 了解如何启动新的 Worker 进程

9. **理解 Worker 生命周期**:
   - 阅读 `worker.h` 了解 Worker 的状态
   - 追踪 Worker 注册流程
   - 追踪 Worker 执行任务的流程

10. **理解 Runtime Environment**:
    - 阅读 `runtime_env_agent_client.h`
    - 了解如何创建运行时环境
    - 了解 Worker 如何使用运行时环境

### 阶段四: 深入对象管理

11. **理解 LocalObjectManager**:
    - 阅读 `local_object_manager.h`
    - 理解对象的 Pin/Unpin 机制
    - 理解对象的 Spill/Restore 流程

12. **理解对象依赖**:
    - 阅读 `lease_dependency_manager.h`
    - 了解任务如何等待依赖对象
    - 了解对象如何被拉取

### 阶段五: 掌握高级特性

13. **理解 PlacementGroup**:
    - 阅读 `placement_group_resource_manager.h`
    - 了解如何预留和分配 Bundle 资源
    - 了解 PlacementGroup 的调度策略

14. **理解 Worker 杀死策略**:
    - 阅读 `worker_killing_policy.h`
    - 了解内存不足时如何选择 Worker 杀死

15. **理解 WaitManager**:
    - 阅读 `wait_manager.h`
    - 了解 `ray.wait()` 的实现原理

## 4. Raylet 核心流程详解

### 4.1 Raylet 启动流程

```
1. main() 函数启动 (main.cc)
   ├── 解析命令行参数（gflags）
   │   ├── raylet_socket_name
   │   ├── store_socket_name (Plasma Store)
   │   ├── node_manager_port
   │   ├── object_manager_port
   │   ├── node_ip_address
   │   └── gcs_address
   │
   ├── 初始化日志系统
   │   └── 设置日志轮转和重定向
   │
   ├── 连接 GCS Client
   │   └── gcs_client.Connect()
   │
   ├── 创建 IO 事件循环
   │   ├── main_service (主事件循环)
   │   └── object_manager_service (对象管理事件循环)
   │
   ├── 初始化 Object Manager
   │   ├── 创建 Object Directory
   │   ├── 创建 Object Manager
   │   └── 启动 ObjectStoreRunner（Plasma Store 线程）
   │
   ├── 初始化 NodeManager
   │   ├── 创建 WorkerPool
   │   ├── 创建 ClusterResourceScheduler
   │   ├── 创建 LocalLeaseManager
   │   ├── 创建 ClusterLeaseManager
   │   ├── 创建 LocalObjectManager
   │   ├── 创建 LeaseDependencyManager
   │   ├── 创建 WaitManager
   │   └── 创建 AgentManager
   │
   ├── 创建 Raylet
   │   └── Raylet(main_service, NodeManager, ...)
   │
   ├── 启动 Raylet
   │   ├── Raylet::Start()
   │   │   ├── 注册到 GCS
   │   │   ├── 开始监听 Unix Domain Socket
   │   │   └── 订阅 GCS 事件
   │   │
   │   ├── NodeManager::Start()
   │   │   ├── 启动 gRPC 服务器
   │   │   ├── 启动周期性任务（资源上报、指标收集）
   │   │   └── 启动 Dashboard Agent 和 Runtime Env Agent
   │   │
   │   └── 启动事件循环
   │       └── main_service.run() [阻塞]
   │
   └── 等待信号终止（SIGTERM、SIGINT）
       └── 优雅关闭
```

### 4.2 任务调度流程 (分布式调度)

```
Driver/Worker 提交任务:

1. Client 发送 RPC 请求
   └── NodeManager::HandleRequestWorkerLease()

2. NodeManager 接收请求
   ├── 解析 LeaseSpec (任务规格)
   │   ├── 资源需求 (CPU, GPU, Memory, Custom)
   │   ├── 调度策略 (Default, NodeAffinity, PlacementGroup)
   │   └── 任务类型 (普通任务 or Actor 创建任务)
   │
   └── 创建 RayLease 对象

3. 转发给 ClusterLeaseManager
   └── ClusterLeaseManager::QueueAndScheduleLease(lease)

4. 将租约加入队列
   ├── leases_to_schedule_.push_back(lease)
   └── 触发调度: ScheduleAndGrantLeases()

5. 调度循环处理所有排队的租约
   └── for lease in leases_to_schedule_:

6. 为每个租约选择节点
   ├── 调用 ClusterResourceScheduler::GetBestSchedulableNode()
   │   ├── 检查调度策略
   │   │   ├── NodeAffinitySchedulingStrategy
   │   │   │   └── 优先选择指定的节点
   │   │   │
   │   │   ├── PlacementGroupSchedulingStrategy
   │   │   │   └── 调度到放置组的某个 Bundle
   │   │   │
   │   │   └── DefaultSchedulingStrategy
   │   │       └── 使用 HybridSchedulingPolicy
   │   │
   │   ├── HybridSchedulingPolicy::Schedule()
   │   │   ├── 优先考虑本地节点
   │   │   │   └── 如果本地节点资源充足，选择本地节点
   │   │   │
   │   │   ├── 否则，考虑远程节点
   │   │   │   ├── 过滤不可用节点
   │   │   │   ├── 过滤资源不足的节点
   │   │   │   ├── 按负载评分排序
   │   │   │   └── 选择评分最高的节点
   │   │   │
   │   │   └── 返回选中的节点 ID
   │   │
   │   └── 返回 best_node_id

7. 根据选中的节点决定操作
   ├── 如果是本地节点:
   │   └── ScheduleOnNode(local_node_id, lease)
   │       ├── 在本地节点分配资源
   │       │   └── local_resource_manager_.AllocateLocalTaskResources()
   │       │
   │       └── 转交给 LocalLeaseManager
   │           └── local_lease_manager_.GrantLease()
   │
   └── 如果是远程节点:
       └── ScheduleOnNode(remote_node_id, lease)
           ├── 在远程节点预留资源
           │   └── cluster_resource_scheduler_.AllocateRemoteTaskResources()
           │
           └── Spillback 到远程节点
               ├── 获取远程 Raylet 的 RPC 客户端
               ├── 发送 RequestWorkerLease RPC
               └── 远程 Raylet 本地调度任务
```

### 4.3 本地任务执行流程

```
LocalLeaseManager 收到租约授予:

1. LocalLeaseManager::GrantLease(lease)
   ├── 将 lease 加入 grant_queue_
   └── 触发处理: ProcessGrantQueue()

2. 处理授予队列
   └── for lease in grant_queue_:

3. 拉取任务依赖的对象
   ├── LeaseDependencyManager::CheckTaskDependencies(lease)
   ├── 获取任务的参数对象 ID 列表
   ├── 检查对象是否已经在本地
   └── 如果缺失，触发 Pull
       └── object_manager_.Pull(missing_objects)

4. 等待依赖对象拉取完成
   ├── 将 lease 加入 waiting_leases_
   └── 当对象到达时，移动到 grant_queue_

5. 所有依赖满足后，从 WorkerPool 获取 Worker
   └── worker_pool_.PopWorker(lease, callback)

6. WorkerPool 处理请求
   ├── 检查是否有空闲 Worker
   │   ├── 如果有: 立即返回
   │   └── 如果没有: 启动新 Worker
   │       ├── StartWorkerProcess()
   │       │   ├── 根据语言选择启动命令
   │       │   ├── 设置环境变量
   │       │   ├── 创建 Runtime Env（如果需要）
   │       │   └── fork + exec 启动进程
   │       │
   │       └── 等待 Worker 注册
   │
   └── Worker 注册后调用 callback

7. 分配 Worker 给任务
   ├── Worker::AssignLease(lease)
   ├── 更新 Worker 状态为 BUSY
   └── 记录 Worker 正在执行的任务

8. 通过 RPC 将任务发送给 Worker
   ├── core_worker_client->PushNormalTask()
   └── Worker 开始执行任务

9. 任务执行完成
   ├── Worker 调用 ReturnWorker RPC
   ├── LocalLeaseManager::ReturnLease(lease)
   ├── 释放资源
   │   └── local_resource_manager_.ReleaseWorkerResources()
   ├── 将 Worker 归还到 WorkerPool
   │   └── worker_pool_.PushWorker(worker)
   └── 通知请求者任务完成
```

### 4.4 对象管理流程 (Pin/Spill/Restore)

```
对象 Pin 流程 (防止被驱逐):

1. Task 执行完成，返回对象
   ├── Worker 将对象写入 Plasma Store
   └── 通知 NodeManager 对象已创建

2. NodeManager 收到通知
   └── LocalObjectManager::PinObjectsAndWaitForFree()

3. Pin 对象
   ├── 在内存中记录 pinned 对象
   │   └── pinned_objects_[object_id] = object_ptr
   │
   ├── 订阅对象 owner 的通知
   │   └── 通过 pubsub 机制订阅 owner 的位置变更
   │
   └── 向 owner 发送 UpdateObjectLocationBatch RPC
       └── 告知 owner 该对象在本地

4. Owner 收到通知
   ├── 更新对象的位置信息
   └── 将 Raylet 节点加入对象的位置列表

5. 等待 Owner 允许释放
   ├── Owner 判断对象的引用计数
   ├── 当引用计数归零时
   └── 发送 WaitForRefRemoved 响应

6. Raylet 收到释放通知
   ├── LocalObjectManager::OnObjectRefRemoved()
   ├── 解除 Pin
   │   └── pinned_objects_.erase(object_id)
   │
   └── 对象可以被驱逐或溢出

---

对象 Spill 流程 (溢出到磁盘):

1. Plasma Store 内存不足
   └── 触发 spill_objects_callback

2. LocalObjectManager 收到溢出请求
   └── SpillObjectUptoMaxThroughput()

3. 选择要溢出的对象
   ├── 遍历所有 local 对象
   ├── 检查对象是否可溢出
   │   └── is_plasma_object_spillable_(object_id)
   │       └── 只有 pinned by raylet only 的对象可溢出
   │
   └── 选择最大的对象（优先溢出大对象）

4. 从 IOWorkerPool 获取 Spill Worker
   └── io_worker_pool_.PopSpillWorker(callback)

5. 执行溢出操作
   ├── SpilledObjectReader 从 Plasma Store 读取对象
   ├── 写入到外部存储（本地磁盘或云存储）
   │   └── /path/to/spill/{object_id}
   │
   └── 返回 spilled_url

6. 更新对象位置信息
   ├── 通知 Object Directory 对象已溢出
   │   └── object_directory_->ReportObjectSpilled()
   │
   ├── Object Directory 通知 owner
   │   └── UpdateObjectLocationBatch RPC
   │
   └── Owner 更新对象位置为 spilled_url

7. 从 Plasma Store 删除对象
   ├── store_client_.Delete(object_id)
   └── 释放内存空间

8. 归还 Spill Worker
   └── io_worker_pool_.PushSpillWorker(worker)

---

对象 Restore 流程 (从磁盘恢复):

1. Task 需要访问已溢出的对象
   ├── ObjectManager::Pull(object_id)
   ├── PullManager 发现对象有 spilled_url
   └── 调用 restore_spilled_object_callback

2. LocalObjectManager 收到恢复请求
   └── AsyncRestoreSpilledObject(object_id, spilled_url, callback)

3. 从 IOWorkerPool 获取 Restore Worker
   └── io_worker_pool_.PopRestoreWorker(callback)

4. 执行恢复操作
   ├── 从外部存储读取对象
   │   └── 从 spilled_url 读取数据
   │
   ├── 在 Plasma Store 创建新对象
   │   └── store_client_.Create(object_id, size)
   │
   ├── 将数据写入 Plasma Store
   │   └── store_client_.Seal(object_id)
   │
   └── 删除磁盘文件（可选）

5. 更新对象位置信息
   ├── 通知 Object Directory 对象已恢复
   │   └── object_directory_->ReportObjectAdded()
   │
   └── Owner 更新对象位置回到 Raylet 节点

6. 归还 Restore Worker
   └── io_worker_pool_.PushRestoreWorker(worker)

7. 回调通知恢复完成
   └── callback(Status::OK())
```

### 4.5 Worker 生命周期管理

```
Worker 启动流程:

1. WorkerPool 需要新 Worker
   └── StartWorkerProcess(worker_type, language, ...)

2. 创建 Worker 对象
   ├── 分配 Worker ID
   └── state_ = STARTING

3. 选择启动命令
   ├── 根据 language 选择命令
   │   ├── Python: python worker.py
   │   ├── Java: java WorkerProcess
   │   └── C++: ./worker
   │
   └── 添加命令行参数
       ├── --node-ip-address
       ├── --raylet-socket-name
       ├── --store-socket-name
       └── --worker-port

4. 创建 Runtime Environment (如果需要)
   ├── runtime_env_agent_client_.CreateRuntimeEnv()
   ├── 等待 Runtime Env 创建完成
   └── 添加环境变量到启动命令

5. Fork + Exec 启动进程
   ├── ProcessHelper::StartProcess()
   ├── fork() 创建子进程
   ├── 在子进程中 exec() 执行命令
   └── 父进程记录 PID

6. 等待 Worker 注册
   ├── Worker 进程启动后连接 Raylet
   │   └── 通过 Unix Domain Socket
   │
   ├── Worker 发送 RegisterClient 消息
   └── 超时时间: RayConfig::worker_register_timeout_seconds()

7. 处理 Worker 注册
   └── NodeManager::HandleRegisterClient()
       ├── 验证 Worker 信息
       ├── 更新 Worker 状态为 IDLE
       ├── 添加到 idle_workers_ 队列
       └── 触发等待的 PopWorker 请求

---

Worker 执行任务:

1. 分配 Worker 给任务
   ├── worker->AssignLease(lease)
   ├── state_ = BUSY
   └── assigned_lease_id_ = lease.id

2. 发送任务给 Worker
   ├── core_worker_client->PushNormalTask()
   └── Worker 接收任务开始执行

3. Worker 执行中
   ├── 从 Plasma Store 读取参数对象
   ├── 执行用户函数
   └── 将结果写入 Plasma Store

4. Worker 报告任务完成
   ├── Worker 调用 ReturnWorker RPC
   └── NodeManager::HandleReturnWorker()

5. 释放 Worker
   ├── worker->AssignLease(nil)
   ├── state_ = IDLE
   └── 归还到 WorkerPool
       └── worker_pool_.PushWorker(worker)

---

Worker 终止流程:

1. Worker 进程退出
   ├── 正常退出 or 崩溃
   └── Raylet 检测到进程终止

2. NodeManager 处理 Worker 死亡
   └── HandleWorkerDeath(worker)
       ├── 检查 Worker 正在执行的任务
       ├── 如果有任务，标记任务失败
       │   └── 触发任务重试
       │
       ├── 从 WorkerPool 移除 Worker
       └── 释放 Worker 占用的资源

3. 如果是 Actor Worker 死亡
   ├── 通知 GCS Actor 失败
   └── GCS 触发 Actor 重启（如果配置了重启）

4. 清理资源
   ├── 释放 Worker 持有的对象
   └── 释放 Worker 占用的 CPU/GPU 资源
```

### 4.6 节点故障处理流程

```
GCS 检测到节点故障:

1. GCS 发布节点死亡事件
   └── NodeRemoved 通知

2. NodeManager 收到通知
   └── NodeManager::OnNodeRemoved(node_id)

3. 更新集群资源视图
   ├── ClusterResourceManager::RemoveNode(node_id)
   └── 移除该节点的资源信息

4. 清理调度队列
   ├── ClusterLeaseManager::OnNodeRemoved(node_id)
   ├── 取消发送到该节点的 Spillback 任务
   └── 重新调度这些任务

5. 通知 ObjectManager 节点故障
   ├── object_manager_.HandleNodeRemoved(node_id)
   ├── 更新对象位置信息
   │   └── 移除该节点的对象副本
   │
   └── 重新 Pull 丢失的对象

6. 更新 Worker 状态
   ├── 检查是否有 Worker 等待该节点的响应
   └── 标记相关任务失败并重试
```

## 5. 关键设计亮点

### 5.1 统一的本地调度器

**为什么统一 Local Scheduler 和 Object Manager?**
- **减少进程间通信开销**: 原来需要在两个进程间传递消息,现在都在同一个进程内
- **简化架构**: 减少组件数量,降低系统复杂度
- **更好的协调**: 任务调度和对象传输可以更紧密配合
- **降低延迟**: 避免进程切换和 IPC 延迟

**统一的好处**:
```
原来: Driver -> Local Scheduler -> Object Manager -> Plasma Store
                     ↓ (IPC)          ↓ (IPC)
                  调度决策          对象传输

现在: Driver -> Raylet (NodeManager + ObjectManager) -> Plasma Store
                     ↓ (同进程调用)
                调度 + 对象管理
```

### 5.2 分层调度架构

**两层调度**:
1. **Cluster Level (ClusterLeaseManager)**:
   - 决定任务应该在哪个节点执行
   - 考虑全局资源分布
   - 处理任务转发（Spillback）

2. **Local Level (LocalLeaseManager)**:
   - 在本地节点执行任务
   - 管理本地资源分配
   - 处理任务依赖拉取
   - 分配 Worker

**优势**:
- **负载均衡**: 集群级调度器可以将任务分散到负载较轻的节点
- **本地优先**: 优先在本地节点执行,减少网络开销
- **故障隔离**: 本地调度失败不影响全局调度

### 5.3 灵活的调度策略

**策略模式 (Strategy Pattern)**:
- 不同的调度策略实现相同的接口
- 运行时根据任务需求选择合适的策略
- 支持组合多个策略

**常用策略**:
1. **HybridSchedulingPolicy**: 
   - 本地优先 + 负载均衡
   - 大多数任务的默认策略

2. **NodeAffinitySchedulingPolicy**: 
   - 调度到指定节点
   - 用于数据本地性优化

3. **PlacementGroupSchedulingPolicy**: 
   - 调度到放置组的 Bundle
   - 用于 Gang Scheduling

**可扩展性**:
- 可以轻松添加新的调度策略
- 不影响现有代码

### 5.4 Worker 进程池复用

**为什么需要 Worker Pool?**
- **减少进程启动开销**: 启动新进程很慢（Python 尤其慢）
- **提高响应速度**: 空闲 Worker 可以立即执行任务
- **资源管理**: 统一管理 Worker 的生命周期

**Worker Pool 策略**:
- **预启动 Worker**: Raylet 启动时预先创建一些 Worker
- **按需创建**: 任务请求时动态创建新 Worker
- **复用机制**: 任务完成后 Worker 归还到池中
- **分类管理**: 不同语言、不同类型的 Worker 分开管理

**Runtime Environment 支持**:
- 相同 Runtime Env 的 Worker 可以复用
- 不同 Runtime Env 的 Worker 隔离
- 动态创建和销毁 Runtime Env

### 5.5 对象生命周期管理

**所有权模型 (Ownership Model)**:
- 每个对象都有一个 owner (创建者)
- Owner 负责跟踪对象的引用计数
- 只有 owner 可以决定对象何时删除

**Pin 机制**:
- Raylet Pin 对象,防止被 Plasma Store 驱逐
- 向 owner 注册 Pin,协调生命周期
- Owner 允许释放后,Raylet 才能 Unpin

**Spill/Restore**:
- 内存不足时自动溢出到磁盘
- 需要时自动从磁盘恢复
- 对应用层透明

**分层存储**:
```
Tier 1: Plasma Store (共享内存) - 最快
  │
  ↓ Spill
Tier 2: Local Disk (SSD/HDD) - 较快
  │
  ↓ Spill
Tier 3: Distributed Storage (S3, GCS) - 较慢
```

### 5.6 资源管理的精细化

**多种资源类型**:
- 基本资源: CPU, GPU, Memory, Object Store Memory
- 自定义资源: 用户定义的任意资源类型
- 标签资源: 节点标签（用于调度约束）

**资源分配粒度**:
- **Task 级别**: 每个任务可以请求不同的资源
- **Worker 级别**: Worker 持有资源直到释放
- **Placement Group 级别**: 预留一组资源

**资源状态跟踪**:
```cpp
// 本地资源管理器维护:
- total_resources_: 节点总资源
- available_resources_: 当前可用资源
- resource_instances_: 资源实例（如 GPU 0, GPU 1）

// 集群资源管理器维护:
- cluster_resources_: 所有节点的资源视图
- 定期从 GCS 更新
```

## 6. 性能优化技巧

### 6.1 调度优化

1. **本地优先调度**:
   ```
   优先在任务提交的节点执行
   - 数据本地性: 对象可能已经在本地
   - 减少网络传输
   - 降低调度延迟
   ```

2. **批量调度**:
   ```cpp
   // 不是每个任务单独调度,而是批量调度
   void ScheduleAndGrantLeases() {
     // 处理队列中的所有租约
     while (!leases_to_schedule_.empty()) {
       auto lease = leases_to_schedule_.front();
       ScheduleLease(lease);
     }
   }
   ```

3. **异步调度**:
   - 调度决策不阻塞任务提交
   - 使用回调处理调度结果

### 6.2 资源管理优化

1. **资源预留 (Reservation)**:
   ```
   Placement Group 可以预留资源
   - 避免资源碎片化
   - 保证 Gang Scheduling
   ```

2. **资源回收延迟**:
   ```
   Worker 完成任务后不立即释放资源
   - 保持 Worker 预热状态
   - 快速响应下一个任务
   ```

3. **对象内存单独管理**:
   ```
   Object Store Memory 与 Worker 内存分开
   - 避免相互干扰
   - 更精确的容量控制
   ```

### 6.3 对象管理优化

1. **智能溢出选择**:
   ```cpp
   // 优先溢出大对象
   // 最小化溢出次数
   sort(objects, [](a, b) { return a.size > b.size; });
   ```

2. **批量溢出和恢复**:
   ```
   多个对象一起溢出
   - 减少 IO 次数
   - 提高磁盘吞吐
   ```

3. **本地磁盘优先恢复**:
   ```
   优先从本地磁盘恢复对象
   - 避免网络传输
   - 降低延迟
   ```

### 6.4 Worker Pool 优化

1. **预启动 Worker**:
   ```bash
   # 配置预启动数量
   ray.init(num_cpus=8)
   # Raylet 启动时创建 8 个 Python Worker
   ```

2. **限制并发启动**:
   ```cpp
   // 避免同时启动过多 Worker 导致资源竞争
   maximum_startup_concurrency = 10
   ```

3. **Worker 复用**:
   ```
   相同 Runtime Env 的任务复用 Worker
   - 减少进程启动开销
   - 减少 Runtime Env 创建开销
   ```

## 7. 关键配置参数

### 7.1 NodeManager 配置

```cpp
struct NodeManagerConfig {
  // 节点资源配置
  ResourceSet resource_config;
  
  // Worker 端口范围
  int min_worker_port = 10000;
  int max_worker_port = 10999;
  
  // Worker 数量限制
  int64_t num_workers_soft_limit = 1000;
  
  // 预启动 Worker 数量
  int num_prestart_python_workers = 0;
  
  // 最大并发启动数
  int maximum_startup_concurrency = 10;
  
  // 资源上报周期 (毫秒)
  uint64_t report_resources_period_ms = 100;
  
  // 指标收集周期 (毫秒)
  uint64_t record_metrics_period_ms = 1000;
  
  // IO Worker 数量
  int max_io_workers = 4;
};
```

### 7.2 环境变量

```bash
# Worker 注册超时 (秒)
export RAY_worker_register_timeout_seconds=60

# Worker 启动数量软限制
export RAY_maximum_gcs_destroyed_actor_cached_count=100000

# 对象溢出阈值 (字节)
export RAY_min_spilling_size=1048576  # 1MB

# 本地调度器队列大小
export RAY_max_tasks_in_flight_per_worker=1

# 资源上报批量大小
export RAY_resource_broadcast_batch_size=512
```

### 7.3 性能调优建议

**高吞吐场景**:
- 增加 `num_prestart_python_workers` (预启动更多 Worker)
- 增加 `maximum_startup_concurrency` (允许更多并发启动)
- 增加 `max_io_workers` (更多 IO Worker 处理 Spill/Restore)

**低延迟场景**:
- 减少 `report_resources_period_ms` (更频繁上报资源)
- 启用本地优先调度
- 增加 Object Store 内存 (减少 Spill)

**内存受限场景**:
- 降低 `num_prestart_python_workers`
- 启用对象溢出
- 配置合适的 `min_spilling_size`

## 8. 与其他 Ray 组件的交互

```
┌──────────────────────────────────────────────────────────┐
│                    Ray Application                       │
│              (Driver, Worker, ray.* APIs)                │
└──────────────────────────────────────────────────────────┘
                          ↓ (Task Submit, Object Get)
┌──────────────────────────────────────────────────────────┐
│                      Core Worker                         │
│         (Task Execution, Object Management)              │
└──────────────────────────────────────────────────────────┘
         ↓ (RPC)                                ↓ (RPC)
┌──────────────────────────┐          ┌──────────────────┐
│      Raylet              │          │       GCS        │
│  ┌──────────────────┐   │          │  ┌────────────┐ │
│  │  Node Manager    │◄──┼──────────┼─►│GCS Server  │ │
│  │  - Task Schedule │   │  (Sync)  │  │- Metadata  │ │
│  │  - Resource Mgmt │   │          │  │- Actor     │ │
│  │  - Worker Pool   │   │          │  └────────────┘ │
│  └──────────────────┘   │          └──────────────────┘
│  ┌──────────────────┐   │
│  │ Object Manager   │◄──┼───┐
│  │  - Pull/Push     │   │   │ (Object Transfer)
│  │  - Location Track│   │   │
│  └──────────────────┘   │   │
│  ┌──────────────────┐   │   │
│  │Local Object Mgr  │   │   │
│  │  - Pin/Spill     │   │   │
│  │  - Restore       │   │   │
│  └──────────────────┘   │   │
└──────────────────────────┘   │
         ↓ (Unix Socket)       │
┌──────────────────────────┐   │
│    Plasma Store          │   │
│ (Shared Memory Storage)  │   │
└──────────────────────────┘   │
                                │
         Other Raylet ◄─────────┘
         (Remote Node)
```

**交互说明**:

1. **Raylet -> GCS**:
   - 注册节点和上报资源
   - 订阅全局事件（节点变化、Actor 创建等）
   - 查询节点和 Actor 信息

2. **Raylet -> Core Worker**:
   - 分配任务给 Worker
   - 请求 Worker 执行任务
   - 接收任务完成通知

3. **Raylet -> Plasma Store**:
   - 创建、读取、删除对象
   - 接收对象添加/删除通知

4. **Raylet <-> Raylet**:
   - 转发任务（Spillback）
   - 传输对象（Pull/Push）

## 9. 调试技巧

### 9.1 查看 Raylet 日志

```bash
# Raylet 日志位置
tail -f /tmp/ray/session_latest/logs/raylet.out

# 查看特定组件的日志
grep "NodeManager" /tmp/ray/session_latest/logs/raylet.out
grep "WorkerPool" /tmp/ray/session_latest/logs/raylet.out
grep "ClusterResourceScheduler" /tmp/ray/session_latest/logs/raylet.out
```

### 9.2 启用详细日志

```bash
# 设置日志级别
export RAY_BACKEND_LOG_LEVEL=debug

# 启动 Ray
ray start --head

# 或者在代码中设置
ray.init(logging_level="debug")
```

### 9.3 查看资源使用情况

```python
import ray

ray.init()

# 查看集群资源
print("Cluster resources:", ray.cluster_resources())
print("Available resources:", ray.available_resources())

# 查看节点信息
print("Nodes:", ray.nodes())
```

### 9.4 使用 Ray Dashboard

```bash
# 启动 Ray 时会自动启动 Dashboard
ray start --head

# 访问 Dashboard
# http://localhost:8265

# Dashboard 提供:
# - 节点资源使用情况
# - 任务执行状态
# - Actor 状态
# - 对象存储使用情况
# - Worker 列表
```

### 9.5 使用 gdb 调试

```bash
# 找到 raylet 进程
ps aux | grep raylet

# 附加 gdb
gdb -p <raylet_pid>

# 设置断点
(gdb) break ray::raylet::NodeManager::HandleRequestWorkerLease
(gdb) break ray::raylet::LocalLeaseManager::GrantLease
(gdb) break ray::raylet::WorkerPool::PopWorker

# 继续执行
(gdb) continue

# 查看调用栈
(gdb) bt

# 查看变量
(gdb) print lease.spec
(gdb) print worker->state_
```

### 9.6 分析性能瓶颈

```python
# 使用 Ray 的 profiling 工具
import ray
from ray import profiling

# 启用 profiling
ray.init(runtime_env={"env_vars": {"RAY_profiling": "1"}})

@ray.remote
def my_task():
    # your code
    pass

# 查看性能报告
# Dashboard -> Profiling 页面
```

## 10. 常见问题

### Q1: 任务调度很慢怎么办?

**可能原因**:
1. 资源不足,任务在队列中等待
2. Worker 启动慢（Python import 慢）
3. 对象依赖拉取慢

**解决方案**:
```python
# 1. 检查资源使用
print(ray.cluster_resources())
print(ray.available_resources())

# 2. 预启动 Worker
ray.init(num_cpus=8, num_gpus=2)

# 3. 增加并发启动数
# 修改 ray.raylet.NodeManagerConfig.maximum_startup_concurrency

# 4. 使用本地模式测试
ray.init(local_mode=True)  # 单进程模式,快速调试
```

### Q2: Worker 启动失败

**可能原因**:
1. Worker 注册超时
2. Runtime Environment 创建失败
3. 端口被占用

**解决方案**:
```bash
# 1. 增加超时时间
export RAY_worker_register_timeout_seconds=120

# 2. 检查 Runtime Env 日志
tail -f /tmp/ray/session_latest/logs/runtime_env_agent.log

# 3. 指定 Worker 端口范围
ray.init(
    min_worker_port=10000,
    max_worker_port=20000
)
```

### Q3: 对象溢出导致性能下降

**原因**: 磁盘 I/O 比内存慢得多

**解决方案**:
```python
# 1. 增加 Object Store 内存
ray.init(object_store_memory=20 * 1024**3)  # 20 GB

# 2. 及时删除不需要的对象
del large_object
ray.internal.free([object_ref])

# 3. 使用 SSD 而不是 HDD

# 4. 调整溢出阈值
# export RAY_min_spilling_size=10485760  # 10MB
```

### Q4: 任务在某个节点上无法执行

**可能原因**:
1. 节点资源不足
2. 节点标签不匹配
3. Placement Group 约束

**解决方案**:
```python
# 1. 检查节点资源
print(ray.nodes())

# 2. 使用调度选项
@ray.remote(
    num_cpus=1,
    scheduling_strategy="SPREAD"  # 分散调度
)
def task():
    pass

# 3. 指定节点
@ray.remote(
    scheduling_strategy=ray.util.scheduling_strategies.NodeAffinitySchedulingStrategy(
        node_id="node_id_xxx",
        soft=True  # 软约束,资源不足时可以调度到其他节点
    )
)
def task():
    pass
```

### Q5: 内存不足，Worker 被杀死

**原因**: 节点内存耗尽,触发 OOM Killer

**解决方案**:
```python
# 1. 限制 Worker 数量
ray.init(num_cpus=4)  # 只启动 4 个 Worker

# 2. 监控内存使用
# Dashboard -> Memory 页面

# 3. 使用 Memory Monitor
# Ray 会自动监控内存,并在内存不足时杀死低优先级 Worker

# 4. 配置 Worker Killing Policy
# export RAY_worker_killing_policy=retriable_fifo
# 优先杀死可重试的任务的 Worker
```

## 11. 源码阅读检查清单

根据 Raylet 的特点,阅读源码时应该关注:

### ✅ 启动和初始化
- [x] Raylet 的启动流程 → 详见 [Raylet_启动初始化详解.md](./Raylet_启动初始化详解.md) 第2节
- [x] NodeManager 的初始化 → 详见 [Raylet_启动初始化详解.md](./Raylet_启动初始化详解.md) 第3节
- [x] 各个子组件的创建顺序 → 详见 [Raylet_启动初始化详解.md](./Raylet_启动初始化详解.md) 第4节
- [x] 与 GCS 的连接和注册 → 详见 [Raylet_启动初始化详解.md](./Raylet_启动初始化详解.md) 第5-6节

### ✅ 任务调度
- [x] RPC 请求的处理流程 → 详见 [Raylet_任务调度详解.md](./Raylet_任务调度详解.md) 第2节
- [x] ClusterTaskManager 的调度逻辑 → 详见 [Raylet_任务调度详解.md](./Raylet_任务调度详解.md) 第3节
- [x] LocalTaskManager 的本地调度 → 详见 [Raylet_任务调度详解.md](./Raylet_任务调度详解.md) 第4节
- [x] 调度策略的选择和执行 → 详见 [Raylet_任务调度详解.md](./Raylet_任务调度详解.md) 第5节
- [x] 任务依赖的处理 → 详见 [Raylet_任务调度详解.md](./Raylet_任务调度详解.md) 第6节

### ✅ 资源管理
- [x] 资源的表示和跟踪 → 详见 [Raylet_资源管理详解.md](./Raylet_资源管理详解.md) 第2节
- [x] 资源的分配和释放 → 详见 [Raylet_资源管理详解.md](./Raylet_资源管理详解.md) 第3节
- [x] 集群资源视图的更新 → 详见 [Raylet_资源管理详解.md](./Raylet_资源管理详解.md) 第4节
- [x] Placement Group 的资源预留 → 详见 [Raylet_资源管理详解.md](./Raylet_资源管理详解.md) 第5节

### ✅ Worker 管理
- [x] Worker 的启动流程 → 详见 [Raylet_Worker管理详解.md](./Raylet_Worker管理详解.md) 第2节
- [x] Worker 的注册和状态管理 → 详见 [Raylet_Worker管理详解.md](./Raylet_Worker管理详解.md) 第3节
- [x] Worker Pool 的管理策略 → 详见 [Raylet_Worker管理详解.md](./Raylet_Worker管理详解.md) 第4节
- [x] Runtime Environment 的创建 → 详见 [Raylet_Worker管理详解.md](./Raylet_Worker管理详解.md) 第5节
- [x] Worker 的复用机制 → 详见 [Raylet_Worker管理详解.md](./Raylet_Worker管理详解.md) 第6节

### ✅ 对象管理
- [x] 对象的 Pin/Unpin 机制 → 详见 [Raylet_对象管理详解.md](./Raylet_对象管理详解.md) 第2节
- [x] 对象的 Spill 触发和执行 → 详见 [Raylet_对象管理详解.md](./Raylet_对象管理详解.md) 第3节
- [x] 对象的 Restore 流程 → 详见 [Raylet_对象管理详解.md](./Raylet_对象管理详解.md) 第4节
- [x] 与 Owner 的协调 → 详见 [Raylet_对象管理详解.md](./Raylet_对象管理详解.md) 第5节
- [x] IO Worker Pool 的使用 → 详见 [Raylet_对象管理详解.md](./Raylet_对象管理详解.md) 第6节

### ✅ 故障处理
- [x] Worker 故障的检测和处理 → 详见 [Raylet_故障处理详解.md](./Raylet_故障处理详解.md) 第2节
- [x] 节点故障的处理 → 详见 [Raylet_故障处理详解.md](./Raylet_故障处理详解.md) 第3节
- [x] 任务的重试机制 → 详见 [Raylet_故障处理详解.md](./Raylet_故障处理详解.md) 第4节
- [x] Actor 的故障恢复 → 详见 [Raylet_故障处理详解.md](./Raylet_故障处理详解.md) 第5节

### ✅ 性能优化
- [x] 本地优先调度 → 详见 [Raylet_性能优化详解.md](./Raylet_性能优化详解.md) 第2节
- [x] 批量操作 → 详见 [Raylet_性能优化详解.md](./Raylet_性能优化详解.md) 第3节
- [x] 异步处理 → 详见 [Raylet_性能优化详解.md](./Raylet_性能优化详解.md) 第4节
- [x] 缓存和复用 → 详见 [Raylet_性能优化详解.md](./Raylet_性能优化详解.md) 第5节

## 12. 扩展阅读

### 相关论文
- **Ray**: "Ray: A Distributed Framework for Emerging AI Applications" (OSDI 2018)
- **Ray 1.x**: "Ownership: A Distributed Futures System for Fine-Grained Tasks" (NSDI 2021)

### 相关文档
- [Ray Architecture Whitepaper](https://docs.ray.io/en/latest/ray-core/internals.html)
- [Ray Scheduling Documentation](https://docs.ray.io/en/latest/ray-core/scheduling/index.html)
- [Ray Memory Management](https://docs.ray.io/en/latest/ray-core/scheduling/memory-management.html)

### 源码目录结构
```
ray/src/ray/raylet/
├── raylet.h/.cc                 # Raylet 主入口
├── node_manager.h/.cc           # NodeManager 核心
├── main.cc                      # 启动入口
│
├── scheduling/                  # 调度子系统
│   ├── cluster_resource_scheduler.h/.cc
│   ├── local_resource_manager.h/.cc
│   ├── cluster_lease_manager.h/.cc
│   └── policy/                 # 调度策略
│       ├── hybrid_scheduling_policy.h/.cc
│       ├── node_affinity_scheduling_policy.h/.cc
│       └── ...
│
├── worker_pool.h/.cc           # Worker 进程池
├── worker.h/.cc                # Worker 抽象
├── local_lease_manager.h/.cc   # 本地租约管理
├── local_object_manager.h/.cc  # 本地对象管理
├── wait_manager.h/.cc          # 等待操作管理
├── agent_manager.h/.cc         # Agent 管理
└── ...
```

## 13. 总结

Ray Raylet 是 Ray 分布式系统的核心调度组件,其设计精髓在于:

1. **统一架构**: 将任务调度和对象管理统一到同一个进程
2. **分层调度**: 集群级调度 + 本地调度的两层架构
3. **灵活策略**: 支持多种调度策略,适应不同场景
4. **高效复用**: Worker 进程池复用,减少启动开销
5. **智能管理**: 对象的智能 Pin/Spill/Restore 机制
6. **细粒度资源管理**: 精确跟踪和分配各种资源

通过深入理解 Raylet 的设计和实现,可以学到分布式调度系统的最佳实践,特别是:
- 如何设计高效的任务调度器
- 如何管理分布式资源
- 如何处理任务依赖
- 如何优化进程和内存管理

**推荐阅读顺序**:
1. 第 1-2 章: 理解整体架构和核心组件
2. 第 3 章阶段一: 掌握启动流程和核心类
3. 第 4 章: 深入各个核心流程
4. 第 3 章阶段二-五: 逐步深入各个子系统
5. 第 5-6 章: 学习设计精髓和性能优化
6. 📖 **配套详解文档**: 深入学习启动、调度、资源管理的完整实现细节

---

## 14. 文档导航

为了帮助您更好地理解 Ray Raylet，我们提供了以下配套文档：

| 文档 | 内容概述 | 适合人群 |
|------|---------|---------|
| **本文档** | 源码阅读路径、整体架构、核心流程图 | 初次阅读源码者 |
| **[Raylet_启动初始化详解.md](./Raylet_启动初始化详解.md)** | 进程启动、NodeManager 初始化、子组件创建顺序、GCS 连接注册 | 理解 Raylet 启动流程 |
| **[Raylet_任务调度详解.md](./Raylet_任务调度详解.md)** | RPC 处理、ClusterTaskManager、LocalTaskManager、调度策略、依赖处理 | 深入研究任务调度机制 |
| **[Raylet_资源管理详解.md](./Raylet_资源管理详解.md)** | 资源表示追踪、分配释放、集群视图更新、Placement Group 预留 | 理解资源管理机制 |
| **[Raylet_Worker管理详解.md](./Raylet_Worker管理详解.md)** | Worker 启动、注册状态管理、WorkerPool 策略、Runtime Env、Worker 复用 | 掌握 Worker 生命周期管理 |
| **[Raylet_对象管理详解.md](./Raylet_对象管理详解.md)** | Pin/Unpin 机制、Spill 触发执行、Restore 流程、Owner 协调、IO Worker Pool | 理解本地对象内存管理 |
| **[Raylet_故障处理详解.md](./Raylet_故障处理详解.md)** | Worker 故障检测、节点故障处理、任务重试、Actor 故障恢复 | 学习故障容错机制 |
| **[Raylet_性能优化详解.md](./Raylet_性能优化详解.md)** | 本地优先调度、批量操作、异步处理、缓存复用 | 优化 Ray 应用性能 |
| **[GCS_源码阅读指南.md](./GCS_源码阅读指南.md)** | GCS 架构和核心功能 | 理解全局控制服务 |
| **[ObjectManager_源码阅读指南.md](./ObjectManager_源码阅读指南.md)** | 对象管理和传输 | 理解对象存储系统 |

**学习路径建议**:

**基础路径** (适合新手):
1. 先阅读本文档了解 Raylet 的整体架构
2. 学习 [Raylet_启动初始化详解.md](./Raylet_启动初始化详解.md) 了解启动流程
3. 阅读 [Raylet_任务调度详解.md](./Raylet_任务调度详解.md) 理解调度机制
4. 参考检查清单 (第11章) 逐一验证理解程度

**进阶路径** (适合有经验的开发者):
1. 学习 [Raylet_资源管理详解.md](./Raylet_资源管理详解.md) 掌握资源管理
2. 深入 [Raylet_Worker管理详解.md](./Raylet_Worker管理详解.md) 理解 Worker 生命周期
3. 研究 [Raylet_对象管理详解.md](./Raylet_对象管理详解.md) 掌握内存管理

**专题路径** (适合特定需求):
- **容错性**: [Raylet_故障处理详解.md](./Raylet_故障处理详解.md) + [GCS_故障检测详解.md](./GCS_故障检测详解.md)
- **性能优化**: [Raylet_性能优化详解.md](./Raylet_性能优化详解.md) + [ObjectManager_对象传输详解.md](./ObjectManager_对象传输详解.md)
- **分布式系统**: 本文档 + [GCS_源码阅读指南.md](./GCS_源码阅读指南.md)

希望这份指南能帮助您深入理解 Ray Raylet 的源码! Happy coding! 🚀

