// Copyright 2017 The Ray Authors.
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//  http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

/**
 * GCS服务器核心类定义
 * 
 * 本文件定义了Ray GCS (Global Control Store) 服务器的核心类 GcsServer。
 * GcsServer是整个GCS系统的协调者，负责：
 * 1. 管理所有GCS子模块（节点管理器、Actor管理器、任务管理器等）
 * 2. 提供gRPC服务接口供其他Ray组件调用
 * 3. 管理与底层存储（Redis/RocksDB）的交互
 * 4. 协调集群资源分配和调度
 * 5. 维护集群元数据的一致性
 */

#pragma once

#include <memory>
#include <string>

#include "ray/common/asio/asio_util.h"
#include "ray/common/asio/instrumented_io_context.h"
#include "ray/common/asio/postable.h"
#include "ray/common/ray_syncer/ray_syncer.h"
#include "ray/common/runtime_env_manager.h"
#include "ray/gcs/gcs_function_manager.h"
#include "ray/gcs/gcs_health_check_manager.h"
#include "ray/gcs/gcs_init_data.h"
#include "ray/gcs/gcs_kv_manager.h"
#include "ray/gcs/gcs_resource_manager.h"
#include "ray/gcs/gcs_server_io_context_policy.h"
#include "ray/gcs/gcs_table_storage.h"
#include "ray/gcs/gcs_task_manager.h"
#include "ray/gcs/pubsub_handler.h"
#include "ray/gcs/runtime_env_handler.h"
#include "ray/gcs/store_client/in_memory_store_client.h"
#include "ray/gcs/store_client/observable_store_client.h"
#include "ray/gcs/store_client/redis_store_client.h"
#include "ray/gcs/usage_stats_client.h"
#include "ray/observability/ray_event_recorder.h"
#include "ray/pubsub/gcs_publisher.h"
#include "ray/raylet/scheduling/cluster_lease_manager.h"
#include "ray/raylet/scheduling/cluster_resource_scheduler.h"
#include "ray/rpc/client_call.h"
#include "ray/rpc/grpc_server.h"
#include "ray/rpc/metrics_agent_client.h"
#include "ray/rpc/raylet/raylet_client_pool.h"
#include "ray/rpc/worker/core_worker_client_pool.h"
#include "ray/util/throttler.h"

namespace ray {
using raylet::ClusterLeaseManager;
using raylet::NoopLocalLeaseManager;

namespace gcs {

/**
 * GCS服务器配置结构体
 * 
 * 包含GCS服务器运行所需的所有配置参数
 */
struct GcsServerConfig {
  std::string grpc_server_name = "GcsServer";  // gRPC服务器名称
  uint16_t grpc_server_port = 0;  // gRPC服务器监听端口
  uint16_t grpc_server_thread_num = 1;  // gRPC服务器线程数
  uint16_t metrics_agent_port = 0;  // 指标代理端口
  std::string redis_username;  // Redis用户名
  std::string redis_password;  // Redis密码
  std::string redis_address;  // Redis服务器地址
  uint16_t redis_port = 6379;  // Redis端口号
  bool enable_redis_ssl = false;  // 是否启用Redis SSL/TLS连接
  bool retry_redis = true;  // 连接失败时是否重试Redis
  bool enable_sharding_conn = false;  // 是否启用分片连接
  std::string node_ip_address;  // 当前节点的IP地址
  std::string log_dir;  // 日志文件目录
  std::string raylet_config_list;  // Raylet配置列表（包含所有raylet相关配置）
  std::string session_name;  // Ray会话名称
};

// 前向声明：GCS各个管理器类
class GcsNodeManager;  // 节点管理器：管理集群中所有节点的生命周期
class GcsActorManager;  // Actor管理器：管理所有Actor的生命周期
class GcsJobManager;  // 作业管理器：管理Ray作业的生命周期
class GcsWorkerManager;  // Worker管理器：管理Worker进程
class GcsPlacementGroupScheduler;  // 放置组调度器：负责放置组的调度
class GcsPlacementGroupManager;  // 放置组管理器：管理放置组
class GcsTaskManager;  // 任务管理器：管理任务状态
class GcsAutoscalerStateManager;  // 自动伸缩状态管理器：管理集群自动伸缩

/**
 * GCS服务器核心类
 * 
 * GcsServer是Ray集群的全局控制存储服务器，负责处理来自GcsClient的所有请求，
 * 并透明地将命令传输到后端可靠存储（如Redis）。
 * 
 * 主要职责：
 * 1. 管理集群元数据（节点、Actor、任务、作业等）
 * 2. 协调Actor创建和调度
 * 3. 管理集群资源分配
 * 4. 提供高可用性和故障恢复
 * 
 * 设计文档：
 * https://docs.google.com/document/d/1d-9qBlsh2UQHo-AWMWR0GptI_Ajwu4SKx0Q0LHKPpeI/edit#heading=h.csi0gaglj2pv
 *
 * 生命周期说明：
 * 1. GCS服务器包含大量数据成员，GCS服务器的生命周期长于所有这些成员
 * 2. GCS表存储和所有GCS管理器共享一个生命周期，从`DoStart`调用开始到`Stop`结束
 */
class GcsServer {
 public:
  /**
   * 构造函数：创建GCS服务器实例
   * 
   * @param config GCS服务器配置
   * @param main_service 主IO服务上下文，用于处理异步操作
   * @param event_recorder_dropped_events_counter 事件记录器丢弃事件的指标计数器
   */
  GcsServer(const GcsServerConfig &config,
            instrumented_io_context &main_service,
            ray::observability::MetricInterface &event_recorder_dropped_events_counter);
  
  /**
   * 析构函数：销毁GCS服务器实例
   */
  virtual ~GcsServer();

  /**
   * 启动GCS服务器
   * 初始化所有管理器、启动RPC服务、连接存储等
   */
  void Start();

  /**
   * 停止GCS服务器
   * 停止所有管理器、关闭RPC服务、断开存储连接等
   */
  void Stop();

  /**
   * 获取GCS服务器的端口号
   * @return GCS服务器监听的端口
   */
  int GetPort() const { return rpc_server_.GetPort(); }

  /**
   * 检查GCS服务器是否已启动
   * @return true表示已启动，false表示未启动
   */
  bool IsStarted() const { return is_started_; }

  /**
   * 检查GCS服务器是否已停止
   * @return true表示已停止，false表示未停止
   */
  bool IsStopped() const { return is_stopped_; }

  /**
   * 获取集群ID
   * @return 当前Ray集群的唯一标识符
   */
  const ClusterID &GetClusterId() const { return rpc_server_.GetClusterId(); }

  /**
   * 存储类型枚举
   * 定义GCS使用的底层存储类型
   */
  enum class StorageType {
    UNKNOWN = 0,        // 未知类型
    IN_MEMORY = 1,      // 内存存储（用于测试）
    REDIS_PERSIST = 2,  // Redis持久化存储（生产环境）
  };

  static constexpr char kInMemoryStorage[] = "memory";  // 内存存储标识
  static constexpr char kRedisStorage[] = "redis";      // Redis存储标识

  /**
   * 测试专用：更新GCS资源管理器
   * 用于单元测试中更新资源视图
   * 
   * @param node_id 节点ID
   * @param resource_view_sync_message 资源视图同步消息
   */
  void UpdateGcsResourceManagerInTest(
      const NodeID &node_id,
      const syncer::ResourceViewSyncMessage &resource_view_sync_message) {
    RAY_CHECK(gcs_resource_manager_ != nullptr);
    gcs_resource_manager_->UpdateFromResourceView(node_id, resource_view_sync_message);
  }

 protected:
  /**
   * 执行启动流程
   * 使用GCS初始化数据启动所有管理器和服务
   * 
   * @param gcs_init_data GCS初始化数据（从持久化存储恢复的数据）
   */
  void DoStart(const GcsInitData &gcs_init_data);

  /// 初始化节点管理器：管理集群中所有节点的注册、心跳和生命周期
  void InitGcsNodeManager(const GcsInitData &gcs_init_data);

  /// 初始化健康检查管理器：监控节点健康状态
  void InitGcsHealthCheckManager(const GcsInitData &gcs_init_data);

  /// 初始化资源管理器：管理集群资源的分配和使用
  void InitGcsResourceManager(const GcsInitData &gcs_init_data);

  /// 初始化Ray同步服务：用于节点间状态同步
  void InitRaySyncer(const GcsInitData &gcs_init_data);

  /// 初始化集群资源调度器：负责资源的调度决策
  void InitClusterResourceScheduler();

  /// 初始化集群租约管理器：管理资源租约
  void InitClusterLeaseManager();

  /// 初始化作业管理器：管理Ray作业的生命周期
  void InitGcsJobManager(const GcsInitData &gcs_init_data);

  /// 初始化Actor管理器：管理所有Actor的创建、调度和故障恢复
  void InitGcsActorManager(const GcsInitData &gcs_init_data);

  /// 初始化放置组管理器：管理放置组的创建和调度
  void InitGcsPlacementGroupManager(const GcsInitData &gcs_init_data);

  /// 初始化Worker管理器：管理Worker进程
  void InitGcsWorkerManager();

  /// 初始化任务管理器：管理任务状态和事件
  void InitGcsTaskManager();

  /// 初始化自动伸缩状态管理器：管理集群自动扩缩容
  void InitGcsAutoscalerStateManager(const GcsInitData &gcs_init_data);

  /// 初始化使用统计客户端：收集和上报使用统计信息
  void InitUsageStatsClient();

  /// 初始化KV管理器：提供键值存储服务
  void InitKVManager();

  /// 初始化KV服务：提供KV存储的RPC接口
  void InitKVService();

  /// 初始化函数管理器：管理远程函数
  void InitFunctionManager();

  /// 初始化发布订阅处理器：处理GCS的发布订阅消息
  void InitPubSubHandler();

  /// 初始化运行时环境管理器：管理运行时环境
  void InitRuntimeEnvManager();

  /// 安装事件监听器：设置各个管理器之间的事件通知机制
  void InstallEventListeners();

 private:
  /// 从配置中获取要使用的KV存储类型
  StorageType GetStorageType() const;

  /// 定期打印调试信息
  std::string GetDebugState() const;

  /// 将调试信息转储到debug_state_gcs.txt文件
  void DumpDebugStateToFile() const;

  /// 从各个模块收集统计信息
  void RecordMetrics() const;

  /// 获取持久化的集群ID，如果不存在则生成新的并持久化
  /// 预期在服务器运行期间是幂等的
  /// 在continuation.io_context()中进行多次InternalKV调用
  void GetOrGenerateClusterId(Postable<void(ClusterID cluster_id)> continuation);

  /// 打印ASIO事件循环统计信息用于调试
  void PrintAsioStats();

  /// 获取Redis客户端选项
  RedisClientOptions GetRedisClientOptions();

  /// 尝试执行全局垃圾回收
  void TryGlobalGC();

  /// IO上下文提供者：管理GCS的IO上下文策略
  IOContextProvider<GcsServerIOContextPolicy> io_context_provider_;

  /// 注意：数据成员的声明顺序应遵循依赖关系
  ///
  /// GCS服务器配置
  const GcsServerConfig config_;
  /// 使用的存储类型（内存存储或Redis）
  const StorageType storage_type_;
  /// gRPC服务器：处理来自客户端的RPC请求
  rpc::GrpcServer rpc_server_;
  /// 客户端调用管理器：由所有RayletClient共享
  rpc::ClientCallManager client_call_manager_;
  /// Raylet客户端池：用于与Raylet节点通信
  rpc::RayletClientPool raylet_client_pool_;
  /// Worker客户端池：用于与Worker进程通信
  rpc::CoreWorkerClientPool worker_client_pool_;
  /// 集群资源调度器：负责集群资源的调度决策
  std::shared_ptr<ClusterResourceScheduler> cluster_resource_scheduler_;
  /// 本地租约管理器（空操作实现）
  NoopLocalLeaseManager local_lease_manager_;
  /// GCS表存储：管理GCS的持久化存储
  std::unique_ptr<gcs::GcsTableStorage> gcs_table_storage_;
  /// 集群租约管理器：管理资源租约
  std::unique_ptr<ClusterLeaseManager> cluster_lease_manager_;
  /// GCS资源管理器：依赖于cluster_lease_manager_
  /// 负责管理集群资源的分配和使用情况
  std::unique_ptr<GcsResourceManager> gcs_resource_manager_;
  /// 自动伸缩状态管理器：管理集群自动扩缩容
  std::unique_ptr<GcsAutoscalerStateManager> gcs_autoscaler_state_manager_;
  /// GCS消息发布器：用于发布GCS相关的消息
  std::unique_ptr<pubsub::GcsPublisher> gcs_publisher_;
  /// GCS节点管理器：管理集群中所有节点的生命周期
  std::unique_ptr<GcsNodeManager> gcs_node_manager_;
  /// 健康检查管理器：监控节点健康状态
  std::shared_ptr<GcsHealthCheckManager> gcs_healthcheck_manager_;
  /// GCS放置组管理器：管理放置组的创建和生命周期
  std::unique_ptr<GcsPlacementGroupManager> gcs_placement_group_manager_;
  /// GCS Actor管理器：管理所有Actor的生命周期
  std::unique_ptr<GcsActorManager> gcs_actor_manager_;
  /// GCS放置组调度器：依赖于raylet_client_pool_
  /// 负责放置组的调度决策
  std::unique_ptr<GcsPlacementGroupScheduler> gcs_placement_group_scheduler_;
  /// 函数表管理器：管理远程函数
  std::unique_ptr<GCSFunctionManager> function_manager_;
  /// 运行时环境管理器：存储GCS为运行时环境保存的URI引用
  std::unique_ptr<ray::RuntimeEnvManager> runtime_env_manager_;
  /// 全局KV存储处理器：提供键值存储服务
  std::unique_ptr<GcsInternalKVManager> kv_manager_;
  /// 作业信息处理器：管理Ray作业的生命周期
  std::unique_ptr<GcsJobManager> gcs_job_manager_;
  /// Ray事件记录器：用于记录各种事件（如作业事件、节点事件等）
  rpc::ClientCallManager event_aggregator_client_call_manager_;
  std::unique_ptr<rpc::EventAggregatorClient> event_aggregator_client_;
  std::unique_ptr<observability::RayEventRecorder> ray_event_recorder_;

  /// Ray Syncer相关字段
  /// RaySyncer：用于节点间状态同步
  std::unique_ptr<syncer::RaySyncer> ray_syncer_;
  /// RaySyncer服务：提供同步服务的RPC接口
  std::unique_ptr<syncer::RaySyncerService> ray_syncer_service_;

  /// GCS服务器的节点ID
  NodeID gcs_node_id_;

  /// 使用统计客户端：收集和上报Ray使用统计信息
  std::unique_ptr<UsageStatsClient> usage_stats_client_;
  /// GCS Worker管理器：管理Worker进程
  std::unique_ptr<GcsWorkerManager> gcs_worker_manager_;
  /// 运行时环境处理器：处理运行时环境相关的请求
  std::unique_ptr<RuntimeEnvHandler> runtime_env_handler_;
  /// GCS发布订阅处理器：处理内部的发布订阅消息
  std::unique_ptr<InternalPubSubHandler> pubsub_handler_;
  /// GCS任务管理器：管理任务状态变更事件
  std::unique_ptr<GcsTaskManager> gcs_task_manager_;
  /// 基于gRPC的发布订阅的周期性运行器
  std::shared_ptr<PeriodicalRunner> pubsub_periodical_runner_;
  /// 周期性运行器：用于周期性执行函数
  std::shared_ptr<PeriodicalRunner> periodical_runner_;
  /// GCS服务状态标志（用于单元测试）
  std::atomic<bool> is_started_;  // 是否已启动
  std::atomic<bool> is_stopped_;  // 是否已停止
  /// 检测到任务等待调度的计数
  int task_pending_schedule_detected_ = 0;
  /// 全局垃圾回收的限流器
  std::unique_ptr<Throttler> global_gc_throttler_;
  /// 指标代理客户端：用于调用指标代理的gRPC服务器
  std::unique_ptr<rpc::MetricsAgentClient> metrics_agent_client_;
};

}  // namespace gcs
}  // namespace ray
