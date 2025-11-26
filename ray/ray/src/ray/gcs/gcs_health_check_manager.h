// Copyright 2022 The Ray Authors.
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
 * GCS健康检查管理器
 * 
 * 负责监控Ray集群中所有节点的健康状态。
 * 
 * 工作机制：
 * 1. 拉取式健康检查：主动向Raylet发送健康检查RPC
 * 2. 超时检测：如果节点在指定时间内未响应，标记为不健康
 * 3. 失败阈值：连续失败达到阈值后，判定节点死亡
 * 4. 死亡回调：节点死亡时调用回调函数通知GcsNodeManager
 * 
 * 健康检查流程：
 * ```
 * 1. AddNode() - 开始监控节点
 * 2. 等待initial_delay_ms后发起第一次检查
 * 3. 每period_ms发送一次健康检查RPC
 * 4. 如果超时或失败，减少health_check_remaining_
 * 5. 如果health_check_remaining_降至0，调用FailNode()
 * 6. FailNode()触发on_node_death_callback_并停止监控
 * ```
 * 
 * 配置参数：
 * - initial_delay_ms: 首次检查延迟（默认值来自RayConfig）
 * - timeout_ms: 每次检查的超时时间
 * - period_ms: 检查间隔
 * - failure_threshold: 失败阈值
 * 
 * 注意：
 * - 所有IO操作都在同一个io_service线程上执行
 * - 节点可以重复添加（虽然不推荐在Ray集群中重用节点ID）
 * - RemoveNode()后节点将停止被监控
 */

#pragma once

#include <grpcpp/grpcpp.h>

#include <cstdint>
#include <functional>
#include <memory>
#include <vector>

#include "absl/container/flat_hash_map.h"
#include "ray/common/asio/instrumented_io_context.h"
#include "ray/common/id.h"
#include "ray/common/ray_config.h"
#include "ray/util/thread_checker.h"
#include "src/proto/grpc/health/v1/health.grpc.pb.h"

namespace ray::gcs {

/**
 * GCS健康检查管理器类
 * 
 * 用于跟踪Ray集群中节点的健康状态。
 * 健康检查采用拉取式（pull-based）方式，即此模块主动向Raylet发送
 * 健康检查请求以判断Raylet是否健康。如果Raylet多次不健康，
 * 模块将判定该Raylet已死亡。
 * 
 * 当节点死亡时，会调用构造函数传入的回调函数，并从GcsHealthCheckManager中
 * 移除该节点。之后可以重新添加该节点（虽然在Ray集群中不建议重用节点ID，
 * 但本类不强制执行此限制）。
 * 
 * 所有IO操作都在同一个线程上进行，由传入的io_service管理。
 * 
 * TODO (iycheng): 将GcsHealthCheckManager移至ray/common
 */
class GcsHealthCheckManager : public std::enable_shared_from_this<GcsHealthCheckManager> {
 public:
  /**
   * 工厂方法：创建GcsHealthCheckManager实例
   * 
   * @param io_service 所有操作应在其上运行的IO服务线程
   * @param on_node_death_callback 节点被标记为故障时的回调函数
   * @param initial_delay_ms 首次健康检查的延迟（默认从RayConfig获取）
   * @param timeout_ms 每次健康检查的超时时间
   * @param period_ms 同一节点两次健康检查之间的间隔
   * @param failure_threshold 节点因健康检查失败而被标记为死亡的阈值
   * @return 健康检查管理器的共享指针
   */
  static std::shared_ptr<GcsHealthCheckManager> Create(
      instrumented_io_context &io_service,
      std::function<void(const NodeID &)> on_node_death_callback,
      int64_t initial_delay_ms = RayConfig::instance().health_check_initial_delay_ms(),
      int64_t timeout_ms = RayConfig::instance().health_check_timeout_ms(),
      int64_t period_ms = RayConfig::instance().health_check_period_ms(),
      int64_t failure_threshold = RayConfig::instance().health_check_failure_threshold());

  ~GcsHealthCheckManager();

  /**
   * 开始跟踪节点的健康状态
   * 可以从非io-context线程安全调用
   * 
   * @param node_id 节点ID
   * @param channel 到该节点的gRPC通道
   */
  void AddNode(const NodeID &node_id, std::shared_ptr<grpc::Channel> channel);

  /**
   * 停止跟踪节点的健康状态
   * 可以从非io-context线程安全调用
   * 
   * @param node_id 要停止跟踪的节点ID
   */
  void RemoveNode(const NodeID &node_id);

  /**
   * 返回所有被监控且存活的节点
   * 注意：必须从io-context线程调用
   * 
   * @return 此类正在监控的节点ID列表
   */
  std::vector<NodeID> GetAllNodes() const;

  /**
   * 将给定节点标记为健康
   * 这样健康检查管理器可以节省一些检查RPC
   * 可以从非io-context线程安全调用
   * 
   * @param node_id 节点ID
   */
  void MarkNodeHealthy(const NodeID &node_id);

 private:
  GcsHealthCheckManager(instrumented_io_context &io_service,
                        std::function<void(const NodeID &)> on_node_death_callback,
                        int64_t initial_delay_ms,
                        int64_t timeout_ms,
                        int64_t period_ms,
                        int64_t failure_threshold);

  /// Fail a node when health check failed. It'll stop the health checking and
  /// call `on_node_death_callback_`.
  ///
  /// \param node_id The id of the node.
  void FailNode(const NodeID &node_id);

  using Timer = boost::asio::deadline_timer;

  /// The context for the health check. It's to support unary call.
  /// It can be updated to support streaming call for efficiency.
  class HealthCheckContext {
   public:
    HealthCheckContext(std::shared_ptr<GcsHealthCheckManager> manager,
                       std::shared_ptr<grpc::Channel> channel,
                       NodeID node_id)
        : manager_(manager),
          node_id_(node_id),
          timer_(manager->io_service_),
          health_check_remaining_(manager->failure_threshold_) {
      request_.set_service(node_id.Hex());
      stub_ = grpc::health::v1::Health::NewStub(std::move(channel));
      timer_.expires_from_now(
          boost::posix_time::milliseconds(manager->initial_delay_ms_));
      timer_.async_wait([this](auto) { StartHealthCheck(); });
    }

    void Stop();

    void SetLatestHealthTimestamp(absl::Time ts) { latest_known_healthy_timestamp_ = ts; }

   private:
    void StartHealthCheck();

    std::weak_ptr<GcsHealthCheckManager> manager_;

    NodeID node_id_;

    // Timestamp for latest known status when node is healthy.
    absl::Time latest_known_healthy_timestamp_ = absl::InfinitePast();

    // Whether the health check has stopped.
    bool stopped_ = false;

    /// gRPC related fields
    std::unique_ptr<::grpc::health::v1::Health::Stub> stub_;

    ::grpc::health::v1::HealthCheckRequest request_;

    /// The timer is used to do async wait before the next try.
    Timer timer_;

    /// The remaining check left. If it reaches 0, the node will be marked as dead.
    int64_t health_check_remaining_;
  };

  /// The main service. All method needs to run on this thread.
  instrumented_io_context &io_service_;

  /// Callback when the node failed.
  std::function<void(const NodeID &)> on_node_death_callback_;

  /// The context of the health check for each nodes.
  /// Only living nodes are bookkept, while failed one will be removed.
  absl::flat_hash_map<NodeID, HealthCheckContext *> health_check_contexts_;

  /// Checker to make sure there's no concurrent access for node addition and removal.
  const ThreadChecker thread_checker_;

  /// The delay for the first health check request.
  const int64_t initial_delay_ms_;
  /// Timeout for each health check request.
  const int64_t timeout_ms_;
  /// Intervals between two health check.
  const int64_t period_ms_;
  /// The number of failures before the node is considered as dead.
  const int64_t failure_threshold_;
};

}  // namespace ray::gcs
