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
 * GCS节点管理器
 * 
 * 负责管理Ray集群中所有节点的生命周期，包括：
 * 1. 节点注册：当新节点（Raylet）启动时处理注册请求
 * 2. 节点心跳：监控节点健康状态
 * 3. 节点排空：处理节点排空请求（优雅下线）
 * 4. 节点故障：检测和处理节点故障
 * 5. 节点信息管理：维护存活和死亡节点的信息
 * 
 * 核心数据结构：
 * - alive_nodes_: 存储所有存活节点的映射表
 * - dead_nodes_: 存储所有死亡节点的映射表
 * - draining_nodes_: 存储正在排空的节点的映射表
 */

#pragma once

#include <deque>
#include <memory>
#include <string>
#include <utility>
#include <vector>

#include "absl/container/flat_hash_map.h"
#include "ray/common/asio/instrumented_io_context.h"
#include "ray/common/id.h"
#include "ray/gcs/gcs_init_data.h"
#include "ray/gcs/gcs_table_storage.h"
#include "ray/gcs/grpc_service_interfaces.h"
#include "ray/observability/ray_event_recorder_interface.h"
#include "ray/pubsub/gcs_publisher.h"
#include "ray/rpc/raylet/raylet_client_pool.h"
#include "ray/stats/metric_defs.h"
#include "ray/util/event.h"
#include "src/ray/protobuf/autoscaler.pb.h"
#include "src/ray/protobuf/gcs.pb.h"
#include "src/ray/protobuf/ray_syncer.pb.h"

namespace ray {
namespace gcs {

class GcsAutoscalerStateManagerTest;
class GcsStateTest;

/**
 * GCS节点管理器类
 * 
 * GcsNodeManager负责管理和监控集群中的所有节点，以及处理节点和资源相关的RPC请求。
 * 
 * 主要功能：
 * 1. 处理节点注册和注销
 * 2. 管理节点生命周期（存活、排空、死亡）
 * 3. 节点故障检测和处理
 * 4. 节点信息的持久化存储
 * 5. 发布节点状态变更事件
 * 
 * 注意：此类不是线程安全的
 */
class GcsNodeManager : public rpc::NodeInfoGcsServiceHandler {
 public:
  /**
   * 创建GCS节点管理器实例
   * 
   * @param gcs_publisher GCS消息发布器，用于发布节点状态变更事件
   * @param gcs_table_storage GCS表存储，用于持久化节点信息
   * @param io_context IO上下文，用于异步操作
   * @param raylet_client_pool Raylet客户端池，用于与Raylet通信
   * @param cluster_id 集群ID
   * @param ray_event_recorder Ray事件记录器
   * @param session_name 会话名称
   */
  GcsNodeManager(pubsub::GcsPublisher *gcs_publisher,
                 GcsTableStorage *gcs_table_storage,
                 instrumented_io_context &io_context,
                 rpc::RayletClientPool *raylet_client_pool,
                 const ClusterID &cluster_id,
                 observability::RayEventRecorderInterface &ray_event_recorder,
                 const std::string &session_name);

  /**
   * 处理获取集群ID的RPC请求
   * 
   * @param request 请求参数
   * @param reply 回复参数
   * @param send_reply_callback 发送回复的回调函数
   */
  void HandleGetClusterId(rpc::GetClusterIdRequest request,
                          rpc::GetClusterIdReply *reply,
                          rpc::SendReplyCallback send_reply_callback) override;

  /**
   * 处理来自Raylet的节点注册RPC请求
   * 当一个新的Raylet节点启动时，会调用此方法进行注册
   * 
   * @param request 注册请求，包含节点信息
   * @param reply 注册回复
   * @param send_reply_callback 发送回复的回调函数
   */
  void HandleRegisterNode(rpc::RegisterNodeRequest request,
                          rpc::RegisterNodeReply *reply,
                          rpc::SendReplyCallback send_reply_callback) override;

  /**
   * 处理来自Raylet的节点注销RPC请求
   * 当节点正常关闭时会调用此方法
   * 
   * @param request 注销请求
   * @param reply 注销回复
   * @param send_reply_callback 发送回复的回调函数
   */
  void HandleUnregisterNode(rpc::UnregisterNodeRequest request,
                            rpc::UnregisterNodeReply *reply,
                            rpc::SendReplyCallback send_reply_callback) override;

  /**
   * 处理节点排空RPC请求
   * 用于优雅下线节点，标记节点为排空状态，不再接受新任务
   * 
   * @param request 排空请求
   * @param reply 排空回复
   * @param send_reply_callback 发送回复的回调函数
   */
  void HandleDrainNode(rpc::DrainNodeRequest request,
                       rpc::DrainNodeReply *reply,
                       rpc::SendReplyCallback send_reply_callback) override;

  /**
   * 处理获取所有节点信息的RPC请求
   * 返回集群中所有节点（存活和死亡）的信息
   * 
   * @param request 请求参数
   * @param reply 回复参数，包含所有节点信息
   * @param send_reply_callback 发送回复的回调函数
   */
  void HandleGetAllNodeInfo(rpc::GetAllNodeInfoRequest request,
                            rpc::GetAllNodeInfoReply *reply,
                            rpc::SendReplyCallback send_reply_callback) override;

  /**
   * 处理GCS的存活检查请求
   * 用于健康检查，确认GCS服务器是否正常运行
   * 
   * @param request 请求参数
   * @param reply 回复参数
   * @param send_reply_callback 发送回复的回调函数
   */
  void HandleCheckAlive(rpc::CheckAliveRequest request,
                        rpc::CheckAliveReply *reply,
                        rpc::SendReplyCallback send_reply_callback) override;

  /**
   * 处理节点故障
   * 将故障节点标记为死亡状态并更新GCS节点表
   * 
   * @param node_id 故障节点的ID
   * @param node_table_updated_callback 节点信息更新到GCS节点表后的回调函数
   */
  void OnNodeFailure(const NodeID &node_id,
                     const std::function<void()> &node_table_updated_callback);

  /**
   * 添加一个存活节点
   * 将新节点加入到alive_nodes_映射表中，并触发节点添加事件
   * 
   * @param node 要添加的节点信息
   */
  void AddNode(std::shared_ptr<rpc::GcsNodeInfo> node);

  /**
   * 设置节点为排空状态
   * 标记节点为排空中，该节点不再接受新的任务或Actor
   * 
   * @param node_id 排空节点的ID（该节点必须已经在存活节点中）
   * @param request 排空节点请求，包含排空原因等信息
   */
  void SetNodeDraining(const NodeID &node_id,
                       std::shared_ptr<rpc::autoscaler::DrainNodeRequest> request);

  /**
   * 从存活节点中移除一个节点
   * 同时设置节点的死亡信息，并将其移至死亡节点列表
   * 
   * @param node_id 要移除的节点ID
   * @param node_death_info 节点死亡信息（包含死亡原因、时间等）
   * @return 已移除的节点（包含死亡信息）。如果节点未找到则返回nullptr
   */
  std::shared_ptr<rpc::GcsNodeInfo> RemoveNode(const NodeID &node_id,
                                               const rpc::NodeDeathInfo &node_death_info);

  /// Get alive node by ID.
  ///
  /// \param node_id The id of the node.
  /// \return the node if it is alive. Optional empty value if it is not alive.
  std::optional<std::shared_ptr<rpc::GcsNodeInfo>> GetAliveNode(
      const NodeID &node_id) const;

  /// Get all alive nodes.
  ///
  /// \return all alive nodes.
  const absl::flat_hash_map<NodeID, std::shared_ptr<rpc::GcsNodeInfo>> &GetAllAliveNodes()
      const {
    return alive_nodes_;
  }

  /// Get all dead nodes.
  const absl::flat_hash_map<NodeID, std::shared_ptr<rpc::GcsNodeInfo>> &GetAllDeadNodes()
      const {
    return dead_nodes_;
  }

  /// Add listener to monitor the remove action of nodes.
  ///
  /// \param listener The handler which process the remove of nodes.
  void AddNodeRemovedListener(
      std::function<void(std::shared_ptr<rpc::GcsNodeInfo>)> listener) {
    RAY_CHECK(listener);
    node_removed_listeners_.emplace_back(std::move(listener));
  }

  /// Add listener to monitor the add action of nodes.
  ///
  /// \param listener The handler which process the add of nodes.
  void AddNodeAddedListener(
      std::function<void(std::shared_ptr<rpc::GcsNodeInfo>)> listener) {
    RAY_CHECK(listener);
    node_added_listeners_.emplace_back(std::move(listener));
  }

  /// Initialize with the gcs tables data synchronously.
  /// This should be called when GCS server restarts after a failure.
  ///
  /// \param gcs_init_data.
  void Initialize(const GcsInitData &gcs_init_data);

  std::string DebugString() const;

  /// Drain the given node.
  /// Idempotent.
  /// This is technically not draining a node. It should be just called "kill node".
  virtual void DrainNode(const NodeID &node_id);

  /// Update node state from a resource view sync message if the node is alive.
  ///
  /// \param node_id The ID of the node to update.
  /// \param resource_view_sync_message The sync message containing the new state.
  void UpdateAliveNode(
      const NodeID &node_id,
      const rpc::syncer::ResourceViewSyncMessage &resource_view_sync_message);

 private:
  /// Add the dead node to the cache. If the cache is full, the earliest dead node is
  /// evicted.
  ///
  /// \param node The node which is dead.
  void AddDeadNodeToCache(std::shared_ptr<rpc::GcsNodeInfo> node);

  /// Infer death cause of the node based on existing draining requests.
  ///
  /// \param node_id The ID of the node. The node must not be removed
  /// from alive nodes yet.
  /// \return The inferred death info of the node.
  rpc::NodeDeathInfo InferDeathInfo(const NodeID &node_id);

  void WriteNodeExportEvent(const rpc::GcsNodeInfo &node_info,
                            bool is_register_event) const;

  // Verify if export events should be written for EXPORT_NODE source types
  bool IsExportAPIEnabledNode() const {
    return IsExportAPIEnabledSourceType(
        "EXPORT_NODE",
        RayConfig::instance().enable_export_api_write(),
        RayConfig::instance().enable_export_api_write_config());
  }

  rpc::ExportNodeData::GcsNodeState ConvertGCSNodeStateToExport(
      rpc::GcsNodeInfo::GcsNodeState node_state) const {
    switch (node_state) {
    case rpc::GcsNodeInfo_GcsNodeState::GcsNodeInfo_GcsNodeState_ALIVE:
      return rpc::ExportNodeData_GcsNodeState::ExportNodeData_GcsNodeState_ALIVE;
    case rpc::GcsNodeInfo_GcsNodeState::GcsNodeInfo_GcsNodeState_DEAD:
      return rpc::ExportNodeData_GcsNodeState::ExportNodeData_GcsNodeState_DEAD;
    default:
      // Unknown rpc::GcsNodeInfo::GcsNodeState value
      RAY_LOG(FATAL) << "Invalid value for rpc::GcsNodeInfo::GcsNodeState "
                     << rpc::GcsNodeInfo::GcsNodeState_Name(node_state);
      return rpc::ExportNodeData_GcsNodeState::ExportNodeData_GcsNodeState_DEAD;
    }
  }

  rpc::ExportNodeData::NodeDeathInfo::Reason ConvertNodeDeathReasonToExport(
      rpc::NodeDeathInfo::Reason reason) const {
    switch (reason) {
    case rpc::NodeDeathInfo_Reason::NodeDeathInfo_Reason_UNSPECIFIED:
      return rpc::ExportNodeData_NodeDeathInfo_Reason::
          ExportNodeData_NodeDeathInfo_Reason_UNSPECIFIED;
    case rpc::NodeDeathInfo_Reason::NodeDeathInfo_Reason_EXPECTED_TERMINATION:
      return rpc::ExportNodeData_NodeDeathInfo_Reason::
          ExportNodeData_NodeDeathInfo_Reason_EXPECTED_TERMINATION;
    case rpc::NodeDeathInfo_Reason::NodeDeathInfo_Reason_UNEXPECTED_TERMINATION:
      return rpc::ExportNodeData_NodeDeathInfo_Reason::
          ExportNodeData_NodeDeathInfo_Reason_UNEXPECTED_TERMINATION;
    case rpc::NodeDeathInfo_Reason::NodeDeathInfo_Reason_AUTOSCALER_DRAIN_PREEMPTED:
      return rpc::ExportNodeData_NodeDeathInfo_Reason::
          ExportNodeData_NodeDeathInfo_Reason_AUTOSCALER_DRAIN_PREEMPTED;
    case rpc::NodeDeathInfo_Reason::NodeDeathInfo_Reason_AUTOSCALER_DRAIN_IDLE:
      return rpc::ExportNodeData_NodeDeathInfo_Reason::
          ExportNodeData_NodeDeathInfo_Reason_AUTOSCALER_DRAIN_IDLE;
    default:
      // Unknown rpc::GcsNodeInfo::GcsNodeState value
      RAY_LOG(FATAL) << "Invalid value for rpc::NodeDeathInfo::Reason "
                     << rpc::NodeDeathInfo::Reason_Name(reason);
      return rpc::ExportNodeData_NodeDeathInfo_Reason::
          ExportNodeData_NodeDeathInfo_Reason_UNSPECIFIED;
    }
  }

  /// Alive nodes.
  absl::flat_hash_map<NodeID, std::shared_ptr<rpc::GcsNodeInfo>> alive_nodes_;
  /// Draining nodes.
  /// This map is used to store the nodes which have received the drain request.
  /// Invariant: its keys should alway be a subset of the keys of `alive_nodes_`,
  /// and entry in it should be removed whenever a node is removed from `alive_nodes_`.
  absl::flat_hash_map<NodeID, std::shared_ptr<rpc::autoscaler::DrainNodeRequest>>
      draining_nodes_;
  /// Dead nodes.
  absl::flat_hash_map<NodeID, std::shared_ptr<rpc::GcsNodeInfo>> dead_nodes_;
  /// The nodes are sorted according to the timestamp, and the oldest is at the head of
  /// the deque.
  std::deque<std::pair<NodeID, int64_t>> sorted_dead_node_list_;
  /// Listeners which monitors the addition of nodes.
  std::vector<std::function<void(std::shared_ptr<rpc::GcsNodeInfo>)>>
      node_added_listeners_;
  /// Listeners which monitors the removal of nodes.
  std::vector<std::function<void(std::shared_ptr<rpc::GcsNodeInfo>)>>
      node_removed_listeners_;
  /// A publisher for publishing gcs messages.
  pubsub::GcsPublisher *gcs_publisher_;
  /// Storage for GCS tables.
  GcsTableStorage *gcs_table_storage_;
  instrumented_io_context &io_context_;
  /// Raylet client pool.
  rpc::RayletClientPool *raylet_client_pool_;
  /// Cluster ID to be shared with clients when connecting.
  const ClusterID cluster_id_;
  observability::RayEventRecorderInterface &ray_event_recorder_;
  std::string session_name_;

  // Debug info.
  enum CountType {
    REGISTER_NODE_REQUEST = 0,
    DRAIN_NODE_REQUEST = 1,
    GET_ALL_NODE_INFO_REQUEST = 2,
    CountType_MAX = 3,
  };
  uint64_t counts_[CountType::CountType_MAX] = {0};

  /// If true, node events are exported for Export API
  bool export_event_write_enabled_ = false;

  /// Ray metrics
  ray::stats::Count ray_metric_node_failures_total_{
      /*name=*/"node_failure_total",
      /*description=*/"Number of node failures that have happened in the cluster.",
      /*unit=*/""};

  friend GcsAutoscalerStateManagerTest;
  friend GcsStateTest;
};

}  // namespace gcs
}  // namespace ray
