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
 * GCS Actor调度器
 * 
 * 负责将Actor调度到集群中合适的节点上。
 * 
 * 核心功能：
 * 1. Actor调度：根据资源需求选择合适的节点
 * 2. 租约管理：向Raylet请求Worker租约
 * 3. 故障处理：处理节点或Worker故障时的Actor重调度
 * 4. 调度取消：支持取消正在调度的Actor
 * 5. Worker释放：释放不再使用的Actor Worker
 * 
 * 调度流程：
 * ```
 * 1. Schedule(actor) - 开始调度Actor
 * 2. 查询集群资源 (通过GcsNodeManager)
 * 3. 选择满足资源需求的节点
 * 4. 向ClusterLeaseManager请求租约
 * 5. 租约成功 -> 向Raylet发送创建Actor请求
 * 6. Raylet创建Worker并加载Actor
 * 7. 成功 -> 调用schedule_success_handler
 *    失败 -> 调用schedule_failure_handler并重试
 * ```
 * 
 * 重要概念：
 * - Lease（租约）：向Raylet申请使用Worker的权限
 * - Pending Actors：等待调度的Actor队列
 * - In-flight Scheduling：正在调度中的Actor
 * 
 * 注意：此类不是线程安全的
 */

#pragma once
#include <gtest/gtest_prod.h>

#include <memory>
#include <string>
#include <utility>
#include <vector>

#include "absl/container/flat_hash_map.h"
#include "absl/container/flat_hash_set.h"
#include "ray/common/asio/instrumented_io_context.h"
#include "ray/common/id.h"
#include "ray/gcs/gcs_actor.h"
#include "ray/gcs/gcs_node_manager.h"
#include "ray/gcs/gcs_table_storage.h"
#include "ray/raylet/scheduling/cluster_lease_manager.h"
#include "ray/rpc/raylet/raylet_client_interface.h"
#include "ray/rpc/raylet/raylet_client_pool.h"
#include "ray/rpc/worker/core_worker_client_pool.h"

namespace ray {
using raylet::ClusterLeaseManager;
namespace gcs {

/// Actor调度失败回调函数类型
/// 参数：失败的Actor、失败类型、失败消息
using GcsActorSchedulerFailureCallback =
    std::function<void(std::shared_ptr<GcsActor>,
                       rpc::RequestWorkerLeaseReply::SchedulingFailureType,
                       const std::string &)>;

/// Actor调度成功回调函数类型
/// 参数：成功的Actor、Raylet的回复
using GcsActorSchedulerSuccessCallback =
    std::function<void(std::shared_ptr<GcsActor>, const rpc::PushTaskReply &reply)>;

/**
 * GCS Actor调度器接口
 * 
 * 定义Actor调度的标准接口
 */
class GcsActorSchedulerInterface {
 public:
  /**
   * 调度指定的Actor
   * 
   * @param actor 要调度的Actor
   */
  virtual void Schedule(std::shared_ptr<GcsActor> actor) = 0;

  /**
   * 在GCS服务器重启后重新调度Actor
   * 用于故障恢复场景
   * 
   * @param actor 要重新调度的Actor
   */
  virtual void Reschedule(std::shared_ptr<GcsActor> actor) = 0;

  /**
   * 取消所有正在调度到指定节点的Actor
   * 当节点故障时调用
   * 
   * @param node_id Worker所在节点的ID
   * @return 与指定节点ID关联的Actor ID列表
   */
  virtual std::vector<ActorID> CancelOnNode(const NodeID &node_id) = 0;

  /**
   * 取消向Raylet发送的未完成的租约请求
   * 
   * @param node_id 已发送Actor租约请求的节点ID
   * @param actor_id Actor的ID
   * @param lease_id 租约ID
   */
  virtual void CancelOnLeasing(const NodeID &node_id,
                               const ActorID &actor_id,
                               const LeaseID &lease_id) = 0;

  /**
   * 取消正在调度到指定Worker的Actor
   * 
   * @param node_id Worker所在节点的ID
   * @param worker_id Actor正在创建的Worker的ID
   * @return 与指定节点ID和Worker ID关联的Actor ID
   */
  virtual ActorID CancelOnWorker(const NodeID &node_id, const WorkerID &worker_id) = 0;

  /**
   * 通知Raylet释放未使用的Worker
   * 清理不再需要的Actor Worker资源
   * 
   * @param node_to_workers 每个节点使用的Worker列表
   */
  virtual void ReleaseUnusedActorWorkers(
      const absl::flat_hash_map<NodeID, std::vector<WorkerID>> &node_to_workers) = 0;

  /**
   * 处理Actor的销毁
   * 
   * @param actor 要销毁的Actor
   */
  virtual void OnActorDestruction(std::shared_ptr<GcsActor> actor) = 0;

  /**
   * 获取等待调度的Actor数量
   * 
   * @return 等待调度的Actor计数
   */
  virtual size_t GetPendingActorsCount() const = 0;

  /**
   * 取消正在进行中的Actor调度
   * 
   * @param actor 要取消的Actor
   * @return 是否成功取消
   */
  virtual bool CancelInFlightActorScheduling(const std::shared_ptr<GcsActor> &actor) = 0;

  /// 返回调度器的调试字符串
  virtual std::string DebugString() const = 0;

  virtual ~GcsActorSchedulerInterface() = default;
};

/**
 * GCS Actor调度器实现类
 * 
 * GcsActorScheduler负责调度注册到GcsActorManager的Actor。
 * 
 * 工作原理：
 * 1. 接收来自GcsActorManager的Actor调度请求
 * 2. 根据Actor的资源需求选择合适的节点
 * 3. 通过ClusterLeaseManager向Raylet请求Worker租约
 * 4. 租约成功后，向Raylet发送创建Actor的RPC请求
 * 5. 处理调度结果（成功或失败）
 * 
 * 注意：此类不是线程安全的
 */
class GcsActorScheduler : public GcsActorSchedulerInterface {
 public:
  /**
   * 创建GcsActorScheduler实例
   * 
   * @param io_context 主事件循环
   * @param gcs_actor_table 用于将Actor信息刷新到存储
   * @param gcs_node_manager 调度时使用的节点管理器
   * @param cluster_lease_manager 队列化和调度Actor创建任务的租约管理器
   * @param schedule_failure_handler 当没有可用节点调度Actor时调用
   * @param schedule_success_handler 当Actor在Worker上成功创建时调用
   * @param raylet_client_pool Raylet客户端池，用于构建到Raylet的连接
   * @param worker_client_pool 管理到核心Worker客户端的连接池
   * @param normal_task_resources_changed_callback 普通任务资源变更回调（可选）
   */
  explicit GcsActorScheduler(
      instrumented_io_context &io_context,
      GcsActorTable &gcs_actor_table,
      const GcsNodeManager &gcs_node_manager,
      ClusterLeaseManager &cluster_lease_manager_,
      GcsActorSchedulerFailureCallback schedule_failure_handler,
      GcsActorSchedulerSuccessCallback schedule_success_handler,
      rpc::RayletClientPool &raylet_client_pool,
      rpc::CoreWorkerClientPool &worker_client_pool,
      std::function<void(const NodeID &, const rpc::ResourcesData &)>
          normal_task_resources_changed_callback = nullptr);

  ~GcsActorScheduler() override = default;

  /**
   * 调度指定的Actor
   * 如果没有可用节点，Actor将被排队到`cluster_lease_manager_`中
   * 
   * @param actor 要调度的Actor
   */
  void Schedule(std::shared_ptr<GcsActor> actor) override;

  /**
   * 在GCS服务器重启后重新调度Actor
   * 
   * @param actor 要调度的Actor
   */
  void Reschedule(std::shared_ptr<GcsActor> actor) override;

  /// Cancel all actors that are being scheduled to the specified node.
  ///
  /// \param node_id ID of the node where the worker is located.
  /// \return ID list of actors associated with the specified node id.
  std::vector<ActorID> CancelOnNode(const NodeID &node_id) override;

  /// Cancel a outstanding leasing request to raylets.
  ///
  /// NOTE: The current implementation does not actually send lease cancel request to
  /// raylet. This method must be only used to ignore incoming raylet lease request
  /// responses.
  ///
  /// \param node_id ID of the node where the actor leasing request has been sent.
  /// \param actor_id ID of an actor.
  void CancelOnLeasing(const NodeID &node_id,
                       const ActorID &actor_id,
                       const LeaseID &lease_id) override;

  /// Cancel the actor that is being scheduled to the specified worker.
  ///
  /// \param node_id ID of the node where the worker is located.
  /// \param worker_id ID of the worker that the actor is creating on.
  /// \return ID of actor associated with the specified node id and worker id.
  ActorID CancelOnWorker(const NodeID &node_id, const WorkerID &worker_id) override;

  /// Notify raylets to release unused workers.
  ///
  /// \param node_to_workers Workers used by each node.
  void ReleaseUnusedActorWorkers(
      const absl::flat_hash_map<NodeID, std::vector<WorkerID>> &node_to_workers) override;

  /// Handle the destruction of an actor.
  ///
  /// \param actor The actor to be destoryed.
  void OnActorDestruction(std::shared_ptr<GcsActor> actor) override;

  std::string DebugString() const override;

  /// Get the count of pending actors, which considers both infeasible and waiting queues.
  ///
  /// \return The count of pending actors.
  size_t GetPendingActorsCount() const override;

  /// Cancel an in-flight actor scheduling.
  ///
  /// \param The actor to be cancelled.
  /// \return Whether the actor is cancelled successfully.
  bool CancelInFlightActorScheduling(const std::shared_ptr<GcsActor> &actor) override;

 protected:
  /// The GcsLeasedWorker is kind of abstraction of remote leased worker inside raylet. It
  /// contains the address of remote leased worker as well as the leased resources and the
  /// ID of the actor associated with this worker. Through this class, we can easily get
  /// the WorkerID, Endpoint, NodeID and the associated ActorID of the remote worker.
  class GcsLeasedWorker {
   public:
    /// Create a GcsLeasedWorker
    ///
    /// \param address the Address of the remote leased worker.
    /// \param resources the resources that leased from the remote node(raylet).
    /// \param actor_id ID of the actor associated with this leased worker.
    explicit GcsLeasedWorker(rpc::Address address,
                             std::vector<rpc::ResourceMapEntry> resources,
                             const ActorID &actor_id)
        : address_(std::move(address)),
          resources_(std::move(resources)),
          assigned_actor_id_(actor_id) {}
    virtual ~GcsLeasedWorker() = default;

    /// Get the Address of this leased worker.
    const rpc::Address &GetAddress() const { return address_; }

    /// Get the ip address of this leased worker.
    const std::string &GetIpAddress() const { return address_.ip_address(); }

    /// Get the listening port of the leased worker at remote side.
    uint16_t GetPort() const { return address_.port(); }

    /// Get the WorkerID of this leased worker.
    WorkerID GetWorkerID() const { return WorkerID::FromBinary(address_.worker_id()); }

    /// Get the NodeID of this leased worker.
    NodeID GetNodeID() const { return NodeID::FromBinary(address_.node_id()); }

    /// Get the id of the actor which is assigned to this leased worker.
    ActorID GetAssignedActorID() const { return assigned_actor_id_; }

    /// Get the leased resources.
    const std::vector<rpc::ResourceMapEntry> &GetLeasedResources() const {
      return resources_;
    }

   protected:
    /// The address of the remote leased worker.
    rpc::Address address_;
    /// The resources leased from remote node.
    std::vector<rpc::ResourceMapEntry> resources_;
    /// Id of the actor assigned to this worker.
    ActorID assigned_actor_id_;
  };

  /// Lease a worker from the specified node for the specified actor.
  ///
  /// \param actor A description of the actor to create. This object has the resource
  /// specification needed to lease workers from the specified node.
  /// \param node The node that the worker will be leased from.
  void LeaseWorkerFromNode(std::shared_ptr<GcsActor> actor,
                           std::shared_ptr<rpc::GcsNodeInfo> node);

  /// Handler to process a worker lease reply.
  ///
  /// \param actor The actor to be scheduled.
  /// \param node The selected node at which a worker is to be leased.
  /// \param status Status of the reply of `RequestWorkerLeaseRequest`.
  /// \param reply The reply of `RequestWorkerLeaseRequest`.
  virtual void HandleWorkerLeaseReply(std::shared_ptr<GcsActor> actor,
                                      std::shared_ptr<rpc::GcsNodeInfo> node,
                                      const Status &status,
                                      const rpc::RequestWorkerLeaseReply &reply);

  /// Retry leasing a worker from the specified node for the specified actor.
  /// Make it a virtual method so that the io_context_ could be mocked out.
  ///
  /// \param actor A description of the actor to create. This object has the resource
  /// specification needed to lease workers from the specified node.
  /// \param node The node that the worker will be leased from.
  virtual void RetryLeasingWorkerFromNode(std::shared_ptr<GcsActor> actor,
                                          std::shared_ptr<rpc::GcsNodeInfo> node);

  /// This method is only invoked inside `RetryLeasingWorkerFromNode`, the purpose of this
  /// is to make it easy to write unit tests.
  ///
  /// \param actor A description of the actor to create. This object has the resource
  /// specification needed to lease workers from the specified node.
  /// \param node The node that the worker will be leased from.
  void DoRetryLeasingWorkerFromNode(std::shared_ptr<GcsActor> actor,
                                    std::shared_ptr<rpc::GcsNodeInfo> node);

  /// Handler to process a granted lease.
  ///
  /// \param actor Contains the resources needed to lease workers from the specified node.
  /// \param reply The reply of `RequestWorkerLeaseRequest`.
  void HandleWorkerLeaseGrantedReply(std::shared_ptr<GcsActor> actor,
                                     const rpc::RequestWorkerLeaseReply &reply);

  /// A rejected rely means resources were preempted by normal tasks. Then
  /// update the cluster resource view and reschedule immediately.
  void HandleWorkerLeaseRejectedReply(std::shared_ptr<GcsActor> actor,
                                      const rpc::RequestWorkerLeaseReply &reply);

  /// Handler to request worker lease canceled.
  ///
  /// \param actor Contains the resources needed to lease workers from the specified node.
  /// \param node_id The node where the runtime env is failed to setup.
  /// \param failure_type The type of the canceling.
  /// \param scheduling_failure_message The scheduling failure error message.
  void HandleRequestWorkerLeaseCanceled(
      std::shared_ptr<GcsActor> actor,
      const NodeID &node_id,
      rpc::RequestWorkerLeaseReply::SchedulingFailureType failure_type,
      const std::string &scheduling_failure_message);

  /// Create the specified actor on the specified worker.
  ///
  /// \param actor The actor to be created.
  /// \param worker The worker that the actor will created on.
  void CreateActorOnWorker(std::shared_ptr<GcsActor> actor,
                           std::shared_ptr<GcsLeasedWorker> worker);

  /// Retry creating the specified actor on the specified worker asynchoronously.
  /// Make it a virtual method so that the io_context_ could be mocked out.
  ///
  /// \param actor The actor to be created.
  /// \param worker The worker that the actor will created on.
  virtual void RetryCreatingActorOnWorker(std::shared_ptr<GcsActor> actor,
                                          std::shared_ptr<GcsLeasedWorker> worker);

  /// This method is only invoked inside `RetryCreatingActorOnWorker`, the purpose of this
  /// is to make it easy to write unit tests.
  ///
  /// \param actor The actor to be created.
  /// \param worker The worker that the actor will created on.
  void DoRetryCreatingActorOnWorker(std::shared_ptr<GcsActor> actor,
                                    std::shared_ptr<GcsLeasedWorker> worker);

  /// Get an existing lease client or connect a new one.
  std::shared_ptr<RayletClientInterface> GetOrConnectRayletClient(
      const rpc::Address &raylet_address);

  /// Kill the actor on a node
  bool KillActorOnWorker(const rpc::Address &worker_address, ActorID actor_id);

  /// Schedule the actor at GCS. The target Raylet is selected by hybrid_policy by
  /// default.
  ///
  /// \param actor The actor to be scheduled.
  void ScheduleByGcs(std::shared_ptr<GcsActor> actor);

  /// Forward the actor to a Raylet for scheduling. The target Raylet is the same node for
  /// the actor's owner, or selected randomly.
  ///
  /// \param actor The actor to be scheduled.
  void ScheduleByRaylet(std::shared_ptr<GcsActor> actor);

  /// Return the resources acquired by the actor, which updates GCS' resource view.
  ///
  /// \param acthr The actor whose resources are being returned.
  void ReturnActorAcquiredResources(std::shared_ptr<GcsActor> actor);

 protected:
  /// The io loop that is used to delay execution of tasks (e.g.,
  /// execute_after).
  instrumented_io_context &io_context_;
  /// The actor info accessor.
  gcs::GcsActorTable &gcs_actor_table_;
  /// Map from node ID to the set of actors for whom we are trying to acquire a lease from
  /// that node. This is needed so that we can retry lease requests from the node until we
  /// receive a reply or the node is removed.
  absl::flat_hash_map<NodeID, absl::flat_hash_set<ActorID>> node_to_actors_when_leasing_;
  /// Map from node ID to the workers on which we are trying to create actors. This is
  /// needed so that we can cancel actor creation requests if the worker is removed.
  absl::flat_hash_map<NodeID,
                      absl::flat_hash_map<WorkerID, std::shared_ptr<GcsLeasedWorker>>>
      node_to_workers_when_creating_;
  /// Reference of GcsNodeManager.
  const GcsNodeManager &gcs_node_manager_;
  /// The cluster lease manager.
  ClusterLeaseManager &cluster_lease_manager_;
  /// The handler to handle the scheduling failures.
  GcsActorSchedulerFailureCallback schedule_failure_handler_;
  /// The handler to handle the successful scheduling.
  GcsActorSchedulerSuccessCallback schedule_success_handler_;
  /// The nodes which are releasing unused workers.
  absl::flat_hash_set<NodeID> nodes_of_releasing_unused_workers_;
  /// The cached raylet clients used to communicate with raylet.
  rpc::RayletClientPool &raylet_client_pool_;
  /// Core worker client pool shared by the GCS.
  rpc::CoreWorkerClientPool &worker_client_pool_;

  /// The resource changed listeners.
  std::vector<std::function<void()>> resource_changed_listeners_;

  /// Normal task resources changed callback.
  std::function<void(const NodeID &, const rpc::ResourcesData &)>
      normal_task_resources_changed_callback_;

  /// Select a node where the actor is forwarded (for queueing and scheduling).
  ///
  /// \param actor The actor to be forwarded.
  /// \return The selected node's ID. If the selection fails, NodeID::Nil() is returned.
  NodeID SelectForwardingNode(std::shared_ptr<GcsActor> actor);

  /// A helper function to select a node from alive nodes randomly.
  ///
  /// \return The selected node. If the selection fails, `nullptr` is returned.
  std::shared_ptr<rpc::GcsNodeInfo> SelectNodeRandomly() const;

  friend class GcsActorSchedulerTest;
  FRIEND_TEST(GcsActorSchedulerTest, TestScheduleFailedWithZeroNode);
  FRIEND_TEST(GcsActorSchedulerTest, TestScheduleActorSuccess);
  FRIEND_TEST(GcsActorSchedulerTest, TestScheduleRetryWhenLeasing);
  FRIEND_TEST(GcsActorSchedulerTest, TestScheduleRetryWhenCreating);
  FRIEND_TEST(GcsActorSchedulerTest, TestNodeFailedWhenLeasing);
  FRIEND_TEST(GcsActorSchedulerTest, TestLeasingCancelledWhenLeasing);
  FRIEND_TEST(GcsActorSchedulerTest, TestNodeFailedWhenCreating);
  FRIEND_TEST(GcsActorSchedulerTest, TestWorkerFailedWhenCreating);
  FRIEND_TEST(GcsActorSchedulerTest, TestSpillback);
  FRIEND_TEST(GcsActorSchedulerTest, TestReschedule);
  FRIEND_TEST(GcsActorSchedulerTest, TestReleaseUnusedActorWorkers);
  FRIEND_TEST(GcsActorSchedulerTestWithGcsScheduling,
              TestScheduleFailedWithZeroNodeByGcs);
  FRIEND_TEST(GcsActorSchedulerTestWithGcsScheduling, TestNotEnoughClusterResources);
  FRIEND_TEST(GcsActorSchedulerTestWithGcsScheduling, TestScheduleAndDestroyOneActor);
  FRIEND_TEST(GcsActorSchedulerTestWithGcsScheduling, TestBalancedSchedule);
  FRIEND_TEST(GcsActorSchedulerTestWithGcsScheduling,
              TestRejectedRequestWorkerLeaseReply);
  FRIEND_TEST(GcsActorSchedulerTestWithGcsScheduling, TestScheduleRetryWhenLeasingByGcs);
  FRIEND_TEST(GcsActorSchedulerTestWithGcsScheduling, TestScheduleRetryWhenCreatingByGcs);
  FRIEND_TEST(GcsActorSchedulerTestWithGcsScheduling, TestNodeFailedWhenLeasingByGcs);
  FRIEND_TEST(GcsActorSchedulerTestWithGcsScheduling,
              TestLeasingCancelledWhenLeasingByGcs);
  FRIEND_TEST(GcsActorSchedulerTestWithGcsScheduling, TestNodeFailedWhenCreatingByGcs);
  FRIEND_TEST(GcsActorSchedulerTestWithGcsScheduling, TestWorkerFailedWhenCreatingByGcs);
  FRIEND_TEST(GcsActorSchedulerTestWithGcsScheduling, TestRescheduleByGcs);
  FRIEND_TEST(GcsActorSchedulerTestWithGcsScheduling, TestReleaseUnusedActorWorkersByGcs);

  friend class GcsActorSchedulerMockTest;
  FRIEND_TEST(GcsActorSchedulerMockTest, KillWorkerLeak1);
  FRIEND_TEST(GcsActorSchedulerMockTest, KillWorkerLeak2);
};

}  // namespace gcs
}  // namespace ray
