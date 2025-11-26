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
 * GCS作业管理器
 * 
 * 负责管理Ray作业（Job）的整个生命周期，包括：
 * 1. 作业添加：记录新提交的作业信息
 * 2. 作业完成标记：标记作业为完成状态
 * 3. 作业信息查询：获取所有作业的信息
 * 4. 作业错误报告：记录作业执行过程中的错误
 * 5. 作业ID生成：为新作业分配唯一ID
 * 6. 作业配置管理：缓存和提供作业配置信息
 * 
 * 关键功能：
 * - 与节点死亡联动：当节点死亡时，自动标记相关作业为完成
 * - 运行时环境清理：作业完成后清理关联的运行时环境
 * - 事件发布：发布作业状态变更事件供其他组件订阅
 */

#pragma once

#include <cstdint>
#include <functional>
#include <memory>
#include <string>
#include <vector>

#include "absl/container/flat_hash_map.h"
#include "ray/common/runtime_env_manager.h"
#include "ray/gcs/gcs_function_manager.h"
#include "ray/gcs/gcs_init_data.h"
#include "ray/gcs/gcs_kv_manager.h"
#include "ray/gcs/gcs_table_storage.h"
#include "ray/gcs/grpc_service_interfaces.h"
#include "ray/observability/ray_event_recorder_interface.h"
#include "ray/pubsub/gcs_publisher.h"
#include "ray/rpc/worker/core_worker_client.h"
#include "ray/rpc/worker/core_worker_client_pool.h"
#include "ray/util/event.h"
#include "ray/util/thread_checker.h"

namespace ray {
namespace gcs {

// Please keep this in sync with the definition in ray_constants.py.
const std::string kRayInternalNamespacePrefix = "_ray_internal_";  // NOLINT

// Please keep these in sync with the definition in dashboard/modules/job/common.py.
// NOLINTNEXTLINE
const std::string kJobDataKeyPrefix = kRayInternalNamespacePrefix + "job_info_";
inline std::string JobDataKey(const std::string &submission_id) {
  return kJobDataKeyPrefix + submission_id;
}

using JobFinishListenerCallback =
    rpc::JobInfoGcsServiceHandler::JobFinishListenerCallback;

/**
 * GCS作业管理器类
 * 
 * 管理Ray作业的生命周期和状态。每个Ray应用程序对应一个作业，
 * GcsJobManager跟踪作业的元数据、配置和执行状态。
 */
class GcsJobManager : public rpc::JobInfoGcsServiceHandler {
 public:
  /**
   * 构造函数：创建作业管理器实例
   * 
   * @param gcs_table_storage GCS表存储，用于持久化作业信息
   * @param gcs_publisher GCS消息发布器，用于发布作业状态事件
   * @param runtime_env_manager 运行时环境管理器
   * @param function_manager 函数管理器
   * @param internal_kv 内部KV存储接口
   * @param io_context IO上下文
   * @param worker_client_pool Worker客户端池
   * @param ray_event_recorder Ray事件记录器
   * @param session_name 会话名称
   */
  explicit GcsJobManager(GcsTableStorage &gcs_table_storage,
                         pubsub::GcsPublisher &gcs_publisher,
                         RuntimeEnvManager &runtime_env_manager,
                         GCSFunctionManager &function_manager,
                         InternalKVInterface &internal_kv,
                         instrumented_io_context &io_context,
                         rpc::CoreWorkerClientPool &worker_client_pool,
                         observability::RayEventRecorderInterface &ray_event_recorder,
                         const std::string &session_name)
      : gcs_table_storage_(gcs_table_storage),
        gcs_publisher_(gcs_publisher),
        runtime_env_manager_(runtime_env_manager),
        function_manager_(function_manager),
        internal_kv_(internal_kv),
        io_context_(io_context),
        worker_client_pool_(worker_client_pool),
        ray_event_recorder_(ray_event_recorder),
        session_name_(session_name),
        export_event_write_enabled_(IsExportAPIEnabledDriverJob()) {}

  /**
   * 初始化作业管理器
   * 从持久化存储中恢复作业数据
   * 
   * @param gcs_init_data GCS初始化数据
   */
  void Initialize(const GcsInitData &gcs_init_data);

  /**
   * 处理添加作业的RPC请求
   * 记录新提交的作业信息到GCS
   * 
   * @param request 添加作业请求，包含作业ID和配置
   * @param reply 回复参数
   * @param send_reply_callback 发送回复的回调函数
   */
  void HandleAddJob(rpc::AddJobRequest request,
                    rpc::AddJobReply *reply,
                    rpc::SendReplyCallback send_reply_callback) override;

  /**
   * 处理标记作业完成的RPC请求
   * 将作业状态更新为已完成，并清理相关资源
   * 
   * @param request 标记作业完成请求
   * @param reply 回复参数
   * @param send_reply_callback 发送回复的回调函数
   */
  void HandleMarkJobFinished(rpc::MarkJobFinishedRequest request,
                             rpc::MarkJobFinishedReply *reply,
                             rpc::SendReplyCallback send_reply_callback) override;

  /**
   * 处理获取所有作业信息的RPC请求
   * 返回集群中所有作业的详细信息
   * 
   * @param request 请求参数
   * @param reply 回复参数，包含所有作业信息
   * @param send_reply_callback 发送回复的回调函数
   */
  void HandleGetAllJobInfo(rpc::GetAllJobInfoRequest request,
                           rpc::GetAllJobInfoReply *reply,
                           rpc::SendReplyCallback send_reply_callback) override;

  /**
   * 处理报告作业错误的RPC请求
   * 记录作业执行过程中发生的错误
   * 
   * @param request 报告作业错误请求
   * @param reply 回复参数
   * @param send_reply_callback 发送回复的回调函数
   */
  void HandleReportJobError(rpc::ReportJobErrorRequest request,
                            rpc::ReportJobErrorReply *reply,
                            rpc::SendReplyCallback send_reply_callback) override;

  /**
   * 处理获取下一个作业ID的RPC请求
   * 生成并返回一个唯一的作业ID
   * 
   * @param request 请求参数
   * @param reply 回复参数，包含新生成的作业ID
   * @param send_reply_callback 发送回复的回调函数
   */
  void HandleGetNextJobID(rpc::GetNextJobIDRequest request,
                          rpc::GetNextJobIDReply *reply,
                          rpc::SendReplyCallback send_reply_callback) override;

  /**
   * 添加作业完成监听器
   * 当作业完成时，将调用注册的监听器
   * 
   * @param listener 作业完成监听器回调函数
   */
  void AddJobFinishedListener(JobFinishListenerCallback listener) override;

  /**
   * 获取指定作业的配置
   * 
   * @param job_id 作业ID
   * @return 作业配置，如果作业不存在则返回nullptr
   */
  std::shared_ptr<rpc::JobConfig> GetJobConfig(const JobID &job_id) const;

  /// Handle a node death. This will marks all jobs associated with the
  /// specified node id as finished.
  ///
  /// \param node_id The specified node id.
  void OnNodeDead(const NodeID &node_id);

  void WriteDriverJobExportEvent(rpc::JobTableData job_data,
                                 rpc::events::DriverJobExecutionEvent::State state) const;

  // Verify if export events should be written for EXPORT_DRIVER_JOB source types
  bool IsExportAPIEnabledDriverJob() const {
    return IsExportAPIEnabledSourceType(
        "EXPORT_DRIVER_JOB",
        RayConfig::instance().enable_export_api_write(),
        RayConfig::instance().enable_export_api_write_config());
  }

  /// Record metrics.
  /// For job manager, (1) running jobs count gauge and (2) new finished jobs (whether
  /// succeed or fail) will be reported periodically.
  void RecordMetrics();

 private:
  void ClearJobInfos(const rpc::JobTableData &job_data);

  void MarkJobAsFinished(rpc::JobTableData job_table_data,
                         std::function<void(Status)> done_callback);

  // Used to validate invariants for threading; for example, all callbacks are executed on
  // the same thread.
  ThreadChecker thread_checker_;

  // Running Job Start Times, used to report metrics.
  // Maps JobID to job start time in milliseconds since epoch.
  absl::flat_hash_map<JobID, int64_t> running_job_start_times_;

  // Number of finished jobs since start of this GCS Server, used to report metrics.
  int64_t finished_jobs_count_ = 0;

  GcsTableStorage &gcs_table_storage_;
  pubsub::GcsPublisher &gcs_publisher_;

  /// Listeners which monitors the finish of jobs.
  std::vector<JobFinishListenerCallback> job_finished_listeners_;

  /// A cached mapping from job id to job config.
  absl::flat_hash_map<JobID, std::shared_ptr<rpc::JobConfig>> cached_job_configs_;

  ray::RuntimeEnvManager &runtime_env_manager_;
  GCSFunctionManager &function_manager_;
  InternalKVInterface &internal_kv_;
  instrumented_io_context &io_context_;
  rpc::CoreWorkerClientPool &worker_client_pool_;
  observability::RayEventRecorderInterface &ray_event_recorder_;
  std::string session_name_;

  /// If true, driver job events are exported for Export API
  bool export_event_write_enabled_ = false;
};

}  // namespace gcs
}  // namespace ray
