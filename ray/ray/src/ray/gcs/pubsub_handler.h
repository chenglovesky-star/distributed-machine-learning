// Copyright 2021 The Ray Authors.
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
 * GCS内部发布订阅处理器
 * 
 * 提供GCS的发布/订阅功能，允许Ray组件订阅GCS的状态变更事件。
 * 
 * 主要功能：
 * 1. 长轮询订阅：支持客户端使用长轮询方式订阅GCS更新
 * 2. 订阅者管理：注册和注销订阅者
 * 3. 消息发布：处理来自GCS的消息发布请求
 * 4. 批量命令处理：处理订阅者的批量订阅/取消订阅命令
 * 
 * 应用场景：
 * - Dashboard订阅集群状态更新
 * - Raylet订阅资源变更
 * - Driver订阅Actor状态变更
 */

#pragma once

#include <string>

#include "absl/container/flat_hash_map.h"
#include "absl/container/flat_hash_set.h"
#include "ray/gcs/grpc_service_interfaces.h"
#include "ray/pubsub/gcs_publisher.h"

namespace ray {
namespace gcs {

/**
 * 内部发布订阅处理器实现类
 * 
 * 这是`InternalPubsubHandler`的实现类。
 * 支持通过长轮询订阅来自GCS的更新，以及注册/注销订阅者。
 */
class InternalPubSubHandler : public rpc::InternalPubSubGcsServiceHandler {
 public:
  /**
   * 构造函数
   * 
   * @param io_service IO服务上下文
   * @param gcs_publisher GCS发布器，用于发布消息
   */
  InternalPubSubHandler(instrumented_io_context &io_service,
                        pubsub::GcsPublisher &gcs_publisher);

  /**
   * 处理GCS发布请求
   * GCS内部组件使用此接口发布消息到订阅者
   * 
   * @param request 发布请求，包含消息内容和目标频道
   * @param reply 回复参数
   * @param send_reply_callback 发送回复的回调函数
   */
  void HandleGcsPublish(rpc::GcsPublishRequest request,
                        rpc::GcsPublishReply *reply,
                        rpc::SendReplyCallback send_reply_callback) final;

  /**
   * 处理订阅者轮询请求（长轮询）
   * 订阅者通过长轮询方式获取更新，如果没有新消息会挂起请求
   * 
   * @param request 轮询请求，包含订阅的频道列表
   * @param reply 回复参数，包含可用的消息
   * @param send_reply_callback 发送回复的回调函数
   */
  void HandleGcsSubscriberPoll(rpc::GcsSubscriberPollRequest request,
                               rpc::GcsSubscriberPollReply *reply,
                               rpc::SendReplyCallback send_reply_callback) final;

  /**
   * 处理订阅者批量命令请求
   * 允许订阅者批量订阅或取消订阅多个频道
   * 
   * @param request 批量命令请求，包含订阅/取消订阅操作列表
   * @param reply 回复参数
   * @param send_reply_callback 发送回复的回调函数
   */
  void HandleGcsSubscriberCommandBatch(rpc::GcsSubscriberCommandBatchRequest request,
                                       rpc::GcsSubscriberCommandBatchReply *reply,
                                       rpc::SendReplyCallback send_reply_callback) final;

  /**
   * 异步移除订阅者
   * 
   * 此函数仅供外部调用者使用。
   * 内部可以直接从sender_to_subscribers_中删除，
   * 所有操作都应该在Publisher的io_service_上执行。
   * 
   * @param sender_id 要移除的发送者ID
   */
  void AsyncRemoveSubscriberFrom(const std::string &sender_id);

 private:
  /// IO服务上下文（不拥有所有权，与pubsub::Publisher共享）
  instrumented_io_context &io_service_;
  /// GCS发布器引用
  pubsub::GcsPublisher &gcs_publisher_;
  /// 发送者到订阅者的映射表：跟踪每个发送者的所有订阅者
  absl::flat_hash_map<std::string, absl::flat_hash_set<UniqueID>> sender_to_subscribers_;
};

}  // namespace gcs
}  // namespace ray
