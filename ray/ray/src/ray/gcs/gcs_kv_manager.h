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
 * GCS内部KV存储管理器
 * 
 * 提供GCS的键值存储服务，用于存储Ray集群的配置和元数据。
 * 
 * 主要功能：
 * 1. 键值对操作：Get、Put、Del、Exists
 * 2. 批量操作：MultiGet
 * 3. 前缀查询：Keys（按前缀查找键）
 * 4. 命名空间支持：每个键都属于一个命名空间
 * 5. 配置服务：提供Ray内部配置的查询接口
 * 
 * 应用场景：
 * - 存储集群配置
 * - 存储作业元数据
 * - 存储用户自定义的键值对
 * - Runtime Environment配置存储
 * 
 * 注意：理想情况下应该与store client合并，但由于兼容性问题，
 * 目前保持分离。
 */

#pragma once

#include <memory>
#include <string>
#include <utility>
#include <vector>

#include "ray/common/asio/instrumented_io_context.h"
#include "ray/common/asio/postable.h"
#include "ray/common/status.h"
#include "ray/gcs/grpc_service_interfaces.h"

namespace ray {
namespace gcs {

/**
 * 内部KV存储接口
 * 
 * 内部KV实现的接口定义。
 * 理想情况下应该与store client合并，但由于兼容性问题，
 * 目前保持分离。
 */
class InternalKVInterface {
 public:
  /**
   * 获取与键关联的值
   * 
   * @param ns 键的命名空间
   * @param key 要获取的键
   * @param callback 回调函数，返回值或null（如果键不存在）
   */
  virtual void Get(const std::string &ns,
                   const std::string &key,
                   Postable<void(std::optional<std::string>)> callback) = 0;

  /**
   * 批量获取多个键关联的值
   * 
   * @param ns 键的命名空间
   * @param keys 要获取的键列表
   * @param callback 回调函数，返回存在的键的值映射表
   */
  virtual void MultiGet(
      const std::string &ns,
      const std::vector<std::string> &keys,
      Postable<void(absl::flat_hash_map<std::string, std::string>)> callback) = 0;

  /**
   * 将键与指定值关联
   * 
   * @param ns 键的命名空间
   * @param key 键
   * @param value 值
   * @param overwrite 是否覆盖已存在的值。如果为false，已存在的键将被忽略
   * @param callback 回调函数。警告：仅当添加新条目时返回true，覆盖返回false
   */
  virtual void Put(const std::string &ns,
                   const std::string &key,
                   std::string value,
                   bool overwrite,
                   Postable<void(bool)> callback) = 0;

  /**
   * 从存储中删除键
   * 
   * @param ns 键的命名空间
   * @param key 要删除的键
   * @param del_by_prefix 是否将键视为前缀。如果为true，将删除所有以`key`为前缀的键
   * @param callback 回调函数，返回删除的条目数量
   */
  virtual void Del(const std::string &ns,
                   const std::string &key,
                   bool del_by_prefix,
                   Postable<void(int64_t)> callback) = 0;

  /**
   * 检查键是否存在于存储中
   * 
   * @param ns 键的命名空间
   * @param key 要检查的键
   * @param callback 回调函数，返回是否存在
   */
  virtual void Exists(const std::string &ns,
                      const std::string &key,
                      Postable<void(bool)> callback) = 0;

  /**
   * 获取给定前缀的所有键
   * 
   * @param ns 前缀的命名空间
   * @param prefix 要扫描的前缀
   * @param callback 回调函数，返回所有匹配前缀的键
   */
  virtual void Keys(const std::string &ns,
                    const std::string &prefix,
                    Postable<void(std::vector<std::string>)> callback) = 0;

  virtual ~InternalKVInterface() = default;
};

/**
 * GCS内部KV管理器
 * 
 * 处理来自Ray客户端的KV操作RPC请求，并委托给底层的InternalKVInterface实现。
 */
class GcsInternalKVManager : public rpc::InternalKVGcsServiceHandler {
 public:
  /**
   * 构造函数
   * 
   * @param kv_instance 内部KV接口实现
   * @param raylet_config_list Raylet配置列表
   * @param io_context IO上下文
   */
  explicit GcsInternalKVManager(std::unique_ptr<InternalKVInterface> kv_instance,
                                std::string raylet_config_list,
                                instrumented_io_context &io_context)
      : kv_instance_(std::move(kv_instance)),
        raylet_config_list_(std::move(raylet_config_list)),
        io_context_(io_context) {}

  /// 处理KV Get请求
  void HandleInternalKVGet(rpc::InternalKVGetRequest request,
                           rpc::InternalKVGetReply *reply,
                           rpc::SendReplyCallback send_reply_callback) override;

  /// 处理KV批量Get请求
  void HandleInternalKVMultiGet(rpc::InternalKVMultiGetRequest request,
                                rpc::InternalKVMultiGetReply *reply,
                                rpc::SendReplyCallback send_reply_callback) override;

  /// 处理KV Put请求
  void HandleInternalKVPut(rpc::InternalKVPutRequest request,
                           rpc::InternalKVPutReply *reply,
                           rpc::SendReplyCallback send_reply_callback) override;

  /// 处理KV Del（删除）请求
  void HandleInternalKVDel(rpc::InternalKVDelRequest request,
                           rpc::InternalKVDelReply *reply,
                           rpc::SendReplyCallback send_reply_callback) override;

  /// 处理KV Exists（存在性检查）请求
  void HandleInternalKVExists(rpc::InternalKVExistsRequest request,
                              rpc::InternalKVExistsReply *reply,
                              rpc::SendReplyCallback send_reply_callback) override;

  /// 处理KV Keys（前缀查询）请求
  void HandleInternalKVKeys(rpc::InternalKVKeysRequest request,
                            rpc::InternalKVKeysReply *reply,
                            rpc::SendReplyCallback send_reply_callback) override;

  /**
   * 处理获取内部配置的请求
   * 返回Ray内部配置信息
   */
  void HandleGetInternalConfig(rpc::GetInternalConfigRequest request,
                               rpc::GetInternalConfigReply *reply,
                               rpc::SendReplyCallback send_reply_callback) override;

  /**
   * 获取KV接口实例
   * @return KV接口引用
   */
  InternalKVInterface &GetInstance() { return *kv_instance_; }

 private:
  /// KV接口实现实例
  std::unique_ptr<InternalKVInterface> kv_instance_;
  /// Raylet配置列表（用于GetInternalConfig）
  const std::string raylet_config_list_;
  /// IO上下文
  instrumented_io_context &io_context_;
  /// 验证键的合法性
  Status ValidateKey(const std::string &key) const;
};

}  // namespace gcs
}  // namespace ray
