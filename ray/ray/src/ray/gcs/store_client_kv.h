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
 * StoreClient KV存储包装器
 * 
 * 将StoreClient包装为InternalKVInterface实现。
 * StoreClient是GCS与底层存储（Redis/RocksDB）交互的抽象层。
 * 
 * 功能：
 * - 将InternalKVInterface的操作转换为StoreClient调用
 * - 处理命名空间和键的组合
 * - 提供异步操作的回调机制
 */

#pragma once

#include <memory>
#include <optional>
#include <string>
#include <vector>

#include "ray/common/asio/postable.h"
#include "ray/gcs/gcs_kv_manager.h"
#include "ray/gcs/store_client/store_client.h"

namespace ray {
namespace gcs {

/**
 * StoreClient KV实现类
 * 
 * InternalKVInterface的实现，包装了StoreClient。
 * 公共API的语义请参考InternalKVInterface。
 */
class StoreClientInternalKV : public InternalKVInterface {
 public:
  /**
   * 构造函数
   * 
   * @param store_client 底层存储客户端（Redis/RocksDB）
   */
  explicit StoreClientInternalKV(std::unique_ptr<StoreClient> store_client);

  /// 获取键的值，详见InternalKVInterface::Get
  void Get(const std::string &ns,
           const std::string &key,
           Postable<void(std::optional<std::string>)> callback) override;

  /// 批量获取多个键的值，详见InternalKVInterface::MultiGet
  void MultiGet(
      const std::string &ns,
      const std::vector<std::string> &keys,
      Postable<void(absl::flat_hash_map<std::string, std::string>)> callback) override;

  /// 存储键值对，详见InternalKVInterface::Put
  void Put(const std::string &ns,
           const std::string &key,
           std::string value,
           bool overwrite,
           Postable<void(bool)> callback) override;

  /// 删除键，详见InternalKVInterface::Del
  void Del(const std::string &ns,
           const std::string &key,
           bool del_by_prefix,
           Postable<void(int64_t)> callback) override;

  /// 检查键是否存在，详见InternalKVInterface::Exists
  void Exists(const std::string &ns,
              const std::string &key,
              Postable<void(bool)> callback) override;

  /// 获取前缀匹配的所有键，详见InternalKVInterface::Keys
  void Keys(const std::string &ns,
            const std::string &prefix,
            Postable<void(std::vector<std::string>)> callback) override;

 private:
  /// 底层存储客户端（委托对象）
  std::unique_ptr<StoreClient> delegate_;
  /// 表名（用于区分不同类型的数据）
  const std::string table_name_;
};
}  // namespace gcs
}  // namespace ray
