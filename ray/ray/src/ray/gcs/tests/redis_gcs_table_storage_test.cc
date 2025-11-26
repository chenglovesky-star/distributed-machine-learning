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
 * Redis GCS表存储测试
 * 
 * 功能说明：
 * 本测试文件用于验证基于Redis的GCS表存储实现。
 * GCS（Global Control Store）是Ray的全局控制存储系统。
 * 
 * 测试内容：
 * 1. 测试GCS表的基本API操作（继承自基类测试）
 * 2. 测试带JobID的GCS表API操作（继承自基类测试）
 * 
 * 测试策略：
 * - 使用Redis作为后端存储
 * - 启动真实的Redis服务器进行集成测试
 * - 验证数据的读写、查询等操作
 */

#include <memory>

#include "gtest/gtest.h"
#include "ray/common/test_utils.h"
#include "ray/gcs/gcs_table_storage.h"
#include "ray/gcs/store_client/redis_store_client.h"
#include "ray/gcs/tests/gcs_table_storage_test_base.h"

namespace ray {

// Redis GCS表存储测试类
class RedisGcsTableStorageTest : public gcs::GcsTableStorageTestBase {
 public:
  // 测试用例级别的设置：启动Redis服务器
  static void SetUpTestCase() { TestSetupUtil::StartUpRedisServers(std::vector<int>()); }

  // 测试用例级别的清理：关闭Redis服务器
  static void TearDownTestCase() { TestSetupUtil::ShutDownRedisServers(); }

  // 每个测试开始前的设置：创建Redis存储客户端
  void SetUp() override {
    auto &io_service = *io_service_pool_->Get();
    gcs::RedisClientOptions options{"127.0.0.1", TEST_REDIS_SERVER_PORTS.front()};
    gcs_table_storage_ = std::make_shared<gcs::GcsTableStorage>(
        std::make_unique<gcs::RedisStoreClient>(io_service, options));
  }

  // 每个测试结束后的清理
  void TearDown() override {}
};

// 测试GCS表的基本API（Put、Get、Delete等）
TEST_F(RedisGcsTableStorageTest, TestGcsTableApi) { TestGcsTableApi(); }

// 测试带JobID的GCS表API（按Job过滤数据）
TEST_F(RedisGcsTableStorageTest, TestGcsTableWithJobIdApi) { TestGcsTableWithJobIdApi(); }

}  // namespace ray

int main(int argc, char **argv) {
  ::testing::InitGoogleTest(&argc, argv);
  RAY_CHECK(argc == 3);
  ray::TEST_REDIS_SERVER_EXEC_PATH = argv[1];
  ray::TEST_REDIS_CLIENT_EXEC_PATH = argv[2];
  return RUN_ALL_TESTS();
}
