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
 * 内存GCS表存储测试
 * 
 * 功能说明：
 * 本测试文件用于验证基于内存的GCS表存储实现。
 * 与Redis版本不同，这个实现将所有数据存储在内存中，适合单元测试和开发环境。
 * 
 * 测试内容：
 * 1. 测试GCS表的基本API操作（继承自基类测试）
 * 2. 测试带JobID的GCS表API操作（继承自基类测试）
 * 
 * 优势：
 * - 不需要外部依赖（如Redis）
 * - 测试执行速度快
 * - 适合CI/CD环境
 */

#include <gtest/gtest.h>

#include <memory>

#include "ray/common/test_utils.h"
#include "ray/gcs/gcs_table_storage.h"
#include "ray/gcs/store_client/in_memory_store_client.h"
#include "ray/gcs/tests/gcs_table_storage_test_base.h"

namespace ray {

// 内存GCS表存储测试类
class InMemoryGcsTableStorageTest : public gcs::GcsTableStorageTestBase {
 public:
  // 每个测试开始前的设置：创建内存存储客户端
  void SetUp() override {
    gcs_table_storage_ = std::make_shared<gcs::GcsTableStorage>(
        std::make_unique<gcs::InMemoryStoreClient>());
  }
};

// 测试GCS表的基本API（Put、Get、Delete等）
TEST_F(InMemoryGcsTableStorageTest, TestGcsTableApi) { TestGcsTableApi(); }

// 测试带JobID的GCS表API（按Job过滤数据）
TEST_F(InMemoryGcsTableStorageTest, TestGcsTableWithJobIdApi) {
  TestGcsTableWithJobIdApi();
}

}  // namespace ray
