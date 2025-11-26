// Copyright 2024 The Ray Authors.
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
 * 使用统计客户端测试
 * 
 * 功能说明：
 * 本测试文件用于验证UsageStatsClient的功能。
 * UsageStatsClient负责记录Ray集群的使用统计信息，用于遥测和监控。
 * 
 * 测试内容：
 * 1. 测试记录额外使用标签（RecordExtraUsageTag）
 * 2. 验证标签能正确存储到内部KV存储
 * 3. 验证相同键的标签会被正确覆盖
 * 
 * 使用场景：
 * - 记录集群使用特征
 * - 收集产品遥测数据
 * - 用于产品改进和问题诊断
 */

#include "ray/gcs/usage_stats_client.h"

#include <gtest/gtest.h>

#include <memory>
#include <string>

#include "mock/ray/gcs/gcs_kv_manager.h"
#include "ray/common/asio/asio_util.h"
#include "ray/gcs/gcs_kv_manager.h"

using namespace ray;  // NOLINT

// 使用统计客户端测试类
class UsageStatsClientTest : public ::testing::Test {
 protected:
  // 每个测试开始前的设置
  void SetUp() override {
    fake_kv_ = std::make_unique<gcs::FakeInternalKVInterface>();
    io_context_ =
        std::make_unique<InstrumentedIOContextWithThread>("UsageStatsClientTest");
  }
  // 每个测试结束后的清理
  void TearDown() override {
    io_context_.reset();
    fake_kv_.reset();
  }
  std::unique_ptr<gcs::FakeInternalKVInterface> fake_kv_;  // 模拟KV存储
  std::unique_ptr<InstrumentedIOContextWithThread> io_context_;  // IO上下文
};

// 测试记录额外使用标签
// 验证：1. 标签能正确存储 2. 相同键的标签会被覆盖
TEST_F(UsageStatsClientTest, TestRecordExtraUsageTag) {
  gcs::UsageStatsClient usage_stats_client(*fake_kv_, io_context_->GetIoService());
  // 记录第一个测试标签
  usage_stats_client.RecordExtraUsageTag(usage::TagKey::_TEST1, "value1");
  fake_kv_->Get("usage_stats",
                "extra_usage_tag__test1",
                {[](std::optional<std::string> value) {
                   ASSERT_TRUE(value.has_value());
                   ASSERT_EQ(value.value(), "value1");
                 },
                 io_context_->GetIoService()});
  // 确保相同键的值会被正确覆盖
  usage_stats_client.RecordExtraUsageTag(usage::TagKey::_TEST2, "value2");
  fake_kv_->Get("usage_stats",
                "extra_usage_tag__test2",
                {[](std::optional<std::string> value) {
                   ASSERT_TRUE(value.has_value());
                   ASSERT_EQ(value.value(), "value2");
                 },
                 io_context_->GetIoService()});
}
