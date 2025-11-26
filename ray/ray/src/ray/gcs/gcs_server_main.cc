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
 * GCS服务器主入口文件
 * 
 * 这是Ray GCS (Global Control Store) 服务器的主程序入口点。
 * GCS是Ray集群的核心控制组件，负责：
 * - 管理集群元数据（节点、Actor、任务、作业等）
 * - 协调分布式操作
 * - 提供RPC服务供其他Ray组件调用
 * - 通过Redis或其他存储持久化关键数据
 */

#include <cstdlib>
#include <iostream>
#include <limits>
#include <string>
#include <vector>

#include "gflags/gflags.h"
#include "ray/common/ray_config.h"
#include "ray/gcs/gcs_server.h"
#include "ray/gcs/store_client/redis_store_client.h"
#include "ray/observability/metrics.h"
#include "ray/stats/stats.h"
#include "ray/util/event.h"
#include "ray/util/raii.h"
#include "ray/util/stream_redirection.h"
#include "ray/util/stream_redirection_options.h"
#include "src/ray/protobuf/gcs_service.pb.h"

// 命令行参数定义
DEFINE_string(redis_address, "", "The ip address of redis.");  // Redis服务器IP地址
DEFINE_bool(redis_enable_ssl, false, "Use tls/ssl in redis connection.");  // 是否启用Redis SSL连接
DEFINE_int32(redis_port, -1, "The port of redis.");  // Redis端口号
DEFINE_string(log_dir, "", "The path of the dir where log files are created.");  // 日志目录路径
DEFINE_string(stdout_filepath, "", "The filepath to dump gcs server stdout.");  // 标准输出文件路径
DEFINE_string(stderr_filepath, "", "The filepath to dump gcs server stderr.");  // 标准错误输出文件路径
DEFINE_int32(gcs_server_port, 0, "The port of gcs server.");  // GCS服务器端口
DEFINE_int32(metrics_agent_port, -1, "The port of metrics agent.");  // 指标代理端口
DEFINE_string(config_list, "", "The config list of gcs.");  // GCS配置列表（Base64编码）
DEFINE_string(redis_username, "", "The username of Redis.");  // Redis用户名
DEFINE_string(redis_password, "", "The password of Redis.");  // Redis密码
DEFINE_bool(retry_redis, false, "Whether to retry to connect to Redis.");  // 是否重试Redis连接
DEFINE_string(node_ip_address, "", "The IP address of the node.");  // 当前节点IP地址
DEFINE_string(session_name, "", "session_name: The current Ray session name.");  // Ray会话名称
DEFINE_string(ray_commit, "", "The commit hash of Ray.");  // Ray版本的Git提交哈希

/**
 * GCS服务器主函数
 * 
 * 执行流程：
 * 1. 解析命令行参数
 * 2. 配置标准输出/错误输出重定向（支持日志轮转）
 * 3. 初始化日志系统
 * 4. 初始化配置和IO服务
 * 5. 初始化指标收集系统
 * 6. 初始化事件记录系统
 * 7. 创建并启动GCS服务器
 * 8. 注册信号处理器（用于优雅关闭）
 * 9. 运行IO事件循环
 */
int main(int argc, char *argv[]) {
  // 步骤1: 解析命令行参数
  gflags::ParseCommandLineFlags(&argc, &argv, true);

  // 步骤2: 配置标准输出重定向（如果指定了输出文件路径）
  // 这允许GCS服务器的标准输出被重定向到文件，并支持日志轮转
  if (!FLAGS_stdout_filepath.empty()) {
    ray::StreamRedirectionOption stdout_redirection_options;
    stdout_redirection_options.file_path = FLAGS_stdout_filepath;
    stdout_redirection_options.rotation_max_size =
        ray::RayLog::GetRayLogRotationMaxBytesOrDefault();
    stdout_redirection_options.rotation_max_file_count =
        ray::RayLog::GetRayLogRotationBackupCountOrDefault();
    ray::RedirectStdoutOncePerProcess(stdout_redirection_options);
  }

  // 配置标准错误输出重定向
  if (!FLAGS_stderr_filepath.empty()) {
    ray::StreamRedirectionOption stderr_redirection_options;
    stderr_redirection_options.file_path = FLAGS_stderr_filepath;
    stderr_redirection_options.rotation_max_size =
        ray::RayLog::GetRayLogRotationMaxBytesOrDefault();
    stderr_redirection_options.rotation_max_file_count =
        ray::RayLog::GetRayLogRotationBackupCountOrDefault();
    ray::RedirectStderrOncePerProcess(stderr_redirection_options);
  }

  // 步骤3: 初始化Ray日志系统
  // 向后兼容性说明：
  // 默认情况下，GCS服务器将所有日志和标准输出刷新到一个名为`gcs_server.out`的文件中，
  // 不启用日志轮转。为了尽可能保持向后兼容性，我们使用相同的文件名作为输出，
  // 并默认禁用日志轮转。
  InitShutdownRAII ray_log_shutdown_raii(ray::RayLog::StartRayLog,
                                         ray::RayLog::ShutDownRayLog,
                                         argv[0],
                                         ray::RayLogLevel::INFO,
                                         /*log_filepath=*/"",
                                         /*err_log_filepath=*/"",
                                         /*log_rotation_max_size=*/0,
                                         /*log_rotation_file_num=*/1);
  // 安装故障信号处理器（用于捕获崩溃并生成堆栈跟踪）
  ray::RayLog::InstallFailureSignalHandler(argv[0]);
  // 安装终止处理器
  ray::RayLog::InstallTerminateHandler();

  // 记录Ray集群元数据信息
  RAY_LOG(INFO)
          .WithField("ray_version", kRayVersion)
          .WithField("ray_commit", FLAGS_ray_commit)
      << "Ray cluster metadata";

  // 步骤4: 提取并验证配置参数
  const std::string redis_address = FLAGS_redis_address;
  const int redis_port = static_cast<int>(FLAGS_redis_port);
  const std::string log_dir = FLAGS_log_dir;
  const int gcs_server_port = static_cast<int>(FLAGS_gcs_server_port);
  const int metrics_agent_port = static_cast<int>(FLAGS_metrics_agent_port);
  // 解码Base64编码的配置列表
  std::string config_list;
  RAY_CHECK(absl::Base64Unescape(FLAGS_config_list, &config_list))
      << "config_list is not a valid base64-encoded string.";
  const std::string redis_password = FLAGS_redis_password;
  const std::string redis_username = FLAGS_redis_username;
  const bool retry_redis = FLAGS_retry_redis;
  const std::string node_ip_address = FLAGS_node_ip_address;
  const std::string session_name = FLAGS_session_name;
  gflags::ShutDownCommandLineFlags();

  // 初始化Ray配置单例
  RayConfig::instance().initialize(config_list);
  // 初始化ASIO和RPC测试工具
  ray::asio::testing::Init();
  ray::rpc::testing::Init();

  // 步骤5: 创建主IO服务上下文
  // 设置线程名称，方便调试
  SetThreadName("gcs_server");
  // 创建插桩IO上下文（用于性能监控和指标收集）
  instrumented_io_context main_service(
      /*enable_metrics=*/RayConfig::instance().emit_main_service_metrics(),
      /*running_on_single_thread=*/true,
      "gcs_server_main_io_context");
  // 确保IO服务持续运行。没有这个work guard，main_service会在没有工作时退出
  boost::asio::executor_work_guard<boost::asio::io_context::executor_type> work(
      main_service.get_executor());

  // 如果需要，启用gRPC指标收集
  ray::stats::enable_grpc_metrics_collection_if_needed("gcs");

  // 步骤6: 初始化指标收集系统
  // 设置全局标签，用于标识指标来源
  const ray::stats::TagsType global_tags = {{ray::stats::ComponentKey, "gcs_server"},
                                            {ray::stats::WorkerIdKey, ""},
                                            {ray::stats::VersionKey, kRayVersion},
                                            {ray::stats::NodeAddressKey, node_ip_address},
                                            {ray::stats::SessionNameKey, session_name}};
  ray::stats::Init(global_tags, metrics_agent_port, ray::WorkerID::Nil());

  // 步骤7: 初始化事件记录框架
  if (RayConfig::instance().event_log_reporter_enabled() && !log_dir.empty()) {
    // GCS服务器进程会发出以下类型的事件：
    // - GCS标准事件
    // - 节点导出事件
    // - Actor导出事件
    // - Driver作业导出事件
    // 这些不同的事件源类型被传递给RayEventInit。事件的类型由其事件数据的schema确定。
    const std::vector<ray::SourceTypeVariant> source_types = {
        ray::rpc::Event_SourceType::Event_SourceType_GCS,
        ray::rpc::ExportEvent_SourceType::ExportEvent_SourceType_EXPORT_NODE,
        ray::rpc::ExportEvent_SourceType_EXPORT_ACTOR,
        ray::rpc::ExportEvent_SourceType::ExportEvent_SourceType_EXPORT_DRIVER_JOB};
    ray::RayEventInit(source_types,
                      absl::flat_hash_map<std::string, std::string>(),
                      log_dir,
                      RayConfig::instance().event_level(),
                      RayConfig::instance().emit_event_to_log_file());
  }

  // 步骤8: 构建GCS服务器配置
  ray::gcs::GcsServerConfig gcs_server_config;
  gcs_server_config.grpc_server_name = "GcsServer";  // gRPC服务器名称
  gcs_server_config.grpc_server_port = gcs_server_port;  // gRPC服务器端口
  gcs_server_config.grpc_server_thread_num =
      RayConfig::instance().gcs_server_rpc_server_thread_num();  // RPC服务器线程数
  gcs_server_config.metrics_agent_port = metrics_agent_port;  // 指标代理端口
  gcs_server_config.redis_address = redis_address;  // Redis地址
  gcs_server_config.redis_port = redis_port;  // Redis端口
  gcs_server_config.enable_redis_ssl = FLAGS_redis_enable_ssl;  // 是否启用Redis SSL
  gcs_server_config.redis_password = redis_password;  // Redis密码
  gcs_server_config.redis_username = redis_username;  // Redis用户名
  gcs_server_config.retry_redis = retry_redis;  // 是否重试Redis连接
  gcs_server_config.node_ip_address = node_ip_address;  // 节点IP地址
  gcs_server_config.metrics_agent_port = metrics_agent_port;  // 指标代理端口
  gcs_server_config.log_dir = log_dir;  // 日志目录
  gcs_server_config.raylet_config_list = config_list;  // Raylet配置列表
  gcs_server_config.session_name = session_name;  // 会话名称
  // 获取事件记录器丢弃事件的计数器
  ray::stats::Count event_recorder_dropped_events_counter =
      ray::GetRayEventRecorderDroppedEventsMetric();

  // 步骤9: 创建GCS服务器实例
  ray::gcs::GcsServer gcs_server(
      gcs_server_config, main_service, event_recorder_dropped_events_counter);

  // 步骤10: 注册信号处理器，用于优雅关闭
  // 在收到SIGTERM信号时销毁GCS服务器。main_service的指针保证有效，
  // 因为这个函数会运行事件循环而不是立即返回。
  auto handler = [&main_service, &gcs_server](const boost::system::error_code &error,
                                              int signal_number) {
    RAY_LOG(INFO) << "GCS server received SIGTERM, shutting down...";
    main_service.stop();  // 停止IO服务
    ray::rpc::DrainServerCallExecutor();  // 排空RPC服务器调用执行器
    gcs_server.Stop();  // 停止GCS服务器
    ray::stats::Shutdown();  // 关闭指标系统
  };
  // 创建信号集合
  boost::asio::signal_set signals(main_service);
#ifdef _WIN32
  signals.add(SIGBREAK);  // Windows上使用SIGBREAK
#else
  signals.add(SIGTERM);  // Unix系统上使用SIGTERM
#endif
  // 异步等待信号
  signals.async_wait(handler);

  // 步骤11: 启动GCS服务器
  gcs_server.Start();

  // 步骤12: 运行主IO事件循环（阻塞直到服务停止）
  main_service.run();
}
