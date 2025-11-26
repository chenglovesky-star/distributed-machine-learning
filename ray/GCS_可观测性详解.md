# GCS 可观测性详解

本文档深入解析 Ray GCS 的可观测性机制，包括关键指标定义、日志记录、监控系统集成以及调试诊断工具。

---

## 目录

1. [可观测性概述](#1-可观测性概述)
2. [关键指标](#2-关键指标)
3. [日志记录](#3-日志记录)
4. [监控系统集成](#4-监控系统集成)
5. [调试和诊断工具](#5-调试和诊断工具)
6. [实战示例](#6-实战示例)

---

## 1. 可观测性概述

### 1.1 设计目标

Ray GCS 的可观测性系统旨在实现以下目标：

| 目标 | 描述 |
|------|------|
| **实时监控** | 提供实时的性能指标和资源使用情况 |
| **故障定位** | 通过日志和指标快速定位问题 |
| **性能分析** | 分析系统瓶颈，优化性能 |
| **容量规划** | 提供集群资源使用趋势，辅助容量规划 |
| **告警通知** | 集成 Prometheus Alertmanager，及时发现异常 |
| **分布式追踪** | 支持跨组件的请求追踪（通过 OpenTelemetry） |

### 1.2 可观测性三支柱

```
┌─────────────────────────────────────────────────────────────────┐
│                        可观测性三支柱                             │
│                                                                  │
│  ┌───────────────┐  ┌───────────────┐  ┌──────────────────┐   │
│  │  Metrics      │  │  Logs         │  │  Traces          │   │
│  │  (指标)       │  │  (日志)       │  │  (追踪)          │   │
│  │               │  │               │  │                  │   │
│  │  - Gauge      │  │  - RAY_LOG()  │  │  - OpenTelemetry │   │
│  │  - Histogram  │  │  - 结构化日志  │  │  - Span/Context  │   │
│  │  - Counter    │  │  - 日志轮转    │  │  - 分布式追踪    │   │
│  │  - Sum        │  │  - 日志级别    │  │                  │   │
│  └───────┬───────┘  └───────┬───────┘  └────────┬─────────┘   │
│          │                  │                    │             │
│          v                  v                    v             │
│  ┌─────────────────────────────────────────────────────────┐  │
│  │            统一观测平台                                   │  │
│  │  - Prometheus (指标聚合)                                 │  │
│  │  - Grafana (可视化)                                      │  │
│  │  - ELK/Loki (日志聚合)                                   │  │
│  │  - Jaeger (分布式追踪)                                   │  │
│  └─────────────────────────────────────────────────────────┘  │
└─────────────────────────────────────────────────────────────────┘
```

### 1.3 核心组件

| 组件 | 职责 |
|------|------|
| **stats::Metric** | 指标定义和记录（Gauge、Histogram、Counter、Sum） |
| **OpenTelemetryMetricRecorder** | OpenTelemetry 指标导出器 |
| **RAY_LOG** | 统一的日志记录接口 |
| **RayEventRecorder** | 事件记录器（用于审计和追踪） |
| **DebugString** | 各组件的调试状态输出 |

---

## 2. 关键指标

### 2.1 指标类型

#### 2.1.1 Gauge（仪表盘）

**定义**：可上可下的当前值（快照）

```cpp
// 来源：ray/src/ray/stats/metric.h

class Gauge : public Metric {
 public:
  Gauge(const std::string &name,
        const std::string &description,
        const std::string &unit,
        const std::vector<std::string> &tag_keys = {});
  
  // 记录当前值
  void Record(double value, TagsType tags = {}) override;
};
```

**示例指标**：
- `ray_gcs_actors_count`：当前 Actor 数量
- `ray_gcs_nodes_count`：当前节点数量
- `ray_available_cpus`：当前可用 CPU 数

#### 2.1.2 Histogram（直方图）

**定义**：统计值的分布（用于延迟、大小等）

```cpp
class Histogram : public Metric {
 public:
  Histogram(const std::string &name,
            const std::string &description,
            const std::string &unit,
            const std::vector<double> &boundaries,  // 分桶边界
            const std::vector<std::string> &tag_keys = {});
  
  // 记录样本值
  void Record(double value, TagsType tags = {}) override;
};
```

**示例指标**：
- `health_check_rpc_latency_ms`：健康检查 RPC 延迟
- `gcs_actor_scheduling_latency_ms`：Actor 调度延迟
- `redis_latency_ms`：Redis 操作延迟

#### 2.1.3 Counter（计数器）

**定义**：只增不减的累积计数

```cpp
class Count : public Metric {
 public:
  Count(const std::string &name,
        const std::string &description,
        const std::string &unit,
        const std::vector<std::string> &tag_keys = {});
  
  // 增加计数
  void Record(double value, TagsType tags = {}) override;
};
```

**示例指标**：
- `ray_gcs_node_failures_total`：节点故障总数
- `ray_gcs_actor_restarts_total`：Actor 重启总数
- `ray_rpc_errors_total`：RPC 错误总数

#### 2.1.4 Sum（求和）

**定义**：累积求和（可用于速率计算）

```cpp
class Sum : public Metric {
 public:
  Sum(const std::string &name,
      const std::string &description,
      const std::string &unit,
      const std::vector<std::string> &tag_keys = {});
  
  // 添加值到总和
  void Record(double value, TagsType tags = {}) override;
};
```

**示例指标**：
- `ray_tasks_total`：任务总数
- `ray_objects_created_total`：创建的对象总数

### 2.2 GCS 核心指标

#### 2.2.1 Actor 相关指标

```cpp
// 来源：ray/src/ray/gcs/gcs_actor_manager.cc

// Actor 调度延迟（Histogram）
DEFINE_stats(gcs_actor_scheduling_latency_ms,
             "Actor scheduling latency in ms",
             "ms",
             ({100, 200, 500, 1000, 2000, 5000, 10000, 30000, 60000}));

// Actor 数量（Gauge）
DEFINE_stats(ray_gcs_actors_count,
             "Number of actors in GCS",
             "",
             ());

// Actor 重启次数（Counter）
DEFINE_stats(ray_gcs_actor_restarts_total,
             "Total number of actor restarts",
             "",
             ({"reason"}));  // 按原因分类

// 记录示例
void GcsActorManager::RecordMetrics() {
  // 记录 Actor 数量
  stats::STATS_ray_gcs_actors_count.Record(registered_actors_.size());
  
  // 记录不同状态的 Actor 数量
  int pending_count = 0, alive_count = 0, dead_count = 0;
  for (const auto &[actor_id, actor] : registered_actors_) {
    switch (actor->GetState()) {
      case rpc::ActorTableData::PENDING_CREATION:
        pending_count++;
        break;
      case rpc::ActorTableData::ALIVE:
        alive_count++;
        break;
      case rpc::ActorTableData::DEAD:
        dead_count++;
        break;
    }
  }
  
  stats::STATS_ray_gcs_actors_pending.Record(pending_count);
  stats::STATS_ray_gcs_actors_alive.Record(alive_count);
  stats::STATS_ray_gcs_actors_dead.Record(dead_count);
}

// 记录 Actor 调度延迟
void GcsActorScheduler::Schedule(std::shared_ptr<GcsActor> actor) {
  auto start_time = absl::Now();
  
  // ... 调度逻辑 ...
  
  auto end_time = absl::Now();
  double latency_ms = absl::ToDoubleMilliseconds(end_time - start_time);
  
  stats::STATS_gcs_actor_scheduling_latency_ms.Record(latency_ms);
}
```

#### 2.2.2 节点相关指标

```cpp
// 节点数量（Gauge）
DEFINE_stats(ray_gcs_nodes_count,
             "Number of nodes in the cluster",
             "",
             ({"state"}));  // 按状态分类（ALIVE, DEAD）

// 节点故障次数（Counter）
DEFINE_stats(ray_gcs_node_failures_total,
             "Total number of node failures",
             "",
             ({"reason"}));  // 按原因分类

// 健康检查 RPC 延迟（Histogram）
DEFINE_stats(health_check_rpc_latency_ms,
             "Health check RPC latency in milliseconds",
             "ms",
             ({10, 20, 50, 100, 200, 500, 1000, 2000, 5000}),
             {"Status"});

// 记录示例
void GcsNodeManager::RecordMetrics() {
  // 记录活跃节点数
  stats::STATS_ray_gcs_nodes_count.Record(
      alive_nodes_.size(),
      {{"state", "ALIVE"}});
  
  // 记录死亡节点数
  stats::STATS_ray_gcs_nodes_count.Record(
      dead_nodes_.size(),
      {{"state", "DEAD"}});
}

// 记录健康检查延迟
void GcsHealthCheckManager::RecordHealthCheckLatency(
    const NodeID &node_id, int64_t latency_ms, bool success) {
  
  stats::STATS_health_check_rpc_latency_ms.Record(
      static_cast<double>(latency_ms),
      {{"Status", success ? "OK" : "Failed"}});
}
```

#### 2.2.3 PlacementGroup 相关指标

```cpp
// PlacementGroup 数量（Gauge）
DEFINE_stats(ray_gcs_placement_groups_count,
             "Number of placement groups",
             "",
             ({"state"}));

// PlacementGroup 调度延迟（Histogram）
DEFINE_stats(gcs_placement_group_scheduling_latency_ms,
             "PlacementGroup scheduling latency in ms",
             "ms",
             ({100, 500, 1000, 5000, 10000, 30000, 60000}));

// 记录示例
void GcsPlacementGroupManager::RecordMetrics() const {
  int pending_count = 0, created_count = 0, removed_count = 0;
  
  for (const auto &[pg_id, pg] : registered_placement_groups_) {
    switch (pg->GetState()) {
      case rpc::PlacementGroupTableData::PENDING:
        pending_count++;
        break;
      case rpc::PlacementGroupTableData::CREATED:
        created_count++;
        break;
      case rpc::PlacementGroupTableData::REMOVED:
        removed_count++;
        break;
    }
  }
  
  stats::STATS_ray_gcs_placement_groups_count.Record(
      pending_count, {{"state", "PENDING"}});
  stats::STATS_ray_gcs_placement_groups_count.Record(
      created_count, {{"state", "CREATED"}});
  stats::STATS_ray_gcs_placement_groups_count.Record(
      removed_count, {{"state", "REMOVED"}});
}
```

#### 2.2.4 资源相关指标

```cpp
// 集群总资源（Gauge）
DEFINE_stats(ray_resources_total,
             "Total resources in the cluster",
             "",
             ({"resource_name", "node_id"}));

// 集群可用资源（Gauge）
DEFINE_stats(ray_resources_available,
             "Available resources in the cluster",
             "",
             ({"resource_name", "node_id"}));

// 资源利用率（Gauge）
DEFINE_stats(ray_resource_utilization,
             "Resource utilization percentage",
             "percentage",
             ({"resource_name"}));

// 记录示例
void GcsResourceManager::RecordMetrics() {
  for (const auto &[node_id, node] : cluster_resource_manager_.GetResourceView()) {
    const auto &total = node.GetLocalView().total;
    const auto &available = node.GetLocalView().available;
    
    for (const auto &[resource_id, amount] : total.Resources()) {
      std::string resource_name = ResourceID_ToString(resource_id);
      std::string node_id_str = node_id.Hex();
      
      // 记录总资源
      stats::STATS_ray_resources_total.Record(
          amount.Double(),
          {{"resource_name", resource_name}, {"node_id", node_id_str}});
      
      // 记录可用资源
      FixedPoint available_amount = available.Get(resource_id);
      stats::STATS_ray_resources_available.Record(
          available_amount.Double(),
          {{"resource_name", resource_name}, {"node_id", node_id_str}});
      
      // 计算利用率
      if (amount.Double() > 0) {
        double utilization = 
            (1.0 - available_amount.Double() / amount.Double()) * 100.0;
        stats::STATS_ray_resource_utilization.Record(
            utilization,
            {{"resource_name", resource_name}});
      }
    }
  }
}
```

### 2.3 指标收集周期

```cpp
// 来源：ray/src/ray/gcs/gcs_server.cc

void GcsServer::DoStart(const GcsInitData &gcs_init_data) {
  // ...
  
  // 启动周期性任务：指标收集
  periodical_runner_->RunFnPeriodically(
      [this] { RecordMetrics(); },
      /*ms*/ RayConfig::instance().metrics_report_interval_ms() / 2,
      "GCSServer.deadline_timer.metrics_report");
}

void GcsServer::RecordMetrics() const {
  // 收集各组件的指标
  gcs_actor_manager_->RecordMetrics();
  gcs_placement_group_manager_->RecordMetrics();
  gcs_node_manager_->RecordMetrics();
  gcs_resource_manager_->RecordMetrics();
  
  // 收集 GCS 自身的指标
  stats::STATS_gcs_server_uptime_seconds.Record(
      absl::ToDoubleSeconds(absl::Now() - start_time_));
}
```

---

## 3. 日志记录

### 3.1 日志级别

```cpp
// 来源：ray/src/ray/util/logging.h

enum class RayLogLevel {
  DEBUG = -1,    // 调试信息
  INFO = 0,      // 一般信息
  WARNING = 1,   // 警告信息
  ERROR = 2,     // 错误信息
  FATAL = 3      // 致命错误（会导致程序退出）
};
```

### 3.2 日志记录接口

```cpp
// 基本日志记录
RAY_LOG(INFO) << "GCS Server started successfully";
RAY_LOG(WARNING) << "Resource usage high: " << usage << "%";
RAY_LOG(ERROR) << "Failed to connect to Redis: " << error;

// 带字段的结构化日志
RAY_LOG(INFO).WithField(node_id) 
    << "Node registered: " << node_id;

RAY_LOG(WARNING).WithField(actor_id).WithField(node_id)
    << "Actor " << actor_id << " failed on node " << node_id;

// 条件日志（仅在条件满足时记录）
RAY_LOG_IF(INFO, condition) << "Condition met";

// 周期性日志（避免日志洪水）
RAY_LOG_EVERY_N(INFO, 100) << "Periodic status update";

// 断言日志（条件不满足时记录并可能中止）
RAY_CHECK(ptr != nullptr) << "Pointer must not be null";
RAY_CHECK_OK(status) << "Operation failed: " << status;
```

### 3.3 GCS 关键日志

#### 3.3.1 Actor 生命周期日志

```cpp
// 来源：ray/src/ray/gcs/gcs_actor_manager.cc

// Actor 注册
RAY_LOG(INFO).WithField(actor_id.JobId()).WithField(actor_id)
    << "Registered actor: " << actor_id;

// Actor 调度
RAY_LOG(DEBUG).WithField(actor_id)
    << "Scheduling actor " << actor_id 
    << " with resources: " << actor->GetResourceRequest().DebugString();

// Actor 创建成功
RAY_LOG(INFO).WithField(actor_id).WithField(node_id).WithField(worker_id)
    << "Actor " << actor_id << " created on worker " << worker_id
    << " at node " << node_id;

// Actor 失败
RAY_LOG(WARNING).WithField(actor_id).WithField(node_id)
    << "Actor " << actor_id << " failed on node " << node_id
    << ", need_reschedule = " << need_reschedule
    << ", remaining_restarts = " << remaining_restarts;

// Actor 重启
RAY_LOG(INFO).WithField(actor_id)
    << "Restarting actor " << actor_id
    << ", num_restarts = " << num_restarts;
```

#### 3.3.2 节点生命周期日志

```cpp
// 来源：ray/src/ray/gcs/gcs_node_manager.cc

// 节点注册
RAY_LOG(INFO).WithField(node_id)
    << "Registered node: " << node_id
    << ", address: " << node_info.node_manager_address()
    << ", resources: " << FormatResources(node_info.resources_total());

// 节点死亡
RAY_LOG(WARNING).WithField(node_id)
    << "Node " << node_id << " failed"
    << ", reason: " << death_info.reason()
    << ", message: " << death_info.reason_message();

// 节点排空
RAY_LOG(INFO).WithField(node_id)
    << "Node " << node_id << " is draining"
    << ", deadline: " << drain_request.deadline_timestamp_ms();
```

#### 3.3.3 健康检查日志

```cpp
// 来源：ray/src/ray/gcs/gcs_health_check_manager.cc

// 健康检查失败
RAY_LOG(WARNING).WithField(node_id)
    << "Health check to node " << node_id << " failed "
    << health_check_remaining_ << " time(s) in a row, "
    << "the node will be marked as dead if it fails "
    << health_check_remaining_ << " more time(s).";

// 节点标记为死亡
RAY_LOG(ERROR).WithField(node_id)
    << "Node " << node_id << " is marked as dead "
    << "because the health check has failed "
    << failure_threshold_ << " times.";
```

### 3.4 日志配置

```bash
# 设置日志级别
export RAY_BACKEND_LOG_LEVEL=debug

# 设置日志输出目录
export RAY_LOG_DIR=/tmp/ray/session_latest/logs

# 设置日志轮转大小（MB）
export RAY_ROTATION_MAX_BYTES=104857600  # 100MB

# 设置日志保留数量
export RAY_ROTATION_BACKUP_COUNT=5
```

### 3.5 日志文件结构

```
/tmp/ray/session_latest/logs/
├── gcs_server.out           # GCS Server 标准输出
├── gcs_server.err           # GCS Server 错误输出
├── raylet.out               # Raylet 标准输出
├── raylet.err               # Raylet 错误输出
├── worker-*.out             # Worker 输出
└── dashboard.log            # Dashboard 日志
```

---

## 4. 监控系统集成

### 4.1 Prometheus 集成

#### 4.1.1 启用 Prometheus 导出

```bash
# 启动 Ray 时启用指标导出
ray start --head \
    --metrics-export-port=8080 \
    --num-cpus=4
```

#### 4.1.2 Prometheus 配置

```yaml
# prometheus.yml
global:
  scrape_interval: 15s
  evaluation_interval: 15s

scrape_configs:
  # GCS Server 指标
  - job_name: 'ray_gcs'
    static_configs:
      - targets: ['localhost:8080']
        labels:
          component: 'gcs_server'
  
  # Raylet 指标
  - job_name: 'ray_raylet'
    static_configs:
      - targets: ['localhost:8081', 'localhost:8082']
        labels:
          component: 'raylet'
  
  # Dashboard 指标
  - job_name: 'ray_dashboard'
    static_configs:
      - targets: ['localhost:8265']
        labels:
          component: 'dashboard'
```

#### 4.1.3 关键查询语句

```promql
# Actor 数量
ray_gcs_actors_count

# Actor 调度延迟 P99
histogram_quantile(0.99, 
  rate(gcs_actor_scheduling_latency_ms_bucket[5m]))

# 节点故障率（每分钟）
rate(ray_gcs_node_failures_total[1m])

# CPU 利用率
100 - (ray_resources_available{resource_name="CPU"} / 
       ray_resources_total{resource_name="CPU"} * 100)

# PlacementGroup 调度成功率
rate(ray_gcs_placement_group_scheduling_success_total[5m]) /
rate(ray_gcs_placement_group_scheduling_attempts_total[5m])

# 健康检查延迟趋势
rate(health_check_rpc_latency_ms_sum[5m]) /
rate(health_check_rpc_latency_ms_count[5m])
```

### 4.2 Grafana 仪表板

#### 4.2.1 GCS Overview Dashboard

```json
{
  "dashboard": {
    "title": "Ray GCS Overview",
    "panels": [
      {
        "title": "Actor Count",
        "targets": [{
          "expr": "ray_gcs_actors_count"
        }],
        "type": "graph"
      },
      {
        "title": "Node Count",
        "targets": [{
          "expr": "ray_gcs_nodes_count{state=\"ALIVE\"}"
        }],
        "type": "stat"
      },
      {
        "title": "Actor Scheduling Latency (P50, P95, P99)",
        "targets": [
          {
            "expr": "histogram_quantile(0.50, rate(gcs_actor_scheduling_latency_ms_bucket[5m]))",
            "legendFormat": "P50"
          },
          {
            "expr": "histogram_quantile(0.95, rate(gcs_actor_scheduling_latency_ms_bucket[5m]))",
            "legendFormat": "P95"
          },
          {
            "expr": "histogram_quantile(0.99, rate(gcs_actor_scheduling_latency_ms_bucket[5m]))",
            "legendFormat": "P99"
          }
        ],
        "type": "graph"
      },
      {
        "title": "Resource Utilization",
        "targets": [{
          "expr": "ray_resource_utilization"
        }],
        "type": "gauge"
      }
    ]
  }
}
```

### 4.3 告警规则

#### 4.3.1 Prometheus 告警配置

```yaml
# alerts.yml
groups:
  - name: ray_gcs_alerts
    interval: 30s
    rules:
      # 节点故障告警
      - alert: HighNodeFailureRate
        expr: rate(ray_gcs_node_failures_total[5m]) > 0.1
        for: 5m
        labels:
          severity: critical
        annotations:
          summary: "High node failure rate detected"
          description: "Node failure rate is {{ $value }} failures/min"
      
      # Actor 调度延迟告警
      - alert: HighActorSchedulingLatency
        expr: histogram_quantile(0.95, rate(gcs_actor_scheduling_latency_ms_bucket[5m])) > 5000
        for: 10m
        labels:
          severity: warning
        annotations:
          summary: "High actor scheduling latency"
          description: "P95 actor scheduling latency is {{ $value }}ms"
      
      # 资源利用率告警
      - alert: HighCPUUtilization
        expr: ray_resource_utilization{resource_name="CPU"} > 90
        for: 15m
        labels:
          severity: warning
        annotations:
          summary: "High CPU utilization"
          description: "CPU utilization is {{ $value }}%"
      
      # GCS Server 不可用告警
      - alert: GCSServerDown
        expr: up{job="ray_gcs"} == 0
        for: 1m
        labels:
          severity: critical
        annotations:
          summary: "GCS Server is down"
          description: "GCS Server has been down for more than 1 minute"
```

---

## 5. 调试和诊断工具

### 5.1 DebugString

#### 5.1.1 各组件的 DebugString

```cpp
// 来源：ray/src/ray/gcs/gcs_server.cc

std::string GcsServer::GetDebugState() const {
  std::ostringstream stream;
  
  stream << "GCS Server Debug State:" << std::endl;
  stream << "  Uptime: " << absl::ToDoubleSeconds(absl::Now() - start_time_) 
         << " seconds" << std::endl;
  stream << std::endl;
  
  // Actor Manager 状态
  stream << gcs_actor_manager_->DebugString() << std::endl;
  
  // Node Manager 状态
  stream << gcs_node_manager_->DebugString() << std::endl;
  
  // PlacementGroup Manager 状态
  stream << gcs_placement_group_manager_->DebugString() << std::endl;
  
  // Resource Manager 状态
  stream << gcs_resource_manager_->DebugString() << std::endl;
  
  return stream.str();
}

// Actor Manager DebugString
std::string GcsActorManager::DebugString() const {
  std::ostringstream stream;
  stream << "GcsActorManager:" << std::endl;
  stream << "  Total actors: " << registered_actors_.size() << std::endl;
  stream << "  Pending actors: " << gcs_actor_scheduler_->GetPendingActorsCount() 
         << std::endl;
  stream << "  RegisterActor requests: " 
         << counts_[CountType::REGISTER_ACTOR_REQUEST] << std::endl;
  stream << "  CreateActor requests: " 
         << counts_[CountType::CREATE_ACTOR_REQUEST] << std::endl;
  return stream.str();
}
```

#### 5.1.2 定期输出 DebugString

```cpp
// 来源：ray/src/ray/gcs/gcs_server.cc

void GcsServer::DoStart(const GcsInitData &gcs_init_data) {
  // ...
  
  // 启动周期性任务：调试状态打印
  periodical_runner_->RunFnPeriodically(
      [this] {
        RAY_LOG(INFO) << GetDebugState();
        PrintAsioStats();
      },
      /*ms*/ RayConfig::instance().event_stats_print_interval_ms(),
      "GCSServer.deadline_timer.debug_state_event_stats_print");
}
```

### 5.2 调试信息转储

#### 5.2.1 转储到文件

```cpp
// 来源：ray/src/ray/gcs/gcs_server.cc

void GcsServer::DumpDebugStateToFile() const {
  std::string debug_dump_path = 
      RayConfig::instance().gcs_debug_dump_path();
  
  if (debug_dump_path.empty()) {
    return;  // 未配置转储路径
  }
  
  std::string debug_state = GetDebugState();
  
  std::ofstream file(debug_dump_path);
  if (file.is_open()) {
    file << "=== GCS Debug State Dump ===" << std::endl;
    file << "Timestamp: " << absl::Now() << std::endl;
    file << std::endl;
    file << debug_state;
    file.close();
    
    RAY_LOG(DEBUG) << "Debug state dumped to: " << debug_dump_path;
  } else {
    RAY_LOG(ERROR) << "Failed to open debug dump file: " << debug_dump_path;
  }
}
```

#### 5.2.2 配置转储

```bash
# 设置调试信息转储路径
export RAY_gcs_debug_dump_path=/tmp/ray/gcs_debug.txt

# 设置转储周期（毫秒）
export RAY_debug_dump_period_milliseconds=60000  # 每分钟
```

### 5.3 Ray State API

#### 5.3.1 查询集群状态

```python
import ray
from ray.util.state import list_actors, list_nodes, list_placement_groups

ray.init(address="auto")

# 查询所有 Actor
actors = list_actors(filters=[("state", "=", "ALIVE")])
for actor in actors:
    print(f"Actor {actor['actor_id']}")
    print(f"  State: {actor['state']}")
    print(f"  Node: {actor['node_id']}")
    print(f"  Resources: {actor['required_resources']}")

# 查询所有节点
nodes = list_nodes()
for node in nodes:
    print(f"Node {node['node_id']}")
    print(f"  State: {node['state']}")
    print(f"  Resources: {node['resources_total']}")

# 查询所有 PlacementGroup
pgs = list_placement_groups()
for pg in pgs:
    print(f"PlacementGroup {pg['placement_group_id']}")
    print(f"  State: {pg['state']}")
    print(f"  Strategy: {pg['strategy']}")
```

### 5.4 Ray Timeline

Ray Timeline 是一个强大的性能分析工具，可以可视化 Task/Actor 的执行时间线。

```python
import ray

# 启用 Timeline
ray.init(address="auto", _tracing_startup_hook="ray.util.tracing:setup_tracing")

@ray.remote
def task():
    import time
    time.sleep(1)
    return "Done"

# 运行 Task
ray.get([task.remote() for _ in range(10)])

# Timeline 文件保存在：/tmp/ray/session_latest/logs/timeline-*.json
# 可以在 Chrome 的 chrome://tracing 中打开
```

---

## 6. 实战示例

### 6.1 自定义指标

```python
from ray.util.metrics import Gauge, Counter, Histogram

# 创建自定义 Gauge
custom_gauge = Gauge(
    "my_custom_gauge",
    description="My custom gauge metric",
    tag_keys=("task_type",)
)

# 记录值
custom_gauge.set(42.0, tags={"task_type": "training"})

# 创建自定义 Counter
custom_counter = Counter(
    "my_custom_counter",
    description="My custom counter metric"
)

# 增加计数
custom_counter.inc(1.0)

# 创建自定义 Histogram
custom_histogram = Histogram(
    "my_custom_histogram",
    description="My custom histogram metric",
    boundaries=[0.1, 0.5, 1.0, 5.0, 10.0]
)

# 记录样本
import time
start = time.time()
# ... 执行操作 ...
end = time.time()
custom_histogram.observe(end - start)
```

### 6.2 监控 Actor 性能

```python
import ray
import time
from ray.util.metrics import Counter, Histogram

# 定义指标
actor_task_counter = Counter(
    "actor_task_completed",
    description="Number of completed actor tasks",
    tag_keys=("actor_name",)
)

actor_task_duration = Histogram(
    "actor_task_duration_seconds",
    description="Actor task duration",
    boundaries=[0.01, 0.1, 0.5, 1.0, 5.0, 10.0],
    tag_keys=("actor_name",)
)

@ray.remote
class MonitoredActor:
    def __init__(self, name):
        self.name = name
    
    def task(self, duration):
        start = time.time()
        
        # 执行任务
        time.sleep(duration)
        
        end = time.time()
        
        # 记录指标
        actor_task_counter.inc(1.0, tags={"actor_name": self.name})
        actor_task_duration.observe(end - start, tags={"actor_name": self.name})
        
        return "Done"

# 创建 Actor
actor = MonitoredActor.remote("my_actor")

# 执行任务
for i in range(100):
    ray.get(actor.task.remote(0.1))

# 在 Prometheus 中查询：
# - actor_task_completed{actor_name="my_actor"}
# - histogram_quantile(0.99, rate(actor_task_duration_seconds_bucket[5m]))
```

### 6.3 监控集群资源

```python
import ray
import time

ray.init(address="auto")

def monitor_cluster_resources():
    while True:
        # 获取集群资源
        total = ray.cluster_resources()
        available = ray.available_resources()
        
        # 计算利用率
        for resource in total:
            total_amount = total[resource]
            available_amount = available.get(resource, 0)
            used_amount = total_amount - available_amount
            utilization = (used_amount / total_amount) * 100 if total_amount > 0 else 0
            
            print(f"{resource}: {utilization:.1f}% "
                  f"({used_amount:.1f}/{total_amount:.1f})")
        
        print("-" * 50)
        time.sleep(10)

# 启动监控
monitor_cluster_resources()
```

### 6.4 分析日志

```bash
# 查找所有 ERROR 级别日志
grep "ERROR" /tmp/ray/session_latest/logs/gcs_server.out

# 查找 Actor 失败日志
grep "Actor.*failed" /tmp/ray/session_latest/logs/gcs_server.out

# 统计节点故障次数
grep "Node.*is marked as dead" /tmp/ray/session_latest/logs/gcs_server.out | wc -l

# 查找健康检查失败
grep "Health check.*failed" /tmp/ray/session_latest/logs/gcs_server.out

# 实时监控日志
tail -f /tmp/ray/session_latest/logs/gcs_server.out | grep --color=always "ERROR\|WARNING"
```

### 6.5 使用 Ray Dashboard

```python
# Ray Dashboard 自动启动在 http://localhost:8265

# 访问 Dashboard API
import requests

# 获取集群状态
response = requests.get("http://localhost:8265/api/cluster_status")
cluster_status = response.json()
print(f"Nodes: {cluster_status['data']['summary']['numNodes']}")

# 获取节点列表
response = requests.get("http://localhost:8265/nodes?view=summary")
nodes = response.json()
for node in nodes['data']['summary']:
    print(f"Node {node['nodeId']}: {node['state']}")

# 获取 Actor 列表
response = requests.get("http://localhost:8265/logical/actors")
actors = response.json()
print(f"Total actors: {len(actors['data']['actors'])}")
```

---

## 总结

### 可观测性关键特性

| 特性 | 实现 |
|------|------|
| **指标类型** | Gauge、Histogram、Counter、Sum |
| **指标收集** | 周期性收集（默认 5 秒） |
| **日志级别** | DEBUG、INFO、WARNING、ERROR、FATAL |
| **结构化日志** | WithField() 添加上下文信息 |
| **监控集成** | Prometheus + Grafana |
| **告警** | Prometheus Alertmanager |
| **调试工具** | DebugString、State API、Timeline |
| **分布式追踪** | OpenTelemetry（可选） |

### 最佳实践

1. **合理设置日志级别**：
   - 生产环境：INFO
   - 开发环境：DEBUG
   - 问题排查：DEBUG

2. **配置指标导出**：
   - 启用 Prometheus 导出
   - 设置合适的 scrape_interval

3. **设置告警规则**：
   - 节点故障告警
   - 高延迟告警
   - 资源利用率告警

4. **定期查看 Dashboard**：
   - 监控关键指标趋势
   - 及时发现异常

5. **保留足够的日志**：
   - 配置日志轮转
   - 保留至少 7 天的日志

---

**相关文档**：
- [GCS_配置管理详解.md](./GCS_配置管理详解.md)
- [GCS_调度策略详解.md](./GCS_调度策略详解.md)
- [GCS_故障检测详解.md](./GCS_故障检测详解.md)

