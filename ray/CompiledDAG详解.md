# Ray Compiled DAG 详解

## 1. CompiledDAG 的编译过程

### 1.1 编译入口

当用户调用 `dag.experimental_compile()` 时，会创建 `CompiledDAG` 实例。

**实现位置**：`ray/python/ray/dag/dag_node.py`

```278:362:ray/python/ray/dag/dag_node.py
    def experimental_compile(
        self,
        _submit_timeout: Optional[float] = None,
        _buffer_size_bytes: Optional[int] = None,
        enable_asyncio: bool = False,
        _max_inflight_executions: Optional[int] = None,
        _max_buffered_results: Optional[int] = None,
        _overlap_gpu_communication: Optional[bool] = None,
        _default_communicator: Optional[Union[Communicator, str]] = "create",
    ) -> "ray.dag.CompiledDAG":
        """Compile an accelerated execution path for this DAG.

        Args:
            _submit_timeout: The maximum time in seconds to wait for execute() calls.
                None means using default timeout, 0 means immediate timeout
                (immediate success or timeout without blocking), -1 means
                infinite timeout (block indefinitely).
            _buffer_size_bytes: The initial buffer size in bytes for messages
                that can be passed between tasks in the DAG. The buffers will
                be automatically resized if larger messages are written to the
                channel.
            enable_asyncio: Whether to enable asyncio for this DAG.
            _max_inflight_executions: The maximum number of in-flight executions that
                can be submitted via `execute` or `execute_async` before consuming
                the output using `ray.get()`. If the caller submits more executions,
                `RayCgraphCapacityExceeded` is raised.
            _max_buffered_results: The maximum number of results that can be
                buffered at the driver. If more than this number of results
                are buffered, `RayCgraphCapacityExceeded` is raised. Note that
                when result corresponding to an execution is retrieved
                (by calling `ray.get()` on a `CompiledDAGRef` or
                `CompiledDAGRef` or await on a `CompiledDAGFuture`), results
                corresponding to earlier executions that have not been retrieved
                yet are buffered.
            _overlap_gpu_communication: (experimental) Whether to overlap GPU
                communication with computation during DAG execution. If True, the
                communication and computation can be overlapped, which can improve
                the performance of the DAG execution. If None, the default value
                will be used.
            _default_communicator: The default communicator to use to transfer
                tensors. Three types of values are valid. (1) Communicator:
                For p2p operations, this is the default communicator
                to use for nodes annotated with `with_tensor_transport()` and when
                shared memory is not the desired option (e.g., when transport="nccl",
                or when transport="auto" for communication between two different GPUs).
                For collective operations, this is the default communicator to use
                when a custom communicator is not specified.
                (2) "create": for each collective operation without a custom communicator
                specified, a communicator is created and initialized on its involved actors,
                or an already created communicator is reused if the set of actors is the same.
                For all p2p operations without a custom communicator specified, it reuses
                an already created collective communicator if the p2p actors are a subset.
                Otherwise, a new communicator is created.
                (3) None: a ValueError will be thrown if a custom communicator is not specified.

        Returns:
            A compiled DAG.
        """
        from ray.dag import DAGContext

        ctx = DAGContext.get_current()
        if _buffer_size_bytes is None:
            _buffer_size_bytes = ctx.buffer_size_bytes

        # Validate whether this DAG node has already been compiled.
        if self.is_cgraph_output_node:
            raise ValueError(
                "It is not allowed to call `experimental_compile` on the same DAG "
                "object multiple times no matter whether `teardown` is called or not. "
                "Please reuse the existing compiled DAG or create a new one."
            )
        # Whether this node is an output node in the DAG. We cannot determine
        # this in the constructor because the output node is determined when
        # `experimental_compile` is called.
        self.is_cgraph_output_node = True
        return build_compiled_dag_from_ray_dag(
            self,
            _submit_timeout,
            _buffer_size_bytes,
            enable_asyncio,
            _max_inflight_executions,
            _max_buffered_results,
            _overlap_gpu_communication,
            _default_communicator,
        )
```

### 1.2 编译过程

编译过程包括以下步骤：

1. **拓扑分析**：分析 DAG 结构，识别所有节点和边
2. **通道分配**：为每条边分配通信通道
3. **Actor 预分配**：提前创建所有 Actors
4. **生成执行计划**：为每个 Actor 生成执行任务列表

**CompiledDAG 类**：

```804:1000:ray/python/ray/dag/compiled_dag_node.py
@DeveloperAPI
class CompiledDAG:
    """Experimental class for accelerated execution.

    This class should not be called directly. Instead, create
    a ray.dag and call experimental_compile().

    See REP https://github.com/ray-project/enhancements/pull/48 for more
    information.
    """

    @ray.remote(num_cpus=0)
    class DAGDriverProxyActor:
        """
        To support the driver as a reader, the output writer needs to be able to invoke
        remote functions on the driver. This is necessary so that the output writer can
        create a reader ref on the driver node, and later potentially create a larger
        reader ref on the driver node if the channel backing store needs to be resized.
        However, remote functions cannot be invoked on the driver.

        A Compiled Graph creates an actor from this class when the DAG is initialized.
        The actor is on the same node as the driver. This class has an empty
        implementation, though it serves as a way for the output writer to invoke remote
        functions on the driver node.
        """

        pass

    def __init__(
        self,
        submit_timeout: Optional[float] = None,
        buffer_size_bytes: Optional[int] = None,
        enable_asyncio: bool = False,
        max_inflight_executions: Optional[int] = None,
        max_buffered_results: Optional[int] = None,
        overlap_gpu_communication: Optional[bool] = None,
        default_communicator: Optional[Union[Communicator, str]] = "create",
    ):
        """
        Args:
            submit_timeout: The maximum time in seconds to wait for execute() calls.
                None means using default timeout (DAGContext.submit_timeout),
                0 means immediate timeout (immediate success or timeout without
                blocking), -1 means infinite timeout (block indefinitely).
            buffer_size_bytes: The initial buffer size in bytes for messages
                that can be passed between tasks in the DAG. The buffers will
                be automatically resized if larger messages are written to the
                channel.
            enable_asyncio: Whether to enable asyncio. If enabled, caller must
                be running in an event loop and must use `execute_async` to
                invoke the DAG. Otherwise, the caller should use `execute` to
                invoke the DAG.
            max_inflight_executions: The maximum number of in-flight executions that
                can be submitted via `execute` or `execute_async` before consuming
                the output using `ray.get()`. If the caller submits more executions,
                `RayCgraphCapacityExceeded` is raised.
            max_buffered_results: The maximum number of results that can be
                buffered at the driver. If more results are buffered,
                `RayCgraphCapacityExceeded` is raised. Note that
                when result corresponding to an execution is retrieved
                (by calling `ray.get()` on a `CompiledDAGRef` or
                `CompiledDAGRef` or await on a `CompiledDAGFuture), results
                corresponding to earlier executions that have not been retrieved
                yet are buffered.
            overlap_gpu_communication: (experimental) Whether to overlap GPU
                communication with computation during DAG execution. If True, the
                communication and computation can be overlapped, which can improve
                the performance of the DAG execution. If None, the default value
                will be used.
            _default_communicator: The default communicator to use to transfer
                tensors. Three types of values are valid. (1) Communicator:
                For p2p operations, this is the default communicator
                to use for nodes annotated with `with_tensor_transport()` and when
                shared memory is not the desired option (e.g., when transport="accelerator",
                or when transport="auto" for communication between two different GPUs).
                For collective operations, this is the default communicator to use
                when a custom communicator is not specified.
                (2) "create": for each collective operation without a custom communicator
                specified, a communicator is created and initialized on its involved actors,
                or an already created communicator is reused if the set of actors is the same.
                For all p2p operations without a custom communicator specified, it reuses
                an already created collective communicator if the p2p actors are a subset.
                Otherwise, a new communicator is created.
                (3) None: a ValueError will be thrown if a custom communicator is not specified.

        Returns:
            Channel: A wrapper around ray.ObjectRef.
        """
        from ray.dag import DAGContext

        ctx = DAGContext.get_current()

        self._enable_asyncio: bool = enable_asyncio
        self._fut_queue = asyncio.Queue()
        self._max_inflight_executions = max_inflight_executions
        if self._max_inflight_executions is None:
            self._max_inflight_executions = ctx.max_inflight_executions
        self._max_buffered_results = max_buffered_results
        if self._max_buffered_results is None:
            self._max_buffered_results = ctx.max_buffered_results
        self._dag_id = uuid.uuid4().hex
        self._submit_timeout: Optional[float] = submit_timeout
        if self._submit_timeout is None:
            self._submit_timeout = ctx.submit_timeout
        self._get_timeout: Optional[float] = ctx.get_timeout
        self._buffer_size_bytes: Optional[int] = buffer_size_bytes
        if self._buffer_size_bytes is None:
            self._buffer_size_bytes = ctx.buffer_size_bytes
        self._overlap_gpu_communication: Optional[bool] = overlap_gpu_communication
        if self._overlap_gpu_communication is None:
            self._overlap_gpu_communication = ctx.overlap_gpu_communication
        self._create_default_communicator = False
        if isinstance(default_communicator, str):
            if default_communicator == "create":
                self._create_default_communicator = True
                default_communicator = None
            else:
                raise ValueError(
                    "The only allowed string for default_communicator is 'create', "
                    f"got {default_communicator}"
                )
        elif default_communicator is not None and not isinstance(
            default_communicator, Communicator
        ):
            raise ValueError(
                "The default_communicator must be None, a string, or a Communicator, "
                f"got {type(default_communicator)}"
            )
        self._default_communicator: Optional[Communicator] = default_communicator

        # Dict from passed-in communicator to set of type hints that refer to it.
        self._communicator_to_type_hints: Dict[
            Communicator,
            Set["ray.experimental.channel.torch_tensor_type.TorchTensorType"],
        ] = defaultdict(set)
        # Dict from set of actors to created communicator ID.
        # These communicators are created by Compiled Graph, rather than passed in.
        # Communicators are only created when self._create_default_communicator is True.
        self._actors_to_created_communicator_id: Dict[
            Tuple["ray.actor.ActorHandle"], str
        ] = {}
```

## 2. 通道（Channel）的分配和通信

### 2.1 Channel 类型

Compiled DAG 使用 Channel 在节点间传输数据，支持多种传输方式：

1. **IntraProcessChannel**：同进程内直接内存引用
2. **SharedMemoryChannel**：共享内存（Plasma）
3. **NCCL Channel**：GPU 间零拷贝传输
4. **CompositeChannel**：组合多种通道

### 2.2 通道分配策略

**分配原则**：
- 同进程：使用 `IntraProcessChannel`（最快）
- 同节点：使用 `SharedMemoryChannel`（共享内存）
- 跨节点 GPU：使用 NCCL（零拷贝）
- 跨节点 CPU：使用 gRPC

**默认类型提示**：

```959:965:ray/python/ray/dag/compiled_dag_node.py
        self._default_type_hint: ChannelOutputType = SharedMemoryType(
            buffer_size_bytes=self._buffer_size_bytes,
            # We conservatively set num_shm_buffers to _max_inflight_executions.
            # It means that the DAG can be underutilized, but it guarantees there's
            # no false positive timeouts.
            num_shm_buffers=self._max_inflight_executions,
        )
```

### 2.3 通道初始化

在编译阶段，系统会：
1. 分析每个节点的输出类型
2. 根据发送者和接收者的位置选择最优通道
3. 预分配通道缓冲区
4. 建立读写接口

## 3. 零拷贝数据传输

### 3.1 共享内存传输

**SharedMemoryChannel** 使用 Ray 的 Plasma 对象存储实现零拷贝：

- 写入时：数据直接写入共享内存，不经过序列化
- 读取时：直接从共享内存读取，不经过反序列化
- 优势：消除序列化/反序列化开销

### 3.2 NCCL 传输（GPU）

对于 GPU 张量，Compiled DAG 支持通过 NCCL 进行零拷贝传输：

**使用方式**：
```python
@ray.remote(num_gpus=1)
class Model:
    def forward(self, data):
        return self.model(data)

with InputNode() as inp:
    model = Model.bind()
    output = model.forward.bind(inp).with_tensor_transport(transport="nccl")
```

**关键点**：
- 使用 `with_tensor_transport()` 指定传输方式
- NCCL 支持 GPU 间直接传输，绕过 CPU
- 需要预先初始化 NCCL communicator

### 3.3 零拷贝的优势

**性能对比**：
- 传统方式：序列化 → 网络传输 → 反序列化（~10-50ms）
- 零拷贝：直接内存访问（~0.1-1ms）

**适用场景**：
- ✅ 大数据传输（Tensor、NumPy array）
- ✅ 高频执行（Serving 场景）
- ✅ GPU 密集型工作负载

## 4. 执行调度（READ/COMPUTE/WRITE）

### 4.1 操作类型

Compiled DAG 将每个节点的执行分解为三个操作：

1. **READ**：从输入通道读取数据
2. **COMPUTE**：执行计算逻辑
3. **WRITE**：将结果写入输出通道

### 4.2 调度策略

**流水线并行**：
- 不同节点的 READ、COMPUTE、WRITE 可以重叠
- 例如：节点 A 的 COMPUTE 和节点 B 的 READ 可以同时进行

**执行顺序**：
- 基于依赖关系确定拓扑顺序
- 可并行的节点可以同时执行
- GPU 通信和计算可以重叠（`overlap_gpu_communication=True`）

### 4.3 调度实现

调度信息存储在 `dag_node_operation.py` 中：

- `_DAGNodeOperation`：表示单个操作（READ/COMPUTE/WRITE）
- `_DAGNodeOperationGraphNode`：表示操作图节点
- `_extract_execution_schedule`：提取执行调度
- `_generate_overlapped_execution_schedule`：生成重叠执行调度

## 5. NCCL 和共享内存的使用

### 5.1 NCCL 初始化

**Communicator 创建**：

```python
# 在编译阶段，系统会：
# 1. 识别需要 GPU 传输的节点
# 2. 创建 NCCL communicator
# 3. 初始化通信组
```

**关键代码位置**：
- `ray/python/ray/experimental/channel/torch_tensor_accelerator_channel.py`
- `_init_communicator()`：初始化 communicator
- `_destroy_communicator()`：清理 communicator

### 5.2 共享内存管理

**Plasma 对象存储**：
- Compiled DAG 使用 Ray 的 Plasma 作为共享内存后端
- 支持自动缓冲区大小调整
- 支持多个并发执行

**缓冲区管理**：
- `num_shm_buffers`：共享内存缓冲区数量
- 默认等于 `max_inflight_executions`
- 确保不会因为缓冲区不足而阻塞

### 5.3 传输选择逻辑

**自动选择**（`transport="auto"`）：
1. 检查发送者和接收者的设备类型
2. 检查是否在同一节点
3. 根据类型提示选择最优传输方式

**优先级**：
1. 同进程 → `IntraProcessChannel`
2. 同节点 GPU → NCCL
3. 同节点 CPU → `SharedMemoryChannel`
4. 跨节点 → gRPC

## 6. 性能优化技巧

### 6.1 缓冲区大小

```python
compiled_dag = dag.experimental_compile(
    buffer_size_bytes=1024 * 1024 * 100  # 100MB
)
```

**建议**：
- 根据数据大小设置合适的缓冲区
- 过小会导致频繁调整，过大浪费内存

### 6.2 并发执行

```python
compiled_dag = dag.experimental_compile(
    max_inflight_executions=32  # 最多 32 个并发执行
)
```

**建议**：
- 根据资源情况设置并发数
- 过多会导致资源竞争，过少无法充分利用资源

### 6.3 GPU 通信重叠

```python
compiled_dag = dag.experimental_compile(
    overlap_gpu_communication=True  # 重叠 GPU 通信和计算
)
```

**优势**：
- 在计算的同时进行数据传输
- 提高 GPU 利用率

## 7. 总结

Compiled DAG 的核心优势：

1. **零拷贝传输**：消除序列化/反序列化开销
2. **流水线执行**：READ/COMPUTE/WRITE 可以重叠
3. **预分配资源**：Actor 和通道提前创建
4. **最优通信**：根据 locality 选择最快的传输方式

**适用场景**：
- ✅ 高吞吐量推理（Serving）
- ✅ GPU 密集型工作负载
- ✅ 需要极低延迟的应用
- ❌ 复杂的动态图（不适合）

**性能提升**：
- 普通 DAG：1000 次推理耗时 ~100s
- Compiled DAG：1000 次推理耗时 ~10s（10x 提速）

