# Ray DAG 核心详解

## 1. DAGNode 基类和子类

### 1.1 DAGNode 基类

`DAGNode` 是 Ray DAG 中所有节点的基类，位于 `ray/python/ray/dag/dag_node.py`。

#### 核心属性

```python
@DeveloperAPI
class DAGNode(DAGNodeBase):
    """DAG 节点基类
    
    核心属性:
    - _bound_args: 节点的参数（可以是其他 DAGNode）
    - _bound_kwargs: 节点的关键字参数
    - _bound_options: 执行选项（如 num_cpus、num_gpus）
    - _upstream_nodes: 上游节点列表（依赖的节点）
    - _downstream_nodes: 下游节点列表（依赖此节点的节点）
    - _stable_uuid: 节点的唯一标识符（在复制和序列化时保持不变）
    """
```

**关键实现**：

```32:93:ray/python/ray/dag/dag_node.py
@DeveloperAPI
class DAGNode(DAGNodeBase):
    """Abstract class for a node in a Ray task graph.

    A node has a type (e.g., FunctionNode), data (e.g., function options and
    body), arguments (Python values, DAGNodes, and DAGNodes nested within Python
    argument values) and options (Ray API .options() used for function, class
    or class method)
    """

    def __init__(
        self,
        args: Tuple[Any],
        kwargs: Dict[str, Any],
        options: Dict[str, Any],
        other_args_to_resolve: Dict[str, Any],
    ):
        """
        args:
            args (Tuple[Any]): Bound node arguments.
                ex: func_or_class.bind(1)
            kwargs (Dict[str, Any]): Bound node keyword arguments.
                ex: func_or_class.bind(a=1)
            options (Dict[str, Any]): Bound node options arguments.
                ex: func_or_class.options(num_cpus=2)
            other_args_to_resolve (Dict[str, Any]): Bound kwargs to resolve
                that's specific to subclass implementation without exposing
                as args in base class, example: ClassMethodNode
        """
        self._bound_args: Tuple[Any] = args or []
        self._bound_kwargs: Dict[str, Any] = kwargs or {}
        self._bound_options: Dict[str, Any] = options or {}
        self._bound_other_args_to_resolve: Optional[Dict[str, Any]] = (
            other_args_to_resolve or {}
        )

        # The list of nodes that use this DAG node as an argument.
        self._downstream_nodes: List["DAGNode"] = []

        # UUID that is not changed over copies of this node.
        self._stable_uuid = uuid.uuid4().hex

        # Indicates whether this DAG node contains nested DAG nodes.
        # Nested DAG nodes are allowed in traditional DAGs but not
        # in Ray Compiled Graphs, except for MultiOutputNode.
        self._args_contain_nested_dag_node = False

        # The list of nodes that this DAG node uses as an argument.
        self._upstream_nodes: List["DAGNode"] = self._collect_upstream_nodes()

        # Cached values from last call to execute()
        self.cache_from_last_execute = {}

        self._type_hint: ChannelOutputType = ChannelOutputType()
```

#### 核心方法

**1. execute() - 执行 DAG**

```364:383:ray/python/ray/dag/dag_node.py
    def execute(
        self, *args, _ray_cache_refs: bool = False, **kwargs
    ) -> Union[ray.ObjectRef, "ray.actor.ActorHandle"]:
        """Execute this DAG using the Ray default executor _execute_impl().

        Args:
            _ray_cache_refs: If true, stores the default executor's return values
                on each node in this DAG in a cache. These should be a mix of:
                - ray.ObjectRefs pointing to the outputs of method and function nodes
                - Serve handles for class nodes
                - resolved values representing user input at runtime
        """

        def executor(node):
            return node._execute_impl(*args, **kwargs)

        result = self.apply_recursive(executor)
        if _ray_cache_refs:
            self.cache_from_last_execute = executor.cache
        return result
```

**2. apply_recursive() - 递归执行**

```479:523:ray/python/ray/dag/dag_node.py
    def apply_recursive(self, fn: "Callable[[DAGNode], T]") -> T:
        """Apply callable on each node in this DAG in a bottom-up tree walk.

        Args:
            fn: Callable that will be applied once to each node in the
                DAG. It will be applied recursively bottom-up, so nodes can
                assume the fn has been applied to their args already.

        Returns:
            Return type of the fn after application to the tree.
        """

        if not type(fn).__name__ == "_CachingFn":

            class _CachingFn:
                def __init__(self, fn):
                    self.cache = {}
                    self.fn = fn
                    self.fn.cache = self.cache
                    self.input_node_uuid = None

                def __call__(self, node: "DAGNode"):
                    from ray.dag.input_node import InputNode

                    if node._stable_uuid not in self.cache:
                        self.cache[node._stable_uuid] = self.fn(node)
                    if isinstance(node, InputNode):
                        if not self.input_node_uuid:
                            self.input_node_uuid = node._stable_uuid
                        elif self.input_node_uuid != node._stable_uuid:
                            raise AssertionError(
                                "Each DAG should only have one unique InputNode."
                            )
                    return self.cache[node._stable_uuid]

            fn = _CachingFn(fn)
        else:
            if self._stable_uuid in fn.cache:
                return fn.cache[self._stable_uuid]

        return fn(
            self._apply_and_replace_all_child_nodes(
                lambda node: node.apply_recursive(fn)
            )
        )
```

### 1.2 FunctionNode - 函数节点

`FunctionNode` 表示 Ray 任务的 DAG 节点，当 `@ray.remote` 装饰的函数调用 `.bind()` 时创建。

**实现位置**：`ray/python/ray/dag/function_node.py`

```9:56:ray/python/ray/dag/function_node.py
@DeveloperAPI
class FunctionNode(DAGNode):
    """Represents a bound task node in a Ray task DAG."""

    def __init__(
        self,
        func_body,
        func_args,
        func_kwargs,
        func_options,
        other_args_to_resolve=None,
    ):
        self._body = func_body
        super().__init__(
            func_args,
            func_kwargs,
            func_options,
            other_args_to_resolve=other_args_to_resolve,
        )

    def _copy_impl(
        self,
        new_args: List[Any],
        new_kwargs: Dict[str, Any],
        new_options: Dict[str, Any],
        new_other_args_to_resolve: Dict[str, Any],
    ):
        return FunctionNode(
            self._body,
            new_args,
            new_kwargs,
            new_options,
            other_args_to_resolve=new_other_args_to_resolve,
        )

    def _execute_impl(self, *args, **kwargs):
        """Executor of FunctionNode by ray.remote().

        Args and kwargs are to match base class signature, but not in the
        implementation. All args and kwargs should be resolved and replaced
        with value in bound_args and bound_kwargs via bottom-up recursion when
        current node is executed.
        """
        return (
            ray.remote(self._body)
            .options(**self._bound_options)
            .remote(*self._bound_args, **self._bound_kwargs)
        )
```

**关键点**：
- `_body` 存储函数体
- `_execute_impl()` 调用 `ray.remote().remote()` 真正提交任务
- 参数在递归执行时会被解析（DAGNode → ObjectRef → 实际值）

### 1.3 ClassNode - 类节点

`ClassNode` 表示 Ray Actor 的 DAG 节点，当 `@ray.remote` 装饰的类调用 `.bind()` 时创建。

**实现位置**：`ray/python/ray/dag/class_node.py`

**关键特性**：
- 执行时创建 Actor 实例
- 支持链式方法调用：`actor.method1.bind().method2.bind()`
- 通过 `__getattr__` 实现方法访问

```17:73:ray/python/ray/dag/class_node.py
@DeveloperAPI
class ClassNode(DAGNode):
    """Represents an actor creation in a Ray task DAG."""
```

## 2. bind() 方法的实现

### 2.1 RemoteFunction.bind()

当用户调用 `@ray.remote` 装饰的函数的 `.bind()` 方法时：

```527:536:ray/python/ray/remote_function.py
    @DeveloperAPI
    def bind(self, *args, **kwargs):
        """
        For Ray DAG building that creates static graph from decorated
        class or functions.
        """

        from ray.dag.function_node import FunctionNode

        return FunctionNode(self._function, args, kwargs, self._default_options)
```

**流程**：
1. 接收参数 `*args, **kwargs`
2. 创建 `FunctionNode` 实例
3. 返回 `FunctionNode`（不执行任务）

### 2.2 ActorClass.bind()

Actor 类的 `.bind()` 方法类似，但创建的是 `ClassNode`。

## 3. execute() 的递归解析和执行

### 3.1 执行流程

```
用户调用：result_node.execute()

1. DAGNode.execute()
   └── 创建 executor 函数
       └── executor(node) = node._execute_impl(*args, **kwargs)

2. apply_recursive(executor)
   └── 自底向上遍历 DAG
       ├── 对于每个节点：
       │   ├── 先递归处理所有子节点（依赖）
       │   ├── 子节点返回 ObjectRef 或实际值
       │   ├── 用解析后的值替换 DAGNode
       │   └── 调用当前节点的 _execute_impl()
       └── 返回最终结果

3. FunctionNode._execute_impl()
   └── ray.remote(self._body).remote(*resolved_args, **resolved_kwargs)
       └── 返回 ObjectRef
```

### 3.2 参数解析机制

**关键代码**：

```94:139:ray/python/ray/dag/dag_node.py
    def _collect_upstream_nodes(self) -> List["DAGNode"]:
        """
        Retrieve upstream nodes and update their downstream dependencies.

        Currently, the DAG assumes that all DAGNodes in `args`, `kwargs`, and
        `other_args_to_resolve` are upstream nodes. However, Ray Compiled Graphs
        builds the upstream/downstream relationship based only on args. Be cautious
        when persisting DAGNodes in `other_args_to_resolve` and kwargs in the future.

        TODO (kevin85421): Currently, the upstream nodes and downstream nodes have
        circular references. Therefore, it relies on the garbage collector to clean
        them up instead of reference counting. We should consider using weak references
        to avoid circular references.
        """
        upstream_nodes: List["DAGNode"] = []

        # Ray Compiled Graphs do not allow nested DAG nodes in arguments.
        # Specifically, a DAGNode should not be placed inside any type of
        # container. However, we only know if this is a compiled graph
        # when calling `experimental_compile`. Therefore, we need to check
        # in advance if the arguments contain nested DAG nodes and raise
        # an error after compilation.
        assert hasattr(self._bound_args, "__iter__")
        for arg in self._bound_args:
            if isinstance(arg, DAGNode):
                upstream_nodes.append(arg)
            else:
                scanner = _PyObjScanner()
                dag_nodes = scanner.find_nodes(arg)
                upstream_nodes.extend(dag_nodes)
                scanner.clear()
                self._args_contain_nested_dag_node = len(dag_nodes) > 0

        scanner = _PyObjScanner()
        other_upstream_nodes: List["DAGNode"] = scanner.find_nodes(
            [
                self._bound_kwargs,
                self._bound_other_args_to_resolve,
            ]
        )
        upstream_nodes.extend(other_upstream_nodes)
        scanner.clear()
        # Update dependencies.
        for upstream_node in upstream_nodes:
            upstream_node._downstream_nodes.append(self)
        return upstream_nodes
```

**解析过程**：
1. **识别依赖**：扫描 `_bound_args` 和 `_bound_kwargs` 中的 DAGNode
2. **建立依赖关系**：更新 `_upstream_nodes` 和 `_downstream_nodes`
3. **递归执行**：`apply_recursive()` 自底向上执行，先执行依赖节点
4. **替换参数**：将 DAGNode 替换为 ObjectRef 或实际值

## 4. InputNode 的参数注入机制

### 4.1 InputNode 类

`InputNode` 用于标记 DAG 的入口点，允许运行时传入参数。

**实现位置**：`ray/python/ray/dag/input_node.py`

```11:98:ray/python/ray/dag/input_node.py
@DeveloperAPI
class InputNode(DAGNode):
    r"""Ray dag node used in DAG building API to mark entrypoints of a DAG.

    Should only be function or class method. A DAG can have multiple
    entrypoints, but only one instance of InputNode exists per DAG, shared
    among all DAGNodes.

    Example:

    .. code-block::

                m1.forward
                /       \
        dag_input     ensemble -> dag_output
                \       /
                m2.forward

    In this pipeline, each user input is broadcasted to both m1.forward and
    m2.forward as first stop of the DAG, and authored like

    .. code-block:: python

        import ray

        @ray.remote
        class Model:
            def __init__(self, val):
                self.val = val
            def forward(self, input):
                return self.val * input

        @ray.remote
        def combine(a, b):
            return a + b

        with InputNode() as dag_input:
            m1 = Model.bind(1)
            m2 = Model.bind(2)
            m1_output = m1.forward.bind(dag_input[0])
            m2_output = m2.forward.bind(dag_input.x)
            ray_dag = combine.bind(m1_output, m2_output)

        # Pass mix of args and kwargs as input.
        ray_dag.execute(1, x=2) # 1 sent to m1, 2 sent to m2

        # Alternatively user can also pass single data object, list or dict
        # and access them via list index, object attribute or dict key str.
        ray_dag.execute(UserDataObject(m1=1, m2=2))
        # dag_input.m1, dag_input.m2
        ray_dag.execute([1, 2])
        # dag_input[0], dag_input[1]
        ray_dag.execute({"m1": 1, "m2": 2})
        # dag_input["m1"], dag_input["m2"]
    """

    def __init__(
        self,
        *args,
        input_type: Optional[Union[type, Dict[Union[int, str], type]]] = None,
        _other_args_to_resolve=None,
        **kwargs,
    ):
        """InputNode should only take attributes of validating and converting
        input data rather than the input data itself. User input should be
        provided via `ray_dag.execute(user_input)`.

        Args:
            input_type: Describes the data type of inputs user will be giving.
                - if given through singular InputNode: type of InputNode
                - if given through InputAttributeNodes: map of key -> type
                Used when deciding what Gradio block to represent the input nodes with.
            _other_args_to_resolve: Internal only to keep InputNode's execution
                context throughput pickling, replacement and serialization.
                User should not use or pass this field.
        """
        if len(args) != 0 or len(kwargs) != 0:
            raise ValueError("InputNode should not take any args or kwargs.")

        self.input_attribute_nodes = {}

        self.input_type = input_type
        if input_type is not None and isinstance(input_type, type):
            if _other_args_to_resolve is None:
                _other_args_to_resolve = {}
            _other_args_to_resolve["result_type_string"] = type_to_string(input_type)

        super().__init__([], {}, {}, other_args_to_resolve=_other_args_to_resolve)
```

### 4.2 参数注入流程

**执行时的参数注入**：

```109:121:ray/python/ray/dag/input_node.py
    def _execute_impl(self, *args, **kwargs):
        """Executor of InputNode."""
        # Catch and assert singleton context at dag execution time.
        assert self._in_context_manager(), (
            "InputNode is a singleton instance that should be only used in "
            "context manager for dag building and execution. See the docstring "
            "of class InputNode for examples."
        )
        # If user only passed in one value, for simplicity we just return it.
        if len(args) == 1 and len(kwargs) == 0:
            return args[0]

        return DAGInputData(*args, **kwargs)
```

**InputAttributeNode 的解析**：

```254:281:ray/python/ray/dag/input_node.py
    def _execute_impl(self, *args, **kwargs):
        """Executor of InputAttributeNode.

        Args and kwargs are to match base class signature, but not in the
        implementation. All args and kwargs should be resolved and replaced
        with value in bound_args and bound_kwargs via bottom-up recursion when
        current node is executed.
        """

        if isinstance(self._dag_input_node, DAGInputData):
            return self._dag_input_node[self._key]
        else:
            # dag.execute() is called with only one arg, thus when an
            # InputAttributeNode is executed, its dependent InputNode is
            # resolved with original user input python object.
            user_input_python_object = self._dag_input_node
            if isinstance(self._key, str):
                if self._accessor_method == "__getitem__":
                    return user_input_python_object[self._key]
                elif self._accessor_method == "__getattr__":
                    return getattr(user_input_python_object, self._key)
            elif isinstance(self._key, int):
                return user_input_python_object[self._key]
            else:
                raise ValueError(
                    "Please only use int index or str as first-level key to "
                    "access fields of dag input."
                )
```

**关键机制**：
1. **上下文管理器**：`with InputNode() as dag_input:` 确保单例
2. **属性访问**：`dag_input[0]`、`dag_input.x` 创建 `InputAttributeNode`
3. **运行时注入**：`execute()` 传入的参数被注入到 `InputNode`
4. **属性解析**：`InputAttributeNode._execute_impl()` 从用户输入中提取值

## 5. MultiOutputNode 的实现

`MultiOutputNode` 用于表示一个节点返回多个输出的情况。

**使用场景**：
```python
@ray.remote
def process(data):
    return data * 2, data * 3  # 返回两个值

with InputNode() as inp:
    result = process.bind(inp)
    multi = MultiOutputNode([result[0], result[1]])  # 访问多个输出
```

**关键点**：
- 允许访问函数返回的多个值
- 在 Compiled DAG 中，`MultiOutputNode` 是唯一允许嵌套 DAGNode 的情况
- 通过索引访问：`result[0]`、`result[1]`

## 6. 总结

Ray DAG 核心机制：

1. **构建阶段**：`.bind()` 创建 DAGNode，只记录依赖关系，不执行
2. **执行阶段**：`.execute()` 递归解析和执行，自底向上处理依赖
3. **参数注入**：`InputNode` 允许运行时传入参数，实现 DAG 复用
4. **节点类型**：
   - `FunctionNode`：任务节点
   - `ClassNode`：Actor 节点
   - `InputNode`：输入节点
   - `MultiOutputNode`：多输出节点

**设计优势**：
- ✅ 分离定义和执行：构建时优化，执行时高效
- ✅ 支持复杂依赖：自动处理依赖关系
- ✅ 可复用性：同一 DAG 可多次执行
- ✅ 类型安全：通过类型提示支持优化

