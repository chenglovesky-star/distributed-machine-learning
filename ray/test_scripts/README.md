# Ray C++ 测试脚本集合

本目录包含了用于测试Ray C++后端功能的完整测试脚本集合。

## 📁 文件说明

### 测试脚本
- `quick_test.py` - 快速测试脚本，用于日常验证
- `test_basic_cpp_functionality.py` - 基本功能测试
- `test_cpp_performance.py` - 性能测试
- `test_cpp_advanced.py` - 高级功能测试
- `run_all_tests.py` - 运行所有测试的主脚本

### 文档
- `../RAY_CPP_TESTING_GUIDE.md` - 完整的测试指南文档

## 🚀 快速开始

### 1. 环境准备
```bash
# 激活Ray开发环境
conda activate ray-dev

# 确保Ray已安装
pip install ray
```

### 2. 快速验证
```bash
# 运行快速测试（推荐日常使用）
python quick_test.py
```

### 3. 运行完整测试套件
```bash
# 运行所有测试
python run_all_tests.py

# 或单独运行特定测试
python test_basic_cpp_functionality.py
python test_cpp_performance.py
python test_cpp_advanced.py
```

## 📊 测试内容

### 快速测试 (`quick_test.py`)
- Ray初始化
- 基本任务执行
- 对象存储
- Actor功能
- 并发任务
- 错误处理

**运行时间**: ~10秒  
**用途**: 日常开发验证

### 基本功能测试 (`test_basic_cpp_functionality.py`)
- 基本任务执行
- 对象存储（包括大对象）
- Actor系统
- 嵌套任务
- 并发任务
- 错误处理

**运行时间**: ~30秒  
**用途**: 功能完整性验证

### 性能测试 (`test_cpp_performance.py`)
- CPU性能测试
- 内存性能测试
- 序列化性能测试
- 分布式计算性能
- 并发Actor性能
- 内存管理测试
- 吞吐量测试

**运行时间**: ~2分钟  
**用途**: 性能基准测试

### 高级功能测试 (`test_cpp_advanced.py`)
- 复杂对象序列化
- 错误传播
- 资源管理
- 并发Actor
- 内存压力测试
- 跨语言兼容性
- 容错性测试
- 大规模计算
- 线程集成

**运行时间**: ~3分钟  
**用途**: 高级功能和边界情况测试

## 🔧 使用场景

### 开发阶段
```bash
# 每次代码修改后运行
python quick_test.py
```

### 功能验证
```bash
# 验证新功能是否正常工作
python test_basic_cpp_functionality.py
```

### 性能测试
```bash
# 测试性能是否满足要求
python test_cpp_performance.py
```

### 完整测试
```bash
# 发布前完整测试
python run_all_tests.py
```

## 📈 测试结果解读

### 成功指标
- ✅ 所有测试通过
- 性能指标在预期范围内
- 内存使用稳定
- 错误处理正常

### 常见问题
1. **Ray初始化失败**: 检查环境配置
2. **内存不足**: 减少测试数据大小
3. **超时错误**: 增加超时时间或优化代码
4. **序列化错误**: 检查数据类型支持

## 🛠️ 自定义测试

### 添加新测试
```python
def test_your_feature():
    """测试你的功能"""
    print("测试你的功能")
    
    @ray.remote
    def your_function():
        return "Your result"
    
    result = ray.get(your_function.remote())
    print(f"结果: {result}")
    return True
```

### 修改测试参数
```python
# 在测试脚本中修改这些参数
CHUNK_SIZE = 1000      # 数据块大小
NUM_WORKERS = 8        # Worker数量
MEMORY_SIZE = 100      # 内存测试大小(MB)
```

## 📝 注意事项

1. **环境隔离**: 确保在正确的conda环境中运行
2. **资源监控**: 大型测试会消耗较多CPU和内存
3. **网络依赖**: 某些测试可能需要网络连接
4. **平台差异**: 不同操作系统的性能表现可能不同

## 🐛 故障排除

### 常见错误
```bash
# 错误: Ray初始化失败
# 解决: 检查端口是否被占用
ray stop
ray start --head

# 错误: 内存不足
# 解决: 减少测试数据大小或增加系统内存

# 错误: 超时
# 解决: 增加超时时间或优化测试代码
```

### 调试技巧
```python
# 启用详细日志
import logging
logging.basicConfig(level=logging.DEBUG)

# 监控资源使用
import psutil
print(f"内存使用: {psutil.virtual_memory().percent}%")
```

## 📚 相关文档

- [Ray官方文档](https://docs.ray.io/)
- [Ray C++ API文档](https://docs.ray.io/en/latest/ray-core/walkthrough.html)
- [Ray测试指南](../RAY_CPP_TESTING_GUIDE.md)

---

**维护者**: Ray开发团队  
**最后更新**: 2024年9月22日
