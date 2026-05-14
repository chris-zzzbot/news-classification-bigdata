# 新闻分类大数据平台

基于机器学习和大数据技术的新闻分类系统，支持实时流处理和批量处理。

## 项目简介

本项目是一个完整的新闻分类大数据平台，采用多种机器学习算法和大数据技术栈，实现对新闻文本的自动分类。系统支持 14 个新闻类别的识别，包括财经、彩票、房产、股票、家居、教育、科技、社会、时尚、时政、体育、星座、游戏、娱乐。

## 技术栈

### 大数据组件
- **Apache Spark**: 分布式机器学习模型训练（MLlib）
- **Apache Flink**: 实时流数据处理
- **Apache Kafka**: 消息队列和数据流传输
- **Apache Hive**: 数据仓库和分析
- **HDFS**: 分布式文件存储
- **HBase**: NoSQL 数据库
- **Redis**: 缓存数据库

### 机器学习框架
- **PyTorch**: 深度学习模型（CNN、LSTM）
- **Spark MLlib**: 传统机器学习算法（朴素贝叶斯、逻辑回归、随机森林）

### Web 框架
- **FastAPI**: 高性能 API 服务
- **Vue.js/原生 JS**: 可视化大屏前端

## 项目结构

```
news-classification-bigdata/
├── api/                      # FastAPI 服务
│   ├── routes/              # API 路由
│   │   ├── classification.py  # 分类接口
│   │   ├── statistics.py      # 统计接口
│   │   └── realtime.py        # 实时数据接口
│   ├── schemas/             # 数据模型
│   └── main.py              # API 主程序
├── config/                   # 配置文件
│   ├── db_config.py         # 数据库配置
│   ├── flink_config.py      # Flink 配置
│   ├── hdfs_config.py       # HDFS 配置
│   ├── kafka_config.py      # Kafka 配置
│   ├── model_config.py      # 模型配置
│   └── storage_config.py    # 存储配置
├── data_collection/         # 数据收集模块
│   ├── data_loader.py       # 数据加载
│   ├── data_preprocessor.py # 数据预处理
│   ├── hdfs_utils.py        # HDFS 工具
│   └── mock_data_generator.py # 模拟数据生成
├── flink_jobs/              # Flink 作业
│   ├── batch_processor.py   # 批处理
│   ├── realtime_stream.py   # 实时流处理
│   └── stream_processor.py  # 流处理器
├── hive_analysis/           # Hive 分析模块
│   ├── create_tables.hql    # 建表语句
│   ├── data_analysis.hql    # 分析查询
│   ├── hbase_store.py       # HBase 存储
│   ├── hive_store.py        # Hive 存储
│   ├── redis_store.py       # Redis 存储
│   └── storage_service.py   # 存储服务
├── kafka_module/            # Kafka 模块
│   ├── producer.py          # 生产者
│   └── consumer.py          # 消费者
├── ml_model/                # 机器学习模型
│   ├── models/              # 深度学习模型
│   │   ├── cnn_model.py     # CNN 模型
│   │   └── lstm_model.py    # LSTM 模型
│   ├── saved_models/        # 保存的模型
│   ├── spark_models/        # Spark MLlib 模型
│   ├── train.py             # 训练脚本
│   └── predict.py           # 预测脚本
├── spark_ml/                # Spark MLlib 模块
│   ├── spark_trainer.py     # Spark 训练器
│   └── spark_predictor.py   # Spark 预测器
├── visualization/           # 可视化
│   └── frontend/            # 前端大屏
│       ├── index.html       # 主页面
│       ├── css/             # 样式文件
│       └── js/              # JavaScript 文件
├── scripts/                 # 启动脚本
│   ├── start_all.sh         # 启动所有服务
│   ├── start_api.sh         # 启动 API
│   ├── start_flink.sh       # 启动 Flink
│   └── start_kafka.sh       # 启动 Kafka
├── run.py                   # 快速启动脚本
└── start_pipeline.py        # 流水线启动
```

## 功能特性

### 1. 多模型支持
- **深度学习模型**: CNN、LSTM
- **传统机器学习**: 朴素贝叶斯、逻辑回归、随机森林（Spark MLlib）

### 2. 实时流处理
- 基于 Flink 的实时数据流处理
- Kafka 消息队列集成
- 实时分类和统计

### 3. 批量处理
- Spark 批量数据处理
- Hive 数据仓库分析
- HDFS 数据存储

### 4. RESTful API
- 新闻分类接口
- 统计数据分析接口
- 实时数据监控接口
- Swagger/OpenAPI 文档

### 5. 可视化大屏
- 实时分类统计
- 数据趋势图表
- 模型性能监控

## 快速开始

### 环境要求
- Python 3.8+
- Java 8+ (用于 Spark/Flink)
- Apache Spark 3.x
- Apache Flink 1.x
- Apache Kafka 2.x
- PostgreSQL/MySQL

### 安装依赖

```bash
pip install -r requirements.txt
```

### 数据准备

将数据集放到 `data/raw/` 目录下：
- `train_set.csv` - 训练数据（天池新闻分类数据集）
- 或 `cnews.train.txt`, `cnews.val.txt`, `cnews.test.txt`

### 启动方式

#### 方式 1: 快速启动（推荐）

```bash
python run.py
```

这将启动：
- API 服务 (http://localhost:8000)
- API 文档 (http://localhost:8000/docs)

#### 方式 2: 完整大数据平台

```bash
python start_bigdata_pipeline.py
```

#### 方式 3: 分组件启动

```bash
# 启动 Kafka
bash scripts/start_kafka.sh

# 启动 Flink
bash scripts/start_flink.sh

# 启动 API
bash scripts/start_api.sh

# 启动所有服务
bash scripts/start_all.sh
```

### 可视化大屏

用浏览器打开：`visualization/frontend/index.html`

## API 接口

### 分类接口

#### POST /api/classify/predict
单条新闻分类
```json
{
  "text": "新闻文本内容"
}
```

#### POST /api/classify/predict/batch
批量新闻分类
```json
{
  "texts": ["新闻 1", "新闻 2", "新闻 3"]
}
```

### 统计接口

#### GET /api/stats/category-distribution
获取类别分布统计

#### GET /api/stats/trends
获取分类趋势数据

### 实时数据接口

#### GET /api/realtime/stream
获取实时流数据

## 模型训练

### 使用深度学习模型训练

```bash
python ml_model/train.py
```

### 使用 Spark MLlib 训练

```bash
python spark_ml/spark_trainer.py
```

## 配置说明

### 模型配置 (`config/model_config.py`)
- 类别定义（14 个新闻类别）
- 文本处理参数
- 训练参数

### 大数据配置
- `kafka_config.py`: Kafka 连接配置
- `hdfs_config.py`: HDFS 连接配置
- `flink_config.py`: Flink 配置
- `db_config.py`: 数据库配置

## 数据集

本项目使用天池新闻分类数据集：
- **样本数量**: 20 万 + 训练样本
- **类别数**: 14 个新闻类别
- **数据格式**: 字符级数字 ID 序列
- **序列长度**: 最大 512

## 性能指标

- 分类准确率：> 90%
- 单次预测延迟：< 100ms
- 批量处理吞吐量：> 1000 条/秒

## 开发计划

- [ ] 支持更多机器学习算法
- [ ] 模型自动超参数调优
- [ ] 分布式训练支持
- [ ] 实时模型更新
- [ ] 更多数据可视化图表


## 技术文档

详细的 API 文档请访问：http://localhost:8000/docs

