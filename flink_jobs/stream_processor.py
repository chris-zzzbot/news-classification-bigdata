# -*- coding: utf-8 -*-
"""
Flink流处理任务 - 实时新闻分类和统计
使用PyFlink进行流处理
"""
import json
import os
import sys
from datetime import datetime
from typing import Tuple

sys.path.append(os.path.dirname(os.path.dirname(os.path.abspath(__file__))))

from config.kafka_config import KafkaConfig
from config.flink_config import FlinkConfig

# PyFlink imports
try:
    from pyflink.datastream import StreamExecutionEnvironment
    from pyflink.datastream.connectors.kafka import KafkaSource, KafkaOffsetsInitializer, KafkaSink, KafkaRecordSerializationSchema
    from pyflink.common.serialization import SimpleStringSchema
    from pyflink.common import WatermarkStrategy, Types
    from pyflink.datastream.window import TumblingProcessingTimeWindows, Time
    from pyflink.datastream.functions import MapFunction, ReduceFunction, ProcessWindowFunction
    PYFLINK_AVAILABLE = True
except ImportError:
    PYFLINK_AVAILABLE = False
    print("PyFlink未安装，部分功能不可用")


class NewsStreamProcessor:
    """新闻流处理器"""

    def __init__(self):
        self.env = None
        self.classifier = None

    def init_environment(self):
        """初始化Flink执行环境"""
        if not PYFLINK_AVAILABLE:
            raise ImportError("请先安装PyFlink: pip install apache-flink")

        self.env = StreamExecutionEnvironment.get_execution_environment()
        self.env.set_parallelism(FlinkConfig.PARALLELISM)

        # 添加Kafka连接器依赖
        # self.env.add_jars("file:///path/to/flink-sql-connector-kafka.jar")

        print("Flink执行环境已初始化")
        return self.env

    def set_classifier(self, classifier):
        """设置分类器"""
        self.classifier = classifier

    def create_kafka_source(self):
        """创建Kafka数据源"""
        source = KafkaSource.builder() \
            .set_bootstrap_servers(','.join(KafkaConfig.BOOTSTRAP_SERVERS)) \
            .set_topics(KafkaConfig.NEWS_TOPIC) \
            .set_group_id('flink-news-processor') \
            .set_starting_offsets(KafkaOffsetsInitializer.earliest()) \
            .set_value_only_deserializer(SimpleStringSchema()) \
            .build()
        return source

    def create_kafka_sink(self):
        """创建Kafka数据汇"""
        sink = KafkaSink.builder() \
            .set_bootstrap_servers(','.join(KafkaConfig.BOOTSTRAP_SERVERS)) \
            .set_record_serializer(
                KafkaRecordSerializationSchema.builder()
                    .set_topic(KafkaConfig.CLASSIFIED_TOPIC)
                    .set_value_serialization_schema(SimpleStringSchema())
                    .build()
            ) \
            .build()
        return sink

    def process_stream(self):
        """处理数据流"""
        if self.env is None:
            self.init_environment()

        # 创建数据源
        source = self.create_kafka_source()
        stream = self.env.from_source(
            source,
            WatermarkStrategy.no_watermarks(),
            "Kafka Source"
        )

        # 解析JSON
        parsed_stream = stream.map(
            lambda x: json.loads(x),
            output_type=Types.MAP(Types.STRING(), Types.STRING())
        )

        # 分类处理
        classified_stream = parsed_stream.map(
            self._classify_news,
            output_type=Types.MAP(Types.STRING(), Types.STRING())
        )

        # 统计窗口 - 每分钟统计各类别数量
        category_counts = classified_stream \
            .map(lambda x: (x.get('predicted_label', 'unknown'), 1)) \
            .key_by(lambda x: x[0]) \
            .window(TumblingProcessingTimeWindows.of(Time.seconds(FlinkConfig.WINDOW_SIZE_SECONDS))) \
            .reduce(lambda a, b: (a[0], a[1] + b[1]))

        # 输出分类结果
        classified_stream.map(
            lambda x: json.dumps(x, ensure_ascii=False)
        ).sink_to(self.create_kafka_sink())

        # 打印统计结果
        category_counts.print()

        print("开始执行流处理任务...")
        self.env.execute("News Classification Stream")

    def _classify_news(self, data: dict) -> dict:
        """
        对新闻进行分类

        Args:
            data: 新闻数据字典

        Returns:
            添加分类结果的数据字典
        """
        content = data.get('content', '')
        if self.classifier and content:
            predicted_label = self.classifier.predict(content)
            data['predicted_label'] = predicted_label
        else:
            data['predicted_label'] = 'unknown'
        data['processed_time'] = datetime.now().isoformat()
        return data

    def run_statistics_job(self):
        """运行统计任务"""
        if self.env is None:
            self.init_environment()

        source = self.create_kafka_source()
        stream = self.env.from_source(
            source,
            WatermarkStrategy.no_watermarks(),
            "Kafka Source"
        )

        # 滑动窗口统计
        statistics = stream \
            .map(lambda x: json.loads(x)) \
            .map(lambda x: (x.get('label', 'unknown'), 1)) \
            .key_by(lambda x: x[0]) \
            .window(TumblingProcessingTimeWindows.of(
                Time.seconds(FlinkConfig.WINDOW_SIZE_SECONDS)
            )) \
            .reduce(lambda a, b: (a[0], a[1] + b[1]))

        statistics.print()
        self.env.execute("News Statistics Stream")


# 模拟Flink处理(不依赖PyFlink的简化版本)
class SimpleStreamProcessor:
    """简化版流处理器(不依赖PyFlink)"""

    def __init__(self):
        self.classifier = None
        self.statistics = {}

    def set_classifier(self, classifier):
        """设置分类器"""
        self.classifier = classifier

    def process_message(self, message: dict) -> dict:
        """处理单条消息"""
        content = message.get('content', '')

        # 分类
        if self.classifier and content:
            predicted_label = self.classifier.predict(content)
        else:
            predicted_label = message.get('label', 'unknown')

        # 更新统计
        if predicted_label not in self.statistics:
            self.statistics[predicted_label] = 0
        self.statistics[predicted_label] += 1

        # 返回处理结果
        return {
            **message,
            'predicted_label': predicted_label,
            'processed_time': datetime.now().isoformat()
        }

    def get_statistics(self) -> dict:
        """获取统计结果"""
        return self.statistics.copy()

    def reset_statistics(self):
        """重置统计"""
        self.statistics = {}


if __name__ == '__main__':
    # 测试简化版处理器
    processor = SimpleStreamProcessor()

    test_message = {
        'id': 'test-001',
        'label': '体育',
        'content': '今天的足球比赛非常精彩',
        'timestamp': datetime.now().isoformat()
    }

    result = processor.process_message(test_message)
    print(f"处理结果: {result}")
    print(f"统计数据: {processor.get_statistics()}")
