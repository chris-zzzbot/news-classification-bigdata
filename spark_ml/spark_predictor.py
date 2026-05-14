# -*- coding: utf-8 -*-
"""
Spark MLlib 模型预测器

用于加载训练好的 Spark MLlib 模型进行在线预测
"""
import os
import sys
from typing import List, Dict, Optional
from pyspark.sql import SparkSession
from pyspark.sql.functions import col, udf
from pyspark.sql.types import ArrayType, IntegerType
from pyspark.ml import PipelineModel

sys.path.append(os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
from config.model_config import ModelConfig


class SparkMLPredictor:
    """
    Spark MLlib 模型预测器

    用于生产环境的在线预测
    """

    _instance = None
    _spark = None
    _model = None

    def __new__(cls):
        if cls._instance is None:
            cls._instance = super().__new__(cls)
        return cls._instance

    def __init__(self):
        if SparkMLPredictor._spark is None:
            self._init_spark()

    def _init_spark(self):
        """初始化 Spark 会话"""
        SparkMLPredictor._spark = SparkSession.builder \
            .appName("NewsClassificationPredictor") \
            .config("spark.driver.memory", "2g") \
            .config("spark.sql.shuffle.partitions", "4") \
            .getOrCreate()

        SparkMLPredictor._spark.sparkContext.setLogLevel("ERROR")

        # 类别配置
        self.categories = ModelConfig.CATEGORIES
        self.num_classes = ModelConfig.NUM_CLASSES

        # 模型路径
        self.model_dir = os.path.join(
            os.path.dirname(os.path.dirname(os.path.abspath(__file__))),
            "ml_model", "spark_models"
        )

        # 尝试加载模型
        self._load_default_model()

    def _load_default_model(self):
        """加载默认模型"""
        # 按优先级尝试加载不同算法的模型
        model_names = [
            "spark_naive_bayes_model",
            "spark_logistic_regression_model",
            "spark_random_forest_model"
        ]

        for model_name in model_names:
            model_path = os.path.join(self.model_dir, model_name)
            if os.path.exists(model_path):
                try:
                    SparkMLPredictor._model = PipelineModel.load(model_path)
                    print(f"Spark 模型加载成功: {model_name}")
                    return
                except Exception as e:
                    print(f"加载模型失败 {model_name}: {e}")

        print("警告: 没有找到可用的 Spark MLlib 模型")

    def is_loaded(self) -> bool:
        """检查模型是否已加载"""
        return SparkMLPredictor._model is not None

    def load_model(self, model_name: str):
        """
        加载指定模型

        Args:
            model_name: 模型名称
        """
        model_path = os.path.join(self.model_dir, model_name)
        if not os.path.exists(model_path):
            raise FileNotFoundError(f"模型不存在: {model_path}")

        SparkMLPredictor._model = PipelineModel.load(model_path)
        print(f"模型加载成功: {model_name}")

    def predict(self, text: str) -> str:
        """
        单条预测

        Args:
            text: 新闻文本（空格分隔的数字序列）

        Returns:
            预测的类别名称
        """
        result = self.predict_with_details(text)
        return result['predicted_label']

    def predict_with_details(self, text: str) -> Dict:
        """
        带详细信息的预测

        Args:
            text: 新闻文本

        Returns:
            包含预测结果和置信度的字典
        """
        if not self.is_loaded():
            return {
                'predicted_label': '未知',
                'predicted_id': -1,
                'confidence': 0.0,
                'error': '模型未加载'
            }

        spark = SparkMLPredictor._spark
        model = SparkMLPredictor._model

        # 创建 DataFrame
        df = spark.createDataFrame([(0, text)], ["id", "text"])

        # 分词
        @udf(returnType=ArrayType(IntegerType()))
        def tokenize(text):
            if text is None:
                return []
            try:
                return [int(x) for x in str(text).split()[:512]]
            except:
                return []

        df = df.withColumn("tokens", tokenize(col("text")))

        # 预测
        predictions = model.transform(df)

        # 获取结果
        row = predictions.select("prediction", "probability").first()

        pred_id = int(row["prediction"])
        pred_label = self.categories[pred_id] if pred_id < len(self.categories) else "未知"

        prob_array = row["probability"].toArray() if row["probability"] else []
        confidence = float(max(prob_array)) if prob_array else 0.0

        # 各类别概率
        probabilities = {}
        for i, cat in enumerate(self.categories):
            if i < len(prob_array):
                probabilities[cat] = float(prob_array[i])
            else:
                probabilities[cat] = 0.0

        return {
            'predicted_label': pred_label,
            'predicted_id': pred_id,
            'confidence': confidence,
            'probabilities': probabilities
        }

    def predict_with_label(self, text: str, actual_label: str) -> Dict:
        """
        带真实标签的预测（用于计算准确率）

        Args:
            text: 新闻文本
            actual_label: 真实标签

        Returns:
            包含预测结果和是否正确的字典
        """
        result = self.predict_with_details(text)
        result['actual_label'] = actual_label
        result['correct'] = (result['predicted_label'] == actual_label)
        return result

    def predict_batch(self, texts: List[str]) -> List[Dict]:
        """
        批量预测

        Args:
            texts: 文本列表

        Returns:
            预测结果列表
        """
        if not self.is_loaded():
            return [{'error': '模型未加载'}] * len(texts)

        spark = SparkMLPredictor._spark
        model = SparkMLPredictor._model

        # 创建 DataFrame
        data = [(i, text) for i, text in enumerate(texts)]
        df = spark.createDataFrame(data, ["id", "text"])

        # 分词
        @udf(returnType=ArrayType(IntegerType()))
        def tokenize(text):
            if text is None:
                return []
            try:
                return [int(x) for x in str(text).split()[:512]]
            except:
                return []

        df = df.withColumn("tokens", tokenize(col("text")))

        # 预测
        predictions = model.transform(df)

        # 收集结果
        rows = predictions.select("id", "prediction", "probability").collect()

        results = []
        for row in rows:
            pred_id = int(row["prediction"])
            pred_label = self.categories[pred_id] if pred_id < len(self.categories) else "未知"

            prob_array = row["probability"].toArray() if row["probability"] else []
            confidence = float(max(prob_array)) if prob_array else 0.0

            results.append({
                'predicted_label': pred_label,
                'predicted_id': pred_id,
                'confidence': confidence
            })

        return results

    def close(self):
        """关闭 Spark 会话"""
        if SparkMLPredictor._spark:
            SparkMLPredictor._spark.stop()
            SparkMLPredictor._spark = None
            SparkMLPredictor._model = None
            print("Spark 会话已关闭")


# 全局预测器实例
_predictor = None


def get_spark_predictor() -> SparkMLPredictor:
    """获取全局预测器实例"""
    global _predictor
    if _predictor is None:
        _predictor = SparkMLPredictor()
    return _predictor


if __name__ == "__main__":
    # 测试预测
    predictor = get_spark_predictor()

    if predictor.is_loaded():
        test_texts = [
            "3750 648 900 3731 6109 1519 7018 6205 4659",
            "2967 6758 339 2021 1854 3731 4811 2339 1519"
        ]

        print("单条预测测试:")
        for text in test_texts:
            result = predictor.predict_with_details(text)
            print(f"  预测: {result['predicted_label']}, 置信度: {result['confidence']:.4f}")

        print("\n批量预测测试:")
        results = predictor.predict_batch(test_texts)
        for i, result in enumerate(results):
            print(f"  文本{i+1}: {result['predicted_label']}")

        predictor.close()
    else:
        print("模型未加载，请先训练模型")
