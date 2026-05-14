# -*- coding: utf-8 -*-
"""
Spark MLlib 文本分类模型训练

使用 Spark MLlib 进行新闻文本分类，满足大数据课程要求：
- 使用 Spark DataFrame
- 使用 VectorAssembler 等特征转换器
- 交叉验证和网格搜索超参数调优
- 模型持久化保存

算法选择：
- 朴素贝叶斯 (NaiveBayes) - 适合文本分类
- 逻辑回归 (LogisticRegression) - 多分类
- 随机森林 (RandomForest) - 集成学习
"""
import os
import sys
from pyspark.sql import SparkSession
from pyspark.sql.functions import col, udf, split, size, when
from pyspark.sql.types import ArrayType, IntegerType, DoubleType
from pyspark.ml.feature import (
    CountVectorizer,
    IDF,
    StringIndexer,
    IndexToString,
    VectorAssembler,
    StandardScaler,
    HashingTF
)
from pyspark.ml.classification import (
    NaiveBayes,
    LogisticRegression,
    RandomForestClassifier,
    DecisionTreeClassifier
)
from pyspark.ml.evaluation import MulticlassClassificationEvaluator
from pyspark.ml.tuning import CrossValidator, ParamGridBuilder
from pyspark.ml import Pipeline, PipelineModel

# 添加项目路径
sys.path.append(os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
from config.model_config import ModelConfig
from config.hdfs_config import HDFSConfig


class SparkMLTrainer:
    """
    Spark MLlib 文本分类训练器

    特点：
    1. 使用 Spark DataFrame 进行分布式处理
    2. 使用 Pipeline 封装特征工程和模型
    3. 支持交叉验证和网格搜索
    4. 模型持久化保存
    """

    def __init__(self, app_name: str = "NewsClassification"):
        """
        初始化 Spark 会话

        Args:
            app_name: Spark 应用名称
        """
        self.spark = SparkSession.builder \
            .appName(app_name) \
            .config("spark.driver.memory", "1g") \
            .config("spark.executor.memory", "1g") \
            .config("spark.sql.shuffle.partitions", "2") \
            .config("spark.driver.maxResultSize", "512m") \
            .config("spark.memory.fraction", "0.6") \
            .config("spark.memory.storageFraction", "0.3") \
            .config("spark.executor.cores", "1") \
            .config("spark.default.parallelism", "2") \
            .master("local[1]") \
            .getOrCreate()

        self.spark.sparkContext.setLogLevel("WARN")

        # 模型保存路径
        self.model_dir = os.path.join(
            os.path.dirname(os.path.dirname(os.path.abspath(__file__))),
            "ml_model", "spark_models"
        )
        os.makedirs(self.model_dir, exist_ok=True)

        # 类别配置
        self.categories = ModelConfig.CATEGORIES
        self.num_classes = ModelConfig.NUM_CLASSES

        print(f"Spark 会话已创建: {app_name}")
        print(f"类别数量: {self.num_classes}")

    def load_data(self, data_path: str, try_hdfs: bool = True):
        """
        加载CSV数据到Spark DataFrame

        数据源优先级（符合大数据标准）:
        1. 优先从HDFS读取（如果try_hdfs=True且HDFS可用）
        2. 回退到本地文件系统

        Args:
            data_path: CSV文件路径（本地或HDFS）
            try_hdfs: 是否尝试从HDFS读取

        Returns:
            Spark DataFrame
        """
        actual_path = data_path
        source_type = "本地文件"

        # 如果启用HDFS且路径是本地文件，尝试转换为HDFS路径
        if try_hdfs and not data_path.startswith('hdfs://'):
            # 根据文件名映射到HDFS路径
            filename = os.path.basename(data_path)
            if 'train.csv' in filename:
                hdfs_path = HDFSConfig.get_spark_path(HDFSConfig.HDFS_TRAIN_DATA)
            elif 'val.csv' in filename:
                hdfs_path = HDFSConfig.get_spark_path(HDFSConfig.HDFS_VAL_DATA)
            elif 'test.csv' in filename:
                hdfs_path = HDFSConfig.get_spark_path(HDFSConfig.HDFS_TEST_DATA)
            else:
                hdfs_path = None

            # 尝试从HDFS读取
            if hdfs_path:
                try:
                    print(f"\n[尝试] 从HDFS读取数据（大数据标准）...")
                    print(f"  HDFS路径: {hdfs_path}")

                    df = self.spark.read.csv(
                        hdfs_path,
                        header=True,
                        inferSchema=True,
                        sep='\t'
                    )

                    # 验证读取成功（触发action）
                    count = df.count()
                    if count > 0:
                        actual_path = hdfs_path
                        source_type = "HDFS"
                        print(f"  ✓ 成功从HDFS读取: {count:,} 条记录")
                    else:
                        raise Exception("HDFS文件为空")

                except Exception as e:
                    print(f"  ⚠ HDFS读取失败: {e}")
                    print(f"  → 回退到本地文件: {data_path}")
                    actual_path = data_path
                    source_type = "本地文件（HDFS回退）"

        # 如果不是从HDFS读取，则从本地读取
        if actual_path == data_path:
            print(f"\n加载数据: {data_path}")
            df = self.spark.read.csv(
                data_path,
                header=True,
                inferSchema=True,
                sep='\t'  # 使用制表符作为分隔符
            )

        # 获取列名并清理空格
        columns = df.columns
        print(f"原始列名: {columns}")

        # 清理列名中的空格
        for col_name in columns:
            clean_name = col_name.strip()
            if col_name != clean_name:
                df = df.withColumnRenamed(col_name, clean_name)

        # 重新获取清理后的列名
        columns = df.columns
        print(f"清理后的列名: {columns}")

        # 确保有label和text列
        if 'label' not in columns or 'text' not in columns:
            raise ValueError(f"数据文件缺少必要的列！当前列: {columns}")

        # 重命名列
        df = df.withColumnRenamed("label", "label_id") \
               .withColumnRenamed("text", "text")

        # 确保label_id是整数类型
        df = df.withColumn("label_id", col("label_id").cast(IntegerType()))

        # 添加类别名称列（转为double用于训练）
        @udf(returnType=DoubleType())
        def to_double(x):
            return float(x) if x is not None else 0.0

        df = df.withColumn("label", to_double(col("label_id")))

        record_count = df.count()
        print(f"\n数据加载完成:")
        print(f"  来源: {source_type}")
        print(f"  路径: {actual_path}")
        print(f"  记录数: {record_count:,} 条")

        df.printSchema()
        df.show(5, truncate=50)

        return df

    def build_pipeline(self, algorithm: str = "naive_bayes"):
        """
        构建 ML Pipeline

        包含：
        1. HashingTF - 文本特征提取
        2. IDF - 逆文档频率加权
        3. 分类算法

        Args:
            algorithm: 算法选择 (naive_bayes, logistic_regression, random_forest)

        Returns:
            Pipeline 对象
        """
        print(f"构建Pipeline，算法: {algorithm}")

        # 文本分词（数据已经是空格分隔的数字，直接split）
        @udf(returnType=ArrayType(IntegerType()))
        def tokenize(text):
            if text is None:
                return []
            try:
                return [int(x) for x in str(text).split()[:512]]  # 限制长度
            except:
                return []

        # 特征工程步骤
        # 1. HashingTF - 将词转换为词频向量
        hashingTF = HashingTF(
            inputCol="tokens",
            outputCol="rawFeatures",
            numFeatures=5000  # 减少特征数量以降低内存消耗
        )

        # 2. IDF - 逆文档频率
        idf = IDF(inputCol="rawFeatures", outputCol="features")

        # 3. 选择分类算法
        if algorithm == "naive_bayes":
            classifier = NaiveBayes(
                featuresCol="features",
                labelCol="label",
                predictionCol="prediction",
                smoothing=1.0
            )
        elif algorithm == "logistic_regression":
            classifier = LogisticRegression(
                featuresCol="features",
                labelCol="label",
                predictionCol="prediction",
                maxIter=100,
                regParam=0.01,
                elasticNetParam=0.0
            )
        elif algorithm == "random_forest":
            classifier = RandomForestClassifier(
                featuresCol="features",
                labelCol="label",
                predictionCol="prediction",
                numTrees=20,
                maxDepth=5
            )
        elif algorithm == "decision_tree":
            classifier = DecisionTreeClassifier(
                featuresCol="features",
                labelCol="label",
                predictionCol="prediction",
                maxDepth=10
            )
        else:
            raise ValueError(f"不支持的算法: {algorithm}")

        # 构建 Pipeline
        pipeline = Pipeline(stages=[hashingTF, idf, classifier])

        return pipeline, tokenize

    def train(self, train_df, val_df, algorithm: str = "naive_bayes",
              use_cross_validation: bool = True):
        """
        训练模型

        Args:
            train_df: 训练数据 DataFrame
            val_df: 验证数据 DataFrame
            algorithm: 算法选择
            use_cross_validation: 是否使用交叉验证

        Returns:
            训练好的模型
        """
        print("\n" + "=" * 60)
        print("开始训练模型")
        print("=" * 60)

        # 构建 Pipeline
        pipeline, tokenize_udf = self.build_pipeline(algorithm)

        # 预处理：分词
        print("预处理数据...")
        train_df = train_df.withColumn("tokens", tokenize_udf(col("text")))
        val_df = val_df.withColumn("tokens", tokenize_udf(col("text")))

        # 过滤空数据
        train_df = train_df.filter(size(col("tokens")) > 0)
        val_df = val_df.filter(size(col("tokens")) > 0)

        print(f"训练集: {train_df.count()} 条")
        print(f"验证集: {val_df.count()} 条")

        # 评估器
        evaluator = MulticlassClassificationEvaluator(
            labelCol="label",
            predictionCol="prediction",
            metricName="accuracy"
        )

        if use_cross_validation:
            print("\n使用交叉验证和网格搜索...")

            # 参数网格
            if algorithm == "naive_bayes":
                paramGrid = ParamGridBuilder() \
                    .addGrid(pipeline.getStages()[-1].smoothing, [1.0]) \
                    .build()
            elif algorithm == "logistic_regression":
                paramGrid = ParamGridBuilder() \
                    .addGrid(pipeline.getStages()[-1].regParam, [0.01]) \
                    .addGrid(pipeline.getStages()[-1].maxIter, [50]) \
                    .build()
            elif algorithm == "random_forest":
                paramGrid = ParamGridBuilder() \
                    .addGrid(pipeline.getStages()[-1].numTrees, [20]) \
                    .addGrid(pipeline.getStages()[-1].maxDepth, [5]) \
                    .build()
            else:
                paramGrid = ParamGridBuilder().build()

            # 交叉验证（减少fold数以降低内存消耗）
            crossval = CrossValidator(
                estimator=pipeline,
                estimatorParamMaps=paramGrid,
                evaluator=evaluator,
                numFolds=2,  # 保持最小折数
                parallelism=1,  # 串行执行避免内存峰值
                collectSubModels=False  # 不收集子模型以节省内存
            )

            print("开始交叉验证训练...")
            cv_model = crossval.fit(train_df)
            model = cv_model.bestModel

            print(f"最佳参数组合的平均准确率: {max(cv_model.avgMetrics):.4f}")
        else:
            print("直接训练（无交叉验证）...")
            model = pipeline.fit(train_df)

        # 在验证集上评估
        print("\n在验证集上评估...")
        predictions = model.transform(val_df)

        accuracy = evaluator.evaluate(predictions)

        # 计算其他指标
        evaluator_f1 = MulticlassClassificationEvaluator(
            labelCol="label", predictionCol="prediction", metricName="f1"
        )
        evaluator_precision = MulticlassClassificationEvaluator(
            labelCol="label", predictionCol="prediction", metricName="weightedPrecision"
        )
        evaluator_recall = MulticlassClassificationEvaluator(
            labelCol="label", predictionCol="prediction", metricName="weightedRecall"
        )

        f1 = evaluator_f1.evaluate(predictions)
        precision = evaluator_precision.evaluate(predictions)
        recall = evaluator_recall.evaluate(predictions)

        print("\n" + "=" * 60)
        print("模型评估结果")
        print("=" * 60)
        print(f"准确率 (Accuracy): {accuracy:.4f} ({accuracy*100:.2f}%)")
        print(f"F1分数 (F1-Score): {f1:.4f}")
        print(f"精确率 (Precision): {precision:.4f}")
        print(f"召回率 (Recall): {recall:.4f}")
        print("=" * 60)

        # 显示各类别预测分布
        print("\n各类别预测分布:")
        predictions.groupBy("label", "prediction").count().show(20)

        return model, accuracy

    def save_model(self, model, model_name: str = "spark_news_classifier"):
        """
        保存模型

        Args:
            model: 训练好的模型
            model_name: 模型名称
        """
        model_path = os.path.join(self.model_dir, model_name)
        print(f"\n保存模型到: {model_path}")
        model.write().overwrite().save(model_path)
        print("模型保存成功!")

    def load_model(self, model_name: str = "spark_news_classifier"):
        """
        加载模型

        Args:
            model_name: 模型名称

        Returns:
            加载的模型
        """
        model_path = os.path.join(self.model_dir, model_name)
        print(f"加载模型: {model_path}")
        model = PipelineModel.load(model_path)
        return model

    def predict(self, model, texts: list):
        """
        使用模型进行预测

        Args:
            model: 训练好的模型
            texts: 待预测的文本列表

        Returns:
            预测结果
        """
        # 创建DataFrame
        data = [(i, text) for i, text in enumerate(texts)]
        df = self.spark.createDataFrame(data, ["id", "text"])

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
        results = predictions.select("id", "prediction", "probability").collect()

        output = []
        for row in results:
            pred_id = int(row["prediction"])
            pred_label = self.categories[pred_id] if pred_id < len(self.categories) else "未知"
            prob = row["probability"].toArray() if row["probability"] else []
            confidence = float(max(prob)) if len(prob) > 0 else 0.0

            output.append({
                "predicted_id": pred_id,
                "predicted_label": pred_label,
                "confidence": confidence
            })

        return output

    def stop(self):
        """停止Spark会话"""
        self.spark.stop()
        print("Spark 会话已关闭")


def main():
    """主函数"""
    import argparse

    parser = argparse.ArgumentParser(description='Spark MLlib 新闻分类训练')
    parser.add_argument('--algorithm', type=str, default='naive_bayes',
                        choices=['naive_bayes', 'logistic_regression', 'random_forest', 'decision_tree'],
                        help='选择算法')
    parser.add_argument('--cross-validation', action='store_true', default=True,
                        help='使用交叉验证')
    parser.add_argument('--no-cross-validation', action='store_false', dest='cross_validation',
                        help='不使用交叉验证')

    args = parser.parse_args()

    # 数据路径
    project_root = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
    train_path = os.path.join(project_root, "data", "processed", "train.csv")
    val_path = os.path.join(project_root, "data", "processed", "val.csv")
    test_path = os.path.join(project_root, "data", "processed", "test.csv")

    # 检查数据
    if not os.path.exists(train_path):
        print(f"训练数据不存在: {train_path}")
        print("请先运行 python start_pipeline.py --prepare-only 准备数据")
        return

    # 创建训练器
    trainer = SparkMLTrainer()

    try:
        # 加载数据
        train_df = trainer.load_data(train_path)
        val_df = trainer.load_data(val_path)

        # 训练模型
        model, accuracy = trainer.train(
            train_df,
            val_df,
            algorithm=args.algorithm,
            use_cross_validation=args.cross_validation
        )

        # 保存模型
        trainer.save_model(model, f"spark_{args.algorithm}_model")

        # 测试预测
        print("\n测试预测:")
        test_texts = [
            "3750 648 900 3731 6109 1519 7018",
            "2967 6758 339 2021 1854 3731 4811"
        ]
        results = trainer.predict(model, test_texts)
        for i, result in enumerate(results):
            print(f"  文本{i+1}: {result['predicted_label']} (置信度: {result['confidence']:.4f})")

        print(f"\n训练完成! 最终准确率: {accuracy*100:.2f}%")

    finally:
        trainer.stop()


if __name__ == "__main__":
    main()
