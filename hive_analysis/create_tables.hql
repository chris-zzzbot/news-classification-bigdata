-- ============================================================
-- Hive数据仓库建表脚本
-- 新闻分类系统 - 使用PostgreSQL作为Metastore
-- ============================================================

-- 创建数据库
CREATE DATABASE IF NOT EXISTS news_classification
COMMENT '新闻分类数据仓库'
LOCATION '/user/hive/warehouse/news_classification.db';

USE news_classification;

-- ============================================================
-- 1. 原始数据层 (ODS - Operational Data Store)
-- ============================================================

-- 原始新闻数据表（外部表，按日期分区）
CREATE EXTERNAL TABLE IF NOT EXISTS ods_news_raw (
    news_id STRING COMMENT '新闻ID',
    category STRING COMMENT '新闻类别',
    content STRING COMMENT '新闻内容',
    source_file STRING COMMENT '来源文件',
    load_time TIMESTAMP COMMENT '加载时间'
)
COMMENT '原始新闻数据表(ODS层)'
PARTITIONED BY (dt STRING COMMENT '数据日期')
ROW FORMAT DELIMITED
FIELDS TERMINATED BY '\t'
STORED AS TEXTFILE
LOCATION '/user/hive/warehouse/news_classification.db/ods_news_raw';

-- ============================================================
-- 2. 数据明细层 (DWD - Data Warehouse Detail)
-- ============================================================

-- 分类结果明细表
CREATE TABLE IF NOT EXISTS dwd_classification_detail (
    record_id STRING COMMENT '记录ID',
    news_id STRING COMMENT '新闻ID',
    content STRING COMMENT '新闻内容(截取前1000字)',
    actual_label STRING COMMENT '实际类别',
    predicted_label STRING COMMENT '预测类别',
    confidence DOUBLE COMMENT '预测置信度',
    probabilities STRING COMMENT '各类别概率(JSON)',
    is_correct BOOLEAN COMMENT '预测是否正确',
    process_time_ms DOUBLE COMMENT '处理耗时(毫秒)',
    model_version STRING COMMENT '模型版本',
    batch_id STRING COMMENT '批次ID',
    created_at TIMESTAMP COMMENT '创建时间'
)
COMMENT '分类结果明细表(DWD层)'
PARTITIONED BY (dt STRING COMMENT '数据日期')
STORED AS PARQUET
TBLPROPERTIES ('parquet.compression'='SNAPPY');

-- 预处理后的新闻文本表
CREATE TABLE IF NOT EXISTS dwd_news_processed (
    news_id STRING COMMENT '新闻ID',
    category STRING COMMENT '新闻类别',
    original_content STRING COMMENT '原始内容',
    processed_content STRING COMMENT '预处理后内容',
    word_count INT COMMENT '分词后词数',
    char_count INT COMMENT '字符数',
    tokens STRING COMMENT '分词结果(空格分隔)'
)
COMMENT '预处理新闻文本表'
PARTITIONED BY (dt STRING)
STORED AS PARQUET;

-- ============================================================
-- 3. 数据服务层 (DWS - Data Warehouse Service)
-- ============================================================

-- 每日类别统计汇总表
CREATE TABLE IF NOT EXISTS dws_category_stats_daily (
    stat_date STRING COMMENT '统计日期',
    category STRING COMMENT '新闻类别',
    total_count BIGINT COMMENT '总数量',
    correct_count BIGINT COMMENT '正确预测数量',
    accuracy DOUBLE COMMENT '准确率',
    avg_confidence DOUBLE COMMENT '平均置信度',
    avg_process_time DOUBLE COMMENT '平均处理时间(ms)',
    min_confidence DOUBLE COMMENT '最低置信度',
    max_confidence DOUBLE COMMENT '最高置信度'
)
COMMENT '每日类别统计汇总表(DWS层)'
PARTITIONED BY (dt STRING)
STORED AS PARQUET;

-- 每小时统计表
CREATE TABLE IF NOT EXISTS dws_hourly_stats (
    stat_date STRING COMMENT '统计日期',
    stat_hour STRING COMMENT '统计小时(00-23)',
    category STRING COMMENT '新闻类别',
    count BIGINT COMMENT '数量',
    accuracy DOUBLE COMMENT '准确率'
)
COMMENT '每小时统计表'
PARTITIONED BY (dt STRING, hour STRING)
STORED AS PARQUET;

-- 模型性能统计表
CREATE TABLE IF NOT EXISTS dws_model_performance (
    stat_date STRING COMMENT '统计日期',
    model_version STRING COMMENT '模型版本',
    total_predictions BIGINT COMMENT '总预测数',
    correct_predictions BIGINT COMMENT '正确预测数',
    overall_accuracy DOUBLE COMMENT '总体准确率',
    avg_confidence DOUBLE COMMENT '平均置信度',
    avg_latency_ms DOUBLE COMMENT '平均延迟(ms)',
    p99_latency_ms DOUBLE COMMENT 'P99延迟(ms)'
)
COMMENT '模型性能统计表'
PARTITIONED BY (dt STRING)
STORED AS PARQUET;

-- ============================================================
-- 4. 应用数据层 (ADS - Application Data Service)
-- ============================================================

-- 类别混淆矩阵表
CREATE TABLE IF NOT EXISTS ads_confusion_matrix (
    stat_date STRING COMMENT '统计日期',
    actual_label STRING COMMENT '实际类别',
    predicted_label STRING COMMENT '预测类别',
    count BIGINT COMMENT '数量',
    percentage DOUBLE COMMENT '百分比'
)
COMMENT '类别混淆矩阵表(ADS层)'
STORED AS PARQUET;

-- 实时监控指标表
CREATE TABLE IF NOT EXISTS ads_realtime_metrics (
    window_start TIMESTAMP COMMENT '窗口开始时间',
    window_end TIMESTAMP COMMENT '窗口结束时间',
    total_count BIGINT COMMENT '总处理数',
    accuracy DOUBLE COMMENT '准确率',
    avg_latency_ms DOUBLE COMMENT '平均延迟',
    throughput DOUBLE COMMENT '吞吐量(条/秒)',
    update_time TIMESTAMP COMMENT '更新时间'
)
COMMENT '实时监控指标表'
STORED AS PARQUET;

-- 热门关键词表
CREATE TABLE IF NOT EXISTS ads_hot_keywords (
    stat_date STRING COMMENT '统计日期',
    category STRING COMMENT '新闻类别',
    keyword STRING COMMENT '关键词',
    frequency BIGINT COMMENT '出现频率',
    tf_idf_score DOUBLE COMMENT 'TF-IDF得分'
)
COMMENT '热门关键词表'
PARTITIONED BY (dt STRING)
STORED AS PARQUET;

-- 文本长度分布表
CREATE TABLE IF NOT EXISTS ads_text_length_distribution (
    stat_date STRING COMMENT '统计日期',
    category STRING COMMENT '新闻类别',
    length_bucket STRING COMMENT '长度区间',
    count BIGINT COMMENT '数量',
    percentage DOUBLE COMMENT '百分比'
)
COMMENT '文本长度分布表'
STORED AS PARQUET;

-- ============================================================
-- 5. 维度表 (DIM)
-- ============================================================

-- 类别维度表
CREATE TABLE IF NOT EXISTS dim_category (
    category_id INT COMMENT '类别ID',
    category_name STRING COMMENT '类别名称',
    category_name_en STRING COMMENT '类别英文名',
    description STRING COMMENT '描述'
)
COMMENT '类别维度表'
STORED AS PARQUET;

-- 初始化类别维度数据
INSERT OVERWRITE TABLE dim_category VALUES
    (0, '体育', 'sports', '体育新闻'),
    (1, '财经', 'finance', '财经新闻'),
    (2, '房产', 'realestate', '房产新闻'),
    (3, '家居', 'home', '家居新闻'),
    (4, '教育', 'education', '教育新闻'),
    (5, '科技', 'technology', '科技新闻'),
    (6, '时尚', 'fashion', '时尚新闻'),
    (7, '时政', 'politics', '时政新闻'),
    (8, '游戏', 'game', '游戏新闻'),
    (9, '娱乐', 'entertainment', '娱乐新闻');

-- ============================================================
-- 常用统计SQL
-- ============================================================

-- 示例1: 每日分类准确率统计
-- INSERT OVERWRITE TABLE dws_category_stats_daily PARTITION (dt='${date}')
-- SELECT
--     '${date}' as stat_date,
--     predicted_label as category,
--     COUNT(*) as total_count,
--     SUM(CASE WHEN is_correct THEN 1 ELSE 0 END) as correct_count,
--     AVG(CASE WHEN is_correct THEN 1.0 ELSE 0.0 END) as accuracy,
--     AVG(confidence) as avg_confidence,
--     AVG(process_time_ms) as avg_process_time,
--     MIN(confidence) as min_confidence,
--     MAX(confidence) as max_confidence
-- FROM dwd_classification_detail
-- WHERE dt = '${date}'
-- GROUP BY predicted_label;

-- 示例2: 混淆矩阵计算
-- INSERT OVERWRITE TABLE ads_confusion_matrix
-- SELECT
--     '${date}' as stat_date,
--     actual_label,
--     predicted_label,
--     COUNT(*) as count,
--     COUNT(*) * 100.0 / SUM(COUNT(*)) OVER (PARTITION BY actual_label) as percentage
-- FROM dwd_classification_detail
-- WHERE dt = '${date}'
-- GROUP BY actual_label, predicted_label;
