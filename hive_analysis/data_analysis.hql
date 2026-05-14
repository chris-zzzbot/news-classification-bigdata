-- Hive数据分析SQL
-- 新闻分类数据分析

USE news_classification;

-- ==================== 基础统计 ====================

-- 1. 各类别新闻数量统计
SELECT
    label AS category,
    COUNT(*) AS count,
    ROUND(COUNT(*) * 100.0 / SUM(COUNT(*)) OVER(), 2) AS percentage
FROM news_raw
GROUP BY label
ORDER BY count DESC;

-- 2. 分类准确率统计
SELECT
    original_label AS category,
    COUNT(*) AS total,
    SUM(CASE WHEN is_correct THEN 1 ELSE 0 END) AS correct,
    ROUND(SUM(CASE WHEN is_correct THEN 1 ELSE 0 END) * 100.0 / COUNT(*), 2) AS accuracy
FROM news_classified
GROUP BY original_label
ORDER BY accuracy DESC;

-- 3. 整体准确率
SELECT
    COUNT(*) AS total,
    SUM(CASE WHEN is_correct THEN 1 ELSE 0 END) AS correct,
    ROUND(SUM(CASE WHEN is_correct THEN 1 ELSE 0 END) * 100.0 / COUNT(*), 2) AS overall_accuracy
FROM news_classified;

-- ==================== 时间维度分析 ====================

-- 4. 按天统计各类别数量
INSERT OVERWRITE TABLE category_stats_daily PARTITION(dt)
SELECT
    TO_DATE(create_time) AS stat_date,
    label AS category,
    COUNT(*) AS total_count,
    0 AS correct_count,
    0.0 AS accuracy,
    TO_DATE(create_time) AS dt
FROM news_raw
GROUP BY TO_DATE(create_time), label;

-- 5. 按小时统计趋势
INSERT OVERWRITE TABLE category_stats_hourly PARTITION(dt, hour)
SELECT
    DATE_FORMAT(create_time, 'yyyy-MM-dd HH:00:00') AS stat_hour,
    label AS category,
    COUNT(*) AS count,
    TO_DATE(create_time) AS dt,
    HOUR(create_time) AS hour
FROM news_raw
GROUP BY DATE_FORMAT(create_time, 'yyyy-MM-dd HH:00:00'), label, TO_DATE(create_time), HOUR(create_time);

-- ==================== 文本分析 ====================

-- 6. 文本长度统计
INSERT OVERWRITE TABLE text_length_stats
SELECT
    label AS category,
    AVG(LENGTH(content)) AS avg_length,
    MAX(LENGTH(content)) AS max_length,
    MIN(LENGTH(content)) AS min_length,
    COUNT(*) AS total_count
FROM news_raw
GROUP BY label;

-- 7. 文本长度分布
SELECT
    label AS category,
    CASE
        WHEN LENGTH(content) < 100 THEN '0-100'
        WHEN LENGTH(content) < 500 THEN '100-500'
        WHEN LENGTH(content) < 1000 THEN '500-1000'
        WHEN LENGTH(content) < 2000 THEN '1000-2000'
        ELSE '2000+'
    END AS length_range,
    COUNT(*) AS count
FROM news_raw
GROUP BY label,
    CASE
        WHEN LENGTH(content) < 100 THEN '0-100'
        WHEN LENGTH(content) < 500 THEN '100-500'
        WHEN LENGTH(content) < 1000 THEN '500-1000'
        WHEN LENGTH(content) < 2000 THEN '1000-2000'
        ELSE '2000+'
    END
ORDER BY category, length_range;

-- ==================== 混淆矩阵分析 ====================

-- 8. 生成混淆矩阵
SELECT
    original_label,
    predicted_label,
    COUNT(*) AS count
FROM news_classified
GROUP BY original_label, predicted_label
ORDER BY original_label, predicted_label;

-- 9. 错误分类分析
SELECT
    original_label,
    predicted_label,
    COUNT(*) AS error_count
FROM news_classified
WHERE is_correct = FALSE
GROUP BY original_label, predicted_label
ORDER BY error_count DESC
LIMIT 20;

-- ==================== 置信度分析 ====================

-- 10. 按置信度区间统计准确率
SELECT
    CASE
        WHEN confidence >= 0.9 THEN '0.9-1.0'
        WHEN confidence >= 0.8 THEN '0.8-0.9'
        WHEN confidence >= 0.7 THEN '0.7-0.8'
        WHEN confidence >= 0.6 THEN '0.6-0.7'
        ELSE '0-0.6'
    END AS confidence_range,
    COUNT(*) AS total,
    SUM(CASE WHEN is_correct THEN 1 ELSE 0 END) AS correct,
    ROUND(SUM(CASE WHEN is_correct THEN 1 ELSE 0 END) * 100.0 / COUNT(*), 2) AS accuracy
FROM news_classified
GROUP BY
    CASE
        WHEN confidence >= 0.9 THEN '0.9-1.0'
        WHEN confidence >= 0.8 THEN '0.8-0.9'
        WHEN confidence >= 0.7 THEN '0.7-0.8'
        WHEN confidence >= 0.6 THEN '0.6-0.7'
        ELSE '0-0.6'
    END
ORDER BY confidence_range DESC;

-- ==================== 实时数据分析视图 ====================

-- 11. 最近1小时分类统计
SELECT
    predicted_label AS category,
    COUNT(*) AS count,
    ROUND(AVG(confidence), 4) AS avg_confidence
FROM news_classified
WHERE process_time >= DATE_SUB(CURRENT_TIMESTAMP(), INTERVAL 1 HOUR)
GROUP BY predicted_label
ORDER BY count DESC;

-- 12. 最近24小时趋势
SELECT
    DATE_FORMAT(process_time, 'yyyy-MM-dd HH:00:00') AS hour,
    predicted_label AS category,
    COUNT(*) AS count
FROM news_classified
WHERE process_time >= DATE_SUB(CURRENT_TIMESTAMP(), INTERVAL 24 HOUR)
GROUP BY DATE_FORMAT(process_time, 'yyyy-MM-dd HH:00:00'), predicted_label
ORDER BY hour, category;
