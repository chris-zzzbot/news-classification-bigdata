-- PostgreSQL初始化脚本
-- 创建业务数据库和初始化表结构

-- 创建业务数据库
CREATE DATABASE news_classification;

-- 连接到业务数据库
\c news_classification;

-- ============================================================
-- 分类结果表
-- ============================================================
CREATE TABLE IF NOT EXISTS classification_results (
    id SERIAL PRIMARY KEY,
    content TEXT NOT NULL,
    actual_label VARCHAR(50),
    predicted_label VARCHAR(50) NOT NULL,
    confidence FLOAT,
    probabilities JSONB,
    is_correct BOOLEAN,
    process_time_ms FLOAT,
    created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
    batch_id VARCHAR(100)
);

-- 创建索引
CREATE INDEX idx_results_created_at ON classification_results(created_at);
CREATE INDEX idx_results_batch_id ON classification_results(batch_id);
CREATE INDEX idx_results_predicted ON classification_results(predicted_label);
CREATE INDEX idx_results_actual ON classification_results(actual_label);
CREATE INDEX idx_results_is_correct ON classification_results(is_correct);

-- ============================================================
-- 每日统计表
-- ============================================================
CREATE TABLE IF NOT EXISTS daily_statistics (
    id SERIAL PRIMARY KEY,
    stat_date DATE NOT NULL,
    category VARCHAR(50) NOT NULL,
    total_count INTEGER DEFAULT 0,
    correct_count INTEGER DEFAULT 0,
    accuracy FLOAT,
    avg_confidence FLOAT,
    avg_process_time FLOAT,
    updated_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
    UNIQUE(stat_date, category)
);

CREATE INDEX idx_daily_stats_date ON daily_statistics(stat_date);
CREATE INDEX idx_daily_stats_category ON daily_statistics(category);

-- ============================================================
-- 批次信息表
-- ============================================================
CREATE TABLE IF NOT EXISTS batch_info (
    id SERIAL PRIMARY KEY,
    batch_id VARCHAR(100) UNIQUE NOT NULL,
    source VARCHAR(50),
    total_records INTEGER,
    correct_records INTEGER,
    accuracy FLOAT,
    start_time TIMESTAMP,
    end_time TIMESTAMP,
    duration_seconds FLOAT,
    status VARCHAR(20) DEFAULT 'running',
    created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP
);

CREATE INDEX idx_batch_status ON batch_info(status);
CREATE INDEX idx_batch_created ON batch_info(created_at);

-- ============================================================
-- 模型信息表
-- ============================================================
CREATE TABLE IF NOT EXISTS model_info (
    id SERIAL PRIMARY KEY,
    model_name VARCHAR(100) NOT NULL,
    model_type VARCHAR(50),
    version VARCHAR(50),
    accuracy FLOAT,
    train_samples INTEGER,
    val_accuracy FLOAT,
    test_accuracy FLOAT,
    parameters JSONB,
    file_path VARCHAR(500),
    is_active BOOLEAN DEFAULT false,
    created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP
);

-- ============================================================
-- 类别维度表
-- ============================================================
CREATE TABLE IF NOT EXISTS dim_category (
    id SERIAL PRIMARY KEY,
    category_id INTEGER UNIQUE NOT NULL,
    category_name VARCHAR(50) NOT NULL,
    category_name_en VARCHAR(50),
    description TEXT
);

-- 插入类别数据
INSERT INTO dim_category (category_id, category_name, category_name_en, description) VALUES
    (0, '体育', 'sports', '体育新闻'),
    (1, '财经', 'finance', '财经新闻'),
    (2, '房产', 'realestate', '房产新闻'),
    (3, '家居', 'home', '家居新闻'),
    (4, '教育', 'education', '教育新闻'),
    (5, '科技', 'technology', '科技新闻'),
    (6, '时尚', 'fashion', '时尚新闻'),
    (7, '时政', 'politics', '时政新闻'),
    (8, '游戏', 'game', '游戏新闻'),
    (9, '娱乐', 'entertainment', '娱乐新闻')
ON CONFLICT (category_id) DO NOTHING;

-- ============================================================
-- 常用视图
-- ============================================================

-- 每日分类汇总视图
CREATE OR REPLACE VIEW v_daily_summary AS
SELECT
    DATE(created_at) as stat_date,
    predicted_label,
    COUNT(*) as total_count,
    SUM(CASE WHEN is_correct THEN 1 ELSE 0 END) as correct_count,
    ROUND(AVG(CASE WHEN is_correct THEN 1.0 ELSE 0.0 END) * 100, 2) as accuracy,
    ROUND(AVG(confidence)::numeric, 4) as avg_confidence,
    ROUND(AVG(process_time_ms)::numeric, 2) as avg_process_time
FROM classification_results
GROUP BY DATE(created_at), predicted_label
ORDER BY stat_date DESC, total_count DESC;

-- 混淆矩阵视图
CREATE OR REPLACE VIEW v_confusion_matrix AS
SELECT
    actual_label,
    predicted_label,
    COUNT(*) as count,
    ROUND(COUNT(*) * 100.0 / SUM(COUNT(*)) OVER (PARTITION BY actual_label), 2) as percentage
FROM classification_results
WHERE actual_label IS NOT NULL
GROUP BY actual_label, predicted_label
ORDER BY actual_label, count DESC;

-- 最近处理结果视图
CREATE OR REPLACE VIEW v_recent_results AS
SELECT
    id,
    LEFT(content, 100) as content_preview,
    actual_label,
    predicted_label,
    ROUND(confidence::numeric, 4) as confidence,
    is_correct,
    process_time_ms,
    created_at,
    batch_id
FROM classification_results
ORDER BY created_at DESC
LIMIT 100;

-- ============================================================
-- 授权
-- ============================================================
GRANT ALL PRIVILEGES ON ALL TABLES IN SCHEMA public TO postgres;
GRANT ALL PRIVILEGES ON ALL SEQUENCES IN SCHEMA public TO postgres;

-- 打印完成信息
DO $$
BEGIN
    RAISE NOTICE 'PostgreSQL初始化完成!';
    RAISE NOTICE '数据库: news_classification';
    RAISE NOTICE '表: classification_results, daily_statistics, batch_info, model_info, dim_category';
END $$;
