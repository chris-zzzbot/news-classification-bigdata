/**
 * 主程序 - 实时数据处理和WebSocket连接
 */

const API_BASE = 'http://localhost:8000/api';
const WS_URL = 'ws://localhost:8000/api/realtime/ws';

// 全局状态
let ws = null;
let isStreaming = false;
// 14个类别 - 与后端 ModelConfig.CATEGORIES 保持一致
let categories = ['财经', '彩票', '房产', '股票', '家居', '教育', '科技', '社会', '时尚', '时政', '体育', '星座', '游戏', '娱乐'];
let eventCount = 0;
let trendData = { times: [], counts: [], accuracies: [] };
// 各类别统计 (用于计算准确率)
let categoryStats = {};

// 页面加载完成后初始化
document.addEventListener('DOMContentLoaded', () => {
    initCharts();
    initCategoryCounters();
    updateTime();
    connectWebSocket();
});

/**
 * 更新系统时间
 */
function updateTime() {
    const timeEl = document.getElementById('systemTime');
    const update = () => {
        const now = new Date();
        timeEl.textContent = now.toLocaleString('zh-CN', {
            year: 'numeric', month: '2-digit', day: '2-digit',
            hour: '2-digit', minute: '2-digit', second: '2-digit', hour12: false
        });
    };
    update();
    setInterval(update, 1000);
}

/**
 * 初始化类别计数器
 */
function initCategoryCounters() {
    const container = document.getElementById('categoryCounters');
    container.innerHTML = categories.map(cat => `
        <div class="counter-item">
            <span class="counter-name">${cat}</span>
            <span class="counter-value" id="counter-${cat}">0</span>
        </div>
    `).join('');
}

/**
 * 连接WebSocket
 */
function connectWebSocket() {
    updateWsStatus('connecting');

    ws = new WebSocket(WS_URL);

    ws.onopen = () => {
        updateWsStatus('connected');
    };

    ws.onmessage = (event) => {
        try {
            const msg = JSON.parse(event.data);
            handleWebSocketMessage(msg);
        } catch (e) {
            console.error('消息解析失败:', e);
        }
    };

    ws.onclose = () => {
        updateWsStatus('disconnected');
        // 5秒后重连
        setTimeout(connectWebSocket, 5000);
    };

    ws.onerror = (error) => {
        console.error('WebSocket错误:', error);
        updateWsStatus('error');
    };
}

/**
 * 更新WebSocket状态
 */
function updateWsStatus(status) {
    const indicator = document.getElementById('wsStatus');
    const text = document.getElementById('wsStatusText');
    const wsBar = document.getElementById('wsBar');
    const wsValue = document.getElementById('wsValue');

    indicator.className = 'status-indicator';

    switch (status) {
        case 'connected':
            indicator.classList.add('connected');
            text.textContent = '已连接';
            wsBar.style.width = '100%';
            wsValue.textContent = '正常';
            break;
        case 'connecting':
            text.textContent = '连接中...';
            wsBar.style.width = '50%';
            wsValue.textContent = '连接中';
            break;
        case 'disconnected':
            text.textContent = '已断开';
            wsBar.style.width = '0%';
            wsValue.textContent = '断开';
            break;
        case 'error':
            text.textContent = '连接错误';
            wsBar.style.width = '0%';
            wsValue.textContent = '错误';
            break;
    }
}

/**
 * 处理WebSocket消息
 */
function handleWebSocketMessage(msg) {
    switch (msg.type) {
        case 'init':
            // 初始化数据
            if (msg.data.categories) {
                categories = msg.data.categories;
            }
            if (msg.data.stats) {
                updateStats(msg.data.stats);
            }
            isStreaming = msg.data.stream_status?.is_running || false;
            updateStreamStatus(isStreaming);
            break;

        case 'news_event':
            // 新闻分类事件
            handleNewsEvent(msg.event, msg.stats);
            break;

        case 'stats_update':
            // 统计更新
            updateStats(msg.data);
            break;

        case 'heartbeat':
            // 心跳
            break;
    }
}

/**
 * 处理新闻事件
 */
function handleNewsEvent(event, stats) {
    try {
        eventCount++;

        // 更新统计
        if (stats) {
            updateStats(stats);
        }

        // 更新当前结果显示
        if (event) {
            updateCurrentResult(event);
            addEventToList(event);
        }

        // 更新类别计数器
        if (stats && stats.category_counts) {
            updateCategoryCounter(event?.predicted, stats.category_counts);
        }

        // 更新各类别准确率
        if (stats) {
            updateCategoryAccuracy(stats);
        }

        // 更新图表
        if (event && stats) {
            updateChartsRealtime(event, stats);
        }

        // 更新事件计数
        document.getElementById('eventCount').textContent = eventCount;
    } catch (error) {
        console.error('处理事件失败:', error, event, stats);
    }
}

/**
 * 更新各类别准确率
 */
function updateCategoryAccuracy(stats) {
    try {
        const categoryAccuracy = {};
        const counts = stats.category_counts || {};
        const correct = stats.category_correct || {};

        for (const cat of categories) {
            const total = counts[cat] || 0;
            const corr = correct[cat] || 0;
            const acc = total > 0 ? (corr / total * 100) : 0;
            categoryAccuracy[cat] = {
                total: total,
                correct: corr,
                accuracy: Math.round(acc * 10) / 10
            };
        }

        // 更新准确率条形图
        if (typeof updateAccuracyBarChart === 'function') {
            updateAccuracyBarChart(categoryAccuracy);
        }
    } catch (error) {
        console.error('更新准确率失败:', error);
    }
}

/**
 * 更新统计数据
 */
function updateStats(stats) {
    // 更新概览数据
    animateValue('totalProcessed', stats.total_processed || 0);
    animateValue('correctCount', stats.correct_count || 0);
    document.getElementById('accuracy').textContent = (stats.accuracy || 0) + '%';
    document.getElementById('processingRate').textContent = (stats.processing_rate || 0).toFixed(1) + '/s';

    // 更新仪表盘
    updateGaugeValue(stats.processing_rate || 0);

    // 更新类别分布饼图
    if (stats.category_counts) {
        updateCategoryPieChart(stats.category_counts);
    }
}

/**
 * 数值动画
 */
function animateValue(elementId, newValue) {
    const el = document.getElementById(elementId);
    const oldValue = parseInt(el.textContent.replace(/,/g, '')) || 0;

    if (oldValue !== newValue) {
        el.textContent = formatNumber(newValue);
        // 添加更新动画
        el.parentElement.classList.add('updated');
        setTimeout(() => el.parentElement.classList.remove('updated'), 500);
    }
}

/**
 * 更新当前结果
 */
function updateCurrentResult(event) {
    try {
        document.getElementById('currentContent').textContent = event.content || '无内容';
        document.getElementById('actualLabel').textContent = event.actual || '-';
        document.getElementById('predictedLabel').textContent = event.predicted || '-';

        const statusEl = document.getElementById('resultStatus');
        statusEl.textContent = event.correct ? '正确' : '错误';
        statusEl.className = 'label-item result-status ' + (event.correct ? 'correct' : 'wrong');

        const confidence = event.confidence || 0;
        document.getElementById('confidenceValue').textContent =
            (confidence * 100).toFixed(1) + '%';

        // 更新延迟显示
        const latency = event.process_time_ms || Math.random() * 50;
        updateLatency(latency);
    } catch (error) {
        console.error('更新当前结果失败:', error);
    }
}

/**
 * 更新延迟显示
 */
function updateLatency(ms) {
    const bar = document.getElementById('latencyBar');
    const value = document.getElementById('latencyValue');
    const percentage = Math.min(ms / 100 * 100, 100);

    bar.style.width = percentage + '%';
    bar.className = 'metric-fill ' + (percentage < 30 ? 'low' : percentage < 60 ? 'medium' : 'high');
    value.textContent = ms.toFixed(0) + 'ms';
}

/**
 * 添加事件到列表
 */
function addEventToList(event) {
    const list = document.getElementById('eventList');

    // 移除占位符
    const placeholder = list.querySelector('.event-placeholder');
    if (placeholder) placeholder.remove();

    // 创建事件元素
    const item = document.createElement('div');
    item.className = 'event-item ' + (event.correct ? 'correct' : 'wrong');
    item.innerHTML = `
        <div class="event-content">${event.content}</div>
        <div class="event-labels">
            <span class="event-label">${event.actual}</span>
            <span class="event-label predicted">${event.predicted}</span>
        </div>
        <span class="event-result">${event.correct ? '✓' : '✗'}</span>
    `;

    // 插入到列表顶部
    list.insertBefore(item, list.firstChild);

    // 限制列表长度
    while (list.children.length > 15) {
        list.removeChild(list.lastChild);
    }
}

/**
 * 更新类别计数器
 */
function updateCategoryCounter(category, counts) {
    for (const cat of categories) {
        const el = document.getElementById('counter-' + cat);
        if (el) {
            el.textContent = counts[cat] || 0;
        }
    }
}

/**
 * 实时更新图表
 */
function updateChartsRealtime(event, stats) {
    // 更新趋势数据
    const now = new Date();
    const timeStr = now.toTimeString().slice(0, 5);

    // 保留最近30个点
    if (trendData.times.length >= 30) {
        trendData.times.shift();
        trendData.counts.shift();
        trendData.accuracies.shift();
    }

    trendData.times.push(timeStr);
    trendData.counts.push(stats.total_processed);
    trendData.accuracies.push(stats.accuracy);

    // 更新趋势图
    updateTrendChart();
}

/**
 * 启动流处理
 */
async function startStream() {
    const source = document.getElementById('dataSource').value;
    const interval = parseFloat(document.getElementById('streamInterval').value);

    try {
        const response = await fetch(`${API_BASE}/realtime/start-stream?source=${source}&interval=${interval}`, {
            method: 'POST'
        });
        const result = await response.json();

        if (result.code === 0) {
            isStreaming = true;
            updateStreamStatus(true);
            // 清空事件列表
            document.getElementById('eventList').innerHTML = '<div class="event-placeholder">正在加载...</div>';
            eventCount = 0;
            trendData = { times: [], counts: [], accuracies: [] };
        } else {
            alert(result.message || '启动失败');
        }
    } catch (error) {
        console.error('启动流处理失败:', error);
        alert('启动失败，请确保API服务已启动');
    }
}

/**
 * 停止流处理
 */
async function stopStream() {
    try {
        await fetch(`${API_BASE}/realtime/stop-stream`, { method: 'POST' });
        isStreaming = false;
        updateStreamStatus(false);
    } catch (error) {
        console.error('停止流处理失败:', error);
    }
}

/**
 * 更新流状态显示
 */
function updateStreamStatus(running) {
    const dot = document.getElementById('streamStatusDot');
    const text = document.getElementById('streamStatusText');
    const startBtn = document.getElementById('startBtn');
    const stopBtn = document.getElementById('stopBtn');

    if (running) {
        dot.className = 'status-dot running';
        text.textContent = '运行中';
        startBtn.disabled = true;
        stopBtn.disabled = false;
    } else {
        dot.className = 'status-dot';
        text.textContent = '未启动';
        startBtn.disabled = false;
        stopBtn.disabled = true;
    }
}

/**
 * 格式化数字
 */
function formatNumber(num) {
    return num.toString().replace(/\B(?=(\d{3})+(?!\d))/g, ',');
}
