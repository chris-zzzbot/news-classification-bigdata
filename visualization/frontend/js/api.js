/**
 * API接口封装
 */

const API_BASE_URL = 'http://localhost:8000/api';

const api = {
    /**
     * 单条新闻分类
     */
    async classifyNews(content, returnProba = true) {
        const response = await fetch(`${API_BASE_URL}/classify/single`, {
            method: 'POST',
            headers: {
                'Content-Type': 'application/json',
            },
            body: JSON.stringify({
                content: content,
                return_proba: returnProba
            })
        });
        return response.json();
    },

    /**
     * 获取所有类别
     */
    async getCategories() {
        const response = await fetch(`${API_BASE_URL}/classify/categories`);
        return response.json();
    },

    /**
     * 获取总体统计
     */
    async getOverview() {
        const response = await fetch(`${API_BASE_URL}/stats/overview`);
        return response.json();
    },

    /**
     * 获取类别分布
     */
    async getCategoryDistribution() {
        const response = await fetch(`${API_BASE_URL}/stats/category-distribution`);
        return response.json();
    },

    /**
     * 获取准确率统计
     */
    async getAccuracy() {
        const response = await fetch(`${API_BASE_URL}/stats/accuracy`);
        return response.json();
    },

    /**
     * 获取小时趋势
     */
    async getHourlyTrend(hours = 24) {
        const response = await fetch(`${API_BASE_URL}/stats/hourly-trend?hours=${hours}`);
        return response.json();
    },

    /**
     * 获取混淆矩阵
     */
    async getConfusionMatrix() {
        const response = await fetch(`${API_BASE_URL}/stats/confusion-matrix`);
        return response.json();
    },

    /**
     * 获取实时统计
     */
    async getCurrentStats() {
        const response = await fetch(`${API_BASE_URL}/realtime/current`);
        return response.json();
    },

    /**
     * 获取最近处理的新闻
     */
    async getRecentNews(limit = 10) {
        const response = await fetch(`${API_BASE_URL}/realtime/recent-news?limit=${limit}`);
        return response.json();
    },

    /**
     * 获取系统指标
     */
    async getMetrics() {
        const response = await fetch(`${API_BASE_URL}/realtime/metrics`);
        return response.json();
    },

    /**
     * 获取每日统计
     */
    async getDailyStats(days = 7) {
        const response = await fetch(`${API_BASE_URL}/stats/daily-stats?days=${days}`);
        return response.json();
    }
};

/**
 * WebSocket连接管理
 */
class RealtimeConnection {
    constructor(onMessage) {
        this.ws = null;
        this.onMessage = onMessage;
        this.reconnectInterval = 5000;
    }

    connect() {
        const wsUrl = `ws://localhost:8000/api/realtime/ws`;
        this.ws = new WebSocket(wsUrl);

        this.ws.onopen = () => {
            console.log('WebSocket连接已建立');
        };

        this.ws.onmessage = (event) => {
            const data = JSON.parse(event.data);
            if (this.onMessage) {
                this.onMessage(data);
            }
        };

        this.ws.onclose = () => {
            console.log('WebSocket连接已关闭，尝试重连...');
            setTimeout(() => this.connect(), this.reconnectInterval);
        };

        this.ws.onerror = (error) => {
            console.error('WebSocket错误:', error);
        };
    }

    disconnect() {
        if (this.ws) {
            this.ws.close();
        }
    }
}
