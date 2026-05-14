/**
 * 图表配置和渲染 - 支持实时更新
 */

// 图表实例
let charts = {
    categoryPie: null,
    accuracyBar: null,
    trendLine: null,
    gauge: null
};

// 颜色配置 (14个类别)
const colors = [
    '#00d4ff', '#00ff88', '#ff9800', '#ff4757', '#9c88ff',
    '#ffc048', '#00cec9', '#fd79a8', '#a29bfe', '#74b9ff',
    '#55efc4', '#fdcb6e', '#e17055', '#6c5ce7'
];

/**
 * 初始化所有图表
 */
function initCharts() {
    try {
        initCategoryPieChart();
        initAccuracyBarChart();
        initTrendLineChart();
        initGaugeChart();
    } catch (error) {
        console.error('初始化图表失败:', error);
    }
}

/**
 * 类别分布饼图
 */
function initCategoryPieChart() {
    const chartDom = document.getElementById('categoryPieChart');
    if (!chartDom) return;

    charts.categoryPie = echarts.init(chartDom);

    const option = {
        tooltip: {
            trigger: 'item',
            formatter: '{b}: {c} ({d}%)'
        },
        legend: {
            type: 'scroll',
            orient: 'vertical',
            right: 5,
            top: 20,
            bottom: 20,
            textStyle: { color: '#b2bac2', fontSize: 10 }
        },
        series: [{
            name: '类别分布',
            type: 'pie',
            radius: ['35%', '65%'],
            center: ['35%', '50%'],
            avoidLabelOverlap: false,
            itemStyle: {
                borderRadius: 4,
                borderColor: '#132f4c',
                borderWidth: 2
            },
            label: { show: false },
            emphasis: {
                label: {
                    show: true,
                    fontSize: 12,
                    fontWeight: 'bold'
                }
            },
            labelLine: { show: false },
            data: categories.map((cat, i) => ({
                name: cat,
                value: 0,
                itemStyle: { color: colors[i] }
            }))
        }]
    };

    charts.categoryPie.setOption(option);
}

/**
 * 更新饼图数据
 */
function updateCategoryPieChart(categoryCounts) {
    if (!charts.categoryPie || !categoryCounts) return;

    try {
        const data = categories.map((cat, i) => ({
            name: cat,
            value: categoryCounts[cat] || 0,
            itemStyle: { color: colors[i % colors.length] }
        }));

        charts.categoryPie.setOption({
            series: [{ data: data }]
        });
    } catch (error) {
        console.error('更新饼图失败:', error);
    }
}

/**
 * 准确率条形图
 */
function initAccuracyBarChart() {
    const chartDom = document.getElementById('accuracyBarChart');
    if (!chartDom) return;

    charts.accuracyBar = echarts.init(chartDom);

    const option = {
        tooltip: {
            trigger: 'axis',
            axisPointer: { type: 'shadow' },
            formatter: '{b}: {c}%'
        },
        grid: {
            left: '3%',
            right: '4%',
            bottom: '3%',
            top: '10%',
            containLabel: true
        },
        xAxis: {
            type: 'value',
            max: 100,
            axisLabel: {
                formatter: '{value}%',
                color: '#b2bac2',
                fontSize: 10
            },
            splitLine: { lineStyle: { color: '#1e4976' } }
        },
        yAxis: {
            type: 'category',
            data: categories,
            axisLabel: { color: '#b2bac2', fontSize: 10 },
            axisLine: { lineStyle: { color: '#1e4976' } }
        },
        series: [{
            type: 'bar',
            data: categories.map((_, i) => ({
                value: 0,
                itemStyle: {
                    color: new echarts.graphic.LinearGradient(0, 0, 1, 0, [
                        { offset: 0, color: colors[i] },
                        { offset: 1, color: colors[(i + 1) % colors.length] }
                    ])
                }
            })),
            barWidth: '50%',
            label: {
                show: true,
                position: 'right',
                formatter: '{c}%',
                color: '#00d4ff',
                fontSize: 9
            }
        }]
    };

    charts.accuracyBar.setOption(option);
}

/**
 * 更新准确率条形图
 */
function updateAccuracyBarChart(categoryAccuracy) {
    if (!charts.accuracyBar || !categoryAccuracy) return;

    try {
        // 直接构建数据数组
        const data = [];
        for (let i = 0; i < categories.length; i++) {
            const cat = categories[i];
            const acc = categoryAccuracy[cat] ? categoryAccuracy[cat].accuracy : 0;
            data.push({
                value: acc,
                itemStyle: {
                    color: colors[i % colors.length]
                }
            });
        }

        // 更新图表
        charts.accuracyBar.setOption({
            yAxis: { data: categories },
            series: [{ data: data }]
        });
    } catch (error) {
        console.error('更新准确率图表失败:', error);
    }
}

/**
 * 趋势折线图
 */
function initTrendLineChart() {
    const chartDom = document.getElementById('trendLineChart');
    if (!chartDom) return;

    charts.trendLine = echarts.init(chartDom);

    const option = {
        tooltip: {
            trigger: 'axis',
            axisPointer: { type: 'cross' }
        },
        legend: {
            data: ['累计处理', '准确率'],
            textStyle: { color: '#b2bac2', fontSize: 11 },
            top: 0
        },
        grid: {
            left: '3%',
            right: '4%',
            bottom: '3%',
            top: '15%',
            containLabel: true
        },
        xAxis: {
            type: 'category',
            boundaryGap: false,
            data: [],
            axisLabel: { color: '#b2bac2', fontSize: 9 },
            axisLine: { lineStyle: { color: '#1e4976' } }
        },
        yAxis: [
            {
                type: 'value',
                name: '处理量',
                nameTextStyle: { color: '#b2bac2', fontSize: 10 },
                axisLabel: { color: '#b2bac2', fontSize: 9 },
                splitLine: { lineStyle: { color: '#1e4976' } }
            },
            {
                type: 'value',
                name: '准确率%',
                min: 0,
                max: 100,
                nameTextStyle: { color: '#b2bac2', fontSize: 10 },
                axisLabel: { color: '#b2bac2', fontSize: 9, formatter: '{value}%' },
                splitLine: { show: false }
            }
        ],
        series: [
            {
                name: '累计处理',
                type: 'line',
                smooth: true,
                data: [],
                itemStyle: { color: '#00d4ff' },
                areaStyle: {
                    color: new echarts.graphic.LinearGradient(0, 0, 0, 1, [
                        { offset: 0, color: 'rgba(0, 212, 255, 0.3)' },
                        { offset: 1, color: 'rgba(0, 212, 255, 0.05)' }
                    ])
                }
            },
            {
                name: '准确率',
                type: 'line',
                smooth: true,
                yAxisIndex: 1,
                data: [],
                itemStyle: { color: '#00ff88' }
            }
        ]
    };

    charts.trendLine.setOption(option);
}

/**
 * 更新趋势图
 */
function updateTrendChart() {
    if (!charts.trendLine || !trendData) return;

    charts.trendLine.setOption({
        xAxis: { data: trendData.times },
        series: [
            { data: trendData.counts },
            { data: trendData.accuracies }
        ]
    });
}

/**
 * 速率仪表盘
 */
function initGaugeChart() {
    const chartDom = document.getElementById('gaugeChart');
    if (!chartDom) return;

    charts.gauge = echarts.init(chartDom);

    const option = {
        series: [{
            type: 'gauge',
            startAngle: 200,
            endAngle: -20,
            min: 0,
            max: 10,
            splitNumber: 5,
            itemStyle: {
                color: new echarts.graphic.LinearGradient(0, 0, 1, 0, [
                    { offset: 0, color: '#00d4ff' },
                    { offset: 0.5, color: '#00ff88' },
                    { offset: 1, color: '#ff9800' }
                ])
            },
            progress: {
                show: true,
                width: 12
            },
            pointer: { show: false },
            axisLine: {
                lineStyle: {
                    width: 12,
                    color: [[1, '#1e4976']]
                }
            },
            axisTick: {
                distance: -20,
                splitNumber: 5,
                lineStyle: { color: '#b2bac2', width: 1 }
            },
            splitLine: {
                distance: -25,
                length: 8,
                lineStyle: { color: '#b2bac2', width: 2 }
            },
            axisLabel: {
                distance: -10,
                color: '#b2bac2',
                fontSize: 9
            },
            anchor: { show: false },
            title: { show: false },
            detail: {
                valueAnimation: true,
                width: '60%',
                lineHeight: 30,
                borderRadius: 8,
                offsetCenter: [0, '0%'],
                fontSize: 20,
                fontWeight: 'bold',
                formatter: '{value} /s',
                color: '#00d4ff'
            },
            data: [{ value: 0 }]
        }]
    };

    charts.gauge.setOption(option);
}

/**
 * 更新仪表盘数值
 */
function updateGaugeValue(value) {
    if (!charts.gauge) return;

    // 动态调整最大值
    const maxValue = Math.max(10, Math.ceil(value * 1.5));

    charts.gauge.setOption({
        series: [{
            max: maxValue,
            data: [{ value: value.toFixed(1) }]
        }]
    });
}

/**
 * 窗口大小改变时重绘图表
 */
window.addEventListener('resize', () => {
    Object.values(charts).forEach(chart => {
        if (chart) chart.resize();
    });
});
