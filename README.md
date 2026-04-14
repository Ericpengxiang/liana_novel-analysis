# 基于Spark的小说网站数据分析与可视化系统

**作者：李安娜**  
**指导教师：杨华**  
**学校：湖南科技职业学院 人工智能学院**  
**届次：2026届毕业设计**

---

## 系统简介

本系统基于 Apache Spark 大数据处理框架，对小说网站数据进行采集、清洗、分析与可视化展示。系统实现了完整的大数据处理流程，包括数据爬取、Spark数据清洗与分析、Web可视化展示等功能模块。

## 项目文档

仓库已补充正式项目说明文档，可直接查看：[`docs/基于Spark的小说网站数据分析与可视化系统的设计与实现.md`](docs/基于Spark的小说网站数据分析与可视化系统的设计与实现.md)

该文档更适合用于课程设计说明、毕业设计项目介绍、答辩材料整理与项目交付说明。


## 技术栈

| 模块 | 技术 |
|------|------|
| 数据采集 | Python Requests + BeautifulSoup4 |
| 大数据处理 | Apache Spark (PySpark 3.5.1) |
| 后端框架 | Flask 2.x |
| 前端可视化 | ECharts 5.x + Bootstrap 5 |
| 数据存储 | CSV / JSON |
| 运行环境 | Python 3.11 + Java 11 |

## 系统功能

### 1. 数据采集模块
- 爬取小说网站数据（书名、作者、分类、评分、点击量、收藏量等）
- 支持多分类数据采集
- 数据存储为 CSV 和 JSON 格式

### 2. Spark数据处理模块
- 数据清洗（去重、空值处理、异常值过滤）
- 数据规范化（评分标准化、字段格式统一）
- 多维度统计分析

### 3. 数据分析功能
- **总体概览**：小说总数、平均评分、总点击量、作者数等
- **分类分析**：各分类作品数量、平均评分、点击量对比
- **评分分析**：评分分布直方图、评分等级占比、评分与点击量相关性
- **排行榜**：点击量Top10、评分Top10、收藏量Top10
- **作者分析**：高产作者、作者综合评分、总点击量排行
- **字数分析**：字数分布统计

### 4. Web可视化展示
- 响应式布局，支持多终端访问
- 多种图表类型：柱状图、饼图、折线图、散点图、雷达图、玫瑰图
- 数据查询与分页展示

## 目录结构

```
novel_analysis/
├── spider/
│   └── novel_spider.py          # 数据爬虫模块
├── spark_analysis/
│   └── spark_processor.py       # Spark数据处理与分析
├── web/
│   ├── app.py                   # Flask后端API
│   └── templates/               # 前端页面模板
│       ├── base.html            # 基础模板
│       ├── index.html           # 数据总览
│       ├── ranking.html         # 排行榜
│       ├── category.html        # 分类分析
│       ├── score.html           # 评分分析
│       ├── author.html          # 作者分析
│       └── search.html          # 数据查询
├── data/                        # 数据目录
│   ├── novels_raw.csv           # 原始数据
│   ├── novels_clean.csv         # 清洗后数据
│   └── results/
│       └── analysis_results.json # 分析结果
├── logs/                        # 日志目录
├── run.py                       # 主启动脚本
├── requirements.txt             # 依赖列表
└── README.md                    # 说明文档
```

## 安装与运行

### 环境要求
- Python 3.8+
- Java 11（PySpark 3.5.x 需要）
- 内存：建议 4GB+

### 安装依赖

```bash
pip install -r requirements.txt
```

### 运行系统

**首次运行（含数据初始化）：**
```bash
python3 run.py --init
```

**后续运行（直接启动Web）：**
```bash
python3 run.py
```

**仅运行爬虫：**
```bash
python3 run.py --spider-only
```

**仅运行Spark分析：**
```bash
python3 run.py --spark-only
```

**仅启动Web服务：**
```bash
python3 run.py --web-only
```

### 访问系统

启动后，在浏览器中访问：`http://localhost:5000`

## 页面说明

| 页面 | URL | 功能 |
|------|-----|------|
| 数据总览 | / | 系统核心指标概览，多图表展示 |
| 排行榜 | /ranking | 点击量/评分/收藏量三类排行 |
| 分类分析 | /category | 各分类详细统计对比 |
| 评分分析 | /score | 评分分布与相关性分析 |
| 作者分析 | /author | 作者综合数据排行 |
| 数据查询 | /search | 支持关键词/分类筛选查询 |

## API接口

| 接口 | 方法 | 说明 |
|------|------|------|
| /api/overview | GET | 总体概览数据 |
| /api/category | GET | 分类分析数据 |
| /api/score_distribution | GET | 评分分布数据 |
| /api/top_novels | GET | 排行榜数据（type=click/score/collect）|
| /api/author | GET | 作者分析数据 |
| /api/word_count | GET | 字数分析数据 |
| /api/correlation | GET | 评分与点击量相关性 |
| /api/novels | GET | 小说列表查询（支持分页/筛选）|
| /api/run_analysis | POST | 触发重新运行Spark分析 |

---

*湖南科技职业学院 · 人工智能学院 · 2026届毕业设计*
