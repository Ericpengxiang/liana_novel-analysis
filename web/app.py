#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""
小说数据分析与可视化系统 - Flask Web后端
作者：李安娜
"""

import os
import json
import logging
from flask import Flask, render_template, jsonify, request
from datetime import datetime

app = Flask(__name__)
app.config['JSON_AS_ASCII'] = False

logging.basicConfig(level=logging.INFO)
logger = logging.getLogger(__name__)

RESULT_FILE = '/home/ubuntu/novel_analysis/data/results/analysis_results.json'
CLEAN_DATA_FILE = '/home/ubuntu/novel_analysis/data/novels_clean.csv'

# 全局缓存分析结果
_analysis_cache = None


def load_analysis_results():
    """加载分析结果"""
    global _analysis_cache
    if _analysis_cache is None:
        try:
            with open(RESULT_FILE, 'r', encoding='utf-8') as f:
                _analysis_cache = json.load(f)
            logger.info("分析结果加载成功")
        except Exception as e:
            logger.error(f"加载分析结果失败: {e}")
            _analysis_cache = {}
    return _analysis_cache


def load_novels_data():
    """加载小说原始数据"""
    import csv
    novels = []
    try:
        with open(CLEAN_DATA_FILE, 'r', encoding='utf-8-sig') as f:
            reader = csv.DictReader(f)
            for row in reader:
                novels.append(row)
    except Exception as e:
        logger.error(f"加载小说数据失败: {e}")
    return novels


# ==================== 页面路由 ====================

@app.route('/')
def index():
    """首页 - 数据概览"""
    return render_template('index.html')


@app.route('/ranking')
def ranking():
    """排行榜页面"""
    return render_template('ranking.html')


@app.route('/category')
def category():
    """分类分析页面"""
    return render_template('category.html')


@app.route('/score')
def score():
    """评分分析页面"""
    return render_template('score.html')


@app.route('/author')
def author():
    """作者分析页面"""
    return render_template('author.html')


@app.route('/search')
def search():
    """数据查询页面"""
    return render_template('search.html')


# ==================== API接口 ====================

@app.route('/api/overview')
def api_overview():
    """总体概览数据"""
    results = load_analysis_results()
    overview = results.get('overview', {})
    return jsonify({'code': 200, 'data': overview})


@app.route('/api/category')
def api_category():
    """分类分析数据"""
    results = load_analysis_results()
    data = results.get('category_analysis', [])
    return jsonify({'code': 200, 'data': data})


@app.route('/api/score_distribution')
def api_score_distribution():
    """评分分布数据"""
    results = load_analysis_results()
    data = results.get('score_distribution', {})
    return jsonify({'code': 200, 'data': data})


@app.route('/api/top_novels')
def api_top_novels():
    """排行榜数据"""
    rank_type = request.args.get('type', 'click')
    results = load_analysis_results()
    top_novels = results.get('top_novels', {})
    
    if rank_type == 'click':
        data = top_novels.get('top_click', [])
    elif rank_type == 'score':
        data = top_novels.get('top_score', [])
    elif rank_type == 'collect':
        data = top_novels.get('top_collect', [])
    else:
        data = top_novels.get('top_click', [])
    
    return jsonify({'code': 200, 'data': data})


@app.route('/api/author')
def api_author():
    """作者分析数据"""
    results = load_analysis_results()
    data = results.get('author_analysis', [])
    return jsonify({'code': 200, 'data': data})


@app.route('/api/word_count')
def api_word_count():
    """字数分析数据"""
    results = load_analysis_results()
    data = results.get('word_count_analysis', [])
    return jsonify({'code': 200, 'data': data})


@app.route('/api/correlation')
def api_correlation():
    """评分与点击量相关性数据"""
    results = load_analysis_results()
    data = results.get('score_click_correlation', {})
    return jsonify({'code': 200, 'data': data})


@app.route('/api/category_score')
def api_category_score():
    """各分类评分对比数据"""
    results = load_analysis_results()
    data = results.get('category_score', [])
    return jsonify({'code': 200, 'data': data})


@app.route('/api/novels')
def api_novels():
    """小说列表查询"""
    page = int(request.args.get('page', 1))
    page_size = int(request.args.get('page_size', 20))
    keyword = request.args.get('keyword', '').strip()
    category = request.args.get('category', '').strip()
    sort_by = request.args.get('sort_by', 'click_count')
    sort_order = request.args.get('sort_order', 'desc')
    
    novels = load_novels_data()
    
    # 过滤
    if keyword:
        novels = [n for n in novels if keyword in n.get('name', '') or keyword in n.get('author', '')]
    if category:
        novels = [n for n in novels if n.get('category', '') == category]
    
    # 排序
    reverse = sort_order == 'desc'
    try:
        novels.sort(key=lambda x: float(x.get(sort_by, 0) or 0), reverse=reverse)
    except:
        pass
    
    total = len(novels)
    start = (page - 1) * page_size
    end = start + page_size
    page_data = novels[start:end]
    
    return jsonify({
        'code': 200,
        'data': {
            'total': total,
            'page': page,
            'page_size': page_size,
            'list': page_data
        }
    })


@app.route('/api/run_analysis', methods=['POST'])
def api_run_analysis():
    """触发重新运行Spark分析"""
    global _analysis_cache
    try:
        import subprocess
        result = subprocess.run(
            ['python3', '/home/ubuntu/novel_analysis/spark_analysis/spark_processor.py'],
            capture_output=True, text=True, timeout=300
        )
        if result.returncode == 0:
            _analysis_cache = None  # 清除缓存
            return jsonify({'code': 200, 'message': 'Spark分析完成'})
        else:
            return jsonify({'code': 500, 'message': f'分析失败: {result.stderr[-500:]}'})
    except Exception as e:
        return jsonify({'code': 500, 'message': str(e)})


if __name__ == '__main__':
    # 预加载数据
    load_analysis_results()
    app.run(host='0.0.0.0', port=5000, debug=False)
