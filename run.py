#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""
小说数据分析与可视化系统 - 主启动脚本
作者：李安娜
使用方法：python3 run.py [--init]
  --init: 重新运行数据采集和Spark分析（首次运行必须加此参数）
"""

import os
import sys
import argparse
import subprocess
import logging

logging.basicConfig(level=logging.INFO, format='%(asctime)s - %(levelname)s - %(message)s')
logger = logging.getLogger(__name__)

BASE_DIR = os.path.dirname(os.path.abspath(__file__))
DATA_DIR = os.path.join(BASE_DIR, 'data')
RESULT_FILE = os.path.join(DATA_DIR, 'results', 'analysis_results.json')


def check_data_exists():
    """检查分析结果是否存在"""
    return os.path.exists(RESULT_FILE)


def run_spider():
    """运行数据爬虫"""
    logger.info("步骤1: 运行数据采集模块...")
    spider_script = os.path.join(BASE_DIR, 'spider', 'novel_spider.py')
    result = subprocess.run([sys.executable, spider_script], capture_output=False)
    if result.returncode != 0:
        logger.error("数据采集失败！")
        return False
    logger.info("数据采集完成！")
    return True


def run_spark_analysis():
    """运行Spark分析"""
    logger.info("步骤2: 运行Spark数据分析模块...")
    spark_script = os.path.join(BASE_DIR, 'spark_analysis', 'spark_processor.py')
    result = subprocess.run([sys.executable, spark_script], capture_output=False)
    if result.returncode != 0:
        logger.error("Spark分析失败！")
        return False
    logger.info("Spark分析完成！")
    return True


def start_web():
    """启动Web服务"""
    logger.info("步骤3: 启动Web可视化服务...")
    logger.info("=" * 60)
    logger.info("系统启动成功！")
    logger.info("访问地址: http://localhost:5000")
    logger.info("=" * 60)
    
    web_app = os.path.join(BASE_DIR, 'web', 'app.py')
    os.chdir(os.path.join(BASE_DIR, 'web'))
    
    from web.app import app
    app.run(host='0.0.0.0', port=5000, debug=False)


def main():
    parser = argparse.ArgumentParser(description='小说数据分析与可视化系统')
    parser.add_argument('--init', action='store_true', help='重新初始化数据（爬取+分析）')
    parser.add_argument('--spider-only', action='store_true', help='仅运行爬虫')
    parser.add_argument('--spark-only', action='store_true', help='仅运行Spark分析')
    parser.add_argument('--web-only', action='store_true', help='仅启动Web服务')
    parser.add_argument('--port', type=int, default=5000, help='Web服务端口')
    args = parser.parse_args()

    os.makedirs(DATA_DIR, exist_ok=True)
    os.makedirs(os.path.join(DATA_DIR, 'results'), exist_ok=True)

    if args.spider_only:
        run_spider()
        return

    if args.spark_only:
        run_spark_analysis()
        return

    if args.web_only:
        if not check_data_exists():
            logger.warning("分析结果不存在，请先运行: python3 run.py --init")
            sys.exit(1)
        start_web()
        return

    if args.init or not check_data_exists():
        logger.info("初始化系统数据...")
        if not run_spider():
            sys.exit(1)
        if not run_spark_analysis():
            sys.exit(1)

    start_web()


if __name__ == '__main__':
    main()
