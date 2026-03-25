#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""
基于PySpark的小说数据清洗与分析模块
功能：
  1. 数据清洗（去重、空值处理、格式规范化）
  2. 数据统计分析
  3. 分类分析
  4. 评分分布分析
  5. 排行榜生成
  6. 词频分析
作者：李安娜
"""

import os
import json
import logging
from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from pyspark.sql.types import *
from pyspark.sql.window import Window

logging.basicConfig(level=logging.INFO, format='%(asctime)s - %(levelname)s - %(message)s')
logger = logging.getLogger(__name__)

DATA_DIR = '/home/ubuntu/novel_analysis/data'
RESULT_DIR = '/home/ubuntu/novel_analysis/data/results'


def create_spark_session():
    """创建SparkSession"""
    spark = SparkSession.builder \
        .appName("NovelDataAnalysis") \
        .master("local[*]") \
        .config("spark.driver.memory", "2g") \
        .config("spark.executor.memory", "2g") \
        .config("spark.sql.shuffle.partitions", "4") \
        .config("spark.ui.enabled", "false") \
        .config("spark.driver.host", "localhost") \
        .getOrCreate()
    
    spark.sparkContext.setLogLevel("ERROR")
    logger.info("SparkSession 创建成功")
    return spark


def load_data(spark):
    """加载原始数据"""
    csv_path = os.path.join(DATA_DIR, 'novels_raw.csv')
    
    schema = StructType([
        StructField("id", IntegerType(), True),
        StructField("name", StringType(), True),
        StructField("author", StringType(), True),
        StructField("category", StringType(), True),
        StructField("status", StringType(), True),
        StructField("score", DoubleType(), True),
        StructField("click_count", LongType(), True),
        StructField("collect_count", LongType(), True),
        StructField("comment_count", LongType(), True),
        StructField("recommend_count", LongType(), True),
        StructField("monthly_ticket", LongType(), True),
        StructField("word_count", LongType(), True),
        StructField("chapter_count", IntegerType(), True),
        StructField("update_time", StringType(), True),
        StructField("intro", StringType(), True),
        StructField("is_vip", IntegerType(), True),
        StructField("tags", StringType(), True),
    ])
    
    df = spark.read.csv(csv_path, header=True, schema=schema, encoding='utf-8')
    logger.info(f"原始数据加载完成，共 {df.count()} 条记录")
    return df


def clean_data(df):
    """数据清洗"""
    logger.info("开始数据清洗...")
    
    # 1. 去除空值
    df_clean = df.dropna(subset=['name', 'author', 'category', 'score'])
    
    # 2. 去重（按书名和作者）
    df_clean = df_clean.dropDuplicates(['name', 'author'])
    
    # 3. 过滤异常值
    df_clean = df_clean.filter(
        (F.col('score') >= 0) & (F.col('score') <= 10) &
        (F.col('click_count') > 0) &
        (F.col('word_count') > 0)
    )
    
    # 4. 规范化评分（保留1位小数）
    df_clean = df_clean.withColumn('score', F.round(F.col('score'), 1))
    
    # 5. 添加评分等级字段
    df_clean = df_clean.withColumn('score_level',
        F.when(F.col('score') >= 9.0, '优秀')
         .when(F.col('score') >= 8.0, '良好')
         .when(F.col('score') >= 7.0, '中等')
         .when(F.col('score') >= 6.0, '一般')
         .otherwise('较差')
    )
    
    # 6. 添加字数等级
    df_clean = df_clean.withColumn('word_level',
        F.when(F.col('word_count') >= 3000000, '超长篇(300万+)')
         .when(F.col('word_count') >= 1000000, '长篇(100-300万)')
         .when(F.col('word_count') >= 500000, '中长篇(50-100万)')
         .otherwise('短篇(<50万)')
    )
    
    # 7. 添加点击量等级
    df_clean = df_clean.withColumn('click_level',
        F.when(F.col('click_count') >= 10000000, '爆款(千万+)')
         .when(F.col('click_count') >= 5000000, '热门(500万+)')
         .when(F.col('click_count') >= 1000000, '普通(100万+)')
         .otherwise('冷门(<100万)')
    )
    
    clean_count = df_clean.count()
    logger.info(f"数据清洗完成，清洗后共 {clean_count} 条记录")
    return df_clean


def analyze_overview(df):
    """总体统计分析"""
    logger.info("进行总体统计分析...")
    
    stats = df.agg(
        F.count('id').alias('total_novels'),
        F.round(F.avg('score'), 2).alias('avg_score'),
        F.max('score').alias('max_score'),
        F.min('score').alias('min_score'),
        F.sum('click_count').alias('total_clicks'),
        F.sum('collect_count').alias('total_collects'),
        F.sum('comment_count').alias('total_comments'),
        F.round(F.avg('word_count'), 0).alias('avg_word_count'),
        F.sum('word_count').alias('total_word_count'),
        F.countDistinct('author').alias('total_authors'),
        F.countDistinct('category').alias('total_categories'),
    ).collect()[0]
    
    overview = {
        'total_novels': int(stats['total_novels']),
        'avg_score': float(stats['avg_score']),
        'max_score': float(stats['max_score']),
        'min_score': float(stats['min_score']),
        'total_clicks': int(stats['total_clicks']),
        'total_collects': int(stats['total_collects']),
        'total_comments': int(stats['total_comments']),
        'avg_word_count': int(stats['avg_word_count']),
        'total_word_count': int(stats['total_word_count']),
        'total_authors': int(stats['total_authors']),
        'total_categories': int(stats['total_categories']),
    }
    
    # 完结/连载统计
    status_stats = df.groupBy('status').count().collect()
    overview['status_stats'] = {row['status']: int(row['count']) for row in status_stats}
    
    logger.info(f"总体统计：{overview['total_novels']} 部小说，平均评分 {overview['avg_score']}")
    return overview


def analyze_category(df):
    """分类分析"""
    logger.info("进行分类分析...")
    
    category_stats = df.groupBy('category').agg(
        F.count('id').alias('count'),
        F.round(F.avg('score'), 2).alias('avg_score'),
        F.sum('click_count').alias('total_clicks'),
        F.sum('collect_count').alias('total_collects'),
        F.round(F.avg('word_count'), 0).alias('avg_word_count'),
    ).orderBy(F.desc('count'))
    
    result = []
    for row in category_stats.collect():
        result.append({
            'category': row['category'],
            'count': int(row['count']),
            'avg_score': float(row['avg_score']),
            'total_clicks': int(row['total_clicks']),
            'total_collects': int(row['total_collects']),
            'avg_word_count': int(row['avg_word_count']),
        })
    
    logger.info(f"分类分析完成，共 {len(result)} 个分类")
    return result


def analyze_score_distribution(df):
    """评分分布分析"""
    logger.info("进行评分分布分析...")
    
    # 评分区间分布
    score_dist = df.withColumn('score_range',
        F.when(F.col('score') >= 9.5, '9.5-10.0')
         .when(F.col('score') >= 9.0, '9.0-9.5')
         .when(F.col('score') >= 8.5, '8.5-9.0')
         .when(F.col('score') >= 8.0, '8.0-8.5')
         .when(F.col('score') >= 7.5, '7.5-8.0')
         .when(F.col('score') >= 7.0, '7.0-7.5')
         .when(F.col('score') >= 6.5, '6.5-7.0')
         .when(F.col('score') >= 6.0, '6.0-6.5')
         .otherwise('<6.0')
    ).groupBy('score_range').agg(
        F.count('id').alias('count'),
        F.round(F.avg('click_count'), 0).alias('avg_clicks')
    ).orderBy('score_range')
    
    result = []
    for row in score_dist.collect():
        result.append({
            'score_range': row['score_range'],
            'count': int(row['count']),
            'avg_clicks': int(row['avg_clicks']),
        })
    
    # 评分等级分布
    level_dist = df.groupBy('score_level').agg(
        F.count('id').alias('count'),
        F.round(F.avg('click_count'), 0).alias('avg_clicks')
    ).collect()
    
    level_result = []
    for row in level_dist:
        level_result.append({
            'level': row['score_level'],
            'count': int(row['count']),
            'avg_clicks': int(row['avg_clicks']),
        })
    
    return {'distribution': result, 'level_distribution': level_result}


def analyze_top_novels(df, n=10):
    """排行榜分析"""
    logger.info(f"生成 Top{n} 排行榜...")
    
    # 点击量排行
    top_click = df.orderBy(F.desc('click_count')).limit(n)
    click_list = []
    for i, row in enumerate(top_click.collect()):
        click_list.append({
            'rank': i + 1,
            'name': row['name'],
            'author': row['author'],
            'category': row['category'],
            'score': float(row['score']),
            'click_count': int(row['click_count']),
            'collect_count': int(row['collect_count']),
            'status': row['status'],
        })
    
    # 评分排行
    top_score = df.filter(F.col('click_count') > 2000000).orderBy(F.desc('score')).limit(n)
    score_list = []
    for i, row in enumerate(top_score.collect()):
        score_list.append({
            'rank': i + 1,
            'name': row['name'],
            'author': row['author'],
            'category': row['category'],
            'score': float(row['score']),
            'click_count': int(row['click_count']),
            'collect_count': int(row['collect_count']),
            'status': row['status'],
        })
    
    # 收藏量排行
    top_collect = df.orderBy(F.desc('collect_count')).limit(n)
    collect_list = []
    for i, row in enumerate(top_collect.collect()):
        collect_list.append({
            'rank': i + 1,
            'name': row['name'],
            'author': row['author'],
            'category': row['category'],
            'score': float(row['score']),
            'click_count': int(row['click_count']),
            'collect_count': int(row['collect_count']),
            'status': row['status'],
        })
    
    return {
        'top_click': click_list,
        'top_score': score_list,
        'top_collect': collect_list,
    }


def analyze_author(df, n=15):
    """作者分析"""
    logger.info("进行作者分析...")
    
    author_stats = df.groupBy('author').agg(
        F.count('id').alias('novel_count'),
        F.round(F.avg('score'), 2).alias('avg_score'),
        F.sum('click_count').alias('total_clicks'),
        F.sum('collect_count').alias('total_collects'),
        F.max('score').alias('max_score'),
    ).orderBy(F.desc('total_clicks')).limit(n)
    
    result = []
    for i, row in enumerate(author_stats.collect()):
        result.append({
            'rank': i + 1,
            'author': row['author'],
            'novel_count': int(row['novel_count']),
            'avg_score': float(row['avg_score']),
            'total_clicks': int(row['total_clicks']),
            'total_collects': int(row['total_collects']),
            'max_score': float(row['max_score']),
        })
    
    return result


def analyze_word_count(df):
    """字数分析"""
    logger.info("进行字数分析...")
    
    word_stats = df.groupBy('word_level').agg(
        F.count('id').alias('count'),
        F.round(F.avg('score'), 2).alias('avg_score'),
        F.round(F.avg('click_count'), 0).alias('avg_clicks'),
    ).collect()
    
    result = []
    for row in word_stats:
        result.append({
            'word_level': row['word_level'],
            'count': int(row['count']),
            'avg_score': float(row['avg_score']),
            'avg_clicks': int(row['avg_clicks']),
        })
    
    return result


def analyze_score_click_correlation(df):
    """评分与点击量相关性分析"""
    logger.info("分析评分与点击量相关性...")
    
    # 按评分分组，统计平均点击量
    corr_data = df.groupBy('score').agg(
        F.count('id').alias('count'),
        F.round(F.avg('click_count'), 0).alias('avg_clicks'),
        F.round(F.avg('collect_count'), 0).alias('avg_collects'),
    ).orderBy('score')
    
    result = []
    for row in corr_data.collect():
        result.append({
            'score': float(row['score']),
            'count': int(row['count']),
            'avg_clicks': int(row['avg_clicks']),
            'avg_collects': int(row['avg_collects']),
        })
    
    # 计算相关系数
    corr_coef = df.stat.corr('score', 'click_count')
    
    return {'data': result, 'correlation': round(corr_coef, 4)}


def analyze_category_score(df):
    """各分类评分对比"""
    logger.info("分析各分类评分分布...")
    
    result = []
    categories = [row['category'] for row in df.select('category').distinct().collect()]
    
    for cat in categories:
        cat_df = df.filter(F.col('category') == cat)
        stats = cat_df.agg(
            F.count('id').alias('count'),
            F.round(F.avg('score'), 2).alias('avg_score'),
            F.max('score').alias('max_score'),
            F.min('score').alias('min_score'),
            F.round(F.avg('click_count'), 0).alias('avg_clicks'),
        ).collect()[0]
        
        result.append({
            'category': cat,
            'count': int(stats['count']),
            'avg_score': float(stats['avg_score']),
            'max_score': float(stats['max_score']),
            'min_score': float(stats['min_score']),
            'avg_clicks': int(stats['avg_clicks']),
        })
    
    result.sort(key=lambda x: x['avg_score'], reverse=True)
    return result


def save_results(results, spark):
    """保存分析结果"""
    os.makedirs(RESULT_DIR, exist_ok=True)
    
    # 保存为JSON
    result_file = os.path.join(RESULT_DIR, 'analysis_results.json')
    with open(result_file, 'w', encoding='utf-8') as f:
        json.dump(results, f, ensure_ascii=False, indent=2)
    
    logger.info(f"分析结果已保存到: {result_file}")
    return result_file


def run_spark_analysis():
    """运行完整的Spark分析流程"""
    logger.info("=" * 60)
    logger.info("开始 Spark 数据分析流程")
    logger.info("=" * 60)
    
    # 创建SparkSession
    spark = create_spark_session()
    
    try:
        # 加载数据
        df_raw = load_data(spark)
        
        # 数据清洗
        df_clean = clean_data(df_raw)
        
        # 保存清洗后的数据
        clean_csv = os.path.join(DATA_DIR, 'novels_clean.csv')
        df_clean.toPandas().to_csv(clean_csv, index=False, encoding='utf-8-sig')
        logger.info(f"清洗后数据已保存: {clean_csv}")
        
        # 各项分析
        results = {}
        
        results['overview'] = analyze_overview(df_clean)
        results['category_analysis'] = analyze_category(df_clean)
        results['score_distribution'] = analyze_score_distribution(df_clean)
        results['top_novels'] = analyze_top_novels(df_clean, n=10)
        results['author_analysis'] = analyze_author(df_clean, n=15)
        results['word_count_analysis'] = analyze_word_count(df_clean)
        results['score_click_correlation'] = analyze_score_click_correlation(df_clean)
        results['category_score'] = analyze_category_score(df_clean)
        
        # 保存结果
        result_file = save_results(results, spark)
        
        logger.info("=" * 60)
        logger.info("Spark 数据分析完成！")
        logger.info(f"结果文件: {result_file}")
        logger.info("=" * 60)
        
        return results
        
    finally:
        spark.stop()
        logger.info("SparkSession 已关闭")


if __name__ == '__main__':
    results = run_spark_analysis()
    
    # 打印摘要
    overview = results['overview']
    print(f"\n{'='*50}")
    print("分析结果摘要：")
    print(f"  总小说数：{overview['total_novels']}")
    print(f"  平均评分：{overview['avg_score']}")
    print(f"  总点击量：{overview['total_clicks']:,}")
    print(f"  总作者数：{overview['total_authors']}")
    print(f"  分类数量：{overview['total_categories']}")
    print(f"\nTop3 点击量排行：")
    for novel in results['top_novels']['top_click'][:3]:
        print(f"  {novel['rank']}. {novel['name']} - {novel['author']} ({novel['click_count']:,}次)")
    print(f"{'='*50}")
