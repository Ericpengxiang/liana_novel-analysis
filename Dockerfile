FROM python:3.11-slim

# 安装Java 11（PySpark需要）
RUN apt-get update && apt-get install -y \
    default-jdk-headless \
    curl \
    && rm -rf /var/lib/apt/lists/*

# 设置Java环境变量
ENV JAVA_HOME=/usr/lib/jvm/default-java
ENV PATH=$JAVA_HOME/bin:$PATH

WORKDIR /app

# 复制依赖文件
COPY requirements.txt .

# 安装Python依赖
RUN pip install --no-cache-dir -r requirements.txt

# 复制项目代码
COPY . .

# 确保数据目录存在
RUN mkdir -p data/results logs

# 预先运行数据采集和Spark分析（构建时生成数据）
RUN python3 spider/novel_spider.py && python3 spark_analysis/spark_processor.py

EXPOSE 5000

ENV FLASK_APP=web/app.py
ENV FLASK_ENV=production

CMD ["python3", "-m", "flask", "run", "--host=0.0.0.0", "--port=5000"]
