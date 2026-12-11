# One image for the producer and the Spark jobs. Spark runs in local mode inside the container;
# on AWS the same code runs on EMR Serverless (see terraform/).
FROM python:3.12-slim
RUN apt-get update && apt-get install -y --no-install-recommends openjdk-17-jre-headless procps && rm -rf /var/lib/apt/lists/*
ENV JAVA_HOME=/usr/lib/jvm/java-17-openjdk-amd64 PYTHONUNBUFFERED=1
WORKDIR /app
COPY requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt
COPY producer producer
COPY lakehouse lakehouse
COPY data data
# warm the Ivy cache so containers start without downloading jars
RUN python -c "from lakehouse.config import spark_session; spark_session('warmup').stop()" || true
