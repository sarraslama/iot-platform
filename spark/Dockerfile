# Image Spark officielle (PySpark inclus). Elle définit l'utilisateur non privilégié
# "spark" (uid 185), que l'on réutilise pour l'exécution.
FROM apache/spark-py:v3.4.0

ARG SPARK_VERSION=3.4.0
ARG SCALA_VERSION=2.12
ARG MAVEN=https://repo1.maven.org/maven2

# --- étapes d'installation uniquement en root (build), jamais à l'exécution
USER root

# Connecteur Kafka et ses dépendances, téléchargés au build (et non via --packages
# au démarrage) : démarrage hors-ligne, reproductible, pas de cache Ivy à écrire.
ADD --chmod=644 ${MAVEN}/org/apache/spark/spark-sql-kafka-0-10_${SCALA_VERSION}/${SPARK_VERSION}/spark-sql-kafka-0-10_${SCALA_VERSION}-${SPARK_VERSION}.jar /opt/spark/jars/
ADD --chmod=644 ${MAVEN}/org/apache/spark/spark-token-provider-kafka-0-10_${SCALA_VERSION}/${SPARK_VERSION}/spark-token-provider-kafka-0-10_${SCALA_VERSION}-${SPARK_VERSION}.jar /opt/spark/jars/
ADD --chmod=644 ${MAVEN}/org/apache/kafka/kafka-clients/3.3.2/kafka-clients-3.3.2.jar /opt/spark/jars/
ADD --chmod=644 ${MAVEN}/org/apache/commons/commons-pool2/2.11.1/commons-pool2-2.11.1.jar /opt/spark/jars/

COPY requirements.txt /tmp/requirements.txt
RUN python3 -m pip install --no-cache-dir -r /tmp/requirements.txt \
 && mkdir -p /checkpoints /opt/spark/jobs \
 && chown -R 185:185 /checkpoints

COPY --chown=185:185 jobs/ /opt/spark/jobs/

# --- exécution : utilisateur non privilégié fourni par l'image
USER 185
ENV HOME=/tmp \
    PYSPARK_PYTHON=python3 \
    PYTHONUNBUFFERED=1

WORKDIR /opt/spark/work-dir
CMD ["/opt/spark/bin/spark-submit", \
     "--master", "local[2]", \
     "--driver-memory", "1g", \
     "--conf", "spark.sql.streaming.stopGracefullyOnShutdown=true", \
     "/opt/spark/jobs/streaming.py"]
