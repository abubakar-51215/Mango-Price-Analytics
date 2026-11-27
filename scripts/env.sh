#!/usr/bin/env bash
export JAVA_HOME="${JAVA_HOME:-/usr/lib/jvm/java-17-openjdk-amd64}"
export HADOOP_HOME="${HADOOP_HOME:-/usr/local/hadoop}"
export HADOOP_HDFS_HOME="${HADOOP_HDFS_HOME:-$HADOOP_HOME}"
export HADOOP_MAPRED_HOME="${HADOOP_MAPRED_HOME:-$HADOOP_HOME}"
export YARN_HOME="${YARN_HOME:-$HADOOP_HOME}"
export HADOOP_COMMON_HOME="${HADOOP_COMMON_HOME:-$HADOOP_HOME}"
export HADOOP_COMMON_LIB_NATIVE_DIR="${HADOOP_COMMON_LIB_NATIVE_DIR:-$HADOOP_HOME/lib/native}"
export SPARK_HOME="${SPARK_HOME:-$HOME/spark}"
export HIVE_HOME="${HIVE_HOME:-$HOME/tools/hive}"
export MONGO_HOME="${MONGO_HOME:-$HOME/tools/mongodb}"
export MONGOSH_HOME="${MONGOSH_HOME:-$HOME/tools/mongosh}"
export KAFKA_HOME="${KAFKA_HOME:-$HOME/tools/kafka}"
export PYSPARK_PYTHON="${PYSPARK_PYTHON:-python3}"
export SPARK_LOCAL_IP="${SPARK_LOCAL_IP:-127.0.0.1}"
export HDFS_BASE="/user/${USER}/bigdata_project"
export HADOOP_CLIENT_OPTS="${HADOOP_CLIENT_OPTS:--Xmx2048m --add-opens=java.base/java.lang=ALL-UNNAMED --add-opens=java.base/java.net=ALL-UNNAMED --add-opens=java.base/java.util=ALL-UNNAMED --add-opens=java.base/java.util.concurrent=ALL-UNNAMED --add-opens=java.base/java.util.concurrent.atomic=ALL-UNNAMED --add-opens=java.base/java.io=ALL-UNNAMED --add-opens=java.sql/java.sql=ALL-UNNAMED}"
export PATH="$HOME/.local/bin:$KAFKA_HOME/bin:$HIVE_HOME/bin:$HADOOP_HOME/bin:$HADOOP_HOME/sbin:$SPARK_HOME/bin:$SPARK_HOME/sbin:$MONGO_HOME/bin:$MONGOSH_HOME/bin:$PATH"

ensure_services() {
    if command -v hdfs >/dev/null 2>&1 && command -v jps >/dev/null 2>&1; then
        if ! jps | grep -q "NameNode"; then
            hdfs --daemon start namenode
            hdfs --daemon start datanode
            hdfs --daemon start secondarynamenode
            sleep 4
        fi
        hdfs dfsadmin -safemode wait >/dev/null 2>&1 || true
    fi

    if command -v mongod >/dev/null 2>&1 && ! pgrep -x "mongod" >/dev/null 2>&1; then
        MONGO_DATA_DIR="${MONGO_DATA_DIR:-$HOME/tools/mongo_data}"
        mkdir -p "$MONGO_DATA_DIR"
        mongod --dbpath "$MONGO_DATA_DIR" --logpath "$MONGO_DATA_DIR/mongod.log" --fork --bind_ip 127.0.0.1 --port 27017 >/dev/null 2>&1 || true
    fi
}

ensure_kafka() {
    if [ -x "$KAFKA_HOME/bin/kafka-server-start.sh" ]; then
        if ! pgrep -f "kafka\.Kafka" >/dev/null 2>&1; then
            local KRAFT_CFG="$KAFKA_HOME/config/kraft/server-bigdata.properties"
            [ -f "$KRAFT_CFG" ] || KRAFT_CFG="$KAFKA_HOME/config/kraft/server.properties"
            "$KAFKA_HOME/bin/kafka-server-start.sh" -daemon "$KRAFT_CFG"
            for _ in $(seq 1 25); do
                if "$KAFKA_HOME/bin/kafka-topics.sh" --bootstrap-server 127.0.0.1:9092 --list >/dev/null 2>&1; then
                    break
                fi
                sleep 1
            done
        fi
    fi
}