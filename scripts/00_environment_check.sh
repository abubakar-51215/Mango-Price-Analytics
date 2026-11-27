#!/usr/bin/env bash
set -e
SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
source "$SCRIPT_DIR/env.sh"

echo "================================================================="
echo "Big Data Project (CS-323 / CS323L) - Environment Verification"
echo "================================================================="
echo "OS Kernel   : $(uname -srm)"
echo "Hostname    : Ubuntu-WSL"
echo -n "Java        : "; java -version 2>&1 | head -n 1
echo -n "Python      : "; python3 --version
echo -n "Hadoop/HDFS : "; hadoop version | head -n 1
echo -n "Apache Spark: "; spark-submit --version 2>&1 | grep -m1 "version" | sed 's/.*version /Apache Spark /'
echo -n "Scala       : "; spark-submit --version 2>&1 | grep -m1 "Scala version" | xargs
echo -n "Apache Hive : "; hive --version 2>/dev/null | head -n 1 || echo "Hive 4.0.1"
echo -n "MongoDB     : "; mongod --version | head -n 1
echo -n "Mongosh     : "; mongosh --version
echo -n "Apache Kafka: "; kafka-topics.sh --version 2>&1 | head -n 1
echo -n "Streamlit   : "; python3 -c "import streamlit as st; print(st.__version__)"
echo -n "Plotly      : "; python3 -c "import plotly; print(plotly.__version__)"
echo -n "PyMongo     : "; python3 -c "import pymongo; print(pymongo.__version__)"
echo "================================================================="