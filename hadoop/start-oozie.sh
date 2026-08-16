#!/bin/bash
# Configure Hadoop client + start Oozie against the bde2020 cluster.
set -euo pipefail

export CORE_CONF_fs_defaultFS="${CORE_CONF_fs_defaultFS:-hdfs://namenode:9000}"
# Avoid vendor configure() treating YARN_CONF_DIR as a yarn-site property.
unset YARN_CONF_DIR || true

# Vendor bootstrap generates *-site.xml from ENV, then waits for Hadoop.
# Skip its broken sharelib line and its own oozied.sh start.
awk '/oozie-setup.sh sharelib/{exit} {print}' /opt/init/bootstrap.sh > /tmp/configure-hadoop.sh
bash /tmp/configure-hadoop.sh

export PATH="${HADOOP_HOME}/bin:${OOZIE_HOME}/bin:${PATH}"
export HADOOP_CONF_DIR="${HADOOP_HOME}/etc/hadoop"
NN="${CORE_CONF_fs_defaultFS}"

echo "[oozie] Waiting for HDFS to leave safe mode..."
until hdfs dfsadmin -safemode wait; do
  echo "[oozie] NameNode not ready, retry in 5s..."
  sleep 5
done

echo "[oozie] Creating HDFS directories..."
hdfs dfs -mkdir -p /user/root /user/oozie /user/root/share/lib \
  /user/root/banking-bigdata/workflow \
  /user/root/banking-bigdata/scripts \
  /user/root/banking-bigdata/coordinator \
  /data/banking/landing /data/banking/raw /data/banking/processed \
  /data/banking/rejected /data/banking/archive /data/banking/logs
hdfs dfs -chmod -R 777 /user /data || true

SHARELIB_DIR="/user/root/share/lib"
if hdfs dfs -test -d "${SHARELIB_DIR}" && [ "$(hdfs dfs -ls "${SHARELIB_DIR}" 2>/dev/null | wc -l)" -gt 1 ]; then
  echo "[oozie] ShareLib already present at ${SHARELIB_DIR}"
else
  echo "[oozie] Uploading Oozie ShareLib (slow first start)..."
  "${OOZIE_HOME}/bin/oozie-setup.sh" sharelib create -fs "${NN}" -locallib "${OOZIE_HOME}/oozie-sharelib-5.2.0.tar.gz"
fi

if [ ! -d "${OOZIE_HOME}/data/oozie-db" ]; then
  echo "[oozie] Creating Oozie Derby database..."
  "${OOZIE_HOME}/bin/ooziedb.sh" create -sqlfile /tmp/oozie.sql -run
else
  echo "[oozie] Derby database already exists"
fi

echo "[oozie] Deploying banking workflow to HDFS..."
hdfs dfs -put -f /opt/banking-bigdata/workflow/workflow.xml /user/root/banking-bigdata/workflow/
if [ -f /opt/banking-bigdata/coordinator/coord.xml ]; then
  hdfs dfs -put -f /opt/banking-bigdata/coordinator/coord.xml /user/root/banking-bigdata/coordinator/
fi
mkdir -p /tmp/banking-scripts
for f in /opt/banking-bigdata/scripts/*.sh; do
  base="$(basename "$f")"
  tr -d '\r' < "$f" > "/tmp/banking-scripts/${base}"
  chmod +x "/tmp/banking-scripts/${base}"
done
hdfs dfs -put -f /tmp/banking-scripts/*.sh /user/root/banking-bigdata/scripts/

echo "[oozie] Starting Oozie server..."
exec "${OOZIE_HOME}/bin/oozied.sh" run
