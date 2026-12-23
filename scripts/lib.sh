# Shared by the shell scripts: runs console tools inside the containers.
# Works on the host and in the scheduler container; both need only the docker command.
cd "$(dirname "${BASH_SOURCE[0]}")/.."
# Git Bash on Windows would change paths such as /opt/... into Windows paths
export MSYS_NO_PATHCONV=1

kafka_tool() { # kafka_tool <script without .sh> <arguments>
  local tool="$1"; shift
  docker exec -e KAFKA_HEAP_OPTS=-Xmx128m bigdata-kafka "/opt/kafka/bin/${tool}.sh" --bootstrap-server localhost:9092 "$@"
}

hdfs_tool() { docker exec -e HADOOP_CLIENT_OPTS=-Xmx128m bigdata-namenode /opt/hadoop/bin/hdfs "$@"; }

hive_tool() { # hive_tool -e "<query>" | -f /hive-sql/<file>
  docker exec -e HADOOP_CLIENT_OPTS=-Xmx128m bigdata-hiveserver2 \
    /opt/hive/bin/beeline -u jdbc:hive2://localhost:10000/ -n hive --silent=true --showHeader=true --outputformat=table2 "$@"
}

hbase_shell() { docker exec -i -e HBASE_HEAPSIZE=256m bigdata-hbase-master /opt/hbase/bin/hbase shell -n "$@"; }
