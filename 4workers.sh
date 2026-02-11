$SPARK_HOME/sbin/stop-worker.sh
$SPARK_HOME/sbin/stop-master.sh

echo "export SPARK_WORKER_INSTANCES=4" > $SPARK_HOME/conf/spark-env.sh

$SPARK_HOME/sbin/start-master.sh
$SPARK_HOME/sbin/start-worker.sh spark://sij-tuf:7077 -c 2 -m 3G