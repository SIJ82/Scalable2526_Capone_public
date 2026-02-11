sbt package


$SPARK_HOME/bin/spark-submit \
  --class SparkMain \
  --master spark://sij-tuf:7077 \
  --executor-memory 3G \
  target/scala-2.12/terremoti_2.12-1.0.jar \
  /home/sij/repos/sparkproject/dataset-earthquakes-full.csv \
  /home/sij/repos/sparkproject/res-full-v4.txt \
  64 \
  | tee log_completo.txt | grep -v "INFO"
