import org.apache.spark.rdd.RDD
import org.apache.spark.sql.{Row, SparkSession}
import org.apache.spark.{ Partitioner}

//Partitioner personalizzato che raggruppa gli eventi per data
class DatePartitioner(partitions: Int) extends Partitioner {
  override def numPartitions: Int = partitions

  override def getPartition(key: Any): Int = {
    Math.abs(key.asInstanceOf[String].hashCode % numPartitions)
  }
}

object SparkMain {

  //arrotonda le coordinate alla prima cifra decimale
  def roundCoordinate(coord: Double): Double = {
    BigDecimal(coord).setScale(1, BigDecimal.RoundingMode.HALF_UP).toDouble
  }

  def main(args: Array[String]): Unit = {
    if (args.length < 3) {
      System.err.println("Utilizzo: SparkMain <input_path> <output_path> <num_partitions>")
      System.exit(1)
    }
    val filename = args(0)       // gs://bucket-name/dataset-full.csv
    val outputFilePath = args(1) // gs://bucket-name/risultati.txt
    val partitionsArg = args(2).toInt

    val start = System.currentTimeMillis()

    val spark = SparkSession
      .builder
      .appName("Spark Terremoti")
      .getOrCreate()

    val numPartitions = spark.sparkContext.defaultParallelism * partitionsArg
    println(s"numPartitions=${numPartitions}")

    //Lettura del dataset CSV
    val data: RDD[Row] = spark.read.option("header", value = true).csv(filename).rdd.repartition(numPartitions)


    //Parsing e arrotondamento delle righe, ogni coppia (data, (lon, lat)) compare una sola volta
    val uniqueEvents: RDD[(String, (Double, Double))] = data
      .map(row => {
        val lon = row.getAs[String]("longitude").toDouble
        val lat = row.getAs[String]("latitude").toDouble
        val dateOnly = row.getAs[String]("date").split(" ")(0)

        val roundedLat = roundCoordinate(lat)
        val roundedLon = roundCoordinate(lon)

        ((dateOnly, (roundedLon, roundedLat)), ())
      })
      .reduceByKey((_, _) => ())
      .map { case ((date, loc), _) => (date, loc) }

    //Per ogni data genera tutte le coppie ordinate di località co-occorrono
    val allPairs: RDD[(((Double, Double), (Double, Double)), String)] = uniqueEvents
      .groupByKey(new DatePartitioner(numPartitions))
      .flatMap { case (date, locations) =>
        val locList = locations.toArray
        // Genera coppie localmente su ogni partizione
        for {
          i <- 0 until locList.length
          j <- (i + 1) until locList.length
          loc1 = locList(i)
          loc2 = locList(j)
          // Ordina per evitare duplicati (loc1,loc2) vs (loc2,loc1)
          pair = if (loc1.hashCode() < loc2.hashCode()) (loc1, loc2) else (loc2, loc1)
        } yield (pair, date)
      }

    //Raggruppa le date per ogni coppia di località
    val pairDates: RDD[(((Double, Double), (Double, Double)), Iterable[String])] =
      allPairs.groupByKey()

    //Trova la coppia di località con il maggior numero di co-occorrenze
    val result = pairDates.reduce { (a, b) =>
      if (a._2.size > b._2.size) a else b
    }

    val pair = result._1
    val sorded_list = result._2.toList.sorted

    println(s"${pair}")
    println(s"\nCo-occurrences sorted=${sorded_list.size}")

    val stop = System.currentTimeMillis()
    println(s"time=${stop - start} ms\n")

    //Scrittura dei risultati su file
    val outPath = new org.apache.hadoop.fs.Path(outputFilePath)
    val uri = outPath.toUri()
    val conf = spark.sparkContext.hadoopConfiguration
    val fs = org.apache.hadoop.fs.FileSystem.get(uri, conf)
    val writer = new java.io.BufferedWriter(new java.io.OutputStreamWriter(fs.create(outPath, true)))

    try{
      writer.write(s"${pair}\n")
      sorded_list.foreach(d => writer.write(s"${d}\n"))
      //writer.println("done")
      println("Done writing file")
    }finally {
      writer.close()
    }


    spark.stop()
  }
}