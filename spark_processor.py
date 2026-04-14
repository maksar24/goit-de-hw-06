import os

os.environ["JAVA_HOME"] = r"C:\Program Files\Eclipse Adoptium\jdk-11.0.30.7-hotspot"
os.environ["PATH"] = os.environ["JAVA_HOME"] + r"\bin;" + os.environ["PATH"]
os.environ["HADOOP_HOME"] = r"C:\hadoop"
os.environ["PATH"] += os.pathsep + r"C:\hadoop\bin"
os.environ["HADOOP_OPTS"] = "-Dhadoop.native.lib=false"

os.environ["PYSPARK_PYTHON"] = "python"
os.environ["PYSPARK_DRIVER_PYTHON"] = "python"

os.environ["SPARK_LOCAL_IP"] = "127.0.0.1"

from pyspark.sql import SparkSession
from pyspark.sql.functions import from_json, col, window, avg, to_json, struct
from pyspark.sql.types import StructType, StringType, DoubleType

spark = SparkSession.builder.appName("KafkaWindowJob").master("local[*]").config("spark.hadoop.io.native.lib.available", "false").config("spark.driver.extraJavaOptions", "-Dhadoop.native.lib=false").config("spark.executor.extraJavaOptions", "-Dhadoop.native.lib=false").config("spark.jars.packages", "org.apache.spark:spark-sql-kafka-0-10_2.12:3.3.2").config("spark.sql.shuffle.partitions", "2").config("spark.sql.streaming.stateStore.maintenanceInterval", "60s").getOrCreate()

spark.sparkContext.setLogLevel("WARN")

schema = StructType().add("sensor_id", StringType()).add("timestamp", StringType()).add("temperature", DoubleType()).add("humidity", DoubleType())

df = spark.readStream.format("kafka").option("kafka.bootstrap.servers", "localhost:9092").option("subscribe", "hw_goit_max_building_sensors").option("startingOffsets", "earliest").load()

parsed = df.selectExpr("CAST(value AS STRING)").select(from_json(col("value"), schema).alias("data")).select("data.*").withColumn("timestamp", col("timestamp").cast("timestamp"))

windowed = parsed.withWatermark("timestamp", "2 minutes").groupBy(window(col("timestamp"), "30 seconds")).agg(avg("temperature").alias("t_avg"),avg("humidity").alias("h_avg"))

# ---------------- Rules ----------------
rules = spark.read.csv(
    "alerts_conditions.csv",
    header=True,
    inferSchema=True
)

# ---------------- Join ----------------
joined = windowed.crossJoin(rules)

# ---------------- FILTER (real alert logic) ----------------
alerts = joined.filter(
    (
        (col("humidity_min") != -999) &
        (col("h_avg") >= col("humidity_min")) &
        (col("h_avg") <= col("humidity_max"))
    ) |
    (
        (col("temperature_min") != -999) &
        (col("t_avg") >= col("temperature_min")) &
        (col("t_avg") <= col("temperature_max"))
    )
)

query = alerts.select(
    to_json(struct(
        "window",
        "t_avg",
        "h_avg",
        "code",
        "message")
    ).alias("value")).writeStream.format("kafka").option("kafka.bootstrap.servers", "localhost:9092").option("topic", "hw_goit_max_aggregated_alerts").option("checkpointLocation", "checkpoint").outputMode("append").start()

query.awaitTermination()