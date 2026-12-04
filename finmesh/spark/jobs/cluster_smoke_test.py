from pyspark.sql import SparkSession
from pyspark.sql.functions import col, spark_partition_id

spark = (
    SparkSession.builder
    .appName("FinMesh Distributed Cluster Smoke Test")
    .getOrCreate()
)

sc = spark.sparkContext

print(f"Spark master: {sc.master}")
print(f"Default parallelism: {sc.defaultParallelism}")

# Generate a distributed dataset without storing anything locally first.
df = (
    spark.range(0, 10_000_000, numPartitions=24)
    .withColumn("value_squared", col("id") * col("id"))
    .withColumn("partition_id", spark_partition_id())
)

print(f"Partitions: {df.rdd.getNumPartitions()}")

result = (
    df.groupBy("partition_id")
    .count()
    .orderBy("partition_id")
)

result.show(100, truncate=False)

spark.stop()