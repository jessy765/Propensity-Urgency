import re
from pyspark.sql import SparkSession
from pyspark.sql.types import *
from pyspark.sql.functions import col


# Create Spark session with Hive support
spark = SparkSession.builder \
    .appName("Create Hive Table from CSV") \
    .enableHiveSupport() \
    .getOrCreate()

# Read CSV
df = spark.read.csv("hdfs:///user/zssgs11u/sample7.csv", header=True)

def clean_col(c):
    c = c.lower()
    c = re.sub(r'[^a-z0-9]', '_', c)
    c = re.sub(r'_+', '_', c)
    return c.strip('_')



#df = df.toDF(*[clean_col(c) for c in df.columns])

df.printSchema()

# Save as Hive table
df.write.mode("overwrite").saveAsTable("sgs_1h_cmpny.me_mapping_table")