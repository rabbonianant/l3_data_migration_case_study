# Databricks notebook source
from pyspark.sql import Row
from pyspark.sql.types import *
import pyspark.sql.functions as F


# COMMAND ----------

schema = StructType([
    StructField("name", StringType(), True),
    StructField("source", StringType(), True),
    StructField("destination", StringType(), True),
    StructField("latest_date", DateType(), True),
    StructField("status", BooleanType(), True)
])

# COMMAND ----------

tracker_table = spark.createDataFrame([], schema)
tracker_table.display()

# COMMAND ----------

tracker_table.write.format("delta").mode("append").saveAsTable("l3_case_tracker")

# COMMAND ----------

# MAGIC %sql
# MAGIC select * from l3_case_tracker