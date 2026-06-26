# Databricks notebook source
import pyspark.sql.functions as F
from pyspark.sql import Row
import datetime

# COMMAND ----------

# MAGIC %md
# MAGIC ### Using Magic Command to Execute the Config file <br> to get variables like S3 file path, Bronze Write Location 

# COMMAND ----------

# MAGIC %run /Workspace/Users/rabboni.anant@coditas.com/L3_CaseStudy/Config/config

# COMMAND ----------

# MAGIC %md
# MAGIC ### Getting the latest Timestamp Values from the Tracker Table for Incremental Processing

# COMMAND ----------

tracker_table = spark.table("l3_case_tracker")

latest_date = tracker_table.filter((F.col("destination") == "bronze") & (F.col("status") == True)).select(F.max("latest_date")).collect()[0][0]

if latest_date == None:
    latest_date = "1900-00-00"
else:
    latest_date = latest_date.strftime("%Y-%m-%d")

# COMMAND ----------

# MAGIC %md
# MAGIC ### Filtering to read only the date partitions that have not been processed

# COMMAND ----------

filepath = LANDING["FILE_PATH"]

files = dbutils.fs.ls(filepath)
print(files)
dates_to_process = []
for file in files:
    date = file.name.replace("date=", "").replace("/", "")
    print(date)
    print(latest_date)
    if date > latest_date:
        dates_to_process.append(file.path)


# COMMAND ----------

# MAGIC %md
# MAGIC ### Function for Writing Delta Tables to bronze and updating the Tracker Table
# MAGIC 1 table per data Source

# COMMAND ----------

def create_tracker_record_and_write(df, name_of_table):
    BRONZE_WRITE_PATH = BRONZE["BRONZE_WRITE_PATH"]
    row = [Row(
            name = name_of_table,
            source = "landing",
            destination = "bronze",
            latest_date = datetime.date.today(),
            status = True,
        )]
    try:
        path = BRONZE_WRITE_PATH + f"{name_of_table}/"
        df.write.format("delta").mode("append").partitionBy("ingestion_date").save(path)
    except:
        row = [Row(
            name = name_of_table,
            source = "landing",
            destination = "bronze",
            latest_date = datetime.date.today(),
            status = False,
        )]
    finally:
        tracker_row = spark.createDataFrame(row)
        tracker_row.write.format("delta").mode("append").saveAsTable("l3_case_tracker")

# COMMAND ----------

# MAGIC %md
# MAGIC ### Reading the appropriate files, adding ingestion_date column, and invoking the Write Function

# COMMAND ----------

paths_to_read = []
for dates in dates_to_process:
    files = dbutils.fs.ls(dates)
    for file in files:
        if file.name.endswith(".csv"):
            df = spark.read.format("csv").option("header", "true").option("inferSchema", "true").load(file.path)
            df = df.withColumn("ingestion_date", F.current_date())
            print(file.path)
            name = file.name.split(".")[0]
            create_tracker_record_and_write(df, name)
            # df.write.mode("append").saveAsTable(name)
        elif file.name.endswith(".json"):
            df = spark.read.format("json").option("multiline", "true").load(file.path)
            df = df.withColumn("ingestion_date", F.current_date())
            name = file.name.split(".")[0]
            create_tracker_record_and_write(df, name)
            # df.write.mode("append").saveAsTable(name)
        