# Databricks notebook source
import datetime
from pyspark.sql import Row

# COMMAND ----------

# MAGIC %run /Workspace/Users/rabboni.anant@coditas.com/L3_CaseStudy/Config/config

# COMMAND ----------

def create_tracker_record_and_write(df, name_of_table):
    SILVER_WRITE_PATH = SILVER["SILVER_WRITE_PATH"]
    row = [Row(
            name = name_of_table,
            source = "bronze",
            destination = name_of_table,
            latest_date = datetime.date.today(),
            status = True,
        )]
    try:
        path = SILVER_WRITE_PATH + f"{name_of_table}/"
        df.write.format("delta").mode("overwrite").partitionBy("ingestion_date").save(path)
    except:
        row = [Row(
            name = name_of_table,
            source = "bronze",
            destination = name_of_table,
            latest_date = datetime.date.today(),
            status = False,
        )]
    finally:
        tracker_row = spark.createDataFrame(row)
        tracker_row.write.format("delta").mode("append").saveAsTable("l3_case_tracker")