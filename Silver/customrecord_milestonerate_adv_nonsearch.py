# Databricks notebook source
# MAGIC %md
# MAGIC ## Source Tables
# MAGIC - Fees
# MAGIC - MAFees
# MAGIC - Projects
# MAGIC
# MAGIC ## Target
# MAGIC - customrecord_milestonerate_adv_nonsearch

# COMMAND ----------

import pyspark.sql.functions as F
from pyspark.sql.window import Window
from pyspark.sql import Row
from datetime import *

# COMMAND ----------

# MAGIC %md
# MAGIC ### Using Magic Command to Execute the Config file <br> to get variables like S3 file path, Bronze Write Location <br> and also Executing the util_functions file which contains the writing to delta and tracker update function

# COMMAND ----------

# MAGIC %run /Workspace/Users/rabboni.anant@coditas.com/L3_CaseStudy/Config/config

# COMMAND ----------

# MAGIC %run /Workspace/Users/rabboni.anant@coditas.com/L3_CaseStudy/Utility/util_functions

# COMMAND ----------

# MAGIC %md
# MAGIC ### Getting the latest timestamp details from the Tracker Table for Incremental Processing

# COMMAND ----------

tracker_table = spark.table("l3_case_tracker")
latest_date = tracker_table.filter((F.col("destination") == "customrecord_milestonerate_adv_nonsearch") & (F.col("status") == True))\
    .select(F.max("latest_date")).collect()[0][0]

# COMMAND ----------

# MAGIC %md
# MAGIC ### Getting the Required Columns for the target table from the config file 

# COMMAND ----------

MILESTONERATE_ADV_NONSEARCH_COLUMNS = SILVER["MILESTONERATE_ADV_NONSEARCH_COLUMNS"]

# COMMAND ----------

# MAGIC %md
# MAGIC ### Reading only the Relevant Tables from bronze layer,<br> with incremental Logic using date from the Tracker Table

# COMMAND ----------

if latest_date is None:
    fees_df = spark.read.format("delta").load("s3://l3-case-study-bucket-rabboni/bronze/synthetic_migration_dataset_fees/")
    mafees_df = spark.read.format("delta").load("s3://l3-case-study-bucket-rabboni/bronze/synthetic_migration_dataset_mafees/")
    projects_df = spark.read.format("delta").load("s3://l3-case-study-bucket-rabboni/bronze/synthetic_migration_dataset_Projects/")
else:
    fees_df = spark.read.format("delta").load("s3://l3-case-study-bucket-rabboni/bronze/synthetic_migration_dataset_fees/")\
        .filter(F.col("ingestion_date") > latest_date)

    mafees_df = spark.read.format("delta").load("s3://l3-case-study-bucket-rabboni/bronze/synthetic_migration_dataset_mafees/")\
        .filter(F.col("ingestion_date") > latest_date)

    projects_df = spark.read.format("delta").load("s3://l3-case-study-bucket-rabboni/bronze/synthetic_migration_dataset_Projects/")\
        .filter(F.col("ingestion_date") > latest_date)

# COMMAND ----------

# MAGIC %md
# MAGIC ### Applying Transformations

# COMMAND ----------

customrecord_milestonerate_adv_nonsearch = (
    projects_df.alias("project").join(fees_df.alias("fees"), F.col("project.projectsid") == F.col("fees.projectsid_"))
    .join(mafees_df.alias("mafees"), F.col("mafees.feesid_") == F.col("fees.feesid"))
    .withColumn("financial_component", F.explode(F.lit(["Advisory Interview","Advisory Session","Set-up fee"])))

    .withColumn("feeper_component", F.when(F.col("financial_component") == "Advisory Interview", F.col("fpmlocal"))
        .when(F.col("financial_component") == "Advisory Session", F.col("fflocal"))
        .when(F.col("financial_component") == "Set-up fee", F.col("sflocal")))
    
    .withColumn("advisory_interview_component", F.when(F.col("financial_component") == "Advisory Interview", F.col("numberofinterviewedmgr")).otherwise(0))
    .withColumn("advisory_session_component", F.when(F.col("financial_component") == "Advisory Session", F.col("numberoffeedbackmgr")).otherwise(0))
)

# COMMAND ----------

customrecord_milestonerate_adv_nonsearch.display()

# COMMAND ----------

# MAGIC %md
# MAGIC ### Selecting Only the Required Columns According to Target Table Definition 

# COMMAND ----------

customrecord_milestonerate_adv_nonsearch = customrecord_milestonerate_adv_nonsearch.select(MILESTONERATE_ADV_NONSEARCH_COLUMNS)

# COMMAND ----------

# MAGIC %md
# MAGIC ### Invoking the Function to Write Target tables and update the Tracker Table

# COMMAND ----------

TABLE_NAME = SILVER["CUSTOMRECORD_MILESTONERATE_ADV_NONSEARCH"]
create_tracker_record_and_write(customrecord_milestonerate_adv_nonsearch, TABLE_NAME)