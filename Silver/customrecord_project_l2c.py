# Databricks notebook source
# MAGIC %md
# MAGIC ## Source Tables:
# MAGIC - Projects
# MAGIC - Users
# MAGIC - Project_Status
# MAGIC - Practices
# MAGIC - Offices
# MAGIC
# MAGIC ## Target:
# MAGIC - customrecord_project_l2c

# COMMAND ----------

import pyspark.sql.functions as F
from pyspark.sql import Row
import datetime
from delta.tables import DeltaTable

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
latest_date = tracker_table.filter((F.col("destination") == "customrecord_project_l2c") & (F.col("status") == True))\
    .select(F.max("latest_date")).collect()[0][0]

# COMMAND ----------

# MAGIC %md
# MAGIC ### Getting the Required Columns for the target table from the config file 

# COMMAND ----------

CUSTOMRECORD_PROJECT_L2C_COLUMNS = SILVER["CUSTOMRECORD_PROJECT_L2C_COLUMNS"]

# COMMAND ----------

# MAGIC %md
# MAGIC ### Reading only the Relevant Tables from bronze layer,<br> with incremental Logic using date from the Tracker Table

# COMMAND ----------

if latest_date is None:
    offices_df = spark.read.format("delta").load("s3://l3-case-study-bucket-rabboni/bronze/synthetic_migration_dataset_offices/")
    practices_df = spark.read.format("delta").load("s3://l3-case-study-bucket-rabboni/bronze/synthetic_migration_dataset_practices/")
    projects_df = spark.read.format("delta").load("s3://l3-case-study-bucket-rabboni/bronze/synthetic_migration_dataset_Projects/")
    project_status_df = spark.read.format("delta").load("s3://l3-case-study-bucket-rabboni/bronze/synthetic_migration_dataset_projectstatus/")
    users_df = spark.read.format("delta").load("s3://l3-case-study-bucket-rabboni/bronze/synthetic_migration_dataset_users/")
else:
    offices_df = spark.read.format("delta").load("s3://l3-case-study-bucket-rabboni/bronze/synthetic_migration_dataset_offices/")\
        .filter(F.col("ingestion_date") > latest_date)

    practices_df = spark.read.format("delta").load("s3://l3-case-study-bucket-rabboni/bronze/synthetic_migration_dataset_practices/")\
        .filter(F.col("ingestion_date") > latest_date)

    projects_df = spark.read.format("delta").load("s3://l3-case-study-bucket-rabboni/bronze/synthetic_migration_dataset_Projects/")\
        .filter(F.col("ingestion_date") > latest_date)

    project_status_df = spark.read.format("delta").load("s3://l3-case-study-bucket-rabboni/bronze/synthetic_migration_dataset_projectstatus/")\
        .filter(F.col("ingestion_date") > latest_date)

    users_df = spark.read.format("delta").load("s3://l3-case-study-bucket-rabboni/bronze/synthetic_migration_dataset_users/")\
        .filter(F.col("ingestion_date") > latest_date)


# COMMAND ----------

# MAGIC %md
# MAGIC ### Applying Transformations

# COMMAND ----------

customrecord_project_l2c = (
    projects_df.alias("project").join(practices_df.alias("practices"), F.col("project.practicegroup2_")==F.col("practices.id"))
    .join(offices_df.alias("office"), F.col("project.executingoffice_") == F.col("office.officeid"))
    .join(project_status_df.alias("proj_status"), F.col("project.status_") == F.col("proj_status.projstatusid"))

    .withColumn("name", F.when(F.col("assignmentnumber").isNotNull(), F.col("assignmentnumber")).otherwise(F.col("projectsid").cast("string")))
    .withColumn("all_installment_paid_date",F.when(
        (F.col("projectsdescription") == 2) & (F.col("project.status_") == 0), 
        F.col("closeddate")).otherwise(F.lit(None).cast("timestamp")))
    
    .withColumn("add_industry", F.when(F.col("project.status_") == 1, F.col("practices.description")).otherwise(F.lit("")))

    .withColumn("add_industry", F.when(F.col("add_industry").contains("Technology and communications"), "Technology").otherwise(F.col("add_industry")))
    .withColumn("add_industry", F.when(F.col("add_industry").contains("Other practice group"), "Others").otherwise(F.col("add_industry")))
    .withColumn("add_industry", F.when(F.col("add_industry").contains("Public & social sector"),"Public and social sector").otherwise(F.col("add_industry")))

    .withColumn("execution_completion", F.when((F.col("closeddate").isNotNull()) & (F.col("project.projoutcomestatus_") == 1), True).otherwise(False))

    .withColumn("executing_office", F.col("office.officename"))
    .withColumn("confidential_check", F.when(F.col("confidential") == 1, "true").otherwise("false"))

    .withColumn("project_status", F.col("proj_status.projstatusid"))

    .withColumn("project_description", F.when(F.col("project.projectsdescription") == 1, "Lead")
                .when(F.col("project.projectsdescription")==2, "Assignment").otherwise(""))
    
    .withColumn("project_reviewed_by_bbid_extracted", F.regexp_extract(F.col("olapprover"),r"(?<=\().*?(?=-)",0))
                            )


# COMMAND ----------

customrecord_project_l2c = (
    customrecord_project_l2c
    .join(users_df.alias("users"), F.trim("project_reviewed_by_bbid_extracted") == F.col("users.username"))
    .withColumn("project_reviewed_by_bbid", F.col("users.bbpersonid"))
)

# COMMAND ----------

# MAGIC %md
# MAGIC ### Selecting Only the Required Columns According to Target Table Definition 

# COMMAND ----------

customrecord_project_l2c = customrecord_project_l2c.select(CUSTOMRECORD_PROJECT_L2C_COLUMNS)

# COMMAND ----------

# MAGIC %md
# MAGIC ### Implementing SCD Type 1 for Incremental Loads <br> Invoking the Function to Write Target tables and update the Tracker Table for full Load
# MAGIC

# COMMAND ----------

name_of_table = SILVER["CUSTOMRECORD_PROJECT_L2C_TABLE"]
if latest_date is not None:
    incoming_table = customrecord_project_l2c
    table_path = SILVER["CUSTOMRECORD_PROJECT_L2C_PATH"]
    delta_table = DeltaTable.forPath(spark, table_path)
    (
        delta_table.alias("old").merge(
            incoming_table.alias("new"),
            "old.projectsid = new.projectsid",
        )
        .whenMatchedUpdateAll()
        .whenNotMatchedInsertAll()
        .execute()
    )
    row = [Row(
            name = name_of_table,
            source = "bronze",
            destination = name_of_table,
            latest_date = datetime.date.today(),
            status = True,
        )]
    tracker_row = spark.createDataFrame(row)
    tracker_row.write.format("delta").mode("append").saveAsTable("l3_case_tracker")
else:
     create_tracker_record_and_write(customrecord_project_l2c, name_of_table)


# COMMAND ----------

# MAGIC %md
# MAGIC