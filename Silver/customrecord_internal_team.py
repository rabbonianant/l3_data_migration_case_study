# Databricks notebook source
# MAGIC %md
# MAGIC ##Source Tables:
# MAGIC  - ProjectRoleForTeamMember 
# MAGIC   - Projects
# MAGIC   - Project_Team 
# MAGIC   - Users
# MAGIC
# MAGIC ## Target:
# MAGIC - customrecord_internal_team

# COMMAND ----------

import pyspark.sql.functions as F
from pyspark.sql.window import Window
from pyspark.sql import Row
from datetime import *
from delta.tables import DeltaTable

# COMMAND ----------

# MAGIC %md
# MAGIC ### Using Magic Command to Execute the Config file <br> to get variables like S3 file path, Bronze Write Location <br> and also Executing the util_functions file which contains the writing to delta and tracker update function

# COMMAND ----------

# MAGIC %run /Workspace/Users/rabboni.anant@coditas.com/L3_CaseStudy/Utility/util_functions

# COMMAND ----------

# MAGIC %run /Workspace/Users/rabboni.anant@coditas.com/L3_CaseStudy/Config/config

# COMMAND ----------

# MAGIC %md
# MAGIC ### Getting the latest timestamp details from the Tracker Table for Incremental Processing

# COMMAND ----------

tracker_table = spark.table("l3_case_tracker")
latest_date = tracker_table.filter((F.col("destination") == "customrecord_internal_team") & (F.col("status") == True))\
    .select(F.max("latest_date")).collect()[0][0]

# COMMAND ----------

# MAGIC %md
# MAGIC ### Getting the Required Columns for the target table from the config file 

# COMMAND ----------

CUSTOMRECORD_INTERNAL_TEAM_COLUMNS = SILVER["CUSTOMRECORD_INTERNAL_TEAM_COLUMNS"]

# COMMAND ----------

# MAGIC %md
# MAGIC ### Reading only the Relevant Tables from bronze layer,<br> with incremental Logic using date from the Tracker Table

# COMMAND ----------

if latest_date is None:
    project_role_for_team_members_df = spark.read.format("delta").load("s3://l3-case-study-bucket-rabboni/bronze/synthetic_migration_dataset_projectroleforteammembers/")
    projects_df = spark.read.format("delta").load("s3://l3-case-study-bucket-rabboni/bronze/synthetic_migration_dataset_Projects/")
    project_team_df = spark.read.format("delta").load("s3://l3-case-study-bucket-rabboni/bronze/synthetic_migration_dataset_Projectteam/")
    users_df = spark.read.format("delta").load("s3://l3-case-study-bucket-rabboni/bronze/synthetic_migration_dataset_users/")
else:
    project_role_for_team_members_df = spark.read.format("delta").load("s3://l3-case-study-bucket-rabboni/bronze/synthetic_migration_dataset_projectroleforteammembers/")\
        .filter(F.col("ingestion_date") > latest_date)

    projects_df = spark.read.format("delta").load("s3://l3-case-study-bucket-rabboni/bronze/synthetic_migration_dataset_Projects/")\
        .filter(F.col("ingestion_date") > latest_date)

    project_team_df = spark.read.format("delta").load("s3://l3-case-study-bucket-rabboni/bronze/synthetic_migration_dataset_Projectteam/")\
        .filter(F.col("ingestion_date") > latest_date)

    users_df = spark.read.format("delta").load("s3://l3-case-study-bucket-rabboni/bronze/synthetic_migration_dataset_users/")\
        .filter(F.col("ingestion_date") > latest_date)


# COMMAND ----------

# MAGIC %md
# MAGIC ### Applying Transformation Logic according to the Target Table definition

# COMMAND ----------

w = Window.partitionBy("project.projectsid", "team.userid_", "team.role_").orderBy("project.projectsid")
customrecord_internal_team = (
    projects_df.alias("project").join(project_team_df.alias("team"), F.col("project.projectsid") == F.col("team.projectsid_"))
    .withColumn("row", F.row_number().over(w)).filter(F.col("row") == 1).drop("row")
    .drop("team.role_")

    .join(users_df.alias("user"), F.col("team.userid_") == F.col("user.userid"))
    .filter(F.col("user.bbpersonid").isNotNull())
)

# COMMAND ----------

assignment_equivalent = (
    customrecord_internal_team.groupBy("project.projectsid", "team.userid_").agg(F.round(F.max("team.assignmentEquivalent"),2).alias("assignment_equivalent"))
)

# COMMAND ----------

assignment_equivalent.display()

# COMMAND ----------

customrecord_internal_team = (
    assignment_equivalent.alias("assign").join(project_team_df.alias("team"), F.col("assign.projectsid") == F.col("team.projectsid_"))
    .join(project_role_for_team_members_df.alias("role"), F.col("team.role_") == F.col("role.id"))
)

# COMMAND ----------

customrecord_internal_team = (
    customrecord_internal_team.withColumn("generating", F.when(((F.col("role.id") == 1) | (F.col("role.id") == 2)| (F.col("role.id") == 3) & (F.col("originatingconsultant") == 1)), "yes").otherwise("no"))
    .drop(F.col("projectsid"))
    .drop(F.col("project.ingestion_date"))

    .join(projects_df.alias("project"), F.col("team.projectsid_") == F.col("project.projectsid"))
    .join(users_df.alias("user"), F.col("team.userid_") == F.col("user.userid"))

    .withColumn("execution", F.when(F.col("project.status_") == 0, "No").otherwise("Yes"))
    .withColumn("execution", F.when(((F.col("role.id") == 1) | 
                                     (F.col("role.id") == 2)| 
                                     (F.col("role.id") == 3) | 
                                     (F.col("role.id") == 7) |
                                     (F.col("role.id") == 8) | 
                                     (F.col("role.id") == 11)) 
                                    & (F.col("assignment_equivalent").isNotNull()), "yes").otherwise("No"))    
    
    .withColumn("project_status", F.when(F.col("project.status_") == 1, "Open").otherwise("Closed"))
    .withColumn("project_description", F.when(F.col("project.projectsdescription") == 1, "Lead").otherwise("Assignment"))
    .withColumn("email_address", F.lower("user.emailaddress"))
    )



# COMMAND ----------

customrecord_internal_team = customrecord_internal_team.select(CUSTOMRECORD_INTERNAL_TEAM_COLUMNS)

# COMMAND ----------

# MAGIC %md
# MAGIC ### Implementing SCD Type 1 for Incremental Loads <br> Invoking the Function to Write Target tables and update the Tracker Table for full Load
# MAGIC

# COMMAND ----------

name_of_table = SILVER["CUSTOMRECORD_INTERNAL_TEAM_TABLE"]
if latest_date is not None:
    incoming_table = customrecord_internal_team
    table_path = SILVER["CUSTOMRECORD_INTERNAL_TEAM_PATH"]
    delta_table = DeltaTable.forPath(spark, table_path)
    (
        delta_table.alias("old").merge(
            incoming_table.alias("new"),
            """
            old.projectsid = new.projectsid and
            old.userid = new.userid
            """,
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
    create_tracker_record_and_write(customrecord_internal_team, name_of_table)