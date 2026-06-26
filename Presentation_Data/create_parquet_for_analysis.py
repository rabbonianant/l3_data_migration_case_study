# Databricks notebook source
# MAGIC %run /Workspace/Users/rabboni.anant@coditas.com/L3_CaseStudy/Config/config

# COMMAND ----------

customrecord_internal_team = spark.read.format("delta").load(SILVER["CUSTOMRECORD_INTERNAL_TEAM_PATH"])
customrecord_milestone_adv_nonsearch = spark.read.format("delta").load(SILVER["CUSTOMRECORD_MILESTONE_ADV_NONSEARCH_PATH"])
customrecord_project_l2c = spark.read.format("delta").load(SILVER["CUSTOMRECORD_PROJECT_L2C_PATH"])

# COMMAND ----------

customrecord_internal_team.write.format("parquet").mode("overwrite").save(PARQUET_DATA["CUSTOMRECORD_INTERNAL_TEAM_PATH"])
customrecord_project_l2c.write.format("parquet").mode("overwrite").save(PARQUET_DATA["CUSTOMRECORD_PROJECT_L2C_PATH"])
customrecord_milestone_adv_nonsearch.write.format("parquet").mode("overwrite").save(PARQUET_DATA["CUSTOMRECORD_MILESTONE_ADV_NONSEARCH_PATH"])

# COMMAND ----------

# MAGIC %sql
# MAGIC select * from l3_case_tracker

# COMMAND ----------

