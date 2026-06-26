# Databricks notebook source
# MAGIC %run /Workspace/Users/rabboni.anant@coditas.com/L3_CaseStudy/Config/config

# COMMAND ----------

customrecord_internal_team = spark.read.format("delta").load(SILVER["CUSTOMRECORD_INTERNAL_TEAM_PATH"])
customrecord_milestone_adv_nonsearch = spark.read.format("delta").load(SILVER["CUSTOMRECORD_MILESTONE_ADV_NONSEARCH_PATH"])
customrecord_project_l2c = spark.read.format("delta").load(SILVER["CUSTOMRECORD_PROJECT_L2C_PATH"])


# COMMAND ----------

customrecord_internal_team.write.format("json").mode("overwrite").save(API_DATA["CUSTOMRECORD_INTERNAL_TEAM_PATH"])
customrecord_project_l2c.write.format("json").mode("overwrite").save(API_DATA["CUSTOMRECORD_PROJECT_L2C_PATH"])
customrecord_milestone_adv_nonsearch.write.format("json").mode("overwrite").save(API_DATA["CUSTOMRECORD_MILESTONE_ADV_NONSEARCH_PATH"])