# Databricks notebook source
# MAGIC %md
# MAGIC ### Landing Layer S3 Path

# COMMAND ----------

LANDING = {
    "FILE_PATH" : 's3://l3-case-study-bucket-rabboni/landing/'
}

# COMMAND ----------

# MAGIC %md
# MAGIC ## Bronze Layer S3 Path

# COMMAND ----------

BRONZE = {
    "BRONZE_WRITE_PATH" : "s3://l3-case-study-bucket-rabboni/bronze/"
}



# COMMAND ----------

# MAGIC %md
# MAGIC

# COMMAND ----------

SILVER = {
    "SILVER_WRITE_PATH" : "s3://l3-case-study-bucket-rabboni/silver/",
    "CUSTOMRECORD_PROJECT_L2C_PATH" : "s3://l3-case-study-bucket-rabboni/silver/customrecord_project_l2c/",
    "CUSTOMRECORD_INTERNAL_TEAM_PATH" : "s3://l3-case-study-bucket-rabboni/silver/customrecord_internal_team/",
    "CUSTOMRECORD_MILESTONE_ADV_NONSEARCH_PATH" : "s3://l3-case-study-bucket-rabboni/silver/customrecord_milestonerate_adv_nonsearch/",

    "CUSTOMRECORD_PROJECT_L2C_COLUMNS" : ["projectsid", "name", "all_installment_paid_date", "add_industry", "project_reviewed_by_bbid", "execution_completion", "executing_office", "confidential_check", "project_status", "project_description", "project.ingestion_date"],
    
    "MILESTONERATE_ADV_NONSEARCH_COLUMNS" : ["projectsid", "feesid", "mafeesid", "financial_component", "feeper_component", "advisory_interview_component", "advisory_session_component", "project.ingestion_date"],

    "CUSTOMRECORD_INTERNAL_TEAM_COLUMNS" : ["project.projectsid", "userid", "bbpersonid", "assignment_equivalent", "generating", "execution", "project_status", "project_description", "email_address", "user.ingestion_date"],

    "CUSTOMRECORD_PROJECT_L2C_TABLE" : "customrecord_project_l2c",
    "CUSTOMRECORD_INTERNAL_TEAM_TABLE": "customrecord_internal_team",
    "CUSTOMRECORD_MILESTONERATE_ADV_NONSEARCH":"customrecord_milestonerate_adv_nonsearch",
    
}

# COMMAND ----------

API_DATA = {
    "CUSTOMRECORD_INTERNAL_TEAM_PATH" : "s3://l3-case-study-bucket-rabboni/api_data/customrecord_internal_team/",
    "CUSTOMRECORD_PROJECT_L2C_PATH" : "s3://l3-case-study-bucket-rabboni/api_data/customrecord_project_l2c/",
    "CUSTOMRECORD_MILESTONE_ADV_NONSEARCH_PATH" : "s3://l3-case-study-bucket-rabboni/api_data/milestonerate_adv_nonsearch/",
}

# COMMAND ----------

PARQUET_DATA = {
    "CUSTOMRECORD_INTERNAL_TEAM_PATH" : "s3://l3-case-study-bucket-rabboni/analysis_data/customrecord_internal_team/",
    "CUSTOMRECORD_PROJECT_L2C_PATH" : "s3://l3-case-study-bucket-rabboni/analysis_data/customrecord_project_l2c/",
    "CUSTOMRECORD_MILESTONE_ADV_NONSEARCH_PATH" : "s3://l3-case-study-bucket-rabboni/analysis_data/milestonerate_adv_nonsearch/",
}