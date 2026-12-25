# Databricks notebook source
# MAGIC %md
# MAGIC # 01 · Schema and landing area
# MAGIC
# MAGIC Creates the schema and the volume that receives files.

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT current_catalog(), current_schema();

# COMMAND ----------

# MAGIC %sql
# MAGIC CREATE SCHEMA IF NOT EXISTS internet_observatory;

# COMMAND ----------

# MAGIC %sql
# MAGIC CREATE VOLUME IF NOT EXISTS internet_observatory.landing;

# COMMAND ----------

# MAGIC %sql
# MAGIC LIST '/Volumes/workspace/internet_observatory/landing/';
