# Databricks notebook source
from pyspark.sql.functions import *
from pyspark.sql.types import *

# COMMAND ----------

# MAGIC %sql
# MAGIC CREATE CATALOG IF NOT EXISTS olist_catalog

# COMMAND ----------

# MAGIC %sql
# MAGIC CREATE SCHEMA IF NOT EXISTS olist_catalog.bronze;
# MAGIC CREATE SCHEMA IF NOT EXISTS olist_catalog.silver;
# MAGIC CREATE SCHEMA IF NOT EXISTS olist_catalog.gold;

# COMMAND ----------

# MAGIC %sql
# MAGIC CREATE VOLUME workspace.gold.goldvolume

# COMMAND ----------

dbutils.fs.mkdirs("/Volumes/workspace/raw/rawvolume/rawdata/airports")

# COMMAND ----------

# MAGIC %sql
# MAGIC CREATE SCHEMA workspace.gold

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT * FROM delta.`/Volumes/workspace/bronze/bronzevolume/passengers/data/`

# COMMAND ----------

spark.read.format("csv")\
.option("header", True)\
.option("inferSchema", True)\
.load("/Volumes/workspace/raw/rawvolume/rawdata/train_transaction/train_transaction.csv")\
.display()

# COMMAND ----------

spark.read.format("csv")\
.option("header", True)\
.option("inferSchema", True)\
.load("/Volumes/workspace/raw/rawvolume/rawdata/train_identity/train_identity.csv")\
.display()

# COMMAND ----------

spark.read.format("delta")\
.option("header", True)\
.option("inferSchema", True)\
.load("/Volumes/workspace/bronze/bronzevolume/product_category_translation/data/")\
.display()

# COMMAND ----------

# MAGIC %sql
# MAGIC CREATE SCHEMA workspace.ldp