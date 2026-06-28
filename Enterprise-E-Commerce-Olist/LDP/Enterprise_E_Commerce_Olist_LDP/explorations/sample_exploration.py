# Databricks notebook source
# MAGIC %sql
# MAGIC SELECT * FROM olist_catalog.gold.customer_rfm_gold
# MAGIC WHERE customer_segment = "At Risk"

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT * FROM olist_catalog.bronze.sellers_bronze

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT * FROM olist_catalog.bronze.reviews_bronze

# COMMAND ----------

df_reviews = spark.read.format("delta")\
        .option("header", True)\
        .option("inferSchema", True)\
        .load("/Volumes/workspace/bronze/bronzevolume/reviews/data/")
    

# COMMAND ----------

from pyspark.sql.functions import *
from pyspark.sql.window import Window 
from pyspark.sql.types import IntegerType

df_reviews = df_reviews\
    .withColumn("review_score_clean",when(
        trim(col("review_score")).rlike("^[1-5]$"), col("review_score").cast("int")
    ).otherwise(lit(None)) )\
    .withColumn("review_creation_date_clean", when(
        col("review_creation_date").cast("string").rlike(r"^\d{4}-\d{2}-\d{2}"), to_timestamp("review_creation_date")
    ).otherwise(lit(None)))\
    .drop("_rescued_data")

w = Window.partitionBy("order_id").orderBy(asc("review_creation_date_clean"))

df_reviews_silver = df_reviews\
                    .filter(col("review_score_clean").isNotNull() & col("review_creation_date_clean").isNotNull())\
                    .withColumn("rank", row_number().over(w))\
                    .filter(col("rank") == 1)\
                    .drop(col("rank"), col("review_score") ,col("review_creation_date"))

display(df_reviews_silver.count())


# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT COUNT(*) FROM olist_catalog.bronze.reviews_bronze

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT * FROM olist_catalog.silver.orders_silver
# MAGIC WHERE order_delivered_customer_date IS NULL

# COMMAND ----------

from pyspark.sql.functions import *

df_sellers = spark.read.format("delta").option("header", True).option("inferSchema", True).load("/Volumes/workspace/bronze/bronzevolume/sellers/data")
df_order_items = spark.read.format("delta").option("header", True).option("inferSchema", True).load("/Volumes/workspace/bronze/bronzevolume/order_items/data")
df_orders = spark.read.format("delta").option("header", True).option("inferSchema", True).load("/Volumes/workspace/bronze/bronzevolume/orders/data")
df_reviews = spark.read.format("delta").option("header", True).option("inferSchema", True).load("/Volumes/workspace/bronze/bronzevolume/reviews/data")

df_sellers_performance = df_sellers.join(df_order_items, "seller_id").join(df_orders, "order_id").join(df_reviews, "order_id", "left")\
.select(
    df_sellers["seller_id"],
    df_order_items["price"],
    df_orders["order_delivered_customer_date"],
    df_orders["order_estimated_delivery_date"],
    df_reviews["review_score"]
)

df_sellers_performance = df_sellers_performance\
    .withColumn("late_flag", when(
        (col("order_delivered_customer_date").isNotNull()) &
        (col("order_delivered_customer_date") > col("order_estimated_delivery_date")), 1
    ).otherwise(0) )

df_sellers_performance = df_sellers_performance\
    .groupBy(col("seller_id")).agg(
        round(sum(col("price")), 2).alias("total_sales_amount"),
        round(avg(col("review_score")), 2).alias("avg_review_score"),
        avg(col("late_flag")).alias("avg_late_flag")
    )\
    .withColumn("avg_on_time_delivery_rate", concat( format_number((lit(100) - col("avg_late_flag")*100), 2), lit("%") ))\
    .drop(col("avg_late_flag"))\
    .select(
        col("seller_id"),
        col("total_sales_amount"),
        col("avg_review_score"),
        col("avg_on_time_delivery_rate")
    )

display(df_sellers_performance.groupBy("seller_id").agg(count(col("seller_id")).alias("count")).filter(col("count") > 1))

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT * FROM olist_catalog.silver.customers_scd_silver
# MAGIC WHERE __END_AT IS NULL

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT * FROM olist_catalog.silver.orders_silver