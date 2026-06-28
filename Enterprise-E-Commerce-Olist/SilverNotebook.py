# Databricks notebook source
from pyspark.sql.functions import *
from pyspark.sql.types import *

# COMMAND ----------

df_prod = spark.read.format("delta")\
.option("header", True)\
.option("inferSchema", True)\
.load("/Volumes/workspace/bronze/bronzevolume/products/data/")

display(df_prod)

# COMMAND ----------

df_prod_trans = spark.read.format("delta")\
        .option("header", True)\
        .option("inferSchema", True)\
        .load("/Volumes/workspace/bronze/bronzevolume/product_category_translation/data")

display(df_prod_trans)

# COMMAND ----------

df_prod = df_prod.join(df_prod_trans, "product_category_name", "left" )\
    .withColumn("category_name", coalesce(col("product_category_name_english"), col("product_category_name"), lit("Unknown")))\
    .drop("product_category_name", "product_category_name_english", "_rescued_data")
display(df_prod)

# COMMAND ----------

# MAGIC %md
# MAGIC # **Geolocation Transformation**

# COMMAND ----------

df_location = spark.read.format("delta")\
    .option("header", True)\
    .option("inferSchema", True)\
    .load("/Volumes/workspace/bronze/bronzevolume/geolocation/data/")

display(df_location)

# COMMAND ----------

df_geo_silver = df_location.groupBy("geolocation_zip_code_prefix")\
                .agg(
                    avg(col("geolocation_lat")).alias("lat"),
                    avg(col("geolocation_lng")).alias("lng"),
                    first(col("geolocation_city")).alias("city"),
                    first(col("geolocation_state")).alias("state")
                )
display(df_geo_silver)

# COMMAND ----------

# MAGIC %md
# MAGIC # **Orders Transformations**

# COMMAND ----------

df_orders = spark.read.format("delta")\
    .option("header", True)\
    .option("inferSchema", True)\
    .load("/Volumes/workspace/bronze/bronzevolume/orders/data/")

display(df_orders)

# COMMAND ----------

df_orders_silver = df_orders\
    .withColumn("order_purchase_timestamp", to_timestamp(col("order_purchase_timestamp")))\
    .withColumn("order_approved_at", to_timestamp(col("order_approved_at")))\
    .withColumn("order_delivered_carrier_date", to_timestamp(col("order_delivered_carrier_date")))\
    .withColumn("order_delivered_customer_date", to_timestamp(col("order_delivered_customer_date")))\
    .withColumn("order_estimated_delivery_date", to_timestamp(col("order_estimated_delivery_date")))\
    .withColumn("actual_delivery_days", 
                datediff( col("order_delivered_customer_date"), col("order_purchase_timestamp") )
                )\
    .drop(col("_rescued_data"))

display(df_orders_silver)
    

# COMMAND ----------

# MAGIC %md
# MAGIC ## **Create fact_sales table from orders and order_items**

# COMMAND ----------

order_items = spark.read.format("delta")\
        .option("header", True)\
        .option("inferSchema", True)\
        .load("/Volumes/workspace/bronze/bronzevolume/order_items/data/")\

display(order_items)
    


# COMMAND ----------

fact_sales = order_items.join(df_orders_silver, "order_id", "left")\
                    .select(
                        order_items["*"],
                        df_orders_silver["order_status"],
                        df_orders_silver["order_purchase_timestamp"],
                        df_orders_silver["customer_id"]

                    )\
                    .drop(col("_rescued_data"))
display(fact_sales)

# COMMAND ----------

# MAGIC %md
# MAGIC # **customers transformation**

# COMMAND ----------

df_customers = spark.read.format("delta")\
        .option("header", True)\
        .option("inferSchema", True)\
        .load("/Volumes/workspace/bronze/bronzevolume/customers/data/")

display(df_customers)

# COMMAND ----------

from pyspark.sql.window import Window

dim_customers = df_customers\
    .join(df_orders_silver, "customer_id", "inner")\
    .select(
        df_customers["customer_unique_id"],
        df_customers["customer_zip_code_prefix"],
        df_customers["customer_city"],
        df_customers["customer_state"],
        df_orders_silver["order_purchase_timestamp"]
    )\
    .drop(col("_rescued_data"))

window_spec = Window.partitionBy("customer_unique_id")\
                    .orderBy("order_purchase_timestamp")

dim_customers_silver = dim_customers\
                        .withColumn("rank", row_number().over(window_spec))\
                        .filter(col("rank") == 1)\
                        .drop(col("rank"), col("order_purchase_timestamp"))

display(dim_customers_silver)

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT * FROM olist_catalog.gold.customer_rfm_gold

# COMMAND ----------

df_reviews = spark.read.format("delta")\
        .option("header", True)\
        .option("inferSchema", True)\
        .load("/Volumes/workspace/bronze/bronzevolume/reviews/data/")
    
display(df_reviews)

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

display(df_reviews_silver)
