import dlt 
from pyspark.sql.functions import *

@dlt.table(
    name = "olist_catalog.silver.orders_silver"
)

@dlt.expect_or_drop("valid_order_id", "order_id IS NOT NULL") # ensure data quality 

def orders_silver():
    df_orders = spark.readStream.table("olist_catalog.bronze.orders_bronze")
    df_orders =  df_orders\
        .withColumn("order_purchase_timestamp", to_timestamp(col("order_purchase_timestamp")))\
        .withColumn("order_approved_at", to_timestamp(col("order_approved_at")))\
        .withColumn("order_delivered_carrier_date", to_timestamp(col("order_delivered_carrier_date")))\
        .withColumn("order_delivered_customer_date", to_timestamp(col("order_delivered_customer_date")))\
        .withColumn("order_estimated_delivery_date", to_timestamp(col("order_estimated_delivery_date")))\
        .withColumn("actual_delivery_days", 
                    datediff( col("order_delivered_customer_date"), col("order_purchase_timestamp") )
                    )\
        .drop(col("_rescued_data"))
    return df_orders
    