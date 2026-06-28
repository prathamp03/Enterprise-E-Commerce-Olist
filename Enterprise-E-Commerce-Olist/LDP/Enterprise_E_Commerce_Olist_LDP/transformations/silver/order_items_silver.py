import dlt 
from pyspark.sql.functions import *
from pyspark.sql.types import DoubleType

# ensure data quality :
expectations = {
    "rule1": "order_id IS NOT NULL",
    "rule2" : "price > 0",
    "rule2" : "freight_value > 0"
}

@dlt.table(
    name = "olist_catalog.silver.order_items_silver"
)

@dlt.expect_all_or_drop(expectations)

def order_items_silver():
    df_order_items = spark.readStream.table("olist_catalog.bronze.order_items_bronze")
    df_order_items = df_order_items.withColumn("price", col("price").cast(DoubleType()))\
        .withColumn("freight_value", col("freight_value").cast(DoubleType()))\
        .withColumn("shipping_limit_date", to_timestamp(col("shipping_limit_date")))\
        .drop(col("_rescued_data"))
    return df_order_items