#================================================================================================================
#                           Sellers Performance
#================================================================================================================

import dlt 
from pyspark.sql.functions import *

@dlt.table(
    name = "olist_catalog.gold.sellers_performance_gold"
)
def sellers_performance_gold():
    df_sellers = dlt.read("olist_catalog.silver.sellers_silver")
    df_order_items = dlt.read("olist_catalog.silver.order_items_silver")
    df_orders = dlt.read("olist_catalog.silver.orders_silver")
    df_reviews = dlt.read("olist_catalog.silver.reviews_silver")

    # join required tables and select required columns:
    df_sellers_performance = df_sellers.join(df_order_items, "seller_id").join(df_orders, "order_id").join(df_reviews, "order_id", "left")\
    .select(
        df_sellers["seller_id"],
        df_order_items["price"],
        df_orders["order_delivered_customer_date"],
        df_orders["order_estimated_delivery_date"],
        df_reviews["review_score"]
    )

    # create late flag column to get deliveries which are not on time:
    df_sellers_performance = df_sellers_performance\
        .withColumn("late_flag", when(
            (col("order_delivered_customer_date").isNotNull()) &
            (col("order_delivered_customer_date") > col("order_estimated_delivery_date")), 1
        ).otherwise(0) )
    
    # calculate required metrics :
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

    return df_sellers_performance