#================================================================================================================
#                           Delivery & Logistics Metrics
#================================================================================================================

import dlt 
from pyspark.sql.functions import *
from pyspark.sql.window import Window

@dlt.table(
    name = "olist_catalog.gold.delivery_metrics_gold"
)
def delivery_metrics_gold():
    df_customers = dlt.read("olist_catalog.silver.customers_silver")
    df_orders = dlt.read("olist_catalog.silver.orders_silver")
    df_order_items = dlt.read("olist_catalog.silver.order_items_silver")

    # join required tables for getting final logistics table:
    df_logistics = df_order_items.join(df_orders, "order_id").join(df_customers, "customer_id")

    # select required columns:
    df_logistics = df_logistics.select(
        df_customers["customer_state"],
        df_orders["actual_delivery_days"],
        df_orders["order_status"],
        df_orders["order_delivered_customer_date"],
        df_orders["order_estimated_delivery_date"],
        df_order_items["order_id"],
        df_order_items["freight_value"]
    ).filter(col("order_status") == "delivered")

    # calculate delay days:
    df_calculated = df_logistics\
                    .withColumn("delay_days",datediff(col("order_delivered_customer_date"), col("order_estimated_delivery_date")))
    
    # calculate metrics:
    df_del_metrics_gold = df_calculated\
                            .groupBy("customer_state")\
                            .agg(
                                countDistinct(col("order_id")).alias("total_orders"),
                                round(avg(col("actual_delivery_days")), 2).alias("avg_delivery_days"),
                                round(avg(col("delay_days")), 2).alias("avg_delay_days"),
                                round(avg(col("freight_value")), 2).alias("avg_freight_value")
                            )
    
    return df_del_metrics_gold

 
    