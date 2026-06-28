#================================================================================================================
#                           Customer Recency Frequency Monetary (RFM) Analysis
#================================================================================================================

import dlt 
from pyspark.sql.functions import *
# from pyspark import pipelines as dp

@dlt.table(      
    name = "olist_catalog.gold.customer_rfm_gold"
)
def customer_rfm_gold():
    df_customers = dlt.read("olist_catalog.silver.customers_silver")
    df_orders = dlt.read("olist_catalog.silver.orders_silver")
    df_order_items = dlt.read("olist_catalog.silver.order_items_silver")

    # customer transactions (who bought, when and how much) :
    df_customer_transactions = df_customers.join(df_orders, "customer_id").join(df_order_items, "order_id")\
        .select(
            df_customers["customer_unique_id"],
            df_orders["order_purchase_timestamp"],
            df_order_items["price"]
        )
    
    # max_date = df_customer_transactions.select(max("order_purchase_timestamp")).collect()[0][0]   
    # do not use collect here, it breaks pipeline by going against lazy-evaluation mechanism

    # create a new dataframe of "max_date" with only one column :
    df_max_date = df_customer_transactions.select(max("order_purchase_timestamp").alias("max_date")) 

    # cross join the above max_date dataframe with customer_transactions dataframe to get max_date column in customer_transactions dataframe:
    df_calculated = df_max_date.crossJoin(df_customer_transactions)

    # calculate recency in days and filter out records which are within 180 days:
    recency_days = df_calculated.withColumn("recency_days", datediff(col("max_date"), col("order_purchase_timestamp")) )
    df_filtered = recency_days.filter(col("recency_days") <= 180)

    # calculate RFM scores:
    df_customer_rfm = df_filtered.groupBy(col("customer_unique_id")).agg(
        min(col("recency_days")).alias("recency"),
        countDistinct(col("order_purchase_timestamp")).alias("frequency"),
        sum(col("price")).alias("monetary")
    )
    
    # final gold table with customer_segment column:
    df_customer_rfm_gold = df_customer_rfm\
        .withColumn("customer_segment",
                    when((col("recency") <= 30) & (col("frequency") >= 5) & (col("monetary") >= 1000), "VIP")
                    .when((col("recency") <= 60) & (col("frequency") >= 3) & (col("monetary") >= 1000), "Loyal")
                    .when((col("recency") <= 200) , "At Risk")
                    .otherwise("Churned")
                    )
    
    return df_customer_rfm_gold