import dlt 
from pyspark.sql.functions import *

@dlt.view(
    name = "customers_scd_silver_view"
)
def customers_scd_silver_view():
    df_customers_silver = spark.readStream.table("olist_catalog.silver.customers_silver")
    df_orders_silver = spark.readStream.table("olist_catalog.silver.orders_silver")
    df = df_customers_silver.join(df_orders_silver,"customer_id", "inner")\
        .select(
             df_customers_silver["customer_unique_id"],
             df_customers_silver["customer_zip_code_prefix"],
             df_customers_silver["customer_city"],
             df_customers_silver["customer_state"],
             df_orders_silver["order_purchase_timestamp"]
        )
    return df

# SCD-2 :
dlt.create_streaming_table(
    name = "olist_catalog.silver.customers_scd_silver"
)
dlt.create_auto_cdc_flow(
    target = "olist_catalog.silver.customers_scd_silver",
    source = "customers_scd_silver_view",
    keys = ["customer_unique_id"],
    sequence_by = col("order_purchase_timestamp"),
    stored_as_scd_type = 2,
    track_history_column_list = [
        "customer_zip_code_prefix",
        "customer_city",
        "customer_state"
    ]
)