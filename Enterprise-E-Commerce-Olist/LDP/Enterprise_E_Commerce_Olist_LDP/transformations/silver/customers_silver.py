import dlt
from pyspark.sql.functions import * 

# ensure data quality :
expectations = {
    "rule1" : "customer_id IS NOT NULL",
    "rule2" : "customer_unique_id IS NOT NULL"
}

@dlt.table(
    name = "olist_catalog.silver.customers_silver"
)

@dlt.expect_all_or_drop(expectations)

def customers_silver():
    df = spark.readStream.table("olist_catalog.bronze.customers_bronze")
    df = df.select(
        col("customer_id").alias("customer_id"),
        col("customer_unique_id").alias("customer_unique_id"),
        col("customer_zip_code_prefix").alias("customer_zip_code_prefix"),
        col("customer_city").alias("customer_city"),
        col("customer_state").alias("customer_state"),
    )
    return df