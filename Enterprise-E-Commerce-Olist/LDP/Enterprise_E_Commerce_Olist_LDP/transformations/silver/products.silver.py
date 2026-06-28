import dlt 
from pyspark.sql.functions import *

@dlt.table(
    name = "olist_catalog.silver.products_silver"
)
def products_silver():
    df_products = spark.readStream.table("olist_catalog.bronze.products_bronze")
    df_pct = spark.read.table("olist_catalog.silver.pct_silver")
    df_products_silver = df_products.join(df_pct, "product_category_name", "left")\
        .withColumn("category_name", coalesce(col("product_category_name_english"), col("product_category_name"), lit("Unknown")))\
        .drop("product_category_name", "product_category_name_english", "_rescued_data")
    return df_products_silver
   