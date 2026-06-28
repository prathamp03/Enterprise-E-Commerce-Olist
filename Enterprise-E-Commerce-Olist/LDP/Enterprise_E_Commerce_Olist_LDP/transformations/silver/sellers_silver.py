import dlt
from pyspark.sql.functions import *

@dlt.table(
    name = "olist_catalog.silver.sellers_silver"
)
def sellers_silver():
    df_sellers = dlt.read("olist_catalog.bronze.sellers_bronze")
    return(
        df_sellers.drop(col("_rescued_data"))
    )