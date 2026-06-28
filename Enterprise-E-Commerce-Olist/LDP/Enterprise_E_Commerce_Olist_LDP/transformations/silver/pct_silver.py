import dlt 
from pyspark.sql.functions import *

@dlt.table(
    name = "olist_catalog.silver.pct_silver"
)
def pct_silver():
    df_pct = spark.readStream.table("olist_catalog.bronze.pct_bronze")
    df_pct = df_pct.drop(col("_rescued_data"))
    return df_pct
 