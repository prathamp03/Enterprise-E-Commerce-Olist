import dlt 
from pyspark.sql.functions import *

@dlt.table(
    name = "olist_catalog.silver.geolocation_silver"
)
def geolocation_silver():
    df_geo = spark.readStream.table("olist_catalog.bronze.geolocation_bronze")
    df_geo_silver = df_geo.groupBy("geolocation_zip_code_prefix")\
                .agg(
                    avg(col("geolocation_lat")).alias("lat"),
                    avg(col("geolocation_lng")).alias("lng"),
                    first(col("geolocation_city")).alias("city"),
                    first(col("geolocation_state")).alias("state")
                )
    return df_geo_silver