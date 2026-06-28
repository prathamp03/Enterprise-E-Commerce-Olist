import dlt
from pyspark.sql.functions import *
from pyspark.sql.window import Window 

@dlt.table(
    name = "olist_catalog.silver.reviews_silver"
)
def reviews_silver():
    df_reviews = dlt.read("olist_catalog.bronze.reviews_bronze")
    df_reviews = df_reviews\
        .withColumn("review_score_clean",when(
            trim(col("review_score")).rlike("^[1-5]$"), col("review_score").cast("int")
        ).otherwise(lit(None)) )\
        .withColumn("review_creation_date_clean", when(
            col("review_creation_date").cast("string").rlike(r"^\d{4}-\d{2}-\d{2}"), to_timestamp("review_creation_date")
        ).otherwise(lit(None)))\
        .drop("_rescued_data")
    
    w = Window.partitionBy("order_id").orderBy(asc("review_creation_date_clean"))

    df_reviews_silver = df_reviews\
                        .filter(col("review_score_clean").isNotNull() & col("review_creation_date_clean").isNotNull())\
                        .withColumn("rank", row_number().over(w))\
                        .filter(col("rank") == 1)\
                        .drop(col("rank"), col("review_score") ,col("review_creation_date"))
    
    return (
        df_reviews_silver.select(
            col("review_id"),
            col("order_id"),
            col("review_score_clean").alias("review_score"),
            col("review_creation_date_clean").alias("review_creation_date")
        )
    )
            
