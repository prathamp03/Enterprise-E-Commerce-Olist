import dlt

@dlt.table(
    name = "olist_catalog.bronze.pct_bronze"
)
def pct_bronze():
    return(
        spark.readStream.format("cloudFiles")
        .option("cloudFiles.format", "csv")
        .load("s3://olist-pp1/olist-dataset/product_category_translation")
    )