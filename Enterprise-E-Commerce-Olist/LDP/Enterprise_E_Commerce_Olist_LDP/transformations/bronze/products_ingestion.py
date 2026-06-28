import dlt 

@dlt.table(
    name = "olist_catalog.bronze.products_bronze"
)
def products_bronze():
    return(
        spark.readStream.format("cloudFiles")
        .option("cloudFiles.format", "csv")
        .load("s3://olist-pp1/olist-dataset/products")
    )