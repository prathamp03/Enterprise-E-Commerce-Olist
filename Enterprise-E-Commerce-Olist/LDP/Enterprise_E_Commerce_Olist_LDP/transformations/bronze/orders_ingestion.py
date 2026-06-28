import dlt 

@dlt.table(
    name = "olist_catalog.bronze.orders_bronze"
)
def orders_bronze():
    return(
        spark.readStream.format("cloudFiles")
        .option("cloudFiles.format", "csv")
        .load("s3://olist-pp1/olist-dataset/orders")
    )