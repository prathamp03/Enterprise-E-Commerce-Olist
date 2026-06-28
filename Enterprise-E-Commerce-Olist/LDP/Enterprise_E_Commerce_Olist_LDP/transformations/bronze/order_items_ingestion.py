import dlt 

@dlt.table(
    name = "olist_catalog.bronze.order_items_bronze"
)
def order_items_bronze():
    return(
        spark.readStream.format("cloudFiles")
        .option("cloudFiles.format", "csv")
        .load("s3://olist-pp1/olist-dataset/order_items")
    )