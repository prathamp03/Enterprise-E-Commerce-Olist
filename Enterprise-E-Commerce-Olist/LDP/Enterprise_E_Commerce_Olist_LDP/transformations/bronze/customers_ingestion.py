import dlt 

@dlt.table(
    name = "olist_catalog.bronze.customers_bronze"
)
def customers_bronze():
    return(
        spark.readStream.format("cloudFiles")
        .option("cloudFiles.format", "csv")
        .load("s3://olist-pp1/olist-dataset/customers")
    )