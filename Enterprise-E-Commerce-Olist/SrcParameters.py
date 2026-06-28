# Databricks notebook source
src_array = [
    {"src" : "customers"},
    {"src" : "geolocation"},
    {"src" : "order_items"},
    {"src" : "orders"},
    {"src" : "payments"},
    {"src" : "product_category_translation"},
    {"src" : "products"},
    {"src" : "reviews"},
    {"src" : "sellers"}
]

# COMMAND ----------

dbutils.jobs.taskValues.set(key="output_key", value=src_array)