# Databricks notebook source
# DBTITLE 1,Fact sales overview
# MAGIC %md
# MAGIC # Fact Sales
# MAGIC
# MAGIC Silver ko charon dims se join karo, sirf keys aur measures lo, aur SCD Type 1 (MERGE on OrderID) se `gold1/fact_sales` mein save karo.

# COMMAND ----------

# DBTITLE 1,Imports and paths
from delta.tables import DeltaTable

silver_path = 'abfss://silver1@cfstorageaccounts.dfs.core.windows.net/salesdata'
gold = 'abfss://gold1@cfstorageaccounts.dfs.core.windows.net/'
gold_path = gold + 'fact_sales'

# COMMAND ----------

# DBTITLE 1,Read silver and dims
df_silver = spark.read.parquet(silver_path)

df_customer = spark.read.format('delta').load(gold + 'dim_customer')
df_product  = spark.read.format('delta').load(gold + 'dim_product')
df_date     = spark.read.format('delta').load(gold + 'dim_date')
df_region   = spark.read.format('delta').load(gold + 'dim_region')

# COMMAND ----------

# DBTITLE 1,Join with all dims and select columns
# business key se join karo, dim se sirf surrogate key aayegi
df_fact = df_silver.join(df_customer, df_silver.CustomerID == df_customer.CustomerID, 'left') \
                   .join(df_product,  df_silver.ProductID  == df_product.ProductID,   'left') \
                   .join(df_date,     df_silver.OrderDate  == df_date.OrderDate,      'left') \
                   .join(df_region,   df_silver.Region     == df_region.Region,       'left') \
                   .select(df_silver.OrderID,
                           df_customer.Dim_Customer_Key,
                           df_product.Dim_Product_Key,
                           df_date.Dim_Date_Key,
                           df_region.Dim_Region_Key,
                           df_silver.Quantity,
                           df_silver.UnitPrice,
                           df_silver.Discount,
                           df_silver.TotalAmount,
                           df_silver.PaymentMethod)
display(df_fact)

# COMMAND ----------

# DBTITLE 1,SCD Type 1 upsert (MERGE)
# gold mein fact pehle se hai -> OrderID par MERGE, nahi hai -> pehli baar save
if DeltaTable.isDeltaTable(spark, gold_path):
    dlt_obj = DeltaTable.forPath(spark, gold_path)
    dlt_obj.alias('trg').merge(df_fact.alias('src'), 'trg.OrderID = src.OrderID') \
           .whenMatchedUpdateAll() \
           .whenNotMatchedInsertAll() \
           .execute()
    print('Merge done')
else:
    df_fact.write.format('delta').mode('overwrite').save(gold_path)
    print('Table created')

# COMMAND ----------

# DBTITLE 1,Verify
df_gold = spark.read.format('delta').load(gold_path)
print('rows:', df_gold.count())
print('unique orders:', df_gold.select('OrderID').distinct().count())
display(df_gold)