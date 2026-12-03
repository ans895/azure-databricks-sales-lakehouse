# Databricks notebook source
# DBTITLE 1,Read bronze parquet
from pyspark.sql import functions as f

# COMMAND ----------

df = spark.read.parquet("abfss://bronze1@cfstorageaccounts.dfs.core.windows.net/bronze/rawdata/")
df.show()

# COMMAND ----------

df.printSchema()

# COMMAND ----------

# remove duplicate row in orderid

# COMMAND ----------

df = df.dropDuplicates(["OrderID"])
df.display()

# COMMAND ----------

# remove row null 
# Null: OrderID, CustomerID ya OrderDate null ho to wo row hata do. CustomerName null ho to Unknown likh do.

# COMMAND ----------

df = df.filter(
    (f.col("OrderID").isNotNull()) & 
    (f.col("OrderDate").isNotNull()) &
    (f.col("CustomerID").isNotNull())
)
df = df.fillna({'CustomerName' : 'unknown'})
df.show()

# COMMAND ----------

# Text saaf: saare text columns ke aage-peeche ke spaces hatao, aur CustomerName ko proper case mein karo.

# COMMAND ----------

df = df.withColumn("CustomerName", f.initcap(f.trim(f.col("CustomerName"))))
df.show()

# COMMAND ----------

# Valid data: Quantity aur UnitPrice 0 se bade hon, Discount 0 se 1 ke beech ho. Jo rows galat hon, unhe alag rejected folder mein daalo.

# COMMAND ----------

df = df.filter(
    (f.col("Quantity") > 0) & 
    (f.col("UnitPrice") > 0) & (f.col("Discount") >=0) & (f.col("Discount") <=1 ) 
)

df.display()

# COMMAND ----------

# Naye columns: OrderYear, OrderMonth aur ingestion_date jodo.

# COMMAND ----------

df = df.withColumn("OrderYear", f.year(f.col("OrderDate"))) \
       .withColumn("OrderMonth", f.month(f.col("OrderDate"))) \
       .withColumn("ingestion_date", f.current_date())
df.show()

# COMMAND ----------

# move to silver folder okk

# COMMAND ----------

df.write.format('parquet').mode('overwrite').option('path', 'abfss://silver1@cfstorageaccounts.dfs.core.windows.net/salesdata').save()