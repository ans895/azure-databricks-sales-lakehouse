# Databricks notebook source
from pyspark.sql import functions as f

# COMMAND ----------

# create a widgets for a incremental 

# COMMAND ----------

dbutils.widgets.text('incremental_flag', '0')

# COMMAND ----------

incremental_flag = dbutils.widgets.get("incremental_flag")
print(incremental_flag)

# COMMAND ----------

# MAGIC %sql
# MAGIC select * from parquet.`abfss://silver1@cfstorageaccounts.dfs.core.windows.net/salesdata`

# COMMAND ----------

# MAGIC %sql
# MAGIC select distinct (CustomerID) as CustomerID,CustomerName,Country from parquet.`abfss://silver1@cfstorageaccounts.dfs.core.windows.net/salesdata`

# COMMAND ----------

# create datafram df_src

# COMMAND ----------

# DBTITLE 1,df_src: one latest row per customer
df_src = spark.sql(
    """  
    -- har CustomerID ki sirf EK row: latest order wala naam/country (agar naam ya country badli ho)
    select CustomerID, CustomerName, Country
    from (
        select CustomerID, CustomerName, Country,
               row_number() over (partition by CustomerID order by OrderDate desc, OrderID desc) as rn
        from parquet.`abfss://silver1@cfstorageaccounts.dfs.core.windows.net/salesdata`
    )
    where rn = 1
    """
)
      

# COMMAND ----------

# left join with df_src and df_sink

# COMMAND ----------

# DBTITLE 1,df_sink: old gold data or empty
from delta.tables import DeltaTable

gold_path = "abfss://gold1@cfstorageaccounts.dfs.core.windows.net/dim_customer"

# path par Delta data hai to gold mein purana data hai
if DeltaTable.isDeltaTable(spark, gold_path):
    # gold mein data hai -> purana data padho
    df_sink = spark.sql("""
        select Dim_Customer_Key, CustomerID, CustomerName, Country
        from delta.`{gold_path}`
    """.format(gold_path=gold_path))
else:
    # pehla run -> same columns, 0 rows
    df_sink = spark.sql("""
        select 1 as Dim_Customer_Key, CustomerID, CustomerName, Country
        from parquet.`abfss://silver1@cfstorageaccounts.dfs.core.windows.net/salesdata`
        where 1 = 2
    """)

df_sink.display()

# COMMAND ----------

df = df_src.join(df_sink, on='CustomerID', how="left").select(df_src['CustomerID'], df_src['CustomerName'], df_src['Country'], df_sink['Dim_Customer_Key'])
df.show()

# COMMAND ----------

# old record

# COMMAND ----------

df_old = df.filter(f.col("Dim_Customer_Key").isNotNull())
df_old.show()

# COMMAND ----------

# new record

# COMMAND ----------

df_new = df.filter(f.col("Dim_Customer_Key").isNull())
df_new.show()

# COMMAND ----------

# get maximum key

# COMMAND ----------

# DBTITLE 1,Max key
# widget par depend nahi: gold (df_sink) ki max key lo. Gold khali hai to max None aata hai -> keys 1 se shuru
max_key = df_sink.agg(f.max('Dim_Customer_Key')).collect()[0][0]
max_value = 1 if max_key is None else max_key + 1
print(max_value)

# COMMAND ----------

# creating a seugorate_key

# COMMAND ----------

# DBTITLE 1,Surrogate key for new records
# sirf NAYE records ko key do (df_new), purano ki key pehle se hai
df_new = df_new.withColumn('Dim_Customer_Key', max_value + f.monotonically_increasing_id())
df_new.show()

# COMMAND ----------

# union old data ko naye data se union kara hai 

# COMMAND ----------

# DBTITLE 1,Union old and new
df_final = df_old.unionByName(df_new)
df_final.show()

# COMMAND ----------

# scd type upsert

# COMMAND ----------

# DBTITLE 1,SCD Type 1 upsert (MERGE)
# SCD Type 1 = upsert: key match hui to UPDATE (naya naam/country), nahi hui to INSERT

# gold ka path (same jo df_sink cell mein hai). Table naam nahi chahiye - hum table register nahi kar rahe, sirf Delta files save kar rahe hain
gold_path = "abfss://gold1@cfstorageaccounts.dfs.core.windows.net/dim_customer"

if DeltaTable.isDeltaTable(spark, gold_path):
    # gold mein data hai -> MERGE
    delta_table = DeltaTable.forPath(spark, gold_path)
    (delta_table.alias('target')
        .merge(df_final.alias('source'), 'target.Dim_Customer_Key = source.Dim_Customer_Key')
        .whenMatchedUpdateAll()
        .whenNotMatchedInsertAll()
        .execute())
    print('Merge done')
else:
    # pehla run -> Delta format mein naya save
    df_final.write.format('delta').mode('overwrite').save(gold_path)
    print('Table created')

# COMMAND ----------

# DBTITLE 1,Verify dim_customer
# check: rows, unique keys, unique customers - teeno barabar hone chahiye
df_gold = spark.read.format('delta').load(gold_path)
print('rows:', df_gold.count())
print('unique keys:', df_gold.select('Dim_Customer_Key').distinct().count())
print('unique customers:', df_gold.select('CustomerID').distinct().count())
df_gold.orderBy('Dim_Customer_Key').display()

# COMMAND ----------

