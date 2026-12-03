# Databricks notebook source
# DBTITLE 1,Title
# MAGIC %md
# MAGIC # Gold: dim_date (SCD Type 1)
# MAGIC
# MAGIC Silver ki distinct `OrderDate` se Year, Month, Day, Quarter, MonthName nikal kar surrogate key `Dim_Date_Key` ke saath `gold1/dim_date` mein Delta format mein upsert karta hai.

# COMMAND ----------

# DBTITLE 1,Imports, widget, paths
from pyspark.sql import functions as f
from delta.tables import DeltaTable

# widget: '0' = pehla run, '1' = incremental run
dbutils.widgets.text('incremental_flag', '0')
incremental_flag = dbutils.widgets.get('incremental_flag')

silver_path = "abfss://silver1@cfstorageaccounts.dfs.core.windows.net/salesdata"
gold_path = "abfss://gold1@cfstorageaccounts.dfs.core.windows.net/dim_date"
print('incremental_flag:', incremental_flag)

# COMMAND ----------

# DBTITLE 1,df_src: distinct dates with parts
# source = har unique OrderDate ek baar, saath mein date ke parts
df_src = spark.sql(f"""
    select distinct
        OrderDate,
        year(OrderDate)                as Year,
        month(OrderDate)               as Month,
        day(OrderDate)                 as Day,
        quarter(OrderDate)             as Quarter,
        date_format(OrderDate, 'MMM')  as MonthName
    from parquet.`{silver_path}`
    where OrderDate is not null
""")
df_src.display()

# COMMAND ----------

# DBTITLE 1,df_sink: old gold data or empty
# sink = gold ka purana data. Pehli baar gold khali hai to same columns, 0 rows (where 1 = 2)
if DeltaTable.isDeltaTable(spark, gold_path):
    df_sink = spark.sql(f"""
        select Dim_Date_Key, OrderDate, Year, Month, Day, Quarter, MonthName
        from delta.`{gold_path}`
    """)
else:
    df_sink = spark.sql(f"""
        select 1 as Dim_Date_Key, OrderDate,
               year(OrderDate) as Year, month(OrderDate) as Month, day(OrderDate) as Day,
               quarter(OrderDate) as Quarter, date_format(OrderDate, 'MMM') as MonthName
        from parquet.`{silver_path}`
        where 1 = 2
    """)
df_sink.display()

# COMMAND ----------

# DBTITLE 1,Left join, split old and new
# left join on OrderDate: key mili -> purani date, key null -> nayi date
df = df_src.join(df_sink, on='OrderDate', how='left') \
           .select(df_src['OrderDate'], df_src['Year'], df_src['Month'], df_src['Day'],
                   df_src['Quarter'], df_src['MonthName'], df_sink['Dim_Date_Key'])

df_old = df.filter(f.col('Dim_Date_Key').isNotNull())
df_new = df.filter(f.col('Dim_Date_Key').isNull())
print('old:', df_old.count(), '| new:', df_new.count())

# COMMAND ----------

# DBTITLE 1,Max key, surrogate key, union
# nayi dates ki key purani max key ke aage se
# widget par depend nahi: gold (df_sink) ki max key lo. Gold khali -> None -> keys 1 se shuru
max_key = df_sink.agg(f.max('Dim_Date_Key')).collect()[0][0]
max_value = 1 if max_key is None else max_key + 1
print('max_value:', max_value)

df_new = df_new.withColumn('Dim_Date_Key', max_value + f.monotonically_increasing_id())

df_final = df_old.unionByName(df_new)
df_final.orderBy('OrderDate').display()

# COMMAND ----------

# DBTITLE 1,SCD Type 1 upsert (MERGE)
# match -> update, no match -> insert. Pehli baar -> Delta save
if DeltaTable.isDeltaTable(spark, gold_path):
    delta_table = DeltaTable.forPath(spark, gold_path)
    (delta_table.alias('target')
        .merge(df_final.alias('source'), 'target.Dim_Date_Key = source.Dim_Date_Key')
        .whenMatchedUpdateAll()
        .whenNotMatchedInsertAll()
        .execute())
    print('Merge done')
else:
    df_final.write.format('delta').mode('overwrite').save(gold_path)
    print('Table created')

# COMMAND ----------

# DBTITLE 1,Verify dim_date
# rows, unique keys, unique dates - teeno barabar hone chahiye
df_gold = spark.read.format('delta').load(gold_path)
print('rows:', df_gold.count())
print('unique keys:', df_gold.select('Dim_Date_Key').distinct().count())
print('unique dates:', df_gold.select('OrderDate').distinct().count())
df_gold.orderBy('OrderDate').display()