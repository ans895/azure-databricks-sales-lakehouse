# Databricks notebook source
# DBTITLE 1,Title
# MAGIC %md
# MAGIC # Gold: dim_region (SCD Type 1)
# MAGIC
# MAGIC Silver se distinct `Region` lekar surrogate key `Dim_Region_Key` ke saath `gold1/dim_region` mein Delta format mein upsert karta hai.

# COMMAND ----------

# DBTITLE 1,Imports, widget, paths
from pyspark.sql import functions as f
from delta.tables import DeltaTable

# widget: '0' = pehla run, '1' = incremental run
dbutils.widgets.text('incremental_flag', '0')
incremental_flag = dbutils.widgets.get('incremental_flag')

silver_path = "abfss://silver1@cfstorageaccounts.dfs.core.windows.net/salesdata"
gold_path = "abfss://gold1@cfstorageaccounts.dfs.core.windows.net/dim_region"
print('incremental_flag:', incremental_flag)

# COMMAND ----------

# DBTITLE 1,df_src: distinct regions from silver
# source = har region ek baar
df_src = spark.sql(f"""
    select distinct Region
    from parquet.`{silver_path}`
    where Region is not null
""")
df_src.display()

# COMMAND ----------

# DBTITLE 1,df_sink: old gold data or empty
# sink = gold ka purana data. Pehli baar gold khali hai to same columns, 0 rows (where 1 = 2)
if DeltaTable.isDeltaTable(spark, gold_path):
    df_sink = spark.sql(f"""
        select Dim_Region_Key, Region
        from delta.`{gold_path}`
    """)
else:
    df_sink = spark.sql(f"""
        select 1 as Dim_Region_Key, Region
        from parquet.`{silver_path}`
        where 1 = 2
    """)
df_sink.display()

# COMMAND ----------

# DBTITLE 1,Left join, split old and new
# left join on Region: key mili -> purana region, key null -> naya region
df = df_src.join(df_sink, on='Region', how='left') \
           .select(df_src['Region'], df_sink['Dim_Region_Key'])

df_old = df.filter(f.col('Dim_Region_Key').isNotNull())
df_new = df.filter(f.col('Dim_Region_Key').isNull())
print('old:', df_old.count(), '| new:', df_new.count())

# COMMAND ----------

# DBTITLE 1,Max key, surrogate key, union
# naye regions ki key purani max key ke aage se
# widget par depend nahi: gold (df_sink) ki max key lo. Gold khali -> None -> keys 1 se shuru
max_key = df_sink.agg(f.max('Dim_Region_Key')).collect()[0][0]
max_value = 1 if max_key is None else max_key + 1
print('max_value:', max_value)

df_new = df_new.withColumn('Dim_Region_Key', max_value + f.monotonically_increasing_id())

df_final = df_old.unionByName(df_new)
df_final.display()

# COMMAND ----------

# DBTITLE 1,SCD Type 1 upsert (MERGE)
# match -> update, no match -> insert. Pehli baar -> Delta save
if DeltaTable.isDeltaTable(spark, gold_path):
    delta_table = DeltaTable.forPath(spark, gold_path)
    (delta_table.alias('target')
        .merge(df_final.alias('source'), 'target.Dim_Region_Key = source.Dim_Region_Key')
        .whenMatchedUpdateAll()
        .whenNotMatchedInsertAll()
        .execute())
    print('Merge done')
else:
    df_final.write.format('delta').mode('overwrite').save(gold_path)
    print('Table created')

# COMMAND ----------

# DBTITLE 1,Verify dim_region
# rows, unique keys, unique regions - teeno barabar hone chahiye
df_gold = spark.read.format('delta').load(gold_path)
print('rows:', df_gold.count())
print('unique keys:', df_gold.select('Dim_Region_Key').distinct().count())
print('unique regions:', df_gold.select('Region').distinct().count())
df_gold.orderBy('Dim_Region_Key').display()