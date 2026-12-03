# Azure Databricks Sales Lakehouse

End-to-end batch data engineering project on Azure: incremental ingestion with Azure Data Factory, a medallion architecture (bronze / silver / gold) on ADLS Gen2, PySpark transformations in Databricks, and a star schema in Delta Lake with SCD Type 1 upserts.

## Architecture

```
GitHub (source data files)
      |
      v  ADF: copy_data_github
Azure SQL Database (dbo.SalesOrders_v2)
      |
      v  ADF: incremental_pipeline (watermark on OrderDate)
ADLS Gen2  bronze1/bronze/rawdata/   (parquet, raw)
      |
      v  Databricks: 01_silver
ADLS Gen2  silver1/salesdata/        (parquet, cleaned)
      |
      v  Databricks: 02-05 dimensions, 06 fact
ADLS Gen2  gold1/                    (Delta, star schema)
           dim_customer, dim_product, dim_date, dim_region, fact_sales
```

## Tech stack

* Azure Data Factory (Copy, Lookup, Stored Procedure activities)
* Azure SQL Database
* Azure Data Lake Storage Gen2
* Azure Databricks, PySpark, Spark SQL
* Delta Lake (MERGE, path-based Delta tables)
* Unity Catalog external locations and storage credentials

## Ingestion (ADF incremental load)

`incremental_pipeline` loads only new rows from Azure SQL into the bronze container:

1. **Lookup `lastdate`** - reads the watermark from `dbo.dateholders`.
2. **Lookup `max_date`** - reads `MAX(OrderDate)` from `dbo.SalesOrders_v2`.
3. **Copy `new_data`** - copies rows where `OrderDate > lastdate AND OrderDate <= maxdate` to `bronze1/bronze/rawdata/` as parquet.
4. **Stored procedure `Updatedateholders`** - moves the watermark to `maxdate`.

## Silver layer (`notebooks/01_silver`)

Reads all raw parquet files from bronze and writes cleaned parquet to `silver1/salesdata`:

* Remove duplicate `OrderID`s
* Drop rows with null `OrderID`, `OrderDate` or `CustomerID`; fill missing `CustomerName`
* Trim and proper-case customer names
* Validation: `Quantity > 0`, `UnitPrice > 0`, `0 <= Discount <= 1`
* Derived columns: `OrderYear`, `OrderMonth`, `ingestion_date`

## Gold layer (star schema, Delta)

| Notebook | Output | Business key | Surrogate key |
| --- | --- | --- | --- |
| `02_gold_dim_customer` | `gold1/dim_customer` | `CustomerID` | `Dim_Customer_Key` |
| `03_gold_dim_product` | `gold1/dim_product` | `ProductID` | `Dim_Product_Key` |
| `04_gold_dim_date` | `gold1/dim_date` | `OrderDate` | `Dim_Date_Key` |
| `05_gold_dim_region` | `gold1/dim_region` | `Region` | `Dim_Region_Key` |
| `06_gold_fact_sales` | `gold1/fact_sales` | `OrderID` | - |

**Dimension pattern (SCD Type 1, incremental):**

1. `df_src` - distinct records from silver (one latest row per business key).
2. `df_sink` - existing gold data if the Delta path exists (`DeltaTable.isDeltaTable`), otherwise an empty frame with the same schema.
3. Left join on the business key and split into existing (`df_old`) and new (`df_new`) records.
4. New records get surrogate keys starting at `MAX(existing key) + 1`, so existing keys never change.
5. `MERGE` into the Delta path (update when matched, insert when not matched); first run writes a new Delta table.

**Fact:** silver is joined to all four dimensions on business keys to pick up surrogate keys, then merged into `fact_sales` on `OrderID`.

## How to run

Import the `notebooks/` folder into a Databricks workspace (or clone this repo as a Git folder), update the storage paths, then run in this order after each ADF load:

1. `01_silver`
2. `02` to `05` (dimensions, any order)
3. `06_gold_fact_sales`

## Results

Tested with two incremental loads:

| | Load 1 (Q1 2022) | After load 2 (Q1-Q2 2022) |
| --- | --- | --- |
| Orders (silver / fact) | 523 | 1044 |
| dim_customer | 257 | 291 (new keys 258-291) |
| dim_product | 15 | 15 |
| dim_date | 90 | 181 (new keys 91-181) |
| dim_region | 5 | 5 |

Checks after load 2: no duplicate keys, no null or orphan dimension keys in the fact table, and total `TotalAmount` in the fact table equals silver.

## Lessons learned

* **Date watermark misses late-arriving data.** New orders with dates on or before the watermark are skipped. A monotonically increasing `OrderID` or a `LoadDate` column is a safer watermark.
* **Run order matters in ADF.** The source load must finish before the incremental pipeline runs; otherwise the watermark moves forward while 0 rows are copied.
* **Overlapping storage paths.** Reading the container root failed with `LOCATION_OVERLAP` because the catalog's managed storage used the same container; raw data was moved to a dedicated folder.

## Next steps

* Orchestrate the notebooks with a Databricks Job
* Switch the ADF watermark to `OrderID`
* Skip the copy in ADF when there is no new data (If Condition)
* Write rejected rows from silver validation to a separate folder
