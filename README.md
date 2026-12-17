# AdventureWorks Lakehouse Analytics Pipeline

An Azure-based data engineering project that ingests AdventureWorks CSV data from GitHub, lands it in Azure Data Lake Storage Gen2, transforms it with Azure Databricks (PySpark), exposes the processed Parquet data through Azure Synapse Analytics, and uses Power BI for reporting.

## Architecture

![AdventureWorks Azure Lakehouse architecture](docs/Architecture.png)

### Data flow

1. **Source – GitHub:** Ten AdventureWorks CSV files are stored in `data/`. A JSON manifest defines the source path and Bronze destination for each file.
2. **Ingestion – Azure Data Factory:** The `DynamicGitToRaw` pipeline uses Lookup, ForEach, and Copy Data activities to read the manifest and copy the files into ADLS Gen2.
3. **Bronze – ADLS Gen2:** Raw CSV files are stored in the `bronze` container in dataset-specific folders.
4. **Transformation – Azure Databricks:** PySpark reads the Bronze data, applies dataset transformations, and writes processed datasets in Parquet format.
5. **Silver – ADLS Gen2:** Transformed Parquet datasets are stored in the `silver` container.
6. **SQL serving – Azure Synapse Analytics:** Serverless SQL views in the `gold` schema expose selected Silver Parquet folders through `OPENROWSET`.
7. **Reporting – Power BI:** Power BI is used to explore customer and order counts by year.

> **Important layer detail:** The current SQL script creates a logical `gold` schema of views that read directly from the Silver container. It does not populate a separate physical Gold container. The README describes this as the SQL serving layer to reflect the implementation accurately.

## Problem Statement

Sales, customer, product, return, calendar, and territory data is delivered as separate files. Analysing these entities together requires a repeatable ingestion process, consistent transformation, and a queryable layer for reporting. This project implements an Azure data pipeline to centralize the source files, preserve raw data, transform selected datasets into Parquet, expose them through SQL views, and make them available for Power BI analysis.

## Dataset

The repository contains **10 AdventureWorks CSV files**:

| File | Description |
|---|---|
| `AdventureWorks_Sales_2015.csv` | Sales records for 2015 |
| `AdventureWorks_Sales_2016.csv` | Sales records for 2016 |
| `AdventureWorks_Sales_2017.csv` | Sales records for 2017 |
| `AdventureWorks_Customers.csv` | Customer attributes |
| `AdventureWorks_Products.csv` | Product attributes |
| `AdventureWorks_Product_Categories.csv` | Product category lookup |
| `AdventureWorks_Product_Subcategories.csv` | Product subcategory lookup |
| `AdventureWorks_Returns.csv` | Product return records |
| `AdventureWorks_Territories.csv` | Sales territory attributes |
| `AdventureWorks_Calendar.csv` | Calendar dates |

The source files are in [`data/`](data/). The ingestion manifest is [`reference_script/git.json`](reference_script/git.json).

## Technology Stack

| Component | Technology | Usage |
|---|---|---|
| Source and configuration | GitHub | Hosts CSV files and the ingestion manifest |
| Orchestration and ingestion | Azure Data Factory | Metadata-driven HTTP-to-ADLS ingestion |
| Data lake | Azure Data Lake Storage Gen2 | Bronze raw storage and Silver Parquet storage |
| Processing | Azure Databricks, Apache Spark, PySpark | Reads, transforms, and writes datasets |
| File format | Apache Parquet | Columnar format for processed data |
| SQL serving | Azure Synapse Analytics (serverless SQL) | Views over Parquet data using `OPENROWSET` |
| Reporting | Power BI | Customer and order trend reporting |
| Data access | Azure Managed Identity, Databricks Access Connector, Unity Catalog storage credential/external location | Databricks access to ADLS Gen2 |

## Implementation

### 1. Metadata-driven ingestion – Azure Data Factory

The [`git.json`](reference_script/git.json) manifest contains three properties for each input file:

- `p_rel_url`: path to the file in the GitHub repository.
- `p_sink_folder`: destination folder in the Bronze container.
- `p_sink_file`: destination file name.

The `DynamicGitToRaw` pipeline uses:

- **Lookup** to read the JSON manifest.
- **ForEach** to iterate through its file entries.
- **Copy Data** to download each CSV from the GitHub raw-content endpoint and write it to ADLS Gen2.

This makes the ingestion configuration-driven instead of requiring a separately configured Copy activity for every file.

### 2. Bronze – raw storage

ADF lands each source CSV in a dataset-specific folder in the `bronze` container. The raw layer is retained as the input to downstream processing.

Example:

```text
abfss://bronze@<storage-account>.dfs.core.windows.net/AdventureWorks_Sales_2017/
```

### 3. Silver – transformations with Databricks and PySpark

The [`01_Bronze_To_Silver.ipynb`](reference_script/01_Bronze_To_Silver.ipynb) notebook reads the CSV files from Bronze using Spark.

Transformations in the notebook include:

- Reading CSV files with headers and schema inference.
- Reading the 2015, 2016, and 2017 sales folders together.
- Deriving `Month` and `Year` from `OrderDate`.
- Converting `StockDate` to a timestamp.
- Creating a customer `fullName` column from the prefix, first name, and last name.
- Transforming `ProductSKU` and `ProductName` using string-splitting expressions.
- Writing the processed calendar, customer, subcategory, product, return, territory, and sales datasets as Parquet in Silver.

Example – derive sales date attributes:

```python
from pyspark.sql.functions import month, year, col

df_sales = (
    df_sales
    .withColumn("Month", month(col("OrderDate")))
    .withColumn("Year", year(col("OrderDate")))
)
```

Example – write the transformed sales DataFrame:

```python
(df_sales.write
    .format("parquet")
    .mode("overwrite")
    .option(
        "path",
        "abfss://silver@<storage-account>.dfs.core.windows.net/AdventureWorks_Sales"
    )
    .save()
)
```

### 4. SQL serving – Azure Synapse Analytics

The [`Create_Gold_schema.sql`](reference_script/Create_Gold_schema.sql) script creates a `gold` schema with the following views:

| View | Silver folder queried |
|---|---|
| `gold.calendar` | `AdventureWorks_Calendar` |
| `gold.customers` | `AdventureWorks_Customers` |
| `gold.products` | `AdventureWorks_Products` |
| `gold.returns` | `AdventureWorks_Returns` |
| `gold.sales` | `AdventureWorks_Sales` |
| `gold.subcat` | `Product_Subcategories` |
| `gold.territories` | `AdventureWorks_Territories` |

The views use `OPENROWSET` with `FORMAT = 'PARQUET'` to query files in Silver. This provides a SQL-facing interface for downstream reporting without copying the data into another container.

### 5. Power BI – reporting

The Power BI report includes:

- Count of `CustomerKey` by year.
- Count of `OrderNumber` by year.
- A card labelled **Total Customers**, displaying a **Count of CustomerKey** value of **56.05K**.

![Power BI report showing customer and order counts by year](docs/Screenshot%20from%202026-12-17%2022-01-44.png)

**Metric note:** The card's displayed aggregation is Count of `CustomerKey`, not a distinct count. It should not be interpreted as the number of unique customers unless the measure is changed to a distinct count.

## Implementation Screenshots

**ADLS Gen2 storage layout**

![Azure storage account and containers](docs/Screenshot%20from%202026-12-17%2022-04-11.png)

**Databricks workspace**

![Databricks workspace](docs/Screenshot%20from%202026-12-17%2022-06-22.png)

## Challenges and Mitigations

| Challenge | Mitigation |
|---|---|
| GitHub source requests returned HTTP 404 | Corrected the repository owner, branch, and file path, and used the raw GitHub content endpoint instead of a browser `/blob/` URL. |
| Databricks could not authenticate to ADLS Gen2 using the attempted storage-key configuration | Configured an Azure Databricks Access Connector with managed identity, granted storage data access, and created a Unity Catalog storage credential and external location. Validated access by listing and reading Bronze data. |
| Databricks external-location File Events provisioning was unavailable | Continued with the external location for standard storage operations after basic listing and read access were validated; File Events were not required for those operations. |

## Repository Structure

```text
.
├── data/
│   ├── AdventureWorks_Calendar.csv
│   ├── AdventureWorks_Customers.csv
│   ├── AdventureWorks_Product_Categories.csv
│   ├── AdventureWorks_Product_Subcategories.csv
│   ├── AdventureWorks_Products.csv
│   ├── AdventureWorks_Returns.csv
│   ├── AdventureWorks_Sales_2015.csv
│   ├── AdventureWorks_Sales_2016.csv
│   ├── AdventureWorks_Sales_2017.csv
│   └── AdventureWorks_Territories.csv
├── docs/
│   ├── Architecture.png
│   └── implementation screenshots
├── reference_script/
│   ├── 01_Bronze_To_Silver.ipynb
│   ├── Create_Gold_schema.sql
│   └── git.json
└── README.md
```

## Setup

The repository contains the source data and scripts. Running the end-to-end workflow also requires an Azure subscription and configured Azure services.

1. Clone the repository:
   ```bash
   git clone https://github.com/abhishekkp00/AdventureWorks-Lakehouse-Analytics-Pipeline.git
   cd AdventureWorks-Lakehouse-Analytics-Pipeline
   ```
2. Create an ADLS Gen2 storage account with `bronze` and `silver` containers.
3. Configure the ADF HTTP source and ADLS Gen2 sink datasets. Parameterize the source path, destination folder, and destination file according to `reference_script/git.json`.
4. Configure and run the `DynamicGitToRaw` pipeline.
5. Configure Databricks access to ADLS Gen2 using an identity with the required storage permissions. Import and run `reference_script/01_Bronze_To_Silver.ipynb`.
6. Configure Synapse serverless SQL access to the Silver Parquet data and execute `reference_script/Create_Gold_schema.sql`.
7. Connect Power BI to the SQL serving layer and configure the report.

Replace `<storage-account>` in example paths with your storage account name. Keep account keys, client secrets, connection strings, and other credentials out of source control.

## Project Files

- [Architecture diagram](docs/Architecture.png)
- [Databricks Bronze-to-Silver notebook](reference_script/01_Bronze_To_Silver.ipynb)
- [ADF ingestion manifest](reference_script/git.json)
- [Synapse SQL views](reference_script/Create_Gold_schema.sql)

## License

See [LICENSE](LICENSE).
