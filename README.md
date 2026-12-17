# AdventureWorks Lakehouse Analytics Pipeline

An Azure-based data engineering project that ingests AdventureWorks CSV data from GitHub, stores it in Azure Data Lake Storage Gen2, transforms it with Azure Databricks (PySpark), exposes curated SQL views through Azure Synapse Analytics, and connects the data to Power BI for reporting.

## Architecture

![AdventureWorks Azure Lakehouse architecture](docs/Architecture.png)

### Data flow

1. **Source – GitHub:** AdventureWorks CSV files are maintained in the repository's `data/` directory. A JSON configuration defines each source path and its destination folder and file.
2. **Ingestion – Azure Data Factory:** A metadata-driven pipeline uses Lookup, ForEach, and Copy activities to read the configuration and copy the files into ADLS Gen2.
3. **Bronze – ADLS Gen2:** Raw CSV files are stored in the `bronze` container in source-oriented folders.
4. **Transformation – Azure Databricks:** PySpark reads the Bronze data, applies transformations, derives date attributes for sales analysis, and writes processed datasets in Parquet format.
5. **Silver – ADLS Gen2:** Processed Parquet datasets are stored in the `silver` container.
6. **SQL serving – Azure Synapse Analytics:** Serverless SQL views in the `gold` schema expose the Silver Parquet datasets through `OPENROWSET`.
7. **Reporting – Power BI:** Power BI is used to explore customer and order trends from the analytical data.

> **Layer distinction:** In the current SQL implementation, the `gold` schema is a logical serving layer. The views in `reference_script/Create_Gold_schema.sql` read Parquet files from the Silver container; they do not represent a separate physical Gold container populated by this script.

## Problem Statement

Business data is often spread across multiple files and entities, making it difficult to perform consistent analysis across sales, customers, products, returns, and territories. The goal of this project is to build a repeatable cloud data pipeline that centralizes these datasets, transforms raw files into an analytics-friendly format, makes them queryable through SQL, and supports reporting in Power BI.

## Dataset

The project uses the AdventureWorks dataset. The repository contains **10 CSV files**:

| Dataset | Purpose |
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

Source files are available in [`data/`](data/). The ingestion manifest is maintained in [`reference_script/git.json`](reference_script/git.json).

## Technology Stack

| Component | Technology | Role |
|---|---|---|
| Source control and files | GitHub | Hosts CSV source data and ingestion configuration |
| Orchestration and ingestion | Azure Data Factory | Metadata-driven file ingestion |
| Data lake | Azure Data Lake Storage Gen2 | Bronze and Silver storage |
| Processing | Azure Databricks, Apache Spark, PySpark | Data reading, transformation, and Parquet output |
| Storage format | Apache Parquet | Columnar storage for processed datasets |
| SQL serving | Azure Synapse Analytics (serverless SQL) | SQL views over Parquet data |
| Reporting | Power BI | Visual analysis and reporting |
| Authentication | Azure Managed Identity, Unity Catalog storage credential | Secure Databricks access to ADLS Gen2 |

## Implementation

### 1. Metadata-driven ingestion with Azure Data Factory

The ingestion configuration in `reference_script/git.json` stores three values for each file:

- `p_rel_url`: repository-relative source path.
- `p_sink_folder`: destination folder in Bronze.
- `p_sink_file`: destination file name.

The `DynamicGitToRaw` pipeline uses:

- **Lookup** to read the JSON configuration.
- **ForEach** to iterate over configured datasets.
- **Copy Data** to read each GitHub raw file over HTTP and write it to ADLS Gen2.

This avoids creating a separate hard-coded Copy activity for every CSV.

### 2. Bronze storage in ADLS Gen2

The source files are landed in the `bronze` container without applying analytical transformations. Each dataset is stored in its own folder, keeping ingestion output organized and available for downstream processing.

Example path:

```text
abfss://bronze@<storage-account>.dfs.core.windows.net/AdventureWorks_Sales_2017/
```

### 3. Transformations with Databricks and PySpark

The notebook [`01_Bronze_To_Silver.ipynb`](reference_script/01_Bronze_To_Silver.ipynb) reads the CSV datasets from Bronze with Spark.

The implemented transformations include:

- Reading CSV data with headers and schema inference.
- Loading the sales files for 2015, 2016, and 2017 together.
- Deriving `Month` and `Year` from `OrderDate`.
- Converting `StockDate` to a timestamp.
- Creating a customer `fullName` field from available name columns.
- Applying product field transformations to `ProductSKU` and `ProductName`.
- Writing the processed datasets to Silver in Parquet format.

Example of the sales date derivation:

```python
from pyspark.sql.functions import month, year, col

df_sales = (
    df_sales
    .withColumn("Month", month(col("OrderDate")))
    .withColumn("Year", year(col("OrderDate")))
)
```

Example of writing a processed dataset:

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

### 4. SQL serving with Azure Synapse Analytics

The SQL script [`Create_Gold_schema.sql`](reference_script/Create_Gold_schema.sql) creates views under the `gold` schema for:

- `gold.calendar`
- `gold.customers`
- `gold.products`
- `gold.returns`
- `gold.sales`
- `gold.subcat`
- `gold.territories`

The views use `OPENROWSET` with the Parquet format to query the corresponding Silver folders. This provides a SQL-facing layer for downstream analysis without duplicating the Silver files.

### 5. Power BI reporting

Power BI is used to analyse the prepared data. The report screenshot below shows customer counts by year, order counts by year, and a total-customer KPI.

![Power BI report](docs/Screenshot%20from%202026-12-17%2022-01-44.png)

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
│   └── Power BI report screenshots
├── reference_script/
│   ├── 01_Bronze_To_Silver.ipynb
│   ├── Create_Gold_schema.sql
│   └── git.json
└── README.md
```

## Challenges and Mitigations

| Challenge | Resolution |
|---|---|
| Managing ingestion for multiple CSV files | Used a JSON manifest with Lookup and ForEach so the same Copy activity can process multiple configured files. |
| Incorrect GitHub source paths causing HTTP errors | Used raw GitHub file paths and aligned the repository owner, branch, and folder path with the actual repository structure. |
| Databricks access to ADLS Gen2 | Configured an Azure Databricks Access Connector, managed identity, storage credential, and external location for lake access. |
| Existing local or Docker service ports conflicting during development | Identified the process already using the required port and adjusted the conflicting service/port mapping. |

## Running the Pipeline

This repository contains the source data, ingestion manifest, Databricks notebook, and Synapse SQL script. The Azure services themselves must be configured in your own subscription.

1. Clone the repository:
   ```bash
   git clone https://github.com/abhishekkp00/AdventureWorks-Lakehouse-Analytics-Pipeline.git
   cd AdventureWorks-Lakehouse-Analytics-Pipeline
   ```
2. Create an ADLS Gen2 storage account and the `bronze` and `silver` containers.
3. Configure the Azure Data Factory HTTP source and ADLS Gen2 sink datasets. Parameterize the source path, destination folder, and destination filename to match `reference_script/git.json`.
4. Publish and run the metadata-driven ingestion pipeline.
5. Configure Databricks access to the lake using an appropriate identity and permissions. Import and run `reference_script/01_Bronze_To_Silver.ipynb`.
6. Configure Synapse serverless SQL access to the Silver data and execute `reference_script/Create_Gold_schema.sql`.
7. Connect Power BI to the SQL-serving layer and build or refresh the report.

Replace `<storage-account>` in example paths with your own storage account name. Do not commit account keys, client secrets, connection strings, or other credentials to source control.

## Project Documentation

- [Architecture diagram](docs/Architecture.png)
- [Databricks Bronze-to-Silver notebook](reference_script/01_Bronze_To_Silver.ipynb)
- [ADF ingestion configuration](reference_script/git.json)
- [Synapse SQL views](reference_script/Create_Gold_schema.sql)

## License

See [LICENSE](LICENSE).
