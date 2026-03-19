# Customer CDC Medallion Pipeline Documentation

## Project Overview
This project implements a Customer Change Data Capture (CDC) Medallion Architecture pipeline using PySpark, Delta Lake, Azure Data Factory, and Databricks

## Project Structure
```
final_repo/
├── notebooks/
│   ├── 01_bronze_ingestion.py
│   ├── 02_silver_processing.py
│   └── 03_gold_scd2.py
├── workflow/
└── README.md
```

## Components
- **PySpark**: Used for data processing and transformation tasks within the medallion architecture.
- **Delta Lake**: Provides ACID transactions and scalable metadata handling, crucial for handling large-scale data.
- **Databricks**: An integrated analytics platform for collaborative data science and engineering.
- **SCD Type 2**: The implementation of Slowly Changing Dimensions Type 2, ensuring historical data tracking and retrieval.

## Notebooks
1. **01_bronze_ingestion.py**: This notebook is responsible for ingesting raw data into the bronze layer.
2. **02_silver_processing.py**: This notebook processes the data in the silver layer, applying necessary transformations.
3. **03_gold_scd2.py**: Implements the SCD Type 2 logic, updating the data in the gold layer while maintaining historical information.

## Usage
To run the notebooks, please ensure that you have the following prerequisites installed:
- PySpark
- Delta Lake
For detailed guidance on each component, refer to the individual notebooks and comments within the code.
