# End-to-End Clinical Trials Data Pipeline

## 🚀 Project Overview

This project implements a complete ETL pipeline designed to extract, transform, and analyze global clinical trial data (ClinicalTrials.gov).  
Its goals are to automate the ingestion of raw trial records, clean and standardize data, store them in a cloud Data Warehouse (Snowflake), and deliver key metrics via Power BI dashboards.

## 🛠️ Tech Stack

- **Programming & Data**: Python 3.9+ (Pandas, Requests, PyArrow)
- **Infrastructure**: Docker, Docker Compose, Apache Airflow
- **Warehouse**: Snowflake (AWS Edition)
- **BI/Visualization**: Microsoft Power BI
- **Formats**: JSON (API), Parquet, CSV

## 🏗️ Architecture

- **Ingestion**: Extraction via Python scripts (`ingestion/fetch_clinical_trials.py`) from the public API.
- **Transformation**: Data cleaning and schema standardization (`ingestion/clean_trials.py`), conversion to Parquet (`ingestion/curate_trials.py`).
- **Loading**: Load to Snowflake Staging (`ingestion/load_curated_to_staging.py`).
- **Analysis**: Power BI interactive report connected to Snowflake.


## 📊 Key Results

- Processed and analyzed **10,000+ clinical trials records**.
- Robust ingestion-to-warehouse data flow (Raw → Curated → DB).
- Live Power BI dashboard: Top sponsors, phase distribution, geo-analytics.

## 🚦 Usage

1. **Set up Docker/Airflow:**


2. **Run ETL Scripts:**
- Edit configs if needed in `ingestion/`.
- Use Airflow orchestration or run scripts manually.
3. **Connect Power BI to Snowflake:**
- Open `visualization/dashboard.pbix`
- Set up your Snowflake credentials.
4. **(Optional) Create Database:**
- Use SQL scripts in `snowflake/setup_database.sql`

## 💡 Author

Project by Hsan Bellakhel – Data Scientist & Data Engineer





