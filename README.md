# Project Airflow-dbt 🚀

A robust ELT (Extract, Load, Transform) data pipeline built with **Apache Airflow**, **dbt (data build tool)**, **PostgreSQL**, and **Google BigQuery**.

## 📋 Overview

This project orchestrates a complete data lifecycle:
1.  **Extract**: Ingests raw CSV data (`distributor_orders`, `sales_targets`, etc.) into a local PostgreSQL database.
2.  **Load**: Transfers data from PostgreSQL tables to Google BigQuery (Staging Layer).
3.  **Transform**: Uses dbt to transform data through **Bronze** (Staging), **Silver** (Intermediate), and **Gold** (Mart) layers in BigQuery.

## 🏗️ Architecture

-   **Orchestrator**: Apache Airflow (running in Docker).
-   **Database (Local)**: PostgreSQL.
-   **Data Warehouse (Cloud)**: Google BigQuery.
-   **Transformation**: dbt Core (with `dbt-bigquery` adapter).
-   **Containerization**: Docker & Docker Compose.

### Data Flow
1.  **DAG: `rtm_data_pipeline`**
    -   Reads CSV files from `raw_data/`.
    -   Cleans and loads data into PostgreSQL tables (`distributor_orders`, `mt_sales_orders`).
    -   Sends email notifications upon start.

2.  **DAG: `rtm_datawarehouse_dag`**
    -   **Extract & Load**: Reads tables from PostgreSQL and loads them into BigQuery (`rtm_dwh_staging` dataset).
    -   **Transform (dbt)**:
        -   **Bronze**: Raw data staging.
        -   **Silver**: Cleaned and standardized data.
        -   **Gold**: Aggregated business metrics (Production target).
    -   Generates dbt documentation.

## 📂 Project Structure

```text
├── dags/                       # Airflow DAGs
│   ├── rtm_data_pipeline.py    # ETL to Postgres
│   └── rtm_datawarehouse.py    # ELT to BigQuery + dbt
├── dbt_rtm_dwh/                # dbt Project Directory
│   ├── models/                 # dbt Models (Bronze, Silver, Gold)
│   ├── dbt_project.yml         # dbt Configuration
│   └── profiles.yml            # dbt Connection Profile
├── raw_data/                   # Source CSV files
├── keys/                       # GCP Service Account Keys
├── plugins/                    # Custom Airflow Plugins
├── docker-compose.yaml         # Docker services configuration
├── Dockerfile                  # Custom Airflow image with dbt
└── README.md                   # Project Documentation
```

## 🚀 Getting Started

### Prerequisites

-   **Docker Desktop** installed and running.
-   **Google Cloud Platform (GCP)** project with BigQuery enabled.
-   **GCP Service Account Key** (JSON) with BigQuery Admin/Editor permissions.

### Setup & Installation

1.  **Clone the Repository**
    ```bash
    git clone <repository-url>
    cd Project-Airflow-dbt
    ```

2.  **Configure GCP Credentials**
    -   Place your GCP Service Account JSON key in the `keys/` directory.
    -   Ensure the filename matches the configuration in `dbt_rtm_dwh/profiles.yml` (or update the filename in `profiles.yml`).

3.  **Prepare Raw Data**
    -   Ensure your source CSV files are present in the `raw_data/` directory.

4.  **Build and Start Services**
    The project uses a custom Docker image to include `dbt-bigquery`.
    ```bash
    docker-compose up -d --build
    ```

5.  **Access Airflow UI**
    -   Open your browser and go to `http://localhost:8080`.
    -   Login with default credentials:
        -   Username: `airflow`
        -   Password: `airflow`

## 🏃‍♂️ Usage

1.  **Trigger `rtm_data_pipeline`**:
    -   This DAG will populate your local PostgreSQL database with data from the CSV files.
    -   Wait for it to complete.

2.  **Trigger `rtm_datawarehouse_dag`**:
    -   This DAG will take the data from PostgreSQL, load it to BigQuery, and run the dbt models.
    -   You can monitor the dbt run logs directly in the Airflow Task logs (under the `transform_data` task group).

## 🛠️ dbt Configuration

The dbt project is located in `dbt_rtm_dwh/`.
-   **Profiles**: Configured in `profiles.yml`. It uses the `dev` target for Bronze/Silver and `prod` target for Gold models.
-   **Documentation**: The pipeline automatically generates dbt docs.

## 📝 License

[Your License Here]
