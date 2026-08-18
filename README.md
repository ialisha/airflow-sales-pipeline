# Kaggle to Azure SQL Airflow Data Pipeline

A robust, automated data engineering pipeline orchestrated with **Apache Airflow**. This pipeline extracts sales dataset updates from Kaggle, cleans and transforms the data using **Pandas**, and loads it into an **Azure SQL Database** with credentials managed via **Azure Key Vault**.

---

## Architecture Overview

```text
[ Kaggle API / Dataset ] 
        │
        ▼
   ( Extract )  ──> Airflow Task: extract_kaggle_data
        │
        ▼
  ( Transform ) ──> Airflow Task: transform_data (Pandas Data Cleaning)
        │
        ▼
    ( Load )    ──> Airflow Task: load_to_azure_sql (MsSqlHook / SQLAlchemy)
        │
        ▼
[ Azure SQL Database ]


Tech Stack & Tools
Orchestration: Apache Airflow 2.x

Containerization: Docker & Docker Compose

Language: Python 3.x

Data Processing: Pandas, SQLAlchemy

Database: Azure SQL Database (mssql)

Secret Management: Azure Key Vault Backend (AzureKeyVaultBackend)

.
├── dags/
│   └── kaggle_to_azure_sql.py   # Airflow DAG defining pipeline tasks
├── docker-compose.yaml          # Docker setup for Airflow services
├── .gitignore                   # Git exclusion rules
├── .env.example                 # Example environment variables setup
└── README.md                    # Project documentation
