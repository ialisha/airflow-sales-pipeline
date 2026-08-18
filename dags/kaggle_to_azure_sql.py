import os
import glob
import sys
import subprocess
import datetime
import pandas as pd
from airflow import DAG
from airflow.decorators import task
from airflow.providers.microsoft.mssql.hooks.mssql import MsSqlHook

with DAG(
    dag_id="kaggle_to_azure_sql_pipeline",
    
) as dag:

    # -------------------------------------------------------------
    # STEP 1: EXTRACT
    # -------------------------------------------------------------
    @task()
    def extract_kaggle_data():
        try:
            import kagglehub
        except ImportError:
            subprocess.check_call([sys.executable, "-m", "pip", "install", "kagglehub", "pandas"])
            import kagglehub

        # Force redownload or locate dataset path
        path = kagglehub.dataset_download("abbas829/ecommerce-sales-dataset")
        print(f"Dataset target path: {path}")

        # Recursive search for .csv files
        csv_files = [
            f for f in glob.glob(os.path.join(path, "**", "*.csv"), recursive=True)
            if os.path.isfile(f) and not f.endswith(".archive")
        ]

        if not csv_files:
            raise FileNotFoundError(f"No valid CSV files found in directory tree: {path}")

        print(f"Found CSV file: {csv_files[0]}")

        # Read CSV file into DataFrame
        df = pd.read_csv(csv_files[0])
        df.columns = df.columns.str.strip()

        return df.to_dict(orient="records")

    # -------------------------------------------------------------
    # STEP 2: TRANSFORM
    # -------------------------------------------------------------
    @task()
    def transform_data(raw_data: list):
        df = pd.DataFrame(raw_data)

        # 1. Clean column names (lowercase & snake_case)
        df.columns = [c.lower().strip().replace(" ", "_").replace("-", "_") for c in df.columns]

        # 2. Specify the EXACT columns to keep
        keep_columns = [
            "order_id",
            "order_date",
            "customer_id",
            "region",
            "quantity",
            "unit_price"
        ]

        # Filter DataFrame to keep only selected columns
        df = df[[col for col in keep_columns if col in df.columns]]

        # 3. Clean and cast types for Azure SQL schema
        df = df.dropna(subset=["order_id"])
        df["order_id"] = df["order_id"].astype(int)

        # Convert date to string format for JSON serialization in XCom
        if "order_date" in df.columns:
            df["order_date"] = pd.to_datetime(df["order_date"], errors="coerce").dt.strftime("%Y-%m-%d")

        if "customer_id" in df.columns:
            df["customer_id"] = pd.to_numeric(df["customer_id"], errors="coerce").astype("Int64")
        if "quantity" in df.columns:
            df["quantity"] = pd.to_numeric(df["quantity"], errors="coerce").astype("Int64")
        if "unit_price" in df.columns:
            df["unit_price"] = pd.to_numeric(df["unit_price"], errors="coerce")
        if "region" in df.columns:
            df["region"] = df["region"].astype(str).replace("nan", None)

        # 4. Remove duplicate rows
        df = df.drop_duplicates()

        print(f"Transformed dataset successfully. Final count: {len(df)} rows.")
        return df.to_dict(orient="records")

    # -------------------------------------------------------------
    # STEP 3: LOAD
    # -------------------------------------------------------------
    @task()
    def load_to_azure_sql(cleaned_data: list):
        df = pd.DataFrame(cleaned_data)

    # Airflow automatically fetches credentials from Key Vault 
    # using the connection ID "azure_sql_conn"
        hook = MsSqlHook(mssql_conn_id="azure_sql_conn")
        engine = hook.get_sqlalchemy_engine()

        df.to_sql(
        name="orders",
        con=engine,
        if_exists="append",
        index=False,
        chunksize=1000
    )

        print(f"Successfully loaded {len(df)} records into Azure SQL!")
    # DEPENDENCIES

    raw_records = extract_kaggle_data()
    cleaned_records = transform_data(raw_records)
    load_to_azure_sql(cleaned_records)