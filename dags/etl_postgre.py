import os
import pandas as pd
from datetime import datetime
from airflow import DAG
from airflow.operators.python import PythonOperator
from sqlalchemy import create_engine, text

PG_USER = "airflow"
PG_PASSWORD = "airflow"
PG_HOST = "postgres"
PG_PORT = "5432"
PG_DB = "airflow"

excel_path = "/opt/airflow/dags/source/etl_test_source.xlsx"
query_dir = "/opt/airflow/dags/queries/etl_test"
output_dir = "/opt/airflow/dags/output/etl_test"

engine = create_engine(
    f"postgresql+psycopg2://{PG_USER}:{PG_PASSWORD}@{PG_HOST}:{PG_PORT}/{PG_DB}"
)

def normalize_columns(df):
    return df.rename(columns=lambda x: str(x).strip().lower())

def read_and_fix(sheet_name, expected_cols):
    df_raw = pd.read_excel(excel_path, sheet_name=sheet_name, header=None)
    if df_raw.shape[1] == 1:
        data = df_raw[0].dropna().apply(lambda x: str(x).split(","))
        df = pd.DataFrame(data.tolist())
        df.columns = df.iloc[0]
        df = df[1:].reset_index(drop=True)
    else:
        df = pd.read_excel(excel_path, sheet_name=sheet_name)

    if df.shape[1] != len(expected_cols):
        raise ValueError(f"Sheet '{sheet_name}' expected columns: {expected_cols}")

    df.columns = expected_cols
    df = normalize_columns(df)
    return df

def read_sql_file(filename):
    filepath = os.path.join(query_dir, filename)
    if not os.path.isfile(filepath):
        raise FileNotFoundError(f"SQL file not found: {filepath}")
    with open(filepath, "r") as f:
        return f.read()


def log_duplicates_sql(table_name, key_col):
    ddl = """
    CREATE TABLE IF NOT EXISTS etl_duplicate_log (
        id SERIAL PRIMARY KEY,
        table_name TEXT NOT NULL,
        duplicate_key TEXT NOT NULL,
        row_data JSONB,
        log_timestamp TIMESTAMP DEFAULT NOW()
    );
    """

    query = f"""
    INSERT INTO etl_duplicate_log (table_name, duplicate_key, row_data, log_timestamp)
    SELECT
        '{table_name}' AS table_name,
        t.{key_col}::text AS duplicate_key,
        row_to_json(t) AS row_data,
        NOW() AS log_timestamp
    FROM {table_name} t
    JOIN (
        SELECT {key_col}
        FROM {table_name}
        GROUP BY {key_col}
        HAVING COUNT(*) > 1
    ) d ON t.{key_col} = d.{key_col};
    """

    with engine.begin() as conn:
        conn.execute(text(ddl))
        conn.execute(text(query))

def extract_and_load_raw():
    df_users = read_and_fix("users", ["user_id", "name", "email", "phone"])
    df_transactions = read_and_fix(
        "transactions", ["transaction_id", "user_id", "transaction_amount", "timestamp"]
    )
    df_memberships = read_and_fix(
        "membership_purchases", ["membership_id", "user_id", "membership_type", "purchase_date", "expiry_date"]
    )
    df_mdr = read_and_fix(
        "mdr_data", ["mdr_id", "membership_type", "mdr_percentage"]
    )
    df_activity = read_and_fix(
        "user_activity", ["activity_id", "user_id", "activity_type", "activity_date"]
    )

    type_mappings = [
        (df_transactions, [("timestamp", "datetime64[ns]"), ("transaction_amount", "float")]),
        (df_memberships, [("purchase_date", "datetime64[ns]"), ("expiry_date", "datetime64[ns]")]),
        (df_activity, [("activity_date", "datetime64[ns]")]),
        (df_mdr, [("mdr_percentage", "float")]),
    ]
    for df, cols in type_mappings:
        for col, dtype in cols:
            if "datetime" in dtype:
                df[col] = pd.to_datetime(df[col], errors='coerce')
            else:
                df[col] = pd.to_numeric(df[col], errors='coerce')

    for df, col in [
        (df_users, "user_id"),
        (df_transactions, "user_id"),
        (df_memberships, "user_id"),
        (df_activity, "user_id"),
    ]:
        df[col] = pd.to_numeric(df[col], errors='coerce')
        
    with engine.begin() as conn:
        df_users.to_sql("df_users_raw", con=conn, if_exists="replace", index=False)
        df_transactions.to_sql("df_transactions_raw", con=conn, if_exists="replace", index=False)
        df_memberships.to_sql("df_memberships_raw", con=conn, if_exists="replace", index=False)
        df_mdr.to_sql("df_mdr_raw", con=conn, if_exists="replace", index=False)
        df_activity.to_sql("df_activity_raw", con=conn, if_exists="replace", index=False)

    log_duplicates_sql("df_users_raw", "user_id")
    log_duplicates_sql("df_transactions_raw", "transaction_id")
    log_duplicates_sql("df_memberships_raw", "membership_id")
    log_duplicates_sql("df_mdr_raw", "mdr_id")
    log_duplicates_sql("df_activity_raw", "activity_id")

    df_users.drop_duplicates(subset=["user_id"], inplace=True)
    df_transactions.drop_duplicates(subset=["transaction_id"], inplace=True)
    df_memberships.drop_duplicates(subset=["membership_id"], inplace=True)
    df_mdr.drop_duplicates(subset=["mdr_id"], inplace=True)
    df_activity.drop_duplicates(subset=["activity_id"], inplace=True)

    with engine.begin() as conn:
        df_users.to_sql("df_users", con=conn, if_exists="replace", index=False)
        df_transactions.to_sql("df_transactions", con=conn, if_exists="replace", index=False)
        df_memberships.to_sql("df_memberships", con=conn, if_exists="replace", index=False)
        df_mdr.to_sql("df_mdr", con=conn, if_exists="replace", index=False)
        df_activity.to_sql("df_activity", con=conn, if_exists="replace", index=False)


def transform_and_save():
    today_str = datetime.now().strftime("%Y-%m-%d")
    with engine.begin() as conn:
        df_user_profile = pd.read_sql(
            read_sql_file("user_profile.sql").replace("{{today}}", today_str), conn
        )
        df_transaction_report = pd.read_sql(
            read_sql_file("transaction_report.sql").replace("{{today}}", today_str), conn
        )
        df_user_activity_report = pd.read_sql(
            read_sql_file("user_activity_report.sql").replace("{{today}}", today_str), conn
        )

        df_user_profile.to_sql("user_profile", con=conn, if_exists="replace", index=False)
        df_transaction_report.to_sql("transaction_report", con=conn, if_exists="replace", index=False)
        df_user_activity_report.to_sql("user_activity_report", con=conn, if_exists="replace", index=False)

    os.makedirs(output_dir, exist_ok=True)
    excel_output_path = os.path.join(output_dir, f"daily_activity_{today_str}.xlsx")
    with pd.ExcelWriter(excel_output_path, engine="openpyxl") as writer:
        df_user_profile.to_excel(writer, sheet_name="User Report", index=False)
        df_transaction_report.to_excel(writer, sheet_name="Transaction Report", index=False)


with DAG(
    dag_id="etl_postgres_dag",
    start_date=datetime(2025, 8, 8),
    schedule_interval="@daily",
    catchup=False,
    doc_md="""
# ETL Postgres DAG

This DAG performs **Extract**, **Transform**, and **Load** operations from an Excel source file into PostgreSQL,  
and generates **daily activity reports** in XLSX format.

## Steps Overview:
1. **Extract & Load Raw Data**
   - Reads sheets: `users`, `transactions`, `membership_purchases`, `mdr_data`, and `user_activity` from the Excel source.
   - Saves the **raw version** of each dataset into tables `df_*_raw` for duplicate logging.
   - Logs duplicate records into the `etl_duplicate_log` table.
   - Removes duplicates and saves the cleaned data into `df_*` tables.

2. **Transform & Save Reports**
   - Runs transformation SQL queries:
     - `user_profile.sql`
     - `transaction_report.sql`
     - `user_activity_report.sql`
   - Saves the transformation results into PostgreSQL tables.
   - Creates a daily XLSX file containing:
     - **Sheet 1:** User-related report (`User Report`)
     - **Sheet 2:** Transaction-related report (`Transaction Report`)

## Outputs:
- **Database:** Cleaned raw tables and transformed report tables stored in PostgreSQL.
- **File:** `daily_activity_<date>.xlsx` in the output folder.
"""
) as dag:

    task_extract_load = PythonOperator(
        task_id="extract_and_load_raw",
        python_callable=extract_and_load_raw
    )

    task_transform = PythonOperator(
        task_id="transform_and_save",
        python_callable=transform_and_save
    )

    task_extract_load >> task_transform
