from airflow import DAG
from airflow.operators.python import PythonOperator
from datetime import datetime
import pandas as pd
import os
from sqlalchemy import create_engine, text

PG_USER = "airflow"
PG_PASSWORD = "airflow"
PG_HOST = "postgres"
PG_PORT = "5432"
PG_DB = "airflow"

engine = create_engine(
    f"postgresql+psycopg2://{PG_USER}:{PG_PASSWORD}@{PG_HOST}:{PG_PORT}/{PG_DB}"
)

excel_path = "/opt/airflow/dags/source/query_test_source.xlsx"
query_dir = "/opt/airflow/dags/queries/query_test"
output_dir = "/opt/airflow/dags/output/query_test"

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
        raise ValueError(f"expected_cols : {expected_cols}")

    df.columns = expected_cols
    return df

def load_excel_to_postgres():
    from sqlalchemy.types import BigInteger
    df_employees = read_and_fix("employees", ["id", "name", "department_id", "first_salary", "hire_date"])
    df_departments = read_and_fix("departements", ["id", "name"])
    df_salaries = read_and_fix("salaries", ["employee_id", "salary", "effective_date"])

    df_employees["hire_date"] = pd.to_datetime(df_employees["hire_date"])
    df_salaries["effective_date"] = pd.to_datetime(df_salaries["effective_date"])
    df_salaries["salary"] = pd.to_numeric(df_salaries["salary"], errors="coerce")

    df_employees["id"] = pd.to_numeric(df_employees["id"], errors="coerce").astype("Int64")
    df_departments["id"] = pd.to_numeric(df_departments["id"], errors="coerce").astype("Int64")
    df_salaries["employee_id"] = pd.to_numeric(df_salaries["employee_id"], errors="coerce").astype("Int64")

    df_employees.to_sql("df_employees", engine, if_exists="replace", index=False)
    df_departments.to_sql(
        "df_departments", engine, if_exists="replace", index=False,
        dtype={"id": BigInteger()}
    )
    df_salaries.to_sql("df_salaries", engine, if_exists="replace", index=False)

def run_queries_and_export():
    os.makedirs(output_dir, exist_ok=True)

    output_xlsx = os.path.join(output_dir, "query_results.xlsx")

    queries = [
        {"name": "Employees_5_years", "sql_file": f"{query_dir}/employees_5_years.sql"},
        {"name": "Departments_Above_Avg_Salary", "sql_file": f"{query_dir}/departments_above_avg_salary.sql"},
        {"name": "Top_5_Highest_Paid", "sql_file": f"{query_dir}/top_5_highest_paid.sql"},
        {"name": "Salary_Increase_Percentage", "sql_file": f"{query_dir}/salary_increase_percentage.sql"},
    ]

    with pd.ExcelWriter(output_xlsx, engine="openpyxl") as writer:
        with engine.connect() as conn:
            for q in queries:
                with open(q["sql_file"]) as f:
                    sql = f.read()

                df_result = pd.read_sql(text(sql), conn)

                df_query_text = pd.DataFrame({"Query": [sql]})

                start_row = 0
                df_query_text.to_excel(writer, sheet_name=q["name"], index=False, startrow=start_row)
                start_row += len(df_query_text) + 2

                df_result.to_excel(writer, sheet_name=q["name"], index=False, startrow=start_row)

                print(f"Sheet '{q['name']}' write to {output_xlsx}")

with DAG(
    dag_id="excel_to_postgres_queries",
    start_date=datetime(2024, 8, 1),
    schedule_interval=None,
    catchup=False,
    doc_md="""
# ETL: Excel -> PostgreSQL -> Query -> Excel Multi-Sheet

## Overview
This DAG performs a complete **Extract - Transform - Load (ETL)** process followed by data analysis and export.

### 1. Extract  
Reads data from the `query_test_source.xlsx` file containing multiple sheets:
- **employees**
- **departements**
- **salaries**

### 2. Transform  
- Cleans and normalizes the raw data (e.g., split single-column strings into structured data).
- Converts data types to appropriate formats (`Int64`, `datetime`, `numeric`).
- Handles missing values and invalid formats.

### 3. Load  
Stores the cleaned data into PostgreSQL in three tables:
- `df_employees`
- `df_departments`
- `df_salaries`

### 4. Query Execution  
Executes 4 predefined SQL queries from the `queries/query_test` directory:
- **Employees_5_years** : Employees with more than 5 years of tenure.  
- **Departments_Above_Avg_Salary** : Departments with an average salary above the global average.  
- **Top_5_Highest_Paid** : The top 5 highest-paid employees.  
- **Salary_Increase_Percentage** : Salary increase percentage per employee.

### 5. Export  
Exports all query results into **a single Excel file** (`query_results.xlsx`) with 4 sheets,  
where each sheet contains:
- The SQL query text.
- The query execution result table.

## Output Structure
query_results.xlsx
- Employees_5_years
- Departments_Above_Avg_Salary
- Top_5_Highest_Paid
- Salary_Increase_Percentage
    """
) as dag:

    task_load = PythonOperator(
        task_id="load_excel_to_postgres",
        python_callable=load_excel_to_postgres,
    )

    task_query = PythonOperator(
        task_id="run_queries_and_export",
        python_callable=run_queries_and_export,
    )

    task_load >> task_query
