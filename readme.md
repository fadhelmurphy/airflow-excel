# Airflow ETL Project (Docker Compose)

This repository contains an **Apache Airflow** setup using Docker Compose,  
with two main DAGs for running ETL pipelines from Excel to PostgreSQL and generating reports.

---

## **DAG Overview**

### 1. `excel_to_postgres_queries`
**Purpose:**  
Extracts data from Excel, runs SQL queries, and saves the results to an Excel file.

**Output File:** `query_results.xlsx`  
**Sheets:**
- `Employees_5_years`
- `Departments_Above_Avg_Salary`
- `Top_5_Highest_Paid`
- `Salary_Increase_Percentage`

---

### 2. `etl_postgres_dag`
**Purpose:**  
Performs a complete ETL process:
1. Loads raw Excel sheets into PostgreSQL.
2. Logs and removes duplicates.
3. Generates daily activity reports.

**Outputs:**
- **Database:**  
  Cleaned raw tables and transformed report tables stored in PostgreSQL.
- **File:**  
  `daily_activity_<date>.xlsx` stored in the output folder.  
  Contains:
  - **Sheet 1:** `User Report` (User-related data)
  - **Sheet 2:** `Transaction Report` (Transaction-related data)

---

## **Setup & Running**

### 1. Clone the repository
```bash
git clone https://github.com/fadhelmurphy/airflow-excel.git
cd airflow-excel
```

### 2. Start Airflow with Docker Compose

```bash
docker-compose up -d
```

## Accessing Airflow

- Open http://localhost:8080

- Default credentials:

- - Username: airflow

- - Password: airflow

## Triggering DAG

### Run excel_to_postgres_queries

Enable the DAG excel_to_postgres_queries.

Trigger it manually or wait for the schedule.

The output file query_results.xlsx will be available in:

/opt/airflow/dags/output/excel_to_postgres_queries/query_results.xlsx

### Run etl_postgres_dag

Go to Airflow UI.

Enable the DAG etl_postgres_dag.

Trigger it manually or wait for the schedule.

The output file will be available in:

/opt/airflow/dags/output/etl_test/daily_activity_<date>.xlsx

