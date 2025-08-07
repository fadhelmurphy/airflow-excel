import pandas as pd
import duckdb
import os

excel_path = "source/query_test_source.xlsx"
output_dir = "output/query_test"

def read_and_fix(sheet_name, expected_cols):
    df_raw = pd.read_excel(excel_path, sheet_name=sheet_name, header=None)

    if df_raw.shape[1] == 1:
        print(f"Splitting '{sheet_name}' on commas...")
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

df_employees = read_and_fix("employees", ["id", "name", "department_id", "first_salary", "hire_date"])
df_departments = read_and_fix("departements", ["id", "name"])
df_salaries = read_and_fix("salaries", ["employee_id", "salary", "effective_date"])

df_employees["hire_date"] = pd.to_datetime(df_employees["hire_date"])
df_salaries["effective_date"] = pd.to_datetime(df_salaries["effective_date"])
df_salaries["salary"] = pd.to_numeric(df_salaries["salary"], errors="coerce")

df_employees["id"] = pd.to_numeric(df_employees["id"], errors='coerce')
df_departments["id"] = pd.to_numeric(df_departments["id"], errors='coerce')
df_salaries["employee_id"] = pd.to_numeric(df_salaries["employee_id"], errors='coerce')

con = duckdb.connect()
con.register("df_employees", df_employees)
con.register("df_departments", df_departments)
con.register("df_salaries", df_salaries)

os.makedirs(output_dir, exist_ok=True)

def read_sql_file(path):
    with open(path) as f:
        return f.read()

queries = [
    {"name": "Employees_5_years", "sql_file": "queries/query_test/employees_5_years.sql"},
    {"name": "Departments_Above_Avg_Salary", "sql_file": "queries/query_test/departments_above_avg_salary.sql"},
    {"name": "Top_5_Highest_Paid", "sql_file": "queries/query_test/top_5_highest_paid.sql"},
    {"name": "Salary_Increase_Percentage", "sql_file": "queries/query_test/salary_increase_percentage.sql"},
]

for q in queries:
    sql = read_sql_file(q["sql_file"])
    df_result = con.execute(sql).fetchdf()

    csv_path = os.path.join(output_dir, f"{q['name']}.csv")
    df_result.to_csv(csv_path, index=False)
    print(f"Result '{q['name']}' saved on {csv_path}")
