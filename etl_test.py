import pandas as pd
import duckdb
import os
from datetime import datetime

excel_path = "source/etl_test_source.xlsx"
duckdb_path = "output/etl_output.duckdb"
query_dir = "queries/etl_test"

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
        raise ValueError(f"Sheet '{sheet_name}' expected columns: {expected_cols}")
    df.columns = expected_cols
    return df

def read_sql_file(filename):
    with open(os.path.join(query_dir, filename), "r") as f:
        return f.read()

# Extract data
df_users = read_and_fix("users", ["User_ID", "Name", "Email", "Phone"])
df_transactions = read_and_fix("transactions", ["Transaction_ID", "User_ID", "Transaction_Amount", "Timestamp"])
df_memberships = read_and_fix("membership_purchases", ["Membership_ID", "User_ID", "Membership_Type", "Purchase_Date", "Expiry_Date"])
df_mdr = read_and_fix("mdr_data", ["MDR_ID", "Membership_Type", "MDR_Percentage"])
df_activity = read_and_fix("user_activity", ["Activity_ID", "User_ID", "Activity_Type", "Activity_Date"])

# Data cleaning & convert types
for df, cols in [
    (df_transactions, [("Timestamp", "datetime64[ns]"), ("Transaction_Amount", "float")]),
    (df_memberships, [("Purchase_Date", "datetime64[ns]"), ("Expiry_Date", "datetime64[ns]")]),
    (df_activity, [("Activity_Date", "datetime64[ns]")]),
    (df_mdr, [("MDR_Percentage", "float")]),
]:
    for col, dtype in cols:
        df[col] = pd.to_datetime(df[col], errors='coerce') if "datetime" in dtype else pd.to_numeric(df[col], errors='coerce')

for df, col in [(df_users, "User_ID"), (df_transactions, "User_ID"), (df_memberships, "User_ID"), (df_activity, "User_ID")]:
    df[col] = pd.to_numeric(df[col], errors='coerce')

# Remove duplicates
df_users.drop_duplicates(subset=["User_ID"], inplace=True)
df_transactions.drop_duplicates(subset=["Transaction_ID"], inplace=True)
df_memberships.drop_duplicates(subset=["Membership_ID"], inplace=True)
df_mdr.drop_duplicates(subset=["MDR_ID"], inplace=True)
df_activity.drop_duplicates(subset=["Activity_ID"], inplace=True)

# DuckDB connect & register
os.makedirs(os.path.dirname(duckdb_path), exist_ok=True)
con = duckdb.connect(database=duckdb_path, read_only=False)

con.register("df_users", df_users)
con.register("df_transactions", df_transactions)
con.register("df_memberships", df_memberships)
con.register("df_mdr", df_mdr)
con.register("df_activity", df_activity)

today = pd.Timestamp(datetime.now().date())

# Baca query dari file dan lakukan substitusi tanggal hari ini
def load_query(name):
    sql = read_sql_file(name)
    return sql.replace("{{today}}", today.strftime("%Y-%m-%d"))

df_user_profile = con.execute(load_query("user_profile.sql")).fetchdf()
df_transaction_report = con.execute(load_query("transaction_report.sql")).fetchdf()
df_user_activity_report = con.execute(load_query("user_activity_report.sql")).fetchdf()


# Save to DuckDB tables
for tbl_name, df in [
    ("user_profile", df_user_profile),
    ("transaction_report", df_transaction_report),
    ("user_activity_report", df_user_activity_report),
]:
    print(f"Saving {tbl_name} with {len(df)} records.")
    con.execute(f"DROP TABLE IF EXISTS {tbl_name}")
    con.register(f"{tbl_name}_df", df)
    con.execute(f"SELECT * FROM {tbl_name}_df")
    con.execute(f"CREATE TABLE {tbl_name} AS SELECT * FROM {tbl_name}_df")

print(f"ETL complete. Data saved to DuckDB database file at {duckdb_path}")
