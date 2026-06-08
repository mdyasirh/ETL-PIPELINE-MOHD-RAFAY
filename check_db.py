import sqlite3
import pandas as pd

# Connect to the database
conn = sqlite3.connect('stocks.db')

# Write a quick SQL query to get the first 10 rows
query = "SELECT * FROM daily_metrics LIMIT 10;"

# Use pandas to read and print the result nicely
df = pd.read_sql_query(query, conn)
print("--- First 10 rows of daily_metrics ---")
print(df.to_string())

conn.close()