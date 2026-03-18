import pandas as pd

file_path = "D:\\Data_load\\DLA\\BACKEND\\Extract\\EH6\\eh6\\BKDF\\BKDF_20260312_121021.parquet"

df = pd.read_parquet(file_path)

print(df.head())      # first 5 rows
print(df.shape)       # rows and columns
print(df.columns)     # column names