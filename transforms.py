# In a file named transforms.py
import pandas as pd

def clean_financial_data(df: pd.DataFrame) -> pd.DataFrame:
    df.columns = df.columns.str.strip().str.lower()
    df['processed_at'] = pd.to_datetime('now')
    return df
