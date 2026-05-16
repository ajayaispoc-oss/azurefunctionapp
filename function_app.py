import azure.functions as func
import logging
import pandas as pd
import io
import os
import pyodbc
from transforms import clean_financial_data
app = func.FunctionApp()



# This function will run automatically on a fixed time schedule
# "0 0 0 * * *" means: Every day at exactly 12:00:00 AM UTC 0 */5 * * * *
@app.timer_trigger(schedule="0 */2 * * * *", arg_name="mytimer", run_on_startup=False)
def daily_etl_cleanup(mytimer: func.TimerRequest):
    if mytimer.past_due:
        logging.info('The timer is past due!')

    logging.info('Nightly Scheduled ETL Cleanup Job started automatically...')
    # Put your Pandas/SQL database maintenance logic here


@app.blob_trigger(arg_name="myblob",
                 path="input-container/{name}",
                 connection="AzureWebJobsStorage")
@app.blob_output(arg_name="outputblob",
                path="output-data/{name}.json",
                connection="AzureWebJobsStorage")
def run_etl_pipeline(myblob: func.InputStream, outputblob: func.Out[str]):
   logging.info(f"--- Cloud Shell ETL Pipeline Processing: {myblob.name} ---")

   try:
       # 1. EXTRACT
       blob_bytes = myblob.read()
       df = pd.read_csv(io.BytesIO(blob_bytes))

       logging.info(f"Data Preview:\n{df.head().to_string()}")       
       # 2. TRANSFORM
       #df.columns = df.columns.str.strip().str()#.lower()
       print(df.columns)
       df['processed_at'] = pd.to_datetime('now').strftime('%Y-%m-%d %H:%M:%S')

       # 3. LOAD DESTINATION A: Blob Storage (JSON)
       json_output = df.to_json(orient='records', date_format='iso')
       outputblob.set(json_output)
       logging.info("Successfully copied data to Destination A (Blob Storage).")

       # 4. LOAD DESTINATION B: Azure SQL Table
       connection_string = os.environ.get("AzureSqlConnectionString")
       if not connection_string:
           logging.warning("SQL Connection string missing in Environment Variables.")
           return

       with pyodbc.connect(connection_string) as conn:
           with conn.cursor() as cursor:
               insert_query = """
                   INSERT INTO MarketData (Symbol, Openprice, High, Low, PrevClose, LTP, pctchng, Volume, Value, CA)
                   VALUES (?, ?, ?, ?,?, ?, ?, ?,?, ?)
               """
               for index, row in df.iterrows():
                   cursor.execute(insert_query,
                                  row['Symbol'],
                                  row['Openprice'],
                                  row['High'],
                                  row['Low'],
                                  row['PrevClose'],
                                  row['LTP'],
                                  row['pctchng'],
                                  row['Volume'],
                                  row['Value'],
                                  row['CA']
                                  )
               conn.commit()
               logging.info(f"Successfully inserted {len(df)} rows into Azure SQL Table.")

   except Exception as e:
       logging.error(f"Pipeline failed: {str(e)}")
