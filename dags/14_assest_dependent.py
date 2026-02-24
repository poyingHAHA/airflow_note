from airflow.sdk import dag, task, asset
from pendulum import datetime
import os
from asset_13 import fetch_data

@asset(
    schedule=fetch_data, # This asset will run daily and also whenever the "fetch_data" asset is updated
    # This is optional and is used to specify the location where the output of the asset will be stored.
    uri="/opt/airflow/logs/data/data_process.txt",
    name="process_data",
)
def process_data(self): # self allow you to access the context of the asset, such as the execution date, uri, etc.
    
    # mimic the behavior of fetching data and storing it in a file, you can replace this with your actual data fetching logic
    os.makedirs(os.path.dirname(self.uri), exist_ok=True) # Create the directory if it does not exist
    
    # simulate data fetching by writing to a file
    with open(self.uri, "w") as f:
        f.write(f"Data Processed Successfully")
        
    print(f"Data processed at {self.uri}")