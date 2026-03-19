from io import BytesIO
import io
import pandas as pd

from airflow.hooks.base import BaseHook
from airflow.exceptions import AirflowNotFoundException
from minio import Minio
from airflow.providers.postgres.hooks.postgres import PostgresHook

import json

BUCKET_NAME = "stock-market"

def get_minio_client():
    minio = BaseHook.get_connection("minio_storage")
    client = Minio(
        endpoint=minio.extra_dejson['endpoint'].split("//")[1],
        access_key=minio.login,
        secret_key=minio.password,
        secure=False
    )
    return client

def _get_stock_prices(url: str , symbol: str):
    import requests
    url = f"{url}{symbol}?period1=1613430000&period2=1771714800&interval=1wk&includePrePost=true&events=div%7Csplit%7Cearn&lang=en-US&region=US&source=cosaic"
    api = BaseHook.get_connection("yahoo_finance_api")
    response = requests.get(url, headers = api.extra_dejson['headers'])
    return json.dumps(response.json()['chart']['result'][0])


def _store_stock_prices(stocks: str):
    client = get_minio_client()

    bucket_name = "stock-market"
    
    if not client.bucket_exists(bucket_name):
        client.make_bucket(bucket_name)
    
    stocks = json.loads(stocks)
    symbol = stocks['meta']['symbol']
    data = json.dumps(stocks , ensure_ascii=False).encode('utf-8')
    objw = client.put_object(
        bucket_name=bucket_name,
        object_name = f"{symbol}/prices.json",
        data=BytesIO(data),
        length=len(data)
    )
    return f"{objw.bucket_name}/{symbol}"

def  _get_formatted_csv(path: str):
    client = get_minio_client()
    prefix_name = f"{path.split('/')[1]}/formatted_prices/"
    objects = client.list_objects(BUCKET_NAME, prefix=prefix_name , recursive=True)
    for obj in objects:
        if obj.object_name.endswith('.csv'):
            return f"{obj.object_name}"
    return AirflowNotFoundException(f"No CSV file found in {prefix_name}")


def _load_to_dw(csv_path: str) -> str:
    
    # Get MinIO client
    client = get_minio_client()
    
    print(f"Reading CSV from {BUCKET_NAME}/{csv_path}")
    
    # Read file from MinIO
    response = client.get_object(BUCKET_NAME, csv_path)
    file_content = response.read().decode('utf-8')
    response.close()
    
    # Parse CSV with pandas
    df = pd.read_csv(io.StringIO(file_content))
    
    # Connect to PostgreSQL
    pg_hook = PostgresHook(postgres_conn_id='postgres' )
    
    # Generate column definitions from DataFrame dtypes
    column_defs = []
    for col, dtype in df.dtypes.items():
        col_name = col.lower().replace(' ', '_')
        if 'int' in str(dtype):
            sql_type = 'BIGINT'
        elif 'float' in str(dtype):
            sql_type = 'FLOAT'
        else:
            sql_type = 'VARCHAR(255)'
        column_defs.append(f"{col_name} {sql_type}")
    
    # Create table SQL
    columns_sql = ", ".join(column_defs)
    create_table_sql = f"""
        DROP TABLE IF EXISTS public.stock_market;
        CREATE TABLE public.stock_market (
            id SERIAL PRIMARY KEY,
            {columns_sql}
        );
    """
    
    # Execute table creation
    pg_hook.run(create_table_sql)
    print("Table stock_market created successfully")
    
    # Insert data row by row
    for idx, row in df.iterrows():
        col_names = ", ".join([col.lower().replace(' ', '_') for col in df.columns])
        placeholders = ", ".join(["%s"] * len(df.columns))
        insert_sql = f"INSERT INTO public.stock_market ({col_names}) VALUES ({placeholders})"
        pg_hook.run(insert_sql, parameters=tuple(row))
    
    print(f"Successfully loaded {len(df)} rows into stock_market table")
    return f"Loaded {len(df)} rows"

