from airflow.decorators import dag , task 
from airflow.sensors.base import PokeReturnValue
from airflow.hooks.base import BaseHook
from airflow.operators.python import PythonOperator
from airflow.providers.docker.operators.docker import DockerOperator

from datetime import datetime
from include.stock_market.tasks import _get_formatted_csv, _get_stock_prices , _store_stock_prices , BUCKET_NAME, _load_to_dw

SYMBOL = "NVDA"


@dag(
    start_date=datetime(2024,1,1),
    schedule= '@daily' ,
    catchup = False,
    tags = ['stock_market'],
    )

def stock_market():
    
    @task.sensor(poke_interval=10 , timeout=300 , mode = "poke")
    def is_api_available() -> PokeReturnValue:
        import requests 
        api = BaseHook.get_connection("yahoo_finance_api")
        url = f"{api.host}{api.extra_dejson['endpoint']}"
        print(f"Checking API availability at {url}")

        try:
            response = requests.get(url, headers = api.extra_dejson['headers'])
            condition = response.json()['finance']['result'] is None
            if condition:
                print("API is available.")
                return PokeReturnValue(True, xcom_value = url)
            else:
                print(f"API returned status code.")
                return PokeReturnValue(False, f"API returned status code {response.json()['finance']['error']['description']}") 
            
        except requests.exceptions.RequestException as e:
            print(f"API request failed: {e}")
            return PokeReturnValue(False, f"API request failed: {e}")

    get_stock_prices = PythonOperator (
        task_id = "get_stock_prices",
        python_callable = _get_stock_prices,
        op_kwargs = {"url": '{{ti.xcom_pull(task_ids="is_api_available")}}' , 'symbol': SYMBOL}
    )

    stores_prices = PythonOperator (
        task_id = "stores_prices",
        python_callable = _store_stock_prices,
        op_kwargs = {"stocks": '{{ti.xcom_pull(task_ids="get_stock_prices")}}'}
    )

    format_prices = DockerOperator(
        task_id = 'format_prices',
        image = 'airflow/stock-app',
        container_name = 'format_prices',
        api_version = 'auto',
        auto_remove = 'success',
        docker_url ="tcp://docker-proxy:2375",
        network_mode = 'container:spark-master',
        tty=True,
        xcom_all= False ,
        mount_tmp_dir = False,
        environment = {
            "SPARK_APPLICATION_ARGS": '{{ti.xcom_pull(task_ids="stores_prices")}}'
        }
    )

    get_formatted_csv = PythonOperator (
        task_id = "get_formatted_csv",
        python_callable = _get_formatted_csv,
        op_kwargs = {"path": '{{ti.xcom_pull(task_ids="stores_prices")}}'}
    )
    
    load_to_dw_task = PythonOperator (
        task_id = "load_to_dw",
        python_callable = _load_to_dw,
        op_kwargs = {"csv_path": '{{ti.xcom_pull(task_ids="get_formatted_csv")}}'}
    )


    is_api_available() >> get_stock_prices >> stores_prices >> format_prices >> get_formatted_csv >> load_to_dw_task 

stock_market()