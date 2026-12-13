from airflow.decorators import task,dag
from airflow.utils.task_group import TaskGroup
from airflow.hooks.base import BaseHook
from airflow.providers.common.sql.operators.sql import SQLExecuteQueryOperator
from datetime import datetime
import requests
import pandas

@dag(dag_id='dag_coingecko',schedule=None,catchup=False,start_date= datetime(2026,12,12))

def dag_coingecko():
    with TaskGroup('Extract-Data-Coingecko') as extract_coingecko:
        @task
        def read_data_coingecko(currency:str = 'brl',order : str = "market_cap_desc",per_page : int = 100,page : int = 2,price_change_percentage : str = "1h,24h,7d"):
            
            connection = BaseHook.get_connection('CoinGecko')
            url = connection.host

            parametros = {
                "vs_currency" : currency,
                "order" : order,
                "per_page" : per_page,
                "page" : page,
                "price_change_percentage" : price_change_percentage,
            }

            response = requests.get(url,params=parametros)
            response.raise_for_status()
            data = response.json()

            return data

        read_data_coingecko()



dag_coingecko()


