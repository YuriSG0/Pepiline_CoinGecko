from airflow.decorators import task,dag
from airflow.utils.task_group import TaskGroup
from airflow.hooks.base import BaseHook
from airflow.utils.trigger_rule import TriggerRule
from airflow.providers.common.sql.operators.sql import SQLExecuteQueryOperator
from datetime import datetime
import requests
import pandas as pd
from typing import Dict,Any,List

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

    with TaskGroup('Treatment-Data-Coingecko') as transformation_data:
        @task(trigger_rule=TriggerRule.ONE_SUCESS)

        def drop_column(response_coingecko:Dict[str,Any]):

            df = pd.json_normalize(response_coingecko)
            
            df.drop(columns=[
                'image','roi','last_updated','id','fully_diluted_valuation'
                 "market_cap_change_24h","market_cap_change_percentage_24h",
                 "total_supply","max_supply","ath_change_percentage",
                 "ath_date","atl_change_percentage","atl_date",
                 "price_change_percentage_24h_in_currency",
                 "roi.times","roi.currency","roi.percentage",],inplace=True)
            
            return df.to_dict(orient='records')
        
        @task
        def rename_columns(response_coingecko:Dict[str,Any]):

            df = pd.json_normalize(response_coingecko)
            
            df.rename(columns={
                   'symbol' : 'Sigla',
                   'name' : 'Nome',
                   'current_price' : 'PrecoUnitario',
                   'market_cap' : 'CapitalizacaoMercado',
                   'market_cap_rank' : 'PosicaoMoedaRankingGlobal',
                   'total_volume' : 'VolumeTotal',
                   'high_24h' : 'MaiorPreconoDia',
                   'low_24h' : 'MenorPreconoDia',
                   'price_change_24h' : 'DiferencaPreconoDia',
                   'price_change_percentage_24h' : 'VariacaoPercentualnoDia',
                   'circulating_supply' : 'QuantidadeMoedasCirculando',
                   'ath':'MaiorPrecoHistorico',
                   'atl':'MenorPrecoHistorico',
                   'price_change_percentage_1h_in_currency':'VariacaoPercentualUltimaHora',
                   'price_change_percentage_7d_in_currency' : 'VariacaoPercentualUltimaSemana'
            },inplace=True)

            return df.to_dict(orient='records')

        @task
        def adequadacao_quantidade(response_coingecko:Dict[str,Any]):

            df = pd.json_normalize(response_coingecko)

            df['QuantidadeMoedasCirculando'] = df['QuantidadeMoedasCirculando'].round(0)

            return df.to_dict(orient='records')
        



        read_data_coingecko()



dag_coingecko()


