from airflow.decorators import task,dag
from airflow.utils.task_group import TaskGroup
from airflow.operators.bash import BashOperator
from airflow.hooks.base import BaseHook
from airflow.utils.trigger_rule import TriggerRule
from airflow.providers.common.sql.operators.sql import SQLExecuteQueryOperator
from sqlalchemy import create_engine
import urlib
from datetime import datetime
import requests
import pandas as pd
from typing import Dict,Any,List
import logging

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
        
        data_coingecko = read_data_coingecko()

    with TaskGroup('Treatment-Data-Coingecko') as transformation_data:
        @task(trigger_rule=TriggerRule.ONE_SUCCESS)

        def drop_column(response_coingecko:Dict[str,Any]):

            df = pd.json_normalize(response_coingecko)
            
            df.drop(columns=[
                'image','roi','last_updated','id','fully_diluted_valuation',
                 "market_cap_change_24h","market_cap_change_percentage_24h",
                 "total_supply","max_supply","ath_change_percentage",
                 "ath_date","atl_change_percentage","atl_date",
                 "price_change_percentage_24h_in_currency",
                 "roi.times","roi.currency","roi.percentage",],inplace=True)
            
            df = df.astype('object').where(pd.notnull(df),None)
            return df.to_dict(orient='records')

        data_drop = drop_column(data_coingecko)
        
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

            df = df.astype('object').where(pd.notnull(df),None)
            return df.to_dict(orient='records')
        
        data_rename = rename_columns(data_drop)

        @task
        def adequadacao_quantidade(response_coingecko:Dict[str,Any]):

            df = pd.json_normalize(response_coingecko)

            df['QuantidadeMoedasCirculando'] = df['QuantidadeMoedasCirculando'].round(0)

            df = df.astype('object').where(pd.notnull(df),None)
            return df.to_dict(orient='records')

        data_adequadacao = adequadacao_quantidade(data_rename)

    with TaskGroup('Pre-Load-Data') as pre_load_data:

        
        verificar_tabela_existencia = BashOperator(
            task_id = 'verificar-existencia-tabela-Tb_Coingecko_Markets',
            bash_command = 'dbt run-operation valida_tabela',
            cwd = '/opt/airflow/projeto_coingecko'
        )
   
        verificar_tabela_existencia 

    with TaskGroup('Load-Data') as load_data:
        @task(trigger_rule=TriggerRule.ONE_SUCCESS)
        def load_data_coingecko_csv(data_coingecko:Dict[str,any]):

            df = pd.json_normalize(data_coingecko)
            df.to_csv('/opt/airflow/projeto_coingecko/seeds/coingecko_data.csv',index=False)
        
        load_data_coingecko_csv(data_adequadacao)

        load_data_coingecko_db = BashOperator(
            task_id = 'load_data_coingecko_database',
            bash_command = 'dbt seed --select coingecko_data',
            cwd = '/opt/airflow/projeto_coingecko'
        )            

        load_data_coingecko_csv >> load_data_coingecko_db
            

    extract_coingecko >> transformation_data >> load_data
    pre_load_data >> load_data


dag_coingecko()


