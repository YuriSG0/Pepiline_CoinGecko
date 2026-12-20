from airflow.decorators import task,dag
from airflow.utils.task_group import TaskGroup
from airflow.operators.bash import BashOperator
from airflow.hooks.base import BaseHook
from airflow.utils.trigger_rule import TriggerRule
from airflow.providers.common.sql.operators.sql import SQLExecuteQueryOperator
from datetime import datetime
import requests
import pandas as pd
from typing import Dict,Any
from pathlib import Path
import urllib
from sqlalchemy import create_engine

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

        def criacao_engine() -> str:
            conn_coingecko = BaseHook.get_connection('db-finacial-coingecko')
            extras_coingecko = conn_coingecko.extra_dejson
        
            driver = extras_coingecko.get('driver','ODBC Driver 18 for SQL Server')
            trust_cert = extras_coingecko.get('TrustServerCertificate','yes')
        
            conn_dbc = (
                        f"DRIVER={{{driver}}};"
                        f"SERVER={conn_coingecko.host};"
                        f"DATABASE=Financial;"
                        f"UID={conn_coingecko.login};"
                        f"PWD={conn_coingecko.password};"
                        f"TrustServerCertificate={trust_cert};"
            )
        
            params = urllib.parse.quote_plus(conn_dbc)
            return create_engine(f'mssql+pyodbc:///?odbc_connect={params}',fast_executemany=True)

        
        engine_coingecko = criacao_engine()

    with TaskGroup('Load-Data') as load_data:
        @task(trigger_rule=TriggerRule.ONE_SUCCESS)
        def load_data_coingecko(data_coingecko:Dict[str,any],engine=engine_coingecko):
            
            df = pd.json_normalize(data_coingecko)
            df = df.astype('object').where(pd.notnull(df),None)
            df.to_sql(
                'Tb_Coingecko_Markets',
                con=engine,
                schema = 'dbo',
                if_exists = 'replace',
                index=False
            )
            
        load_data_coingecko(data_adequadacao)

    

    with TaskGroup('Test-Data-Coingecko') as test_data:
        
        verificacao_nome_null = BashOperator(
            task_id = 'valida-nome-null',
            bash_command = "dbt test --select name_null",
            cwd = '/opt/airflow/projeto_coingecko'
        )

        verificacao_posicao_rank_null = BashOperator(
            task_id = 'valida-posicao-rank_null',
            bash_command = 'dbt test --select posicaorankink_null',
            cwd = '/opt/airflow/projeto_coingecko'
        )

        verificacao_quantidade_negativa = BashOperator(
            task_id = 'valida_quantidade_negativa',
            bash_command = 'dbt test --select quantidade_negativa',
            cwd = '/opt/airflow/projeto_coingecko'
        )

        verificacao_nome_null >> verificacao_posicao_rank_null >> verificacao_quantidade_negativa


    extract_coingecko >> transformation_data >> load_data
    pre_load_data >> load_data >> test_data  

dag_coingecko()


