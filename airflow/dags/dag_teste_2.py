from airflow import DAG
from airflow.providers.mysql.hooks.mysql import MySqlHook
from airflow.providers.postgres.hooks.postgres import PostgresHook
from airflow.operators.python import PythonOperator
from datetime import datetime, timedelta
import pandas as pd


# Configurações padrão da DAG
default_args = {
    'owner': 'airflow',
    'depends_on_past': False,
    'email_on_failure': False,
    'email_on_retry': False,
    'retries': 1,
    'retry_delay': timedelta(minutes=5),
}

def extract_from_mysql(**context):
    """Extrai dados do MySQL"""
    mysql_hook = MySqlHook(mysql_conn_id='mysql_conn')

    # Query de exemplo - ajuste para sua tabela
    sql = """
        SELECT *
        FROM sua_tabela
        WHERE data_criacao >= DATE_SUB(CURDATE(), INTERVAL 1 DAY)
    """

    df = mysql_hook.get_pandas_df(sql)

    print(f"Extraídos {len(df)} registros do MySQL")

    # Salva no XCom para próxima task
    context['task_instance'].xcom_push(
        key='dados_extraidos', value=df.to_json())

    return len(df)


def transform_data(**context):
    """Transforma os dados (exemplo com pandas)"""
    # Pega dados do XCom
    ti = context['task_instance']
    dados_json = ti.xcom_pull(key='dados_extraidos', task_ids='extract')

    df = pd.read_json(dados_json)

    # Exemplo de transformações
    # df = df.dropna()  # Remove nulos
    # df['valor'] = df['valor'] * 1.1  # Aplica cálculo
    # df['data_processamento'] = datetime.now()

    print(f"Transformados {len(df)} registros")

    # Salva transformado
    ti.xcom_push(key='dados_transformados', value=df.to_json())

    return len(df)


def load_to_postgres(**context):
    """Carrega dados no PostgreSQL"""
    ti = context['task_instance']
    dados_json = ti.xcom_pull(key='dados_transformados', task_ids='transform')

    df = pd.read_json(dados_json)

    postgres_hook = PostgresHook(postgres_conn_id='postgres_conn')
    engine = postgres_hook.get_sqlalchemy_engine()

    # Carrega no Postgres
    df.to_sql(
        name='tabela_destino',
        con=engine,
        schema='public',     # ou seu schema
        if_exists='append',  # 'replace' para substituir, 'append' para adicionar
        index=False,
        method='multi',      # Mais rápido para grandes volumes
        chunksize=1000
    )

    print(f"Carregados {len(df)} registros no PostgreSQL")

    return len(df)


# Define a DAG
with DAG(
    dag_id='DAG_2_mysql_to_postgres',
    default_args=default_args,
    description='ETL de MySQL para PostgreSQL',
    schedule_interval='0 2 * * *',  # Todo dia às 2h da manhã
    start_date=datetime(2025, 1, 21),
    catchup=False,  # Não executar datas passadas
    tags=['etl', 'mysql', 'postgres'],
) as dag:

    # Task 1: Extract
    extract_task = PythonOperator(
        task_id='extract',
        python_callable=extract_from_mysql,
        provide_context=True,
    )

    # Task 2: Transform
    transform_task = PythonOperator(
        task_id='transform',
        python_callable=transform_data,
        provide_context=True,
    )

    # Task 3: Load
    load_task = PythonOperator(
        task_id='load',
        python_callable=load_to_postgres,
        provide_context=True,
    )

    # Define a ordem de execução
    extract_task >> transform_task >> load_task
