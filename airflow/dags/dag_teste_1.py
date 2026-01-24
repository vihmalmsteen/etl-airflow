from airflow.decorators import dag, task
from airflow.providers.mysql.hooks.mysql import MySqlHook
from datetime import datetime, timedelta
import pandas as pd
import duckdb


# Configurações padrão
default_args = {
    'owner': 'airflow',
    'retries': 1,
    'retry_delay': timedelta(minutes=5),
}


@dag(
    dag_id="DAG_1_etl_json_to_duckdb",
    default_args=default_args,
    schedule=None,
    start_date=datetime(2026, 1, 1),
    catchup=False,
    tags=["estudo", "duckdb", "json"],
)
def etl_vendas_json():

    @task
    def extrair_dados():
        """Simula dados com estruturas complexas (JSON/Listas)."""
        dados = [
            {"id": 1,
                "info": '{"produto": "Teclado", "tags": ["periferico", "rgb"]}', "valor": 150.0},
            {"id": 2,
                "info": '{"produto": "Mouse", "tags": ["periferico", "wireless"]}', "valor": 80.0},
            {"id": 3,
                "info": '{"produto": "Monitor", "tags": ["video", "4k"]}', "valor": 1200.0}
        ]
        return dados

    @task
    def transformar_com_duckdb(registros):
        """
        Usa o DuckDB para fazer o wrangling do JSON (o que você queria!).
        Isso é muito mais rápido que loops em Python.
        """

        df_raw = pd.DataFrame(registros)

        # Conecta ao DuckDB em memória para transformação rápida
        con = duckdb.connect()
        
        # garante que "df" exista como tabela no DuckDB
        con.register("df_raw", df_raw)

        # Lendo o arquivo do volume montado (possível por ser apontado no vol do compose)
        sql_file = 'dag_1_transform'
        with open(f'/opt/airflow/dags/sql/{sql_file}.sql', 'r') as f:
            query = f.read()

        # Executando o wrangling do DuckDB em cima do file sql lido
        df_transformado = con.sql(query).df()
        return df_transformado.to_dict(orient="records")

    @task
    def carregar_duckdb(registros):
        """Salva em um banco DuckDB persistente."""
        
        df = pd.DataFrame(registros)

        file_name = "output_dag_1.db"
        db_path = f"/opt/airflow/dags/{file_name}"
        con = duckdb.connect(db_path)
        con.register("df", df)

        # cria tabela com as colunas do df (sem dados)
        con.execute(
            "CREATE TABLE IF NOT EXISTS vendas_final AS SELECT * FROM df WHERE 1=0")

        # deletando registros antigos e inserindo novos
        con.execute("DELETE FROM vendas_final WHERE id IN (SELECT id FROM df)")

        con.execute("""
            INSERT INTO vendas_final (id, produto, tag_principal, valor_reajustado)
            SELECT id, produto, tag_principal, valor_reajustado
            FROM df
        """)

        count = con.execute("SELECT count(*) FROM vendas_final").fetchone()[0]
        print(f"Total de registros no banco: {count}")

        con.close()

    # @task
    # def persistir_no_postgres(registros):
    #     df = pd.DataFrame(registros)

    # #   esse hook conecta a um db mysql que precisa de config lá no airflow webserver (aqui é só a string)
    #     mysql_hook = MySqlHook(mysql_conn_id='posgres_conn')

    # #   O sqlalchemy_engine facilita muito o envio do Pandas para o MySQL
    #     engine = mysql_hook.get_sqlalchemy_engine()

    # #   Insere os dados limpos na tabela final
    #     df.to_sql('vendas_processadas', con=engine, if_exists='append', index=False)
    #     print("Dados persistidos com sucesso no MySQL!")

    # Fluxo da DAG
    dados_brutos = extrair_dados()
    dados_limpos = transformar_com_duckdb(dados_brutos)
    carregar_duckdb(dados_limpos)


# Instancia a DAG
etl_vendas_json()
