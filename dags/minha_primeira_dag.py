from datetime import datetime
from airflow.decorators import dag, task
from airflow.providers.postgres.hooks.postgres import PostgresHook
import pandas as pd
from pathlib import Path
import pendulum
import psycopg

timezone = pendulum.timezone("America/Sao_Paulo")

@dag(
    dag_id="cargodocs",
    start_date=datetime(2026, 12, 17, tzinfo=timezone),
    schedule="15 00 * * *",
    # schedule="@daily",
    catchup=False,
)
def cargodocs_dag():

    @task
    def extract_dir_dados() -> list[str]:
        directory = Path("dados")
        files = list(directory.glob("*.csv"))

        return [str(arquivo) for arquivo in files]

    @task.branch
    def verificar_arquivos(files: list[str]) -> str:
        if files:
            return "converter_para_dataframe"
        return "lista_vazia"

    @task
    def lista_vazia():
        print("Nenhum arquivo novo")

    @task
    def converter_para_dataframe(files: list[str]) -> str:
        df: pd.DataFrame = pd.read_csv(files[0])
        caminho = "dados/historico/sales_extracted.parquet"
        df.to_parquet(caminho, index=False)
        return caminho

    @task
    def aplicar_limpeza(caminho: str) -> str:
        df = pd.read_parquet(caminho)
        df_copy = df.copy()

        # Removendo linhas duplicadas
        df_copy = df_copy.drop_duplicates()

        # Remover espaços vazios nas colunas str e object
        colunas_texto_espaco_vazio = df_copy.select_dtypes(include=['object', 'string']).columns
        df_copy[colunas_texto_espaco_vazio] = df_copy[colunas_texto_espaco_vazio].apply(lambda col: col.str.strip())

        # Padronizar colunas str para padrão title
        colunas_texto_title = df_copy.select_dtypes(include=['object', 'string']).columns.drop('status')
        df_copy[colunas_texto_title] = df[colunas_texto_title].apply(lambda col: col.str.title())

        caminho_saida = "dados/historico/sales_cleaned.parquet"
        df_copy.to_parquet(caminho_saida, index=False)
        return caminho_saida

    @task
    def obter_sales_bd() -> str:
        hook = PostgresHook(postgres_conn_id="postgres_comex")
        conn = hook.get_conn()

        try:
            cursor = conn.cursor()
            cursor.execute("SELECT * FROM sales;")

            registros = cursor.fetchall()
            colunas = [descricao[0] for descricao in cursor.description]

            df = pd.DataFrame(registros, columns=colunas)

            colunas_decimais = ["unit_value_usd","freight_usd"]

            for coluna in colunas_decimais:
                df[coluna] = pd.to_numeric(df[coluna], errors="coerce")

            caminho = "dados/historico/sales_db.parquet"
            df.to_parquet(caminho, index=False)

            cursor.close()

            return caminho

        finally:
            conn.close()

    @task
    def juntar_dataframes(df_str: str, df_db_str: str) -> str:
        df = pd.read_parquet(df_str)
        df_db = pd.read_parquet(df_db_str)

        colunas_data = ["sale_date", "updated_at"]

        for coluna in colunas_data:
            df[coluna] = pd.to_datetime(df[coluna], errors="coerce")
            df_db[coluna] = pd.to_datetime(df_db[coluna], errors="coerce")

        df_final = pd.concat([df, df_db], ignore_index=True)

        caminho = "dados/historico/sales_base.parquet"
        df_final.to_parquet(caminho, index=False)

        return caminho

    
    @task(multiple_outputs=True)
    def aplicar_filtragem(df_str: str) -> dict[str, str]:
        df = pd.read_parquet(df_str)
        df_copy = df.copy()

        mascara_vazios = df_copy.isna() | df_copy.apply(
            lambda col: col.astype(str).str.strip().eq("")
            if (col.dtype == "object" or pd.api.types.is_string_dtype(col))
            else False
        )

        linhas_vazias = mascara_vazios.any(axis=1)

        linhas_negativas = df_copy["quantity"] <= 0

        status_validos = ["COMPLETED", "IN_PROGRESS", "CANCELLED"]

        mascara_status_invalido = ~df_copy["status"].isin(status_validos)

        mascara_quarentena = (linhas_vazias | linhas_negativas | mascara_status_invalido)

        df_quarantine = df_copy[mascara_quarentena].copy()

        df_quarantine["quarantine_reason"] = (
            "Possui valores vazios, quantidade inválida ou status não permitido"
        )

        df_valido = df_copy[~mascara_quarentena].copy()

        df_ordenado = (df_valido.drop_duplicates().sort_values("updated_at", ascending=False))
        mascara_antigos = df_ordenado.duplicated(subset=["sale_id"], keep="first")

        duplicados = df_ordenado[mascara_antigos].copy()

        duplicados["quarantine_reason"] = "Registro duplicado mais antigo"

        df_quarantine = pd.concat([df_quarantine, duplicados], ignore_index=True)

        df_limpo = df_ordenado[~mascara_antigos].copy()

        caminho_limpo = "dados/historico/sales_final.parquet"
        caminho_quarantine = "dados/historico/sales_quarantine.parquet"

        df_limpo.to_parquet(caminho_limpo, index=False)
        df_quarantine.to_parquet(caminho_quarantine, index=False)

        return {
            "limpo": caminho_limpo,
            "quarantine": caminho_quarantine
        }


    @task
    def salvar_arquivo(df_str: str, df_quarantine_str: str):
        df = pd.read_parquet(df_str)
        df_quarantine = pd.read_parquet(df_quarantine_str)

        df.to_excel("dados/response/sales_clean.xlsx", index=False)
        if not df_quarantine.empty:
            df_quarantine.to_excel("dados/response/sales_quarantine.xlsx", index=False)

    @task
    def inserir_sales(caminho: str):
        df = pd.read_parquet(caminho)
        hook = PostgresHook(postgres_conn_id="postgres_comex")
        conn = hook.get_conn()

        try:
            cursor = conn.cursor()

            colunas = [
                "sale_id",
                "process_number",
                "sale_date",
                "origin_country",
                "destination_country",
                "customer",
                "product_category",
                "quantity",
                "unit_value_usd",
                "freight_usd",
                "status",
                "updated_at"
            ]

            consulta = """
                INSERT INTO sales (
                    sale_id, process_number, sale_date,
                    origin_country, destination_country,
                    customer, product_category, quantity,
                    unit_value_usd, freight_usd, status, updated_at
                )
                VALUES (
                    %s, %s, %s, %s, %s, %s,
                    %s, %s, %s, %s, %s, %s
                )
            """

            valores = [tuple(
                        None if pd.isna(valor) else valor
                        for valor in linha
                    )
                for linha in df[colunas].itertuples(index=False, name=None)]

            cursor.executemany(consulta, valores)
            conn.commit()

        except Exception:
            conn.rollback()
            raise
        finally:
            conn.close()
    

    @task(trigger_rule="none_failed_min_one_success")
    def finalizar():
        print("Fluxo concluído.")

    arquivos = extract_dir_dados()
    ramo = verificar_arquivos(arquivos)

    vazio = lista_vazia()

    caminho_csv = converter_para_dataframe(arquivos)
    caminho_limpo = aplicar_limpeza(caminho_csv)

    caminho_db = obter_sales_bd()

    juncao_dataframe = juntar_dataframes(caminho_limpo, caminho_db)

    resultado = aplicar_filtragem(juncao_dataframe)

    salvar = salvar_arquivo(resultado["limpo"], resultado["quarantine"])

    inserir_dados = inserir_sales(resultado["limpo"])

    final = finalizar()

    ramo >> [caminho_csv, vazio]

    [caminho_limpo, caminho_db] >> juncao_dataframe
    juncao_dataframe >> resultado

    resultado >> [salvar, inserir_dados]

    [salvar, inserir_dados, vazio] >> final

cargodocs_dag()