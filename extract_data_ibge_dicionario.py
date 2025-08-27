import io
import requests
import pandas as pd
import openpyxl
from pyspark.sql import SparkSession
from pyspark.sql.utils import AnalysisException
from functools import reduce
from pyspark.sql import DataFrame
import os
import unicodedata
from pyspark.sql import functions as f
from pyspark.sql.window import Window


# os componentes corretos do Spark (Java/Scala).
os.environ["SPARK_HOME"] = r"C:\Spark\spark-4.0.0-bin-hadoop3"
os.environ["HADOOP_HOME"] = r"C:\hadoop"
os.environ["PYSPARK_PYTHON"] = r"C:\Users\Velozo\Documents\Projetos\teste_einstein_covid19\.venv\Scripts\python.exe"
os.environ["PYSPARK_DRIVER_PYTHON"] = r"C:\Users\Velozo\Documents\Projetos\teste_einstein_covid19\.venv\Scripts\python.exe"


def normalizar_coluna(nome):
    # Remove acentos, quebra de linha e espaços extras
    nome = unicodedata.normalize('NFKD', nome).encode('ASCII', 'ignore').decode('ASCII')
    nome = nome.replace('\n', ' ').replace('\r', ' ').strip().lower()
    nome = ' '.join(nome.split())
    return nome

#Funcao que extrai o dicionario do IBGE a partir de URLs fornecidas
def extrair_dicionario_variaveis(urls, sheet_names=None):
    if sheet_names is None:
        sheet_names = [
            "dicionário pnad covid",
            "dicionario pnad covid"
        ]
    dicionario = {}
    colunas = [
        "codigo_da_variavel",  # B2
        "descricao",           # D3
        "tipo",                # E3
        "descricao_categoria"  # F3
    ]
    for url in urls:
        print(f"Lendo dicionário de: {url}")
        response = requests.get(url)
        response.raise_for_status()
        xls = pd.ExcelFile(io.BytesIO(response.content), engine="xlrd")
        print("Abas disponíveis:", xls.sheet_names)
        found = False
        for sheet_name in sheet_names:
            try:
                df = pd.read_excel(
                    xls,
                    sheet_name=sheet_name,
                    header=None,
                    skiprows=5,
                    usecols="B,D,E,F",
                    names=colunas
                )
                print("Colunas pandas:", list(df.columns))
                print(df.head(10))
                found = True
                break
            except Exception as e:
                print(f"Erro ao ler aba '{sheet_name}': {e}")
                continue
        if not found:
            print(f"Ocorreu um erro ao processar o arquivo Excel: Nenhuma aba de dicionário encontrada em {url}")
            continue
        # Remove linhas totalmente vazias
        df = df.dropna(how="all")
        # Preenche o campo codigo_da_variavel para baixo (forward fill)
        df["codigo_da_variavel"] = df["codigo_da_variavel"].ffill()
        # Remove linhas sem tipo (ou seja, linhas que não são categorias)
        df = df[df["tipo"].notnull()]
        # Monta o dicionário
        for _, row in df.iterrows():
            dicionario[row["codigo_da_variavel"]] = {
                "descricao": row["descricao"],
                "tipo": row["tipo"],
                "descricao_categoria": row["descricao_categoria"]
            }
    return dicionario

def processar_arquivos(spark, url):
    """
    Baixa um arquivo XLS/XLSX da URL especificada e retorna um DataFrame
    do Spark com as informações contidas no arquivo.
    """
    print(f'Iniciando o download do arquivo de: {url}')
    try:
        response = requests.get(url, timeout=60)
        response.raise_for_status()
        print("Download realizado com sucesso.")

        # Lê apenas as colunas do dicionário, pulando as linhas iniciais
        colunas = [
            "codigo_da_variavel",  # B2
            "descricao",           # D3
            "tipo",                # E3
            "descricao_categoria"  # F3
        ]
        xls = pd.ExcelFile(io.BytesIO(response.content), engine="xlrd")

        # Lista de possíveis nomes para a aba do dicionário
        possiveis_nomes_abas = [
            "dicionário pnad covid",
            "dicionario pnad covid",
            "Dicionário PNAD COVID"
        ]

        pandas_df = None
        for nome_aba in possiveis_nomes_abas:
            try:
                # Tenta ler a aba com o nome atual
                pandas_df = pd.read_excel(
                    xls,
                    sheet_name=nome_aba,
                    header=None,
                    skiprows=5,
                    usecols="B,D,E,F",
                    names=colunas
                )
                print(f"  -> Aba '{nome_aba}' encontrada e lida com sucesso.")
                break  # Sai do loop se a aba for lida com sucesso
            except (ValueError, KeyError):
                # A exceção é esperada se a aba não existir, então apenas continua
                print(f"  -> Aba '{nome_aba}' não encontrada, tentando a próxima...")
                continue

        if pandas_df is None:
            raise ValueError(f"Nenhuma aba de dicionário válida encontrada em {url}. Abas disponíveis: {xls.sheet_names}")

        print(f"Colunas pandas: {list(pandas_df.columns)}")
        print(pandas_df.head(5))

        # Remove linhas totalmente vazias
        pandas_df = pandas_df.dropna(how="all")
        # Preenche o campo codigo_da_variavel para baixo (forward fill)
        pandas_df["codigo_da_variavel"] = pandas_df["codigo_da_variavel"].ffill()
        # Remove linhas sem tipo (ou seja, linhas que não são categorias)
        pandas_df = pandas_df[pandas_df["tipo"].notnull()]

        # Converte o dataframe do pandas para um dataframe do spark
        spark_df = spark.createDataFrame(pandas_df)

        return spark_df

    except requests.exceptions.RequestException as e:
        print(f"Erro ao baixar o arquivo: {url} Erro: {e}")
    except (ValueError, KeyError, Exception) as e:
        print(f"Erro ao ler ou processar o arquivo de {url}. Verifique se o arquivo esta no formato correto. Erro: {e}")
    return None


def get_dictionary_data(spark: SparkSession, urls_multiplos) -> DataFrame | None:
    """
    Função que orquestra o download e a criação do DataFrame unificado
    do dicionário de dados.
    """
    lista_de_dfs = []
    for url in urls_multiplos:
        df = processar_arquivos(spark, url)
        if df:
            lista_de_dfs.append(df)

    if lista_de_dfs:
        print("\nUnificando todos os DataFrames do dicionário...")
        df_final_combinado = reduce(lambda df1, df2: df1.unionByName(df2, allowMissingColumns=True), lista_de_dfs)
        return df_final_combinado
    return None


def substituir_categorias(df_dados: DataFrame, df_dicionario: DataFrame) -> DataFrame:
    """
    Substitui os códigos numéricos pelas suas descrições textuais com base no dicionário.
    Esta versão é otimizada para usar joins em vez de UDFs em loop.
    """
    print("\nIniciando a substituição de categorias...")

    # Prepara o dicionário para os joins, preenchendo os códigos de variável faltantes (ffill)
    # e garantindo que os tipos de dados sejam consistentes.
    window_spec = Window.orderBy("posicao_inicial").rowsBetween(Window.unboundedPreceding, Window.currentRow)

    dicionario_filled = df_dicionario.withColumn("posicao_inicial", f.monotonically_increasing_id())
    last_var_code = f.last("codigo_da_variavel", ignorenulls=True).over(window_spec)

    #Faz um cache do mapa de categorias para melhorar a performance
    mapa_categorias = dicionario_filled.withColumn("codigo_da_variavel_ffill", last_var_code) \
                                       .filter(f.col("tipo").isNotNull()) \
                                       .select(
                                           f.col("codigo_da_variavel_ffill").alias("variavel"),
                                           f.col("tipo").cast("string").alias("codigo_categoria"),
                                           f.col("descricao_categoria")
                                       ).distinct()

    mapa_categorias.cache()
    print(f"Dicionário de categorias preparado com {mapa_categorias.count()} mapeamentos.")

    # Inicia o DataFrame processado como o DataFrame original
    df_processado = df_dados
    colunas_a_substituir = [row.variavel for row in mapa_categorias.select("variavel").distinct().collect()]

    substituted_count = 0
    for col_name in colunas_a_substituir:
        if col_name in df_processado.columns:
            print(f"  -> Substituindo categorias para a coluna: '{col_name}'")

            # Filtra o mapa apenas para a variável atual para otimizar o join
            mapa_para_join = mapa_categorias.filter(f.col("variavel") == col_name).alias("mapa")

            # Realiza o left join para trazer as descrições
            df_processado = df_processado.alias("dados").join(
                mapa_para_join,
                f.col(f"dados.{col_name}").cast("string") == f.col("mapa.codigo_categoria"),
                "left"
            )

            # Atualiza a coluna original com a descrição, se encontrada, senão mantém o valor original
            df_processado = df_processado.withColumn(
                col_name,
                f.when(f.col("mapa.descricao_categoria").isNotNull(), f.col("mapa.descricao_categoria"))
                 .otherwise(f.col(f"dados.{col_name}"))
            ).select("dados.*") # Seleciona apenas as colunas do DF original para remover as do join
            substituted_count += 1

    print(f"\nSubstituição de categorias concluída para {substituted_count} colunas.")
    mapa_categorias.unpersist()
    return df_processado


def main():
    """Função para execução autônoma do script."""
    spark = (SparkSession.builder
        .appName("ProcessarDicionarioPNAD")
        .config("spark.driver.memory", "4g")
        .master("local[*]")
        .getOrCreate())
    try:
        # Define as URLs dos arquivos do dicionário
        urls_multiplos = [
            'https://ftp.ibge.gov.br/Trabalho_e_Rendimento/Pesquisa_Nacional_por_Amostra_de_Domicilios_PNAD_COVID19/Microdados/Documentacao/Dicionario_PNAD_COVID_112020_20220621.xls',
            'https://ftp.ibge.gov.br/Trabalho_e_Rendimento/Pesquisa_Nacional_por_Amostra_de_Domicilios_PNAD_COVID19/Microdados/Documentacao/Dicionario_PNAD_COVID_102020_20220621.xls',
            'https://ftp.ibge.gov.br/Trabalho_e_Rendimento/Pesquisa_Nacional_por_Amostra_de_Domicilios_PNAD_COVID19/Microdados/Documentacao/Dicionario_PNAD_COVID_092020_20220621.xls',
            'https://ftp.ibge.gov.br/Trabalho_e_Rendimento/Pesquisa_Nacional_por_Amostra_de_Domicilios_PNAD_COVID19/Microdados/Documentacao/Dicionario_PNAD_COVID_082020_20220621.xls',
            'https://ftp.ibge.gov.br/Trabalho_e_Rendimento/Pesquisa_Nacional_por_Amostra_de_Domicilios_PNAD_COVID19/Microdados/Documentacao/Dicionario_PNAD_COVID_072020_20220621.xls',
            'https://ftp.ibge.gov.br/Trabalho_e_Rendimento/Pesquisa_Nacional_por_Amostra_de_Domicilios_PNAD_COVID19/Microdados/Documentacao/Dicionario_PNAD_COVID_062020_20220621.xls',
            'https://ftp.ibge.gov.br/Trabalho_e_Rendimento/Pesquisa_Nacional_por_Amostra_de_Domicilios_PNAD_COVID19/Microdados/Documentacao/Dicionario_PNAD_COVID_052020_20220621.xls'
        ]
        # Extrai o dicionário completo
        dicionario = extrair_dicionario_variaveis(urls_multiplos)
        print(list(dicionario.items())[:10])  # Mostra as 10 primeiras variáveis

        # Processa os arquivos e cria o DataFrame unificado
        df_final_combinado = get_dictionary_data(spark, urls_multiplos)
        if df_final_combinado:
            print("\n--- Processando múltiplos arquivos combinados ---")
            print("Schema do DataFrame combinado:")
            df_final_combinado.printSchema()
            print("Amostra dos dados combinados:")
            df_final_combinado.show(5)
            total_linhas_df = df_final_combinado.count()
            print(f"O dataframe possui {total_linhas_df} linhas.")
            print("---------------------------------------------\n")
            
            # Salva em Excel para validação manual
            pandas_df = df_final_combinado.orderBy(f.rand()).limit(1000).toPandas()
            pandas_df.to_excel("pnad_covid19_unificado_validacao_top1000_v2.xlsx", index=False)
            print("Arquivo Excel gerado: pnad_covid19_unificado_validacao_top1000_v2.xlsx")
            
            # Exemplo: renomeando colunas do DataFrame de dados com base no dicionário
            cols_to_select_renomeacao = []
            colunas_renomeadas_count = 0
            for col_antiga in df_final_combinado.columns:
                novo_nome = dicionario.get(col_antiga, {}).get("descricao")
                # Só renomeia se for string válida e diferente do nome antigo
                if isinstance(novo_nome, str) and novo_nome.strip() and novo_nome.lower() != col_antiga.lower():
                    cols_to_select_renomeacao.append(f.col(col_antiga).alias(novo_nome.strip().lower()))
                    colunas_renomeadas_count += 1
                else:
                    cols_to_select_renomeacao.append(f.col(col_antiga))
            df_final_combinado = df_final_combinado.select(*cols_to_select_renomeacao)
            print(f"{colunas_renomeadas_count} colunas foram renomeadas com base no dicionário.")

            # Remove colunas "nan" se existirem
            if "nan" in df_final_combinado.columns:
                df_final_combinado = df_final_combinado.drop("nan")
    finally:
        print("Finalizando a sessão do Spark.")
        spark.stop()

if __name__ == "__main__":
    main()
