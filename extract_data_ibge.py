import os
import zipfile # Para manipulação de arquivos ZIP
import re # Para expressões regulares
import unicodedata #
from functools import reduce # Para reduzir listas
from collections import defaultdict, Counter  #
from pyspark.sql.functions import concat_ws #
from pyspark.sql import SparkSession, DataFrame # Para criar sessão Spark e manipular DataFrames
from pyspark.sql.functions import col, when # Funções do Spark SQL
from ydata_profiling import ProfileReport # Para geração de relatórios de profiling
from pyspark.sql import functions as f # Funções do Spark SQL
from dotenv import load_dotenv # Para carregar variáveis de ambiente
import logging # Para logging
# Seus módulos locais
from extract_data_ibge_dicionario import get_dictionary_data # Função para obter o dicionário de dados
from pyspark.sql.functions import count, first, col, row_number # Funções do Spark SQL
from pyspark.sql.window import Window # Para janelas de funções

# Silenciar logs Spark
logger = logging.getLogger("py4j")
logger.setLevel(logging.WARN)

# Configurações de ambiente para Spark
os.environ["SPARK_HOME"] = r"C:\Spark\spark-4.0.0-bin-hadoop3"
os.environ["HADOOP_HOME"] = r"C:\hadoop"
os.environ["PYSPARK_PYTHON"] = r"C:\Users\Velozo\Documents\Projetos\teste_einstein_covid19\.venv\Scripts\python.exe"
os.environ["PYSPARK_DRIVER_PYTHON"] = r"C:\Users\Velozo\Documents\Projetos\teste_einstein_covid19\.venv\Scripts\python.exe"

# Carrega o .env
load_dotenv()

# Lê variáveis de ambiente
host = os.getenv("POSTGRES_HOST")
port = os.getenv("POSTGRES_PORT")
db = os.getenv("POSTGRES_DB")
user = os.getenv("POSTGRES_USER")
password = os.getenv("POSTGRES_PASSWORD")

# Monta JDBC URL
jdbc_url = f"jdbc:postgresql://{host}:{port}/{db}"


# Propriedades de conexão
properties = {
    "user": user,
    "password": password,
    "driver": "org.postgresql.Driver"
}

# -------------------------------------------------------------------------
# Função: Limpeza e padronização de nomes de colunas
# -------------------------------------------------------------------------
def limpar_nome_coluna(texto: str) -> str | None:
    """
    Limpa e padroniza uma string para ser um nome de coluna válido,
    removendo acentos, caracteres especiais e substituindo espaços por underscores.
    Exemplo: "Cor ou raça" -> "cor_ou_raca"
    """
    if not texto or not isinstance(texto, str):
        return None
    nfkd_form = unicodedata.normalize('NFKD', texto)
    texto_sem_acentos = "".join([c for c in nfkd_form if not unicodedata.combining(c)])
    texto_limpo = re.sub(r'[^a-zA-Z0-9\s_]', '', texto_sem_acentos)
    return re.sub(r'[\s-]+', '_', texto_limpo).lower().strip('_')

# -------------------------------------------------------------------------
# Função: Processamento dos arquivos ZIP e leitura dos CSVs
# -------------------------------------------------------------------------
def processar_zip(spark: SparkSession, zip_path: str, extract_dir: str) -> DataFrame | None:
    """
    Descompacta um arquivo .zip, encontra o arquivo .csv dentro dele,
    lê o CSV e o retorna como um DataFrame do Spark.
    """
    try:
        print(f"Processando arquivo: {os.path.basename(zip_path)}")
        with zipfile.ZipFile(zip_path, 'r') as zip_ref:
            csv_filename = next((name for name in zip_ref.namelist() if name.lower().endswith('.csv')), None)

            if not csv_filename:
                print(f"  -> Aviso: Nenhum arquivo .csv encontrado em {os.path.basename(zip_path)}")
                return None

            # Extrai apenas o arquivo CSV
            zip_ref.extract(csv_filename, path=extract_dir)
            extracted_csv_path = os.path.join(extract_dir, csv_filename)
            print(f"  -> Arquivo '{csv_filename}' extraído para '{extract_dir}'")

            # Lê o CSV com o Spark. Ajuste o separador se necessário (',' ou ';')
            df = spark.read.csv(
                extracted_csv_path,
                header=True,
                inferSchema=True,
                sep=',',
                encoding='ISO-8859-1'
            )

            # Padroniza os nomes das colunas para maiúsculo (facilita cruzamento com dicionário)
            df = df.select([col(c).alias(c.strip().upper()) for c in df.columns])
            return df

    except zipfile.BadZipFile:
        print(f"  -> Erro: O arquivo {os.path.basename(zip_path)} não é um ZIP válido ou está corrompido.")
    except Exception as e:
        print(f"  -> Erro inesperado ao processar {os.path.basename(zip_path)}: {e}")
    
    return None

# -------------------------------------------------------------------------
# Função: Processa todos os ZIPs do diretório
# -------------------------------------------------------------------------
def get_pnad_data(spark: SparkSession, download_dir: str, extract_dir: str) -> DataFrame | None:
    """
    Orquestra a extração dos dados e a criação do DataFrame unificado.
    """
    os.makedirs(extract_dir, exist_ok=True)
    zip_files = [os.path.join(download_dir, f) for f in os.listdir(download_dir) if f.lower().endswith('.zip')]

    # Verifica se há arquivos ZIP
    if not zip_files:
        print(f"Nenhum arquivo .zip encontrado em '{download_dir}'")
        return None
    
    # Processa cada ZIP e coleta os DataFrames
    lista_dfs = []
    for zip_path in sorted(zip_files):
        df = processar_zip(spark, zip_path, extract_dir)
        if df:
            lista_dfs.append(df)
    # Unifica todos os DataFrames
    if lista_dfs:
        print("\nUnificando todos os DataFrames da PNAD...")
        df_final = reduce(lambda df1, df2: df1.unionByName(df2, allowMissingColumns=True), lista_dfs)
        return df_final
    else:
        print("Nenhum DataFrame da PNAD foi gerado para unificação.")
        return None

# -------------------------------------------------------------------------
# Função: Aplica mapeamentos de categorias do dicionário
# -------------------------------------------------------------------------
def aplicar_mapeamentos_categorias(df: DataFrame, dicionario_df: DataFrame) -> DataFrame:
    """
    Aplica os mapeamentos de categorias do dicionário apenas para variáveis categóricas.
    """
    # Filtra apenas variáveis que têm categorias no dicionário
    dic_cat = dicionario_df.filter(f.col("descricao_categoria").isNotNull())

    # Cria um dicionário de mapeamentos
    cat_map = defaultdict(dict)
    for row in dic_cat.select("codigo_da_variavel", "tipo", "descricao_categoria").toLocalIterator():
        var = row["codigo_da_variavel"]
        valor = str(row["tipo"]).strip() if row["tipo"] is not None else None
        desc = str(row["descricao_categoria"]).strip() if row["descricao_categoria"] is not None else None
        if var and valor and desc and desc.lower() != "nan":
            cat_map[var][valor] = desc

    # Aplica os mapeamentos no DataFrame
    for var, mapping in cat_map.items():
        if var in df.columns and mapping:
            # Força coluna para string para evitar erro de cast
            df = df.withColumn(var, col(var).cast("string"))

            # Cria expressão condicional para substituição
            expr = None
            for k, v in mapping.items():
                cond = (col(var) == f.lit(str(k)))
                expr = when(cond, v) if expr is None else expr.when(cond, v)
            expr = expr.otherwise(col(var))
            df = df.withColumn(var, expr)

    return df



# -------------------------------------------------------------------------
# Função Principal
# -------------------------------------------------------------------------
def main():
    # Caminho para o driver JDBC
    log4j_path = r"C:\Users\Velozo\Documents\Projetos\teste_einstein_covid19\log4j.properties"
    """Executa todo o fluxo de processamento da PNAD COVID."""
    spark = (SparkSession.builder
        .appName("Processamento PNAD COVID")
        .master("local[*]")
        .config("spark.driver.memory", "4g")
        .config("spark.jars", "C:\drivers\postgresql-42.7.7.jar")
        .config("spark.driver.extraJavaOptions", f"-Dlog4j.configuration=file:{log4j_path}")
        .getOrCreate()
    )
    try: # Adiciona logging detalhado
        print(f"Spark log level: {spark.sparkContext.getConf().get('spark.driver.extraJavaOptions')}")
        print(f"Spark version: {spark.version}")

        spark.sparkContext.setLogLevel("WARN")

        # Diretórios do projeto
        base_dir = r'C:\Users\Velozo\Documents\Projetos\teste_einstein_covid19'
        download_dir = os.path.join(base_dir, 'download_zip')
        extract_dir = os.path.join(base_dir, 'dados_extraidos')

        # 1. Obter os dados brutos
        pnad_df = get_pnad_data(spark, download_dir, extract_dir)
        if not pnad_df:
            print("Processo encerrado: Nenhum DataFrame final gerado.")
            return

        # 2. Carregar o dicionário de dados
        print("\nCarregando o dicionário de dados para renomear colunas...")
        urls_multiplos = [
            'https://ftp.ibge.gov.br/Trabalho_e_Rendimento/Pesquisa_Nacional_por_Amostra_de_Domicilios_PNAD_COVID19/Microdados/Documentacao/Dicionario_PNAD_COVID_112020_20220621.xls',
            'https://ftp.ibge.gov.br/Trabalho_e_Rendimento/Pesquisa_Nacional_por_Amostra_de_Domicilios_PNAD_COVID19/Microdados/Documentacao/Dicionario_PNAD_COVID_102020_20220621.xls',
            'https://ftp.ibge.gov.br/Trabalho_e_Rendimento/Pesquisa_Nacional_por_Amostra_de_Domicilios_PNAD_COVID19/Microdados/Documentacao/Dicionario_PNAD_COVID_092020_20220621.xls',
            'https://ftp.ibge.gov.br/Trabalho_e_Rendimento/Pesquisa_Nacional_por_Amostra_de_Domicilios_PNAD_COVID19/Microdados/Documentacao/Dicionario_PNAD_COVID_082020_20220621.xls',
            'https://ftp.ibge.gov.br/Trabalho_e_Rendimento/Pesquisa_Nacional_por_Amostra_de_Domicilios_PNAD_COVID19/Microdados/Documentacao/Dicionario_PNAD_COVID_072020_20220621.xls',
            'https://ftp.ibge.gov.br/Trabalho_e_Rendimento/Pesquisa_Nacional_por_Amostra_de_Domicilios_PNAD_COVID19/Microdados/Documentacao/Dicionario_PNAD_COVID_062020_20220621.xls',
            'https://ftp.ibge.gov.br/Trabalho_e_Rendimento/Pesquisa_Nacional_por_Amostra_de_Domicilios_PNAD_COVID19/Microdados/Documentacao/Dicionario_PNAD_COVID_052020_20220621.xls'
        ]
        dicionario_df = get_dictionary_data(spark, urls_multiplos)

        # 3. Aplicar mapeamento de categorias
        if dicionario_df:
            pnad_df = aplicar_mapeamentos_categorias(pnad_df, dicionario_df)

            # 4. Criar o dicionário de renomeação
            mapa_colunas_list = dicionario_df.select("codigo_da_variavel", "descricao").distinct().toLocalIterator()
            renaming_dict = {
                row["codigo_da_variavel"]: limpar_nome_coluna(row["descricao"])
                for row in mapa_colunas_list
                if row["codigo_da_variavel"] and limpar_nome_coluna(row["descricao"])
            }

            # 5. Renomear apenas colunas que existem no DataFrame
            colunas_df = set(pnad_df.columns)
            renomear_efetivo = {orig: novo for orig, novo in renaming_dict.items() if orig in colunas_df}

            # 6. Resolver duplicatas de nomes
            novos_nomes = [renomear_efetivo.get(c, c) for c in pnad_df.columns]
            contador = Counter(novos_nomes)
            if any(count > 1 for count in contador.values()):
                nomes_ajustados = []
                usados = Counter()
                for idx, c in enumerate(pnad_df.columns):
                    nome_base = renomear_efetivo.get(c, c)
                    if contador[nome_base] > 1:
                        nome_final = f"{nome_base}_{idx}"
                        while nome_final in nomes_ajustados:
                            usados[nome_final] += 1
                            nome_final = f"{nome_final}_{usados[nome_final]}"
                        nomes_ajustados.append(nome_final)
                    else:
                        nomes_ajustados.append(nome_base)
                novos_nomes = nomes_ajustados

            # 7. Renomear as colunas no DF
            df_final = pnad_df.toDF(*novos_nomes)
            print(f"{len(renomear_efetivo)} colunas foram renomeadas com base no dicionário.")

        else:
            print("Aviso: Não foi possível carregar o dicionário. Colunas mantidas como estão.")
            df_final = pnad_df

        # --- Bloco de código para encontrar a coluna específica ---
        print("\n--- Buscando pela coluna 'resultado do teste' ---")
        colunas_encontradas = [
            c for c in df_final.columns if "resultado" in c and "teste" in c
        ]
        #  Se nenhuma coluna for encontrada, procurar por 'teste'
        if colunas_encontradas:
            print("Colunas encontradas que correspondem a 'resultado do teste':")
            for col_name in colunas_encontradas:
                print(f" - {col_name}")
        else:
            print("Nenhuma coluna encontrada para 'resultado do teste'. Verificando por 'teste'...")
            colunas_teste = [c for c in df_final.columns if "teste" in c]
            if colunas_teste:
                print("Colunas encontradas que contêm 'teste':")
                for col_name in colunas_teste:
                    print(f" - {col_name}")
            else:
                print("Nenhuma coluna com 'teste' foi encontrada no df_final.columns.")
        print("--------------------------------------------------\n")

        # 8. Validação
        print("\n--- Análise do DataFrame Unificado e Renomeado ---")
        df_final.printSchema()
        df_final.show(5)
        print(f"O DataFrame unificado possui {df_final.count()} linhas.")
        
        # Renomeações finais e criação de IDs compostos
        df_final = (
            df_final
            .withColumnRenamed("nan_1", "uf")
            .withColumnRenamed("nan_22", "sexo")
            .withColumnRenamed("mes_da_pesquisa", "mes")
            .withColumnRenamed("idade_do_morador", "idade")
            .withColumnRenamed("cor_ou_raca", "cor")
            .withColumnRenamed("nan_3", "regiao")
            .withColumnRenamed("nan_10", "tipo_domicilio")
            .withColumnRenamed("na_semana_passada_teve_dificuldade_para_respirar", "dificuldade_respirar")
            .withColumnRenamed("na_semana_passada_teve_fadiga", "fadiga")
            .withColumnRenamed("por_causa_disso_foi_a_algum_estabelecimento_de_saude", "passou_no_medico")
            .withColumnRenamed("local_que_buscou_atendimento_foi_pronto_socorro_privado_ou_ligado_as_forcas_armadas", "pronto_socorro")
            .withColumnRenamed("na_semana_passada_teve_febre", "febre")
            .withColumnRenamed("na_semana_passada_teve_dor_no_peito", "dor_no_peito")
            .withColumnRenamed("oa_sra_fez_algum_teste_para_saber_se_estava_infectadoa_pelo_coronavirus", "teste_covid")
            .withColumnRenamed("qual_o_resultado", "resultado")
            .withColumnRenamed("na_semana_passada_por_pelo_menos_uma_hora_trabalhou_ou_fez_algum_bico", "ocupacao")
            .withColumn("id_tempo", concat_ws("_", "ano", "mes"))
            .withColumn("id_uf", concat_ws("_", "uf"))
            .withColumn(
                "id_pessoa",
                concat_ws("_", "uf", "upa", "numero_de_selecao_do_domicilio")
            )
            .withColumn(
                "id_domicilio",
                concat_ws("_", "uf", "upa", "numero_de_selecao_do_domicilio")
            )
        )

        # Cria uma view temporária para consultas SQL
        df_final.createOrReplaceTempView("pnad")


         # Primeiro, contar moradores por mês e domicílio
        moradores_mes_df = (
            df_final
            .groupBy("id_domicilio", "ano", "mes")
            .agg(count("*").alias("n_moradores_mes"))
        )

        # Janela ordenada por ano e mês para cada domicílio
        janela = Window.partitionBy("id_domicilio").orderBy("ano", "mes")

        # Pega a primeira contagem de moradores válida
        moradores_validos_df = (
            moradores_mes_df
            .withColumn("row", row_number().over(janela))
            .filter(col("row") == 1)
            .select("id_domicilio", col("n_moradores_mes").alias("n_moradores"))
        )
        
        # df_final.limit(100).write.jdbc(
        #     url=jdbc_url,
        #     table="teste_pnad_covid",
        #     mode="overwrite",
        #     properties=properties
        # )

        
        # Cria as dimensao dim_tempo 
        dim_tempo_df = spark.sql("""
            SELECT DISTINCT
                CONCAT(ano, '_', mes) AS id_tempo,
                CAST(mes AS INT) AS mes,
                CAST(ano AS INT) AS ano
            FROM pnad
        """)

        # Cria a dimensão dim_pessoa
        dim_pessoa_df = spark.sql("""
            SELECT DISTINCT
                id_pessoa,
                sexo,
                idade,
                cor,
                escolaridade,
                ocupacao
            FROM pnad
        """)

        # Remove duplicatas na dimensão dim_pessoa
        dim_pessoa_df = dim_pessoa_df.dropDuplicates(["id_pessoa"])
        dim_pessoa_df.show(5, truncate=False)
        print(f"Nº de linhas: {dim_pessoa_df.count()}")

        # Grava a dimensao pessoa no PostgreSQL
        dim_pessoa_df.write \
            .mode("append") \
            .jdbc(url=jdbc_url, table="dim_pessoa", properties=properties)
        print("Tabela 'dim_pessoa' atualizada com sucesso.")

        # Grava a dimensão dim_tempo no PostgreSQL
        dim_tempo_df.write \
            .mode("append") \
            .jdbc(url=jdbc_url, table="dim_tempo", properties=properties)
        print("Tabela 'dim_tempo' atualizada com sucesso.")

        # Cria a dimensão dim_uf
        dim_uf_df = spark.sql("""
            SELECT DISTINCT
                id_uf,
                capital,
                regiao
            FROM pnad
        """)

        # Remove duplicatas na dimensão dim_uf
        dim_uf_df = dim_uf_df.dropDuplicates(["id_uf"])
        # Grava a dimensão dim_uf no PostgreSQL
        dim_uf_df.write \
            .mode("append") \
            .jdbc(url=jdbc_url, table="dim_uf", properties=properties)
        print("Tabela 'dim_uf' atualizada com sucesso.")
        dim_uf_df.show(5, truncate=False)
        print(f"Nº de linhas: {dim_uf_df.count()}")

        # Cria a dimensão dim_domicilio e drop_duplicates
        info_domicilio_df = df_final.select(
            "id_domicilio",
            "tipo_domicilio"
        ).dropDuplicates(["id_domicilio"])

        # Cria a dimensão dim_domicilio com informações adicionais
        dim_domicilio_df = info_domicilio_df.join(moradores_validos_df, on="id_domicilio", how="left")
        dim_domicilio_df = dim_domicilio_df.dropDuplicates(["id_domicilio"])

        # drop_duplicates para garantir que não haja duplicatas
        dim_domicilio_df = dim_domicilio_df.dropDuplicates(["id_domicilio"])
        
        # Cria a fato_saude
        fato_saude_df = df_final.select(
            "id_pessoa",
            "id_domicilio",
            "id_tempo",
            "id_uf",
            "dificuldade_respirar",
            "fadiga",
            "passou_no_medico",
            "pronto_socorro",
            "febre",
            "dor_no_peito",
            "teste_covid",
            "resultado"
        ).dropDuplicates(["id_pessoa", "id_tempo"])

        # Preenche valores nulos com "nao_identificado"
        fato_saude_df = fato_saude_df.fillna("nao_identificado", subset=[
            "dificuldade_respirar",
            "fadiga",
            "passou_no_medico",
            "pronto_socorro",
            "febre",
            "dor_no_peito",
            "teste_covid",
            "resultado"
        ])

        # Grava a fato_saude no PostgreSQL
        fato_saude_df.write \
            .mode("append") \
            .jdbc(url=jdbc_url, table="fato_saude", properties=properties)

        print("Tabela 'fato_saude' atualizada com sucesso.")

        fato_saude_df.show(5, truncate=False)
        print(f"Nº de linhas: {fato_saude_df.count()}")

        # Grava a dimensão dim_domicilio no PostgreSQL
        dim_domicilio_df.write \
        .mode("append") \
        .jdbc(url=jdbc_url, table="dim_domicilio", properties=properties)
        print("Tabela 'dim_domicilio' atualizada com sucesso.")
        dim_domicilio_df.show(5, truncate=False)
        print(f"Nº de linhas: {dim_domicilio_df.count()}")

        # Exporta amostra para validação
        # Amostragem de 0,5% dos registros
        #pandas_df = df_final.sample(False, 0.01, seed=42).limit(1000).toPandas()

        #pandas_df = pandas_df.head(1000)

        # pandas_df.to_excel("pnad_covid19_unificado_validacao_top1000_v4.xlsx", index=False)
        # print("Arquivo Excel gerado: pnad_covid19_unificado_validacao_top1000_v4.xlsx")

    finally:
        print("Finalizando a sessão do Spark.")
        spark.stop()

# Execução do script
if __name__ == "__main__":
    main()
