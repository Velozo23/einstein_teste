import os
from pyspark.sql import SparkSession, DataFrame
from ydata_profiling import ProfileReport

# Import das funções dos outros scripts
from extract_data_ibge import get_pnad_data
from extract_data_ibge_dicionario import get_dictionary_data

# Configuração do ambiente Spark
os.environ["SPARK_HOME"] = r"C:\Spark\spark-4.0.0-bin-hadoop3"
os.environ["HADOOP_HOME"] = r"C:\hadoop"
os.environ["PYSPARK_PYTHON"] = r"C:\Users\Velozo\Documents\Projetos\teste_einstein_covid19\.venv\Scripts\python.exe"
os.environ["PYSPARK_DRIVER_PYTHON"] = r"C:\Users\Velozo\Documents\Projetos\teste_einstein_covid19\.venv\Scripts\python.exe"


def generate_analysis_files(spark_df: DataFrame, title: str, report_output_path: str, sample_output_path: str):
    """
    Gera um relatório de profiling e salva uma amostra de 10% em CSV.
    """
    print(f"\n--- Processando: {title} ---")

    # 1. Obter uma amostra de 10% dos dados para não sobrecarregar a memória
    print("  -> Criando amostra de 10% dos dados...")
    # O parâmetro 'seed' garante que a amostragem seja a mesma em diferentes execuções.
    sample_spark_df = spark_df.sample(fraction=0.1, seed=42)

    # 2. Converter a amostra para um DataFrame do pandas
    # .toPandas() coleta todos os dados para o driver, por isso a amostragem é importante.
    print("  -> Convertendo amostra para pandas DataFrame...")
    pandas_df = sample_spark_df.toPandas()

    # 3. Salvar a amostra em um arquivo CSV para análise manual
    print(f"  -> Salvando amostra em CSV: {sample_output_path}")
    try:
        pandas_df.to_csv(sample_output_path, index=False, sep=';', encoding='utf-8-sig')
        print(f"  -> Amostra salva com sucesso!")
        print(f"  -> Verifique o arquivo em: {os.path.abspath(sample_output_path)}")
    except Exception as e:
        print(f"  -> ERRO ao salvar o arquivo CSV: {e}")

    # 4. Gerar o relatório de profiling
    # minimal=True gera um relatório mais leve e rápido.
    print("  -> Gerando relatório com ydata-profiling...")
    profile = ProfileReport(pandas_df, title=title, minimal=True)

    # 5. Salvar o relatório em um arquivo HTML
    print(f"  -> Salvando relatório em: {report_output_path}")
    profile.to_file(report_output_path)
    print(f"--- Análise de '{title}' concluída! ---")


def main():
    """
    Orquestra a carga dos dados, amostragem e geração dos relatórios de qualidade.
    """
    spark = (SparkSession.builder
        .appName("Data Quality PNAD COVID")
        .master("local[*]")
        .config("spark.driver.memory", "4g")  # Aumentar a memória se necessário
        .getOrCreate()
    )

    # Diretório para salvar os relatórios e arquivos de análise
    output_dir = "analysis_output"
    os.makedirs(output_dir, exist_ok=True)

    try:
        # Carregar o DataFrame principal da PNAD
        pnad_df = get_pnad_data(spark)
        if pnad_df:
            generate_analysis_files(
                spark_df=pnad_df,
                title="Relatório de Qualidade - Dados PNAD COVID",
                report_output_path=os.path.join(output_dir, "pnad_covid_report.html"),
                sample_output_path=os.path.join(output_dir, "pnad_covid_sample.csv")
            )

        # Carregar o DataFrame do dicionário de dados
        dicionario_df = get_dictionary_data(spark)
        if dicionario_df:
            generate_analysis_files(
                spark_df=dicionario_df,
                title="Relatório de Qualidade - Dicionário de Dados",
                report_output_path=os.path.join(output_dir, "dicionario_report.html"),
                sample_output_path=os.path.join(output_dir, "dicionario_sample.csv")
            )

    except Exception as e:
        print(f"\nOcorreu um erro durante a execução: {e}")
    finally:
        print("\nFinalizando a sessão do Spark.")
        spark.stop()

# Executa a função principal
if __name__ == "__main__":
    main()
