from pyspark.sql import SparkSession
from dotenv import load_dotenv
import os



# os componentes corretos do Spark (Java/Scala).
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

# JDBC URL e propriedades
jdbc_url = f"jdbc:postgresql://{host}:{port}/{db}"
properties = {
    "user": user,
    "password": password,
    "driver": "org.postgresql.Driver"
}

# Caminho para o driver JDBC
driver_path = r"C:\drivers\postgresql-42.7.7.jar"  # Atualize conforme necessário

# Cria sessão Spark
spark = SparkSession.builder \
    .appName("Teste Conexao PostgreSQL") \
    .config("spark.jars", driver_path) \
    .master("local[*]") \
    .getOrCreate()

try:
    # Cria um DataFrame de teste
    df_teste = spark.createDataFrame([
        (1, "João"),
        (2, "Maria")
    ], ["id", "nome"])

    # Salva no PostgreSQL
    df_teste.write \
        .mode("overwrite") \
        .jdbc(url=jdbc_url, table="tabela_teste", properties=properties)

    print("✅ Conexão bem-sucedida e dados inseridos!")

except Exception as e:
    print(f"❌ Erro ao conectar ou inserir no PostgreSQL: {e}")

finally:
    spark.stop()
