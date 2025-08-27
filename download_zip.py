import os
import requests
from tqdm import tqdm

def download_file(url: str, local_path: str) -> bool:
    """
    Faz o download de um arquivo de uma URL para um caminho local, com uma barra de progresso.
    """
    try:
        # Faz o download e exibe uma barra de progresso
        with requests.get(url, stream=True, timeout=60) as r:
            r.raise_for_status()
            total_size_in_bytes = int(r.headers.get("content-length", 0))
            block_size = 1024  # 1 Kilobyte

            # Verifica se o tamanho do arquivo é válido
            progress_bar = tqdm(
                total=total_size_in_bytes,
                unit="iB",
                unit_scale=True,
                desc=os.path.basename(local_path),
            )
            # Abre o arquivo local para escrita
            with open(local_path, "wb") as f:
                for chunk in r.iter_content(block_size):
                    progress_bar.update(len(chunk))
                    f.write(chunk)
            progress_bar.close()

            # Verifica se o download foi concluído corretamente
            if total_size_in_bytes != 0 and progress_bar.n != total_size_in_bytes:
                print(f"ERRO: Download de '{os.path.basename(local_path)}' incompleto.")
                return False

            print(f" Download de '{os.path.basename(local_path)}' concluído.")
            return True

    except requests.exceptions.RequestException as e:
        print(f"Erro de rede ao tentar baixar {url}. Erro: {e}")
        return False
    except Exception as e:
        print(f"Ocorreu um erro inesperado ao baixar {url}. Erro: {e}")
        return False


def main():
    """
    Função principal para baixar os arquivos de microdados da PNAD COVID.
    """
    # Lista de tuplas (url_completa, nome_do_arquivo.zip)
    lista_arquivos_zip = [
        ('https://ftp.ibge.gov.br/Trabalho_e_Rendimento/Pesquisa_Nacional_por_Amostra_de_Domicilios_PNAD_COVID19/Microdados/Dados/PNAD_COVID_112020.zip', 'PNAD_COVID_112020.zip'),
        ('https://ftp.ibge.gov.br/Trabalho_e_Rendimento/Pesquisa_Nacional_por_Amostra_de_Domicilios_PNAD_COVID19/Microdados/Dados/PNAD_COVID_102020.zip', 'PNAD_COVID_102020.zip'),
        ('https://ftp.ibge.gov.br/Trabalho_e_Rendimento/Pesquisa_Nacional_por_Amostra_de_Domicilios_PNAD_COVID19/Microdados/Dados/PNAD_COVID_092020.zip', 'PNAD_COVID_092020.zip'),
        ('https://ftp.ibge.gov.br/Trabalho_e_Rendimento/Pesquisa_Nacional_por_Amostra_de_Domicilios_PNAD_COVID19/Microdados/Dados/PNAD_COVID_082020.zip', 'PNAD_COVID_082020.zip'),
        ('https://ftp.ibge.gov.br/Trabalho_e_Rendimento/Pesquisa_Nacional_por_Amostra_de_Domicilios_PNAD_COVID19/Microdados/Dados/PNAD_COVID_072020.zip', 'PNAD_COVID_072020.zip'),
        ('https://ftp.ibge.gov.br/Trabalho_e_Rendimento/Pesquisa_Nacional_por_Amostra_de_Domicilios_PNAD_COVID19/Microdados/Dados/PNAD_COVID_062020.zip', 'PNAD_COVID_062020.zip'),
        ('https://ftp.ibge.gov.br/Trabalho_e_Rendimento/Pesquisa_Nacional_por_Amostra_de_Domicilios_PNAD_COVID19/Microdados/Dados/PNAD_COVID_052020.zip', 'PNAD_COVID_052020.zip')
    ]

    # Pasta onde os arquivos serão salvos
    output_folder = "download_zip"
    os.makedirs(output_folder, exist_ok=True)

    print(f"Iniciando downloads para a pasta: '{output_folder}'")

    # Itera sobre a lista de arquivos e faz o download
    for file_url, file_name in lista_arquivos_zip:
        local_file_path = os.path.join(output_folder, file_name)

        # Verifica se o arquivo já existe
        if os.path.exists(local_file_path):
            print(f"Arquivo '{file_name}' já existe. Pulando.")
            continue

        print(f"\nBaixando: {file_url}")

        # Faz o download do arquivo
        download_file(file_url, local_file_path)

    print("\nProcesso de download finalizado.")

# Executa a função principal
if __name__ == "__main__":
    main()