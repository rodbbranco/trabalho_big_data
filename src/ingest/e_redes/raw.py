"""Recolha batch da E-REDES para 2021–2025. Executar com --help para opções."""

import argparse
import csv
import shutil
from pathlib import Path
from tempfile import TemporaryDirectory
from urllib.parse import urlencode
from urllib.request import urlopen


DATASET = "3-consumos-faturados-por-municipio-ultimos-10-anos"
FILTRO = "data >= '2021-01' and data <= '2025-12'"
URL = (
    f"https://e-redes.opendatasoft.com/api/explore/v2.1/catalog/datasets/{DATASET}/exports/csv?"
    + urlencode({"where": FILTRO})
)
CHAVE = "e-redes/consumos-2021-2025.csv"


def verificar(caminho):
    meses = set()
    linhas = 0
    with caminho.open(encoding="utf-8-sig", newline="") as ficheiro:
        leitor = csv.DictReader(ficheiro, delimiter=";")
        obrigatorias = {"data", "concelho", "coddistritoconcelho", "energia_ativa_kwh"}
        if not obrigatorias.issubset(leitor.fieldnames or []):
            raise ValueError("O cabeçalho não corresponde ao CSV da E-REDES.")
        for linha in leitor:
            meses.add(linha["data"])
            linhas += 1
    esperados = {f"{ano}-{mes:02}" for ano in range(2021, 2026) for mes in range(1, 13)}
    if meses != esperados:
        raise ValueError("O CSV deve abranger exatamente os 60 meses de 2021–2025.")
    print(f"CSV validado: {linhas} registos, {len(meses)} meses, {caminho.stat().st_size} bytes.")


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--ficheiro", type=Path, help="Usar uma exportação CSV já descarregada.")
    parser.add_argument("--so-validar", action="store_true", help="Verificar o CSV sem enviar para o bucket.")
    args = parser.parse_args()
    with TemporaryDirectory() as pasta:
        caminho = args.ficheiro
        if caminho is None:
            caminho = Path(pasta) / "consumos.csv"
            print(f"A descarregar {URL}", flush=True)
            with urlopen(URL, timeout=180) as resposta, caminho.open("wb") as destino:
                shutil.copyfileobj(resposta, destino)
        verificar(caminho)
        if args.so_validar:
            return

        import boto3

        s3 = boto3.client("s3", endpoint_url="http://localhost:8333",
                          region_name="us-east-1", aws_access_key_id="any",
                          aws_secret_access_key="any")
        s3.upload_file(str(caminho), "raw", CHAVE, ExtraArgs={"ContentType": "text/csv"})
        objeto = s3.head_object(Bucket="raw", Key=CHAVE)
        if objeto["ContentLength"] != caminho.stat().st_size:
            raise RuntimeError("O tamanho do objeto guardado difere do CSV.")
        print(f"Ingestão concluída: s3://raw/{CHAVE} ({objeto['ContentLength']} bytes).")


if __name__ == "__main__":
    main()
