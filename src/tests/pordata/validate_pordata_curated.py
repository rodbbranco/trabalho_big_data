
from collections import defaultdict
from io import BytesIO
from urllib.request import urlopen

import pyarrow.parquet as pq


URL = "http://localhost:8333/curated/pordata/populacao_por_municipio_2021-2025.parquet"
COLUNAS_ESPERADAS = ["concelho_cod", "concelho_nome", "ano", "populacao"]
COBERTURA_ESPERADA = {ano: 278 for ano in range(2021, 2026)}


def main():
    with urlopen(URL, timeout=10) as resposta:
        tabela = pq.read_table(BytesIO(resposta.read()))

    print("Validação do Parquet PORDATA")
    print(f"Ficheiro: {URL}")
    print(f"Linhas: {tabela.num_rows}")
    print(f"Colunas: {tabela.column_names}")

    if tabela.column_names != COLUNAS_ESPERADAS:
        raise SystemExit("FALHOU: colunas diferentes das esperadas.")

    dados = tabela.to_pydict()
    pares = list(zip(dados["concelho_cod"], dados["ano"]))
    duplicados = len(pares) - len(set(pares))
    nulos = {nome: tabela[nome].null_count for nome in tabela.column_names}
    populacoes_invalidas = sum(
        valor is not None and valor <= 0 for valor in dados["populacao"]
    )

    concelhos_por_ano = defaultdict(set)
    for codigo, ano in pares:
        if codigo is not None and ano is not None:
            concelhos_por_ano[ano].add(codigo)

    cobertura = {
        ano: len(concelhos_por_ano[ano]) for ano in sorted(concelhos_por_ano)
    }

    print(f"Concelhos distintos por ano: {cobertura}")
    print(f"Duplicados (concelho_cod, ano): {duplicados}")
    print(f"Nulos por coluna: {nulos}")
    print(f"Populações iguais ou inferiores a zero: {populacoes_invalidas}")

    if (
        tabela.num_rows != 1390
        or cobertura != COBERTURA_ESPERADA
        or duplicados
        or any(nulos.values())
        or populacoes_invalidas
    ):
        raise SystemExit("FALHOU: verifica os resultados acima.")

    print("OK: todas as verificações passaram.")


if __name__ == "__main__":
    main()