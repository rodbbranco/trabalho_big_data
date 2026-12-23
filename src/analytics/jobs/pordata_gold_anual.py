"""Agrega a Gold mensal e cria ou valida a tabela anual Iceberg sem a substituir."""

import logging
import time
from contextlib import redirect_stdout
from datetime import datetime, timezone
from io import StringIO
from pathlib import Path

from pyspark.sql import SparkSession, Window, functions as F

ORIGEM = "energia.analytics.consumo_clima_populacao_mensal"
DESTINO = "energia.analytics.consumo_populacao_anual"
LOG = logging.getLogger("pordata_gold_anual")


def configurar_log():
    pasta = Path("/opt/work/logs")
    if not pasta.is_dir():
        raise RuntimeError("Montagem de logs em falta. Recriar o serviço spark-iceberg pelo Compose.")
    run_id = datetime.now(timezone.utc).strftime("%Y%m%dT%H%M%S%fZ")
    ficheiro = pasta / f"pordata_gold_anual_{run_id}.log"
    formato = logging.Formatter(f"%(asctime)sZ run_id={run_id} %(levelname)s %(message)s",
                                datefmt="%Y-%m-%dT%H:%M:%S")
    formato.converter = time.gmtime
    LOG.setLevel(logging.INFO)
    LOG.propagate = False
    for destino in (logging.StreamHandler(), logging.FileHandler(ficheiro, mode="x", encoding="utf-8")):
        destino.setFormatter(formato)
        LOG.addHandler(destino)
    LOG.info("INÍCIO origem=%s ficheiro=%s", ORIGEM, ficheiro.name)
    return run_id


def agregar_anual(mensal):
    grupos = mensal.groupBy("concelho_cod", "ano").agg(
        F.count("*").alias("linhas"),
        F.countDistinct("mes").alias("meses"),
        F.min("mes").alias("primeiro_mes"),
        F.max("mes").alias("ultimo_mes"),
        F.count("consumo_kwh").alias("consumos"),
        F.sum("consumo_kwh").alias("consumo_anual_kwh"),
        F.count("populacao").alias("populacoes"),
        F.min("populacao").alias("pop_min"),
        F.max("populacao").alias("populacao"),
    )

    # A população anual deve ser a mesma nos 12 meses do concelho.
    invalidos = grupos.filter(
        "linhas <> 12 OR meses <> 12 OR primeiro_mes <> 1 OR ultimo_mes <> 12 "
        "OR consumos <> 12 OR populacoes <> 12 OR pop_min <> populacao OR pop_min <= 0"
    )
    contagem = grupos.agg(F.sum("linhas"), F.count("*")).first()
    erros = invalidos.count()
    LOG.info("Entrada mensal=%s grupos concelho-ano=%d válidos=%d inválidos=%d",
             contagem[0] or 0, contagem[1], contagem[1] - erros, erros)
    if erros:
        for linha in invalidos.take(10):
            LOG.error("Grupo inválido %s", linha)
        raise ValueError("Há concelhos com meses incompletos ou população inconsistente.")

    return grupos.select(
        "concelho_cod", "ano", "consumo_anual_kwh", "populacao",
        (F.col("consumo_anual_kwh") / F.col("populacao")).alias("kwh_por_habitante"),
    )


def calcular_variacoes(anual):
    """Comparar cada concelho apenas com o ano civil imediatamente anterior."""
    janela = Window.partitionBy("concelho_cod").orderBy("ano")
    ano_anterior = F.lag("ano").over(janela)

    def variacao_pct(coluna):
        atual = F.col(coluna).cast("double")
        anterior = F.lag(atual).over(janela)
        # Sem ano consecutivo ou com base zero, a taxa fica NULL.
        return F.when(
            (ano_anterior == F.col("ano") - 1) & (anterior > 0),
            F.round(100 * (atual - anterior) / anterior, 2),
        )

    # Calcular a evolução per capita antes de arredondar o valor apresentado.
    return anual.select(
        "concelho_cod", "ano", "consumo_anual_kwh", "populacao",
        F.round("kwh_por_habitante", 2).alias("kwh_por_habitante"),
        variacao_pct("populacao").alias("variacao_populacao_pct"),
        variacao_pct("consumo_anual_kwh").alias("variacao_consumo_pct"),
        variacao_pct("kwh_por_habitante").alias("variacao_per_capita_pct"),
    )


def gravar_ou_validar(spark, resultado, run_id):
    """Preservar a versão existente e comparar todas as colunas de negócio."""
    if not spark.catalog.tableExists(DESTINO):
        dados = (resultado.withColumn("run_id", F.lit(run_id))
                 .withColumn("data_processamento_utc", F.current_timestamp()))
        (dados.writeTo(DESTINO)
         .using("iceberg")
         .tableProperty("format-version", "2")
         .tableProperty("write.format.default", "parquet")
         .tableProperty("write.parquet.compression-codec", "zstd")
         .partitionedBy("ano")
         .create())
        LOG.info("Tabela criada: %s", DESTINO)
    else:
        LOG.info("Tabela existente: %s. Apenas validação.", DESTINO)

    # exceptAll compara por posição e preserva a multiplicidade das linhas.
    guardado = spark.table(DESTINO).select(*resultado.columns)
    faltam = resultado.exceptAll(guardado).count()
    sobram = guardado.exceptAll(resultado).count()
    LOG.info("Reconciliação Iceberg: em falta=%d adicionais=%d", faltam, sobram)
    if faltam or sobram:
        raise ValueError("A tabela anual difere do cálculo atual. Rever as diferenças antes de atualizar.")


def executar(run_id):
    spark = SparkSession.builder.appName("PORDATA - consumo anual").getOrCreate()
    try:
        anual = agregar_anual(spark.table(ORIGEM))
        resultado = calcular_variacoes(anual)
        # Capturar o plano antes da cache para mostrar a leitura e as transformações.
        plano = StringIO()
        with redirect_stdout(plano):
            resultado.explain(mode="formatted")
        LOG.info("INÍCIO PLANO SPARK\n%s\nFIM PLANO SPARK", plano.getvalue().strip())
        resultado.cache()
        resumo = resultado.groupBy("ano").agg(
            F.count("*").alias("concelhos"),
            F.count("variacao_populacao_pct").alias("taxas_populacao"),
            F.count("variacao_consumo_pct").alias("taxas_consumo"),
            F.count("variacao_per_capita_pct").alias("taxas_per_capita"),
        ).orderBy("ano").collect()
        for linha in resumo:
            LOG.info("Cobertura %s", linha)
        LOG.info("Saída anual=%d", sum(l.concelhos for l in resumo))
        if {l.ano: l.concelhos for l in resumo} != dict.fromkeys(range(2021, 2026), 278):
            raise ValueError("Esperados 278 concelhos em cada ano de 2021 a 2025.")
        for linha in resultado.filter("concelho_cod = '1106'").orderBy("ano").collect():
            LOG.info("Lisboa %s", linha)
        gravar_ou_validar(spark, resultado, run_id)
    finally:
        spark.stop()


def main():
    inicio = time.monotonic()
    run_id = configurar_log()
    try:
        executar(run_id)
    except Exception:
        LOG.exception("ERRO duração_s=%.2f", time.monotonic() - inicio)
        raise
    LOG.info("SUCESSO duração_s=%.2f", time.monotonic() - inicio)


if __name__ == "__main__":
    main()
