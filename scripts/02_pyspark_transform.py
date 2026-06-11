# -*- coding: utf-8 -*-
"""
02_pyspark_transform.py — Processamento com PySpark
=====================================================
Pipeline:
  1. Criar SparkSession local
  2. Ler CSV consolidado gerado pelo Pandas (censo_ideb_municipios.csv)
  3. Ler IDEB histórico (ideb_historico_municipios.csv)
  4. Gerar datasets agregados:
     - Por UF: média IDEB, % infraestrutura, contagem (P1, P7)
     - Por Região: mesmas métricas (P5)
     - Por Tipo de Escola / Rede: comparação redes (P5)
     - Ranking de municípios: top/bottom por IDEB (P6)
     - Série histórica por UF (P2, P8)
  5. Exportar CSVs para data/processed/ (consumo pelo Power BI)

Hipótese: "Municípios com maior infraestrutura escolar (acesso à internet,
laboratórios, bibliotecas) apresentam melhores resultados no IDEB?"
"""

import os
import pandas as pd
from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from pyspark.sql.window import Window

# ============================================================================
# CONFIGURAÇÕES
# ============================================================================

BASE_DIR = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
PROCESSED_DIR = os.path.join(BASE_DIR, "data", "processed")

INPUT_CENSO_IDEB = os.path.join(PROCESSED_DIR, "censo_ideb_municipios.csv")
INPUT_IDEB_HIST = os.path.join(PROCESSED_DIR, "ideb_historico_municipios.csv")
INPUT_IDEB_UF = os.path.join(BASE_DIR, "data", "raw", "divulgacao_regioes_ufs_ideb_2023", "divulgacao_regioes_ufs_ideb_2023.xlsx")

# ============================================================================
# ETAPA 1: CRIAÇÃO DA SPARKSESSION
# ============================================================================

print("=" * 60)
print("ETAPA 1: Criando SparkSession")
print("=" * 60)

spark = SparkSession.builder \
    .appName("BigData_Educacao_IDEB") \
    .master("local[*]") \
    .config("spark.driver.memory", "4g") \
    .config("spark.sql.legacy.timeParserPolicy", "LEGACY") \
    .getOrCreate()

spark.sparkContext.setLogLevel("WARN")
print(f"  SparkSession criada: {spark.version}")

# ============================================================================
# ETAPA 2: LEITURA DOS DADOS
# ============================================================================

print("\n" + "=" * 60)
print("ETAPA 2: Leitura dos dados processados pelo Pandas")
print("=" * 60)

# Dataset consolidado (censo + IDEB por município)
df = spark.read.csv(INPUT_CENSO_IDEB, header=True, inferSchema=True, encoding="UTF-8")
print(f"  censo_ideb_municipios: {df.count()} linhas, {len(df.columns)} colunas")
df.printSchema()

# IDEB histórico
df_hist = spark.read.csv(INPUT_IDEB_HIST, header=True, inferSchema=True, encoding="UTF-8")
print(f"  ideb_historico_municipios: {df_hist.count()} linhas")

# ============================================================================
# ETAPA 3: TRANSFORMAÇÕES E AGREGAÇÕES
# ============================================================================

print("\n" + "=" * 60)
print("ETAPA 3: Transformações com PySpark")
print("=" * 60)

# --- 3.1: Agregação por UF (P1, P7) ---
print("\n--- 3.1: Agregação por UF ---")

df_uf = df.groupBy("SG_UF", "NO_REGIAO").agg(
    F.count("CO_MUNICIPIO").alias("total_municipios"),
    F.sum("total_escolas").alias("total_escolas"),
    F.round(F.avg("pct_internet"), 2).alias("media_pct_internet"),
    F.round(F.avg("pct_laboratorio_informatica"), 2).alias("media_pct_lab_informatica"),
    F.round(F.avg("pct_biblioteca"), 2).alias("media_pct_biblioteca"),
    F.round(F.avg("pct_quadra_esportes"), 2).alias("media_pct_quadra"),
    F.round(F.avg("indice_infra"), 2).alias("media_indice_infra"),
    F.round(F.avg("IDEB_ANOS_INICIAIS"), 2).alias("media_ideb_anos_iniciais"),
    F.round(F.avg("IDEB_ANOS_FINAIS"), 2).alias("media_ideb_anos_finais"),
).orderBy("media_indice_infra")

# Adicionar coluna de classificação de prioridade (P7)
df_uf = df_uf.withColumn(
    "prioridade_investimento",
    F.when(
        (F.col("media_indice_infra") < 40) & (F.col("media_ideb_anos_iniciais") < 5.5),
        "ALTA"
    ).when(
        (F.col("media_indice_infra") < 50) & (F.col("media_ideb_anos_iniciais") < 6.0),
        "MEDIA"
    ).otherwise("BAIXA")
)

df_uf.show(10, truncate=False)
print(f"  Linhas: {df_uf.count()}")

# --- 3.2: Agregação por Região (P5) ---
print("\n--- 3.2: Agregação por Região ---")

df_regiao = df.groupBy("NO_REGIAO").agg(
    F.count("CO_MUNICIPIO").alias("total_municipios"),
    F.sum("total_escolas").alias("total_escolas"),
    F.round(F.avg("pct_internet"), 2).alias("media_pct_internet"),
    F.round(F.avg("pct_laboratorio_informatica"), 2).alias("media_pct_lab_informatica"),
    F.round(F.avg("pct_biblioteca"), 2).alias("media_pct_biblioteca"),
    F.round(F.avg("pct_quadra_esportes"), 2).alias("media_pct_quadra"),
    F.round(F.avg("indice_infra"), 2).alias("media_indice_infra"),
    F.round(F.avg("IDEB_ANOS_INICIAIS"), 2).alias("media_ideb_anos_iniciais"),
    F.round(F.avg("IDEB_ANOS_FINAIS"), 2).alias("media_ideb_anos_finais"),
).orderBy("media_indice_infra")

df_regiao.show(truncate=False)

# --- 3.3: Agregação por Rede/Dependência (P5 — público vs privado) ---
print("\n--- 3.3: IDEB por Rede (público vs privado, incluindo rede privada) ---")

# 3.3a: Dados municipais (apenas redes públicas — fonte: IDEB histórico por município)
df_rede_mun = df_hist.filter(F.col("REDE").isNotNull()) \
    .groupBy("REDE", "ETAPA").agg(
        F.count("CO_MUNICIPIO").alias("total_registros"),
        F.round(F.avg("VL_OBSERVADO_2023"), 2).alias("media_ideb_2023"),
        F.round(F.avg("VL_OBSERVADO_2019"), 2).alias("media_ideb_2019"),
        F.round(F.avg("VL_OBSERVADO_2017"), 2).alias("media_ideb_2017"),
    ).orderBy("ETAPA", "REDE")

# 3.3b: Incluir rede privada (disponível apenas em nível UF/Região)
print("  Lendo IDEB por UF/Região (inclui rede privada)...")

def ler_ideb_uf(sheet_name, etapa_nome):
    """Lê aba do IDEB UF/Regiões e retorna DataFrame com UF, Rede e IDEB."""
    df_pd = pd.read_excel(INPUT_IDEB_UF, sheet_name=sheet_name, header=9, engine="openpyxl")
    # Renomear colunas de identificação
    df_pd = df_pd.rename(columns={"Unnamed: 0": "UF_REGIAO", "Unnamed: 1": "REDE"})
    # Selecionar apenas colunas de interesse
    cols_ideb = [c for c in df_pd.columns if "VL_OBSERVADO" in str(c)]
    df_pd = df_pd[["UF_REGIAO", "REDE"] + cols_ideb].copy()
    # Propagar UF/Região para linhas abaixo (preencher NaN)
    df_pd["UF_REGIAO"] = df_pd["UF_REGIAO"].ffill()
    # Limpar coluna REDE (remover notas de rodapé como "(1)", "(2)", etc.)
    df_pd["REDE"] = df_pd["REDE"].astype(str).str.replace(r"\s*\(.*?\)", "", regex=True).str.strip()
    # Filtrar apenas linhas com rede válida
    redes_validas = ["Total", "Pública", "Privada", "Estadual", "Municipal", "Federal"]
    df_pd = df_pd[df_pd["REDE"].isin(redes_validas)]
    # Converter IDEB para numérico
    for col in cols_ideb:
        df_pd[col] = pd.to_numeric(df_pd[col], errors="coerce")
    df_pd["ETAPA"] = etapa_nome
    return df_pd

df_uf_ai = ler_ideb_uf("UF e Regiões (AI)", "Anos Iniciais")
df_uf_af = ler_ideb_uf("UF e Regiões (AF)", "Anos Finais")
df_ideb_uf_rede = pd.concat([df_uf_ai, df_uf_af], ignore_index=True)

# Filtrar apenas UFs (2 caracteres) para evitar regiões no comparativo por UF
ufs_brasil = ["AC","AL","AM","AP","BA","CE","DF","ES","GO","MA","MG","MS","MT",
              "PA","PB","PE","PI","PR","RJ","RN","RO","RR","RS","SC","SE","SP","TO"]
# UF_REGIAO contém nomes por extenso; mapear para SG_UF
mapa_uf = {
    "Rondônia": "RO", "Acre": "AC", "Amazonas": "AM", "Roraima": "RR",
    "Pará": "PA", "Amapá": "AP", "Tocantins": "TO", "Maranhão": "MA",
    "Piauí": "PI", "Ceará": "CE", "Rio Grande do Norte": "RN",
    "Paraíba": "PB", "Pernambuco": "PE", "Alagoas": "AL", "Sergipe": "SE",
    "Bahia": "BA", "Minas Gerais": "MG", "Espírito Santo": "ES",
    "Rio de Janeiro": "RJ", "São Paulo": "SP", "Paraná": "PR",
    "Santa Catarina": "SC", "Rio Grande do Sul": "RS",
    "Mato Grosso do Sul": "MS", "Mato Grosso": "MT", "Goiás": "GO",
    "Distrito Federal": "DF",
    "Norte": "Norte", "Nordeste": "Nordeste", "Centro-Oeste": "Centro-Oeste",
    "Sudeste": "Sudeste", "Sul": "Sul", "Brasil": "Brasil",
}
df_ideb_uf_rede["SG_UF"] = df_ideb_uf_rede["UF_REGIAO"].map(mapa_uf)
df_ideb_uf_rede = df_ideb_uf_rede.dropna(subset=["SG_UF"])

# Converter para Spark DataFrame
df_rede_uf_spark = spark.createDataFrame(
    df_ideb_uf_rede[["SG_UF", "REDE", "ETAPA", "VL_OBSERVADO_2017", "VL_OBSERVADO_2019", "VL_OBSERVADO_2023"]]
)
df_rede_uf_spark = df_rede_uf_spark.withColumnRenamed("VL_OBSERVADO_2017", "ideb_2017") \
    .withColumnRenamed("VL_OBSERVADO_2019", "ideb_2019") \
    .withColumnRenamed("VL_OBSERVADO_2023", "ideb_2023")

# Agregar: média por rede e etapa (incluindo Privada)
df_rede = df_rede_uf_spark.groupBy("REDE", "ETAPA").agg(
    F.count("SG_UF").alias("total_registros"),
    F.round(F.avg("ideb_2023"), 2).alias("media_ideb_2023"),
    F.round(F.avg("ideb_2019"), 2).alias("media_ideb_2019"),
    F.round(F.avg("ideb_2017"), 2).alias("media_ideb_2017"),
).orderBy("ETAPA", "REDE")

df_rede.show(truncate=False)

# Também gerar comparativo por UF (público vs privado)
df_rede_por_uf = df_rede_uf_spark.filter(
    F.col("REDE").isin("Pública", "Privada")
).select("SG_UF", "REDE", "ETAPA", "ideb_2017", "ideb_2019", "ideb_2023") \
    .orderBy("SG_UF", "ETAPA", "REDE")

print(f"  Comparativo público vs privado por UF: {df_rede_por_uf.count()} linhas")
df_rede_por_uf.show(10, truncate=False)

# --- 3.4: Ranking de municípios — top e bottom 50 (P6) ---
print("\n--- 3.4: Ranking de municípios (top/bottom 50 IDEB Anos Iniciais) ---")

df_ranked = df.filter(F.col("IDEB_ANOS_INICIAIS").isNotNull()) \
    .select("CO_MUNICIPIO", "NO_MUNICIPIO", "SG_UF", "NO_REGIAO",
            "indice_infra", "IDEB_ANOS_INICIAIS", "total_escolas",
            "pct_internet", "pct_laboratorio_informatica", "pct_biblioteca", "pct_quadra_esportes")

# Top 50 (maior IDEB)
window_desc = Window.orderBy(F.col("IDEB_ANOS_INICIAIS").desc())
df_top50 = df_ranked.withColumn("rank", F.row_number().over(window_desc)) \
    .filter(F.col("rank") <= 50) \
    .withColumn("categoria", F.lit("TOP_50"))

# Bottom 50 (menor IDEB)
window_asc = Window.orderBy(F.col("IDEB_ANOS_INICIAIS").asc())
df_bottom50 = df_ranked.withColumn("rank", F.row_number().over(window_asc)) \
    .filter(F.col("rank") <= 50) \
    .withColumn("categoria", F.lit("BOTTOM_50"))

df_ranking = df_top50.union(df_bottom50)
print(f"  Ranking total: {df_ranking.count()} linhas (top 50 + bottom 50)")
df_ranking.select("categoria", "rank", "NO_MUNICIPIO", "SG_UF", "indice_infra", "IDEB_ANOS_INICIAIS").show(10)

# --- 3.5: Série histórica do IDEB por UF (P2, P8) ---
print("\n--- 3.5: Série histórica IDEB por UF (P2, P8) ---")

# Unpivot: transformar colunas VL_OBSERVADO_YYYY em linhas
anos = ["2005", "2007", "2009", "2011", "2013", "2015", "2017", "2019", "2021", "2023"]
cols_obs = [f"VL_OBSERVADO_{ano}" for ano in anos]

# Stack usando selectExpr
expr_stack = ", ".join([f"'{ano}', `VL_OBSERVADO_{ano}`" for ano in anos])
df_hist_long = df_hist.select("CO_MUNICIPIO", "SG_UF", "REDE", "ETAPA", *cols_obs) \
    .selectExpr(
        "CO_MUNICIPIO", "SG_UF", "REDE", "ETAPA",
        f"stack({len(anos)}, {expr_stack}) as (ANO, IDEB)"
    ).filter(F.col("IDEB").isNotNull())

# Agregar por UF e ano
df_serie_uf = df_hist_long.groupBy("SG_UF", "ETAPA", "ANO").agg(
    F.round(F.avg("IDEB"), 2).alias("media_ideb"),
    F.count("CO_MUNICIPIO").alias("n_municipios"),
).orderBy("SG_UF", "ETAPA", "ANO")

print(f"  Série histórica: {df_serie_uf.count()} linhas")
df_serie_uf.filter(F.col("SG_UF") == "SP").show(10)

# --- 3.6: Tendência e variação (P8) ---
print("\n--- 3.6: Variação IDEB 2005→2023 por UF (P8) ---")

df_tendencia = df_hist_long.filter(F.col("ANO").isin("2005", "2023")) \
    .groupBy("SG_UF", "ETAPA", "ANO").agg(
        F.round(F.avg("IDEB"), 2).alias("media_ideb")
    ).groupBy("SG_UF", "ETAPA").pivot("ANO").agg(F.first("media_ideb"))

df_tendencia = df_tendencia.withColumn(
    "variacao_2005_2023",
    F.round(F.col("2023") - F.col("2005"), 2)
).withColumn(
    "pct_crescimento",
    F.round(((F.col("2023") - F.col("2005")) / F.col("2005")) * 100, 1)
).orderBy("variacao_2005_2023")

df_tendencia.show(20, truncate=False)

# ============================================================================
# ETAPA 4: EXPORTAÇÃO DOS DATASETS AGREGADOS
# ============================================================================

print("\n" + "=" * 60)
print("ETAPA 4: Exportação para data/processed/")
print("=" * 60)


def salvar_csv(df_spark, nome_arquivo):
    """Salva DataFrame Spark como CSV único."""
    output_path = os.path.join(PROCESSED_DIR, nome_arquivo)
    # Converter para Pandas para salvar como arquivo único
    df_spark.toPandas().to_csv(output_path, index=False, encoding="utf-8-sig")
    print(f"  Salvo: {nome_arquivo} ({df_spark.count()} linhas)")


salvar_csv(df_uf, "spark_agregado_uf.csv")
salvar_csv(df_regiao, "spark_agregado_regiao.csv")
salvar_csv(df_rede, "spark_agregado_rede.csv")
salvar_csv(df_rede_por_uf, "spark_publico_vs_privado_uf.csv")
salvar_csv(df_ranking, "spark_ranking_municipios.csv")
salvar_csv(df_serie_uf, "spark_serie_historica_uf.csv")
salvar_csv(df_tendencia, "spark_tendencia_2005_2023.csv")

# ============================================================================
# ETAPA 5: DEMONSTRAÇÃO DE SQL COM SPARK
# ============================================================================

print("\n" + "=" * 60)
print("ETAPA 5: Consultas SQL com Spark (demonstração)")
print("=" * 60)

# Registrar como tabela temporária
df.createOrReplaceTempView("municipios")
df_hist_long.createOrReplaceTempView("ideb_historico")

# Consulta 1: UFs que precisam de investimento prioritário (P7)
print("\n--- SQL: UFs com prioridade de investimento (P7) ---")
sql_prioridade = spark.sql("""
    SELECT SG_UF, NO_REGIAO,
           ROUND(AVG(indice_infra), 2) AS media_infra,
           ROUND(AVG(IDEB_ANOS_INICIAIS), 2) AS media_ideb,
           COUNT(*) AS n_municipios
    FROM municipios
    WHERE IDEB_ANOS_INICIAIS IS NOT NULL
    GROUP BY SG_UF, NO_REGIAO
    HAVING AVG(indice_infra) < 40 AND AVG(IDEB_ANOS_INICIAIS) < 5.5
    ORDER BY media_infra ASC
""")
sql_prioridade.show(truncate=False)

# Consulta 2: Evolução das regiões (P2)
print("\n--- SQL: Evolução IDEB por Região (P2) ---")
spark.sql("""
    SELECT ETAPA, ANO,
           ROUND(AVG(CASE WHEN SG_UF IN ('AC','AM','AP','PA','RO','RR','TO') THEN IDEB END), 2) AS Norte,
           ROUND(AVG(CASE WHEN SG_UF IN ('AL','BA','CE','MA','PB','PE','PI','RN','SE') THEN IDEB END), 2) AS Nordeste,
           ROUND(AVG(CASE WHEN SG_UF IN ('DF','GO','MS','MT') THEN IDEB END), 2) AS `Centro-Oeste`,
           ROUND(AVG(CASE WHEN SG_UF IN ('ES','MG','RJ','SP') THEN IDEB END), 2) AS Sudeste,
           ROUND(AVG(CASE WHEN SG_UF IN ('PR','RS','SC') THEN IDEB END), 2) AS Sul
    FROM ideb_historico
    WHERE ETAPA = 'Anos Iniciais'
    GROUP BY ETAPA, ANO
    ORDER BY ANO
""").show(20, truncate=False)

# ============================================================================
# FINALIZAÇÃO
# ============================================================================

spark.stop()

print("\n" + "=" * 60)
print("PIPELINE PYSPARK CONCLUÍDO COM SUCESSO!")
print("=" * 60)
print("\nArquivos gerados para o Power BI:")
print("  - spark_agregado_uf.csv")
print("  - spark_agregado_regiao.csv")
print("  - spark_agregado_rede.csv")
print("  - spark_publico_vs_privado_uf.csv")
print("  - spark_ranking_municipios.csv")
print("  - spark_serie_historica_uf.csv")
print("  - spark_tendencia_2005_2023.csv")
