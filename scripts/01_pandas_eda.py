# -*- coding: utf-8 -*-
"""
01_pandas_eda.py — Análise Exploratória com Pandas
===================================================
Pipeline:
  1. Leitura e limpeza do Censo Escolar 2023 (infraestrutura por escola)
  2. Leitura e limpeza do IDEB 2023 (notas por município, anos iniciais + finais)
  3. Agregação do censo por município (% de escolas com cada recurso)
  4. Merge entre infraestrutura e IDEB
  5. Análise exploratória: correlação, agregações, outliers
  6. Exportação dos dados tratados para data/processed/

Hipótese: "Municípios com maior infraestrutura escolar (acesso à internet,
laboratórios, bibliotecas) apresentam melhores resultados no IDEB?"
"""

import os
import pandas as pd
import numpy as np
import matplotlib.pyplot as plt
import seaborn as sns
from scipy import stats

# ============================================================================
# CONFIGURAÇÕES
# ============================================================================

BASE_DIR = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
RAW_DIR = os.path.join(BASE_DIR, "data", "raw")
PROCESSED_DIR = os.path.join(BASE_DIR, "data", "processed")
os.makedirs(PROCESSED_DIR, exist_ok=True)

# Arquivos de entrada
CENSO_PATH = os.path.join(RAW_DIR, "microdados_censo_escolar_2023", "dados", "microdados_ed_basica_2023.csv")
IDEB_AI_PATH = os.path.join(RAW_DIR, "divulgacao_anos_iniciais_municipios_2023", "divulgacao_anos_iniciais_municipios_2023.xlsx")
IDEB_AF_PATH = os.path.join(RAW_DIR, "divulgacao_anos_finais_municipios_2023", "divulgacao_anos_finais_municipios_2023.xlsx")
IDEB_UF_PATH = os.path.join(RAW_DIR, "divulgacao_regioes_ufs_ideb_2023", "divulgacao_regioes_ufs_ideb_2023.xlsx")

# Colunas do Censo Escolar utilizadas para análise
COLS_GEO = ["CO_MUNICIPIO", "NO_MUNICIPIO", "SG_UF", "CO_UF", "NO_REGIAO", "CO_REGIAO", "TP_DEPENDENCIA"]
COLS_INFRA = [
    "IN_INTERNET",
    "IN_BANDA_LARGA",
    "IN_LABORATORIO_INFORMATICA",
    "IN_LABORATORIO_CIENCIAS",
    "IN_BIBLIOTECA",
    "IN_BIBLIOTECA_SALA_LEITURA",
    "IN_QUADRA_ESPORTES",
    "IN_QUADRA_ESPORTES_COBERTA",
    "IN_ENERGIA_REDE_PUBLICA",
    "IN_AGUA_REDE_PUBLICA",
    "IN_ESGOTO_REDE_PUBLICA",
    "IN_COMPUTADOR",
    "IN_DESKTOP_ALUNO",
    "IN_COMP_PORTATIL_ALUNO",
    "IN_TABLET_ALUNO",
    "IN_ALIMENTACAO",
    "IN_REFEITORIO",
    "IN_BANHEIRO_PNE",
]
COLS_USAR = COLS_GEO + COLS_INFRA

# Mapeamento TP_DEPENDENCIA
MAP_DEPENDENCIA = {1: "Federal", 2: "Estadual", 3: "Municipal", 4: "Privada"}

# ============================================================================
# ETAPA 1: LEITURA DO CENSO ESCOLAR
# ============================================================================

print("=" * 60)
print("ETAPA 1: Leitura do Censo Escolar 2023")
print("=" * 60)

df_censo = pd.read_csv(
    CENSO_PATH,
    sep=";",
    encoding="latin-1",
    usecols=COLS_USAR,
    low_memory=False,
)

print(f"  Linhas: {len(df_censo):,}")
print(f"  Colunas: {len(df_censo.columns)}")
print(f"  Memória: {df_censo.memory_usage(deep=True).sum() / 1e6:.1f} MB")

# ============================================================================
# ETAPA 2: LIMPEZA DO CENSO ESCOLAR
# ============================================================================

print("\n" + "=" * 60)
print("ETAPA 2: Limpeza do Censo Escolar")
print("=" * 60)

# Verificar duplicatas
duplicatas = df_censo.duplicated().sum()
print(f"  Duplicatas encontradas: {duplicatas}")
if duplicatas > 0:
    df_censo = df_censo.drop_duplicates()

# Converter colunas de infraestrutura para numérico (0/1)
for col in COLS_INFRA:
    df_censo[col] = pd.to_numeric(df_censo[col], errors="coerce").fillna(0).astype(int)

# Mapear TP_DEPENDENCIA
df_censo["DEPENDENCIA"] = df_censo["TP_DEPENDENCIA"].map(MAP_DEPENDENCIA)

# Estatísticas de nulos
nulos = df_censo[COLS_INFRA].isnull().sum()
print(f"  Nulos em colunas de infraestrutura (após limpeza): {nulos.sum()}")
print(f"  Escolas por dependência:")
print(df_censo["DEPENDENCIA"].value_counts().to_string())

# ============================================================================
# ETAPA 3: LEITURA E LIMPEZA DO IDEB
# ============================================================================

print("\n" + "=" * 60)
print("ETAPA 3: Leitura do IDEB 2023")
print("=" * 60)


def ler_ideb(path, etapa_nome):
    """Lê arquivo IDEB do INEP (header na linha 9, dados a partir da 10)."""
    df = pd.read_excel(path, header=9, engine="openpyxl")

    # Selecionar colunas essenciais
    cols_id = ["SG_UF", "CO_MUNICIPIO", "NO_MUNICIPIO", "REDE"]
    cols_ideb = [c for c in df.columns if "VL_OBSERVADO" in c]
    cols_nota = [c for c in df.columns if "VL_NOTA_MEDIA" in c]

    df = df[cols_id + cols_ideb + cols_nota].copy()

    # Converter CO_MUNICIPIO para int
    df["CO_MUNICIPIO"] = pd.to_numeric(df["CO_MUNICIPIO"], errors="coerce")
    df = df.dropna(subset=["CO_MUNICIPIO"])
    df["CO_MUNICIPIO"] = df["CO_MUNICIPIO"].astype(int)

    # Converter notas para numérico (substituir "-" por NaN)
    for col in cols_ideb + cols_nota:
        df[col] = pd.to_numeric(df[col], errors="coerce")

    # Remover linhas de rodapé/notas (geralmente sem CO_MUNICIPIO válido)
    df = df[df["CO_MUNICIPIO"] > 0]

    df["ETAPA"] = etapa_nome
    print(f"  {etapa_nome}: {len(df):,} linhas, IDEB 2023 não-nulo: {df['VL_OBSERVADO_2023'].notna().sum():,}")
    return df


df_ideb_ai = ler_ideb(IDEB_AI_PATH, "Anos Iniciais")
df_ideb_af = ler_ideb(IDEB_AF_PATH, "Anos Finais")

# Combinar anos iniciais e finais
df_ideb = pd.concat([df_ideb_ai, df_ideb_af], ignore_index=True)
print(f"  Total IDEB (ambas etapas): {len(df_ideb):,} linhas")

# ============================================================================
# ETAPA 4: AGREGAÇÃO DO CENSO POR MUNICÍPIO
# ============================================================================

print("\n" + "=" * 60)
print("ETAPA 4: Agregação do Censo por município")
print("=" * 60)

# Calcular % de escolas com cada recurso por município
agg_infra = df_censo.groupby(["CO_MUNICIPIO", "NO_MUNICIPIO", "SG_UF", "NO_REGIAO"]).agg(
    total_escolas=("IN_INTERNET", "count"),
    **{f"pct_{col.replace('IN_', '').lower()}": (col, "mean") for col in COLS_INFRA},
).reset_index()

# As médias já são proporções (0 a 1) pois os dados são 0/1, multiplicar por 100 para %
for col in [c for c in agg_infra.columns if c.startswith("pct_")]:
    agg_infra[col] = (agg_infra[col] * 100).round(2)

print(f"  Municípios no censo: {len(agg_infra):,}")
print(f"  Colunas geradas: {list(agg_infra.columns)}")

# Criar índice composto de infraestrutura (média dos 4 indicadores-chave)
agg_infra["indice_infra"] = agg_infra[
    ["pct_internet", "pct_laboratorio_informatica", "pct_biblioteca", "pct_quadra_esportes"]
].mean(axis=1).round(2)

# ============================================================================
# ETAPA 5: MERGE CENSO × IDEB
# ============================================================================

print("\n" + "=" * 60)
print("ETAPA 5: Cruzamento Censo × IDEB")
print("=" * 60)

# Para o merge principal, usar a rede Total ou filtrar por rede pública
# Filtrar IDEB para rede "Total" (inclui todas as redes do município)
df_ideb_total = df_ideb[df_ideb["REDE"].str.strip().str.lower() == "total"].copy()

# Se não houver "Total", usar todas as linhas agrupando por município
if len(df_ideb_total) == 0:
    print("  AVISO: Coluna REDE não tem valor 'Total', usando média por município")
    df_ideb_total = df_ideb.groupby(["CO_MUNICIPIO", "ETAPA"]).agg(
        VL_OBSERVADO_2023=("VL_OBSERVADO_2023", "mean"),
        VL_NOTA_MEDIA_2023=("VL_NOTA_MEDIA_2023", "mean"),
    ).reset_index()

# Pivot: uma coluna para IDEB anos iniciais e outra para anos finais
df_ideb_pivot = df_ideb_total.pivot_table(
    index="CO_MUNICIPIO",
    columns="ETAPA",
    values="VL_OBSERVADO_2023",
    aggfunc="first",
).reset_index()
df_ideb_pivot.columns = ["CO_MUNICIPIO", "IDEB_ANOS_FINAIS", "IDEB_ANOS_INICIAIS"]

# Merge
df_merged = agg_infra.merge(df_ideb_pivot, on="CO_MUNICIPIO", how="inner")
print(f"  Municípios após merge: {len(df_merged):,}")
print(f"  Municípios com IDEB anos iniciais: {df_merged['IDEB_ANOS_INICIAIS'].notna().sum():,}")
print(f"  Municípios com IDEB anos finais: {df_merged['IDEB_ANOS_FINAIS'].notna().sum():,}")

# ============================================================================
# ETAPA 6: ANÁLISE EXPLORATÓRIA
# ============================================================================

print("\n" + "=" * 60)
print("ETAPA 6: Análise Exploratória")
print("=" * 60)

# 6.1 — Estatísticas descritivas
print("\n--- Estatísticas descritivas (infraestrutura) ---")
desc = df_merged[["pct_internet", "pct_laboratorio_informatica", "pct_biblioteca",
                   "pct_quadra_esportes", "indice_infra", "IDEB_ANOS_INICIAIS", "IDEB_ANOS_FINAIS"]].describe()
print(desc.round(2).to_string())

# 6.2 — Correlação: infraestrutura × IDEB (P3)
print("\n--- Correlação infraestrutura × IDEB (P3) ---")
for ideb_col in ["IDEB_ANOS_INICIAIS", "IDEB_ANOS_FINAIS"]:
    subset = df_merged.dropna(subset=[ideb_col])
    if len(subset) > 10:
        r, p = stats.pearsonr(subset["indice_infra"], subset[ideb_col])
        print(f"  {ideb_col}: Pearson r={r:.4f}, p-valor={p:.2e} (n={len(subset)})")

# 6.3 — Correlação por recurso individual (P4)
print("\n--- Correlação por recurso individual × IDEB Anos Iniciais (P4) ---")
subset_ai = df_merged.dropna(subset=["IDEB_ANOS_INICIAIS"])
correlacoes_recurso = []
for col in ["pct_internet", "pct_laboratorio_informatica", "pct_biblioteca",
            "pct_quadra_esportes", "pct_energia_rede_publica", "pct_banda_larga"]:
    if col in subset_ai.columns:
        r, p = stats.pearsonr(subset_ai[col], subset_ai["IDEB_ANOS_INICIAIS"])
        print(f"  {col}: r={r:.4f}, p={p:.2e}")
        correlacoes_recurso.append({"Recurso": col, "Correlacao": round(r, 4), "P_valor": p})

# Exportar correlações por recurso para CSV (usado no Power BI)
df_corr_recurso = pd.DataFrame(correlacoes_recurso)
df_corr_recurso["Recurso"] = df_corr_recurso["Recurso"].replace({
    "pct_internet": "Internet",
    "pct_laboratorio_informatica": "Lab. Informática",
    "pct_biblioteca": "Biblioteca",
    "pct_quadra_esportes": "Quadra Esportes",
    "pct_energia_rede_publica": "Energia Elétrica",
    "pct_banda_larga": "Banda Larga",
})
df_corr_recurso.to_csv(os.path.join(PROCESSED_DIR, "correlacoes_recurso.csv"), index=False, encoding="utf-8-sig")
print(f"  Salvo: correlacoes_recurso.csv ({len(df_corr_recurso)} recursos)")

# 6.4 — Agregação por UF (P1)
print("\n--- Média por UF (P1 — desigualdade regional) ---")
uf_stats = df_merged.groupby("SG_UF").agg(
    municipios=("CO_MUNICIPIO", "count"),
    media_infra=("indice_infra", "mean"),
    media_ideb_ai=("IDEB_ANOS_INICIAIS", "mean"),
    media_ideb_af=("IDEB_ANOS_FINAIS", "mean"),
).round(2).sort_values("media_infra")
print(uf_stats.to_string())

# 6.5 — Agregação por região (P5)
print("\n--- Média por Região ---")
regiao_stats = df_merged.groupby("NO_REGIAO").agg(
    municipios=("CO_MUNICIPIO", "count"),
    media_infra=("indice_infra", "mean"),
    media_ideb_ai=("IDEB_ANOS_INICIAIS", "mean"),
    media_ideb_af=("IDEB_ANOS_FINAIS", "mean"),
).round(2)
print(regiao_stats.to_string())

# 6.6 — Outliers: municípios com baixa infra mas alto IDEB (P6)
print("\n--- Outliers: baixa infra + alto IDEB (P6) ---")
subset_ai = df_merged.dropna(subset=["IDEB_ANOS_INICIAIS"])
q25_infra = subset_ai["indice_infra"].quantile(0.25)
q75_ideb = subset_ai["IDEB_ANOS_INICIAIS"].quantile(0.75)
outliers = subset_ai[(subset_ai["indice_infra"] <= q25_infra) & (subset_ai["IDEB_ANOS_INICIAIS"] >= q75_ideb)]
print(f"  Municípios com infra <= Q1 ({q25_infra:.1f}%) E IDEB >= Q3 ({q75_ideb:.1f}): {len(outliers)}")
if len(outliers) > 0:
    print(outliers[["NO_MUNICIPIO", "SG_UF", "indice_infra", "IDEB_ANOS_INICIAIS"]].head(10).to_string(index=False))

# ============================================================================
# ETAPA 7: EXPORTAÇÃO DOS DADOS TRATADOS
# ============================================================================

print("\n" + "=" * 60)
print("ETAPA 7: Exportação para data/processed/")
print("=" * 60)

# 7.1 — Dataset consolidado (censo + IDEB por município)
out_path = os.path.join(PROCESSED_DIR, "censo_ideb_municipios.csv")
df_merged.to_csv(out_path, index=False, encoding="utf-8-sig")
print(f"  Salvo: {out_path} ({len(df_merged):,} linhas)")

# 7.2 — IDEB histórico por município (para gráficos de tendência — P2, P8)
cols_hist = ["CO_MUNICIPIO", "NO_MUNICIPIO", "SG_UF", "REDE", "ETAPA"] + \
            [c for c in df_ideb.columns if "VL_OBSERVADO" in c]
df_ideb_hist = df_ideb[cols_hist].copy()
out_hist = os.path.join(PROCESSED_DIR, "ideb_historico_municipios.csv")
df_ideb_hist.to_csv(out_hist, index=False, encoding="utf-8-sig")
print(f"  Salvo: {out_hist} ({len(df_ideb_hist):,} linhas)")

# 7.3 — Agregado por UF
out_uf = os.path.join(PROCESSED_DIR, "agregado_uf.csv")
uf_stats.reset_index().to_csv(out_uf, index=False, encoding="utf-8-sig")
print(f"  Salvo: {out_uf}")

# 7.4 — Outliers
if len(outliers) > 0:
    out_outliers = os.path.join(PROCESSED_DIR, "outliers_baixa_infra_alto_ideb.csv")
    outliers.to_csv(out_outliers, index=False, encoding="utf-8-sig")
    print(f"  Salvo: {out_outliers} ({len(outliers)} linhas)")

# ============================================================================
# ETAPA 8: VISUALIZAÇÕES EXPLORATÓRIAS (salvas em data/processed/)
# ============================================================================

print("\n" + "=" * 60)
print("ETAPA 8: Gerando visualizações")
print("=" * 60)

sns.set_theme(style="whitegrid", font_scale=0.9)
fig_dir = os.path.join(PROCESSED_DIR, "figuras")
os.makedirs(fig_dir, exist_ok=True)

# Scatter: índice infraestrutura × IDEB
fig, ax = plt.subplots(figsize=(10, 6))
subset_plot = df_merged.dropna(subset=["IDEB_ANOS_INICIAIS"])
sns.scatterplot(data=subset_plot, x="indice_infra", y="IDEB_ANOS_INICIAIS",
                hue="NO_REGIAO", alpha=0.5, s=20, ax=ax)
ax.set_xlabel("Índice de Infraestrutura (%)")
ax.set_ylabel("IDEB Anos Iniciais (2023)")
ax.set_title("Correlação: Infraestrutura Escolar × IDEB por Município")
plt.tight_layout()
plt.savefig(os.path.join(fig_dir, "scatter_infra_ideb.png"), dpi=150)
plt.close()
print("  Salvo: scatter_infra_ideb.png")

# Barras por UF: média infraestrutura
fig, ax = plt.subplots(figsize=(12, 5))
uf_sorted = uf_stats.sort_values("media_infra")
ax.barh(uf_sorted.index, uf_sorted["media_infra"], color="steelblue")
ax.set_xlabel("Índice Médio de Infraestrutura (%)")
ax.set_title("Infraestrutura Escolar Média por UF (2023)")
plt.tight_layout()
plt.savefig(os.path.join(fig_dir, "barras_infra_uf.png"), dpi=150)
plt.close()
print("  Salvo: barras_infra_uf.png")

# Boxplot: IDEB por região
fig, ax = plt.subplots(figsize=(10, 5))
subset_plot2 = df_merged.dropna(subset=["IDEB_ANOS_INICIAIS"])
sns.boxplot(data=subset_plot2, x="NO_REGIAO", y="IDEB_ANOS_INICIAIS", ax=ax, palette="Set2")
ax.set_xlabel("Região")
ax.set_ylabel("IDEB Anos Iniciais (2023)")
ax.set_title("Distribuição do IDEB por Região")
plt.tight_layout()
plt.savefig(os.path.join(fig_dir, "boxplot_ideb_regiao.png"), dpi=150)
plt.close()
print("  Salvo: boxplot_ideb_regiao.png")

# Heatmap de correlação
fig, ax = plt.subplots(figsize=(10, 8))
cols_corr = ["pct_internet", "pct_banda_larga", "pct_laboratorio_informatica",
             "pct_biblioteca", "pct_quadra_esportes", "pct_energia_rede_publica",
             "pct_computador", "IDEB_ANOS_INICIAIS", "IDEB_ANOS_FINAIS"]
corr_matrix = df_merged[cols_corr].corr()
sns.heatmap(corr_matrix, annot=True, fmt=".2f", cmap="RdYlBu_r", center=0, ax=ax)
ax.set_title("Matriz de Correlação: Infraestrutura × IDEB")
plt.tight_layout()
plt.savefig(os.path.join(fig_dir, "heatmap_correlacao.png"), dpi=150)
plt.close()
print("  Salvo: heatmap_correlacao.png")

print("\n" + "=" * 60)
print("PIPELINE PANDAS CONCLUÍDO COM SUCESSO!")
print("=" * 60)
