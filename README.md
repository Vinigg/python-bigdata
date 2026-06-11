# 📊 Análise de Big Data: Infraestrutura Escolar × Desempenho no IDEB

## Hipótese

**"Municípios com maior infraestrutura escolar (acesso à internet, laboratórios, bibliotecas) apresentam melhores resultados no IDEB?"**

Este projeto investiga a relação entre a infraestrutura das escolas brasileiras (Censo Escolar 2023) e os indicadores de qualidade educacional (IDEB 2023), utilizando ferramentas de Big Data para processamento e análise dos dados.

## 🔗 Dashboard Interativo

Acesse o dashboard no Power BI para explorar os resultados de forma visual e interativa:

👉 [**Acessar Dashboard**](https://app.powerbi.com/links/IlsdfOajMK?ctid=da49a844-e2e3-40af-86a6-c3819d704f49&pbi_source=linkShare)

## Fontes de Dados

| Fonte | Descrição |
|-------|-----------|
| **Censo Escolar 2023** (INEP) | Microdados de infraestrutura por escola (internet, laboratórios, bibliotecas, quadras, etc.) |
| **IDEB 2023** (INEP) | Índice de Desenvolvimento da Educação Básica por município — Anos Iniciais e Anos Finais |
| **IDEB Histórico** (INEP) | Série histórica do IDEB (2005–2023) por município, UF e região |

## Estrutura do Projeto

```
├── scripts/
│   ├── 01_pandas_eda.py           # Análise exploratória com Pandas
│   └── 02_pyspark_transform.py    # Processamento distribuído com PySpark
├── data/
│   ├── raw/                       # Dados brutos (Censo + IDEB)
│   └── processed/                 # Dados tratados e agregados
│       └── figuras/               # Visualizações geradas
├── dashboard/
│   └── Dashboard Educacao.pbix    # Dashboard Power BI
└── requirements.txt
```

## Pipeline de Dados

### Etapa 1 — Análise Exploratória (Pandas)

Script: `scripts/01_pandas_eda.py`

- Leitura e limpeza do Censo Escolar 2023 (infraestrutura por escola)
- Leitura e limpeza do IDEB 2023 (notas por município)
- Agregação do Censo por município (% de escolas com cada recurso)
- Merge entre infraestrutura e IDEB
- Análise de correlação (Pearson) entre infraestrutura e desempenho
- Identificação de outliers (baixa infra + alto IDEB)
- Geração de visualizações exploratórias

### Etapa 2 — Processamento com PySpark

Script: `scripts/02_pyspark_transform.py`

- Agregação por UF: média IDEB, % infraestrutura, classificação de prioridade
- Agregação por Região
- Comparativo por rede: pública vs. privada (incluindo dados estadual/federal)
- Ranking de municípios: top/bottom 50 por IDEB
- Série histórica do IDEB por UF (2005–2023)
- Análise de tendência e variação percentual
- Consultas SQL demonstrativas com Spark

## Perguntas de Pesquisa

| # | Pergunta |
|---|----------|
| P1 | Qual a distribuição da infraestrutura escolar por UF? |
| P2 | Como o IDEB evoluiu historicamente por região? |
| P3 | Existe correlação entre o índice de infraestrutura e o IDEB? |
| P4 | Qual recurso individual tem maior correlação com o IDEB? |
| P5 | Existem diferenças entre redes pública e privada? |
| P6 | Quais municípios são outliers (baixa infra + alto IDEB)? |
| P7 | Quais UFs precisam de investimento prioritário? |
| P8 | Qual foi a variação do IDEB entre 2005 e 2023 por UF? |

## Tecnologias Utilizadas

- **Python 3.x**
- **Pandas** — Limpeza, EDA e análise estatística
- **PySpark** — Processamento distribuído e agregações em larga escala
- **Matplotlib / Seaborn** — Visualizações exploratórias
- **SciPy** — Testes estatísticos (correlação de Pearson)
- **Power BI** — Dashboard interativo

## Como Executar

1. Instale as dependências:
   ```bash
   pip install -r requirements.txt
   ```

2. Coloque os dados brutos em `data/raw/` (Censo Escolar e IDEB do INEP).

3. Execute o pipeline na ordem:
   ```bash
   python scripts/01_pandas_eda.py
   python scripts/02_pyspark_transform.py
   ```

4. Os dados processados serão gerados em `data/processed/` para consumo pelo Power BI.

## Resultados Gerados

### Datasets para o Dashboard

- `spark_agregado_uf.csv` — Métricas por UF
- `spark_agregado_regiao.csv` — Métricas por Região
- `spark_agregado_rede.csv` — Comparativo por rede escolar
- `spark_publico_vs_privado_uf.csv` — Público vs. Privado por UF
- `spark_ranking_municipios.csv` — Top/Bottom 50 municípios
- `spark_serie_historica_uf.csv` — Série temporal por UF
- `spark_tendencia_2005_2023.csv` — Variação IDEB 2005→2023

### Visualizações Exploratórias

- `scatter_infra_ideb.png` — Correlação infraestrutura × IDEB
- `barras_infra_uf.png` — Infraestrutura média por UF
- `boxplot_ideb_regiao.png` — Distribuição do IDEB por região
- `heatmap_correlacao.png` — Matriz de correlação
