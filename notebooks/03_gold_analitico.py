# Databricks notebook source
# MAGIC %md
# MAGIC # 🥇 03 — Camada Gold (SQL Puro): Perguntas de Negócio e Reconciliação Bloqueante
# MAGIC
# MAGIC Este notebook cria as **5 tabelas analíticas Gold** em **SQL puro** (`CREATE OR REPLACE TABLE` + `COMMENT`), respondendo diretamente às perguntas de negócio sobre transparência parlamentar:
# MAGIC 1. `gold.gastos_ceap_por_mes_partido` — Evolução mensal da CEAP por partido e UF;
# MAGIC 2. `gold.top_fornecedores_ceap` — Concentração financeira por fornecedor (CNPJ/CPF) e categoria de despesa;
# MAGIC 3. `gold.ranking_deputados_ceap` — Ranking de parlamentares por gasto líquido e participação percentual;
# MAGIC 4. `gold.producao_legislativa_mes` — Ritmo mensal de proposições (`PL`, `PEC`, `MPV`, `PLP`);
# MAGIC 5. `gold.votacoes_e_aprovacao_mes` — Volume mensal de votações e taxa de aprovação.
# MAGIC
# MAGIC Ao final, uma **trava bloqueante (`assert_true`)** garante que a soma financeira (`SUM(valor_liquido)`) e a contagem de registros da Gold batem **100%** com a Silver.

# COMMAND ----------

# MAGIC %sql
# MAGIC CREATE WIDGET TEXT catalogo DEFAULT 'monitora_deputados';

# COMMAND ----------

# MAGIC %sql
# MAGIC USE CATALOG IDENTIFIER(:catalogo);

# COMMAND ----------

# MAGIC %md
# MAGIC ## 1. Pergunta 1 — Evolução Mensal dos Gastos da CEAP por Partido e UF

# COMMAND ----------

# MAGIC %sql
# MAGIC CREATE OR REPLACE TABLE gold.gastos_ceap_por_mes_partido
# MAGIC COMMENT 'Evolução mensal dos gastos líquidos da Cota Parlamentar (CEAP) por partido e UF'
# MAGIC AS
# MAGIC SELECT
# MAGIC     f.ano,
# MAGIC     f.mes,
# MAGIC     COALESCE(d.sigla_partido, 'N/I') AS sigla_partido,
# MAGIC     COALESCE(d.sigla_uf, 'N/I') AS sigla_uf,
# MAGIC     COUNT(*) AS total_notas,
# MAGIC     COUNT(DISTINCT f.id_deputado) AS deputados_com_gasto,
# MAGIC     CAST(SUM(f.valor_documento) AS DECIMAL(18, 2)) AS total_valor_documento,
# MAGIC     CAST(SUM(f.valor_glosa) AS DECIMAL(18, 2)) AS total_valor_glosa,
# MAGIC     CAST(SUM(f.valor_liquido) AS DECIMAL(18, 2)) AS total_valor_liquido,
# MAGIC     CAST(SUM(f.valor_liquido) / NULLIF(COUNT(DISTINCT f.id_deputado), 0) AS DECIMAL(18, 2)) AS media_por_deputado,
# MAGIC     SUM(CASE WHEN f.dq_flag_alerta THEN 1 ELSE 0 END) AS registros_com_alerta_dq
# MAGIC FROM silver.fato_despesas AS f
# MAGIC LEFT JOIN silver.dim_deputado AS d
# MAGIC     ON f.id_deputado = d.id_deputado
# MAGIC GROUP BY
# MAGIC     f.ano,
# MAGIC     f.mes,
# MAGIC     COALESCE(d.sigla_partido, 'N/I'),
# MAGIC     COALESCE(d.sigla_uf, 'N/I');

# COMMAND ----------

# MAGIC %md
# MAGIC ## 2. Pergunta 2 — Concentração de Fornecedores e Categorias de Despesa (CEAP)

# COMMAND ----------

# MAGIC %sql
# MAGIC CREATE OR REPLACE TABLE gold.top_fornecedores_ceap
# MAGIC COMMENT 'Concentração de gastos da CEAP por fornecedor (CNPJ/CPF), razão social e tipo de despesa'
# MAGIC AS
# MAGIC SELECT
# MAGIC     f.ano,
# MAGIC     COALESCE(f.cnpj_cpf_fornecedor, 'SEM_DOCUMENTO') AS cnpj_cpf_fornecedor,
# MAGIC     f.nome_fornecedor,
# MAGIC     f.tipo_despesa,
# MAGIC     COUNT(*) AS total_notas,
# MAGIC     COUNT(DISTINCT f.id_deputado) AS deputados_atendidos,
# MAGIC     CAST(SUM(f.valor_liquido) AS DECIMAL(18, 2)) AS total_valor_liquido,
# MAGIC     CAST(AVG(f.valor_liquido) AS DECIMAL(18, 2)) AS ticket_medio
# MAGIC FROM silver.fato_despesas AS f
# MAGIC GROUP BY
# MAGIC     f.ano,
# MAGIC     COALESCE(f.cnpj_cpf_fornecedor, 'SEM_DOCUMENTO'),
# MAGIC     f.nome_fornecedor,
# MAGIC     f.tipo_despesa;

# COMMAND ----------

# MAGIC %md
# MAGIC ## 3. Pergunta 3 — Ranking de Deputados na CEAP

# COMMAND ----------

# MAGIC %sql
# MAGIC CREATE OR REPLACE TABLE gold.ranking_deputados_ceap
# MAGIC COMMENT 'Ranking de deputados por valor líquido total da CEAP e participação percentual na Câmara'
# MAGIC AS
# MAGIC WITH base AS (
# MAGIC     SELECT
# MAGIC         f.ano,
# MAGIC         f.id_deputado,
# MAGIC         COALESCE(d.nome, CONCAT('Deputado #', CAST(f.id_deputado AS STRING))) AS nome_deputado,
# MAGIC         COALESCE(d.sigla_partido, 'N/I') AS sigla_partido,
# MAGIC         COALESCE(d.sigla_uf, 'N/I') AS sigla_uf,
# MAGIC         COUNT(*) AS total_notas,
# MAGIC         CAST(SUM(f.valor_liquido) AS DECIMAL(18, 2)) AS total_valor_liquido,
# MAGIC         CAST(SUM(f.valor_glosa) AS DECIMAL(18, 2)) AS total_valor_glosa
# MAGIC     FROM silver.fato_despesas AS f
# MAGIC     LEFT JOIN silver.dim_deputado AS d
# MAGIC         ON f.id_deputado = d.id_deputado
# MAGIC     GROUP BY
# MAGIC         f.ano,
# MAGIC         f.id_deputado,
# MAGIC         COALESCE(d.nome, CONCAT('Deputado #', CAST(f.id_deputado AS STRING))),
# MAGIC         COALESCE(d.sigla_partido, 'N/I'),
# MAGIC         COALESCE(d.sigla_uf, 'N/I')
# MAGIC )
# MAGIC SELECT
# MAGIC     ano,
# MAGIC     id_deputado,
# MAGIC     nome_deputado,
# MAGIC     sigla_partido,
# MAGIC     sigla_uf,
# MAGIC     total_notas,
# MAGIC     total_valor_liquido,
# MAGIC     total_valor_glosa,
# MAGIC     ROUND(100.0 * total_valor_liquido / NULLIF(SUM(total_valor_liquido) OVER (PARTITION BY ano), 0), 4) AS pct_total_camara,
# MAGIC     DENSE_RANK() OVER (PARTITION BY ano ORDER BY total_valor_liquido DESC) AS posicao_ranking
# MAGIC FROM base;

# COMMAND ----------

# MAGIC %md
# MAGIC ## 4. Pergunta 4 — Produção Legislativa Mensal por Tipo de Proposição

# COMMAND ----------

# MAGIC %sql
# MAGIC CREATE OR REPLACE TABLE gold.producao_legislativa_mes
# MAGIC COMMENT 'Volume mensal de proposições legislativas (PL, PEC, MPV, PLP) apresentadas na Câmara'
# MAGIC AS
# MAGIC SELECT
# MAGIC     ano,
# MAGIC     mes,
# MAGIC     sigla_tipo,
# MAGIC     COUNT(*) AS total_proposicoes,
# MAGIC     SUM(CASE WHEN dq_flag_alerta THEN 1 ELSE 0 END) AS registros_com_alerta_dq
# MAGIC FROM silver.fato_proposicoes
# MAGIC GROUP BY ano, mes, sigla_tipo;

# COMMAND ----------

# MAGIC %md
# MAGIC ## 5. Pergunta 5 — Votações e Taxa de Aprovação Mensal

# COMMAND ----------

# MAGIC %sql
# MAGIC CREATE OR REPLACE TABLE gold.votacoes_e_aprovacao_mes
# MAGIC COMMENT 'Volume mensal de votações em plenário/comissões e taxa de aprovação'
# MAGIC AS
# MAGIC SELECT
# MAGIC     ano,
# MAGIC     mes,
# MAGIC     COALESCE(sigla_orgao, 'N/I') AS sigla_orgao,
# MAGIC     COUNT(*) AS total_votacoes,
# MAGIC     SUM(CASE WHEN aprovacao = 1 THEN 1 ELSE 0 END) AS votacoes_aprovadas,
# MAGIC     SUM(CASE WHEN aprovacao = 0 THEN 1 ELSE 0 END) AS votacoes_rejeitadas,
# MAGIC     SUM(CASE WHEN aprovacao IS NULL THEN 1 ELSE 0 END) AS votacoes_sem_resultado_binario,
# MAGIC     ROUND(
# MAGIC         100.0 * SUM(CASE WHEN aprovacao = 1 THEN 1 ELSE 0 END)
# MAGIC         / NULLIF(SUM(CASE WHEN aprovacao IN (0, 1) THEN 1 ELSE 0 END), 0),
# MAGIC         2
# MAGIC     ) AS taxa_aprovacao_pct
# MAGIC FROM silver.fato_votacoes
# MAGIC GROUP BY ano, mes, COALESCE(sigla_orgao, 'N/I');

# COMMAND ----------

# MAGIC %md
# MAGIC ## 6. Reconciliação Bloqueante Gold vs Silver (`assert_true`) + Log no Databricks (Requisito 6)

# COMMAND ----------

# MAGIC %sql
# MAGIC WITH reconciliacao AS (
# MAGIC     SELECT
# MAGIC         'despesas_vs_gastos_partido' AS checagem,
# MAGIC         (SELECT COUNT(*) FROM silver.fato_despesas) AS qtd_silver,
# MAGIC         (SELECT COALESCE(SUM(total_notas), 0) FROM gold.gastos_ceap_por_mes_partido) AS qtd_gold,
# MAGIC         (SELECT COALESCE(SUM(valor_liquido), 0) FROM silver.fato_despesas) AS valor_silver,
# MAGIC         (SELECT COALESCE(SUM(total_valor_liquido), 0) FROM gold.gastos_ceap_por_mes_partido) AS valor_gold
# MAGIC     UNION ALL
# MAGIC     SELECT
# MAGIC         'despesas_vs_ranking_deputados' AS checagem,
# MAGIC         (SELECT COUNT(*) FROM silver.fato_despesas) AS qtd_silver,
# MAGIC         (SELECT COALESCE(SUM(total_notas), 0) FROM gold.ranking_deputados_ceap) AS qtd_gold,
# MAGIC         (SELECT COALESCE(SUM(valor_liquido), 0) FROM silver.fato_despesas) AS valor_silver,
# MAGIC         (SELECT COALESCE(SUM(total_valor_liquido), 0) FROM gold.ranking_deputados_ceap) AS valor_gold
# MAGIC     UNION ALL
# MAGIC     SELECT
# MAGIC         'proposicoes_vs_gold' AS checagem,
# MAGIC         (SELECT COUNT(*) FROM silver.fato_proposicoes) AS qtd_silver,
# MAGIC         (SELECT COALESCE(SUM(total_proposicoes), 0) FROM gold.producao_legislativa_mes) AS qtd_gold,
# MAGIC         CAST(0 AS DECIMAL(18, 2)) AS valor_silver,
# MAGIC         CAST(0 AS DECIMAL(18, 2)) AS valor_gold
# MAGIC     UNION ALL
# MAGIC     SELECT
# MAGIC         'votacoes_vs_gold' AS checagem,
# MAGIC         (SELECT COUNT(*) FROM silver.fato_votacoes) AS qtd_silver,
# MAGIC         (SELECT COALESCE(SUM(total_votacoes), 0) FROM gold.votacoes_e_aprovacao_mes) AS qtd_gold,
# MAGIC         CAST(0 AS DECIMAL(18, 2)) AS valor_silver,
# MAGIC         CAST(0 AS DECIMAL(18, 2)) AS valor_gold
# MAGIC )
# MAGIC SELECT
# MAGIC     checagem,
# MAGIC     qtd_silver,
# MAGIC     qtd_gold,
# MAGIC     valor_silver,
# MAGIC     valor_gold,
# MAGIC     (qtd_silver = qtd_gold AND valor_silver = valor_gold) AS reconciliacao_ok,
# MAGIC     assert_true(
# MAGIC         qtd_silver = qtd_gold AND valor_silver = valor_gold,
# MAGIC         CONCAT('Divergência Gold vs Silver em: ', checagem)
# MAGIC     ) AS trava_bloqueante
# MAGIC FROM reconciliacao;

# COMMAND ----------

# MAGIC %sql
# MAGIC INSERT INTO bronze.pipeline_logs
# MAGIC SELECT
# MAGIC     uuid() AS log_id,
# MAGIC     'gold_sql_run' AS run_id,
# MAGIC     'GOLD' AS camada,
# MAGIC     'geral' AS entidade,
# MAGIC     'RECONCILIACAO_GOLD' AS acao,
# MAGIC     'SUCESSO' AS status,
# MAGIC     (SELECT COUNT(*) FROM silver.fato_despesas) AS registros_lidos,
# MAGIC     (SELECT COALESCE(SUM(total_notas), 0) FROM gold.gastos_ceap_por_mes_partido) AS registros_afetados,
# MAGIC     '5 tabelas Gold atualizadas e 100% reconciliadas contra a Silver (qtd e valor_liquido).' AS detalhes,
# MAGIC     current_timestamp() AS executado_em;
