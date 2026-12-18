# Databricks notebook source
# MAGIC %md
# MAGIC # 🏛️ 00 — Setup do Unity Catalog, Tabela de Logs e Teste da API da Câmara
# MAGIC
# MAGIC Este notebook realiza o **pré-voo** do projeto **Monitora Deputados** de forma 100% idempotente:
# MAGIC 1. Valida conectividade HTTPS (sem autenticação) com os 4 endpoints da **API de Dados Abertos da Câmara dos Deputados (`v2`)**;
# MAGIC 2. Cria no **Unity Catalog** o catálogo (`monitora_deputados` ou `workspace`), os schemas (`bronze`, `silver`, `gold`) e os volumes governados (`landing` e `checkpoints`);
# MAGIC 3. Cria a tabela de auditoria operacional **`<catalogo>.bronze.pipeline_logs`** para registrar todas as ações do pipeline (extração, Auto Loader, MERGE, Data Quality e reconciliação Gold).

# COMMAND ----------

import re
import uuid
from datetime import datetime, timezone

import requests
from pyspark.sql import functions as F

dbutils.widgets.text("catalogo", "monitora_deputados", "Catálogo Unity Catalog")
CATALOGO = dbutils.widgets.get("catalogo").strip()

if not re.match(r"^[a-zA-Z0-9_]+$", CATALOGO):
    raise ValueError(f"Nome de catálogo inválido: '{CATALOGO}'. Use apenas letras, números e underscore.")

print(f"Catálogo configurado: {CATALOGO}")

# COMMAND ----------

# MAGIC %md
# MAGIC ## 1. Teste de Conectividade HTTPS com a API da Câmara dos Deputados (Sem Autenticação)

# COMMAND ----------

BASE_URL = "https://dadosabertos.camara.leg.br/api/v2"
HEADERS = {
    "Accept": "application/json",
    "User-Agent": "monitora-deputados-lakehouse/1.0",
}

endpoints_teste = {
    "deputados": f"{BASE_URL}/deputados?itens=1",
    "proposicoes": f"{BASE_URL}/proposicoes?ano=2025&siglaTipo=PL&itens=1",
    "votacoes": f"{BASE_URL}/votacoes?dataInicio=2025-01-01&dataFim=2025-01-31&itens=1",
}

id_deputado_teste = None
resultados_teste = []

for nome, url in endpoints_teste.items():
    resp = requests.get(url, headers=HEADERS, timeout=30, verify=True)
    resp.raise_for_status()
    payload = resp.json()
    qtd = len(payload.get("dados", []))
    total_header = resp.headers.get("X-Total-Count", "N/A")
    resultados_teste.append((nome, resp.status_code, qtd, total_header))
    if nome == "deputados" and qtd > 0:
        id_deputado_teste = payload["dados"][0]["id"]

if id_deputado_teste:
    url_desp = f"{BASE_URL}/deputados/{id_deputado_teste}/despesas?ano=2025&mes=1&itens=1"
    resp = requests.get(url_desp, headers=HEADERS, timeout=30, verify=True)
    resp.raise_for_status()
    payload = resp.json()
    resultados_teste.append(
        ("despesas", resp.status_code, len(payload.get("dados", [])), resp.headers.get("X-Total-Count", "N/A"))
    )

df_teste = spark.createDataFrame(
    resultados_teste,
    ["entidade", "http_status", "amostra_retornada", "x_total_count_header"],
)
display(df_teste)

# COMMAND ----------

# MAGIC %md
# MAGIC ## 2. Criação Idempotente da Estrutura no Unity Catalog (Requisito 1)

# COMMAND ----------

try:
    spark.sql(f"CREATE CATALOG IF NOT EXISTS {CATALOGO}")
    print(f"Catálogo '{CATALOGO}' pronto.")
except Exception as exc:
    print(f"Aviso ao criar catálogo '{CATALOGO}' (verifique se está usando 'workspace' no Free Edition): {exc}")

for schema in ("bronze", "silver", "gold"):
    spark.sql(f"CREATE SCHEMA IF NOT EXISTS {CATALOGO}.{schema}")

spark.sql(f"CREATE VOLUME IF NOT EXISTS {CATALOGO}.bronze.landing")
spark.sql(f"CREATE VOLUME IF NOT EXISTS {CATALOGO}.bronze.checkpoints")

display(spark.sql(f"SHOW VOLUMES IN {CATALOGO}.bronze"))

# COMMAND ----------

# MAGIC %md
# MAGIC ## 3. Criação da Tabela de Logs de Execução no Databricks (`bronze.pipeline_logs`)

# COMMAND ----------

spark.sql(
    f"""
    CREATE TABLE IF NOT EXISTS {CATALOGO}.bronze.pipeline_logs (
        log_id STRING NOT NULL COMMENT 'Identificador único (UUID) do evento de log',
        run_id STRING COMMENT 'Identificador da execução do notebook ou Job Databricks',
        camada STRING NOT NULL COMMENT 'Camada do Lakehouse (SETUP, LANDING, BRONZE, SILVER, GOLD)',
        entidade STRING NOT NULL COMMENT 'Entidade processada (deputados, despesas, proposicoes, votacoes, geral)',
        acao STRING NOT NULL COMMENT 'Ação executada (TESTE_API, EXTRACAO_API, AUTOLOADER, MERGE_SILVER, DATA_QUALITY, RECONCILIACAO_GOLD)',
        status STRING NOT NULL COMMENT 'Status da operação (SUCESSO, ALERTA, ERRO)',
        registros_lidos BIGINT COMMENT 'Quantidade de registros lidos na origem',
        registros_afetados BIGINT COMMENT 'Quantidade de registros gravados ou atualizados no destino',
        detalhes STRING COMMENT 'Resumo técnico e métricas da operação',
        executado_em TIMESTAMP NOT NULL COMMENT 'Timestamp UTC do registro do evento'
    )
    USING DELTA
    COMMENT 'Tabela de auditoria e logs operacionais do pipeline Monitora Deputados'
    """
)

run_id = str(uuid.uuid4())
log_row = [
    (
        str(uuid.uuid4()),
        run_id,
        "SETUP",
        "geral",
        "TESTE_API_E_DDL",
        "SUCESSO",
        len(resultados_teste),
        1,
        f"Catálogo {CATALOGO}, schemas bronze/silver/gold, volumes landing/checkpoints e tabela pipeline_logs validados.",
        datetime.now(timezone.utc),
    )
]

schema_log = (
    "log_id STRING, run_id STRING, camada STRING, entidade STRING, acao STRING, "
    "status STRING, registros_lidos BIGINT, registros_afetados BIGINT, detalhes STRING, executado_em TIMESTAMP"
)
spark.createDataFrame(log_row, schema=schema_log).write.mode("append").saveAsTable(
    f"{CATALOGO}.bronze.pipeline_logs"
)

display(spark.sql(f"SELECT * FROM {CATALOGO}.bronze.pipeline_logs ORDER BY executado_em DESC LIMIT 5"))
