# Databricks notebook source
# MAGIC %md
# MAGIC # 🥉 01 — Ingestão Landing + Camada Bronze (Auto Loader Parametrizado)
# MAGIC
# MAGIC Este notebook único atende às **4 entidades** da API de Dados Abertos da Câmara dos Deputados (`deputados`, `despesas`, `proposicoes`, `votacoes`) sem nenhuma escolha manual de caminhos ou tabelas:
# MAGIC
# MAGIC 1. **Parametrização total (`dbutils.widgets`):** a partir de `entidade`, `catalogo`, `ano`, `mes_inicio`, `mes_fim` e `extrair`, o notebook deriva automaticamente o volume de **Landing**, o **Checkpoint isolado** e a **Tabela Bronze**.
# MAGIC 2. **Extração defensiva com trava anti-carga parcial:** percorre todas as páginas (`itens=100` via `links[rel="next"]`), aplica backoff exponencial em `HTTP 429`/`5xx` e valida `len(dados) == X-Total-Count` antes de gravar.
# MAGIC 3. **Landing idempotente estilo Hive (`ano=YYYY/mes=MM/`):** grava snapshots JSON imutáveis apenas quando o hash SHA-256 do conteúdo é novo.
# MAGIC 4. **Auto Loader (`cloudFiles`) incremental:** lê **somente arquivos novos** a partir do checkpoint salvo (nunca repete ingestões anteriores) e grava em Delta Lake com colunas de auditoria (`_ingerido_em`, `_arquivo_origem`, `_entidade`).
# MAGIC 5. **Conferência SQL + Logs no Databricks:** compara em tabela SQL `total_informado_api` vs `total_carregado_bronze` e grava o evento em `<catalogo>.bronze.pipeline_logs`.

# COMMAND ----------

import calendar
import hashlib
import json
import os
import re
import time
import uuid
from concurrent.futures import ThreadPoolExecutor, as_completed
from datetime import datetime, timezone
from pathlib import Path

import requests
from pyspark.sql import functions as F

# COMMAND ----------

# MAGIC %md
# MAGIC ## 1. Parâmetros (`dbutils.widgets`) e Validação de Segurança (Allowlist)

# COMMAND ----------

ENTIDADES_VALIDAS = ("deputados", "despesas", "proposicoes", "votacoes")
BASE_URL = "https://dadosabertos.camara.leg.br/api/v2"
HEADERS = {
    "Accept": "application/json",
    "User-Agent": "monitora-deputados-lakehouse/1.0",
}

dbutils.widgets.dropdown("entidade", "deputados", list(ENTIDADES_VALIDAS), "Entidade da API")
dbutils.widgets.text("ano", "2025", "Ano-base (YYYY)")
dbutils.widgets.text("mes_inicio", "01", "Mês inicial (01..12)")
dbutils.widgets.text("mes_fim", "03", "Mês final (01..12)")
dbutils.widgets.dropdown("extrair", "nao", ["sim", "nao"], "Extrair da API para Landing?")
dbutils.widgets.text("catalogo", "monitora_deputados", "Catálogo Unity Catalog")

ENTIDADE = dbutils.widgets.get("entidade").strip().lower()
ANO = int(dbutils.widgets.get("ano").strip())
MES_INICIO = int(dbutils.widgets.get("mes_inicio").strip())
MES_FIM = int(dbutils.widgets.get("mes_fim").strip())
EXTRAIR = dbutils.widgets.get("extrair").strip().lower()
CATALOGO = dbutils.widgets.get("catalogo").strip()

if ENTIDADE not in ENTIDADES_VALIDAS:
    raise ValueError(f"Entidade inválida: '{ENTIDADE}'. Permitidas: {ENTIDADES_VALIDAS}")
if not re.match(r"^[a-zA-Z0-9_]+$", CATALOGO):
    raise ValueError(f"Catálogo inválido: '{CATALOGO}'.")
if not (2000 <= ANO <= 2100) or not (1 <= MES_INICIO <= MES_FIM <= 12):
    raise ValueError(f"Período inválido: ano={ANO}, mes_inicio={MES_INICIO}, mes_fim={MES_FIM}.")

LANDING = f"/Volumes/{CATALOGO}/bronze/landing/camara/{ENTIDADE}"
CHECKPOINT = f"/Volumes/{CATALOGO}/bronze/checkpoints/camara/{ENTIDADE}"
TABELA_BRONZE = f"{CATALOGO}.bronze.{ENTIDADE}_raw"
TABELA_LOGS = f"{CATALOGO}.bronze.pipeline_logs"
RUN_ID = str(uuid.uuid4())

print(f"Entidade      : {ENTIDADE}")
print(f"Período       : {ANO} (meses {MES_INICIO:02d} a {MES_FIM:02d})")
print(f"Extrair API?  : {EXTRAIR}")
print(f"Landing       : {LANDING}")
print(f"Checkpoint    : {CHECKPOINT}")
print(f"Tabela Bronze : {TABELA_BRONZE}")

# COMMAND ----------

# MAGIC %md
# MAGIC ## 2. Funções Auxiliares: Log no Databricks, Cliente HTTP Resiliente e Paginação Anti-Carga Parcial

# COMMAND ----------

def registrar_log(camada: str, acao: str, status: str, lidos: int, afetados: int, detalhes: str) -> None:
    """Registra evento operacional na tabela Delta bronze.pipeline_logs."""
    schema_log = (
        "log_id STRING, run_id STRING, camada STRING, entidade STRING, acao STRING, "
        "status STRING, registros_lidos BIGINT, registros_afetados BIGINT, detalhes STRING, executado_em TIMESTAMP"
    )
    linha = [
        (
            str(uuid.uuid4()),
            RUN_ID,
            camada,
            ENTIDADE,
            acao,
            status,
            int(lidos),
            int(afetados),
            detalhes[:2000],
            datetime.now(timezone.utc),
        )
    ]
    spark.createDataFrame(linha, schema=schema_log).write.mode("append").saveAsTable(TABELA_LOGS)


def chamar_api(url: str, params: dict | None = None, tentativas: int = 5) -> requests.Response:
    """Executa GET HTTPS com backoff exponencial somente para HTTP 429 e 5xx."""
    for tentativa in range(tentativas):
        resp = requests.get(url, params=params, headers=HEADERS, timeout=60, verify=True)
        if resp.status_code == 200:
            return resp
        if resp.status_code in (429, 500, 502, 503, 504) and tentativa < tentativas - 1:
            espera = 2**tentativa
            time.sleep(espera)
            continue
        resp.raise_for_status()
    raise RuntimeError(f"Falha ao consultar API após {tentativas} tentativas: {url}")


def extrair_paginado(url: str, params: dict | None = None, contexto: str = "") -> tuple[list[dict], int, int]:
    """Percorre todas as páginas (itens=100) seguindo rel='next' e valida X-Total-Count."""
    registros: list[dict] = []
    paginas = 0
    total_header: int | None = None
    proxima_url: str | None = url
    proximos_params = dict(params or {})
    proximos_params.setdefault("itens", 100)

    while proxima_url:
        resp = chamar_api(proxima_url, params=proximos_params if paginas == 0 else None)
        paginas += 1
        if total_header is None and "X-Total-Count" in resp.headers:
            try:
                total_header = int(resp.headers["X-Total-Count"])
            except ValueError:
                total_header = None

        payload = resp.json()
        dados_pagina = payload.get("dados", [])
        registros.extend(dados_pagina)

        proxima_url = None
        for link in payload.get("links", []):
            if link.get("rel") == "next" and link.get("href"):
                href = str(link["href"]).strip()
                if href.startswith("https://"):
                    proxima_url = href
                break

    if total_header is not None and len(registros) != total_header:
        raise ValueError(
            f"Carga parcial detectada em {contexto}: X-Total-Count={total_header}, coletados={len(registros)}."
        )
    return registros, (total_header if total_header is not None else len(registros)), paginas


def salvar_snapshot_landing(ano: int, mes: int, registros: list[dict], total_api: int, paginas: int) -> bool:
    """Grava JSON imutável em ano=YYYY/mes=MM/ evitando duplicatas via hash SHA-256."""
    serializado = json.dumps(registros, sort_keys=True, ensure_ascii=False, separators=(",", ":"))
    hash12 = hashlib.sha256(serializado.encode("utf-8")).hexdigest()[:12]
    pasta = Path(LANDING) / f"ano={ano:04d}" / f"mes={mes:02d}"
    pasta.mkdir(parents=True, exist_ok=True)

    existentes = list(pasta.glob(f"*_{hash12}.json"))
    if existentes:
        print(f"  [Idempotente] Snapshot já existe para {ano}-{mes:02d} (hash={hash12}). Pulando escrita.")
        return False

    hoje = datetime.now(timezone.utc).strftime("%Y-%m-%d")
    envelope = {
        "meta": {
            "entidade": ENTIDADE,
            "ano": ano,
            "mes": mes,
            "total_informado_api": int(total_api),
            "paginas_lidas": int(paginas),
            "coletado_em_utc": datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ"),
            "hash_conteudo": hash12,
        },
        "dados": registros,
    }
    destino = pasta / f"coleta={hoje}_{hash12}.json"
    temporario = pasta / f".tmp_{hash12}.json"
    temporario.write_text(json.dumps(envelope, ensure_ascii=False), encoding="utf-8")
    os.replace(temporario, destino)
    print(f"  [Gravado] {destino} ({len(registros)} registros, {paginas} páginas).")
    return True

# COMMAND ----------

# MAGIC %md
# MAGIC ## 3. Extração da API para a Landing (Executada apenas quando `extrair="sim"`)

# COMMAND ----------

arquivos_gravados = 0
total_extraido = 0

if EXTRAIR == "sim":
    try:
        if ENTIDADE == "deputados":
            regs, total_api, pags = extrair_paginado(
                f"{BASE_URL}/deputados",
                params={"ordem": "ASC", "ordenarPor": "nome", "itens": 100},
                contexto="deputados",
            )
            if salvar_snapshot_landing(ANO, MES_INICIO, regs, total_api, pags):
                arquivos_gravados += 1
            total_extraido += len(regs)

        elif ENTIDADE == "proposicoes":
            for mes in range(MES_INICIO, MES_FIM + 1):
                ultimo_dia = calendar.monthrange(ANO, mes)[1]
                data_ini = f"{ANO:04d}-{mes:02d}-01"
                data_fim = f"{ANO:04d}-{mes:02d}-{ultimo_dia:02d}"
                regs, total_api, pags = extrair_paginado(
                    f"{BASE_URL}/proposicoes",
                    params={
                        "dataApresentacaoInicio": data_ini,
                        "dataApresentacaoFim": data_fim,
                        "siglaTipo": ["PL", "PEC", "MPV", "PLP"],
                        "itens": 100,
                    },
                    contexto=f"proposicoes {ANO}-{mes:02d}",
                )
                if salvar_snapshot_landing(ANO, mes, regs, total_api, pags):
                    arquivos_gravados += 1
                total_extraido += len(regs)
                time.sleep(0.3)

        elif ENTIDADE == "votacoes":
            for mes in range(MES_INICIO, MES_FIM + 1):
                ultimo_dia = calendar.monthrange(ANO, mes)[1]
                data_ini = f"{ANO:04d}-{mes:02d}-01"
                data_fim = f"{ANO:04d}-{mes:02d}-{ultimo_dia:02d}"
                regs, total_api, pags = extrair_paginado(
                    f"{BASE_URL}/votacoes",
                    params={"dataInicio": data_ini, "dataFim": data_fim, "itens": 100},
                    contexto=f"votacoes {ANO}-{mes:02d}",
                )
                if salvar_snapshot_landing(ANO, mes, regs, total_api, pags):
                    arquivos_gravados += 1
                total_extraido += len(regs)
                time.sleep(0.3)

        elif ENTIDADE == "despesas":
            # Obtém a lista de IDs de deputados da Silver/Bronze ou diretamente da API
            tabela_dep = f"{CATALOGO}.silver.dim_deputado"
            if spark.catalog.tableExists(tabela_dep):
                ids_deputados = [r["id_deputado"] for r in spark.table(tabela_dep).select("id_deputado").collect()]
            else:
                deps_api, _, _ = extrair_paginado(f"{BASE_URL}/deputados", params={"itens": 100}, contexto="deputados_ids")
                ids_deputados = [int(d["id"]) for d in deps_api]

            print(f"Coletando despesas CEAP para {len(ids_deputados)} deputados...")

            def coletar_despesas_deputado(dep_id: int, ano: int, mes: int) -> tuple[list[dict], int, int]:
                regs_dep, tot_dep, pags_dep = extrair_paginado(
                    f"{BASE_URL}/deputados/{dep_id}/despesas",
                    params={"ano": ano, "mes": mes, "itens": 100},
                    contexto=f"despesas dep={dep_id} {ano}-{mes:02d}",
                )
                for item in regs_dep:
                    item["idDeputado"] = dep_id
                return regs_dep, tot_dep, pags_dep

            for mes in range(MES_INICIO, MES_FIM + 1):
                regs_mes: list[dict] = []
                total_api_mes = 0
                paginas_mes = 0
                with ThreadPoolExecutor(max_workers=5) as pool:
                    futuros = [pool.submit(coletar_despesas_deputado, dep_id, ANO, mes) for dep_id in ids_deputados]
                    for fut in as_completed(futuros):
                        r_dep, t_dep, p_dep = fut.result()
                        regs_mes.extend(r_dep)
                        total_api_mes += t_dep
                        paginas_mes += p_dep

                if len(regs_mes) != total_api_mes:
                    raise ValueError(
                        f"Divergência de despesas em {ANO}-{mes:02d}: esperado={total_api_mes}, coletado={len(regs_mes)}."
                    )
                if salvar_snapshot_landing(ANO, mes, regs_mes, total_api_mes, paginas_mes):
                    arquivos_gravados += 1
                total_extraido += len(regs_mes)

        registrar_log(
            "LANDING",
            "EXTRACAO_API",
            "SUCESSO",
            total_extraido,
            arquivos_gravados,
            f"Período {ANO} ({MES_INICIO:02d}..{MES_FIM:02d}). Novos snapshots gravados: {arquivos_gravados}.",
        )
    except Exception as exc:
        registrar_log("LANDING", "EXTRACAO_API", "ERRO", total_extraido, arquivos_gravados, str(exc))
        raise
else:
    print("Parâmetro extrair='nao': pulando chamada à API. Auto Loader processará apenas novos arquivos da Landing.")
    registrar_log("LANDING", "EXTRACAO_API", "SUCESSO", 0, 0, "Extração pulada (extrair=nao); modo incremental.")

# COMMAND ----------

# MAGIC %md
# MAGIC ## 4. Ingestão Incremental na Camada Bronze com Auto Loader (`cloudFiles`)
# MAGIC
# MAGIC O Auto Loader mantém memória transacional em `CHECKPOINT`. Se nenhum arquivo novo chegou na Landing, esta etapa lê **0 arquivos** e encerra com sucesso em segundos.

# COMMAND ----------

antes_bronze = spark.table(TABELA_BRONZE).count() if spark.catalog.tableExists(TABELA_BRONZE) else 0

query = (
    spark.readStream.format("cloudFiles")
    .option("cloudFiles.format", "json")
    .option("multiLine", "true")
    .option("cloudFiles.inferColumnTypes", "true")
    .option("cloudFiles.schemaLocation", f"{CHECKPOINT}/_schema")
    .option("cloudFiles.schemaEvolutionMode", "addNewColumns")
    .option("cloudFiles.partitionColumns", "ano,mes")
    .load(LANDING)
    .withColumn("_ingerido_em", F.current_timestamp())
    .withColumn("_arquivo_origem", F.col("_metadata.file_path"))
    .withColumn("_entidade", F.lit(ENTIDADE))
    .writeStream.option("checkpointLocation", CHECKPOINT)
    .option("mergeSchema", "true")
    .trigger(availableNow=True)
    .toTable(TABELA_BRONZE)
)
query.awaitTermination()

depois_bronze = spark.table(TABELA_BRONZE).count()
novos_arquivos_lidos = depois_bronze - antes_bronze

registrar_log(
    "BRONZE",
    "AUTOLOADER",
    "SUCESSO",
    novos_arquivos_lidos,
    novos_arquivos_lidos,
    f"Tabela {TABELA_BRONZE}: antes={antes_bronze}, depois={depois_bronze}, novos_lotes={novos_arquivos_lidos}.",
)
print(f"Auto Loader concluído em {TABELA_BRONZE} | Novos lotes ingeridos nesta execução: {novos_arquivos_lidos}")

# COMMAND ----------

# MAGIC %md
# MAGIC ## 5. Conferência Obrigatória em Tabela SQL: API vs Bronze (Requisito 2)

# COMMAND ----------

df_conf = spark.sql(
    f"""
    SELECT
        _entidade AS entidade,
        CAST(meta.ano AS INT) AS ano,
        CAST(meta.mes AS INT) AS mes,
        CAST(meta.total_informado_api AS BIGINT) AS total_informado_api,
        CAST(size(dados) AS BIGINT) AS total_carregado_bronze,
        (CAST(meta.total_informado_api AS BIGINT) = CAST(size(dados) AS BIGINT)) AS conferencia_ok,
        meta.hash_conteudo AS hash_snapshot,
        _ingerido_em
    FROM {TABELA_BRONZE}
    ORDER BY ano, mes, _ingerido_em DESC
    """
)
display(df_conf)

divergencias = df_conf.filter("NOT conferencia_ok").count()
if divergencias > 0:
    registrar_log("BRONZE", "CONFERENCIA_API_BRONZE", "ERRO", df_conf.count(), divergencias, "Divergência entre API e Bronze!")
    raise RuntimeError(f"Conferência falhou: {divergencias} lote(s) com divergência entre API e Bronze!")

registrar_log("BRONZE", "CONFERENCIA_API_BRONZE", "SUCESSO", df_conf.count(), 0, "100% dos lotes conferidos (API == Bronze).")
