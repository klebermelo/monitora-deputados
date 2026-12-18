# Databricks notebook source
# MAGIC %md
# MAGIC # 🥈 02 — Camada Silver: Contrato Explícito, Data Quality Real e MERGE Idempotente
# MAGIC
# MAGIC Este notebook transforma os lotes brutos da camada **Bronze** nas 4 tabelas governadas da camada **Silver**:
# MAGIC - `silver.dim_deputado` (Dimensão Parlamentar)
# MAGIC - `silver.fato_despesas` (Fato Financeira — Cota Parlamentar CEAP)
# MAGIC - `silver.fato_proposicoes` (Fato Legislativa — PL, PEC, MPV, PLP)
# MAGIC - `silver.fato_votacoes` (Fato Deliberativa — Plenário e Comissões)
# MAGIC
# MAGIC ### Decisão de Escopo Explícita (Requisito 4)
# MAGIC - A Silver mantém **100% dos registros válidos** das 4 entidades, preservando inclusive **estornos/bilhetes aéreos com `valor_liquido < 0`** na CEAP (dado real e legítimo da prestação de contas da Câmara) e fornecedores sem CNPJ (comum em serviços internacionais), marcando-os com `dq_flag_alerta = true` e `dq_motivos_alerta` para total transparência analítica.
# MAGIC - O `MERGE INTO` compara `hash_registro` e `coleta_em`: reprocessar os mesmos dados resulta em **exatamente 0 linhas afetadas** no 2º `MERGE`.

# COMMAND ----------

import re
import uuid
from datetime import datetime, timezone

from pyspark.sql import DataFrame, Window
from pyspark.sql import functions as F

# COMMAND ----------

# MAGIC %md
# MAGIC ## 1. Parâmetros (`dbutils.widgets`) e Validação Segura

# COMMAND ----------

ENTIDADES_VALIDAS = ("deputados", "despesas", "proposicoes", "votacoes")
UFS_BRASIL = [
    "AC", "AL", "AP", "AM", "BA", "CE", "DF", "ES", "GO", "MA", "MT", "MS", "MG",
    "PA", "PB", "PR", "PE", "PI", "RJ", "RN", "RS", "RO", "RR", "SC", "SP", "SE", "TO",
]

dbutils.widgets.dropdown("entidade", "deputados", list(ENTIDADES_VALIDAS), "Entidade Silver")
dbutils.widgets.text("catalogo", "monitora_deputados", "Catálogo Unity Catalog")

ENTIDADE = dbutils.widgets.get("entidade").strip().lower()
CATALOGO = dbutils.widgets.get("catalogo").strip()

if ENTIDADE not in ENTIDADES_VALIDAS:
    raise ValueError(f"Entidade inválida: '{ENTIDADE}'.")
if not re.match(r"^[a-zA-Z0-9_]+$", CATALOGO):
    raise ValueError(f"Catálogo inválido: '{CATALOGO}'.")

TABELA_BRONZE = f"{CATALOGO}.bronze.{ENTIDADE}_raw"
TABELA_LOGS = f"{CATALOGO}.bronze.pipeline_logs"
MAPA_SILVER = {
    "deputados": f"{CATALOGO}.silver.dim_deputado",
    "despesas": f"{CATALOGO}.silver.fato_despesas",
    "proposicoes": f"{CATALOGO}.silver.fato_proposicoes",
    "votacoes": f"{CATALOGO}.silver.fato_votacoes",
}
CHAVE_PK = {
    "deputados": "id_deputado",
    "despesas": "chave_despesa",
    "proposicoes": "id_proposicao",
    "votacoes": "id_votacao",
}
TABELA_SILVER = MAPA_SILVER[ENTIDADE]
PK_COL = CHAVE_PK[ENTIDADE]
RUN_ID = str(uuid.uuid4())

print(f"Entidade      : {ENTIDADE}")
print(f"Origem Bronze : {TABELA_BRONZE}")
print(f"Destino Silver: {TABELA_SILVER} (PK: {PK_COL})")

# COMMAND ----------

# MAGIC %md
# MAGIC ## 2. Helper de Log e Criação do Contrato Explícito (`CREATE TABLE IF NOT EXISTS` + `COMMENT`)

# COMMAND ----------

def registrar_log(acao: str, status: str, lidos: int, afetados: int, detalhes: str) -> None:
    schema_log = (
        "log_id STRING, run_id STRING, camada STRING, entidade STRING, acao STRING, "
        "status STRING, registros_lidos BIGINT, registros_afetados BIGINT, detalhes STRING, executado_em TIMESTAMP"
    )
    linha = [
        (
            str(uuid.uuid4()),
            RUN_ID,
            "SILVER",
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


def campo_opcional(df_struct: DataFrame, col_struct: str, campo: str, tipo: str = "string"):
    """Acessa campo opcional dentro de struct evitando UNRESOLVED_COLUMN quando ausente no JSON."""
    nomes = df_struct.schema[col_struct].dataType.fieldNames()
    if campo in nomes:
        return F.col(f"{col_struct}.{campo}").cast(tipo)
    return F.lit(None).cast(tipo)


def criar_tabela_silver() -> None:
    if ENTIDADE == "deputados":
        spark.sql(
            f"""
            CREATE TABLE IF NOT EXISTS {TABELA_SILVER} (
                id_deputado BIGINT NOT NULL COMMENT 'Identificador único do deputado na Câmara (PK)',
                nome STRING NOT NULL COMMENT 'Nome parlamentar do deputado',
                sigla_partido STRING COMMENT 'Sigla do partido político (N/I quando ausente)',
                sigla_uf STRING COMMENT 'Unidade Federativa representada pelo deputado',
                id_legislatura INT COMMENT 'Número da legislatura vigente',
                email STRING COMMENT 'Endereço de e-mail institucional do parlamentar',
                url_foto STRING COMMENT 'URL oficial da foto do parlamentar',
                ano INT COMMENT 'Ano do snapshot coletado',
                mes INT COMMENT 'Mês do snapshot coletado',
                coleta_em TIMESTAMP NOT NULL COMMENT 'Timestamp UTC da coleta na API',
                hash_registro STRING NOT NULL COMMENT 'Hash SHA-256 das colunas de negócio para MERGE idempotente',
                dq_flag_alerta BOOLEAN NOT NULL COMMENT 'Indica se o registro acionou alguma regra de Data Quality não bloqueante',
                dq_motivos_alerta STRING COMMENT 'Descrição das regras de Data Quality acionadas',
                _arquivo_origem STRING COMMENT 'Arquivo JSON na Landing que originou o registro',
                _ingerido_em TIMESTAMP COMMENT 'Timestamp UTC da ingestão na Bronze',
                _processado_silver_em TIMESTAMP NOT NULL COMMENT 'Timestamp UTC do processamento na Silver',
                CONSTRAINT pk_dim_deputado PRIMARY KEY (id_deputado)
            )
            USING DELTA
            TBLPROPERTIES ('delta.enableChangeDataFeed' = 'true')
            COMMENT 'Dimensão de Deputados Federais (Câmara dos Deputados)'
            """
        )
    elif ENTIDADE == "despesas":
        spark.sql(
            f"""
            CREATE TABLE IF NOT EXISTS {TABELA_SILVER} (
                chave_despesa STRING NOT NULL COMMENT 'Chave primária determinística SHA-256 do item de despesa CEAP (PK)',
                id_deputado BIGINT NOT NULL COMMENT 'Identificador do deputado responsável pela despesa (FK dim_deputado)',
                ano INT NOT NULL COMMENT 'Ano de competência da despesa',
                mes INT NOT NULL COMMENT 'Mês de competência da despesa (1 a 12)',
                tipo_despesa STRING COMMENT 'Categoria oficial da despesa na Cota Parlamentar (CEAP)',
                cod_documento BIGINT COMMENT 'Código interno do documento fiscal na Câmara',
                num_documento STRING COMMENT 'Número da nota fiscal ou recibo',
                cod_lote BIGINT COMMENT 'Código do lote de reembolso',
                parcela INT COMMENT 'Número da parcela do documento',
                data_documento DATE COMMENT 'Data de emissão do documento fiscal',
                nome_fornecedor STRING COMMENT 'Razão social ou nome do fornecedor',
                cnpj_cpf_fornecedor STRING COMMENT 'CNPJ ou CPF do fornecedor normalizado (apenas dígitos)',
                valor_documento DECIMAL(18, 2) COMMENT 'Valor bruto do documento fiscal em reais',
                valor_glosa DECIMAL(18, 2) COMMENT 'Valor glosado (não reembolsado) em reais',
                valor_liquido DECIMAL(18, 2) COMMENT 'Valor líquido reembolsado pela CEAP (negativo indica estorno legítimo)',
                url_documento STRING COMMENT 'URL do comprovante fiscal digitalizado quando disponível',
                coleta_em TIMESTAMP NOT NULL COMMENT 'Timestamp UTC da coleta na API',
                hash_registro STRING NOT NULL COMMENT 'Hash SHA-256 das colunas de negócio para MERGE idempotente',
                dq_flag_alerta BOOLEAN NOT NULL COMMENT 'Indica se o registro acionou alerta de Data Quality (ex.: estorno negativo ou CNPJ ausente)',
                dq_motivos_alerta STRING COMMENT 'Lista das regras de Data Quality acionadas',
                _arquivo_origem STRING COMMENT 'Arquivo JSON na Landing que originou o registro',
                _ingerido_em TIMESTAMP COMMENT 'Timestamp UTC da ingestão na Bronze',
                _processado_silver_em TIMESTAMP NOT NULL COMMENT 'Timestamp UTC do processamento na Silver',
                CONSTRAINT pk_fato_despesas PRIMARY KEY (chave_despesa)
            )
            USING DELTA
            CLUSTER BY (ano, mes)
            TBLPROPERTIES ('delta.enableChangeDataFeed' = 'true')
            COMMENT 'Fato de despesas da Cota para o Exercício da Atividade Parlamentar (CEAP)'
            """
        )
    elif ENTIDADE == "proposicoes":
        spark.sql(
            f"""
            CREATE TABLE IF NOT EXISTS {TABELA_SILVER} (
                id_proposicao BIGINT NOT NULL COMMENT 'Identificador único da proposição legislativa (PK)',
                sigla_tipo STRING COMMENT 'Tipo da proposição (PL, PEC, MPV, PLP)',
                numero INT COMMENT 'Número oficial da proposição',
                ano INT NOT NULL COMMENT 'Ano da proposição',
                mes INT NOT NULL COMMENT 'Mês do lote de apresentação',
                ementa STRING COMMENT 'Resumo oficial (ementa) da proposição',
                uri_proposicao STRING COMMENT 'URI oficial na API da Câmara',
                coleta_em TIMESTAMP NOT NULL COMMENT 'Timestamp UTC da coleta na API',
                hash_registro STRING NOT NULL COMMENT 'Hash SHA-256 das colunas de negócio para MERGE idempotente',
                dq_flag_alerta BOOLEAN NOT NULL COMMENT 'Indica se o registro acionou alerta de Data Quality',
                dq_motivos_alerta STRING COMMENT 'Lista das regras de Data Quality acionadas',
                _arquivo_origem STRING COMMENT 'Arquivo JSON na Landing que originou o registro',
                _ingerido_em TIMESTAMP COMMENT 'Timestamp UTC da ingestão na Bronze',
                _processado_silver_em TIMESTAMP NOT NULL COMMENT 'Timestamp UTC do processamento na Silver',
                CONSTRAINT pk_fato_proposicoes PRIMARY KEY (id_proposicao)
            )
            USING DELTA
            CLUSTER BY (ano, mes)
            TBLPROPERTIES ('delta.enableChangeDataFeed' = 'true')
            COMMENT 'Fato de proposições legislativas apresentadas na Câmara dos Deputados'
            """
        )
    elif ENTIDADE == "votacoes":
        spark.sql(
            f"""
            CREATE TABLE IF NOT EXISTS {TABELA_SILVER} (
                id_votacao STRING NOT NULL COMMENT 'Identificador único da votação (PK)',
                data_votacao DATE COMMENT 'Data da votação em plenário ou comissão',
                data_hora_registro TIMESTAMP COMMENT 'Data e hora do registro oficial da votação',
                ano INT NOT NULL COMMENT 'Ano da votação',
                mes INT NOT NULL COMMENT 'Mês da votação (1 a 12)',
                sigla_orgao STRING COMMENT 'Sigla do órgão deliberativo (PLEN, CCJC, etc.)',
                descricao STRING COMMENT 'Descrição resumida do resultado da votação',
                aprovacao INT COMMENT 'Indicador de aprovação (1=Aprovada, 0=Rejeitada, NULL=Sem deliberação conclusiva)',
                coleta_em TIMESTAMP NOT NULL COMMENT 'Timestamp UTC da coleta na API',
                hash_registro STRING NOT NULL COMMENT 'Hash SHA-256 das colunas de negócio para MERGE idempotente',
                dq_flag_alerta BOOLEAN NOT NULL COMMENT 'Indica se o registro acionou alerta de Data Quality',
                dq_motivos_alerta STRING COMMENT 'Lista das regras de Data Quality acionadas',
                _arquivo_origem STRING COMMENT 'Arquivo JSON na Landing que originou o registro',
                _ingerido_em TIMESTAMP COMMENT 'Timestamp UTC da ingestão na Bronze',
                _processado_silver_em TIMESTAMP NOT NULL COMMENT 'Timestamp UTC do processamento na Silver',
                CONSTRAINT pk_fato_votacoes PRIMARY KEY (id_votacao)
            )
            USING DELTA
            CLUSTER BY (ano, mes)
            TBLPROPERTIES ('delta.enableChangeDataFeed' = 'true')
            COMMENT 'Fato de votações registradas em plenário e comissões da Câmara'
            """
        )


criar_tabela_silver()

# COMMAND ----------

# MAGIC %md
# MAGIC ## 3. Transformação, Limpeza, Data Quality (5 Regras Reais) e Deduplicação

# COMMAND ----------

df_bronze_explodido = (
    spark.table(TABELA_BRONZE)
    .select(
        F.explode("dados").alias("d"),
        F.to_timestamp(F.col("meta.coletado_em_utc")).alias("coleta_em"),
        F.col("meta.ano").cast("int").alias("meta_ano"),
        F.col("meta.mes").cast("int").alias("meta_mes"),
        F.col("_arquivo_origem"),
        F.col("_ingerido_em"),
    )
)

total_bronze_bruto = df_bronze_explodido.count()
print(f"Total de registros explodidos da Bronze ({TABELA_BRONZE}): {total_bronze_bruto}")

if ENTIDADE == "deputados":
    df_prep = df_bronze_explodido.select(
        campo_opcional(df_bronze_explodido, "d", "id", "bigint").alias("id_deputado"),
        F.trim(campo_opcional(df_bronze_explodido, "d", "nome")).alias("nome"),
        F.coalesce(F.nullif(F.trim(campo_opcional(df_bronze_explodido, "d", "siglaPartido")), F.lit("")), F.lit("N/I")).alias("sigla_partido"),
        F.upper(F.trim(campo_opcional(df_bronze_explodido, "d", "siglaUf"))).alias("sigla_uf"),
        campo_opcional(df_bronze_explodido, "d", "idLegislatura", "int").alias("id_legislatura"),
        F.trim(campo_opcional(df_bronze_explodido, "d", "email")).alias("email"),
        F.trim(campo_opcional(df_bronze_explodido, "d", "urlFoto")).alias("url_foto"),
        F.col("meta_ano").alias("ano"),
        F.col("meta_mes").alias("mes"),
        F.col("coleta_em"),
        F.col("_arquivo_origem"),
        F.col("_ingerido_em"),
    )
    df_dq = df_prep.withColumn(
        "_alertas",
        F.array_compact(
            F.array(
                F.when(~F.col("sigla_uf").isin(UFS_BRASIL), F.lit("DQ-4: sigla_uf fora das 27 UFs")),
                F.when(F.col("sigla_partido") == "N/I", F.lit("DQ-4: sigla_partido ausente")),
            )
        ),
    )
    cols_hash = ["id_deputado", "nome", "sigla_partido", "sigla_uf", "id_legislatura", "email", "url_foto"]

elif ENTIDADE == "despesas":
    df_prep = df_bronze_explodido.select(
        campo_opcional(df_bronze_explodido, "d", "idDeputado", "bigint").alias("id_deputado"),
        F.coalesce(campo_opcional(df_bronze_explodido, "d", "ano", "int"), F.col("meta_ano")).alias("ano"),
        F.coalesce(campo_opcional(df_bronze_explodido, "d", "mes", "int"), F.col("meta_mes")).alias("mes"),
        F.trim(campo_opcional(df_bronze_explodido, "d", "tipoDespesa")).alias("tipo_despesa"),
        campo_opcional(df_bronze_explodido, "d", "codDocumento", "bigint").alias("cod_documento"),
        F.trim(campo_opcional(df_bronze_explodido, "d", "numDocumento")).alias("num_documento"),
        campo_opcional(df_bronze_explodido, "d", "codLote", "bigint").alias("cod_lote"),
        campo_opcional(df_bronze_explodido, "d", "parcela", "int").alias("parcela"),
        F.to_date(F.substring(campo_opcional(df_bronze_explodido, "d", "dataDocumento"), 1, 10)).alias("data_documento"),
        F.coalesce(F.nullif(F.trim(campo_opcional(df_bronze_explodido, "d", "nomeFornecedor")), F.lit("")), F.lit("NÃO INFORMADO")).alias("nome_fornecedor"),
        F.nullif(F.regexp_replace(F.coalesce(campo_opcional(df_bronze_explodido, "d", "cnpjCpfFornecedor"), F.lit("")), r"\D", ""), F.lit("")).alias("cnpj_cpf_fornecedor"),
        campo_opcional(df_bronze_explodido, "d", "valorDocumento", "decimal(18,2)").alias("valor_documento"),
        campo_opcional(df_bronze_explodido, "d", "valorGlosa", "decimal(18,2)").alias("valor_glosa"),
        campo_opcional(df_bronze_explodido, "d", "valorLiquido", "decimal(18,2)").alias("valor_liquido"),
        F.trim(campo_opcional(df_bronze_explodido, "d", "urlDocumento")).alias("url_documento"),
        F.col("coleta_em"),
        F.col("_arquivo_origem"),
        F.col("_ingerido_em"),
    ).withColumn(
        "chave_despesa",
        F.sha2(
            F.concat_ws(
                "|",
                F.coalesce(F.col("id_deputado").cast("string"), F.lit("")),
                F.coalesce(F.col("ano").cast("string"), F.lit("")),
                F.coalesce(F.col("mes").cast("string"), F.lit("")),
                F.coalesce(F.col("cod_documento").cast("string"), F.lit("")),
                F.coalesce(F.col("num_documento"), F.lit("")),
                F.coalesce(F.col("cod_lote").cast("string"), F.lit("")),
                F.coalesce(F.col("parcela").cast("string"), F.lit("")),
                F.coalesce(F.col("tipo_despesa"), F.lit("")),
                F.coalesce(F.col("valor_liquido").cast("string"), F.lit("")),
            ),
            256,
        ),
    )
    df_dq = df_prep.withColumn(
        "_alertas",
        F.array_compact(
            F.array(
                F.when(F.col("valor_liquido") < 0, F.lit("DQ-3: estorno/valor_liquido negativo (dado legítimo CEAP)")),
                F.when(F.col("valor_glosa") < 0, F.lit("DQ-3: valor_glosa negativo")),
                F.when(F.col("data_documento") > F.current_date(), F.lit("DQ-5: data_documento no futuro")),
                F.when(F.col("cnpj_cpf_fornecedor").isNull(), F.lit("DQ-5: cnpj_cpf_fornecedor ausente")),
            )
        ),
    )
    cols_hash = [
        "id_deputado", "ano", "mes", "tipo_despesa", "cod_documento", "num_documento",
        "data_documento", "nome_fornecedor", "cnpj_cpf_fornecedor", "valor_documento",
        "valor_glosa", "valor_liquido",
    ]

elif ENTIDADE == "proposicoes":
    df_prep = df_bronze_explodido.select(
        campo_opcional(df_bronze_explodido, "d", "id", "bigint").alias("id_proposicao"),
        F.trim(campo_opcional(df_bronze_explodido, "d", "siglaTipo")).alias("sigla_tipo"),
        campo_opcional(df_bronze_explodido, "d", "numero", "int").alias("numero"),
        F.coalesce(campo_opcional(df_bronze_explodido, "d", "ano", "int"), F.col("meta_ano")).alias("ano"),
        F.col("meta_mes").alias("mes"),
        F.trim(campo_opcional(df_bronze_explodido, "d", "ementa")).alias("ementa"),
        F.trim(campo_opcional(df_bronze_explodido, "d", "uri")).alias("uri_proposicao"),
        F.col("coleta_em"),
        F.col("_arquivo_origem"),
        F.col("_ingerido_em"),
    )
    df_dq = df_prep.withColumn(
        "_alertas",
        F.array_compact(
            F.array(
                F.when(F.col("ementa").isNull() | (F.trim(F.col("ementa")) == ""), F.lit("DQ-5: ementa ausente")),
            )
        ),
    )
    cols_hash = ["id_proposicao", "sigla_tipo", "numero", "ano", "ementa", "uri_proposicao"]

else:  # votacoes
    df_prep = df_bronze_explodido.select(
        F.trim(campo_opcional(df_bronze_explodido, "d", "id")).alias("id_votacao"),
        F.to_date(F.substring(campo_opcional(df_bronze_explodido, "d", "data"), 1, 10)).alias("data_votacao"),
        F.to_timestamp(campo_opcional(df_bronze_explodido, "d", "dataHoraRegistro")).alias("data_hora_registro"),
        F.col("meta_ano").alias("ano"),
        F.col("meta_mes").alias("mes"),
        F.trim(campo_opcional(df_bronze_explodido, "d", "siglaOrgao")).alias("sigla_orgao"),
        F.trim(campo_opcional(df_bronze_explodido, "d", "descricao")).alias("descricao"),
        campo_opcional(df_bronze_explodido, "d", "aprovacao", "int").alias("aprovacao"),
        F.col("coleta_em"),
        F.col("_arquivo_origem"),
        F.col("_ingerido_em"),
    )
    df_dq = df_prep.withColumn(
        "_alertas",
        F.array_compact(
            F.array(
                F.when(F.col("data_votacao") > F.current_date(), F.lit("DQ-5: data_votacao no futuro")),
                F.when(F.col("descricao").isNull(), F.lit("DQ-5: descricao ausente")),
            )
        ),
    )
    cols_hash = ["id_votacao", "data_votacao", "sigla_orgao", "descricao", "aprovacao"]

# Finaliza colunas de DQ, hash_registro e deduplicação
df_com_dq = (
    df_dq.withColumn("dq_flag_alerta", F.size("_alertas") > 0)
    .withColumn("dq_motivos_alerta", F.when(F.size("_alertas") > 0, F.concat_ws("; ", "_alertas")))
    .drop("_alertas")
    .withColumn("hash_registro", F.sha2(F.concat_ws("||", *[F.coalesce(F.col(c).cast("string"), F.lit("")) for c in cols_hash]), 256))
    .withColumn("_processado_silver_em", F.current_timestamp())
)

janela = Window.partitionBy(PK_COL).orderBy(
    F.col("coleta_em").desc(),
    F.col("_ingerido_em").desc(),
    F.col("_arquivo_origem").desc(),
)
df_dedup = df_com_dq.withColumn("_rn", F.row_number().over(janela)).filter("_rn = 1").drop("_rn")

total_dedup = df_dedup.count()
duplicatas_removidas = total_bronze_bruto - total_dedup

# Regras bloqueantes DQ-1 e DQ-2
chaves_nulas = df_dedup.filter(F.col(PK_COL).isNull() | (F.trim(F.col(PK_COL).cast("string")) == "")).count()
if chaves_nulas > 0:
    registrar_log("DATA_QUALITY", "ERRO", total_dedup, chaves_nulas, f"DQ-1 violada: {chaves_nulas} chaves nulas.")
    raise ValueError(f"DQ-1 violada em {ENTIDADE}: {chaves_nulas} registro(s) com chave primária nula/vazia.")

if ENTIDADE == "despesas":
    deps_invalidos = df_dedup.filter(F.col("id_deputado").isNull() | (F.col("id_deputado") <= 0)).count()
    if deps_invalidos > 0:
        registrar_log("DATA_QUALITY", "ERRO", total_dedup, deps_invalidos, f"DQ-2 violada: {deps_invalidos} id_deputado inválidos.")
        raise ValueError(f"DQ-2 violada em despesas: {deps_invalidos} registro(s) com id_deputado inválido.")

alertas_dq = df_dedup.filter("dq_flag_alerta = true").count()
print(f"Resumo DQ ({ENTIDADE}): bronze={total_bronze_bruto} | dedup={total_dedup} | duplicatas_removidas={duplicatas_removidas} | alertas_dq={alertas_dq}")
registrar_log(
    "DATA_QUALITY",
    "SUCESSO",
    total_bronze_bruto,
    alertas_dq,
    f"DQ-1/DQ-2 OK. Duplicatas removidas={duplicatas_removidas}. Registros com alerta não bloqueante={alertas_dq}.",
)

# COMMAND ----------

# MAGIC %md
# MAGIC ## 4. MERGE Idempotente (2º MERGE = 0 Linhas Afetadas) e Conferência SQL Silver vs Bronze

# COMMAND ----------

df_dedup.createOrReplaceTempView("staging_silver")

df_metricas_merge = spark.sql(
    f"""
    MERGE INTO {TABELA_SILVER} AS t
    USING staging_silver AS s
    ON t.{PK_COL} = s.{PK_COL}
    WHEN MATCHED AND s.hash_registro <> t.hash_registro AND s.coleta_em >= t.coleta_em THEN
        UPDATE SET *
    WHEN NOT MATCHED THEN
        INSERT *
    """
)
display(df_metricas_merge)

metricas = df_metricas_merge.collect()[0].asDict()
afetadas = int(metricas.get("num_affected_rows", 0))
inseridas = int(metricas.get("num_inserted_rows", 0))
atualizadas = int(metricas.get("num_updated_rows", 0))

registrar_log(
    "MERGE_SILVER",
    "SUCESSO",
    total_dedup,
    afetadas,
    f"Tabela {TABELA_SILVER}: affected={afetadas}, inserted={inseridas}, updated={atualizadas}.",
)

# Conferência SQL Silver vs Bronze
df_conf_silver = spark.sql(
    f"""
    SELECT
        '{ENTIDADE}' AS entidade,
        CAST({total_bronze_bruto} AS BIGINT) AS registros_bronze,
        CAST({duplicatas_removidas} AS BIGINT) AS duplicatas_removidas,
        COUNT(*) AS linhas_na_silver,
        COUNT(DISTINCT {PK_COL}) AS chaves_distintas_silver,
        SUM(CASE WHEN dq_flag_alerta THEN 1 ELSE 0 END) AS registros_com_alerta_dq,
        (COUNT(*) = COUNT(DISTINCT {PK_COL}) AND COUNT(*) >= {total_dedup}) AS conferencia_ok
    FROM {TABELA_SILVER}
    """
)
display(df_conf_silver)
