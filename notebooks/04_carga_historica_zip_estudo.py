# Databricks notebook source
# MAGIC %md
# MAGIC # 📦 04 — Carga Histórica Rápida via Arquivos `.zip` Oficiais da Câmara (Fins de Estudo)
# MAGIC
# MAGIC > **⚠️ Aviso de Governança (Fins de Estudo):** este notebook é um utilitário de **bootstrap histórico** criado exclusivamente para popular rapidamente os anos de **2025 e 2026** da Cota Parlamentar (CEAP) na camada **Landing** usando os arquivos consolidados oficiais publicados pela própria Câmara dos Deputados (`https://www.camara.leg.br/cotas/Ano-YYYY.json.zip`).
# MAGIC >
# MAGIC > - Os arquivos `.zip` são baixados em uma **área temporária (`/tmp/camara_zip_estudo`)** e **excluídos automaticamente** ao final da execução (`finally: shutil.rmtree(...)`);
# MAGIC > - Os dados são gravados na Landing no **exato mesmo formato de envelope JSON** (`ano=YYYY/mes=MM/coleta=...json`), permitindo que o **Auto Loader** na Bronze, o **MERGE** na Silver e a **Gold** processem tudo sem nenhuma alteração;
# MAGIC > - **Fluxo oficial em produção:** o Job agendado (`pipeline_monitora_deputados`) continua utilizando **oficialmente a leitura incremental via API REST v2** de hora em hora durante o horário comercial.

# COMMAND ----------

import hashlib
import json
import os
import re
import shutil
import uuid
import zipfile
from collections import defaultdict
from datetime import datetime, timezone
from pathlib import Path

import requests

dbutils.widgets.text("catalogo", "monitora_deputados", "Catálogo Unity Catalog")
dbutils.widgets.text("anos", "2025,2026", "Anos para carga histórica (ex.: 2025,2026)")

CATALOGO = dbutils.widgets.get("catalogo").strip()
ANOS = [int(a.strip()) for a in dbutils.widgets.get("anos").split(",") if a.strip()]

if not re.match(r"^[a-zA-Z0-9_]+$", CATALOGO):
    raise ValueError(f"Catálogo inválido: '{CATALOGO}'.")

LANDING_DESPESAS = f"/Volumes/{CATALOGO}/bronze/landing/camara/despesas"
TABELA_LOGS = f"{CATALOGO}.bronze.pipeline_logs"
TMP_DIR = Path("/tmp/camara_zip_estudo")
RUN_ID = str(uuid.uuid4())

print(f"Catálogo: {CATALOGO} | Anos: {ANOS} | Área temporária: {TMP_DIR}")

# COMMAND ----------

def registrar_log(status: str, lidos: int, afetados: int, detalhes: str) -> None:
    schema_log = (
        "log_id STRING, run_id STRING, camada STRING, entidade STRING, acao STRING, "
        "status STRING, registros_lidos BIGINT, registros_afetados BIGINT, detalhes STRING, executado_em TIMESTAMP"
    )
    linha = [
        (
            str(uuid.uuid4()),
            RUN_ID,
            "LANDING",
            "despesas",
            "CARGA_HISTORICA_ZIP_ESTUDO",
            status,
            int(lidos),
            int(afetados),
            detalhes[:2000],
            datetime.now(timezone.utc),
        )
    ]
    spark.createDataFrame(linha, schema=schema_log).write.mode("append").saveAsTable(TABELA_LOGS)


def salvar_snapshot_mes(ano: int, mes: int, registros: list[dict]) -> bool:
    serializado = json.dumps(registros, sort_keys=True, ensure_ascii=False, separators=(",", ":"))
    hash12 = hashlib.sha256(serializado.encode("utf-8")).hexdigest()[:12]
    pasta = Path(LANDING_DESPESAS) / f"ano={ano:04d}" / f"mes={mes:02d}"
    pasta.mkdir(parents=True, exist_ok=True)
    if list(pasta.glob(f"*_{hash12}.json")):
        return False

    hoje = datetime.now(timezone.utc).strftime("%Y-%m-%d")
    envelope = {
        "meta": {
            "entidade": "despesas",
            "ano": ano,
            "mes": mes,
            "total_informado_api": len(registros),
            "paginas_lidas": 1,
            "coletado_em_utc": datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ"),
            "hash_conteudo": hash12,
            "origem_carga": "zip_oficial_estudo",
        },
        "dados": registros,
    }
    destino = pasta / f"coleta={hoje}_{hash12}.json"
    temporario = pasta / f".tmp_{hash12}.json"
    temporario.write_text(json.dumps(envelope, ensure_ascii=False), encoding="utf-8")
    os.replace(temporario, destino)
    return True


total_registros = 0
novos_arquivos = 0

try:
    TMP_DIR.mkdir(parents=True, exist_ok=True)
    for ano in ANOS:
        url = f"https://www.camara.leg.br/cotas/Ano-{ano}.json.zip"
        zip_path = TMP_DIR / f"Ano-{ano}.json.zip"
        print(f"Baixando {url} para área temporária...")
        resp = requests.get(url, timeout=180, verify=True)
        resp.raise_for_status()
        zip_path.write_bytes(resp.content)

        with zipfile.ZipFile(zip_path, "r") as zf:
            nomes_json = [n for n in zf.namelist() if n.endswith(".json")]
            if not nomes_json:
                raise RuntimeError(f"Nenhum arquivo JSON encontrado dentro de {zip_path.name}")
            conteudo = json.loads(zf.read(nomes_json[0]).decode("utf-8"))

        dados_brutos = conteudo.get("dados", []) if isinstance(conteudo, dict) else conteudo
        por_mes: dict[int, list[dict]] = defaultdict(list)

        for item in dados_brutos:
            mes_item = int(item.get("mes") or 1)
            # Mapeia campos do JSON consolidado para o mesmo contrato da API v2
            por_mes[mes_item].append(
                {
                    "idDeputado": item.get("idDeputado"),
                    "ano": int(item.get("ano") or ano),
                    "mes": mes_item,
                    "tipoDespesa": item.get("descricao"),
                    "codDocumento": item.get("codigoDocumento"),
                    "numDocumento": item.get("numero"),
                    "codLote": item.get("lote"),
                    "parcela": item.get("parcela"),
                    "dataDocumento": item.get("dataEmissao"),
                    "nomeFornecedor": item.get("fornecedor"),
                    "cnpjCpfFornecedor": item.get("cnpjCPF"),
                    "valorDocumento": item.get("valorDocumento"),
                    "valorGlosa": item.get("valorGlosa"),
                    "valorLiquido": item.get("valorLiquido"),
                    "urlDocumento": item.get("urlDocumento"),
                }
            )

        for mes, regs in sorted(por_mes.items()):
            if salvar_snapshot_mes(ano, mes, regs):
                novos_arquivos += 1
            total_registros += len(regs)
            print(f"  Ano {ano} | Mês {mes:02d}: {len(regs)} registros preparados na Landing.")

    registrar_log(
        "SUCESSO",
        total_registros,
        novos_arquivos,
        f"Carga histórica .zip (estudo) concluída para anos {ANOS}. Snapshots gravados: {novos_arquivos}.",
    )
    print(f"Concluído! Total de registros: {total_registros} | Novos snapshots: {novos_arquivos}")
finally:
    # Remove obrigatoriamente todos os arquivos temporários .zip
    if TMP_DIR.exists():
        shutil.rmtree(TMP_DIR, ignore_errors=True)
        print(f"Área temporária {TMP_DIR} removida com sucesso.")
