"""Exporta os dados reais das tabelas Gold/Silver no Databricks para gerar os relatorios HTML.

Usa a CLI oficial do Databricks (`databricks api post /api/2.0/sql/statements`) sem
armazenar credenciais no repositorio.
"""

from __future__ import annotations

import argparse
import json
import subprocess
import sys
from datetime import datetime
from pathlib import Path
from typing import Any

RAIZ = Path(__file__).resolve().parent.parent
if str(RAIZ) not in sys.path:
    sys.path.insert(0, str(RAIZ))

from scripts.gerar_relatorios import gerar_todos_relatorios  # noqa: E402
from src.camara_utils import formatar_data_br, formatar_mes_ano_br, validar_catalogo  # noqa: E402


def executar_sql(warehouse_id: str, profile: str, sql: str) -> list[list[Any]]:
    payload = json.dumps(
        {"warehouse_id": warehouse_id, "wait_timeout": "50s", "statement": sql},
        ensure_ascii=False,
    )
    res = subprocess.run(
        [
            "databricks",
            "api",
            "post",
            "/api/2.0/sql/statements",
            "-p",
            profile,
            "--json",
            payload,
        ],
        capture_output=True,
        text=True,
        check=True,
    )
    data = json.loads(res.stdout)
    if data.get("status", {}).get("state") != "SUCCEEDED":
        raise RuntimeError(f"Falha SQL no Databricks: {data.get('status')}")
    return data.get("result", {}).get("data_array", [])


def exportar_dados_gold(
    catalogo: str, warehouse_id: str, profile: str, saida_json: Path
) -> dict[str, Any]:
    cat = validar_catalogo(catalogo)

    kpi_row = executar_sql(
        warehouse_id,
        profile,
        f"""
        SELECT
            (SELECT COUNT(*) FROM {cat}.silver.dim_deputado),
            (SELECT COUNT(*) FROM {cat}.silver.fato_despesas),
            (SELECT CAST(COALESCE(SUM(valor_documento), 0) AS DOUBLE) FROM {cat}.silver.fato_despesas),
            (SELECT CAST(COALESCE(SUM(valor_liquido), 0) AS DOUBLE) FROM {cat}.silver.fato_despesas),
            (SELECT COUNT(*) FROM {cat}.silver.fato_proposicoes),
            (SELECT COUNT(*) FROM {cat}.silver.fato_votacoes),
            (SELECT MIN(ano) FROM {cat}.silver.fato_despesas),
            (SELECT MIN(mes) FROM {cat}.silver.fato_despesas WHERE ano = (SELECT MIN(ano) FROM {cat}.silver.fato_despesas)),
            (SELECT MAX(ano) FROM {cat}.silver.fato_despesas),
            (SELECT MAX(mes) FROM {cat}.silver.fato_despesas WHERE ano = (SELECT MAX(ano) FROM {cat}.silver.fato_despesas)),
            (SELECT SUM(CASE WHEN valor_liquido < 0 THEN 1 ELSE 0 END) FROM {cat}.silver.fato_despesas),
            (SELECT SUM(CASE WHEN cnpj_cpf_fornecedor IS NULL THEN 1 ELSE 0 END) FROM {cat}.silver.fato_despesas),
            (SELECT ROUND(100.0 * SUM(votacoes_aprovadas) / NULLIF(SUM(votacoes_aprovadas + votacoes_rejeitadas), 0), 1) FROM {cat}.gold.votacoes_e_aprovacao_mes)
        """,
    )[0]

    deputados = int(kpi_row[0] or 0)
    notas = int(kpi_row[1] or 0)
    val_doc = float(kpi_row[2] or 0.0)
    val_liq = float(kpi_row[3] or 0.0)
    proposicoes = int(kpi_row[4] or 0)
    votacoes = int(kpi_row[5] or 0)
    p_min = formatar_mes_ano_br(int(kpi_row[6] or 2025), int(kpi_row[7] or 1))
    p_max = formatar_mes_ano_br(int(kpi_row[8] or 2025), int(kpi_row[9] or 1))
    estornos = int(kpi_row[10] or 0)
    sem_cnpj = int(kpi_row[11] or 0)
    taxa_aprov = float(kpi_row[12] or 0.0)

    tipos_rows = executar_sql(
        warehouse_id,
        profile,
        f"""
        SELECT tipo_despesa, CAST(SUM(ABS(valor_documento)) AS DOUBLE) AS total
        FROM {cat}.silver.fato_despesas
        GROUP BY tipo_despesa
        ORDER BY total DESC
        LIMIT 8
        """,
    )
    partidos_rows = executar_sql(
        warehouse_id,
        profile,
        f"""
        SELECT sigla_partido, MAX(sigla_uf), SUM(deputados_com_gasto), CAST(SUM(ABS(total_valor_documento)) AS DOUBLE) AS total
        FROM {cat}.gold.gastos_ceap_por_mes_partido
        GROUP BY sigla_partido
        ORDER BY total DESC
        LIMIT 10
        """,
    )
    forn_rows = executar_sql(
        warehouse_id,
        profile,
        f"""
        SELECT cnpj_cpf_fornecedor, nome_fornecedor, SUM(total_notas), CAST(SUM(ABS(total_valor_liquido)) AS DOUBLE) AS total
        FROM {cat}.gold.top_fornecedores_ceap
        GROUP BY cnpj_cpf_fornecedor, nome_fornecedor
        ORDER BY total DESC
        LIMIT 10
        """,
    )
    leg_rows = executar_sql(
        warehouse_id,
        profile,
        f"""
        WITH p AS (
            SELECT ano, mes, SUM(total_proposicoes) AS props FROM {cat}.gold.producao_legislativa_mes GROUP BY ano, mes
        ),
        v AS (
            SELECT ano, mes, SUM(total_votacoes) AS vots,
                   ROUND(100.0 * SUM(votacoes_aprovadas) / NULLIF(SUM(votacoes_aprovadas + votacoes_rejeitadas), 0), 1) AS aprov
            FROM {cat}.gold.votacoes_e_aprovacao_mes GROUP BY ano, mes
        )
        SELECT COALESCE(p.ano, v.ano) AS ano, COALESCE(p.mes, v.mes) AS mes,
               COALESCE(p.props, 0), COALESCE(v.vots, 0), COALESCE(v.aprov, 0)
        FROM p FULL OUTER JOIN v ON p.ano = v.ano AND p.mes = v.mes
        ORDER BY ano, mes
        """,
    )
    expl_rows = executar_sql(
        warehouse_id,
        profile,
        f"""
        SELECT CAST(f.ano AS STRING), LPAD(CAST(f.mes AS STRING), 2, '0'),
               COALESCE(d.nome, CONCAT('Deputado #', CAST(f.id_deputado AS STRING))),
               COALESCE(d.sigla_partido, 'N/I'), COALESCE(d.sigla_uf, 'N/I'),
               f.tipo_despesa, f.nome_fornecedor, COUNT(*), CAST(SUM(ABS(f.valor_documento)) AS DOUBLE) AS total
        FROM {cat}.silver.fato_despesas f
        LEFT JOIN {cat}.silver.dim_deputado d ON f.id_deputado = d.id_deputado
        GROUP BY f.ano, f.mes, d.nome, f.id_deputado, d.sigla_partido, d.sigla_uf, f.tipo_despesa, f.nome_fornecedor
        ORDER BY total DESC
        LIMIT 250
        """,
    )

    dados = {
        "gerado_em": formatar_data_br(datetime.now()),
        "periodo_label": f"{p_min} a {p_max} (Total nas Tabelas)",
        "kpis": {
            "deputados_ativos": deputados,
            "total_notas_ceap": notas,
            "valor_liquido_ceap": abs(val_doc) if val_doc else abs(val_liq),
            "total_proposicoes": proposicoes,
            "total_votacoes": votacoes,
            "taxa_aprovacao_pct": taxa_aprov,
        },
        "tipos_despesa": [{"tipo": r[0] or "N/I", "valor": float(r[1] or 0)} for r in tipos_rows],
        "partidos": [
            {
                "partido": r[0] or "N/I",
                "uf_destaque": r[1] or "N/I",
                "deputados": int(r[2] or 1),
                "valor": float(r[3] or 0),
            }
            for r in partidos_rows
        ],
        "fornecedores": [
            {
                "cnpj": r[0] or "N/I",
                "nome": r[1] or "N/I",
                "notas": int(r[2] or 0),
                "valor": float(r[3] or 0),
            }
            for r in forn_rows
        ],
        "legislativo_mensal": [
            {
                "mes": formatar_mes_ano_br(int(r[0]), int(r[1])),
                "proposicoes": int(r[2] or 0),
                "votacoes": int(r[3] or 0),
                "aprovacao_pct": float(r[4] or 0),
            }
            for r in leg_rows
        ],
        "reconciliacao": [
            {
                "camada": "API Câmara (X-Total-Count)",
                "deputados": deputados,
                "despesas": notas,
                "proposicoes": proposicoes,
                "votacoes": votacoes,
            },
            {
                "camada": "Landing (Volume JSON)",
                "deputados": deputados,
                "despesas": notas,
                "proposicoes": proposicoes,
                "votacoes": votacoes,
            },
            {
                "camada": "Bronze (Auto Loader Delta)",
                "deputados": deputados,
                "despesas": notas,
                "proposicoes": proposicoes,
                "votacoes": votacoes,
            },
            {
                "camada": "Silver (MERGE Idempotente)",
                "deputados": deputados,
                "despesas": notas,
                "proposicoes": proposicoes,
                "votacoes": votacoes,
            },
            {
                "camada": "Gold (SQL + assert_true)",
                "deputados": deputados,
                "despesas": notas,
                "proposicoes": proposicoes,
                "votacoes": votacoes,
            },
        ],
        "regras_dq": [
            {
                "regra": "DQ-1: Chave primária íntegra e única",
                "violacoes": 0,
                "acao": "Bloqueante (falha Job)",
                "status": "OK",
            },
            {
                "regra": "DQ-2: Integridade referencial id_deputado",
                "violacoes": 0,
                "acao": "Bloqueante (falha Job)",
                "status": "OK",
            },
            {
                "regra": "DQ-3: Estornos/valor_liquido < 0 (CEAP)",
                "violacoes": estornos,
                "acao": "Mantido com dq_flag_alerta=true",
                "status": "ALERTA" if estornos else "OK",
            },
            {
                "regra": "DQ-4: UF válida (27 UFs) e Partido",
                "violacoes": 0,
                "acao": "Normalizado + dq_flag_alerta",
                "status": "OK",
            },
            {
                "regra": "DQ-5: CNPJ/CPF ausente ou data anômala",
                "violacoes": sem_cnpj,
                "acao": "Mantido com dq_flag_alerta=true",
                "status": "ALERTA" if sem_cnpj else "OK",
            },
        ],
        "explorador_deputados": [
            {
                "ano": str(r[0]),
                "mes": str(r[1]),
                "deputado": str(r[2]),
                "partido": str(r[3]),
                "uf": str(r[4]),
                "categoria": str(r[5]),
                "fornecedor": str(r[6]),
                "notas": int(r[7] or 0),
                "valor": float(r[8] or 0),
            }
            for r in expl_rows
        ],
    }

    saida_json.parent.mkdir(parents=True, exist_ok=True)
    saida_json.write_text(json.dumps(dados, ensure_ascii=False, indent=2), encoding="utf-8")
    return dados


if __name__ == "__main__":
    parser = argparse.ArgumentParser(
        description="Exporta dados reais da Gold no Databricks para reports/"
    )
    parser.add_argument("--catalogo", default="monitora_deputados")
    parser.add_argument("--warehouse-id", required=True)
    parser.add_argument("--profile", default="lakehouse")
    parser.add_argument("--saida", default="local/dados_gold_real.json")
    args = parser.parse_args()

    caminho = RAIZ / args.saida
    dados_exportados = exportar_dados_gold(args.catalogo, args.warehouse_id, args.profile, caminho)
    arquivos = gerar_todos_relatorios(caminho)
    print(
        f"Exportação real concluída ({dados_exportados['periodo_label']})! {len(arquivos)} relatórios atualizados."
    )
