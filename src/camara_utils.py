"""Utilitarios puros de validacao, paginacao, seguranca e formatacao PT-BR.

Este modulo nao depende do PySpark/Databricks, permitindo testes unitarios
rapidos via pytest no CI/CD antes de qualquer execucao em cluster Serverless.
"""

from __future__ import annotations

import calendar
import hashlib
import html
import json
import re
from datetime import date, datetime
from typing import Any

ENTIDADES_VALIDAS: tuple[str, ...] = (
    "deputados",
    "despesas",
    "proposicoes",
    "votacoes",
)

UFS_BRASIL: frozenset[str] = frozenset(
    {
        "AC",
        "AL",
        "AP",
        "AM",
        "BA",
        "CE",
        "DF",
        "ES",
        "GO",
        "MA",
        "MT",
        "MS",
        "MG",
        "PA",
        "PB",
        "PR",
        "PE",
        "PI",
        "RJ",
        "RN",
        "RS",
        "RO",
        "RR",
        "SC",
        "SP",
        "SE",
        "TO",
    }
)

TIPOS_PROPOSICAO_PADRAO: tuple[str, ...] = ("PL", "PEC", "MPV", "PLP")

BASE_URL_CAMARA = "https://dadosabertos.camara.leg.br/api/v2"
REGEX_IDENTIFICADOR_SQL = re.compile(r"^[a-zA-Z0-9_]+$")

MESES_ABREV_PT: dict[int, str] = {
    1: "Jan",
    2: "Fev",
    3: "Mar",
    4: "Abr",
    5: "Mai",
    6: "Jun",
    7: "Jul",
    8: "Ago",
    9: "Set",
    10: "Out",
    11: "Nov",
    12: "Dez",
}


def validar_entidade(entidade: str) -> str:
    """Valida a entidade contra allowlist estrita (previne path traversal e SQL injection)."""
    valor = (entidade or "").strip().lower()
    if valor not in ENTIDADES_VALIDAS:
        raise ValueError(
            f"Entidade invalida: '{entidade}'. Valores permitidos: {', '.join(ENTIDADES_VALIDAS)}."
        )
    return valor


def validar_catalogo(catalogo: str) -> str:
    """Valida nome de catalogo/schema do Unity Catalog contra regex segura."""
    valor = (catalogo or "").strip()
    if not valor or not REGEX_IDENTIFICADOR_SQL.match(valor):
        raise ValueError(
            f"Nome de catalogo invalido: '{catalogo}'. Use apenas letras, numeros e underscore."
        )
    return valor


def validar_periodo(
    ano: int | str, mes_inicio: int | str, mes_fim: int | str
) -> tuple[int, int, int]:
    """Valida ano e faixa mensal (1..12) para extracao segura."""
    try:
        ano_int = int(str(ano).strip())
        mi = int(str(mes_inicio).strip())
        mf = int(str(mes_fim).strip())
    except ValueError as exc:
        raise ValueError("Parametros ano, mes_inicio e mes_fim devem ser inteiros.") from exc

    if ano_int < 2000 or ano_int > 2100:
        raise ValueError(f"Ano fora do intervalo plausivel (2000..2100): {ano_int}.")
    if not (1 <= mi <= 12) or not (1 <= mf <= 12):
        raise ValueError(f"Meses devem estar entre 1 e 12. Recebido: {mi}..{mf}.")
    if mi > mf:
        raise ValueError(f"mes_inicio ({mi}) nao pode ser maior que mes_fim ({mf}).")
    return ano_int, mi, mf


def obter_intervalo_mes(ano: int, mes: int) -> tuple[str, str]:
    """Retorna (YYYY-MM-01, YYYY-MM-DD) respeitando o ultimo dia do mes (inclui bissextos)."""
    ultimo_dia = calendar.monthrange(ano, mes)[1]
    return f"{ano:04d}-{mes:02d}-01", f"{ano:04d}-{mes:02d}-{ultimo_dia:02d}"


def montar_caminhos_entidade(catalogo: str, entidade: str) -> dict[str, str]:
    """Deriva automaticamente caminhos de Landing, Checkpoint e tabelas a partir dos parametros."""
    cat = validar_catalogo(catalogo)
    ent = validar_entidade(entidade)
    tabela_silver_map = {
        "deputados": f"{cat}.silver.dim_deputado",
        "despesas": f"{cat}.silver.fato_despesas",
        "proposicoes": f"{cat}.silver.fato_proposicoes",
        "votacoes": f"{cat}.silver.fato_votacoes",
    }
    return {
        "landing": f"/Volumes/{cat}/bronze/landing/camara/{ent}",
        "checkpoint": f"/Volumes/{cat}/bronze/checkpoints/camara/{ent}",
        "tabela_bronze": f"{cat}.bronze.{ent}_raw",
        "tabela_silver": tabela_silver_map[ent],
        "tabela_logs": f"{cat}.bronze.pipeline_logs",
    }


def calcular_hash_canonico(dados: list[dict[str, Any]]) -> str:
    """Calcula SHA-256 deterministico (12 caracteres hex) do payload de dados."""
    serializado = json.dumps(dados, sort_keys=True, ensure_ascii=False, separators=(",", ":"))
    return hashlib.sha256(serializado.encode("utf-8")).hexdigest()[:12]


def extrair_proxima_url(links: list[dict[str, Any]] | None) -> str | None:
    """Extrai o link rel='next' retornado pela API da Camara dos Deputados."""
    if not links:
        return None
    for item in links:
        if isinstance(item, dict) and item.get("rel") == "next" and item.get("href"):
            href = str(item["href"]).strip()
            if href.startswith("https://"):
                return href
    return None


def validar_integridade_extracao(
    registros: list[dict[str, Any]],
    total_informado_api: int | None,
    contexto: str = "",
) -> int:
    """Trava anti-carga parcial: garante que a quantidade coletada bate com X-Total-Count."""
    coletados = len(registros)
    if total_informado_api is not None and coletados != total_informado_api:
        raise ValueError(
            f"Carga parcial detectada{' em ' + contexto if contexto else ''}: "
            f"API informou X-Total-Count={total_informado_api}, mas foram coletados {coletados}."
        )
    return coletados


def normalizar_digitos(valor: str | None) -> str | None:
    """Remove pontuacao de CNPJ/CPF mantendo apenas digitos."""
    if valor is None:
        return None
    digitos = re.sub(r"\D", "", str(valor))
    return digitos if digitos else None


def formatar_data_br(valor: str | date | datetime | None) -> str:
    """Formata data no padrao brasileiro DD/MM/AAAA."""
    if valor is None or valor == "":
        return "—"
    if isinstance(valor, datetime):
        return valor.strftime("%d/%m/%Y")
    if isinstance(valor, date):
        return valor.strftime("%d/%m/%Y")
    texto = str(valor).strip()[:10]
    for fmt in ("%Y-%m-%d", "%Y%m%d", "%d/%m/%Y"):
        try:
            return datetime.strptime(texto, fmt).strftime("%d/%m/%Y")
        except ValueError:
            continue
    return texto


def formatar_mes_ano_br(ano: int, mes: int) -> str:
    """Formata mes e ano no padrao Jan/2025..Dez/2025."""
    return f"{MESES_ABREV_PT.get(int(mes), f'{int(mes):02d}')}/{int(ano):04d}"


def formatar_inteiro_br(valor: int | float | None) -> str:
    """Formata inteiro com separador de milhar brasileiro (ex: 12.345)."""
    if valor is None:
        return "0"
    return f"{int(round(valor)):,}".replace(",", ".")


def formatar_decimal_br(valor: int | float | None, casas: int = 2) -> str:
    """Formata numero decimal no padrao brasileiro (ex: 1.234,56)."""
    if valor is None:
        return "0,00"
    formatado = f"{float(valor):,.{casas}f}"
    return formatado.replace(",", "_").replace(".", ",").replace("_", ".")


def formatar_moeda_br(valor: int | float | None) -> str:
    """Formata valor monetario em Reais (ex: R$ 1.234.567,89)."""
    if valor is None:
        return "R$ 0,00"
    sinal = "-" if float(valor) < 0 else ""
    return f"{sinal}R$ {formatar_decimal_br(abs(float(valor)), 2)}"


def formatar_pct_br(valor: int | float | None, casas: int = 1) -> str:
    """Formata percentual no padrao brasileiro (ex: 47,8%)."""
    if valor is None:
        return "0,0%"
    return f"{formatar_decimal_br(float(valor), casas)}%"


def escapar_html_seguro(texto: Any) -> str:
    """Escapa texto dinamico para insercao segura em HTML (prevencao contra XSS)."""
    if texto is None:
        return ""
    return html.escape(str(texto), quote=True)


def serializar_json_seguro_html(objeto: Any) -> str:
    """Serializa JSON para embutir em <script> escapando '</' (prevencao contra XSS)."""
    return json.dumps(objeto, ensure_ascii=False).replace("</", "<\\/")
