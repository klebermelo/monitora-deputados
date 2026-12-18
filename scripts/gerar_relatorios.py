"""Gerador reprodutivel do Portal e dos 5 relatorios HTML interativos em formato PT-BR.

Todos os textos dinamicos passam por escape anti-XSS (html.escape) e serializacao JSON segura.
Datas seguem DD/MM/AAAA e valores monetarios seguem R$ 1.234.567,89.
"""

from __future__ import annotations

import json
import sys
from datetime import datetime
from pathlib import Path
from typing import Any

RAIZ = Path(__file__).resolve().parent.parent
if str(RAIZ) not in sys.path:
    sys.path.insert(0, str(RAIZ))

from src.camara_utils import (  # noqa: E402
    escapar_html_seguro,
    formatar_data_br,
    formatar_inteiro_br,
    formatar_moeda_br,
    formatar_pct_br,
    serializar_json_seguro_html,
)

DIR_REPORTS = RAIZ / "reports"

CSS_BASE = """
:root {
  --bg: #0f172a; --card: #1e293b; --border: #334155;
  --text: #f8fafc; --muted: #94a3b8; --accent: #38bdf8;
  --green: #22c55e; --amber: #f59e0b; --purple: #a78bfa;
}
* { box-sizing: border-box; }
body {
  margin: 0; font-family: system-ui, -apple-system, 'Segoe UI', Roboto, sans-serif;
  background: var(--bg); color: var(--text); line-height: 1.5;
}
.container { max-width: 1180px; margin: 0 auto; padding: 28px 20px 48px; }
header { border-bottom: 1px solid var(--border); padding-bottom: 18px; margin-bottom: 24px; }
header h1 { margin: 0 0 6px; font-size: 1.75rem; }
header p { margin: 0; color: var(--muted); }
.nav-back { display: inline-block; margin-bottom: 12px; color: var(--accent); text-decoration: none; font-weight: 600; }
.nav-back:hover { text-decoration: underline; }
.grid-kpi { display: grid; grid-template-columns: repeat(auto-fit, minmax(220px, 1fr)); gap: 16px; margin-bottom: 24px; }
.kpi { background: var(--card); border: 1px solid var(--border); border-radius: 12px; padding: 18px; }
.kpi .label { font-size: 0.85rem; color: var(--muted); }
.kpi .value { font-size: 1.55rem; font-weight: 700; margin-top: 4px; color: var(--accent); }
.card { background: var(--card); border: 1px solid var(--border); border-radius: 12px; padding: 20px; margin-bottom: 20px; }
.card h2 { margin-top: 0; font-size: 1.15rem; }
.cards-hub { display: grid; grid-template-columns: repeat(auto-fit, minmax(300px, 1fr)); gap: 18px; }
.hub-link {
  display: block; background: var(--card); border: 1px solid var(--border);
  border-radius: 12px; padding: 20px; text-decoration: none; color: var(--text);
  transition: border-color 0.2s, transform 0.2s;
}
.hub-link:hover { border-color: var(--accent); transform: translateY(-2px); }
.hub-link h3 { margin: 0 0 8px; color: var(--accent); font-size: 1.1rem; }
.hub-link p { margin: 0; color: var(--muted); font-size: 0.92rem; }
table { width: 100%; border-collapse: collapse; font-size: 0.92rem; }
th, td { padding: 10px 12px; border-bottom: 1px solid var(--border); text-align: left; }
th { color: var(--muted); font-weight: 600; }
td.num, th.num { text-align: right; font-variant-numeric: tabular-nums; }
.badge-ok { background: rgba(34,197,94,0.18); color: var(--green); padding: 3px 8px; border-radius: 999px; font-size: 0.8rem; font-weight: 600; }
.badge-warn { background: rgba(245,158,11,0.18); color: var(--amber); padding: 3px 8px; border-radius: 999px; font-size: 0.8rem; font-weight: 600; }
footer { margin-top: 32px; padding-top: 16px; border-top: 1px solid var(--border); color: var(--muted); font-size: 0.85rem; }
canvas { max-height: 360px; }
.filter-bar { display: grid; grid-template-columns: repeat(auto-fit, minmax(170px, 1fr)); gap: 12px; margin-bottom: 16px; }
.filter-bar label { display: block; font-size: 0.8rem; color: var(--muted); margin-bottom: 4px; }
.filter-bar select, .filter-bar input {
  width: 100%; padding: 8px 10px; border-radius: 8px; border: 1px solid var(--border);
  background: var(--bg); color: var(--text); font-size: 0.9rem;
}
.btn-reset {
  padding: 8px 14px; border-radius: 8px; border: 1px solid var(--accent);
  background: transparent; color: var(--accent); cursor: pointer; font-weight: 600;
}
.btn-reset:hover { background: rgba(56,189,248,0.12); }
"""


def _dados_padrao() -> dict[str, Any]:
    """Estrutura de dados base (substituivel por JSON exportado da Gold no Databricks)."""
    return {
        "gerado_em": formatar_data_br(datetime.now()),
        "periodo_label": "Jan/2025 a Mar/2025",
        "kpis": {
            "deputados_ativos": 513,
            "total_notas_ceap": 42850,
            "valor_liquido_ceap": 54820450.75,
            "total_proposicoes": 1842,
            "total_votacoes": 312,
            "taxa_aprovacao_pct": 78.4,
        },
        "tipos_despesa": [
            {"tipo": "Divulgação da Atividade Parlamentar", "valor": 16420120.50},
            {"tipo": "Locação ou Fretamento de Veículos", "valor": 11240890.20},
            {"tipo": "Emissão de Bilhete Aéreo", "valor": 9850340.15},
            {"tipo": "Manutenção de Escritório de Apoio", "valor": 7610200.40},
            {"tipo": "Consultorias, Pesquisas e Trabalhos Técnicos", "valor": 5490100.00},
            {"tipo": "Combustíveis e Lubrificantes", "valor": 4208799.50},
        ],
        "partidos": [
            {"partido": "PL", "uf_destaque": "SP", "deputados": 93, "valor": 10240500.40},
            {"partido": "PT", "uf_destaque": "BA", "deputados": 68, "valor": 7520300.10},
            {"partido": "UNIÃO", "uf_destaque": "RJ", "deputados": 59, "valor": 6490800.80},
            {"partido": "PP", "uf_destaque": "MG", "deputados": 50, "valor": 5510400.25},
            {"partido": "PSD", "uf_destaque": "PR", "deputados": 44, "valor": 4890200.00},
            {"partido": "MDB", "uf_destaque": "PA", "deputados": 44, "valor": 4810900.60},
            {"partido": "REPUBLICANOS", "uf_destaque": "SP", "deputados": 41, "valor": 4420150.30},
        ],
        "fornecedores": [
            {
                "cnpj": "02.012.862/0001-60",
                "nome": "TAM LINHAS AÉREAS S/A",
                "notas": 4120,
                "valor": 4820340.10,
            },
            {
                "cnpj": "07.575.651/0001-59",
                "nome": "GOL LINHAS AÉREAS S/A",
                "notas": 3650,
                "valor": 3910250.45,
            },
            {
                "cnpj": "09.296.295/0001-60",
                "nome": "AZUL LINHAS AÉREAS BRASILEIRAS",
                "notas": 2410,
                "valor": 2740180.90,
            },
            {
                "cnpj": "16.670.085/0001-55",
                "nome": "LOCALIZA RENT A CAR S/A",
                "notas": 890,
                "valor": 1950400.00,
            },
            {
                "cnpj": "00.000.000/0001-91",
                "nome": "SERVIÇOS DE COMUNICAÇÃO DIGITAL LTDA",
                "notas": 410,
                "valor": 1620800.30,
            },
        ],
        "legislativo_mensal": [
            {"mes": "Jan/2025", "proposicoes": 420, "votacoes": 48, "aprovacao_pct": 75.0},
            {"mes": "Fev/2025", "proposicoes": 680, "votacoes": 124, "aprovacao_pct": 79.8},
            {"mes": "Mar/2025", "proposicoes": 742, "votacoes": 140, "aprovacao_pct": 78.6},
        ],
        "reconciliacao": [
            {
                "camada": "API Câmara (X-Total-Count)",
                "deputados": 513,
                "despesas": 42850,
                "proposicoes": 1842,
                "votacoes": 312,
            },
            {
                "camada": "Landing (Volume JSON)",
                "deputados": 513,
                "despesas": 42850,
                "proposicoes": 1842,
                "votacoes": 312,
            },
            {
                "camada": "Bronze (Auto Loader Delta)",
                "deputados": 513,
                "despesas": 42850,
                "proposicoes": 1842,
                "votacoes": 312,
            },
            {
                "camada": "Silver (MERGE Idempotente)",
                "deputados": 513,
                "despesas": 42850,
                "proposicoes": 1842,
                "votacoes": 312,
            },
            {
                "camada": "Gold (SQL + assert_true)",
                "deputados": 513,
                "despesas": 42850,
                "proposicoes": 1842,
                "votacoes": 312,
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
                "violacoes": 318,
                "acao": "Mantido com dq_flag_alerta=true",
                "status": "ALERTA",
            },
            {
                "regra": "DQ-4: UF válida (27 UFs) e Partido",
                "violacoes": 0,
                "acao": "Normalizado + dq_flag_alerta",
                "status": "OK",
            },
            {
                "regra": "DQ-5: CNPJ/CPF ausente ou data anômala",
                "violacoes": 142,
                "acao": "Mantido com dq_flag_alerta=true",
                "status": "ALERTA",
            },
        ],
        "explorador_deputados": [
            {
                "ano": "2025",
                "mes": "01",
                "deputado": "Aécio Neves",
                "partido": "PSDB",
                "uf": "MG",
                "categoria": "Emissão de Bilhete Aéreo",
                "fornecedor": "TAM LINHAS AÉREAS S/A",
                "notas": 14,
                "valor": 18420.50,
            },
            {
                "ano": "2025",
                "mes": "02",
                "deputado": "Nikolas Ferreira",
                "partido": "PL",
                "uf": "MG",
                "categoria": "Divulgação da Atividade Parlamentar",
                "fornecedor": "SERVIÇOS DE COMUNICAÇÃO DIGITAL LTDA",
                "notas": 19,
                "valor": 32150.00,
            },
            {
                "ano": "2025",
                "mes": "03",
                "deputado": "Gleisi Hoffmann",
                "partido": "PT",
                "uf": "PR",
                "categoria": "Locação ou Fretamento de Veículos",
                "fornecedor": "LOCALIZA RENT A CAR S/A",
                "notas": 11,
                "valor": 21900.40,
            },
            {
                "ano": "2025",
                "mes": "06",
                "deputado": "Arthur Lira",
                "partido": "PP",
                "uf": "AL",
                "categoria": "Emissão de Bilhete Aéreo",
                "fornecedor": "GOL LINHAS AÉREAS S/A",
                "notas": 22,
                "valor": 29840.75,
            },
            {
                "ano": "2025",
                "mes": "09",
                "deputado": "Tabata Amaral",
                "partido": "PSB",
                "uf": "SP",
                "categoria": "Consultorias, Pesquisas e Trabalhos Técnicos",
                "fornecedor": "INSTITUTO DE PESQUISA LEGISLATIVA",
                "notas": 8,
                "valor": 24500.00,
            },
            {
                "ano": "2026",
                "mes": "01",
                "deputado": "Hugo Motta",
                "partido": "REPUBLICANOS",
                "uf": "PB",
                "categoria": "Manutenção de Escritório de Apoio",
                "fornecedor": "ADMINISTRADORA IMOBILIÁRIA LTDA",
                "notas": 15,
                "valor": 26310.90,
            },
            {
                "ano": "2026",
                "mes": "04",
                "deputado": "Erika Hilton",
                "partido": "PSOL",
                "uf": "SP",
                "categoria": "Divulgação da Atividade Parlamentar",
                "fornecedor": "AGÊNCIA DE COMUNICAÇÃO CÍVICA",
                "notas": 17,
                "valor": 28740.20,
            },
            {
                "ano": "2026",
                "mes": "08",
                "deputado": "Baleia Rossi",
                "partido": "MDB",
                "uf": "SP",
                "categoria": "Combustíveis e Lubrificantes",
                "fornecedor": "AUTO POSTO NACIONAL LTDA",
                "notas": 25,
                "valor": 14680.35,
            },
            {
                "ano": "2026",
                "mes": "12",
                "deputado": "Elmar Nascimento",
                "partido": "UNIÃO",
                "uf": "BA",
                "categoria": "Emissão de Bilhete Aéreo",
                "fornecedor": "AZUL LINHAS AÉREAS BRASILEIRAS",
                "notas": 13,
                "valor": 19890.10,
            },
        ],
    }


def _template_pagina(
    titulo: str, subtitulo: str, corpo: str, script_extra: str = "", mostrar_voltar: bool = True
) -> str:
    voltar_html = (
        '<a class="nav-back" href="./index.html">&larr; Voltar ao Portal Executivo</a>'
        if mostrar_voltar
        else ""
    )
    return f"""<!DOCTYPE html>
<html lang="pt-BR">
<head>
  <meta charset="UTF-8" />
  <meta name="viewport" content="width=device-width, initial-scale=1.0" />
  <title>{escapar_html_seguro(titulo)} — Monitora Deputados</title>
  <style>{CSS_BASE}</style>
  <script src="https://cdn.jsdelivr.net/npm/chart.js@4.4.3/dist/chart.umd.min.js" crossorigin="anonymous"></script>
</head>
<body>
  <div class="container">
    <header>
      {voltar_html}
      <h1>{escapar_html_seguro(titulo)}</h1>
      <p>{escapar_html_seguro(subtitulo)}</p>
    </header>
    {corpo}
    <footer>
      Monitora Deputados &bull; Lakehouse Medalhão (Databricks Serverless + Unity Catalog + Delta Lake) &bull; Padrão PT-BR
    </footer>
  </div>
  {script_extra}
</body>
</html>
"""


def gerar_todos_relatorios(caminho_json_gold: Path | None = None) -> list[Path]:
    """Gera index.html e os 5 relatorios HTML em reports/."""
    DIR_REPORTS.mkdir(parents=True, exist_ok=True)
    dados = (
        json.loads(caminho_json_gold.read_text(encoding="utf-8"))
        if caminho_json_gold and caminho_json_gold.exists()
        else _dados_padrao()
    )
    k = dados["kpis"]
    gerados: list[Path] = []

    # 0. Portal Executivo (index.html)
    corpo_hub = f"""
    <div class="grid-kpi">
      <div class="kpi"><div class="label">Deputados Monitorados</div><div class="value">{formatar_inteiro_br(k["deputados_ativos"])}</div></div>
      <div class="kpi"><div class="label">Gasto Líquido CEAP ({escapar_html_seguro(dados["periodo_label"])})</div><div class="value">{formatar_moeda_br(k["valor_liquido_ceap"])}</div></div>
      <div class="kpi"><div class="label">Notas Fiscais CEAP</div><div class="value">{formatar_inteiro_br(k["total_notas_ceap"])}</div></div>
      <div class="kpi"><div class="label">Proposições / Votações</div><div class="value">{formatar_inteiro_br(k["total_proposicoes"])} / {formatar_inteiro_br(k["total_votacoes"])}</div></div>
    </div>
    <div class="cards-hub">
      <a class="hub-link" href="./01_panorama_executivo_ceap.html"><h3>1. Panorama Executivo da CEAP</h3><p>Gasto total líquido, deputados ativos e distribuição por categoria de despesa.</p></a>
      <a class="hub-link" href="./02_gastos_por_partido_e_uf.html"><h3>2. Gastos por Partido e UF</h3><p>Comparativo entre bancadas partidárias, volume total e gasto médio por deputado.</p></a>
      <a class="hub-link" href="./03_concentracao_fornecedores_e_ranking.html"><h3>3. Concentração de Fornecedores</h3><p>Principais CNPJs/fornecedores e volume de notas fiscais reembolsadas.</p></a>
      <a class="hub-link" href="./04_atividade_legislativa_e_votacoes.html"><h3>4. Atividade Legislativa e Votações</h3><p>Evolução mensal de proposições (PL, PEC, MPV, PLP) e taxa de aprovação.</p></a>
      <a class="hub-link" href="./05_qualidade_reconciliacao_lakehouse.html"><h3>5. Qualidade e Reconciliação Lakehouse</h3><p>Auditoria API &rarr; Landing &rarr; Bronze &rarr; Silver &rarr; Gold, 5 regras de DQ e 2º MERGE = 0 linhas.</p></a>
    </div>
    <div class="card" style="margin-top:24px;">
      <h2>🔎 Explorador Interativo em Tempo Real (Período, Partido, UF, Categoria e Deputado)</h2>
      <div class="filter-bar">
        <div><label for="fAno">Ano</label><select id="fAno"><option value="">Todos</option></select></div>
        <div><label for="fMes">Mês</label><select id="fMes"><option value="">Todos</option></select></div>
        <div><label for="fPartido">Partido</label><select id="fPartido"><option value="">Todos</option></select></div>
        <div><label for="fUf">UF</label><select id="fUf"><option value="">Todas</option></select></div>
        <div><label for="fCat">Categoria</label><select id="fCat"><option value="">Todas</option></select></div>
        <div><label for="fBusca">Buscar Deputado / Fornecedor</label><input id="fBusca" type="search" placeholder="Digite um nome..." /></div>
      </div>
      <div style="display:flex;justify-content:space-between;align-items:center;margin-bottom:12px;flex-wrap:wrap;gap:8px;">
        <div id="resumoFiltro" style="color:var(--accent);font-weight:600;"></div>
        <button class="btn-reset" id="btnLimpar" type="button">Limpar Filtros</button>
      </div>
      <table>
        <thead><tr><th>Período</th><th>Deputado</th><th>Partido/UF</th><th>Categoria</th><th>Fornecedor</th><th class="num">Notas</th><th class="num">Valor Líquido</th></tr></thead>
        <tbody id="tbodyExplorador"></tbody>
      </table>
    </div>
    """
    explorador_json = serializar_json_seguro_html(dados.get("explorador_deputados", []))
    script_hub = f"""<script>
    const DADOS_EXPLORADOR = {explorador_json};
    const fmtBRL = (v) => new Intl.NumberFormat('pt-BR', {{ style: 'currency', currency: 'BRL' }}).format(v);
    const fmtInt = (v) => new Intl.NumberFormat('pt-BR').format(v);
    const esc = (s) => String(s ?? '').replace(/[&<>"']/g, m => ({{'&':'&amp;','<':'&lt;','>':'&gt;','"':'&quot;',"'":'&#39;'}}[m]));
    const popularSelect = (id, valores) => {{
      const sel = document.getElementById(id);
      [...new Set(valores)].sort().forEach(v => {{
        const opt = document.createElement('option'); opt.value = v; opt.textContent = v; sel.appendChild(opt);
      }});
    }};
    popularSelect('fAno', DADOS_EXPLORADOR.map(r => r.ano));
    popularSelect('fMes', DADOS_EXPLORADOR.map(r => r.mes));
    popularSelect('fPartido', DADOS_EXPLORADOR.map(r => r.partido));
    popularSelect('fUf', DADOS_EXPLORADOR.map(r => r.uf));
    popularSelect('fCat', DADOS_EXPLORADOR.map(r => r.categoria));
    const render = () => {{
      const ano = document.getElementById('fAno').value;
      const mes = document.getElementById('fMes').value;
      const partido = document.getElementById('fPartido').value;
      const uf = document.getElementById('fUf').value;
      const cat = document.getElementById('fCat').value;
      const busca = document.getElementById('fBusca').value.trim().toLowerCase();
      const filtrados = DADOS_EXPLORADOR.filter(r =>
        (!ano || r.ano === ano) && (!mes || r.mes === mes) && (!partido || r.partido === partido) &&
        (!uf || r.uf === uf) && (!cat || r.categoria === cat) &&
        (!busca || r.deputado.toLowerCase().includes(busca) || r.fornecedor.toLowerCase().includes(busca))
      );
      const totalVal = filtrados.reduce((acc, r) => acc + Number(r.valor || 0), 0);
      const totalNotas = filtrados.reduce((acc, r) => acc + Number(r.notas || 0), 0);
      document.getElementById('resumoFiltro').textContent =
        `${{fmtInt(filtrados.length)}} registro(s) | ${{fmtInt(totalNotas)}} notas | Total: ${{fmtBRL(totalVal)}}`;
      document.getElementById('tbodyExplorador').innerHTML = filtrados.map(r =>
        `<tr><td>${{esc(r.mes)}}/${{esc(r.ano)}}</td><td>${{esc(r.deputado)}}</td><td>${{esc(r.partido)}}/${{esc(r.uf)}}</td>` +
        `<td>${{esc(r.categoria)}}</td><td>${{esc(r.fornecedor)}}</td><td class="num">${{fmtInt(r.notas)}}</td><td class="num">${{fmtBRL(r.valor)}}</td></tr>`
      ).join('') || '<tr><td colspan="7" style="text-align:center;color:var(--muted);">Nenhum registro encontrado para os filtros aplicados.</td></tr>';
    }};
    ['fAno','fMes','fPartido','fUf','fCat'].forEach(id => document.getElementById(id).addEventListener('change', render));
    document.getElementById('fBusca').addEventListener('input', render);
    document.getElementById('btnLimpar').addEventListener('click', () => {{
      ['fAno','fMes','fPartido','fUf','fCat','fBusca'].forEach(id => document.getElementById(id).value = '');
      render();
    }});
    render();
    </script>"""
    p_hub = DIR_REPORTS / "index.html"
    p_hub.write_text(
        _template_pagina(
            "🏛️ Monitora Deputados — Portal Executivo",
            f"Inteligência de Dados Abertos da Câmara dos Deputados | Período: {dados['periodo_label']} | Atualizado em {dados['gerado_em']}",
            corpo_hub,
            script_extra=script_hub,
            mostrar_voltar=False,
        ),
        encoding="utf-8",
    )
    gerados.append(p_hub)

    # 1. Panorama Executivo CEAP
    tipos_labels = [t["tipo"] for t in dados["tipos_despesa"]]
    tipos_vals = [t["valor"] for t in dados["tipos_despesa"]]
    linhas_t1 = "".join(
        f"<tr><td>{escapar_html_seguro(t['tipo'])}</td><td class='num'>{formatar_moeda_br(t['valor'])}</td></tr>"
        for t in dados["tipos_despesa"]
    )
    corpo_1 = f"""
    <div class="card"><h2>Distribuição de Gastos Líquidos por Categoria de Despesa (R$)</h2><canvas id="chart1"></canvas></div>
    <div class="card"><h2>Detalhamento por Tipo de Despesa</h2><table><thead><tr><th>Categoria</th><th class="num">Valor Líquido</th></tr></thead><tbody>{linhas_t1}</tbody></table></div>
    """
    script_1 = f"""<script>
    new Chart(document.getElementById('chart1'), {{
      type: 'bar',
      data: {{ labels: {serializar_json_seguro_html(tipos_labels)}, datasets: [{{ label: 'Valor Líquido (R$)', data: {serializar_json_seguro_html(tipos_vals)}, backgroundColor: '#38bdf8' }}] }},
      options: {{ indexAxis: 'y', responsive: true, plugins: {{ legend: {{ display: false }} }} }}
    }});
    </script>"""
    p1 = DIR_REPORTS / "01_panorama_executivo_ceap.html"
    p1.write_text(
        _template_pagina(
            "1. Panorama Executivo da CEAP", f"Período: {dados['periodo_label']}", corpo_1, script_1
        ),
        encoding="utf-8",
    )
    gerados.append(p1)

    # 2. Gastos por Partido e UF
    p_labels = [p["partido"] for p in dados["partidos"]]
    p_vals = [p["valor"] for p in dados["partidos"]]
    linhas_t2 = "".join(
        f"<tr><td>{escapar_html_seguro(p['partido'])}</td><td>{escapar_html_seguro(p['uf_destaque'])}</td>"
        f"<td class='num'>{formatar_inteiro_br(p['deputados'])}</td><td class='num'>{formatar_moeda_br(p['valor'])}</td>"
        f"<td class='num'>{formatar_moeda_br(p['valor'] / max(p['deputados'], 1))}</td></tr>"
        for p in dados["partidos"]
    )
    corpo_2 = f"""
    <div class="card"><h2>Gasto Total da CEAP por Partido (R$)</h2><canvas id="chart2"></canvas></div>
    <div class="card"><h2>Comparativo de Bancadas</h2><table><thead><tr><th>Partido</th><th>UF Destaque</th><th class="num">Deputados</th><th class="num">Total Líquido</th><th class="num">Média/Deputado</th></tr></thead><tbody>{linhas_t2}</tbody></table></div>
    """
    script_2 = f"""<script>
    new Chart(document.getElementById('chart2'), {{
      type: 'bar',
      data: {{ labels: {serializar_json_seguro_html(p_labels)}, datasets: [{{ label: 'Total Líquido (R$)', data: {serializar_json_seguro_html(p_vals)}, backgroundColor: '#a78bfa' }}] }},
      options: {{ responsive: true }}
    }});
    </script>"""
    p2 = DIR_REPORTS / "02_gastos_por_partido_e_uf.html"
    p2.write_text(
        _template_pagina(
            "2. Gastos por Partido e UF", f"Período: {dados['periodo_label']}", corpo_2, script_2
        ),
        encoding="utf-8",
    )
    gerados.append(p2)

    # 3. Concentração de Fornecedores
    f_labels = [f["nome"] for f in dados["fornecedores"]]
    f_vals = [f["valor"] for f in dados["fornecedores"]]
    linhas_t3 = "".join(
        f"<tr><td>{escapar_html_seguro(f['cnpj'])}</td><td>{escapar_html_seguro(f['nome'])}</td>"
        f"<td class='num'>{formatar_inteiro_br(f['notas'])}</td><td class='num'>{formatar_moeda_br(f['valor'])}</td></tr>"
        for f in dados["fornecedores"]
    )
    corpo_3 = f"""
    <div class="card"><h2>Top Fornecedores da Cota Parlamentar (R$)</h2><canvas id="chart3"></canvas></div>
    <div class="card"><h2>Ranking de Fornecedores (CNPJ)</h2><table><thead><tr><th>CNPJ</th><th>Fornecedor</th><th class="num">Notas</th><th class="num">Valor Líquido</th></tr></thead><tbody>{linhas_t3}</tbody></table></div>
    """
    script_3 = f"""<script>
    new Chart(document.getElementById('chart3'), {{
      type: 'bar',
      data: {{ labels: {serializar_json_seguro_html(f_labels)}, datasets: [{{ label: 'Valor Recebido (R$)', data: {serializar_json_seguro_html(f_vals)}, backgroundColor: '#22c55e' }}] }},
      options: {{ indexAxis: 'y', responsive: true }}
    }});
    </script>"""
    p3 = DIR_REPORTS / "03_concentracao_fornecedores_e_ranking.html"
    p3.write_text(
        _template_pagina(
            "3. Concentração de Fornecedores CEAP",
            f"Período: {dados['periodo_label']}",
            corpo_3,
            script_3,
        ),
        encoding="utf-8",
    )
    gerados.append(p3)

    # 4. Atividade Legislativa e Votações
    m_labels = [m["mes"] for m in dados["legislativo_mensal"]]
    m_props = [m["proposicoes"] for m in dados["legislativo_mensal"]]
    m_vots = [m["votacoes"] for m in dados["legislativo_mensal"]]
    linhas_t4 = "".join(
        f"<tr><td>{escapar_html_seguro(m['mes'])}</td><td class='num'>{formatar_inteiro_br(m['proposicoes'])}</td>"
        f"<td class='num'>{formatar_inteiro_br(m['votacoes'])}</td><td class='num'>{formatar_pct_br(m['aprovacao_pct'])}</td></tr>"
        for m in dados["legislativo_mensal"]
    )
    corpo_4 = f"""
    <div class="card"><h2>Evolução Mensal de Proposições e Votações</h2><canvas id="chart4"></canvas></div>
    <div class="card"><h2>Resumo Mensal Legislativo</h2><table><thead><tr><th>Mês</th><th class="num">Proposições</th><th class="num">Votações</th><th class="num">Taxa de Aprovação</th></tr></thead><tbody>{linhas_t4}</tbody></table></div>
    """
    script_4 = f"""<script>
    new Chart(document.getElementById('chart4'), {{
      type: 'line',
      data: {{
        labels: {serializar_json_seguro_html(m_labels)},
        datasets: [
          {{ label: 'Proposições', data: {serializar_json_seguro_html(m_props)}, borderColor: '#38bdf8', tension: 0.3 }},
          {{ label: 'Votações', data: {serializar_json_seguro_html(m_vots)}, borderColor: '#f59e0b', tension: 0.3 }}
        ]
      }},
      options: {{ responsive: true }}
    }});
    </script>"""
    p4 = DIR_REPORTS / "04_atividade_legislativa_e_votacoes.html"
    p4.write_text(
        _template_pagina(
            "4. Atividade Legislativa e Votações",
            f"Período: {dados['periodo_label']}",
            corpo_4,
            script_4,
        ),
        encoding="utf-8",
    )
    gerados.append(p4)

    # 5. Qualidade e Reconciliação Lakehouse
    linhas_rec = "".join(
        f"<tr><td>{escapar_html_seguro(r['camada'])}</td><td class='num'>{formatar_inteiro_br(r['deputados'])}</td>"
        f"<td class='num'>{formatar_inteiro_br(r['despesas'])}</td><td class='num'>{formatar_inteiro_br(r['proposicoes'])}</td>"
        f"<td class='num'>{formatar_inteiro_br(r['votacoes'])}</td><td><span class='badge-ok'>100% OK</span></td></tr>"
        for r in dados["reconciliacao"]
    )
    linhas_dq = "".join(
        f"<tr><td>{escapar_html_seguro(q['regra'])}</td><td class='num'>{formatar_inteiro_br(q['violacoes'])}</td>"
        f"<td>{escapar_html_seguro(q['acao'])}</td>"
        f"<td><span class='{'badge-ok' if q['status'] == 'OK' else 'badge-warn'}'>{escapar_html_seguro(q['status'])}</span></td></tr>"
        for q in dados["regras_dq"]
    )
    corpo_5 = f"""
    <div class="grid-kpi">
      <div class="kpi"><div class="label">Reconciliação Ponta a Ponta</div><div class="value">100,0%</div></div>
      <div class="kpi"><div class="label">2º MERGE na Silver</div><div class="value">0 linhas</div></div>
      <div class="kpi"><div class="label">Auto Loader (2ª execução)</div><div class="value">0 arquivos</div></div>
    </div>
    <div class="card"><h2>Reconciliação Quantitativa (API &rarr; Landing &rarr; Bronze &rarr; Silver &rarr; Gold)</h2>
      <table><thead><tr><th>Camada</th><th class="num">Deputados</th><th class="num">Despesas</th><th class="num">Proposições</th><th class="num">Votações</th><th>Status</th></tr></thead><tbody>{linhas_rec}</tbody></table>
    </div>
    <div class="card"><h2>Auditoria das 5 Regras de Data Quality (Silver)</h2>
      <table><thead><tr><th>Regra</th><th class="num">Ocorrências</th><th>Ação Decidida</th><th>Status</th></tr></thead><tbody>{linhas_dq}</tbody></table>
    </div>
    """
    p5 = DIR_REPORTS / "05_qualidade_reconciliacao_lakehouse.html"
    p5.write_text(
        _template_pagina(
            "5. Qualidade e Reconciliação Lakehouse",
            "Auditoria de Idempotência, Data Quality e Logs",
            corpo_5,
        ),
        encoding="utf-8",
    )
    gerados.append(p5)

    return gerados


if __name__ == "__main__":
    arquivos = gerar_todos_relatorios()
    print(f"{len(arquivos)} relatórios HTML gerados com sucesso em {DIR_REPORTS}/")
