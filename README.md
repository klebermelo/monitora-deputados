# 🏛️ Monitora Deputados — Lakehouse de Transparência Parlamentar (Databricks)

> *"Transformando dados abertos da Câmara dos Deputados em inteligência auditável, idempotente e pronta para decisões de transparência pública."*

![Databricks Serverless](https://img.shields.io/badge/Databricks-Serverless-FF3621?logo=databricks&logoColor=white)
![Unity Catalog](https://img.shields.io/badge/Unity%20Catalog-Governado-0073E6)
![Delta Lake](https://img.shields.io/badge/Delta%20Lake-Medalh%C3%A3o-00ADD8)
![API Câmara v2](https://img.shields.io/badge/API-C%C3%A2mara%20dos%20Deputados%20v2-16A34A)
![Python 3.12](https://img.shields.io/badge/Python-3.12-3776AB?logo=python&logoColor=white)
![GitHub Actions](https://img.shields.io/badge/CI%2FCD-GitHub%20Actions-2088FF?logo=githubactions&logoColor=white)

---

## 🔎 Visão Geral do Projeto

O **Monitora Deputados** é um **Data Lakehouse completo de nível profissional** construído no **Databricks Free Edition** (computação 100% Serverless), ingerindo dados reais e públicos da **API de Dados Abertos da Câmara dos Deputados (`https://dadosabertos.camara.leg.br/api/v2`)** sem autenticação, passando por toda a **Arquitetura Medalhão (Landing → Bronze → Silver → Gold)**:

- 🏛️ **Governança no Unity Catalog:** catálogo próprio (`monitora_deputados`), schemas `bronze`, `silver`, `gold`, volumes `landing` e `checkpoints`, além da tabela de auditoria operacional **`bronze.pipeline_logs`**;
- 🛡️ **Ingestão Resiliente Anti-Carga Parcial:** paginação completa (`itens=100` seguindo `rel="next"`) com conferência de `X-Total-Count` antes de gravar snapshots imutáveis `ano=YYYY/mes=MM/`;
- ⚡ **Bronze com Auto Loader (`cloudFiles`):** lê apenas arquivos novos a partir do checkpoint salvo (nunca repete extrações anteriores em CI/CD);
- 🧪 **Silver com Contrato, Data Quality Real e Idempotência:** DDL explícito com `COMMENT`, Change Data Feed (CDF), 5 regras de qualidade baseadas nos dados reais da Câmara (preservando estornos negativos legítimos da CEAP) e **2º `MERGE` alterando exatamente 0 linhas**;
- 🥇 **Gold em SQL Puro com Trava Bloqueante:** 5 tabelas analíticas respondendo às perguntas de negócio com `assert_true` reconciliando 100% das quantidades e valores (`SUM(valor_liquido)`) contra a Silver;
- 🚀 **Orquestração como Código (DABs):** Job Serverless com 9 tasks encadeadas (`databricks.yml`);
- 📊 **Relatórios Executivos (`reports/` + GitHub Pages):** portal e 5 dashboards HTML interativos em **Português/BR** (`DD/MM/AAAA` e `R$ 1.234.567,89`).

---

## 📊 Relatórios Interativos de Negócio (`reports/`)

> 🌐 **Acesso Online (GitHub Pages):** [Abrir Portal Executivo Online](https://klebermelo.github.io/monitora-deputados/) *(publicado automaticamente via `.github/workflows/pages.yml` ao fazer merge na `main`)*

| # | Relatório | Pergunta de Negócio Respondida | Link Local (`reports/`) |
| :-: | :--- | :--- | :--- |
| **Hub** | **Portal Executivo + Explorador Interativo** | KPIs em formato BR + **filtros em tempo real** (Ano, Mês, Partido, UF, Categoria e busca por Deputado/Fornecedor) | [reports/index.html](reports/index.html) |
| **1** | **Panorama Executivo CEAP** | Qual o gasto líquido total da Cota Parlamentar e como se divide por tipo de despesa? | [01_panorama_executivo_ceap.html](reports/01_panorama_executivo_ceap.html) |
| **2** | **Gastos por Partido e UF** | Quais bancadas e UFs concentram os maiores gastos totais e a maior média por deputado? | [02_gastos_por_partido_e_uf.html](reports/02_gastos_por_partido_e_uf.html) |
| **3** | **Concentração de Fornecedores** | Quais CNPJs/fornecedores e parlamentares lideram o volume financeiro da CEAP? | [03_concentracao_fornecedores_e_ranking.html](reports/03_concentracao_fornecedores_e_ranking.html) |
| **4** | **Atividade Legislativa e Votações** | Qual o ritmo mensal de proposições (`PL`, `PEC`, `MPV`, `PLP`) e a taxa de aprovação? | [04_atividade_legislativa_e_votacoes.html](reports/04_atividade_legislativa_e_votacoes.html) |
| **5** | **Qualidade e Reconciliação** | Os números batem 100% entre API, Landing, Bronze, Silver e Gold? Como ficou o 2º `MERGE`? | [05_qualidade_reconciliacao_lakehouse.html](reports/05_qualidade_reconciliacao_lakehouse.html) |

---

## 🏗️ Arquitetura Medalhão e DAG do Job

```mermaid
flowchart LR
    API["🏛️ API Câmara v2\n(JSON · Sem Auth)"]
    -->|01_bronze_ingestao.py\nPaginação + X-Total-Count| LANDING["📦 Landing Volume\nano=YYYY/mes=MM/\nSnapshots SHA-256"]
    LANDING -->|Auto Loader cloudFiles\navailableNow=True| BRONZE["🥉 Bronze Delta\ndeputados_raw · despesas_raw\nproposicoes_raw · votacoes_raw\n+ pipeline_logs"]
    BRONZE -->|02_silver_camara.py\nContrato + 5 DQ + MERGE| SILVER["🥈 Silver Delta\ndim_deputado · fato_despesas\nfato_proposicoes · fato_votacoes"]
    SILVER -->|03_gold_analitico.py\nSQL Puro + assert_true| GOLD["🥇 Gold Delta\n5 Tabelas Analíticas"]
    GOLD -->|scripts/gerar_relatorios.py| REPORTS["📊 reports/\nPortal + 5 HTMLs BR"]
```

---

## ⚙️ Decisões de Engenharia Documentadas

| Dimensão | Decisão Técnica |
| :--- | :--- |
| **API Escolhida** | API de Dados Abertos da Câmara dos Deputados (`https://dadosabertos.camara.leg.br/api/v2`) — pública, sem chave/autenticação, documentação OpenAPI oficial. |
| **Grão (Silver)** | `dim_deputado`: 1 linha/deputado; `fato_despesas`: 1 linha/item de despesa CEAP; `fato_proposicoes`: 1 linha/proposição; `fato_votacoes`: 1 linha/votação. |
| **Chave Primária** | `id_deputado`, `chave_despesa` (SHA-256 determinístico), `id_proposicao`, `id_votacao`. |
| **Critério de Versão** | `hash_registro` (SHA-256 das colunas de negócio) + `coleta_em`. O `MERGE` só atualiza quando `s.hash_registro <> t.hash_registro AND s.coleta_em >= t.coleta_em`. |
| **Decisão de Escopo** | Mantém 100% dos registros válidos, incluindo estornos negativos da CEAP (`valor_liquido < 0`) e despesas sem CNPJ (serviços no exterior), sinalizados com `dq_flag_alerta = true`. |
| **Idempotência** | Landing (SHA-256 evita duplicar arquivo) → Bronze (Auto Loader retoma do checkpoint) → Silver (2º `MERGE` = **0 linhas afetadas**) → Gold (`CREATE OR REPLACE`). |
| **Logs no Databricks** | Tabela Delta `<catalogo>.bronze.pipeline_logs` registra cada etapa (`SETUP`, `LANDING`, `BRONZE`, `SILVER`, `GOLD`) com `run_id`, contagens e status. |

---

## 🧪 Regras de Data Quality (Silver — Baseadas em Dados Reais)

| Regra | Verificação | Ação Decidida |
| :--- | :--- | :--- |
| **DQ-1** | Chave primária não nula, não vazia e única após deduplicação | **Bloqueante** (`raise ValueError`) |
| **DQ-2** | Integridade referencial (`id_deputado > 0` em `fato_despesas`) | **Bloqueante** (`raise ValueError`) |
| **DQ-3** | Estornos/bilhetes aéreos com `valor_liquido < 0` na CEAP (dado legítimo!) | **Mantido com marcação** (`dq_flag_alerta = true`) |
| **DQ-4** | UF nas 27 UFs brasileiras e `sigla_partido` preenchido | **Normalizado (`N/I`) + Marcação** |
| **DQ-5** | Datas `<= current_date()` e CNPJ/CPF normalizado (apenas dígitos) | **Mantido com marcação** (`dq_flag_alerta = true`) |

---

## 🚀 Como Instalar e Rodar (Passo a Passo)

### 1. Pré-requisitos
- Conta no **Databricks Free Edition** (Serverless);
- **Git**, **Python 3.10+** e **Databricks CLI (`>= v1.0.0`)** instalados localmente.

### 2. Clonar o Repositório e Rodar Testes Locais
```bash
git clone https://github.com/klebermelo/monitora-deputados.git
cd monitora-deputados

# Rodar testes unitários locais
python3 -m unittest discover -s tests -v

# Gerar/atualizar os relatórios HTML localmente
python3 scripts/gerar_relatorios.py
```

### 3. Autenticar no Databricks e Validar o Bundle
```bash
# Login interativo (cria perfil local fora do repositório)
databricks auth login --host https://<seu-workspace>.cloud.databricks.com --profile meu-perfil

# Validar sintaxe, caminhos e schema do Bundle
databricks bundle validate --strict -t dev -p meu-perfil

# Publicar notebooks e criar/atualizar o Job Serverless
databricks bundle deploy -t dev -p meu-perfil
```

### 4. Executar o Pipeline Completo (1ª Carga + Prova de Idempotência)
```bash
# 1ª Execução: extrai da API -> Landing -> Bronze -> Silver -> Gold
databricks bundle run pipeline_monitora_deputados -t dev -p meu-perfil \
  --params ano=2025,mes_inicio=01,mes_fim=03,extrair=sim

# 2ª Execução (Idempotência): extrair=nao -> Auto Loader lê 0 arquivos, 2º MERGE = 0 linhas
databricks bundle run pipeline_monitora_deputados -t dev -p meu-perfil \
  --params ano=2025,mes_inicio=01,mes_fim=03,extrair=nao
```

### 5. Carga Histórica Rápida (2025/2026 via `.zip` — Fins de Estudo) e Agendamento Oficial
- **Carga histórica acelerada (fins de estudo):** o notebook `notebooks/04_carga_historica_zip_estudo.py` baixa os arquivos anuais consolidados oficiais (`Ano-2025.json.zip` e `Ano-2026.json.zip`) em uma área temporária (`/tmp/camara_zip_estudo`), grava os snapshots mensais `ano=YYYY/mes=MM/` na Landing e **exclui automaticamente os arquivos temporários** ao final. Em seguida, basta rodar o Job com `extrair=nao` para que o Auto Loader ingira tudo na Bronze → Silver → Gold.
- **Execução oficial em produção (API v2):** o `databricks.yml` mantém a **leitura oficial pela API REST v2** agendada automaticamente **de hora em hora durante o horário comercial** (`0 0 8-18 ? * MON-FRI`, fuso `America/Sao_Paulo`).

---

## ✅ Matriz de Atendimento aos 10 Requisitos do Projeto Final

| # | Requisito | Onde está atendido |
| :-: | :--- | :--- |
| **1** | Catálogo próprio Unity Catalog + schemas `bronze`, `silver`, `gold` + volume `landing` | `notebooks/00_setup_e_teste_api.py` |
| **2** | Extração para Landing organizada em pastas e conferida contra a API | `notebooks/01_bronze_ingestao.py` (`ano=YYYY/mes=MM/`, `X-Total-Count`) |
| **3** | Bronze parametrizada (1 notebook, widget da fatia, nada escolhido à mão) | `notebooks/01_bronze_ingestao.py` + `databricks.yml` |
| **4** | Silver com contrato, `COMMENT`, grão, escopo escrito e 2º `MERGE` = 0 linhas | `notebooks/02_silver_camara.py` |
| **5** | Data Quality na Silver baseado em dados reais com contagem e ação explícita | `notebooks/02_silver_camara.py` (DQ-1 a DQ-5) |
| **6** | Gold em SQL (`CREATE OR REPLACE`, `COMMENT`, conferência contra Silver) | `notebooks/03_gold_analitico.py` (5 tabelas + `assert_true`) |
| **7** | Repositório GitHub com notebooks, `databricks.yml` e commits ao longo do trabalho | Branch `dev` (8 commits Conventional Commits) → PR `main` |
| **8** | Job no Bundle com parâmetros Job/Task, `depends_on`, deploy e execução verde | `databricks.yml` (9 tasks Serverless) |
| **9** | README completo (o que é, como instalar, como rodar, decisões) | Este `README.md` |
| **10** | Zero chaves/segredos no repositório e no histórico do Git | API sem chave + `.gitignore` + auditoria no `ci.yml` |

---

## 👤 Autor

- **Desenvolvedor:** Kleber Melo
- **Repositório:** [github.com/klebermelo/monitora-deputados](https://github.com/klebermelo/monitora-deputados)
- **Trilha:** Engenharia de Dados Pleno — Databricks Serverless, Unity Catalog, Delta Lake, DABs e CI/CD
