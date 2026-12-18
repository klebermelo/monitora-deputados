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

O **Monitora Deputados** é um **Data Lakehouse completo de nível profissional** construído no **Databricks Free Edition** (computação 100% Serverless), ingerindo dados reais e públicos da **API de Dados Abertos da Câmara dos Deputados (`https://dadosabertos.camara.leg.br/api/v2`)** sem autenticação, passando por toda a **Arquitetura Medalhão (Landing → Bronze → Silver → Gold)** com governança no **Unity Catalog**, tabela de auditoria operacional (`bronze.pipeline_logs`), **Databricks Asset Bundles (DABs)**, **CI/CD** e **GitHub Pages**.

---

## 🎯 Contexto de Negócio e Fonte de Dados

Observatórios de transparência pública, jornalismo de dados e controladoria cívica precisam responder com precisão e rastreabilidade a quatro frentes:
1. **Quem são os parlamentares em exercício** (partido, UF, legislatura);
2. **Como é utilizada a Cota Parlamentar — CEAP** (categorias de despesa, fornecedores/CNPJ, estornos e volume por bancada);
3. **Qual o ritmo da produção legislativa** (PL, PEC, MPV, PLP);
4. **Como evoluem as votações e a taxa de aprovação** em plenário e comissões.

### Fonte Oficial: API de Dados Abertos da Câmara dos Deputados (v2)
- **URL Base:** `https://dadosabertos.camara.leg.br/api/v2`
- **Autenticação:** **Nenhuma** (100% pública, gratuita, sem chave de API e sem bloqueio de IP em nuvem).
- **Paginação & Anti-Carga Parcial:** requisições com `itens=100` seguindo `links[rel="next"]` até a última página, validando `len(dados) == X-Total-Count` antes de gravar na Landing.

| Entidade (`param`) | Endpoint REST (`api/v2`) | Papel Dimensional | Registros Validados (Base Real) |
| :--- | :--- | :--- | ---: |
| `deputados` | `GET /deputados` | Dimensão (`dim_deputado`) | **513** |
| `despesas` | `GET /deputados/{id}/despesas` | Fato Financeira (`fato_despesas` — CEAP) | **50.460** |
| `proposicoes` | `GET /proposicoes` | Fato Legislativa (`fato_proposicoes`) | **1.275** |
| `votacoes` | `GET /votacoes` | Fato Deliberativa (`fato_votacoes`) | **459** |

---

## 📊 Relatórios Interativos de Negócio (`reports/`)

> 🌐 **Acesso Online (GitHub Pages):** [Abrir Portal Executivo Online](https://klebermelo.github.io/monitora-deputados/) *(publicado automaticamente via `.github/workflows/pages.yml` na `main`)*

| # | Relatório | Pergunta de Negócio Respondida | Link Local (`reports/`) |
| :-: | :--- | :--- | :--- |
| **Hub** | **Portal Executivo + Explorador Interativo** | KPIs reais das tabelas + **filtros em tempo real** (Ano, Mês, Partido, UF, Categoria e busca por Deputado/Fornecedor) | [reports/index.html](reports/index.html) |
| **1** | **Panorama Executivo CEAP** | Qual o gasto total da Cota Parlamentar e como se divide por tipo de despesa? | [01_panorama_executivo_ceap.html](reports/01_panorama_executivo_ceap.html) |
| **2** | **Gastos por Partido e UF** | Quais bancadas e UFs concentram os maiores gastos totais e a maior média por deputado? | [02_gastos_por_partido_e_uf.html](reports/02_gastos_por_partido_e_uf.html) |
| **3** | **Concentração de Fornecedores** | Quais CNPJs/fornecedores e parlamentares lideram o volume financeiro da CEAP? | [03_concentracao_fornecedores_e_ranking.html](reports/03_concentracao_fornecedores_e_ranking.html) |
| **4** | **Atividade Legislativa e Votações** | Qual o ritmo mensal de proposições (`PL`, `PEC`, `MPV`, `PLP`) e a taxa de aprovação? | [04_atividade_legislativa_e_votacoes.html](reports/04_atividade_legislativa_e_votacoes.html) |
| **5** | **Qualidade e Reconciliação** | Os números batem 100% entre API, Landing, Bronze, Silver e Gold? Como ficou o 2º `MERGE`? | [05_qualidade_reconciliacao_lakehouse.html](reports/05_qualidade_reconciliacao_lakehouse.html) |

---

## 🏗️ Arquitetura Medalhão e DAG do Job (10 Tasks Serverless)

### Fluxo das Camadas
```mermaid
flowchart LR
    API["🏛️ API Câmara v2\n(JSON · Sem Auth)"]
    -->|01_bronze_ingestao.py\nPaginação + X-Total-Count| LANDING["📦 Landing Volume\nano=YYYY/mes=MM/\nSnapshots SHA-256"]
    LANDING -->|Auto Loader cloudFiles\navailableNow=True| BRONZE["🥉 Bronze Delta\n4 tabelas *_raw\n+ bronze.pipeline_logs"]
    BRONZE -->|02_silver_camara.py\nContrato + 5 DQ + MERGE| SILVER["🥈 Silver Delta\ndim_deputado · fato_despesas\nfato_proposicoes · fato_votacoes"]
    SILVER -->|03_gold_analitico.py\nSQL Puro + assert_true| GOLD["🥇 Gold Delta\n5 Tabelas Analíticas"]
    GOLD -->|exportar_gold_para_relatorios.py| REPORTS["📊 reports/\nPortal + 5 HTMLs BR"]
```

### DAG de Execução do Job (`pipeline_monitora_deputados` — `databricks.yml`)
```mermaid
flowchart TD
    S0["⚙️ setup_unity_catalog\n00_setup_e_teste_api.py\nCatálogo, Schemas, Volumes e Logs"]
    S0 --> BD["🥉 bronze_deputados"]
    S0 --> BP["🥉 bronze_proposicoes"]
    S0 --> BV["🥉 bronze_votacoes"]

    BD --> SD["🥈 silver_deputados\ndim_deputado"]
    BP --> SP["🥈 silver_proposicoes\nfato_proposicoes"]
    BV --> SV["🥈 silver_votacoes\nfato_votacoes"]

    SD -->|"IDs dos deputados"| BDESP["🥉 bronze_despesas\nCEAP"]
    BDESP --> SDESP["🥈 silver_despesas\nfato_despesas"]

    SD --> G["🥇 gold_analitico\n03_gold_analitico.py\n5 Tabelas Gold + assert_true"]
    SDESP --> G
    SP --> G
    SV --> G
```

---

## ✅ Conferências Reais Ponta a Ponta e Prova de Idempotência

Execuções reais validadas no **Databricks Free Edition (Serverless)** com **10/10 tasks verdes (`TERMINATED SUCCESS`)**:

| Camada / Checagem | Deputados | Despesas CEAP | Proposições | Votações | Status |
| :--- | ---: | ---: | ---: | ---: | :---: |
| **API Câmara (`X-Total-Count`)** | 513 | 50.460 | 1.275 | 459 | ✅ 100% |
| **Landing (Volume `ano=YYYY/mes=MM/`)** | 513 | 50.460 | 1.275 | 459 | ✅ 100% |
| **Bronze (Auto Loader Delta)** | 513 | 50.460 | 1.275 | 459 | ✅ 100% |
| **Silver (Contrato + DQ + `MERGE`)** | 513 | 50.460 | 1.275 | 459 | ✅ 100% |
| **Gold (SQL Puro + `assert_true`)** | 513 | 50.460 | 1.275 | 459 | ✅ 100% |

### Prova de Idempotência (2 Execuções Reais Consecutivas)
- **1ª Execução (`extrair=sim`, `run_id: 235024273772668`):** `TERMINATED SUCCESS` (**10/10 tasks verdes**, 8m45s) — carga completa Landing → Bronze → Silver → Gold.
- **2ª Execução (`extrair=nao`, `run_id: 587778394656029`):** `TERMINATED SUCCESS` (**10/10 tasks verdes**, 4m29s) — **Auto Loader lê 0 arquivos novos** a partir do checkpoint salvo e **2º `MERGE` na Silver altera exatamente 0 linhas**.
- Todos os eventos ficam auditados na tabela Delta **`monitora_deputados.bronze.pipeline_logs`**.

---

## 💡 Principais Insights de Negócio (2025 — Base Real nas Tabelas)

Com base nos dados reais processados nas camadas **Silver** e **Gold** (`Jan/2025 a Mar/2025`):
- **Volume Financeiro Documentado (CEAP):** **R$ 56.683.943,54** distribuídos em **50.460 notas fiscais** de **513 deputados**.
- **Top 3 Categorias de Despesa:**
  1. **Divulgação da Atividade Parlamentar:** `R$ 20.785.292,11`
  2. **Passagem Aérea (SIGEPA):** `R$ 14.975.888,01`
  3. **Locação ou Fretamento de Veículos Automotores:** `R$ 9.805.591,90`
- **Top 3 Bancadas por Volume Total:** **PL** (`R$ 11.101.019,54`), **PT** (`R$ 7.871.766,77`) e **UNIÃO** (`R$ 5.973.064,98`).
- **Atividade Legislativa:** **1.275 proposições** (`PL`, `PEC`, `MPV`, `PLP`) apresentadas e **459 votações** registradas, com **97,4%** de aprovação nas deliberações binárias.
- **Descoberta Real de Data Quality (DQ-3):** foram identificados **39.163 registros** com `valor_liquido < 0` (estornos/créditos de bilhetes aéreos e ajustes contábeis legítimos da CEAP) — preservados na Silver com `dq_flag_alerta = true` sem perda de rastreabilidade.

---

## 📁 Estrutura do Repositório

```text
monitora-deputados/
├── .github/
│   └── workflows/
│       ├── ci.yml                               # Ruff (lint + format), pytest, YAML check e secret scan
│       └── pages.yml                            # Deploy automático de reports/ no GitHub Pages (main)
├── notebooks/
│   ├── 00_setup_e_teste_api.py                  # Teste API Câmara + DDL Unity Catalog + bronze.pipeline_logs
│   ├── 01_bronze_ingestao.py                    # Extração paginada + Landing Hive + Auto Loader incremental
│   ├── 02_silver_camara.py                      # Contrato Silver, 5 regras DQ reais e MERGE idempotente
│   ├── 03_gold_analitico.py                     # 5 tabelas Gold em SQL puro + trava bloqueante assert_true
│   └── 04_carga_historica_zip_estudo.py         # Bootstrap histórico rápido via .zip (fins de estudo, /tmp limpo)
├── reports/                                     # Portal + 5 relatórios HTML interativos em pt-BR
│   ├── index.html                               # Hub Executivo + Explorador Interativo em tempo real
│   ├── 01_panorama_executivo_ceap.html
│   ├── 02_gastos_por_partido_e_uf.html
│   ├── 03_concentracao_fornecedores_e_ranking.html
│   ├── 04_atividade_legislativa_e_votacoes.html
│   └── 05_qualidade_reconciliacao_lakehouse.html
├── scripts/
│   ├── exportar_gold_para_relatorios.py         # Extrai dados reais da Gold (Databricks SQL) para reports/
│   └── gerar_relatorios.py                      # Gerador HTML pt-BR com proteção anti-XSS
├── src/
│   └── camara_utils.py                          # Allowlists, paginação, hash SHA-256 e formatadores BR
├── tests/
│   └── test_camara_utils.py                     # Testes unitários (8/8 OK)
├── databricks.yml                               # Databricks Asset Bundle Serverless (10 tasks + schedule)
├── pyproject.toml                               # Configuração Ruff e Pytest
├── .gitignore                                   # Bloqueia local/, .databricks/, .env e segredos
└── README.md                                    # Documentação completa de portfólio
```

---

## 🚀 Passo a Passo: Como Clonar e Executar do Zero

### 1. Pré-requisitos (Links Oficiais e Instalação)

| Ferramenta | Link Oficial | Como Instalar (Linux / macOS / Windows) |
| :--- | :--- | :--- |
| **Databricks Free Edition** | [Criar conta gratuita (Serverless)](https://www.databricks.com/learn/free-edition) | Cadastro gratuito na nuvem — não exige cartão de crédito e já inclui computação Serverless e Unity Catalog. |
| **Git** | [git-scm.com/downloads](https://git-scm.com/downloads) | **Linux (Ubuntu/Debian):** `sudo apt install git`<br>**macOS:** `brew install git`<br>**Windows:** `winget install Git.Git` |
| **Python 3.10+** | [python.org/downloads](https://www.python.org/downloads/) | **Linux (Ubuntu/Debian):** `sudo apt install python3 python3-pip`<br>**macOS:** `brew install python@3.12`<br>**Windows:** `winget install Python.Python.3.12` |
| **Databricks CLI (`>= v1.0.0`)** | [Docs Databricks CLI](https://docs.databricks.com/aws/en/dev-tools/cli/install) | **Linux/macOS:** `curl -fsSL https://raw.githubusercontent.com/databricks/setup-cli/main/install.sh \| sh`<br>**Windows:** `winget install Databricks.DatabricksCLI` |

Valide se tudo está instalado corretamente no seu terminal:
```bash
git --version && python3 --version && databricks --version
```

### 2. Clonar o Repositório e Validar Localmente
```bash
git clone https://github.com/klebermelo/monitora-deputados.git
cd monitora-deputados

# Rodar testes unitários locais
python3 -m unittest discover -s tests -v
```

### 3. Autenticar no Databricks, Validar e Implantar o Bundle
```bash
# Login interativo (salva perfil fora do repositório)
databricks auth login --host https://<seu-workspace>.cloud.databricks.com --profile meu-perfil

# Validar sintaxe, caminhos e schema do Bundle
databricks bundle validate --strict -t dev -p meu-perfil

# Publicar notebooks e criar/atualizar o Job Serverless (com schedule comercial)
databricks bundle deploy -t dev -p meu-perfil
```

### 4. Executar o Pipeline (1ª Carga + Prova de Idempotência)
```bash
# 1ª Execução: extrai da API -> Landing -> Bronze -> Silver -> Gold
databricks bundle run pipeline_monitora_deputados -t dev -p meu-perfil \
  --params ano=2025,mes_inicio=01,mes_fim=03,extrair=sim

# 2ª Execução (Idempotência): Auto Loader lê 0 arquivos, 2º MERGE = 0 linhas
databricks bundle run pipeline_monitora_deputados -t dev -p meu-perfil \
  --params ano=2025,mes_inicio=01,mes_fim=03,extrair=nao
```

### 5. Atualizar os Relatórios HTML com os Dados Reais das Tabelas
```bash
python3 scripts/exportar_gold_para_relatorios.py --warehouse-id <SEU_WAREHOUSE_ID> --profile meu-perfil
```

### 6. Carga Histórica Rápida (`.zip` — Fins de Estudo) e Schedule Oficial
- **Bootstrap histórico (estudo):** o notebook `notebooks/04_carga_historica_zip_estudo.py` baixa `Ano-2025.json.zip` e `Ano-2026.json.zip` em `/tmp/camara_zip_estudo`, grava os snapshots mensais na Landing e **exclui automaticamente os arquivos temporários** no bloco `finally`.
- **Produção oficial (API v2):** o `databricks.yml` agenda a leitura oficial pela API v2 **de hora em hora em horário comercial** (`0 0 8-18 ? * MON-FRI`, fuso `America/Sao_Paulo`).

---

## 🔒 Segurança, Cibersegurança e CI/CD

- **Zero segredos no código e no histórico Git:** API pública sem chave, nenhum token (`dapi`, `ghp_`), e-mail pessoal ou URL privada de workspace hardcoded no `databricks.yml`.
- **Isolamento da pasta `local/`:** bloqueada no `.gitignore` desde o primeiro commit (`git ls-files local/` vazio).
- **Proteção contra SQL Injection e Path Traversal:** validação estrita por *allowlist* (`ENTIDADES_VALIDAS`) e regex (`^[a-zA-Z0-9_]+$`) antes de montar caminhos ou executar SQL dinâmico.
- **Proteção contra XSS nos Relatórios HTML:** todo texto vindo da API passa por `html.escape()` e serialização JSON segura (`</` escapado).
- **CI/CD no GitHub Actions (`.github/workflows/ci.yml`):** `permissions: contents: read`, executando `ruff check`, `ruff format --check`, `pytest -v`, validação sintática de YAML e varredura de segredos em cada push/PR — sem repetir extração da API.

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
| **7** | Repositório GitHub com notebooks, `databricks.yml` e commits ao longo do trabalho | Branch `dev` (Conventional Commits) → PR `main` |
| **8** | Job no Bundle com parâmetros Job/Task, `depends_on`, deploy e execução verde | `databricks.yml` (10 tasks Serverless + schedule) |
| **9** | README completo (o que é, como instalar, como rodar, decisões e insights) | Este `README.md` |
| **10** | Zero chaves/segredos no repositório e no histórico do Git | API sem chave + `.gitignore` + auditoria no `ci.yml` |

---

## 👤 Autor

- **Desenvolvedor:** Kleber Melo
- **Repositório:** [github.com/klebermelo/monitora-deputados](https://github.com/klebermelo/monitora-deputados)
- **Trilha:** Engenharia de Dados Pleno — Databricks Serverless, Unity Catalog, Delta Lake, DABs e CI/CD
