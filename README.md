# FinOps Medallion Orchestrator

Pipeline de dados financeiros em **Arquitetura Medalhão (Bronze → Silver → Gold + Alertas)** orquestrado com **Apache Airflow**, totalmente **dockerizado** e focado em ativos da **B3** e do mercado **americano (EUA/Índices)** via Yahoo Finance.

> **Projeto Final — Disciplina de Orquestração de Workflow (Pós-Graduação)**
>
> **Equipe:** Nickson Rocha · Hugo Gabriel

---

## 1. Problema e Contexto

Analistas e equipes financeiras precisam acompanhar diariamente o comportamento de ativos de diferentes mercados (como ações da B3 — `PETR4.SA`, `VALE3.SA`, `ITUB4.SA`, `WEGE3.SA`, `BOVA11.SA` — ações americanas como `AAPL` e `MSFT`, além de índices como `^BVSP`). Fazer essa coleta manualmente em planilhas gera inconsistências, duplicidade de registros, falta de rastreabilidade e atraso na detecção de sinais técnicos importantes (sobrecompra, sobrevenda ou rompimento de volatilidade).

O **FinOps Medallion Orchestrator** resolve esse problema automatizando o ciclo completo de ingestão, limpeza, validação de qualidade, cálculo de indicadores técnicos e geração de alertas idempotentes em um Data Warehouse analítico.

---

## 2. Arquitetura da Solução

```mermaid
flowchart LR
    API["Yahoo Finance API<br/>(B3, EUA e Índices)"] --> B["Camada Bronze<br/>Parquet particionado<br/>dt=YYYY-MM-DD/quotes.parquet"]
    B --> S["Camada Silver<br/>PostgreSQL DW<br/>silver.stock_quotes"]
    S --> Q{"Data Quality Gate<br/>Validação de integridade"}
    Q --> G1["Camada Gold<br/>gold.technical_indicators<br/>(SMA, EMA, RSI, Bollinger)"]
    Q --> G2["Camada Gold<br/>gold.market_daily_summary<br/>(Agregação por mercado)"]
    G1 --> A["Alertas & Auditoria<br/>monitoring.market_alerts<br/>monitoring.pipeline_runs"]
    A -.-> W["Webhook opcional<br/>(Discord / Slack / ntfy)"]
```

### Camadas do Pipeline

| Etapa / Task no Airflow | Camada | Responsabilidade | Estratégia de Idempotência |
| :--- | :--- | :--- | :--- |
| `extract_bronze_quotes` | **Bronze** | Coleta cotações OHLCV brutas via `yfinance` com retry local e grava metadados de ingestão em Parquet. | Escrita atômica (`tmp` → `os.replace`) sobrescrevendo a partição `dt=YYYY-MM-DD/quotes.parquet`. |
| `transform_silver_quotes` | **Silver** | Padroniza nomes/tipos, remove preços nulos ou negativos, valida `high >= low`, classifica o mercado (`B3`, `US`, `INDEX`) e deduplica. | `INSERT ... ON CONFLICT (ticker, trade_date) DO UPDATE` no PostgreSQL DW. |
| `validate_silver_quality` | **Quality Gate** | Verifica se há registros carregados, ausência de preços inválidos e consistência de faixa de preço antes de liberar a Gold. | Consulta determinística somente leitura (falha rápida se violar regras). |
| `build_gold_indicators` | **Gold** | Calcula **Retorno Diário (%)**, **SMA 7**, **SMA 21**, **EMA 12**, **RSI 14 (Wilder)**, **Bandas de Bollinger (20d, ±2σ)**, **Volatilidade anualizada (20d)**, **Sinal de Tendência** (`BULLISH`/`BEARISH`/`NEUTRAL`) e resumo diário por mercado. | `UPSERT` por `(ticker, trade_date)` e `(market, trade_date)`. |
| `evaluate_market_alerts` | **Monitoring** | Avalia regras de negócio (`RSI_OVERBOUGHT`, `RSI_OVERSOLD`, `BOLLINGER_BREAKOUT_UP/DOWN`, `HIGH_DAILY_MOVE`) e dispara webhook opcional. | `UPSERT` por `(ticker, trade_date, alert_type)`, evitando alertas duplicados e reenvio ao webhook em re-execuções. |

---

## 3. Ferramentas Utilizadas e Justificativa

- **Apache Airflow 2.9 (`LocalExecutor`):** Orquestrador principal, responsável por agendamento (`cron` de segunda a sexta às 22h UTC / 19h BRT, após o fechamento da B3 e NYSE/NASDAQ, via `CronTriggerTimetable`), controle de dependências entre camadas, retries com *exponential backoff*, callbacks de ciclo de vida e observabilidade via Web UI.
- **PostgreSQL 16 (dois bancos isolados):**
  - `postgres-airflow`: exclusivo para metadados do Airflow.
  - `postgres-dw`: Data Warehouse analítico com schemas `silver`, `gold` e `monitoring`, inicializado automaticamente via [`sql/init_dw.sql`](sql/init_dw.sql).
- **Apache Parquet (`pyarrow`):** Formato colunar compacto para persistência da camada Bronze com particionamento por data de execução (`dt=YYYY-MM-DD`).
- **Python (`yfinance`, `pandas`, `numpy`, `psycopg2`):** Extração, manipulação vetorial de séries temporais financeiras e carga em lote via `execute_values`.
- **Adminer:** Interface web leve (porta `8081`) para inspeção rápida das tabelas `silver`, `gold` e `monitoring` no navegador.
- **Docker & Docker Compose:** Garante reprodutibilidade completa do ambiente em um único comando.

---

## 4. Decisões Técnicas Relevantes

1. **Por que Apache Airflow e não Prefect?**
   - O domínio do problema é um pipeline **batch agendado** (pós-fechamento de mercado em dias úteis) com dependência linear bem definida entre camadas Medalhão e necessidade potencial de **backfill histórico** por `execution_date`. O Airflow oferece suporte nativo a partições por data lógica (`ds`), `catchup`/backfill e visualização clara do DAG na UI.
2. **Por que `LocalExecutor` em vez de `CeleryExecutor`?**
   - Para um projeto de porte enxuto rodando em Docker local, o `LocalExecutor` elimina a sobrecarga operacional de Redis/RabbitMQ e múltiplos workers, mantendo paralelismo real de tasks e inicialização rápida com baixo consumo de memória.
3. **Separação entre Banco de Metadados e Data Warehouse:**
   - Isolar `postgres-airflow` e `postgres-dw` segue boas práticas de produção: evita contenção de I/O entre o scheduler do Airflow e consultas analíticas, além de simplificar backups e governança.
4. **Estratégia de Idempotência de Ponta a Ponta:**
   - Re-executar o DAG para a mesma data (ou em sobreposição de janela histórica) **nunca gera registros duplicados**: na Bronze há sobrescrita atômica da partição; na Silver, Gold e Alertas todas as gravações utilizam chaves naturais compostas com `ON CONFLICT DO UPDATE`.
5. **Data de referência do agendamento (`CronTriggerTimetable`):**
   - Com um `cron` simples, o Airflow 2 atribui ao run a data do *início* do intervalo, ou seja, o pregão anterior. Com o `CronTriggerTimetable`, `ds` é o próprio dia do disparo, e a partição e os alertas refletem o fechamento do dia.
6. **Bronze em volume nomeado:**
   - O volume `bronze-data` evita erros de permissão de escrita que ocorrem com pastas montadas do host em Linux. Para listar as partições: `docker compose exec airflow-scheduler ls /opt/airflow/data/bronze`.
7. **Gold calculada sobre todo o histórico:**
   - Os indicadores são recalculados a partir de toda a Silver até a data de referência, para que médias e RSI antigos não sejam sobrescritos com valores nulos por falta de janela. O volume de dados (poucos ativos, frequência diária) torna esse custo desprezível.
8. **Resiliência e Observabilidade:**
   - A extração aplica retry local por ativo (para que uma falha pontual em um ticker não derrube os demais), enquanto o Airflow aplica `retries=3` com `retry_exponential_backoff=True`.
   - Callbacks de ciclo de vida (`on_retry_callback`, `on_failure_callback`, `on_success_callback`) gravam logs estruturados e auditam cada execução na tabela `monitoring.pipeline_runs`.

---

## 5. Como Executar do Zero

### Pré-requisitos
- Docker e Docker Compose instalados.

### Passo 1: Clonar o repositório e subir os containers
```bash
git clone https://github.com/hgms2402/finops-medallion-orchestrator.git
cd finops-medallion-orchestrator

# (Opcional) Personalizar variáveis de ambiente
cp .env.example .env

# Subir toda a stack (Airflow, Postgres DW e Adminer)
docker compose up -d --build
```

Aguarde ~30–60 segundos para o serviço `airflow-init` concluir as migrações do banco e criar o usuário administrador.

Se as portas 8080, 8081 ou 5433 já estiverem em uso, altere `AIRFLOW_PORT`, `ADMINER_PORT` ou `DW_HOST_PORT` no arquivo `.env`.

### Passo 2: Acessar as Interfaces
- **Apache Airflow UI:** http://localhost:8080
  - **Usuário:** `admin` | **Senha:** `admin`
- **Adminer (Visualizador do Data Warehouse):** http://localhost:8081
  - **Sistema:** **`PostgreSQL`** *(atenção: o padrão do Adminer vem em MySQL — se não trocar para PostgreSQL, dará `Connection refused`)*
  - **Servidor:** `postgres-dw` *(sem porta)*
  - **Usuário:** `finops` | **Senha:** `finops_secret` | **Base de dados:** `finops_dw`

### Passo 3: Disparar o Pipeline
1. Acesse a UI do Airflow em http://localhost:8080.
2. Localize a DAG **`finops_medallion_pipeline`** (ela já inicia ativa).
3. Clique no botão **Trigger DAG** (ícone ▶) para executar imediatamente e acompanhe o progresso em **Graph View** e **Logs**.

### Passo 4: Validar Idempotência e Resultados no DW
Execute no Adminer (ou via `docker compose exec postgres-dw psql -U finops -d finops_dw`):

```sql
-- 1. Conferir volume por camada (re-execute a DAG e confirme que os números não duplicam)
SELECT 'silver.stock_quotes' AS tabela, COUNT(*) AS linhas FROM silver.stock_quotes
UNION ALL
SELECT 'gold.technical_indicators', COUNT(*) FROM gold.technical_indicators
UNION ALL
SELECT 'gold.market_daily_summary', COUNT(*) FROM gold.market_daily_summary
UNION ALL
SELECT 'monitoring.market_alerts', COUNT(*) FROM monitoring.market_alerts;

-- 2. Últimos indicadores técnicos por ativo
SELECT DISTINCT ON (ticker)
    ticker, market, trade_date, close_price, daily_return_pct,
    sma_7, sma_21, rsi_14, trend_signal
FROM gold.technical_indicators
ORDER BY ticker, trade_date DESC;

-- 3. Alertas gerados
SELECT trade_date, ticker, alert_type, severity, metric_value, message
FROM monitoring.market_alerts
ORDER BY trade_date DESC, severity;

-- 4. Auditoria de execuções (callbacks do Airflow)
SELECT dag_id, run_id, task_id, event_type, try_number, logged_at
FROM monitoring.pipeline_runs
ORDER BY logged_at DESC
LIMIT 20;
```

### Simular uma falha (retry e callbacks)
```bash
TICKERS=INVALIDO.SA docker compose up -d      # recria os serviços com um ativo inexistente
# Dispare a DAG: extract_bronze_quotes fica "up_for_retry" e o evento é gravado em monitoring.pipeline_runs
docker compose up -d                          # volta à configuração normal
```

### Passo 5: Executar os Testes Automatizados
```bash
docker compose exec airflow-scheduler pytest -v /opt/airflow/tests
```
*(Ou localmente em um ambiente Python com `pip install -r requirements.txt && pytest -v`.)*

### Encerrar o ambiente
```bash
docker compose down          # preserva volumes/dados
docker compose down -v       # remove containers e volumes
```

---

## 6. Estrutura do Repositório

```text
finops-medallion-orchestrator/
├── dags/
│   └── financial_medallion_dag.py   # DAG Airflow (TaskFlow API, agendamento, retries, callbacks)
├── src/
│   ├── config.py                    # Configurações via variáveis de ambiente
│   ├── db.py                        # Conexão transacional e UPSERT em lote no Postgres DW
│   ├── callbacks.py                 # Callbacks de ciclo de vida (RETRY, FAILURE, SUCCESS)
│   └── pipeline/
│       ├── bronze.py                # Extração Yahoo Finance -> Parquet particionado atômico
│       ├── silver.py                # Limpeza, tipagem, classificação de mercado e UPSERT
│       ├── gold.py                  # Indicadores técnicos (SMA, EMA, RSI, Bollinger) e resumo
│       └── alerts.py                # Motor de regras de alerta idempotente + webhook opcional
├── sql/
│   └── init_dw.sql                  # DDL dos schemas silver, gold e monitoring
├── tests/
│   ├── test_silver_cleaning.py      # Testes unitários da camada Silver
│   ├── test_indicators.py           # Testes unitários dos indicadores Gold
│   ├── test_alerts.py               # Testes unitários das regras de alerta
│   └── test_upsert_sql.py           # Consistência entre colunas e valores dos INSERTs
├── Dockerfile                       # Imagem customizada do Apache Airflow 2.9
├── docker-compose.yml               # Stack completa (Airflow + Postgres DW + Adminer)
├── requirements.txt                 # Dependências Python fixadas
├── .env.example                     # Modelo de variáveis de ambiente
└── README.md                        # Documentação completa do projeto
```

---

## 7. Apresentação (Pitch em Vídeo)

- **Link do vídeo (5 a 10 minutos):** https://drive.google.com/file/d/1ADAFib_NV7LvJLhmnLKad8CXRgSuqWAk/view?usp=sharing
- **Acesso:** Google Drive, aberto a qualquer pessoa com o link (sem necessidade de solicitar permissão).
