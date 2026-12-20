# Pipeline de Dados CoinGecko — Apache Airflow, dbt e SQL Server

> **Nota sobre o nome do repositório:** Embora o repositório tenha sido criado originalmente sob o nome `Pepiline_Open-Meteo`, a arquitetura e o código implementados correspondem a uma **pipeline completa de Engenharia de Dados (ETL + Data Quality)** voltada à ingestão, tratamento, carga e validação de métricas de mercado de criptomoedas consumidas a partir da **API pública da CoinGecko**.

---

## Sumário

1. [Visão Geral do Projeto](#visão-geral-do-projeto)
2. [Arquitetura e Fluxo de Dados](#arquitetura-e-fluxo-de-dados)
3. [Tecnologias Utilizadas](#tecnologias-utilizadas)
4. [Estrutura de Diretórios](#estrutura-de-diretórios)
5. [Lógica Detalhada da Pipeline (`dag_coingecko`)](#lógica-detalhada-da-pipeline-dag_coingecko)
   - [1. Extração (`Extract-Data-Coingecko`)](#1-extração-extract-data-coingecko)
   - [2. Transformação (`Treatment-Data-Coingecko`)](#2-transformação-treatment-data-coingecko)
   - [3. Pré-Carga e DDL (`Pre-Load-Data`)](#3-pré-carga-e-ddl-pre-load-data)
   - [4. Carga (`Load-Data`)](#4-carga-load-data)
   - [5. Qualidade de Dados (`Test-Data-Coingecko`)](#5-qualidade-de-dados-test-data-coingecko)
6. [Modelo de Dados e Dicionário (De-Para)](#modelo-de-dados-e-dicionário-de-para)
7. [Camada dbt (`projeto_coingecko`)](#camada-dbt-projeto_coingecko)
8. [Análise Exploratória (`analystics_api.ipynb`)](#análise-exploratória-analystics_apiipynb)
9. [Infraestrutura Docker Compose](#infraestrutura-docker-compose)
10. [Como Configurar e Executar](#como-configurar-e-executar)
11. [Pontos de Atenção e Oportunidades de Evolução](#pontos-de-atenção-e-oportunidades-de-evolução)
12. [Licença](#licença)

---

## Visão Geral do Projeto

Este projeto implementa uma pipeline end-to-end de dados financeiros de criptomoedas que integra **orquestração distribuída**, **processamento em Python**, **persistência relacional em SQL Server** e **testes automatizados de qualidade de dados com dbt**.

O fluxo automatizado realiza:

- **Consumo da API CoinGecko** (`/api/v3/coins/markets`), trazendo cotações em Real Brasileiro (`BRL`), capitalização de mercado, volume negociado, oferta circulante, máximas/mínimas diárias e históricas, além de variações percentuais (1h, 24h e 7d).
- **Normalização e limpeza** de payloads JSON aninhados usando **Pandas**, descartando atributos redundantes, tratando valores nulos (`NaN` → `None`), renomeando colunas para o padrão de negócio em português e arredondando quantidades circulantes.
- **Gestão idempotente de tabela destino** no **Microsoft SQL Server** (`Financial.dbo.Tb_Coingecko_Markets`) via macro **dbt Core (`dbt-sqlserver`)**, criando a tabela automaticamente caso não exista ou limpando registros anteriores (`TRUNCATE`) antes da carga.
- **Carga em lote de alta performance** utilizando **SQLAlchemy + pyodbc** com `fast_executemany=True`.
- **Validação pós-carga (Data Quality)** por meio de **testes singulares em dbt**, garantindo ausência de siglas/nomes nulos, validade da posição no ranking global e inexistência de volumes circulantes negativos.

---

## Arquitetura e Fluxo de Dados

### Visão Macro da Arquitetura

```mermaid
flowchart LR
    API["API CoinGecko\n/api/v3/coins/markets"] -->|HTTP GET JSON| AF["Apache Airflow 2.7.1\n(CeleryExecutor + Redis + Postgres)"]
    AF -->|Pandas Transform\nvia TaskFlow & XCom| AF
    AF -->|dbt run-operation\nvalida_tabela| DBT["dbt Core 1.8.7\n(dbt-sqlserver)"]
    DBT -->|CREATE / TRUNCATE| SQL[("Microsoft SQL Server\nDB: Financial\ndbo.Tb_Coingecko_Markets")]
    AF -->|SQLAlchemy + pyodbc\nfast_executemany=True| SQL
    AF -->|dbt test\nData Quality| DBT
    DBT -->|Singular Tests SQL| SQL
```

### Grafo de Execução da DAG (`dag_coingecko`)

A DAG foi estruturada em **5 `TaskGroup`s** com **execução paralela** entre a preparação da tabela destino (`Pre-Load-Data`) e o fluxo de extração/tratamento (`Extract-Data-Coingecko` → `Treatment-Data-Coingecko`), convergindo na carga (`Load-Data`) e finalizando na bateria sequencial de testes (`Test-Data-Coingecko`):

```mermaid
flowchart TD
    subgraph G1["TaskGroup: Extract-Data-Coingecko"]
        T1["read_data_coingecko\n(HTTP GET + raise_for_status)"]
    end

    subgraph G2["TaskGroup: Treatment-Data-Coingecko"]
        T2["drop_column\n(json_normalize + drop 17 cols + NaN->None)"]
        T3["rename_columns\n(Renomeação EN -> PT-BR)"]
        T4["adequadacao_quantidade\n(Round 0 em QuantidadeMoedasCirculando)"]
        T2 --> T3 --> T4
    end

    subgraph G3["TaskGroup: Pre-Load-Data"]
        T5["verificar-existencia-tabela-Tb_Coingecko_Markets\n(BashOperator: dbt run-operation valida_tabela)"]
    end

    subgraph G4["TaskGroup: Load-Data"]
        T6["load_data_coingecko\n(df.to_sql -> dbo.Tb_Coingecko_Markets)"]
    end

    subgraph G5["TaskGroup: Test-Data-Coingecko"]
        T7["valida-nome-null\n(dbt test --select name_null)"]
        T8["valida-posicao-rank_null\n(dbt test --select posicaorankink_null)"]
        T9["valida_quantidade_negativa\n(dbt test --select quantidade_negativa)"]
        T7 --> T8 --> T9
    end

    G1 --> G2
    G2 --> G4
    G3 --> G4
    G4 --> G5
```

---

## Tecnologias Utilizadas

| Categoria | Tecnologia / Ferramenta | Versão / Detalhe | Papel no Projeto |
| :--- | :--- | :--- | :--- |
| **Orquestração** | Apache Airflow | `2.7.1` (`CeleryExecutor`) | Orquestração da DAG (`TaskFlow API`, `TaskGroup`, `BashOperator`, `BaseHook`, `XCom`). |
| **Mensageria (Broker)** | Redis | `redis:latest` | Broker de filas do `CeleryExecutor` para distribuição de tasks aos workers. |
| **Metadados Airflow** | PostgreSQL | `postgres:13` | Banco de metadados do Airflow e result backend do Celery. |
| **Containerização** | Docker & Docker Compose | Compose `3.8` | Provisionamento local dos serviços do Airflow, Redis, Postgres e Flower. |
| **Linguagem Principal** | Python | `3.x` | Extração HTTP, manipulação tabular e persistência no banco de dados. |
| **Extração HTTP** | `requests` | - | Requisições REST à API da CoinGecko com parâmetros de consulta e validação de status. |
| **Manipulação de Dados** | `pandas` | - | Achamento de JSON (`json_normalize`), filtragem de colunas, renomeação, arredondamento e escrita SQL. |
| **Conexão & Carga SQL** | `SQLAlchemy` + `pyodbc` | `ODBC Driver 18 for SQL Server` | Engine de conexão ODBC com `fast_executemany=True` para inserção otimizada. |
| **Banco de Dados Destino** | Microsoft SQL Server | DB `Financial`, Schema `dbo` | Armazenamento analítico da tabela `Tb_Coingecko_Markets`. |
| **DDL & Data Quality** | dbt Core + `dbt-sqlserver` | dbt `1.8.7` | Macros Jinja/T-SQL para verificação/criação/limpeza de tabela e testes singulares pós-carga. |
| **Análise Exploratória** | Jupyter Notebook | `analystics_api.ipynb` | Exploração do schema da API, detecção de nulos e prototipação das transformações. |

---

## Estrutura de Diretórios

```text
Pepiline_Open-Meteo/
├── analystics/
│   └── analystics_api.ipynb               # Notebook exploratório da API CoinGecko e protótipo do tratamento
├── config/                                # Diretório mapeado de configurações extras do Airflow
├── dags/
│   └── dags_coingecko.py                  # Definição completa da DAG 'dag_coingecko' (ETL + dbt)
├── logs/                                  # Logs gerados pelos containers do Airflow (scheduler/workers)
├── plugins/                               # Diretório mapeado de plugins customizados do Airflow
├── projeto_coingecko/                     # Projeto dbt Core (adapter: sqlserver)
│   ├── analyses/                          # Análises SQL ad-hoc (vazio)
│   ├── macros/
│   │   ├── criacao_tabela_coingeck.sql    # Macro standalone: CREATE TABLE dbo.Tb_Coingecko_Markets
│   │   ├── limpeza_tabela_coingecko.sql   # Macro auxiliar: TRUNCATE TABLE Financial.dbo.coingecko_markets
│   │   └── verificar_tabela.sql           # Macro ativa: valida existência (TRUNCATE ou CREATE TABLE)
│   ├── models/
│   │   └── schema.yml                     # Declaração da source 'coingecko' -> dbo.Tb_coingecko_markets
│   ├── seeds/                             # Arquivos CSV estáticos (vazio)
│   ├── snapshots/                         # Snapshots SCD Type 2 (.gitkeep)
│   ├── tests/
│   │   ├── name_null.sql                  # Teste singular: Sigla ou Nome não podem ser nulos
│   │   ├── posicaorankink_null.sql        # Teste singular: PosicaoMoedaRankingGlobal não nula e > 0
│   │   └── quantidade_negativa.sql        # Teste singular: QuantidadeMoedasCirculando >= 0
│   └── dbt_project.yml                    # Configuração do projeto dbt ('projeto_coingecko')
├── .vscode/
│   └── settings.json                      # Configurações de ambiente Python no VS Code
├── .gitignore                             # Regras de arquivos ignorados pelo Git
├── docker-compose.yaml                    # Stack completa do Apache Airflow (CeleryExecutor)
├── LICENSE                                # Licença MIT
└── README.md                              # Documentação técnica do projeto
```

---

## Lógica Detalhada da Pipeline (`dag_coingecko`)

A DAG é definida em `dags/dags_coingecko.py` com os seguintes parâmetros globais:

- **`dag_id`**: `'dag_coingecko'`
- **`schedule`**: `None` (acionamento manual/sob demanda)
- **`catchup`**: `False`
- **`start_date`**: `datetime(2026, 12, 12)`

A comunicação de dados entre as tasks Python utiliza o mecanismo nativo da **TaskFlow API** (via **XCom**), serializando os DataFrames tratados como listas de dicionários (`df.to_dict(orient='records')`).

---

### 1. Extração (`Extract-Data-Coingecko`)

- **Task**: `read_data_coingecko`
- **Credenciais / Endpoint**: Recupera a URL base da conexão cadastrada no Airflow com ID `CoinGecko` via `BaseHook.get_connection('CoinGecko').host` (ex.: `https://api.coingecko.com/api/v3/coins/markets`).
- **Parâmetros padrão da requisição `GET`**:

| Parâmetro | Valor Padrão | Descrição |
| :--- | :--- | :--- |
| `vs_currency` | `'brl'` | Moeda de referência para cotações e capitalização (Real Brasileiro). |
| `order` | `'market_cap_desc'` | Ordenação decrescente por capitalização de mercado. |
| `per_page` | `100` | Quantidade de ativos retornados por página. |
| `page` | `2` | Página consultada (equivale às posições **101 a 200** do ranking global). |
| `price_change_percentage` | `'1h,24h,7d'` | Solicita campos extras de variação percentual para 1 hora, 24 horas e 7 dias. |

- **Validação**: Chama `response.raise_for_status()` para falhar imediatamente a task em caso de erro HTTP (como `429 Too Many Requests` ou `5xx`) e retorna o JSON parseado (`response.json()`).

---

### 2. Transformação (`Treatment-Data-Coingecko`)

Composto por **3 tasks sequenciais**, cada uma responsável por uma etapa clara de transformação:

#### Etapa 2.1 — `drop_column` (`trigger_rule=TriggerRule.ONE_SUCCESS`)
1. Converte o JSON em DataFrame tabular utilizando `pd.json_normalize(response_coingecko)`, o que expande automaticamente objetos aninhados como `roi` em `roi.times`, `roi.currency` e `roi.percentage` (totalizando 32 colunas brutas).
2. Remove **17 colunas** que não compõem o modelo analítico final:
   - Metadados e mídia: `id`, `image`, `last_updated`
   - Oferta e avaliação diluída: `fully_diluted_valuation`, `total_supply`, `max_supply`
   - Variações de market cap e datas/percentuais de extremos: `market_cap_change_24h`, `market_cap_change_percentage_24h`, `ath_change_percentage`, `ath_date`, `atl_change_percentage`, `atl_date`
   - Duplicidade de variação 24h: `price_change_percentage_24h_in_currency`
   - Objeto ROI e subcampos normalizados: `roi`, `roi.times`, `roi.currency`, `roi.percentage`
3. **Sanitização de nulos**: Executa `df.astype('object').where(pd.notnull(df), None)` para converter `NaN` do NumPy/Pandas em `None` nativo do Python — garantindo serialização JSON válida no XCom e compatibilidade com `NULL` no SQL Server.

#### Etapa 2.2 — `rename_columns`
- Mapeia as **15 colunas** remanescentes dos nomes técnicos em inglês da API para nomes padronizados em português (PascalCase), facilitando o consumo em dashboards e consultas de negócio.
- Reaplica a sanitização `NaN -> None` antes de devolver os registros ao XCom.

#### Etapa 2.3 — `adequadacao_quantidade`
- Arredonda a coluna `QuantidadeMoedasCirculando` para **0 casas decimais** (`.round(0)`), eliminando frações decimais excessivas na oferta circulante.
- Reaplica a sanitização `NaN -> None` e envia o dataset final pronto para carga.

---

### 3. Pré-Carga e DDL (`Pre-Load-Data`)

Executa **em paralelo** com os grupos de extração e transformação:

- **Task**: `verificar-existencia-tabela-Tb_Coingecko_Markets` (`BashOperator`)
  - Diretório de trabalho (`cwd`): `/opt/airflow/projeto_coingecko`
  - Comando executado: `dbt run-operation valida_tabela`
  - **Lógica T-SQL (`macros/verificar_tabela.sql`)**:
    - Consulta o catálogo `sys.tables` verificando se existe tabela com nome compatível com `Tb_Coingecko_Markets`.
    - **Se já existir**: executa `TRUNCATE TABLE dbo.Tb_Coingecko_Markets` para esvaziar os dados da execução anterior.
    - **Se não existir**: executa `CREATE TABLE dbo.Tb_Coingecko_Markets (...)` com todos os 15 campos tipados explicitamente.

- **Construção da Engine SQL Server (`criacao_engine`)**:
  - Lê a conexão Airflow `db-finacial-coingecko` (`host`, `login`, `password` e `extra_dejson`).
  - Obtém do JSON `Extras` o `driver` (padrão: `ODBC Driver 18 for SQL Server`) e `TrustServerCertificate` (padrão: `yes`).
  - Monta a connection string ODBC para o banco `Financial`, codifica com `urllib.parse.quote_plus` e instancia a engine SQLAlchemy:
    ```python
    create_engine(f'mssql+pyodbc:///?odbc_connect={params}', fast_executemany=True)
    ```
  - O parâmetro `fast_executemany=True` habilita envio em lote (batch binding) no `pyodbc`, acelerando substancialmente a gravação no SQL Server.

---

### 4. Carga (`Load-Data`)

- **Task**: `load_data_coingecko` (`trigger_rule=TriggerRule.ONE_SUCCESS`)
- Recebe `data_adequadacao` via XCom e utiliza a engine configurada para SQL Server.
- Reconstrói o DataFrame, garante a conversão `NaN -> None` e persiste os 100 registros no destino via Pandas:
  ```python
  df.to_sql(
      'Tb_Coingecko_Markets',
      con=engine,
      schema='dbo',
      if_exists='replace',
      index=False
  )
  ```

---

### 5. Qualidade de Dados (`Test-Data-Coingecko`)

Após a conclusão de `Load-Data`, três `BashOperator` executam testes singulares do dbt **em sequência** dentro de `/opt/airflow/projeto_coingecko`:

1. **`valida-nome-null`** → `dbt test --select name_null`
   - Garante que nenhuma criptomoeda foi carregada sem identificação (`Sigla IS NULL OR Nome IS NULL`).
2. **`valida-posicao-rank_null`** → `dbt test --select posicaorankink_null`
   - Garante integridade da classificação global (`PosicaoMoedaRankingGlobal IS NULL OR PosicaoMoedaRankingGlobal <= 0`).
3. **`valida_quantidade_negativa`** → `dbt test --select quantidade_negativa`
   - Garante consistência econômica básica da oferta em circulação (`QuantidadeMoedasCirculando < 0`).

> No dbt, cada teste singular é uma consulta `SELECT` que busca **registros inválidos**. O teste é aprovado (`PASS`) quando retorna **0 linhas** e falha (`ERROR`) caso encontre qualquer violação, interrompendo a cadeia de tasks e sinalizando o erro no Airflow.

---

## Modelo de Dados e Dicionário (De-Para)

**Tabela destino:** `Financial.dbo.Tb_Coingecko_Markets`

| # | Campo Original (API CoinGecko) | Coluna Destino (SQL Server) | Tipo DDL (Macro dbt) | Nulabilidade | Transformação / Descrição |
| :-: | :--- | :--- | :--- | :-: | :--- |
| 1 | `symbol` | `Sigla` | `NVARCHAR(50)` | `NOT NULL` | Ticker/sigla da criptomoeda (ex.: `kcs`, `fil`, `vet`). |
| 2 | `name` | `Nome` | `NVARCHAR(150)` | `NOT NULL` | Nome comercial do ativo (ex.: `KuCoin`, `Filecoin`). |
| 3 | `current_price` | `PrecoUnitario` | `DECIMAL(28, 10)` | `NULL` | Preço unitário atual em `BRL`. |
| 4 | `market_cap` | `CapitalizacaoMercado` | `BIGINT` | `NULL` | Valor total de mercado em `BRL`. |
| 5 | `market_cap_rank` | `PosicaoMoedaRankingGlobal` | `INT` | `NULL` | Posição no ranking global por capitalização. |
| 6 | `total_volume` | `VolumeTotal` | `DECIMAL(28, 4)` | `NULL` | Volume financeiro negociado nas últimas 24h em `BRL`. |
| 7 | `high_24h` | `MaiorPreconoDia` | `DECIMAL(28, 10)` | `NULL` | Maior cotação registrada nas últimas 24h. |
| 8 | `low_24h` | `MenorPreconoDia` | `DECIMAL(28, 10)` | `NULL` | Menor cotação registrada nas últimas 24h. |
| 9 | `price_change_24h` | `DiferencaPreconoDia` | `DECIMAL(28, 10)` | `NULL` | Variação absoluta de preço em 24h (`BRL`). |
| 10 | `price_change_percentage_24h` | `VariacaoPercentualnoDia` | `DECIMAL(18, 6)` | `NULL` | Variação percentual do preço em 24h (%). |
| 11 | `circulating_supply` | `QuantidadeMoedasCirculando` | `DECIMAL(28, 4)` | `NULL` | Oferta circulante no mercado (**arredondada com `.round(0)`**). |
| 12 | `ath` | `MaiorPrecoHistorico` | `DECIMAL(28, 10)` | `NULL` | All-Time High — maior preço histórico registrado (`BRL`). |
| 13 | `atl` | `MenorPrecoHistorico` | `DECIMAL(28, 10)` | `NULL` | All-Time Low — menor preço histórico registrado (`BRL`). |
| 14 | `price_change_percentage_1h_in_currency` | `VariacaoPercentualUltimaHora` | `DECIMAL(18, 6)` | `NULL` | Variação percentual na última 1 hora em `BRL` (%). |
| 15 | `price_change_percentage_7d_in_currency` | `VariacaoPercentualUltimaSemana` | `DECIMAL(18, 6)` | `NULL` | Variação percentual nos últimos 7 dias em `BRL` (%). |

---

## Camada dbt (`projeto_coingecko`)

O projeto dbt localizado em `projeto_coingecko/` está configurado em `dbt_project.yml` com:

- **`name`**: `'projeto_coingecko'`
- **`version`**: `'1.0.0'`
- **`profile`**: `'projeto_coingecko'` (adaptador `sqlserver`, dbt `1.8.7`)

### Source Configurada (`models/schema.yml`)

Define a fonte `coingecko`, apontando para o schema `dbo` e tabela `Tb_coingecko_markets`, referenciada nos testes via `{{ source('coingecko', 'Tb_coingecko_markets') }}`.

### Macros Disponíveis (`macros/`)

| Arquivo | Nome da Macro | Função | Uso na DAG |
| :--- | :--- | :--- | :---: |
| `verificar_tabela.sql` | `valida_tabela()` | Verifica existência de `Tb_Coingecko_Markets` em `sys.tables`; executa `TRUNCATE` se existir ou `CREATE TABLE` se não existir. | Ativa (`Pre-Load-Data`) |
| `criacao_tabela_coingeck.sql` | `criacao_tabela_coingecko()` | Cria diretamente `dbo.Tb_Coingecko_Markets` com o schema completo. | Utilitária / Manual |
| `limpeza_tabela_coingecko.sql` | `limpeza_tabela()` | Executa `TRUNCATE TABLE Financial.dbo.coingecko_markets`. | Legado / Manual |

### Testes Singulares (`tests/`)

| Arquivo | Regra Validada (Condição de Falha) |
| :--- | :--- |
| `name_null.sql` | `WHERE Sigla IS NULL OR Nome IS NULL` |
| `posicaorankink_null.sql` | `WHERE PosicaoMoedaRankingGlobal IS NULL OR PosicaoMoedaRankingGlobal <= 0` |
| `quantidade_negativa.sql` | `WHERE QuantidadeMoedasCirculando < 0` |

---

## Análise Exploratória (`analystics_api.ipynb`)

O notebook em `analystics/analystics_api.ipynb` documenta o processo de descoberta e validação antes da construção da DAG:

1. Requisição de teste à URL completa da CoinGecko (`vs_currency=brl`, `order=market_cap_desc`, `per_page=100`, `page=2`, `price_change_percentage=1h,24h,7d`).
2. Inspeção das 32 colunas obtidas após `pd.json_normalize(data)`.
3. Eliminação progressiva das 17 colunas descartáveis e verificação de tipos/contagem não-nula com `df.info()`.
4. Identificação de colunas com valores `NaN` (`price_change_24h`, `price_change_percentage_24h`, `price_change_percentage_1h_in_currency`), justificando a etapa de tratamento de nulos na DAG.
5. Prototipação do dicionário de renomeação para português, arredondamento de `QuantidadeMoedasCirculando` e consulta pontual de validação (ex.: filtro `df.loc[df['Sigla'] == 'fil', :]`).

---

## Infraestrutura Docker Compose

O arquivo `docker-compose.yaml` provisiona um cluster local completo do **Apache Airflow 2.7.1** com `CeleryExecutor`:

| Serviço | Imagem / Comando | Porta | Responsabilidade |
| :--- | :--- | :-: | :--- |
| `postgres` | `postgres:13` | Interna (`5432`) | Banco de metadados do Airflow e result backend do Celery (volume `postgres-db-volume`). |
| `redis` | `redis:latest` | Interna (`6379`) | Message broker para enfileiramento de tarefas do Celery. |
| `airflow-init` | `airflow version` + migrações | — | Valida recursos (4 GB RAM / 2 CPUs / 10 GB disco), executa migração do banco e cria usuário admin padrão (`airflow`/`airflow`). |
| `airflow-webserver` | `webserver` | `8080:8080` | Interface web e API REST do Airflow. |
| `airflow-scheduler` | `scheduler` | Interna (`8974` health) | Faz parsing das DAGs e agenda execução das tasks. |
| `airflow-worker` | `celery worker` | — | Executa efetivamente as tasks Python e os comandos `dbt` via `BashOperator`. |
| `airflow-triggerer` | `triggerer` | — | Suporte a operadores assíncronos/deferrable. |
| `airflow-cli` *(profile `debug`)* | `airflow` | — | Container auxiliar para comandos CLI de diagnóstico. |
| `flower` *(profile `flower`)* | `celery flower` | `5555:5555` | Painel web opcional para monitoramento em tempo real dos workers Celery. |

### Volumes Mapeados no Airflow

```yaml
volumes:
  - ${AIRFLOW_PROJ_DIR:-.}/dags:/opt/airflow/dags
  - ${AIRFLOW_PROJ_DIR:-.}/logs:/opt/airflow/logs
  - ${AIRFLOW_PROJ_DIR:-.}/config:/opt/airflow/config
  - ${AIRFLOW_PROJ_DIR:-.}/plugins:/opt/airflow/plugins
  - ${AIRFLOW_PROJ_DIR:-.}/projeto_coingecko:/opt/airflow/projeto_coingecko
  - ~/.dbt:/opt/airflow/.dbt
```

A variável de ambiente `DBT_PROFILES_DIR: /opt/airflow/.dbt` direciona automaticamente os comandos `dbt` executados dentro dos containers para o arquivo `profiles.yml` montado do host.

---

## Como Configurar e Executar

### 1. Pré-requisitos

- **Docker** e **Docker Compose** instalados (recomendado mínimo de **4 GB RAM**, **2 CPUs** e **10 GB livres**).
- Uma instância acessível do **Microsoft SQL Server** com o banco de dados `Financial` criado.
- **Dependências extras nos containers do Airflow**: Como a imagem oficial `apache/airflow:2.7.1` não inclui por padrão o driver ODBC da Microsoft nem o `dbt-sqlserver`, certifique-se de utilizar uma imagem estendida (`AIRFLOW_IMAGE_NAME` ou `Dockerfile` com `build: .` no `docker-compose.yaml`) contendo:
  - Pacote de sistema: `msodbcsql18` + `unixodbc-dev`
  - Pacotes Python: `dbt-core==1.8.7`, `dbt-sqlserver`, `pyodbc`, `sqlalchemy`, `pandas`, `requests`, `apache-airflow-providers-common-sql`

### 2. Configurar o Profile do dbt (`~/.dbt/profiles.yml`)

Crie ou atualize o arquivo `~/.dbt/profiles.yml` na sua máquina host (que é montado em `/opt/airflow/.dbt` nos containers):

```yaml
projeto_coingecko:
  target: dev
  outputs:
    dev:
      type: sqlserver
      driver: 'ODBC Driver 18 for SQL Server'
      server: '<HOST_DO_SQL_SERVER>'
      port: 1433
      database: Financial
      schema: dbo
      user: '<USUARIO_SQL>'
      password: '<SENHA_SQL>'
      trust_cert: true
      threads: 4
```

> **Dica de rede Docker:** Caso o SQL Server esteja rodando na própria máquina host (Windows/macOS), utilize `host.docker.internal` como endereço do servidor tanto no `profiles.yml` quanto na Connection do Airflow.

### 3. Inicializar e Subir o Ambiente Airflow

Na raiz do projeto, execute:

```bash
# 1. Inicializa o banco de metadados e cria o usuário padrão (airflow / airflow)
docker compose up airflow-init

# 2. Sobe todos os serviços em segundo plano
docker compose up -d

# (Opcional) Subir com painel Flower de monitoramento do Celery na porta 5555
docker compose --profile flower up -d
```

Acesse a interface web do Airflow em: **http://localhost:8080** (usuário/senha padrão: `airflow` / `airflow`).

### 4. Configurar as Connections no Airflow

Na interface web, acesse **Admin → Connections** e cadastre as duas conexões exigidas pela DAG:

1. **Conexão com a API CoinGecko**
   - **Connection Id**: `CoinGecko`
   - **Connection Type**: `HTTP`
   - **Host**: `https://api.coingecko.com/api/v3/coins/markets`

2. **Conexão com o Microsoft SQL Server**
   - **Connection Id**: `db-finacial-coingecko`
   - **Connection Type**: `Microsoft SQL Server` (ou `Generic`)
   - **Host**: `<HOST_DO_SQL_SERVER>` (ex.: `host.docker.internal`)
   - **Login**: `<USUARIO_SQL>`
   - **Password**: `<SENHA_SQL>`
   - **Extra** (JSON):
     ```json
     {
       "driver": "ODBC Driver 18 for SQL Server",
       "TrustServerCertificate": "yes"
     }
     ```

### 5. Executar a Pipeline

1. Na tela inicial do Airflow, localize a DAG **`dag_coingecko`**.
2. Despause a DAG (toggle para ativo).
3. Clique em **Trigger DAG** (botão *Play*) para disparar uma execução manual.
4. Acompanhe na visualização **Graph** a execução dos 5 grupos (`Extract-Data-Coingecko`, `Treatment-Data-Coingecko`, `Pre-Load-Data`, `Load-Data` e `Test-Data-Coingecko`).

### 6. Comandos dbt para Execução Manual (Debug)

Caso deseje testar o projeto dbt diretamente dentro do container `airflow-worker`:

```bash
# Validar conexão com o SQL Server
docker compose exec airflow-worker bash -c "cd /opt/airflow/projeto_coingecko && dbt debug"

# Executar a macro de verificação/criação/truncagem da tabela
docker compose exec airflow-worker bash -c "cd /opt/airflow/projeto_coingecko && dbt run-operation valida_tabela"

# Rodar todos os testes de qualidade de dados
docker compose exec airflow-worker bash -c "cd /opt/airflow/projeto_coingecko && dbt test"
```

---

## Pontos de Atenção e Oportunidades de Evolução

Abaixo estão detalhes técnicos observados no código atual que servem como guia para evolução da pipeline em direção a um ambiente produtivo:

- **Preservação do DDL na carga (`if_exists='replace'` vs `'append'`)**: A macro `valida_tabela()` cria `dbo.Tb_Coingecko_Markets` com precisão controlada (`DECIMAL(28, 10)`, `NVARCHAR(50) NOT NULL`) e executa `TRUNCATE` antes da carga. Entretanto, `load_data_coingecko` usa `df.to_sql(..., if_exists='replace')`, o que dropa e recria a tabela com tipos inferidos pelo Pandas/SQLAlchemy. Alterar para `if_exists='append'` mantém intacto o DDL definido pelo dbt.
- **Instanciação da engine fora de uma task**: A função `criacao_engine()` é chamada no escopo de definição da DAG (dentro do `TaskGroup`), fazendo o Airflow consultar `BaseHook.get_connection('db-finacial-coingecko')` a cada ciclo de parsing do scheduler. Mover essa chamada para dentro da task `load_data_coingecko` segue as boas práticas do Airflow, reduz pressão no banco de metadados e evita erros de importação antes da criação da connection.
- **Regra de disparo (`TriggerRule.ONE_SUCCESS`) na carga**: Como `load_data` recebe dois ramos paralelos (`transformation_data` e `pre_load_data`), `TriggerRule.ONE_SUCCESS` pode iniciar a carga antes de ambos os ramos concluírem com sucesso. Utilizar `TriggerRule.ALL_SUCCESS` garante que tanto os dados transformados quanto a validação da tabela estejam concluídos antes da inserção.
- **Resiliência na remoção de colunas `roi.*`**: Em `drop_column`, caso nenhuma criptomoeda da página consultada possua dados aninhados no campo `roi`, o `pd.json_normalize()` não criará `roi.times`, `roi.currency` e `roi.percentage`, podendo gerar `KeyError`. Adicionar `errors='ignore'` no `df.drop(...)` (como já feito no notebook exploratório) evita esse cenário.
- **Paginação e histórico**: Atualmente a extração consulta apenas `page=2` (posições 101–200) e sobrescreve a tabela a cada execução. Como evolução natural, pode-se iterar sobre múltiplas páginas (ex.: `page=1..N` com respeito ao rate limit da CoinGecko), adicionar uma coluna `DataExtracao` (`DATETIME2`) para histórico temporal e configurar um `schedule` recorrente (ex.: `@hourly` ou `@daily`).
- **Padronização de identificadores**: Uniformizar grafias como o nome do repositório (`Pepiline_Open-Meteo`), ID da conexão (`db-finacial-coingecko`), nome do teste (`posicaorankink_null`) e capitalização da tabela (`Tb_Coingecko_Markets` vs `Tb_coingecko_markets`) previne problemas em instâncias SQL Server com *collation* case-sensitive.

---

## Licença

Este projeto está licenciado sob a **MIT License** — consulte o arquivo [LICENSE](LICENSE) para mais detalhes.
