# Contents

- [Contents](#contents)
  - [ETL - Airflow](#etl---airflow)
  - [How to](#how-to)
  - [Services](#services)
  - [Recomendações por cenário](#recomendações-por-cenário)
  - [Config oficial Airflow (all docker services) e minimal config](#config-oficial-airflow-all-docker-services-e-minimal-config)
  - [.env](#env)
  - [NOTAS](#notas)

## ETL - Airflow

Proj ETL com Airflow versão 2.8.1. Há vários serviços/componentes do Airflow que podem mudar dependendo da versão. Para a 2.8.1:

```bash
etl-airflow/
├─ airflow/
│  ├─ config/
│  ├─ dags/
│  │  └─ ...
│  ├─ logs/
│  └─ plugins/
├─ docker/
│  └─ configs/
│     ├─ airflow/
│     │  ├─ Dockerfile
│     │  └─ requirements.txt
│     └─ postgres/
│        ├─ init.sql
│        ├─ pg_hba.conf
│        └─ postgresql.conf
├─ .dockerignore
├─ .gitignore
├─ .python-version
├─ airflow.compose.oficial.yaml
├─ docker-compose.yaml
├─ main.py
├─ pyproject.toml
└─ README.md
```

## How to

- DAGs vão em [`./airflow/dags/`](./airflow/dags/). De lá, copiadas para o container do Airflow.
- Caso alguma DAG utilize alguma dependência/lib python ainda não definida na build das imagens do Airflow, colocar no [requirements.txt](./docker/airflow/requirements.txt) para sererm copiadas/instaladas no [Dockerfile](./docker/airflow/Dockerfile).

Depois de colocar as DAGs ou atualizar libs:

```bash
docker-compose up -d --build
```

## Services

**Serviços simplificados (essenciais):**

- **1. webserver**
  - Interface web do Airflow (UI)
  - Permite visualizar, gerenciar e monitorar DAGs
  - Mostra logs, status de execução, gráficos
  - Necessário: Sim, para interagir visualmente
  - Porta padrão: `http://localhost:8080`

- **2. scheduler**
  - Cérebro do Airflow
  - Monitora as DAGs e agenda as tasks para execução
  - Verifica dependências e triggers
  - Envia tasks para o executor
  - Necessário: Sim, sem ele nada executa

- **3. init**
  - Serviço de inicialização (roda uma vez)
  - Cria o banco de dados
  - Cria o usuário admin
  - Configura permissões de pastas
  - Necessário: Sim, mas só na primeira vez

**Serviços completos (avançados):**

- **4. worker**
  - Executa as tasks propriamente ditas
  - Usado com `CeleryExecutor` ou `KubernetesExecutor`
  - Permite execução distribuída e paralela
  - Pode ter múltiplos workers para escalar
  - Quando usar: Produção com muitas DAGs/tasks paralelas
  - Não precisa com: LocalExecutor (scheduler executa tudo)

- **5. triggerer**
  - Gerencia tasks "deferrable" (assíncronas)
  - Libera recursos enquanto espera eventos externos
  - Exemplo: esperar arquivo em S3, webhook, sensor de longa duração
  - Usa menos recursos que sensors tradicionais
  - Quando usar: Se você usa operadores deferíveis (async)
  - Versão: Airflow 2.2+

- **6. dag-processor**
  - Separa o parsing das DAGs do scheduler
  - Melhora performance em ambientes com muitas DAGs
  - Scheduler fica focado apenas em agendar
  - Quando usar: 100+ DAGs ou DAGs complexas
  - Versão: Airflow 2.9+
  - Opcional: Scheduler faz isso por padrão

- **7. apiserver (parte do webserver na versão 2.8.1, mas em versões recentes é um serviço docker separado)**
  - REST API do Airflow
  - Permite integração programática
  - Trigger DAGs via API, consultar status, etc
  - Quando usar: Integrações externas, CI/CD
  - Nota: Já vem habilitado no webserver por padrão

- **8. cli**
  - Container para executar comandos ad-hoc
  - Útil para manutenção e debug
  - Exemplos: criar usuários, testar DAGs, backfill
  - Quando usar: Operações manuais
  - Opcional: Pode usar docker exec no webserver

- **9. flower**
  - Interface web para monitorar workers do Celery
  - Mostra tasks em execução, filas, workers ativos
  - Estatísticas de performance e latência
  - Permite inspecionar e gerenciar tasks
  - Quando usar: Se for usar `CeleryExecutor`, múltiplos workers distribuídos
  - Porta padrão: `http://localhost:5555`

## Recomendações por cenário

**Desenvolvimento local / pequeno:**

- webserver
- scheduler
- init
- postgres (banco)
- Executor: `LocalExecutor`

**Produção média:**

- webserver
- scheduler
- worker (2-3 instâncias)
- triggerer
- init
- postgres/redis
- Executor: `CeleryExecutor`

**Produção grande (100+ DAGs):**

- webserver (2+ instâncias)
- scheduler (2+ instâncias HA)
- dag-processor
- worker (5+ instâncias, auto-scaling)
- triggerer (2+ instâncias)
- init
- postgres (gerenciado)
- redis (gerenciado)
- Executor: `CeleryExecutor` ou `KubernetesExecutor`
- Flower

**Resumo prático:**

- **Se for começar:** Usar apenas webserver + scheduler + init
- **Se crescer (10+ DAGs rodando em paralelo):** Adicionar worker + triggerer
- **Se escalar muito:** Adicionar dag-processor

## Config oficial Airflow (all docker services) e minimal config

**Config completa (oficial):**

Copiar o [`docker-compose.yml`](./airflow.compose.oficial.yaml) da DOC oficial para a versão desejada (2.8.1) e editar conforme necessário:

```bash
curl -LfO 'https://airflow.apache.org/docs/apache-airflow/2.8.1/docker-compose.yaml'
```

**Config mínima:**

A conig mínima envolve apenas o `webserver`, `scheduler` e `init` (além do db olap).

```yaml
x-airflow-common:
  &airflow-common
  # In order to add custom dependencies or upgrade provider packages you can use your extended image.
  # Comment the image line, place your Dockerfile in the directory where you placed the docker-compose.yaml
  # and uncomment the "build" line below, Then run `docker-compose build` to build the images.
  
  # image: ${AIRFLOW_IMAGE_NAME:-apache/airflow:2.8.1}
  build:
    context: .
    dockerfile: ./docker/airflow/Dockerfile
  environment:
    &airflow-common-env
    AIRFLOW__DATABASE__SQL_ALCHEMY_CONN: postgresql+psycopg2://${POSTGRES_USER:-postgres}:${POSTGRES_PASSWORD:-postgres}@postgres:5432/${POSTGRES_DB:-postgres} # metadados (no serviço do postgres)
    AIRFLOW__CORE__FERNET_KEY: ''
    AIRFLOW__CORE__DAGS_ARE_PAUSED_AT_CREATION: 'true'
    AIRFLOW__CORE__LOAD_EXAMPLES: 'false'
    AIRFLOW__API__AUTH_BACKENDS: 'airflow.api.auth.backend.basic_auth,airflow.api.auth.backend.session'
    AIRFLOW__SCHEDULER__ENABLE_HEALTH_CHECK: 'true'
    _PIP_ADDITIONAL_REQUIREMENTS: ${_PIP_ADDITIONAL_REQUIREMENTS:-}
  volumes:
    - ${AIRFLOW_PROJ_DIR:-.}/dags:/opt/airflow/dags
    - ${AIRFLOW_PROJ_DIR:-.}/logs:/opt/airflow/logs
    - ${AIRFLOW_PROJ_DIR:-.}/config:/opt/airflow/config
    - ${AIRFLOW_PROJ_DIR:-.}/plugins:/opt/airflow/plugins
  user: "${AIRFLOW_UID:-50000}:0"
  depends_on:
    &airflow-common-depends-on
    postgres:
      condition: service_healthy
  networks:
    - airflow-net

services:
  postgres:
    image: postgres:17.4-alpine3.21
    container_name: postgres
    environment:
      POSTGRES_USER: ${POSTGRES_USER:-postgres}
      POSTGRES_PASSWORD: ${POSTGRES_PASSWORD:-postgres}
      POSTGRES_DB: ${POSTGRES_DB:-postgres}
    hostname: ${POSTGRES_HOST_NAME:-postgres}
    ports:
      - "5432:5432"
    volumes:
      # - ./docker/volumes/postgres:/var/lib/postgresql/data
      - postgres-db:/var/lib/postgresql/data
      - ./docker/postgres/pg_hba.conf:/etc/postgresql/pg_hba.conf
      - ./docker/postgres/postgresql.conf:/etc/postgresql/postgresql.conf
      - ./docker/postgres/init.sql:/docker-entrypoint-initdb.d/init.sql
    restart: unless-stopped
    healthcheck:
      test: ["CMD-SHELL", "pg_isready -U $POSTGRES_USER -d $POSTGRES_DB"]
      interval: 10s
      timeout: 5s
      retries: 5
    command: postgres -c config_file=/etc/postgresql/postgresql.conf
    networks:
      - airflow-net

  airflow-webserver:
    <<: *airflow-common
    command: webserver
    ports:
      - "8080:8080"
    healthcheck:
      test: ["CMD", "curl", "--fail", "http://localhost:8080/health"]
      interval: 30s
      timeout: 10s
      retries: 5
      start_period: 30s
    restart: always
    depends_on:
      <<: *airflow-common-depends-on
      airflow-init:
        condition: service_completed_successfully

  airflow-scheduler:
    <<: *airflow-common
    command: scheduler
    healthcheck:
      test: ["CMD", "curl", "--fail", "http://localhost:8974/health"]
      interval: 30s
      timeout: 10s
      retries: 5
      start_period: 30s
    restart: always
    depends_on:
      <<: *airflow-common-depends-on
      airflow-init:
        condition: service_completed_successfully

  airflow-init:
    <<: *airflow-common
    entrypoint: /bin/bash
    # yamllint disable rule:line-length
    command:
      - -c
      - |
        if [[ -z "${AIRFLOW_UID}" ]]; then
          echo
          echo -e "\033[1;33mWARNING!!!: AIRFLOW_UID not set!\e[0m"
          echo "If you are on Linux, you SHOULD follow the instructions below to set "
          echo "AIRFLOW_UID environment variable, otherwise files will be owned by root."
          echo "For other operating systems you can get rid of the warning with manually created .env file:"
          echo "    See: https://airflow.apache.org/docs/apache-airflow/stable/howto/docker-compose/index.html#setting-the-right-airflow-user"
          echo
        fi
        one_meg=1048576
        mem_available=$$(($$(getconf _PHYS_PAGES) * $$(getconf PAGE_SIZE) / one_meg))
        cpus_available=$$(grep -cE 'cpu[0-9]+' /proc/stat)
        disk_available=$$(df / | tail -1 | awk '{print $$4}')
        warning_resources="false"
        if (( mem_available < 4000 )) ; then
          echo
          echo -e "\033[1;33mWARNING!!!: Not enough memory available for Docker.\e[0m"
          echo "At least 4GB of memory required. You have $$(numfmt --to iec $$((mem_available * one_meg)))"
          echo
          warning_resources="true"
        fi
        if (( cpus_available < 2 )); then
          echo
          echo -e "\033[1;33mWARNING!!!: Not enough CPUS available for Docker.\e[0m"
          echo "At least 2 CPUs recommended. You have $${cpus_available}"
          echo
          warning_resources="true"
        fi
        if (( disk_available < one_meg * 10 )); then
          echo
          echo -e "\033[1;33mWARNING!!!: Not enough Disk space available for Docker.\e[0m"
          echo "At least 10 GBs recommended. You have $$(numfmt --to iec $$((disk_available * 1024 )))"
          echo
          warning_resources="true"
        fi
        if [[ $${warning_resources} == "true" ]]; then
          echo
          echo -e "\033[1;33mWARNING!!!: You have not enough resources to run Airflow (see above)!\e[0m"
          echo "Please follow the instructions to increase amount of resources available:"
          echo "   https://airflow.apache.org/docs/apache-airflow/stable/howto/docker-compose/index.html#before-you-begin"
          echo
        fi
        mkdir -p /sources/logs /sources/dags /sources/plugins
        chown -R "${AIRFLOW_UID}:0" /sources/{logs,dags,plugins}
        exec /entrypoint airflow version
    # yamllint enable rule:line-length
    environment:
      <<: *airflow-common-env
      _AIRFLOW_DB_MIGRATE: 'true'
      _AIRFLOW_WWW_USER_CREATE: 'true'
      _AIRFLOW_WWW_USER_USERNAME: ${_AIRFLOW_WWW_USER_USERNAME:-airflow}
      _AIRFLOW_WWW_USER_PASSWORD: ${_AIRFLOW_WWW_USER_PASSWORD:-airflow}
      _PIP_ADDITIONAL_REQUIREMENTS: ''
    user: "0:0"
    volumes:
      - ${AIRFLOW_PROJ_DIR:-.}:/sources

volumes:
  postgres-db:

networks:
  airflow-net:
    driver: bridge
```

## .env

```txt
# database
POSTGRES_USER="airflow"
POSTGRES_PASSWORD="airflow"
POSTGRES_DB="airflow"
POSTGRES_HOST_NAME="postgres"

# airflow
AIRFLOW_IMAGE_NAME="apache/airflow:2.8.1"   # apache/airflow:2.8.1-python3.11
AIRFLOW_UID="50000"
_AIRFLOW_WWW_USER_USERNAME="airflow"
_AIRFLOW_WWW_USER_PASSWORD="airflow"
AIRFLOW_PROJ_DIR="./airflow"
_PIP_ADDITIONAL_REQUIREMENTS=""             # Vazio para não instalar nada extra inicialmente (ou instalar via img customizada/Dockerfile com requirements.txt)
```

## NOTAS

Alguns ajustes podem ser necessários como imagens mais específicas para pacotes de dependências python que precisem ser compilados em C++ ou C. Por isso, buildar com um Dockerfile com imagens oficiais do airflow com python específicas pode ser necessário.

Ex.: duckDB é mais compatível com python 3.11 e este ainda precisa de libs para compilar o duckDB. Sem o duckDB como dependência do próprio Airflow, ele quebraria ao rodar DAGs que usam duckDB. Modelo:

```Dockerfile
# imagem oficial com suporte a py3.11
FROM apache/airflow:2.8.1-python3.11

# setando user que tenha permissão para instalar libs de sistema (gcc, g++)
USER root


RUN apt-get update \
  && apt-get install -y --no-install-recommends \
         # libs
         build-essential \
         gcc \
         g++ \
  # removendo deps não mais necessárias, sem verbose (-yqq), e removendo arquivos de configuração (purge)
  && apt-get autoremove -yqq --purge \
  # limpa cache
  && apt-get clean \
  # removendo listas de pkgs baixados em apt-get-update (reduz muito o tamanho da img)
  && rm -rf /var/lib/apt/lists/*

# alterando para user com menos privilégios (do próprio airflow)
USER airflow

# Copiando e instalando dependências python para a img do airflow e plugin
COPY docker/airflow/requirements.txt /requirements.txt
RUN pip install --no-cache-dir -r /requirements.txt \
    --constraint "https://raw.githubusercontent.com/apache/airflow/constraints-2.8.1/constraints-3.11.txt"
```
