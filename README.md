<p align="center">
  <img src="assets/banner.svg" width="100%" alt="Data Lake ObservaDH - tecnologia desenvolvida pelo Itaipu Parquetec no âmbito do convênio ObservaDH. Oficina no III Encontro Nacional de Evidências em Direitos Humanos.">
</p>

<p align="center">
  <a href="#repositorio-provisorio"><img alt="Status: repositório provisório" src="https://img.shields.io/badge/status-reposit%C3%B3rio%20provis%C3%B3rio-F9B417?style=for-the-badge"></a>
  <img alt="Apache Airflow 2.10.3" src="https://img.shields.io/badge/Apache%20Airflow-2.10.3-1078BD?style=for-the-badge&logo=apacheairflow&logoColor=white">
  <img alt="Apache Spark 4.0" src="https://img.shields.io/badge/Apache%20Spark-4.0-E3151D?style=for-the-badge&logo=apachespark&logoColor=white">
  <img alt="ClickHouse 25.8" src="https://img.shields.io/badge/ClickHouse-25.8-14213D?style=for-the-badge&logo=clickhouse&logoColor=white">
  <img alt="PostgreSQL" src="https://img.shields.io/badge/PostgreSQL-Data%20Lake%20Control-1F5AA6?style=for-the-badge&logo=postgresql&logoColor=white">
  <img alt="Docker Compose" src="https://img.shields.io/badge/Docker-Compose-009339?style=for-the-badge&logo=docker&logoColor=white">
  <a href="#registro"><img alt="Programa de computador registrado no INPI: BR512026003637-2" src="https://img.shields.io/badge/registro%20INPI-BR512026003637--2-14213D?style=for-the-badge"></a>
</p>

<p align="center">
  <a href="#sobre"><b>O que é</b></a> |
  <a href="#como-funciona"><b>Como funciona</b></a> |
  <a href="#composicao"><b>Composição</b></a> |
  <a href="#oficina"><b>Oficina</b></a> |
  <a href="#iniciar"><b>Iniciar localmente</b></a> |
  <a href="#incrementar"><b>Nova fonte</b></a> |
  <a href="#adaptar"><b>Adaptar</b></a> |
  <a href="#hospedagem"><b>Hospedagem</b></a> |
  <a href="#material"><b>Material</b></a>
</p>

<br>

<a id="sobre"></a>
## O que é

O **Data Lake ObservaDH** é uma tecnologia de integração de dados desenvolvida pelo **[Itaipu Parquetec](https://www.itaipuparquetec.org.br/)** no âmbito do **convênio ObservaDH**, firmado entre a **Itaipu Binacional**, o **Itaipu Parquetec** e o **Ministério dos Direitos Humanos e da Cidadania (MDHC)**.

Ela busca arquivos de fontes públicas (como o FTP do DATASUS e os microdados do INEP), **guarda o original sem alteração e com histórico de versões**, **padroniza** o conteúdo num formato único e **entrega os dados prontos para consulta**. Cada passagem fica registrada: qualquer linha consultada pode ser rastreada até a versão exata do arquivo de onde veio.

A tecnologia foi apresentada na oficina **“Dados para indicadores: o Data Lake do ObservaDH como solução replicável para observatórios”**, durante o **III Encontro Nacional de Evidências em Direitos Humanos**. Este repositório reúne o código, o painel de análise e o material usados na oficina, para que outras equipes possam estudar, reproduzir e adaptar a solução.

<a id="registro"></a>
> [!IMPORTANT]
> **Programa de computador registrado no INPI.** O *Data Lake ObservaDH* tem registro no Instituto Nacional da Propriedade Industrial (INPI), processo nº **BR512026003637-2**, com certificado expedido em 26/05/2026. São titulares a Fundação Parque Tecnológico Itaipu - Brasil (Itaipu Parquetec), a Itaipu Binacional e o Ministério dos Direitos Humanos e da Cidadania.

> **Em uma frase:** um processo padronizado, rastreável e idempotente para levar dados públicos do arquivo original ao indicador.

### O contexto: o ObservaDH

O **Observatório Nacional dos Direitos Humanos (ObservaDH)** foi lançado pelo MDHC em dezembro de 2023, nos 75 anos da Declaração Universal dos Direitos Humanos, para dar amplo acesso a dados e indicadores de direitos humanos no Brasil. A iniciativa é conduzida pela Coordenação-Geral de Indicadores e Evidências em Direitos Humanos (CGIE).

<p align="center">
  <img src="assets/observadh-numeros.svg" width="100%" alt="ObservaDH em números: lançado em dezembro de 2023; mais de 45 fontes e bases de dados; mais de 900 indicadores e índices; mais de 100 narrativas de dados.">
</p>
<p align="center"><sub>Fontes: MDHC (2024) e material de apresentação do ObservaDH.</sub></p>

### O desafio

Muitos dados, com formatos e origens diferentes - e uma equipe reduzida, com coleta em grande parte manual. A pergunta que orientou a solução foi: **como garantir, ao mesmo tempo,**

| Atualizações | Histórico | Consistência | Desempenho |
|:--|:--|:--|:--|
| As fontes publicam e corrigem arquivos o tempo todo. | Saber de onde veio cada dado e como ele mudou. | O mesmo método em todos os indicadores. | Grandes volumes processados em tempo útil. |

<br>

<a id="como-funciona"></a>
## Como funciona

<p align="center">
  <img src="assets/arquitetura.svg" width="100%" alt="Arquitetura: fontes (FTP, HTTP, APIs) alimentam o Data Lake com as camadas Raw (MinIO), Standard (Parquet no MinIO) e Clean (ClickHouse), registradas no Data Lake Control (PostgreSQL). Airflow orquestra e Spark processa. Depois vêm o Data Warehouse (Staging, Core, Metrics) e os painéis.">
</p>

A solução organiza o lago numa adaptação da **arquitetura Medalhão**: três camadas de maturidade e uma camada de controle que amarra tudo. O **Apache Airflow** orquestra as etapas e o **Apache Spark** faz o processamento pesado, em lotes paralelos.

### Três camadas, um controle

<p align="center">
  <img src="assets/camadas.svg" width="100%" alt="Camadas: Raw (bronze) preserva o original como veio; Standard (silver) interpreta e padroniza em Parquet; Clean (gold) deixa pronto para consulta no ClickHouse. O Data Lake Control liga as três.">
</p>

| Camada | O que entra | O que faz | O que sai |
|:--|:--|:--|:--|
| **Raw** | arquivos da fonte (FTP, HTTP, API) | calcula o hash SHA-256, compara com o que já existe, guarda e registra | arquivo original no MinIO, versionado |
| **Standard** | arquivos correntes da Raw | lê o formato de origem (`.dbc`, `.csv`, `.zip`…), padroniza num DataFrame Spark com todas as colunas como texto | Parquet no MinIO + vínculo com a Raw |
| **Clean** | Parquets pendentes da Standard | higieniza nomes e valores e carrega numa tabela por fonte | tabela no ClickHouse, uma partição por Parquet + vínculo com a Standard |

### Integridade: o original nunca é sobrescrito

<p align="center">
  <img src="assets/raw-fluxo.svg" width="100%" alt="Fluxo de decisão da Raw: calcula o hash; se o arquivo não existe, faz upload e registra; se existe com o mesmo hash, nada a fazer; se o hash mudou, guarda a nova versão e invalida a anterior.">
</p>

Rodar o processo de novo **não duplica nada** (idempotência). Quando a fonte corrige um arquivo, a versão nova entra, a antiga continua guardada e é marcada como não corrente - e as camadas seguintes reprocessam só o que mudou.

### Rastreabilidade: o Data Lake Control

<p align="center">
  <img src="assets/controle.svg" width="100%" alt="Modelagem do schema data_lake_control: source_index.id liga-se a raw_layer_control.fk_source; raw_layer_control.id a standard_layer_control.fk_raw; standard_layer_control.id a clean_layer_control.fk_standard; e layer_index.id ao fk_layer das três tabelas de controle. Todas as ligações são de um para vários.">
</p>

O schema `data_lake_control` (PostgreSQL) registra **cada arquivo em cada camada**. As *flags* (`is_current`, `is_standard_processed`, `is_clean_processed`…) dizem o que está vigente, o que falta processar e o que precisa ser limpo, e as chaves estrangeiras permitem ir de qualquer carga da Clean até a versão exata do arquivo na Raw.

### O pipeline de cada fonte

<p align="center">
  <img src="assets/pipeline.svg" width="100%" alt="Pipeline: 1 Raw, 2 Clean pré, 3 Standard, 4 Clean pós, 5 Verificar falhas. Desfechos: sucesso, sucesso parcial ou falha.">
</p>

Cada fonte tem **quatro DAGs** no Airflow - `fonte_XX_<FONTE>_dag_00_pipeline`, `_dag_01_raw`, `_dag_02_standard` e `_dag_03_clean` - e a do pipeline dispara as camadas nesta ordem:

1. **Raw** - ingere e versiona.
2. **Clean pré** - remove da Clean o que ficou inválido (versões que deixaram de ser correntes). Só limpa; não carrega nada.
3. **Standard** - remove Parquets inválidos e padroniza o que está pendente.
4. **Clean pós** - carrega no ClickHouse tudo o que está pendente.
5. **Verificar falhas** - consolida o desfecho de cada etapa.

Cada camada grava uma **nota na execução** com o desfecho: *Sucesso*, *Sucesso parcial* (com a lista dos arquivos que falharam e o motivo) ou *Falha*. O pipeline segue para a etapa seguinte mesmo que uma etapa falhe; no fim, `verificar_falhas` junta as notas de todas as camadas e fica vermelha se alguma não teve sucesso completo.

<br>

<a id="composicao"></a>
## Composição da tecnologia

| Componente | Papel na solução | Versão no ambiente local | Porta local |
|:--|:--|:--|:--|
| **Apache Airflow** (CeleryExecutor + Redis) | Orquestra as DAGs de cada fonte e camada | 2.10.3, Python 3.12 | [`8080`](http://localhost:8080) |
| **Apache Spark** (1 master + 2 workers) | Processa a Standard e a Clean em lotes paralelos | 4.0.0 | [`8081`](http://localhost:8081) (UI), `7077` |
| **MinIO** | Armazenamento de objetos (API S3) da Raw (bucket versionado) e da Standard | `RELEASE.2025-10-15` (compilado do código-fonte) | `9000` (API), [`9001`](http://localhost:9001) (console) |
| **PostgreSQL** | Metadados do Airflow e **Data Lake Control** | 13 | `5434` |
| **ClickHouse** | Camada Clean, pronta para consulta SQL | 25.8 | [`8123`](http://localhost:8123/play) |
| **Metabase** (+ PostgreSQL 16 de aplicação) | Painel de análise exploratória da oficina | `latest` (API da v0.65) | [`3000`](http://localhost:3000) |
| **Docker Compose** | Sobe todo o ambiente numa máquina | Compose v2 | - |

<details>
<summary><b>Módulos de código: <i>core</i> e auxiliares</b></summary>
<br>

Os módulos **core** implementam as regras do Data Lake e são os mesmos para todas as fontes. Os **auxiliares** falam com as origens, os serviços e os formatos.

| Tipo | Módulo (`odh-data-integration/dags/utils/`) | O que faz |
|:--|:--|:--|
| core | `core_utils/core_raw.py` | Hash SHA-256, *upsert* por hash no MinIO, versionamento e registro na Raw |
| core | `core_utils/core_standard.py` | Pendentes da Raw, limpeza de inválidos, upload de Parquet e vínculo Raw → Standard |
| core | `core_utils/core_clean.py` | Pendentes da Standard, remoção de partições inválidas e vínculo Standard → Clean |
| core | `core_utils/core_report.py` | Relatórios por lote, classificação do desfecho e nota da execução |
| core | `core_utils/common.py` | Clientes de cada camada e tratamentos padrão (cabeçalhos, caminhos, valores) |
| auxiliar | `ftp_utils.py`, `http_utils/`, `scraping_utils/` | Listagem e download nas origens |
| auxiliar | `cloud_utils.py`, `database_utils/` | MinIO/S3, PostgreSQL (SQLAlchemy) e ClickHouse |
| auxiliar | `spark_config_utils.py`, `spark_autotune_utils.py` | Configuração e paralelismo do Spark |
| auxiliar | `hash_utils.py`, `compressed_file_utils/`, `log_utils.py` | Hash, descompactação (zip, rar, 7z, gz, tar) e logs |

</details>

### O que tem neste repositório

```text
data-lake-observadh/
├── odh-data-integration/            # o Data Lake
│   ├── dags/
│   │   ├── fonte_03_SIM/            # SIM: mortalidade (FTP DATASUS)
│   │   ├── fonte_04_SINAN/          # SINAN: violência (FTP DATASUS), fonte de referência
│   │   ├── fonte_23_CensoEduBas/    # Censo Escolar (HTTP INEP)
│   │   ├── utils/                   # módulos core e auxiliares
│   │   └── dev/                     # DAG utilitária (volumetria do lago)
│   ├── migrations/                  # schema e cargas iniciais do Data Lake Control
│   ├── infra/minio/                 # criação dos buckets (Raw versionada)
│   ├── docker-compose.yaml          # ambiente "executado"
│   ├── docker-compose-vazio.yaml    # ambiente "vazio", para demonstrar do zero (portas +10)
│   ├── Dockerfile, Dockerfile-spark, Dockerfile-minio
│   ├── baixar-jars.sh               # JARs do Spark (ficam fora do Git)
│   ├── .env.example
│   └── colinha_conexoes.txt         # endereços e logins do ambiente local
├── odh-metabase/                    # painel de análise exploratória (README próprio)
├── material-oficina/                # apresentação e Manual de Desenvolvimento
└── assets/                          # imagens deste README
```

> O número na pasta de cada fonte (`fonte_04_SINAN`) é o código da fonte no mapeamento do ObservaDH (coluna `code` da tabela `source_index`).

<br>

<a id="oficina"></a>
## O projeto da oficina

<p align="center">
  <img src="assets/oficina.svg" width="100%" alt="Projeto da oficina: SINAN Violência, SIM e Censo Escolar passam pelo Data Lake; views no ClickHouse alimentam um painel no Metabase.">
</p>

Para mostrar a solução de ponta a ponta, a oficina usou um recorte reduzido, com três bases públicas que se relacionam pelo **município**:

| | SINAN Violência | SIM | Censo Escolar |
|:--|:--|:--|:--|
| **Origem** | FTP DATASUS | FTP DATASUS | HTTP INEP |
| **Uma linha é** | uma notificação | uma declaração de óbito | uma escola |
| **Arquivos (2023)** | `VIOLBR23.dbc` | 27 arquivos `DO<UF>2023.dbc` | `microdados_censo_escolar_2023.zip` (CSV) |

A pergunta: **violência contra crianças e adolescentes de 6 a 17 anos na escola, em 2023 - o que as três bases dizem juntas, por município?** O resultado é o painel *Análises Exploratórias - SINAN × SIM × Censo Escolar*, montado no Metabase a partir de views no ClickHouse (veja [`odh-metabase/README.md`](odh-metabase/README.md)).

> [!NOTE]
> O recorte de 2023 vem da constante `AMOSTRA`, no topo da DAG da Raw de cada fonte. Com `AMOSTRA = None`, a DAG ingere a fonte completa.

<br>

<a id="iniciar"></a>
## Como iniciar localmente

### Pré-requisitos

- **Docker** com **Compose v2** (no Windows, Docker Desktop com WSL 2).
- Recursos livres para o Docker - recomendação: **16 GB de RAM**, **4 CPUs** e **30 GB de disco**. O worker do Airflow reserva 6 GB e cada worker do Spark usa até 4 GB.
- **Internet** na primeira subida (imagens e build) e durante as execuções (FTP do DATASUS e site do INEP).
- **Python 3.8+** na máquina, só para o script do painel.
- Opcional: [DBeaver](https://dbeaver.io/) para olhar o Data Lake Control.

### 1. Subir o Data Lake

```bash
git clone https://github.com/deividmarlon/data-lake-observadh.git
cd data-lake-observadh/odh-data-integration

cp .env.example .env        # Linux: ponha o resultado de `id -u` em AIRFLOW_UID
bash baixar-jars.sh         # JARs do Spark, ~285 MB, do Maven Central
docker compose build        # primeira vez: demora (Airflow, Spark e MinIO)
docker compose up -d
docker compose ps           # espere os serviços ficarem "healthy"
```

Na subida, os serviços auxiliares criam sozinhos o banco e as tabelas do Data Lake Control (`db-migrate`), os buckets do MinIO (`minio-init`) e a conexão `my_spark_conn` do Airflow (`airflow-init`).

### 2. Rodar o pipeline de uma fonte

1. Abra o Airflow em <http://localhost:8080> (usuário e senha do `.env`; no modelo, `usuariooficina`).
2. **Despause as quatro DAGs da fonte** - por exemplo, as quatro `fonte_04_SINAN_*`. As DAGs nascem pausadas; com uma camada pausada, o pipeline fica esperando.
3. Dispare a `fonte_04_SINAN_dag_00_pipeline` (▶).
4. Acompanhe cada camada e confira o resultado:

| Onde olhar | Endereço | O que ver |
|:--|:--|:--|
| Airflow | <http://localhost:8080> | DAGs, tarefas, logs e a nota de cada execução |
| MinIO | <http://localhost:9001> | Buckets `data-lake-raw` (com versões) e `data-lake-standard` |
| Spark | <http://localhost:8081> | Workers e aplicações em execução |
| Data Lake Control | `localhost:5434`, banco `odh_db_local`, schema `data_lake_control` | Registros de cada camada |
| ClickHouse | <http://localhost:8123/play> | `SHOW TABLES FROM odh` |

### 3. Subir o painel (opcional)

Com o pipeline das três fontes concluído:

```bash
cd ../odh-metabase
cp .env.example .env        # CLICKHOUSE_USER/PASSWORD iguais aos do odh-data-integration

set -a; . ./.env; set +a
docker exec -i clickhouse clickhouse-client --user "$CLICKHOUSE_USER" --password "$CLICKHOUSE_PASSWORD" --multiquery < sql/dim_municipio.sql
docker exec -i clickhouse clickhouse-client --user "$CLICKHOUSE_USER" --password "$CLICKHOUSE_PASSWORD" --multiquery < sql/cruzamentos_2023.sql

docker compose up -d
python3 scripts/criar_dashboard.py   # cria administrador, conexão, perguntas e o dashboard
```

O Metabase fica em <http://localhost:3000>. Detalhes e problemas comuns em [`odh-metabase/README.md`](odh-metabase/README.md).

### Ambiente “vazio” e ambiente “executado”

Para a demonstração ao vivo, o projeto tem **dois ambientes independentes**, que podem rodar ao mesmo tempo:

| | Executado | Vazio |
|:--|:--|:--|
| Arquivo | `docker-compose.yaml` | `docker-compose-vazio.yaml` |
| Subir | `docker compose up -d` | `docker compose -f docker-compose-vazio.yaml up -d` |
| Airflow, MinIO, Spark, ClickHouse, Postgres | 8080, 9001, 8081, 8123, 5434 | 8090, 9011, 8091, 8133, 5444 |
| Dados locais | `logs/`, `shared/` e volumes próprios | `ambiente-vazio/` e volumes próprios |

> [!CAUTION]
> `docker compose down -v` **apaga os volumes** (dados do MinIO, do ClickHouse e do controle). Para zerar o ambiente vazio, use sempre `-f docker-compose-vazio.yaml`; sem o `-f`, quem é apagado é o ambiente executado.

<details>
<summary><b>Problemas comuns</b></summary>
<br>

| Sintoma | Causa provável e solução |
|:--|:--|
| Pipeline “parado” na primeira etapa | Alguma DAG da fonte está pausada: despause as quatro. |
| “Could not read served logs” (403) nos logs da tarefa em execução | `AIRFLOW_WEBSERVER_SECRET_KEY` ausente no `.env`. |
| `db-migrate` falha ao autenticar | Usuário ou senha do Postgres mudaram depois da primeira subida: `docker compose down -v` e suba de novo. |
| Containers reiniciando ou muito lentos | Pouca memória para o Docker: aumente os recursos (Docker Desktop → Settings → Resources). |
| Porta já em uso | Outro serviço na mesma porta: pare-o ou troque a porta publicada no compose. |
| Download de arquivo grande do FTP expira | Arquivos nacionais muito grandes podem estourar o tempo limite: prefira os arquivos por UF (como na amostra do SIM). |
| `baixar-jars.sh` sem acesso ao Maven Central | Baixe os seis JARs listados no script por outro caminho e coloque-os em `spark-jars/`. |

</details>

<br>

<a id="incrementar"></a>
## Como incrementar: integrar uma nova fonte

<p align="center">
  <img src="assets/nova-fonte.svg" width="100%" alt="Roteiro: estudar a fonte, cadastrar no source_index, desenvolver Raw, Standard, Clean e pipeline, testar e revisar. Em cada camada: preparação, implementação, testes locais, deploy em testes e testes completos.">
</p>

Toda fonte segue a mesma estrutura de pastas, os mesmos nomes de DAG e os mesmos registros no controle. O passo a passo completo está no **[Manual de Desenvolvimento de uma Fonte](material-oficina/Manual_de_Desenvolvimento_de_uma_Fonte_Data_Lake.pdf)** - o procedimento operacional do processo. Em resumo:

1. **Estude a fonte antes de codar.** Quais arquivos são dados e quais são metadados? Que tratamentos a Standard vai precisar? A Clean terá uma tabela ou várias?
2. **Cadastre a fonte** na tabela `data_lake_control.source_index`. As fontes mapeadas do ObservaDH já vêm em `migrations/003_seed_source_index.sql`, com `id` fixo; se a sua não estiver lá, acrescente-a no mesmo padrão, para que o `id` (usado em `ID_SOURCE_INDEX`) seja igual em todos os ambientes.
3. **Copie uma fonte de referência** - a `fonte_04_SINAN` para origens FTP ou a `fonte_23_CensoEduBas` para HTTP - e renomeie para `fonte_NN_SIGLA`:

```text
dags/fonte_NN_SIGLA/
├── pipeline_fonte_NN_SIGLA.py                 # ids das DAGs e mapa de etapas
├── raw/dag_raw_fonte_NN_SIGLA.py              # constantes, origem, regra is_base, AMOSTRA
├── standard/dag_standard_fonte_NN_SIGLA.py    # constantes (ID, DAG_ID, paralelismo)
├── standard/script_standard_fonte_NN_SIGLA.py # process_file: leitura e padronização
├── clean/dag_clean_fonte_NN_SIGLA.py          # constantes
└── clean/script_clean_fonte_NN_SIGLA.py       # BASE_TABLE_NAME e tratamentos da fonte
```

4. **Altere só o que é da fonte.** Os módulos core não mudam:

| Camada | O que muda |
|:--|:--|
| Raw | `ID_SOURCE_INDEX`, endereço e pastas da origem, destino no bucket, paralelismo, regra `should_be_base` e, se a origem não for FTP, a listagem e o download |
| Standard | a função `process_file` (leitor do formato e tratamentos da fonte) e as constantes da DAG |
| Clean | `BASE_TABLE_NAME`, os tratamentos da fonte e as constantes da DAG |
| Pipeline | `dag_id`, `trigger_dag_id` de cada etapa e o mapa `stages` |

5. **Teste cada camada com os quatro cenários do manual:** ingestão inicial; arquivo removido e reprocessado; nova versão de um arquivo (hash alterado); e idempotência (rodar de novo não faz nada).
6. **Leve para revisão.** No fluxo da equipe, cada camada vai numa branch `feat/dev_fonte_N_sigla_<camada>` com *merge request* para a `develop`.

> [!TIP]
> Use a constante `AMOSTRA` na DAG da Raw para desenvolver com poucos arquivos, e volte-a para `None` antes do deploy.

<br>

<a id="adaptar"></a>
## Como adaptar para outro observatório

O mais importante não é a ferramenta, e sim o **processo**: camadas com papéis claros, original preservado, cada passagem registrada e um procedimento que qualquer pessoa da equipe consegue seguir. Com isso em mente, quase tudo pode ser trocado:

| Quero… | Onde mexer |
|:--|:--|
| Integrar outras fontes (FTP, HTTP, API, raspagem) | Nova pasta `fonte_NN_SIGLA` + `ftp_utils.py`, `http_utils/`, `scraping_utils/` |
| Usar outro armazenamento de objetos compatível com S3 | Variáveis `MINIO_*` do `.env` e `cloud_utils.py`. A Raw precisa de **versionamento de bucket** |
| Carregar a Clean em outro banco (ex.: PostgreSQL) | Scripts da Clean e `database_utils/` (os JARs JDBC do PostgreSQL e do ClickHouse já estão no `baixar-jars.sh`) |
| Construir indicadores sobre a Clean | Um Data Warehouse por cima (no ObservaDH: Staging → Core → Metrics, com dbt + ClickHouse) |
| Receber avisos do pipeline | As DAGs de pipeline já trazem `on_success_callback` / `on_failure_callback` para um webhook (conexão `webhook_status`); basta ligá-los |
| Ajustar desempenho | Constantes de paralelismo das DAGs (`TARGET_TASKS`, `N_PARALLEL_TASKS`…) e número/recursos dos workers do Spark no compose |
| Visualizar os dados | Metabase (incluído) ou qualquer ferramenta de BI que leia o ClickHouse |

<br>

<a id="hospedagem"></a>
## Onde hospedar

O ambiente deste repositório foi pensado para **estudo e demonstração numa única máquina**. Para operar de verdade, estas são as opções mais comuns, da mais simples à mais gerenciada:

| Opção | Como fica | Bom para |
|:--|:--|:--|
| **Servidor ou VM própria** (on-premises ou IaaS) | O mesmo Docker Compose, num servidor dedicado, com backup dos volumes e segredos fora do `.env` | Pilotos, equipes pequenas, primeiro ambiente de produção |
| **[Nuvem de Governo](https://www.gov.br/governodigital/pt-br/infraestrutura-nacional-de-dados/ambiente-tecnologico/nuvem/nuvem-de-governo)** (Serpro e Dataprev) | VMs ou Kubernetes em nuvem operada por empresas públicas, contratada pelo modelo da Portaria SGD/MGI nº 5.950/2023 | Órgãos da administração pública federal e dados com exigência de soberania |
| **Kubernetes** em provedor nacional ou internacional (ex.: [Magalu Cloud](https://magalu.cloud/), AWS, Google Cloud, Azure) | [Helm chart oficial do Airflow](https://airflow.apache.org/docs/helm-chart/stable/), [Spark Operator](https://github.com/kubeflow/spark-operator), PostgreSQL gerenciado, armazenamento de objetos S3 e ClickHouse em operador ou serviço gerenciado | Escalar por fonte e por camada, com alta disponibilidade |
| **Serviços gerenciados** de nuvem pública | Airflow gerenciado (ex.: [Amazon MWAA](https://docs.aws.amazon.com/mwaa/latest/userguide/airflow-versions.html), Google Cloud Composer), Spark gerenciado (EMR, Dataproc), armazenamento de objetos, banco gerenciado, [ClickHouse Cloud](https://clickhouse.com/cloud) e [Metabase Cloud](https://www.metabase.com/cloud/) | Equipes que preferem não operar infraestrutura |

Antes de escolher, vale considerar:

- **MinIO:** a edição comunitária do MinIO deixou de publicar imagens prontas em outubro de 2025 e teve o repositório arquivado em 2026 - por isso o ambiente local compila a última versão comunitária a partir do código-fonte. Em produção, prefira um armazenamento de objetos gerenciado compatível com S3 ou uma alternativa mantida (como SeaweedFS, Garage ou Ceph RGW), **conferindo o suporte a versionamento de bucket**, do qual a Raw depende.
- **Versão do Airflow:** o código usa o Airflow 2.10.3. Serviços gerenciados acompanham as versões mais novas (2.11 e 3.x); a gravação da nota da execução usa o modelo de usuário do Airflow 2 e deve ser revista numa migração para o Airflow 3.
- **Segredos:** fora do ambiente local, troque todas as senhas e use um cofre de segredos (ou as *Connections* e *Variables* do Airflow com backend de segredos) em vez do `.env`.
- **Região e soberania:** as bases da oficina são públicas e desidentificadas, mas observatórios costumam ter regras de residência de dados; prefira regiões no Brasil e siga a LGPD e as normas do órgão.
- **Custos:** Spark e ClickHouse são os componentes que mais consomem recursos; dimensione pelo volume das fontes e pela frequência de atualização.

<br>

<a id="material"></a>
## Material da oficina

| Material | Descrição |
|:--|:--|
| [Apresentação da oficina](material-oficina/Apresentacao_Oficina_Data_Lake_ObservaDH.pptx) | Fundamentação (dados, tipos de dados, os três Vs, Data Lake e arquitetura Medalhão), contexto do ObservaDH, a solução proposta, dinâmicas e referências |
| [Manual de Desenvolvimento de uma Fonte](material-oficina/Manual_de_Desenvolvimento_de_uma_Fonte_Data_Lake.pdf) | Procedimento para integrar uma fonte: ambiente, estudo da fonte, Raw, Standard, Clean, pipeline, testes, entrega e apêndices (variáveis, comandos e problemas comuns) |
| [`colinha_conexoes.txt`](odh-data-integration/colinha_conexoes.txt) | Endereços, portas e logins dos dois ambientes locais |
| [`odh-metabase/`](odh-metabase/) | Painel da oficina: SQL das views, script do dashboard e mapa das UFs |

> [!NOTE]
> O manual propõe um fluxo de trabalho genérico (uma branch por camada, revisão por *pull request* e evidências de teste). Ao adotar a solução, adapte essas etapas às ferramentas da sua organização.

<br>

## Quem desenvolveu

Tecnologia desenvolvida pela **Equipe de Ciência de Dados do Itaipu Parquetec**, no âmbito do convênio ObservaDH (Itaipu Binacional, Itaipu Parquetec e MDHC).

**Oficina conduzida por** Deivid Márlon. **Equipe:** Bianca Lahm, Leandro Silva, Thays Achucarro e Victor Ferrari.

### Serviços do Itaipu Parquetec

Além de desenvolver e transferir a tecnologia, o Itaipu Parquetec pode apoiar outras organizações com:

| Sustentação | Treinamentos | Consultorias |
|:--|:--|:--|
| Manutenção da solução em operação: correções, atualização de dependências, acompanhamento das execuções e integração de novas fontes. | Capacitação das equipes para operar e evoluir a solução, do conceito ao código, com oficinas práticas. | Da proposta para resolver um problema ao dimensionamento da arquitetura, on-premises ou em nuvem, com DevOps para implantar e manter a solução. |

### Contato

- Dúvidas técnicas e conceituais: **Deivid Márlon** - [deivid.costa@itaipuparquetec.org.br](mailto:deivid.costa@itaipuparquetec.org.br)
- Parcerias e oportunidades: [Canal de Oportunidades do Itaipu Parquetec](https://www.itaipuparquetec.org.br/canaldeoportunidades/)

<br>

<a id="repositorio-provisorio"></a>
## Repositório provisório

> [!WARNING]
> **Este é um repositório provisório**, criado para disponibilizar o material apresentado na oficina do III Encontro Nacional de Evidências em Direitos Humanos.
>
> - O endereço, a estrutura e o conteúdo **podem mudar ou ser removidos** sem aviso.
> - O código é o do **ambiente de demonstração**: configurado para rodar localmente, com senhas de exemplo e um recorte de dados. Não use estas configurações em produção.
> - Não há compromisso de manutenção, suporte ou atualização por este canal.
> - O programa é registrado no INPI (processo nº BR512026003637-2) e seus direitos pertencem aos titulares do registro. A licença de uso ainda não foi definida.
>
> Para usar a solução na sua organização, fale com a equipe pelos [contatos acima](#contato).

<br>

<p align="center">
  <img src="assets/rodape.svg" width="100%" alt="Tecnologia desenvolvida pelo Itaipu Parquetec no âmbito do convênio ObservaDH - Itaipu Binacional, Itaipu Parquetec e MDHC.">
</p>
