# odh-metabase

Metabase com o dashboard **Análises Exploratórias — SINAN × SIM × Censo Escolar**, lido da
camada Clean do Data Lake ObservaDH (ClickHouse do `odh-data-integration`).

O Metabase roda em um compose próprio e entra na rede do `odh-data-integration` para falar com
o ClickHouse pelo nome `clickhouse`. O mapa das UFs é lido de um arquivo do repositório, sem internet. Os dados não são copiados: o dashboard consulta as views
do banco `odh_analise`.

```
odh-data-integration (outro compose)          odh-metabase (este repositório)
  Raw → Standard → Clean (ClickHouse)  ◄────  Metabase :3000  +  Postgres de aplicação
              └─ views odh_analise              └─ dashboard criado por scripts/criar_dashboard.py
```

## Conteúdo

| Arquivo | O que é |
|---|---|
| `docker-compose.yml` | Metabase + Postgres de aplicação do Metabase, ligados à rede do odh. Monta `geojson/` no classpath do Metabase |
| `.env.example` | Versão do Metabase, administrador, nome da rede do odh, acesso ao ClickHouse, mapa das UFs |
| `geojson/brasil-uf.json` | Mapa das 27 UFs (propriedades `sigla` e `name`), lido pelo Metabase do volume (classpath). Derivado do `brazil-states.geojson` do projeto click_that_hood, com coordenadas arredondadas em 4 casas (~11 m) |
| `scripts/criar_dashboard.py` | Cria pela API o administrador, a conexão, o mapa, as perguntas e o dashboard. Só biblioteca padrão do Python 3.8+ |
| `sql/dim_municipio.sql` | Tabela de municípios do DATASUS (CADMUN): nomes, UF e "município ignorado" de cada UF |
| `sql/cruzamentos_2023.sql` | Views no banco `odh_analise`: uma por base (SINAN, SIM, Censo), agregados por município e o `painel_municipio_2023`, que é a base de todas as perguntas |

## Pré-requisitos

- `odh-data-integration` no ar, com os pipelines das três fontes concluídos (SINAN `VIOLBR23`,
  SIM `DO<UF>2023` dos 27 estados, Censo Escolar 2023).
- Docker com Compose v2 e Python 3.8+ na máquina.
- Porta 3000 livre (ou troque `MB_PORT` no `.env`).
- Metabase 54 ou mais novo, que já traz o driver do ClickHouse. O script foi escrito para a API da v65.
- O mapa **não precisa de internet**: o GeoJSON das UFs fica em `geojson/`. Na v0.65 o Metabase
  só aceita mapa por URL pública (endereços da rede do Docker são recusados) ou por arquivo no
  classpath do Java. O compose monta a pasta em `/odh-classpath/odh-geojson`, põe `/odh-classpath`
  no classpath (`JAVA_OPTS=-Xbootclasspath/a:/odh-classpath`) e liga `MB_ALLOW_CLASSPATH_GEOJSON`.
  Se o Metabase recusar o caminho, o script tenta a URL pública (aí precisa de internet) e avisa.

## Subir

1. **Configurar**
   ```bash
   cp .env.example .env
   docker network ls | grep airflow-net      # nome real da rede do odh
   ```
   Ponha esse nome em `ODH_NETWORK`, e em `CLICKHOUSE_USER` / `CLICKHOUSE_PASSWORD` o mesmo
   usuário e senha do ClickHouse que estão no `.env` do odh-data-integration.

2. **Criar as views no ClickHouse** (uma vez, ou sempre que um `.sql` mudar). **A ordem importa:**
   primeiro a tabela de municípios, depois as views.
   ```bash
   set -a; . ./.env; set +a
   docker exec -i clickhouse clickhouse-client --user "$CLICKHOUSE_USER" --password "$CLICKHOUSE_PASSWORD" --multiquery < sql/dim_municipio.sql
   docker exec -i clickhouse clickhouse-client --user "$CLICKHOUSE_USER" --password "$CLICKHOUSE_PASSWORD" --multiquery < sql/cruzamentos_2023.sql
   ```
   Confira antes de seguir:
   ```bash
   docker exec -i clickhouse clickhouse-client --user "$CLICKHOUSE_USER" --password "$CLICKHOUSE_PASSWORD" \
     --query "SELECT countIf(carregado) FROM odh_analise.sim_cobertura_2023"     # esperado: 27
   docker exec -i clickhouse clickhouse-client --user "$CLICKHOUSE_USER" --password "$CLICKHOUSE_PASSWORD" \
     --query "SELECT sum(mat_6_17), sum(interp_escola_6_17), sum(agressao_6_17) FROM odh_analise.painel_municipio_2023"
   ```

3. **Subir o Metabase**
   ```bash
   docker compose up -d
   docker compose ps        # metabase "healthy" leva 1 a 2 minutos na primeira vez
   ```

4. **Criar o dashboard**
   ```bash
   python3 scripts/criar_dashboard.py
   ```
   No fim, o script mostra o endereço do dashboard. Entre com `MB_ADMIN_EMAIL` / `MB_ADMIN_PASSWORD`.

## O dashboard

Recorte: **6 a 17 anos** nas três bases; no SINAN, só violência **ocorrida na escola**; SINAN e
SIM por **município de ocorrência**. Os filtros **UF** e **Município** (a lista de municípios
se restringe à UF escolhida) valem para todos os cartões.

| Bloco | Cartões |
|---|---|
| Topo | Texto curto · Matrículas 6–17 · SINAN interpessoal na escola · SINAN autoprovocada na escola · SIM óbitos por agressão · SIM óbitos por suicídio |
| Por UF | Violência interpessoal na escola (barras, número absoluto) · Mapa da mesma violência por 10 mil matrículas |
| Municípios | Municípios com 5 mil ou mais matrículas: tipos de violência na escola + SIM · Municípios silenciosos (5 mil ou mais matrículas) · Autoprovocada na escola por faixa de % de escolas com psicólogo |
| Correspondência dos cruzamentos | Para SINAN, SIM e Censo: % dos códigos de município da base que casam com a dimensão de municípios |
| Rodapé | Fontes, códigos usados de cada dicionário, significado dos filtros e dos indicadores, limites de leitura |

As definições ficam no rodapé do próprio dashboard (texto em `TEXTO_RODAPE`, no script).

**Cores:** a mesma cor para o mesmo tipo de violência em todos os cartões. **Roxo** = interpessoal
(SINAN interpessoal, SIM agressão): barras e mapa por UF e as colunas correspondentes da tabela de
municípios. **Vermelho** = autoprovocada (SINAN autoprovocada, SIM suicídio): gráfico do psicólogo
e as colunas correspondentes da tabela. Na tabela, o fundo de cada coluna vai de transparente
(menor valor) à cor (maior valor). Os big numbers não têm cor configurável no Metabase; a
legenda das cores está no cabeçalho. As cores ficam em `COR_INTERPESSOAL` e `COR_AUTOPROVOCADA`.

**Altura do rodapé:** a altura das linhas da grade do Metabase cresce com a largura da tela, então
o mesmo texto ocupa menos linhas numa tela larga. O padrão (18 linhas) cabe numa tela de 1920 px;
em telas menores o cartão ganha barra de rolagem, sem cortar texto. Para ajustar sem editar o
script nem o `.env`: `MB_RODAPE_ALTURA=22 python3 scripts/criar_dashboard.py`.

## Mudar perguntas ou layout

As perguntas (SQL, tipo de gráfico), os textos e o layout estão no topo de
`scripts/criar_dashboard.py` (`PERGUNTAS`, `TEXTO_*`, `LAYOUT`). Edite e rode o script de novo:
ele encontra perguntas e dashboard pelo nome e atualiza. **Alterações feitas pela tela nesses
cartões são sobrescritas** quando o script roda. Para experimentar pela tela, duplique o cartão
ou o dashboard antes.

Toda pergunta lê de `odh_analise.painel_municipio_2023` e tem `WHERE {{uf}} AND {{municipio}}`:
são *field filters* ligados às colunas `uf` e `municipio_uf` dessa view. Ao criar uma pergunta
nova, mantenha esse `WHERE` e não dê apelido à tabela no `FROM` (o Metabase escreve o filtro
com o nome completo `odh_analise.painel_municipio_2023.uf`).

## Problemas comuns

| Sintoma | Causa provável |
|---|---|
| `network ... declared as external, but could not be found` | `odh-data-integration` fora do ar, ou `ODH_NETWORK` com nome errado |
| Script para em `POST /api/database` com erro de conexão | O Metabase não alcança o ClickHouse: confira rede, `CLICKHOUSE_HOST=clickhouse`, usuário e senha |
| Script para em "Esperando o Metabase ler odh_analise.painel_municipio_2023" | Views não criadas, ou criadas fora de ordem: refaça o passo 2 e rode o script de novo |
| `Unknown table ... dim_municipio` ao rodar o `cruzamentos_2023.sql` | Faltou rodar antes o `sql/dim_municipio.sql` |
| Aviso "O Metabase recusou o mapa em odh-geojson/brasil-uf.json" | Container do Metabase não recriado com o compose novo, ou sem o volume: `docker compose up -d` e `docker compose exec metabase ls -l /odh-classpath/odh-geojson`. O script tenta a URL pública em seguida |
| Cartão do mapa com erro | O caminho local e a URL pública foram recusados (e o Metabase sem internet). O resto do dashboard funciona |
| Números do SIM vazios numa UF | O arquivo `DO<UF>2023` dessa UF não está na Clean: `SELECT * FROM odh_analise.sim_cobertura_2023` |
| `HTTP 400` em outra chamada da API | Versão do Metabase com API diferente da v65: fixe `MB_VERSION` numa versão testada |
| Metabase lento ou reiniciando | Pouca memória: o Metabase precisa de 1 a 2 GB além do ambiente do odh |

Para começar do zero (apaga usuários, perguntas e dashboards do Metabase, não o Data Lake):
```bash
docker compose down -v
```
