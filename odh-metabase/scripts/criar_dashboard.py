#!/usr/bin/env python3
"""
Cria (ou atualiza) no Metabase o dashboard "Análises Exploratórias — SINAN × SIM × Censo Escolar".

O que faz, nesta ordem:
  1. espera o Metabase responder em /api/health;
  2. na primeira subida, faz o setup (cria o administrador do .env);
  3. entra com o administrador;
  4. cadastra o ClickHouse do odh-data-integration (se ainda não existir) e pede a sincronização;
  5. registra o mapa das UFs (GeoJSON) para o gráfico de mapa;
  6. espera o Metabase enxergar as colunas uf e municipio_uf da view painel_municipio_2023,
     que são a base dos filtros UF e Município;
  7. cria a coleção "ObservaDH - Oficina";
  8. cria ou atualiza as perguntas SQL (uma por cartão);
  9. cria ou atualiza o dashboard, com os filtros UF e Município ligados a todas as perguntas.

Pode rodar quantas vezes quiser: perguntas e dashboard são encontrados pelo nome e
atualizados, sem duplicar. O layout do dashboard é refeito a cada execução.

Só usa a biblioteca padrão do Python 3.8+. Lê o .env da raiz do repositório.
Uso:  python3 scripts/criar_dashboard.py [--url http://localhost:3000]

Feito contra a API do Metabase v65 (campos conferidos no código-fonte do Metabase).
"""
import argparse
import colorsys
import json
import os
import sys
import time
import urllib.error
import urllib.request
import uuid

RAIZ = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))

NOME_BANCO = "ODH ClickHouse"
NOME_COLECAO = "ObservaDH - Oficina"
NOME_DASHBOARD = "Análises Exploratórias — SINAN × SIM × Censo Escolar"

# Todas as perguntas leem desta view (uma linha por código de município).
SCHEMA_PAINEL = "odh_analise"
TABELA_PAINEL = "painel_municipio_2023"

# Mapa das UFs. Na v0.65 o Metabase só aceita GeoJSON por URL pública ou por arquivo no classpath
# do Java. O arquivo fica no repositório (geojson/brasil-uf.json); o docker-compose.yml monta a
# pasta e põe no classpath (MB_ALLOW_CLASSPATH_GEOJSON + JAVA_OPTS): o mapa não depende de internet.
# Se o Metabase recusar o caminho do classpath, o script tenta a URL pública de onde o arquivo
# veio (aí o Metabase precisa de internet). MB_GEOJSON_UF_URL, se definida, é usada sozinha.
# Propriedades usadas: "sigla" (casa com a coluna uf) e "name" (nome mostrado no mapa).
GEOJSON_CHAVE = "br_uf"
GEOJSON_URL_LOCAL = "odh-geojson/brasil-uf.json"
GEOJSON_URL_PUBLICA = ("https://raw.githubusercontent.com/codeforgermany/click_that_hood/"
                       "main/public/data/brazil-states.geojson")

# ── Cores ─────────────────────────────────────────────────────────────────────
# A mesma cor para o mesmo tipo de violência em todos os gráficos:
#   roxo     = interpessoal (SINAN interpessoal, SIM agressão)
#   vermelho = autoprovocada, ou intrapessoal (SINAN autoprovocada, SIM suicídio)
# Os big numbers não têm cor configurável no Metabase: a legenda fica no texto do cabeçalho.
COR_INTERPESSOAL = "#6B3FA0"
COR_AUTOPROVOCADA = "#C0392B"


def _hex_para_rgb(cor):
    cor = cor.lstrip("#")
    return tuple(int(cor[i:i + 2], 16) / 255 for i in (0, 2, 4))


def _rgb_para_hex(rgb):
    return "#" + "".join(f"{round(max(0.0, min(1.0, c)) * 255):02X}" for c in rgb)


def _hsl(cor, luz=None, escurecer=0.0, saturar=0.0):
    """Mesmas operações da biblioteca color usada pelo Metabase: lightness, darken, saturate."""
    h, l, s = colorsys.rgb_to_hls(*_hex_para_rgb(cor))
    if luz is not None:
        l = luz / 100
    l = l * (1 - escurecer)
    s = min(1.0, s * (1 + saturar))
    return colorsys.hls_to_rgb(h, l, s)


def escala_mapa(cor):
    """5 tons, do claro ao escuro, calculados como o Metabase calcula a escala padrão do mapa."""
    claro = _hsl(cor, luz=92, saturar=0.1)
    escuro = _hsl(cor, escurecer=0.2, saturar=0.1)
    tons = [_rgb_para_hex(tuple(a + (b - a) * t for a, b in zip(claro, escuro)))
            for t in (0, 0.25, 0.5, 0.75, 1)]
    tons[-1] = _rgb_para_hex(_hsl(cor, escurecer=0.3, saturar=0.1))
    return tons


def escala_tabela(colunas, cor):
    """Formatação condicional da tabela: fundo do transparente (menor valor da coluna) até a cor
    a 45% (maior valor). Cada coluna usa o próprio mínimo e máximo. O texto continua legível."""
    r, g, b = (round(c * 255) for c in _hex_para_rgb(cor))
    return {
        "columns": colunas,
        "type": "range",
        "colors": [f"rgba({r}, {g}, {b}, 0)", f"rgba({r}, {g}, {b}, 0.45)"],
        "min_type": None,
        "max_type": None,
        "min_value": 0,
        "max_value": 100,
    }

# ── Filtros ───────────────────────────────────────────────────────────────────
# São "field filters": cada pergunta tem as variáveis {{uf}} e {{municipio}} ligadas às colunas
# da view. Sem valor escolhido, o Metabase troca a variável por 1 = 1 (vale o Brasil todo).
# O filtro Município é ligado ao UF (filteringParameters): a lista mostra só os municípios da UF.
PARAM_UF = {
    "id": "uf",
    "name": "UF",
    "slug": "uf",
    "type": "string/=",
    "sectionId": "location",
}
PARAM_MUNICIPIO = {
    "id": "municipio",
    "name": "Município",
    "slug": "municipio",
    "type": "string/=",
    "sectionId": "location",
    "filteringParameters": ["uf"],
}
# (parâmetro do dashboard, variável no SQL, coluna da view, como a lista de valores aparece)
FILTROS = [
    (PARAM_UF, "uf", "uf", "list"),
    (PARAM_MUNICIPIO, "municipio", "municipio_uf", "search"),
]

PAINEL = f"{SCHEMA_PAINEL}.{TABELA_PAINEL}"
FILTRO_SQL = "{{uf}} AND {{municipio}}"

# ── Perguntas ─────────────────────────────────────────────────────────────────
# chave: identificador interno, usado no layout
# vis: visualization_settings do Metabase

SQL_TOPO = f"""
SELECT
    sum(mat_6_17)             AS matriculas_6_17,
    sum(interp_escola_6_17)   AS interpessoal_na_escola,
    sum(autoprov_escola_6_17) AS autoprovocada_na_escola,
    sum(agressao_6_17)        AS obitos_por_agressao,
    sum(suicidio_6_17)        AS obitos_por_suicidio
FROM {PAINEL}
WHERE {FILTRO_SQL}
"""

SQL_CORRESPONDENCIA = f"""
SELECT
    round(100 * countIf(notif_total > 0  AND situacao = 'ATIVO') / nullIf(countIf(notif_total > 0), 0), 1)  AS sinan_casa,
    round(100 * countIf(obitos_total > 0 AND situacao = 'ATIVO') / nullIf(countIf(obitos_total > 0), 0), 1) AS sim_casa,
    round(100 * countIf(escolas > 0      AND situacao = 'ATIVO') / nullIf(countIf(escolas > 0), 0), 1)      AS censo_casa
FROM {PAINEL}
WHERE {FILTRO_SQL}
"""


def numero(campo, sufixo=None):
    """visualization_settings de um big number que mostra uma coluna de uma consulta com várias."""
    vis = {"scalar.field": campo}
    if sufixo:
        vis["scalar.suffix"] = sufixo
    return vis


PERGUNTAS = [
    # Linha do topo
    {"chave": "mat_6_17", "nome": "Matrículas de 6 a 17 anos",
     "display": "scalar", "sql": SQL_TOPO, "vis": numero("matriculas_6_17")},
    {"chave": "interp_escola", "nome": "SINAN: violência interpessoal na escola, 6 a 17 anos",
     "display": "scalar", "sql": SQL_TOPO, "vis": numero("interpessoal_na_escola")},
    {"chave": "autoprov_escola", "nome": "SINAN: violência autoprovocada na escola, 6 a 17 anos",
     "display": "scalar", "sql": SQL_TOPO, "vis": numero("autoprovocada_na_escola")},
    {"chave": "sim_agressao", "nome": "SIM: óbitos por agressão, 6 a 17 anos",
     "display": "scalar", "sql": SQL_TOPO, "vis": numero("obitos_por_agressao")},
    {"chave": "sim_suicidio", "nome": "SIM: óbitos por suicídio, 6 a 17 anos",
     "display": "scalar", "sql": SQL_TOPO, "vis": numero("obitos_por_suicidio")},

    # Por UF
    {
        "chave": "uf_interp_escola",
        "nome": "Violência interpessoal na escola (6 a 17 anos), por UF",
        "display": "row",
        "vis": {
            "graph.dimensions": ["uf"],
            "graph.metrics": ["notificacoes"],
            "series_settings": {"notificacoes": {"color": COR_INTERPESSOAL}},
        },
        "sql": f"""
SELECT uf, sum(interp_escola_6_17) AS notificacoes
FROM {PAINEL}
WHERE {FILTRO_SQL} AND uf IS NOT NULL
GROUP BY uf
ORDER BY notificacoes DESC
""",
    },
    {
        "chave": "mapa_interp_escola",
        "nome": "Violência interpessoal na escola por 10 mil matrículas (6 a 17 anos), por UF",
        "display": "map",
        "vis": {
            "map.type": "region",
            "map.region": GEOJSON_CHAVE,
            "map.dimension": "uf",
            "map.metric": "por_10_mil_matriculas",
            "map.colors": escala_mapa(COR_INTERPESSOAL),
        },
        "sql": f"""
SELECT uf, round(10000 * sum(interp_escola_6_17) / nullIf(sum(mat_6_17), 0), 2) AS por_10_mil_matriculas
FROM {PAINEL}
WHERE {FILTRO_SQL} AND uf IS NOT NULL
GROUP BY uf
ORDER BY uf
""",
    },

    # Municípios
    {
        "chave": "mun_tipos",
        "nome": "Municípios com 5 mil ou mais matrículas de 6 a 17 anos: tipos de violência na escola",
        "display": "table",
        "vis": {
            "table.column_formatting": [
                escala_tabela(["Interpessoal na escola", "Física", "Psicológica/moral", "Sexual",
                               "Negligência/abandono", "SIM: óbitos por agressão",
                               "SIM: agressão na escola/instituição"], COR_INTERPESSOAL),
                escala_tabela(["Autoprovocada na escola", "SIM: óbitos por suicídio",
                               "SIM: suicídio na escola/instituição"], COR_AUTOPROVOCADA),
            ],
        },
        "sql": f"""
SELECT
    uf                              AS "UF",
    municipio                       AS "Município",
    mat_6_17                        AS "Matrículas 6-17",
    interp_escola_6_17              AS "Interpessoal na escola",
    interp_escola_6_17_fisica       AS "Física",
    interp_escola_6_17_psicologica  AS "Psicológica/moral",
    interp_escola_6_17_sexual       AS "Sexual",
    interp_escola_6_17_negligencia  AS "Negligência/abandono",
    autoprov_escola_6_17            AS "Autoprovocada na escola",
    agressao_6_17                   AS "SIM: óbitos por agressão",
    suicidio_6_17                   AS "SIM: óbitos por suicídio",
    agressao_escola_6_17            AS "SIM: agressão na escola/instituição",
    suicidio_escola_6_17            AS "SIM: suicídio na escola/instituição"
FROM {PAINEL}
WHERE {FILTRO_SQL} AND mat_6_17 >= 5000
ORDER BY interp_escola_6_17 DESC, mat_6_17 DESC
LIMIT 100
""",
    },
    {
        "chave": "silenciosos",
        "nome": "Municípios silenciosos: 5 mil ou mais matrículas de 6 a 17 anos e nenhuma notificação de 6 a 17",
        "display": "table",
        "sql": f"""
SELECT
    uf           AS "UF",
    municipio    AS "Município",
    mat_6_17     AS "Matrículas 6-17",
    escolas      AS "Escolas ativas",
    notif_total  AS "Notificações (todas as idades)"
FROM {PAINEL}
WHERE {FILTRO_SQL} AND mat_6_17 >= 5000 AND notif_6_17 = 0 AND situacao = 'ATIVO'
ORDER BY mat_6_17 DESC
LIMIT 200
""",
    },
    {
        "chave": "psicologo",
        "nome": "Violência autoprovocada na escola por 10 mil matrículas, por % de escolas com psicólogo "
                "(municípios com 5 mil ou mais matrículas de 6 a 17 anos)",
        "display": "bar",
        "vis": {
            "graph.dimensions": ["faixa_de_escolas_com_psicologo"],
            "graph.metrics": ["autoprovocada_por_10_mil_matriculas"],
            "graph.x_axis.scale": "ordinal",
            "graph.show_values": True,
            "series_settings": {"autoprovocada_por_10_mil_matriculas": {"color": COR_AUTOPROVOCADA}},
        },
        "sql": f"""
SELECT
    concat(faixa, ' (', toString(count()), if(count() = 1, ' município)', ' municípios)')) AS faixa_de_escolas_com_psicologo,
    round(10000 * sum(autoprov_escola_6_17) / nullIf(sum(mat_6_17), 0), 2) AS autoprovocada_por_10_mil_matriculas
FROM (
    SELECT
        autoprov_escola_6_17,
        mat_6_17,
        multiIf(pct_escolas_com_psicologo = 0, 1, pct_escolas_com_psicologo <= 25, 2,
                pct_escolas_com_psicologo <= 50, 3, 4)                                  AS ordem,
        multiIf(ordem = 1, 'Nenhuma', ordem = 2, 'Até 25%', ordem = 3, '25% a 50%', 'Mais de 50%') AS faixa
    FROM {PAINEL}
    WHERE {FILTRO_SQL} AND mat_6_17 >= 5000
)
GROUP BY ordem, faixa
ORDER BY ordem
""",
    },

    # Correspondência dos cruzamentos: códigos de município de cada base × dimensão de municípios
    {"chave": "c_sinan", "nome": "SINAN: códigos de município que casam com a dimensão",
     "display": "scalar", "sql": SQL_CORRESPONDENCIA, "vis": numero("sinan_casa", "%")},
    {"chave": "c_sim", "nome": "SIM: códigos de município que casam com a dimensão",
     "display": "scalar", "sql": SQL_CORRESPONDENCIA, "vis": numero("sim_casa", "%")},
    {"chave": "c_censo", "nome": "Censo Escolar: códigos de município que casam com a dimensão",
     "display": "scalar", "sql": SQL_CORRESPONDENCIA, "vis": numero("censo_casa", "%")},
]

# ── Textos ────────────────────────────────────────────────────────────────────
TEXTO_CABECALHO = (
    "## Análises Exploratórias — SINAN × SIM × Censo Escolar\n"
    "Dados de 2023, crianças e adolescentes de **6 a 17 anos**. SINAN: violência notificada que "
    "**ocorreu na escola**. SIM: óbitos por agressão e por suicídio. Censo Escolar: matrículas e escolas. "
    "Os filtros **UF** e **Município** valem para todos os cartões. Definições, códigos e limites de "
    "leitura estão no **rodapé**.\n\n"
    "Cores dos gráficos: **roxo** = violência interpessoal (SINAN) e óbitos por agressão (SIM); "
    "**vermelho** = violência autoprovocada (SINAN) e óbitos por suicídio (SIM)."
)

TEXTO_CORRESPONDENCIA = (
    "### Correspondência dos cruzamentos\n"
    "Validação da chave: para cada base, a % dos códigos de município que aparecem nela em 2023 e "
    "existem como município ativo na dimensão de municípios. O que não casa é 100% menos o que casa."
)

TEXTO_RODAPE = """\
## Como ler este painel

**Fontes (2023)**
- **SINAN Violência interpessoal/autoprovocada** (arquivo `VIOLBR23`, DATASUS): uma linha por *notificação* (ficha), não por pessoa. A mesma vítima pode ter mais de uma ficha.
- **SIM, Sistema de Informações sobre Mortalidade** (27 arquivos estaduais `DO<UF>2023`, DATASUS): uma linha por *declaração de óbito*. O arquivo nacional `DOBR2023` não é usado, para não contar óbitos em dobro.
- **Censo Escolar** (INEP, `microdados_ed_basica_2023`): uma linha por *escola*. Só escolas em atividade (`TP_SITUACAO_FUNCIONAMENTO = 1`).
- As três bases passam pela camada Clean do Data Lake ObservaDH e são cruzadas nas views do banco `odh_analise` (ClickHouse).

**Idade: 6 a 17 anos**
- SINAN: `NU_IDADE_N` de 4006 a 4017 (1º dígito 4 = idade em anos).
- SIM: `IDADE` de 406 a 417 (1º dígito 4 = idade em anos).
- Censo: soma de `QT_MAT_BAS_6_10`, `QT_MAT_BAS_11_14` e `QT_MAT_BAS_15_17` (matrículas da educação básica por faixa de idade).

**SINAN: na escola, interpessoal e autoprovocada**
- Na escola: `LOCAL_OCOR = 03` (Escola).
- Interpessoal: `LES_AUTOP = 2` (a lesão *não* foi autoprovocada). Autoprovocada: `LES_AUTOP = 1` (sim). Fichas com 8 (não se aplica), 9 (ignorado) ou em branco não entram em nenhum dos dois números; por isso eles não somam o total de notificações na escola.
- Tipos de violência (tabela de municípios, só violência interpessoal): `VIOL_FISIC` física, `VIOL_PSICO` psicológica/moral, `VIOL_SEXU` sexual, `VIOL_NEGLI` negligência/abandono, contados quando marcados 1 (sim). Uma ficha pode marcar mais de um tipo, então as colunas de tipo não somam a coluna "Interpessoal na escola".

**SIM: agressão e suicídio**
- Óbitos por agressão: causa básica (`CAUSABAS`, CID-10) de X85 a Y09. Óbitos por suicídio (lesão autoprovocada intencionalmente): X60 a X84. Intervenção legal (Y35–Y36) não entra.
- Os números do topo e as colunas "óbitos por agressão/suicídio" contam qualquer local.
- O SIM não tem a opção "escola" no local do óbito (`LOCOCOR`). As colunas "na escola/instituição" usam o 4º caractere do CID, que nesses grupos indica o local da ocorrência: **.2 = escolas, outras instituições e áreas de administração pública**. A categoria é mais ampla que a escola (inclui, por exemplo, universidades, bibliotecas, tribunais e teatros). Em Y06 e Y07 o 4º caractere indica o autor, não o local, e esses códigos ficam fora.

**Município e filtros**
- SINAN e SIM usam o município de **ocorrência** (`ID_MN_OCOR`, `CODMUNOCOR`); o Censo usa o município da escola. A chave é o código do município com 6 dígitos (o do Censo tem 7, com dígito verificador; usam-se os 6 primeiros). Nomes de municípios: cadastro do DATASUS (CADMUN, documentação do SIM).
- Notificação do SINAN sem município de ocorrência entra como "Município ignorado" da UF de ocorrência (`SG_UF_OCOR`). Notificação sem município e sem UF de ocorrência, e óbito do SIM sem `CODMUNOCOR`, entram como "Ignorado ou exterior", que só conta quando nenhuma UF está escolhida.
- **UF**: todos os registros que ocorreram na UF, inclusive os de município ignorado. **Município**: só os municípios marcados; a lista mostra os municípios da UF escolhida, com a UF entre parênteses. Escolher só a UF ou marcar todos os municípios dela dá o mesmo resultado, a não ser pelos registros de município ignorado, que têm uma linha própria na lista ("Município ignorado (UF)").
- Sem filtro, os números são do Brasil inteiro. Os gráficos por UF e o mapa também seguem os filtros.

**Indicadores**
- Mapa: notificações de violência interpessoal na escola × 10.000 ÷ matrículas de 6 a 17 anos da UF.
- % de escolas com psicólogo: escolas em atividade com `QT_PROF_PSICOLOGO` maior que zero ÷ escolas em atividade do município. O gráfico usa só municípios com 5 mil ou mais matrículas de 6 a 17 anos, separados em faixas (nenhuma, até 25%, 25% a 50%, mais de 50%); a barra é a violência autoprovocada na escola × 10.000 ÷ matrículas de 6 a 17 anos dos municípios da faixa. O número de municípios de cada faixa aparece no rótulo.
- Municípios silenciosos: 5 mil ou mais matrículas de 6 a 17 anos e nenhuma notificação de violência com vítima de 6 a 17 anos, em qualquer local, interpessoal ou autoprovocada.

**Correspondência dos cruzamentos**
- Valida a chave do cruzamento, o código do município. Conta **códigos de município distintos**, não registros, e usa a **base inteira de 2023**, não o recorte do painel: SINAN = município de ocorrência de todas as notificações do `VIOLBR23` (qualquer idade e local); SIM = município de ocorrência de todos os óbitos dos 27 arquivos estaduais; Censo = município das escolas em atividade.
- Casa: o código existe como município ativo na dimensão de municípios (`odh_analise.dim_municipio`, cadastro CADMUN do DATASUS, 6 dígitos).
- Não casa: "município ignorado" da UF (código terminado em 0000, que inclui as notificações sem município de ocorrência), "ignorado ou exterior" (000000), código antigo do cadastro (transferido ou extinto) e código que não existe no cadastro. Para ver quais são: `SELECT * FROM odh_analise.painel_municipio_2023 WHERE situacao != 'ATIVO'`.

**Limites de leitura**
- Os números mostram o que foi **notificado ou registrado**, não toda a violência que acontece. A notificação depende da rede de serviços: mais notificações podem indicar mais identificação e registro, não mais casos.
- Matrículas são uma aproximação da população de 6 a 17 anos: quem está fora da escola não entra.
- Não há ligação pessoa a pessoa entre as bases (dados públicos sem identificação): o cruzamento é feito por município.
- Em municípios pequenos, um caso muda muito a taxa; números absolutos acompanham o tamanho da população.
- A relação entre psicólogo e violência autoprovocada não é de causa e efeito: ter psicólogo pode aumentar a identificação e a notificação.
- Se o arquivo do SIM de alguma UF não estiver carregado, os números do SIM dessa UF ficam vazios. Para conferir: `SELECT * FROM odh_analise.sim_cobertura_2023`.
"""

# ── Layout: grade de 24 colunas. (chave, coluna, linha, largura, altura) ──────
TEXTOS = {
    "txt_cabecalho": TEXTO_CABECALHO,
    "txt_correspondencia": TEXTO_CORRESPONDENCIA,
    "txt_rodape": TEXTO_RODAPE,
}
# Altura do rodapé em linhas da grade. A altura de cada linha cresce com a largura da tela
# (largura ÷ 24 ÷ 10/9), então o mesmo texto ocupa menos linhas numa tela larga. 18 cabe numa
# tela de 1920 px de largura; em telas menores o cartão ganha barra de rolagem, sem cortar texto.
# Para ajustar sem editar o script: MB_RODAPE_ALTURA=22 python3 scripts/criar_dashboard.py
ALTURA_RODAPE_PADRAO = 18

LAYOUT = [
    ("txt_cabecalho", 0, 0, 24, 3),
    ("mat_6_17", 0, 3, 5, 3),
    ("interp_escola", 5, 3, 5, 3),
    ("autoprov_escola", 10, 3, 5, 3),
    ("sim_agressao", 15, 3, 5, 3),
    ("sim_suicidio", 20, 3, 4, 3),
    ("uf_interp_escola", 0, 6, 12, 10),
    ("mapa_interp_escola", 12, 6, 12, 10),
    ("mun_tipos", 0, 16, 24, 9),
    ("silenciosos", 0, 25, 12, 8),
    ("psicologo", 12, 25, 12, 8),
    ("txt_correspondencia", 0, 33, 24, 2),
    ("c_sinan", 0, 35, 8, 3),
    ("c_sim", 8, 35, 8, 3),
    ("c_censo", 16, 35, 8, 3),
    ("txt_rodape", 0, 38, 24, ALTURA_RODAPE_PADRAO),  # altura trocada por MB_RODAPE_ALTURA, se definida
]


# ── Utilidades ────────────────────────────────────────────────────────────────
def ler_env(caminho):
    """Lê um .env simples (CHAVE=valor). Variáveis de ambiente já definidas têm prioridade."""
    valores = {}
    if os.path.exists(caminho):
        with open(caminho, encoding="utf-8") as f:
            for linha in f:
                linha = linha.strip()
                if not linha or linha.startswith("#") or "=" not in linha:
                    continue
                chave, valor = linha.split("=", 1)
                valores[chave.strip()] = valor.strip().strip('"').strip("'")
    for k, v in os.environ.items():
        if k.startswith(("MB_", "CLICKHOUSE_")):
            valores[k] = v
    return valores


class Metabase:
    def __init__(self, url):
        self.url = url.rstrip("/")
        self.sessao = None

    def chamar(self, metodo, caminho, corpo=None, aceitar_erro=False):
        dados = json.dumps(corpo).encode("utf-8") if corpo is not None else None
        req = urllib.request.Request(self.url + caminho, data=dados, method=metodo)
        req.add_header("Content-Type", "application/json")
        if self.sessao:
            req.add_header("X-Metabase-Session", self.sessao)
        try:
            with urllib.request.urlopen(req, timeout=120) as resp:
                texto = resp.read().decode("utf-8")
                return json.loads(texto) if texto else None
        except urllib.error.HTTPError as e:
            detalhe = e.read().decode("utf-8", errors="replace")
            if aceitar_erro:
                return {"_erro": e.code, "_detalhe": detalhe}
            sys.exit(f"[ERRO] {metodo} {caminho} -> HTTP {e.code}\n{detalhe[:2000]}")

    def esperar(self, segundos=300):
        print(f"[..] Esperando o Metabase em {self.url} (até {segundos}s)")
        limite = time.time() + segundos
        while time.time() < limite:
            try:
                with urllib.request.urlopen(self.url + "/api/health", timeout=5) as resp:
                    if json.loads(resp.read().decode()).get("status") == "ok":
                        print("[OK] Metabase no ar")
                        return
            except Exception:
                pass
            time.sleep(5)
        sys.exit("[ERRO] O Metabase não respondeu. Veja: docker compose logs metabase")


def lista(resposta):
    """Algumas listagens devolvem uma lista; outras, {"data": [...]}."""
    if isinstance(resposta, dict):
        return resposta.get("data", [])
    return resposta or []


def erro(resp):
    return isinstance(resp, dict) and "_erro" in resp


# ── Passos ────────────────────────────────────────────────────────────────────
def setup_e_login(mb, env):
    props = mb.chamar("GET", "/api/session/properties")
    if not props.get("has-user-setup"):
        print("[..] Primeira subida: criando o administrador")
        mb.chamar("POST", "/api/setup", {
            "token": props["setup-token"],
            "user": {
                "email": env.get("MB_ADMIN_EMAIL", "admin@odh.local"),
                "password": env.get("MB_ADMIN_PASSWORD", "oficina!2026"),
                "first_name": env.get("MB_ADMIN_NOME", "Deivid"),
                "last_name": env.get("MB_ADMIN_SOBRENOME", "Costa"),
            },
            "prefs": {
                "site_name": env.get("MB_SITE_NAME", "Oficina Data Lake"),
                "site_locale": "pt_BR",
            },
        })
        setup_agora = True
    else:
        setup_agora = False
    resp = mb.chamar("POST", "/api/session", {
        "username": env.get("MB_ADMIN_EMAIL", "admin@odh.local"),
        "password": env.get("MB_ADMIN_PASSWORD", "oficina!2026"),
    }, aceitar_erro=True)
    if erro(resp):
        if setup_agora:
            sys.exit(f"[ERRO] Login falhou logo após o setup: HTTP {resp['_erro']}\n{resp['_detalhe'][:500]}")
        sys.exit(
            "[ERRO] O Metabase já tem um administrador, e o e-mail ou a senha do .env não conferem.\n"
            "  - Se você criou o usuário pela tela (ou com outro .env), ponha esse e-mail e essa senha\n"
            "    em MB_ADMIN_EMAIL / MB_ADMIN_PASSWORD e rode de novo; ou\n"
            "  - recomece o Metabase do zero (apaga só usuários e dashboards do Metabase):\n"
            "    docker compose down -v && docker compose up -d && python3 scripts/criar_dashboard.py"
        )
    mb.sessao = resp["id"]
    print(f"[OK] Logado como {env.get('MB_ADMIN_EMAIL', 'admin@odh.local')}")


def garantir_banco(mb, env):
    for db in lista(mb.chamar("GET", "/api/database")):
        if db.get("name") == NOME_BANCO:
            # As views podem ter mudado desde o cadastro: pede para o Metabase ler de novo.
            mb.chamar("POST", f"/api/database/{db['id']}/sync_schema", aceitar_erro=True)
            print(f"[OK] Banco '{NOME_BANCO}' já cadastrado (id {db['id']}); sincronização pedida")
            return db["id"]
    print(f"[..] Cadastrando o ClickHouse ({env['CLICKHOUSE_HOST']}:{env['CLICKHOUSE_HTTP_PORT']})")
    db = mb.chamar("POST", "/api/database", {
        "name": NOME_BANCO,
        "engine": "clickhouse",
        "details": {
            "host": env["CLICKHOUSE_HOST"],
            "port": int(env["CLICKHOUSE_HTTP_PORT"]),
            "user": env["CLICKHOUSE_USER"],
            "password": env["CLICKHOUSE_PASSWORD"],
            "dbname": env.get("CLICKHOUSE_DB_ANALISE", "odh_analise"),
            "scan-all-databases": False,
            "ssl": False,
        },
        "is_full_sync": True,
    }, aceitar_erro=True)
    if erro(db):
        sys.exit(
            f"[ERRO] O Metabase não conseguiu conectar no ClickHouse: HTTP {db['_erro']}\n"
            f"{db['_detalhe'][:500]}\n\n"
            f"  Tentou: {env['CLICKHOUSE_USER']}@{env['CLICKHOUSE_HOST']}:{env['CLICKHOUSE_HTTP_PORT']}, "
            f"banco {env.get('CLICKHOUSE_DB_ANALISE', 'odh_analise')}\n"
            "  - Usuário/senha errados: copie CLICKHOUSE_USER e CLICKHOUSE_PASSWORD do .env do\n"
            "    odh-data-integration para o .env deste repositório e rode de novo.\n"
            "  - Host não encontrado: confira ODH_NETWORK (docker network ls | grep airflow-net)\n"
            "    e se o ClickHouse está de pé no outro compose.\n"
            "  - Banco não existe: rode antes o sql/dim_municipio.sql e o sql/cruzamentos_2023.sql."
        )
    mb.chamar("POST", f"/api/database/{db['id']}/sync_schema")
    print(f"[OK] Banco cadastrado (id {db['id']})")
    return db["id"]


def garantir_mapa(mb, env):
    """Registra o GeoJSON das UFs em Admin > Mapas. Se falhar, o resto do dashboard segue.

    Tenta primeiro o arquivo local (classpath, montado pelo compose). Se o Metabase recusar,
    tenta a URL pública, que exige internet no Metabase."""
    if env.get("MB_GEOJSON_UF_URL"):
        urls = [env["MB_GEOJSON_UF_URL"]]
    else:
        urls = [GEOJSON_URL_LOCAL, GEOJSON_URL_PUBLICA]
    atual = mb.chamar("GET", "/api/setting/custom-geojson", aceitar_erro=True)
    atual = {} if erro(atual) or not isinstance(atual, dict) else atual
    novo = {k: v for k, v in atual.items() if not (isinstance(v, dict) and v.get("builtin"))}
    for url in urls:
        novo[GEOJSON_CHAVE] = {
            "name": "Brasil - UFs",
            "url": url,
            "region_key": "sigla",
            "region_name": "name",
        }
        resp = mb.chamar("PUT", "/api/setting/custom-geojson", {"value": novo}, aceitar_erro=True)
        if not erro(resp):
            local = "arquivo local, sem internet" if url == GEOJSON_URL_LOCAL else "URL externa"
            print(f"[OK] Mapa das UFs registrado ({GEOJSON_CHAVE}: {url}, {local})")
            return
        print(f"[AVISO] O Metabase recusou o mapa em {url}: HTTP {resp['_erro']}\n"
              f"        {resp['_detalhe'][:300]}")
        if url == GEOJSON_URL_LOCAL:
            print("        O arquivo não está no classpath do Metabase. Confira se o container foi recriado\n"
                  "        com o docker-compose.yml novo (docker compose up -d) e se ele enxerga o arquivo:\n"
                  "        docker compose exec metabase ls -l /odh-classpath/odh-geojson\n"
                  "        Tentando a URL pública...")
    print("[AVISO] O cartão de mapa vai ficar com erro; o resto do dashboard funciona.")


def campos_do_painel(mb, banco_id, segundos=300):
    """Espera a sincronização trazer a view do painel e devolve {coluna: id do campo}."""
    precisa = {coluna for _, _, coluna, _ in FILTROS}
    print(f"[..] Esperando o Metabase ler {PAINEL} (até {segundos}s)")
    limite = time.time() + segundos
    while True:
        meta = mb.chamar("GET", f"/api/database/{banco_id}/metadata?include_hidden=true")
        for t in (meta or {}).get("tables", []):
            if t.get("name") == TABELA_PAINEL and t.get("schema") in (SCHEMA_PAINEL, None):
                campos = {f["name"]: f["id"] for f in t.get("fields", [])}
                if precisa <= set(campos):
                    print(f"[OK] {PAINEL} encontrada (tabela {t['id']})")
                    return campos
        if time.time() > limite:
            sys.exit(
                f"[ERRO] O Metabase não mostrou {PAINEL} com as colunas {', '.join(sorted(precisa))}.\n"
                "  - Confira se rodou sql/dim_municipio.sql e depois sql/cruzamentos_2023.sql no ClickHouse;\n"
                "  - em Admin > Bancos de dados > ODH ClickHouse, clique em 'Sincronizar esquema' e rode de novo."
            )
        time.sleep(5)


def configurar_campos(mb, campos):
    """UF vira lista de opções; Município vira busca (são mais de 5 mil)."""
    for _, _, coluna, modo in FILTROS:
        campo_id = campos[coluna]
        mb.chamar("PUT", f"/api/field/{campo_id}", {"has_field_values": modo}, aceitar_erro=True)
        if modo == "list":
            mb.chamar("POST", f"/api/field/{campo_id}/rescan_values", aceitar_erro=True)
    print("[OK] Campos dos filtros configurados (UF em lista, Município com busca)")


def garantir_colecao(mb):
    for col in lista(mb.chamar("GET", "/api/collection")):
        if col.get("name") == NOME_COLECAO and not col.get("archived"):
            return col["id"]
    col = mb.chamar("POST", "/api/collection", {
        "name": NOME_COLECAO,
        "description": "Análises exploratórias da camada Clean do Data Lake ObservaDH (oficina).",
    })
    print(f"[OK] Coleção '{NOME_COLECAO}' criada (id {col['id']})")
    return col["id"]


def itens_da_colecao(mb, colecao_id, modelo):
    resp = mb.chamar("GET", f"/api/collection/{colecao_id}/items?models={modelo}")
    return {i["name"]: i["id"] for i in lista(resp) if i.get("model") == modelo}


def corpo_pergunta(p, banco_id, campos):
    tags = {}
    for param, variavel, coluna, _ in FILTROS:
        tags[variavel] = {
            "id": str(uuid.uuid5(uuid.NAMESPACE_URL, f"odh-metabase/{variavel}/{p['chave']}")),
            "name": variavel,
            "display-name": param["name"],
            "type": "dimension",
            "dimension": ["field", campos[coluna], None],
            "widget-type": "string/=",
        }
    return {
        "name": p["nome"],
        "display": p["display"],
        "visualization_settings": p.get("vis", {}),
        "dataset_query": {
            "database": banco_id,
            "type": "native",
            "native": {"query": p["sql"].strip(), "template-tags": tags},
        },
    }


def garantir_perguntas(mb, banco_id, colecao_id, campos):
    existentes = itens_da_colecao(mb, colecao_id, "card")
    ids = {}
    for p in PERGUNTAS:
        corpo = corpo_pergunta(p, banco_id, campos)
        if p["nome"] in existentes:
            card_id = existentes[p["nome"]]
            mb.chamar("PUT", f"/api/card/{card_id}", corpo)
            print(f"[OK] Pergunta atualizada: {p['nome']}")
        else:
            corpo["collection_id"] = colecao_id
            card_id = mb.chamar("POST", "/api/card", corpo)["id"]
            print(f"[OK] Pergunta criada: {p['nome']}")
        ids[p["chave"]] = card_id
    return ids


def cartao_texto(id_negativo, col, lin, larg, alt, texto):
    return {
        "id": id_negativo,
        "card_id": None,
        "col": col, "row": lin, "size_x": larg, "size_y": alt,
        "parameter_mappings": [],
        "visualization_settings": {
            "virtual_card": {
                "name": None, "display": "text", "visualization_settings": {},
                "dataset_query": {}, "archived": False,
            },
            "text": texto,
        },
    }


def garantir_dashboard(mb, colecao_id, card_ids, altura_rodape=ALTURA_RODAPE_PADRAO):
    parametros = [param for param, _, _, _ in FILTROS]
    existentes = itens_da_colecao(mb, colecao_id, "dashboard")
    if NOME_DASHBOARD in existentes:
        dash_id = existentes[NOME_DASHBOARD]
    else:
        dash_id = mb.chamar("POST", "/api/dashboard", {
            "name": NOME_DASHBOARD,
            "collection_id": colecao_id,
            "parameters": parametros,
        })["id"]
        print(f"[OK] Dashboard criado (id {dash_id})")

    dashcards = []
    for i, (chave, col, lin, larg, alt) in enumerate(LAYOUT, start=1):
        if chave == "txt_rodape":
            alt = altura_rodape
        if chave in TEXTOS:
            dashcards.append(cartao_texto(-i, col, lin, larg, alt, TEXTOS[chave]))
            continue
        card_id = card_ids[chave]
        dashcards.append({
            "id": -i,
            "card_id": card_id,
            "col": col, "row": lin, "size_x": larg, "size_y": alt,
            "parameter_mappings": [
                {"parameter_id": param["id"], "card_id": card_id,
                 "target": ["dimension", ["template-tag", variavel]]}
                for param, variavel, _, _ in FILTROS
            ],
            "visualization_settings": {},
        })

    # Envia o layout inteiro: dashcards que não vierem na lista são removidos.
    mb.chamar("PUT", f"/api/dashboard/{dash_id}", {
        "name": NOME_DASHBOARD,
        "parameters": parametros,
        "width": "full",
        "dashcards": dashcards,
    })
    print(f"[OK] Dashboard montado: {len(dashcards)} cartões, filtros UF e Município em "
          f"{len(PERGUNTAS)} perguntas")
    return dash_id


def main():
    env = ler_env(os.path.join(RAIZ, ".env"))
    ap = argparse.ArgumentParser(description=__doc__.split("\n\n")[0])
    ap.add_argument("--url", default=f"http://localhost:{env.get('MB_PORT', '3000')}")
    args = ap.parse_args()

    faltando = [k for k in ("MB_ADMIN_EMAIL", "MB_ADMIN_PASSWORD", "CLICKHOUSE_HOST",
                            "CLICKHOUSE_HTTP_PORT", "CLICKHOUSE_USER", "CLICKHOUSE_PASSWORD") if not env.get(k)]
    if faltando:
        sys.exit(f"[ERRO] Faltam no .env: {', '.join(faltando)} (copie o .env.example para .env)")

    try:
        altura_rodape = int(env.get("MB_RODAPE_ALTURA") or ALTURA_RODAPE_PADRAO)
    except ValueError:
        sys.exit(f"[ERRO] MB_RODAPE_ALTURA precisa ser um número inteiro: {env['MB_RODAPE_ALTURA']!r}")

    mb = Metabase(args.url)
    mb.esperar()
    setup_e_login(mb, env)
    banco_id = garantir_banco(mb, env)
    garantir_mapa(mb, env)
    campos = campos_do_painel(mb, banco_id)
    configurar_campos(mb, campos)
    colecao_id = garantir_colecao(mb)
    card_ids = garantir_perguntas(mb, banco_id, colecao_id, campos)
    dash_id = garantir_dashboard(mb, colecao_id, card_ids, altura_rodape)
    print(f"\nPronto: {mb.url}/dashboard/{dash_id}")


if __name__ == "__main__":
    main()
