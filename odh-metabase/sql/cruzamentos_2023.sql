-- =============================================================================
-- Análises exploratórias 2023 na camada Clean (ClickHouse) — SINAN VIOL × SIM × Censo Escolar
-- -----------------------------------------------------------------------------
-- Rodar DEPOIS do sql/dim_municipio.sql (o painel usa a tabela odh_analise.dim_municipio).
--
-- Entrada (tabelas da Clean, todas no formato standard_id Int64 + dados JSON):
--   odh.base_fonte_04_sinan_json  <- VIOLBR23.dbc  (notificações de violência, Brasil)
--   odh.base_fonte_03_sim         <- DO<UF>2023.dbc (27 arquivos estaduais, óbitos por UF de residência)
--                                    O arquivo nacional DOBR2023 fica de fora mesmo que seja baixado:
--                                    somá-lo aos estaduais contaria cada óbito duas vezes.
--   odh.base_fonte_23_censoedubas <- microdados_censo_escolar_2023.zip (1 linha por escola)
--
-- Os campos dentro de `dados` são texto (a Standard lê tudo como string; nomes em
-- minúsculas). Campos vazios viram NULL na Clean e somem do JSON, então todo acesso
-- é feito com cast para Nullable(String) e conversão explícita (toUInt16OrNull etc.).
--
-- Recorte do painel (decidido em 23/11/2026):
--   * idade de 6 a 17 anos nas três bases;
--   * SINAN: só o que ocorreu na escola (LOCAL_OCOR = 03), separado em interpessoal
--     (LES_AUTOP = 2, "não") e autoprovocada (LES_AUTOP = 1, "sim"); ignorado fica de fora das duas;
--   * SIM: óbitos por agressão (CID X85–Y09) e por lesão autoprovocada (X60–X84), sem
--     intervenção legal; em qualquer local, mais a parte com 4º caractere do CID = 2
--     ("escolas, outras instituições e áreas de administração pública");
--   * município de OCORRÊNCIA no SINAN e no SIM; município da escola no Censo.
--
-- Chave de cruzamento: município com 6 dígitos (padrão DATASUS).
--   SINAN id_mn_ocor e SIM codmunocor têm 6 dígitos; Censo co_municipio tem 7 -> left(…, 6).
--
-- Ordem: 0) conferência  1) views de linha  2) agregados por município
--        3) painel por município (base de todas as perguntas do Metabase)  4) cobertura do SIM
-- =============================================================================

CREATE DATABASE IF NOT EXISTS odh_analise;

-- Views da versão anterior que o painel não usa mais
DROP VIEW IF EXISTS odh_analise.painel_municipio_2023_dim;
DROP VIEW IF EXISTS odh_analise.painel_uf_2023;
DROP VIEW IF EXISTS odh_analise.qualidade_cruzamento_2023;
DROP VIEW IF EXISTS odh_analise.sinan_mun_res_2023;
DROP VIEW IF EXISTS odh_analise.sinan_mun_ocor_escola_2023;
DROP VIEW IF EXISTS odh_analise.sim_mun_res_2023;

-- -----------------------------------------------------------------------------
-- 0) Conferência: quais campos existem de fato em cada tabela (rodar antes)
-- -----------------------------------------------------------------------------
-- SELECT arrayJoin(JSONAllPaths(dados)) AS campo, count() AS linhas
-- FROM odh.base_fonte_23_censoedubas
-- WHERE dados.arquivo_origem::Nullable(String) = 'microdados_ed_basica_2023'
-- GROUP BY campo ORDER BY campo;
--
-- Arquivos carregados em cada Clean (a Raw não apaga anos antigos do ambiente local):
-- SELECT dados.nome_arquivo_origem::Nullable(String) AS arq, count() FROM odh.base_fonte_04_sinan_json GROUP BY arq;
-- SELECT dados.estado::Nullable(String) AS uf, dados.ano::Nullable(String) AS ano, count() FROM odh.base_fonte_03_sim GROUP BY uf, ano;
-- Cobertura do SIM por estado (quais dos 27 arquivos chegaram): SELECT * FROM odh_analise.sim_cobertura_2023;
-- SELECT dados.arquivo_origem::Nullable(String) AS arq, count() FROM odh.base_fonte_23_censoedubas GROUP BY arq;
--
-- Códigos de local e de lesão autoprovocada que chegaram do SINAN (conferir 03 = escola, 1/2 = sim/não):
-- SELECT dados.local_ocor::Nullable(String) AS l, dados.les_autop::Nullable(String) AS a, count()
-- FROM odh.base_fonte_04_sinan_json GROUP BY l, a ORDER BY l, a;


-- -----------------------------------------------------------------------------
-- 1a) SINAN — violência interpessoal/autoprovocada, 2023, uma linha por notificação
--     Dicionário SINAN Violência: NU_IDADE_N (1º dígito = unidade: 1 hora, 2 dia, 3 mês, 4 ano),
--     LOCAL_OCOR (01 residência … 03 escola … 99 ignorado), LES_AUTOP (1 sim, 2 não,
--     8 não se aplica, 9 ignorado), VIOL_* (1 sim, 2 não, 9 ignorado),
--     ID_MN_OCOR (município de ocorrência), SG_UF_OCOR (código IBGE da UF de ocorrência).
-- -----------------------------------------------------------------------------
CREATE OR REPLACE VIEW odh_analise.sinan_viol_2023 AS
WITH
    dados.nu_idade_n::Nullable(String) AS idade_cod,
    multiIf(
        substring(idade_cod, 1, 1) = '4', toUInt16OrNull(substring(idade_cod, 2, 3)),  -- 4xxx = anos
        substring(idade_cod, 1, 1) IN ('1', '2', '3'), toUInt16(0),                     -- horas/dias/meses
        NULL
    ) AS idade,
    nullIf(trim(dados.id_mn_ocor::Nullable(String)), '') AS mn_ocor,
    nullIf(trim(dados.sg_uf_ocor::Nullable(String)), '') AS uf_ocor
SELECT
    standard_id,
    dados.id_mn_resi::Nullable(String)                         AS cod_mun_res,
    mn_ocor                                                    AS cod_mun_ocor,
    uf_ocor                                                    AS cod_uf_ocor,
    -- Chave do painel: município de ocorrência; sem ele, o "município ignorado" da UF de
    -- ocorrência (UF0000, como no cadastro do DATASUS); sem os dois, 000000.
    assumeNotNull(multiIf(mn_ocor IS NOT NULL, mn_ocor,
                          uf_ocor IS NOT NULL, concat(uf_ocor, '0000'),
                          '000000'))                           AS cod_mun_painel,
    dados.dt_notific::Nullable(String)                         AS dt_notific,
    dados.dt_ocor::Nullable(String)                            AS dt_ocor,
    idade                                                      AS idade_anos,
    ifNull(idade BETWEEN 6 AND 17, false)                      AS faixa_6_17,
    multiIf(dados.cs_sexo::Nullable(String) = 'M', 'M',
            dados.cs_sexo::Nullable(String) = 'F', 'F', NULL)            AS sexo,
    multiIf(dados.cs_raca::Nullable(String) = '1', 'branca',
            dados.cs_raca::Nullable(String) = '2', 'preta',
            dados.cs_raca::Nullable(String) = '3', 'amarela',
            dados.cs_raca::Nullable(String) = '4', 'parda',
            dados.cs_raca::Nullable(String) = '5', 'indigena', 'ign')    AS raca,
    toUInt8OrNull(dados.local_ocor::Nullable(String))                    AS local_ocor,
    ifNull(toUInt8OrNull(dados.local_ocor::Nullable(String)) = 3, false) AS na_escola,       -- 03 = Escola
    ifNull(dados.les_autop::Nullable(String) = '2', false)               AS interpessoal,    -- 2 = Não
    ifNull(dados.les_autop::Nullable(String) = '1', false)               AS autoprovocada,   -- 1 = Sim
    ifNull(dados.viol_fisic::Nullable(String) = '1', false)              AS v_fisica,
    ifNull(dados.viol_psico::Nullable(String) = '1', false)              AS v_psicologica,
    ifNull(dados.viol_sexu::Nullable(String)  = '1', false)              AS v_sexual,
    ifNull(dados.viol_negli::Nullable(String) = '1', false)              AS v_negligencia
FROM odh.base_fonte_04_sinan_json
WHERE endsWith(upper(dados.nome_arquivo_origem::Nullable(String)), 'VIOLBR23.DBC');


-- -----------------------------------------------------------------------------
-- 1b) SIM — declarações de óbito 2023, uma linha por óbito
--     Dicionário SIM: IDADE (1º dígito = unidade: 0/1 minuto, 2 hora, 3 mês, 4 ano, 5 = 100+),
--     CAUSABAS (CID-10 da causa básica), CODMUNOCOR (município de ocorrência).
--     Em X60–X84 e X85–Y09 o 4º caractere do CID é o local da ocorrência; .2 = "escolas,
--     outras instituições e áreas de administração pública". Em Y06 e Y07 o 4º caractere
--     indica o autor, não o local: ficam fora da parte "na escola ou instituição".
-- -----------------------------------------------------------------------------
CREATE OR REPLACE VIEW odh_analise.sim_do_2023 AS
WITH
    dados.idade::Nullable(String)                     AS idade_cod,
    dados.causabas::Nullable(String)                  AS cid,
    substring(cid, 1, 3)                              AS cid3,
    multiIf(
        substring(idade_cod, 1, 1) = '4', toUInt16OrNull(substring(idade_cod, 2, 2)),         -- 4xx = anos
        substring(idade_cod, 1, 1) = '5', 100 + toUInt16OrZero(substring(idade_cod, 2, 2)),   -- 5xx = 100+
        substring(idade_cod, 1, 1) IN ('0', '1', '2', '3'), toUInt16(0),                       -- minuto, hora, mês (9 = ignorado -> NULL)
        NULL
    ) AS idade,
    multiIf(cid3 BETWEEN 'X85' AND 'Y09', 'agressao',
            cid3 BETWEEN 'X60' AND 'X84', 'suicidio',
            cid3 BETWEEN 'Y35' AND 'Y36', 'intervencao_legal',
            cid3 BETWEEN 'Y10' AND 'Y34', 'intencao_indeterminada',
            cid3 BETWEEN 'V01' AND 'V99', 'transporte',
            cid3 BETWEEN 'W00' AND 'X59', 'outros_acidentes',
            cid3 >= 'Y40' AND cid3 <= 'Y98', 'outras_externas',
            'nao_externa')                            AS grupo,
    nullIf(trim(dados.codmunocor::Nullable(String)), '') AS mn_ocor
SELECT
    standard_id,
    dados.codmunres::Nullable(String)                          AS cod_mun_res,
    left(dados.codmunres::Nullable(String), 2)                 AS cod_uf_res,
    mn_ocor                                                    AS cod_mun_ocor,
    assumeNotNull(ifNull(mn_ocor, '000000'))                   AS cod_mun_painel,   -- sem município de ocorrência: 000000
    dados.estado::Nullable(String)                             AS uf_arquivo,
    transform(dados.estado::Nullable(String), ['RO','AC','AM','RR','PA','AP','TO','MA','PI','CE','RN','PB','PE','AL','SE','BA','MG','ES','RJ','SP','PR','SC','RS','MS','MT','GO','DF'],
              ['11','12','13','14','15','16','17','21','22','23','24','25','26','27','28','29','31','32','33','35','41','42','43','50','51','52','53'], NULL) AS cod_uf_arquivo,
    dados.dtobito::Nullable(String)                            AS dt_obito,
    idade                                                      AS idade_anos,
    ifNull(idade BETWEEN 6 AND 17, false)                      AS faixa_6_17,
    multiIf(dados.sexo::Nullable(String) IN ('1', 'M'), 'M',
            dados.sexo::Nullable(String) IN ('2', 'F'), 'F', NULL)       AS sexo,   -- doc: M,1 / F,2 / I,0,9
    multiIf(dados.racacor::Nullable(String) = '1', 'branca',
            dados.racacor::Nullable(String) = '2', 'preta',
            dados.racacor::Nullable(String) = '3', 'amarela',
            dados.racacor::Nullable(String) = '4', 'parda',
            dados.racacor::Nullable(String) = '5', 'indigena', 'ign')    AS raca,
    cid                                                        AS causa_basica,
    grupo                                                      AS grupo_causa,
    ifNull(grupo IN ('agressao', 'suicidio') AND cid3 NOT IN ('Y06', 'Y07')
           AND substring(cid, 4, 1) = '2', false)              AS na_escola_instituicao,
    toUInt8OrNull(dados.lococor::Nullable(String))             AS local_obito   -- 1 hospital, 2 outro estab. saúde, 3 domicílio, 4 via pública, 5 outros, 6 aldeia indígena, 9 ignorado
FROM odh.base_fonte_03_sim
WHERE dados.ano::Nullable(String) = '2023'
  AND dados.estado::Nullable(String) IN ('RO','AC','AM','RR','PA','AP','TO','MA','PI','CE','RN','PB','PE','AL','SE','BA','MG','ES','RJ','SP','PR','SC','RS','MS','MT','GO','DF');   -- só os 27 estaduais (exclui DOBR)


-- -----------------------------------------------------------------------------
-- 1c) Censo Escolar — escolas em atividade, 2023, uma linha por escola
-- -----------------------------------------------------------------------------
CREATE OR REPLACE VIEW odh_analise.censo_escola_2023 AS
SELECT
    standard_id,
    dados.co_entidade::Nullable(String)                        AS co_entidade,
    left(dados.co_municipio::Nullable(String), 6)              AS cod_mun,
    dados.co_municipio::Nullable(String)                       AS cod_mun7,
    dados.no_municipio::Nullable(String)                       AS municipio,
    left(dados.co_municipio::Nullable(String), 2)              AS cod_uf,
    dados.sg_uf::Nullable(String)                              AS uf,
    toUInt8OrNull(dados.tp_dependencia::Nullable(String))      AS dependencia,     -- 1 fed, 2 est, 3 mun, 4 priv
    toUInt8OrNull(dados.tp_localizacao::Nullable(String))      AS localizacao,     -- 1 urbana, 2 rural
    toUInt32OrZero(ifNull(dados.qt_mat_bas::Nullable(String), ''))         AS mat_bas,
    toUInt32OrZero(ifNull(dados.qt_mat_bas_6_10::Nullable(String), ''))    AS mat_6_10,
    toUInt32OrZero(ifNull(dados.qt_mat_bas_11_14::Nullable(String), ''))   AS mat_11_14,
    toUInt32OrZero(ifNull(dados.qt_mat_bas_15_17::Nullable(String), ''))   AS mat_15_17,
    toUInt32OrZero(ifNull(dados.qt_prof_psicologo::Nullable(String), ''))  AS prof_psicologo
FROM odh.base_fonte_23_censoedubas
WHERE dados.arquivo_origem::Nullable(String) = 'microdados_ed_basica_2023'
  AND dados.tp_situacao_funcionamento::Nullable(String) = '1';   -- só escolas em atividade


-- -----------------------------------------------------------------------------
-- 2) Agregados por município (cod_mun com 6 dígitos)
-- -----------------------------------------------------------------------------
CREATE OR REPLACE VIEW odh_analise.censo_mun_2023 AS
SELECT
    ifNull(cod_mun, '')                                       AS cod_mun,
    count()                                                   AS escolas,
    countIf(prof_psicologo > 0)                               AS escolas_com_psicologo,
    sum(mat_6_10 + mat_11_14 + mat_15_17)                     AS mat_6_17
FROM odh_analise.censo_escola_2023
GROUP BY cod_mun;

-- SINAN por município de OCORRÊNCIA
CREATE OR REPLACE VIEW odh_analise.sinan_mun_ocor_2023 AS
SELECT
    cod_mun_painel                                                          AS cod_mun,
    count()                                                                 AS notif_total,
    countIf(faixa_6_17)                                                     AS notif_6_17,
    countIf(faixa_6_17 AND na_escola)                                       AS escola_6_17,
    countIf(faixa_6_17 AND na_escola AND interpessoal)                      AS interp_escola_6_17,
    countIf(faixa_6_17 AND na_escola AND interpessoal AND v_fisica)         AS interp_escola_6_17_fisica,
    countIf(faixa_6_17 AND na_escola AND interpessoal AND v_psicologica)    AS interp_escola_6_17_psicologica,
    countIf(faixa_6_17 AND na_escola AND interpessoal AND v_sexual)         AS interp_escola_6_17_sexual,
    countIf(faixa_6_17 AND na_escola AND interpessoal AND v_negligencia)    AS interp_escola_6_17_negligencia,
    countIf(faixa_6_17 AND na_escola AND autoprovocada)                     AS autoprov_escola_6_17
FROM odh_analise.sinan_viol_2023
GROUP BY cod_mun;

-- SIM por município de OCORRÊNCIA
CREATE OR REPLACE VIEW odh_analise.sim_mun_ocor_2023 AS
SELECT
    cod_mun_painel                                                          AS cod_mun,
    count()                                                                 AS obitos_total,
    countIf(faixa_6_17 AND grupo_causa = 'agressao')                        AS agressao_6_17,
    countIf(faixa_6_17 AND grupo_causa = 'suicidio')                        AS suicidio_6_17,
    countIf(faixa_6_17 AND grupo_causa = 'agressao' AND na_escola_instituicao) AS agressao_escola_6_17,
    countIf(faixa_6_17 AND grupo_causa = 'suicidio' AND na_escola_instituicao) AS suicidio_escola_6_17
FROM odh_analise.sim_do_2023
GROUP BY cod_mun;


-- -----------------------------------------------------------------------------
-- 3) Painel por município — base de TODAS as perguntas do Metabase.
--    Uma linha por código de município: os municípios ativos do cadastro do DATASUS
--    (dim_municipio) mais qualquer código que apareça em alguma base (município ignorado
--    "UF0000", "000000", código fora do cadastro). Assim o total sem filtro bate com as
--    bases, e o filtro por UF inclui os registros de município ignorado daquela UF.
--    Os filtros UF e Município do dashboard são "field filters" nas colunas `uf` e
--    `municipio_uf` desta view.
--    SIM só vale para UFs cujo arquivo DO<UF>2023 está na Clean: nas outras, NULL.
--    Os ifNull(…) deixam o resultado igual com join_use_nulls = 0 ou 1.
-- -----------------------------------------------------------------------------
CREATE OR REPLACE VIEW odh_analise.painel_municipio_2023 AS
WITH
    ufs_sim AS (SELECT DISTINCT cod_uf_arquivo FROM odh_analise.sim_do_2023),
    codigos AS (
        SELECT DISTINCT cod_mun FROM (
            SELECT cod_mun FROM odh_analise.dim_municipio WHERE situacao = 'ATIVO'
            UNION ALL SELECT cod_mun FROM odh_analise.censo_mun_2023
            UNION ALL SELECT cod_mun FROM odh_analise.sinan_mun_ocor_2023
            UNION ALL SELECT cod_mun FROM odh_analise.sim_mun_ocor_2023
        ) WHERE cod_mun != ''
    )
SELECT
    k.cod_mun                                                    AS cod_mun,
    left(k.cod_mun, 2)                                           AS cod_uf,
    if(ifNull(d.uf, '') != '', d.uf,
       transform(left(k.cod_mun, 2),
                 ['11','12','13','14','15','16','17','21','22','23','24','25','26','27','28','29','31','32','33','35','41','42','43','50','51','52','53'],
                 ['RO','AC','AM','RR','PA','AP','TO','MA','PI','CE','RN','PB','PE','AL','SE','BA','MG','ES','RJ','SP','PR','SC','RS','MS','MT','GO','DF'],
                 NULL))                                          AS uf,
    if(ifNull(d.cod_mun, '') != '', d.municipio,
       concat('Código ', k.cod_mun, ' fora do cadastro'))         AS municipio,
    -- Rótulo do filtro "Município": nome + UF (há nomes repetidos entre estados)
    if(uf IS NULL, municipio,
       concat(replaceRegexpOne(municipio, ' - [A-Z]{2}$', ''), ' (', uf, ')')) AS municipio_uf,
    if(ifNull(d.cod_mun, '') != '', d.situacao, 'SEM CADASTRO')  AS situacao,     -- ATIVO, IGNOR, TRANS, EXTIN, SEM CADASTRO

    -- Censo
    ifNull(c.escolas, 0)                                         AS escolas,
    ifNull(c.escolas_com_psicologo, 0)                           AS escolas_com_psicologo,
    round(100 * escolas_com_psicologo / nullIf(escolas, 0), 1)   AS pct_escolas_com_psicologo,
    ifNull(c.mat_6_17, 0)                                        AS mat_6_17,

    -- SINAN (município de ocorrência)
    ifNull(s.notif_total, 0)                                     AS notif_total,
    ifNull(s.notif_6_17, 0)                                      AS notif_6_17,
    ifNull(s.escola_6_17, 0)                                     AS escola_6_17,
    ifNull(s.interp_escola_6_17, 0)                              AS interp_escola_6_17,
    ifNull(s.interp_escola_6_17_fisica, 0)                       AS interp_escola_6_17_fisica,
    ifNull(s.interp_escola_6_17_psicologica, 0)                  AS interp_escola_6_17_psicologica,
    ifNull(s.interp_escola_6_17_sexual, 0)                       AS interp_escola_6_17_sexual,
    ifNull(s.interp_escola_6_17_negligencia, 0)                  AS interp_escola_6_17_negligencia,
    ifNull(s.autoprov_escola_6_17, 0)                            AS autoprov_escola_6_17,

    -- SIM (município de ocorrência; NULL quando a UF não tem o arquivo estadual carregado).
    -- Linhas sem UF válida (000000, código fora do cadastro) contam sempre.
    (uf IS NULL OR cod_uf IN ufs_sim)                            AS sim_carregado,
    if(sim_carregado, ifNull(m.obitos_total, 0), NULL)           AS obitos_total,
    if(sim_carregado, ifNull(m.agressao_6_17, 0), NULL)          AS agressao_6_17,
    if(sim_carregado, ifNull(m.suicidio_6_17, 0), NULL)          AS suicidio_6_17,
    if(sim_carregado, ifNull(m.agressao_escola_6_17, 0), NULL)   AS agressao_escola_6_17,
    if(sim_carregado, ifNull(m.suicidio_escola_6_17, 0), NULL)   AS suicidio_escola_6_17
FROM codigos AS k
LEFT JOIN odh_analise.dim_municipio       AS d ON d.cod_mun = k.cod_mun
LEFT JOIN odh_analise.censo_mun_2023      AS c ON c.cod_mun = k.cod_mun
LEFT JOIN odh_analise.sinan_mun_ocor_2023 AS s ON s.cod_mun = k.cod_mun
LEFT JOIN odh_analise.sim_mun_ocor_2023   AS m ON m.cod_mun = k.cod_mun;


-- -----------------------------------------------------------------------------
-- 4) Cobertura do SIM (conferência, fora do dashboard): um arquivo estadual por UF.
--    Mostra os 27 estados, inclusive os que não chegaram (obitos = 0, carregado = 0).
-- -----------------------------------------------------------------------------
CREATE OR REPLACE VIEW odh_analise.sim_cobertura_2023 AS
WITH ufs AS (
    SELECT arrayJoin(arrayZip(['RO','AC','AM','RR','PA','AP','TO','MA','PI','CE','RN','PB','PE','AL','SE','BA','MG','ES','RJ','SP','PR','SC','RS','MS','MT','GO','DF'], ['11','12','13','14','15','16','17','21','22','23','24','25','26','27','28','29','31','32','33','35','41','42','43','50','51','52','53'])) AS t, t.1 AS uf, t.2 AS cod_uf
),
carregados AS (
    SELECT
        uf_arquivo,
        count()                                                         AS n_obitos,
        countIf(cod_uf_res != cod_uf_arquivo AND NOT endsWith(cod_mun_res, '0000')) AS n_res_outra_uf,
        countIf(cod_mun_res IS NULL OR endsWith(cod_mun_res, '0000'))   AS n_mun_ignorado
    FROM odh_analise.sim_do_2023
    GROUP BY uf_arquivo
)
SELECT
    u.cod_uf                                   AS cod_uf,
    u.uf                                       AS uf,
    concat('DO', u.uf, '2023.dbc')             AS arquivo,
    ifNull(c.n_obitos, 0) > 0                  AS carregado,
    ifNull(c.n_obitos, 0)                      AS obitos,
    c.n_res_outra_uf                           AS residentes_outra_uf,
    c.n_mun_ignorado                           AS municipio_ignorado
FROM ufs AS u
LEFT JOIN carregados AS c ON c.uf_arquivo = u.uf
ORDER BY u.cod_uf;
