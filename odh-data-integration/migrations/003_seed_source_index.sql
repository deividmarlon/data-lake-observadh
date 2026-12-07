BEGIN;

INSERT INTO
    data_lake_control.source_index (
        id,
        code,
        acronym,
        description,
        link_to_doc
    )
VALUES (
        1,
        '4',
        'SINAN',
        'Sistema de Informação de Agravos de Notificação (Sinan) - Violência Interpessoal e Autoprovocada',
        'https://itaipuparquetec.sharepoint.com/:x:/r/sites/pti.org.br-TA.DT/Shared%20Documents/200%20TECNOLOGIAS%20APLICADAS/02.%20PROJETOS%20EM%20ANDAMENTO/Integra%C3%A7%C3%A3o%20CEPs/IT.DT/ObservaDH%20-%20MDHC/02%20-%20Documenta%C3%A7%C3%A3o%20T%C3%A9cnica/05%20-%20Data%20Analytics/Mapeamento%20de%20Fontes/Formul%C3%A1rios%20-%20Levantamento%20das%20Bases%20de%20Dados%20-%20ObservaDH%20-%20vers%C3%A3o%2028.03.2024%20-%20Final.xlsx?d=wb663c661fda5440399ea28f74a2a7b16&csf=1&web=1&e=HvQ2tC&nav=MTVfezAwMDAwMDAwLTAwMDEtMDAwMC0wNDAwLTAwMDAwMDAwMDAwMH0'
    ),
    (
        2,
        '11',
        'registro_civil',
        'Pesquisa Estatísticas do Registro Civil',
        'https://itaipuparquetec.sharepoint.com/:x:/r/sites/pti.org.br-TA.DT/Shared%20Documents/200%20TECNOLOGIAS%20APLICADAS/02.%20PROJETOS%20EM%20ANDAMENTO/Integra%C3%A7%C3%A3o%20CEPs/IT.DT/ObservaDH%20-%20MDHC/02%20-%20Documenta%C3%A7%C3%A3o%20T%C3%A9cnica/05%20-%20Data%20Analytics/Mapeamento%20de%20Fontes/Formul%C3%A1rios%20-%20Levantamento%20das%20Bases%20de%20Dados%20-%20ObservaDH%20-%20vers%C3%A3o%2028.03.2024%20-%20Final.xlsx?d=wb663c661fda5440399ea28f74a2a7b16&csf=1&web=1&e=HWdcKK&nav=MTVfezAwMDAwMDAwLTAwMDEtMDAwMC0wQjAwLTAwMDAwMDAwMDAwMH0'
    ),
    (
        3,
        '10',
        'PNS',
        'Pesquisa Nacional de Saúde',
        'https://itaipuparquetec.sharepoint.com/:x:/r/sites/pti.org.br-TA.DT/Shared%20Documents/200%20TECNOLOGIAS%20APLICADAS/02.%20PROJETOS%20EM%20ANDAMENTO/Integra%C3%A7%C3%A3o%20CEPs/IT.DT/ObservaDH%20-%20MDHC/02%20-%20Documenta%C3%A7%C3%A3o%20T%C3%A9cnica/05%20-%20Data%20Analytics/Mapeamento%20de%20Fontes/Formul%C3%A1rios%20-%20Levantamento%20das%20Bases%20de%20Dados%20-%20ObservaDH%20-%20vers%C3%A3o%2028.03.2024%20-%20Final.xlsx?d=wb663c661fda5440399ea28f74a2a7b16&csf=1&web=1&e=u607hO&nav=MTVfezAwMDAwMDAwLTAwMDEtMDAwMC0wQTAwLTAwMDAwMDAwMDAwMH0'
    ),
    (
        4,
        '27',
        'CNES',
        'Cadastro Nacional de Estabelecimentos de Saúde',
        'https://itaipuparquetec.sharepoint.com/:x:/r/sites/pti.org.br-TA.DT/Shared%20Documents/200%20TECNOLOGIAS%20APLICADAS/02.%20PROJETOS%20EM%20ANDAMENTO/Integra%C3%A7%C3%A3o%20CEPs/IT.DT/ObservaDH%20-%20MDHC/02%20-%20Documenta%C3%A7%C3%A3o%20T%C3%A9cnica/05%20-%20Data%20Analytics/Mapeamento%20de%20Fontes/Formul%C3%A1rios%20-%20Levantamento%20das%20Bases%20de%20Dados%20-%20ObservaDH%20-%20vers%C3%A3o%2028.03.2024%20-%20Final.xlsx?d=wb663c661fda5440399ea28f74a2a7b16&csf=1&web=1&e=fS5k8T&nav=MTVfezIwRkIwNjIzLUFBMzktNEI5RC1BRkU2LTE0MjBGNkI4Q0ZFQ30'
    ),
    (
        5,
        '1',
        'MUNIC',
        'Pesquisa de Informações Básicas Municipais',
        'https://itaipuparquetec.sharepoint.com/:x:/r/sites/pti.org.br-TA.DT/Shared%20Documents/200%20TECNOLOGIAS%20APLICADAS/02.%20PROJETOS%20EM%20ANDAMENTO/Integra%C3%A7%C3%A3o%20CEPs/IT.DT/ObservaDH%20-%20MDHC/02%20-%20Documenta%C3%A7%C3%A3o%20T%C3%A9cnica/05%20-%20Data%20Analytics/Mapeamento%20de%20Fontes/Formul%C3%A1rios%20-%20Levantamento%20das%20Bases%20de%20Dados%20-%20ObservaDH%20-%20vers%C3%A3o%2028.03.2024%20-%20Final.xlsx?d=wb663c661fda5440399ea28f74a2a7b16&csf=1&web=1&e=bHIEhy&nav=MTVfezAwMDAwMDAwLTAwMDEtMDAwMC0wMTAwLTAwMDAwMDAwMDAwMH0'
    ),
    (
        6,
        '2',
        'ESTADIC',
        'Pesquisa de Informações Básicas Estaduais',
        'https://itaipuparquetec.sharepoint.com/:x:/r/sites/pti.org.br-TA.DT/Shared%20Documents/200%20TECNOLOGIAS%20APLICADAS/02.%20PROJETOS%20EM%20ANDAMENTO/Integra%C3%A7%C3%A3o%20CEPs/IT.DT/ObservaDH%20-%20MDHC/02%20-%20Documenta%C3%A7%C3%A3o%20T%C3%A9cnica/05%20-%20Data%20Analytics/Mapeamento%20de%20Fontes/Formul%C3%A1rios%20-%20Levantamento%20das%20Bases%20de%20Dados%20-%20ObservaDH%20-%20vers%C3%A3o%2028.03.2024%20-%20Final.xlsx?d=wb663c661fda5440399ea28f74a2a7b16&csf=1&web=1&e=ACQdib&nav=MTVfezAwMDAwMDAwLTAwMDEtMDAwMC0wMjAwLTAwMDAwMDAwMDAwMH0'
    ),
    (
        7,
        '3',
        'SIM',
        'Sistema de Informações sobre Mortalidade',
        'https://itaipuparquetec.sharepoint.com/:x:/r/sites/pti.org.br-TA.DT/Shared%20Documents/200%20TECNOLOGIAS%20APLICADAS/02.%20PROJETOS%20EM%20ANDAMENTO/Integra%C3%A7%C3%A3o%20CEPs/IT.DT/ObservaDH%20-%20MDHC/02%20-%20Documenta%C3%A7%C3%A3o%20T%C3%A9cnica/05%20-%20Data%20Analytics/Mapeamento%20de%20Fontes/Formul%C3%A1rios%20-%20Levantamento%20das%20Bases%20de%20Dados%20-%20ObservaDH%20-%20vers%C3%A3o%2028.03.2024%20-%20Final.xlsx?d=wb663c661fda5440399ea28f74a2a7b16&csf=1&web=1&e=ArBaGc&nav=MTVfezAwMDAwMDAwLTAwMDEtMDAwMC0wMzAwLTAwMDAwMDAwMDAwMH0'
    ),
    (
        8,
        '5',
        'SINASC',
        'Sistema de Informações sobre Nascidos Vivos',
        'https://itaipuparquetec.sharepoint.com/:x:/r/sites/pti.org.br-TA.DT/Shared%20Documents/200%20TECNOLOGIAS%20APLICADAS/02.%20PROJETOS%20EM%20ANDAMENTO/Integra%C3%A7%C3%A3o%20CEPs/IT.DT/ObservaDH%20-%20MDHC/02%20-%20Documenta%C3%A7%C3%A3o%20T%C3%A9cnica/05%20-%20Data%20Analytics/Mapeamento%20de%20Fontes/Formul%C3%A1rios%20-%20Levantamento%20das%20Bases%20de%20Dados%20-%20ObservaDH%20-%20vers%C3%A3o%2028.03.2024%20-%20Final.xlsx?d=wb663c661fda5440399ea28f74a2a7b16&csf=1&web=1&e=amWCEG&nav=MTVfezAwMDAwMDAwLTAwMDEtMDAwMC0wNTAwLTAwMDAwMDAwMDAwMH0'
    ),
    (
        9,
        '6',
        'CensoDem',
        'Base de dados do Censo Demográfico (2010 e 2022)',
        'https://itaipuparquetec.sharepoint.com/:x:/r/sites/pti.org.br-TA.DT/Shared%20Documents/200%20TECNOLOGIAS%20APLICADAS/02.%20PROJETOS%20EM%20ANDAMENTO/Integra%C3%A7%C3%A3o%20CEPs/IT.DT/ObservaDH%20-%20MDHC/02%20-%20Documenta%C3%A7%C3%A3o%20T%C3%A9cnica/05%20-%20Data%20Analytics/Mapeamento%20de%20Fontes/Formul%C3%A1rios%20-%20Levantamento%20das%20Bases%20de%20Dados%20-%20ObservaDH%20-%20vers%C3%A3o%2028.03.2024%20-%20Final.xlsx?d=wb663c661fda5440399ea28f74a2a7b16&csf=1&web=1&e=6MvyBf&nav=MTVfezAwMDAwMDAwLTAwMDEtMDAwMC0wNjAwLTAwMDAwMDAwMDAwMH0'
    ),
    (
        10,
        '7',
        'Estimativas da População',
        'Estimativas da População (1989 a 2021)',
        'https://itaipuparquetec.sharepoint.com/:x:/r/sites/pti.org.br-TA.DT/Shared%20Documents/200%20TECNOLOGIAS%20APLICADAS/02.%20PROJETOS%20EM%20ANDAMENTO/Integra%C3%A7%C3%A3o%20CEPs/IT.DT/ObservaDH%20-%20MDHC/02%20-%20Documenta%C3%A7%C3%A3o%20T%C3%A9cnica/05%20-%20Data%20Analytics/Mapeamento%20de%20Fontes/Formul%C3%A1rios%20-%20Levantamento%20das%20Bases%20de%20Dados%20-%20ObservaDH%20-%20vers%C3%A3o%2028.03.2024%20-%20Final.xlsx?d=wb663c661fda5440399ea28f74a2a7b16&csf=1&web=1&e=cZtDlo&nav=MTVfezAwMDAwMDAwLTAwMDEtMDAwMC0wNzAwLTAwMDAwMDAwMDAwMH0'
    ),
    (
        11,
        '8',
        'RAIS',
        'Relação Anual de Informações Sociais',
        'https://itaipuparquetec.sharepoint.com/:x:/r/sites/pti.org.br-TA.DT/Shared%20Documents/200%20TECNOLOGIAS%20APLICADAS/02.%20PROJETOS%20EM%20ANDAMENTO/Integra%C3%A7%C3%A3o%20CEPs/IT.DT/ObservaDH%20-%20MDHC/02%20-%20Documenta%C3%A7%C3%A3o%20T%C3%A9cnica/05%20-%20Data%20Analytics/Mapeamento%20de%20Fontes/Formul%C3%A1rios%20-%20Levantamento%20das%20Bases%20de%20Dados%20-%20ObservaDH%20-%20vers%C3%A3o%2028.03.2024%20-%20Final.xlsx?d=wb663c661fda5440399ea28f74a2a7b16&csf=1&web=1&e=yZXqNC&nav=MTVfezAwMDAwMDAwLTAwMDEtMDAwMC0wODAwLTAwMDAwMDAwMDAwMH0'
    ),
    (
        12,
        '9',
        'PNAD',
        'Pesquisa Nacional por Amostra de Domicílios Contínua (PNAD Contínua) - TRIMESTRAL e ANUAL',
        'https://itaipuparquetec.sharepoint.com/:x:/r/sites/pti.org.br-TA.DT/Shared%20Documents/200%20TECNOLOGIAS%20APLICADAS/02.%20PROJETOS%20EM%20ANDAMENTO/Integra%C3%A7%C3%A3o%20CEPs/IT.DT/ObservaDH%20-%20MDHC/02%20-%20Documenta%C3%A7%C3%A3o%20T%C3%A9cnica/05%20-%20Data%20Analytics/Mapeamento%20de%20Fontes/Formul%C3%A1rios%20-%20Levantamento%20das%20Bases%20de%20Dados%20-%20ObservaDH%20-%20vers%C3%A3o%2028.03.2024%20-%20Final.xlsx?d=wb663c661fda5440399ea28f74a2a7b16&csf=1&web=1&e=c4m6fq&nav=MTVfezAwMDAwMDAwLTAwMDEtMDAwMC0wOTAwLTAwMDAwMDAwMDAwMH0'
    ),
    (
        13,
        '12',
        'PeNSE',
        'Pesquisa Nacional de Saúde do Escolar (PeNSE) - 2009, 2012, 2015, 2019',
        'https://itaipuparquetec.sharepoint.com/:x:/r/sites/pti.org.br-TA.DT/Shared%20Documents/200%20TECNOLOGIAS%20APLICADAS/02.%20PROJETOS%20EM%20ANDAMENTO/Integra%C3%A7%C3%A3o%20CEPs/IT.DT/ObservaDH%20-%20MDHC/02%20-%20Documenta%C3%A7%C3%A3o%20T%C3%A9cnica/05%20-%20Data%20Analytics/Mapeamento%20de%20Fontes/Formul%C3%A1rios%20-%20Levantamento%20das%20Bases%20de%20Dados%20-%20ObservaDH%20-%20vers%C3%A3o%2028.03.2024%20-%20Final.xlsx?d=wb663c661fda5440399ea28f74a2a7b16&csf=1&web=1&e=OTl1JC&nav=MTVfezAwMDAwMDAwLTAwMDEtMDAwMC0wQzAwLTAwMDAwMDAwMDAwMH0'
    ),
    (
        14,
        '13',
        'POF',
        'Pesquisa de Orçamentos Familiares (POF) - 2008-2009 e 2017-2018',
        'https://itaipuparquetec.sharepoint.com/:x:/r/sites/pti.org.br-TA.DT/Shared%20Documents/200%20TECNOLOGIAS%20APLICADAS/02.%20PROJETOS%20EM%20ANDAMENTO/Integra%C3%A7%C3%A3o%20CEPs/IT.DT/ObservaDH%20-%20MDHC/02%20-%20Documenta%C3%A7%C3%A3o%20T%C3%A9cnica/05%20-%20Data%20Analytics/Mapeamento%20de%20Fontes/Formul%C3%A1rios%20-%20Levantamento%20das%20Bases%20de%20Dados%20-%20ObservaDH%20-%20vers%C3%A3o%2028.03.2024%20-%20Final.xlsx?d=wb663c661fda5440399ea28f74a2a7b16&csf=1&web=1&e=khg9oV&nav=MTVfezAwMDAwMDAwLTAwMDEtMDAwMC0wRDAwLTAwMDAwMDAwMDAwMH0'
    ),
    (
        15,
        '14',
        'SUAS',
        'Base de Dados do Censo SUAS',
        'https://itaipuparquetec.sharepoint.com/:x:/r/sites/pti.org.br-TA.DT/Shared%20Documents/200%20TECNOLOGIAS%20APLICADAS/02.%20PROJETOS%20EM%20ANDAMENTO/Integra%C3%A7%C3%A3o%20CEPs/IT.DT/ObservaDH%20-%20MDHC/02%20-%20Documenta%C3%A7%C3%A3o%20T%C3%A9cnica/05%20-%20Data%20Analytics/Mapeamento%20de%20Fontes/Formul%C3%A1rios%20-%20Levantamento%20das%20Bases%20de%20Dados%20-%20ObservaDH%20-%20vers%C3%A3o%2028.03.2024%20-%20Final.xlsx?d=wb663c661fda5440399ea28f74a2a7b16&csf=1&web=1&e=M38Gij&nav=MTVfezAwMDAwMDAwLTAwMDEtMDAwMC0wRTAwLTAwMDAwMDAwMDAwMH0'
    ),
    (
        16,
        '15',
        'TSE',
        'Base de Dados de Comparecimento Eleitoral',
        'https://itaipuparquetec.sharepoint.com/:x:/r/sites/pti.org.br-TA.DT/Shared%20Documents/200%20TECNOLOGIAS%20APLICADAS/02.%20PROJETOS%20EM%20ANDAMENTO/Integra%C3%A7%C3%A3o%20CEPs/IT.DT/ObservaDH%20-%20MDHC/02%20-%20Documenta%C3%A7%C3%A3o%20T%C3%A9cnica/05%20-%20Data%20Analytics/Mapeamento%20de%20Fontes/Formul%C3%A1rios%20-%20Levantamento%20das%20Bases%20de%20Dados%20-%20ObservaDH%20-%20vers%C3%A3o%2028.03.2024%20-%20Final.xlsx?d=wb663c661fda5440399ea28f74a2a7b16&csf=1&web=1&e=MmXzfl&nav=MTVfezAwMDAwMDAwLTAwMDEtMDAwMC0wRjAwLTAwMDAwMDAwMDAwMH0'
    ),
    (
        17,
        '16',
        'BPC',
        'Base de Dados do Benefício de Prestação Continuada (BPC) – 2004 a 2024',
        'https://itaipuparquetec.sharepoint.com/:x:/r/sites/pti.org.br-TA.DT/Shared%20Documents/200%20TECNOLOGIAS%20APLICADAS/02.%20PROJETOS%20EM%20ANDAMENTO/Integra%C3%A7%C3%A3o%20CEPs/IT.DT/ObservaDH%20-%20MDHC/02%20-%20Documenta%C3%A7%C3%A3o%20T%C3%A9cnica/05%20-%20Data%20Analytics/Mapeamento%20de%20Fontes/Formul%C3%A1rios%20-%20Levantamento%20das%20Bases%20de%20Dados%20-%20ObservaDH%20-%20vers%C3%A3o%2028.03.2024%20-%20Final.xlsx?d=wb663c661fda5440399ea28f74a2a7b16&csf=1&web=1&e=1fFdyE&nav=MTVfezAwMDAwMDAwLTAwMDEtMDAwMC0xMDAwLTAwMDAwMDAwMDAwMH0'
    ),
    (
        18,
        '17',
        'ONDH',
        'Base de Dados da Ouvidoria Nacional de Direitos Humanos (ONDH) – 2021-2023',
        'https://itaipuparquetec.sharepoint.com/:x:/r/sites/pti.org.br-TA.DT/Shared%20Documents/200%20TECNOLOGIAS%20APLICADAS/02.%20PROJETOS%20EM%20ANDAMENTO/Integra%C3%A7%C3%A3o%20CEPs/IT.DT/ObservaDH%20-%20MDHC/02%20-%20Documenta%C3%A7%C3%A3o%20T%C3%A9cnica/05%20-%20Data%20Analytics/Mapeamento%20de%20Fontes/Formul%C3%A1rios%20-%20Levantamento%20das%20Bases%20de%20Dados%20-%20ObservaDH%20-%20vers%C3%A3o%2028.03.2024%20-%20Final.xlsx?d=wb663c661fda5440399ea28f74a2a7b16&csf=1&web=1&e=a9d0gS&nav=MTVfezAwMDAwMDAwLTAwMDEtMDAwMC0xMTAwLTAwMDAwMDAwMDAwMH0'
    ),
    (
        19,
        '18',
        'FBSP Anuário',
        'Base de Dados do Anuário Brasileiro de Segurança Pública - 2023',
        'https://itaipuparquetec.sharepoint.com/:x:/r/sites/pti.org.br-TA.DT/Shared%20Documents/200%20TECNOLOGIAS%20APLICADAS/02.%20PROJETOS%20EM%20ANDAMENTO/Integra%C3%A7%C3%A3o%20CEPs/IT.DT/ObservaDH%20-%20MDHC/02%20-%20Documenta%C3%A7%C3%A3o%20T%C3%A9cnica/05%20-%20Data%20Analytics/Mapeamento%20de%20Fontes/Formul%C3%A1rios%20-%20Levantamento%20das%20Bases%20de%20Dados%20-%20ObservaDH%20-%20vers%C3%A3o%2028.03.2024%20-%20Final.xlsx?d=wb663c661fda5440399ea28f74a2a7b16&csf=1&web=1&e=bpVLeR&nav=MTVfezAwMDAwMDAwLTAwMDEtMDAwMC0xMjAwLTAwMDAwMDAwMDAwMH0'
    ),
    (
        20,
        '19',
        'FBSP Raio-X',
        'Raio-X das Forças de Segurança Pública no Brasil - 2024',
        'https://itaipuparquetec.sharepoint.com/:x:/r/sites/pti.org.br-TA.DT/Shared%20Documents/200%20TECNOLOGIAS%20APLICADAS/02.%20PROJETOS%20EM%20ANDAMENTO/Integra%C3%A7%C3%A3o%20CEPs/IT.DT/ObservaDH%20-%20MDHC/02%20-%20Documenta%C3%A7%C3%A3o%20T%C3%A9cnica/05%20-%20Data%20Analytics/Mapeamento%20de%20Fontes/Formul%C3%A1rios%20-%20Levantamento%20das%20Bases%20de%20Dados%20-%20ObservaDH%20-%20vers%C3%A3o%2028.03.2024%20-%20Final.xlsx?d=wb663c661fda5440399ea28f74a2a7b16&csf=1&web=1&e=xSJH9F&nav=MTVfezBDRTEyN0ZCLUI5MDEtNEIwOC04NjA1LTg5QThENjc1RjRDQ30'
    ),
    (
        21,
        '20',
        'MJSP Dados Nacionais',
        'Dados Nacionais de Segurança Pública 2021-2023',
        'https://itaipuparquetec.sharepoint.com/:x:/r/sites/pti.org.br-TA.DT/Shared%20Documents/200%20TECNOLOGIAS%20APLICADAS/02.%20PROJETOS%20EM%20ANDAMENTO/Integra%C3%A7%C3%A3o%20CEPs/IT.DT/ObservaDH%20-%20MDHC/02%20-%20Documenta%C3%A7%C3%A3o%20T%C3%A9cnica/05%20-%20Data%20Analytics/Mapeamento%20de%20Fontes/Formul%C3%A1rios%20-%20Levantamento%20das%20Bases%20de%20Dados%20-%20ObservaDH%20-%20vers%C3%A3o%2028.03.2024%20-%20Final.xlsx?d=wb663c661fda5440399ea28f74a2a7b16&csf=1&web=1&e=39wEdU&nav=MTVfezAwMDAwMDAwLTAwMDEtMDAwMC0xMzAwLTAwMDAwMDAwMDAwMH0'
    ),
    (
        22,
        '21',
        'MJSP Perfil Instituições',
        'Pesquisa Perfil das Instituições de Segurança Pública  - 2020-2022',
        'https://itaipuparquetec.sharepoint.com/:x:/r/sites/pti.org.br-TA.DT/Shared%20Documents/200%20TECNOLOGIAS%20APLICADAS/02.%20PROJETOS%20EM%20ANDAMENTO/Integra%C3%A7%C3%A3o%20CEPs/IT.DT/ObservaDH%20-%20MDHC/02%20-%20Documenta%C3%A7%C3%A3o%20T%C3%A9cnica/05%20-%20Data%20Analytics/Mapeamento%20de%20Fontes/Formul%C3%A1rios%20-%20Levantamento%20das%20Bases%20de%20Dados%20-%20ObservaDH%20-%20vers%C3%A3o%2028.03.2024%20-%20Final.xlsx?d=wb663c661fda5440399ea28f74a2a7b16&csf=1&web=1&e=d5lm9d&nav=MTVfezAwMDAwMDAwLTAwMDEtMDAwMC0xNDAwLTAwMDAwMDAwMDAwMH0'
    ),
    (
        23,
        '22',
        'SAEB',
        'Sistema de Avaliação da Educação Básica (Saeb)',
        'https://itaipuparquetec.sharepoint.com/:x:/r/sites/pti.org.br-TA.DT/Shared%20Documents/200%20TECNOLOGIAS%20APLICADAS/02.%20PROJETOS%20EM%20ANDAMENTO/Integra%C3%A7%C3%A3o%20CEPs/IT.DT/ObservaDH%20-%20MDHC/02%20-%20Documenta%C3%A7%C3%A3o%20T%C3%A9cnica/05%20-%20Data%20Analytics/Mapeamento%20de%20Fontes/Formul%C3%A1rios%20-%20Levantamento%20das%20Bases%20de%20Dados%20-%20ObservaDH%20-%20vers%C3%A3o%2028.03.2024%20-%20Final.xlsx?d=wb663c661fda5440399ea28f74a2a7b16&csf=1&web=1&e=jqe8Be&nav=MTVfe0UyODZGMzgyLTAzRDktNDk2RC1BNDg0LUExQTVERDlEMTEwRn0'
    ),
    (
        24,
        '23',
        'CensoEduBas',
        'Censo da Educação Básica',
        'https://itaipuparquetec.sharepoint.com/:x:/r/sites/pti.org.br-TA.DT/Shared%20Documents/200%20TECNOLOGIAS%20APLICADAS/02.%20PROJETOS%20EM%20ANDAMENTO/Integra%C3%A7%C3%A3o%20CEPs/IT.DT/ObservaDH%20-%20MDHC/02%20-%20Documenta%C3%A7%C3%A3o%20T%C3%A9cnica/05%20-%20Data%20Analytics/Mapeamento%20de%20Fontes/Formul%C3%A1rios%20-%20Levantamento%20das%20Bases%20de%20Dados%20-%20ObservaDH%20-%20vers%C3%A3o%2028.03.2024%20-%20Final.xlsx?d=wb663c661fda5440399ea28f74a2a7b16&csf=1&web=1&e=huHUXa&nav=MTVfezhGNDQ1NzAwLUI1OTUtNDYzRi1CQTg2LTAyMDVBQUUwMEY4Rn0'
    ),
    (
        25,
        '24',
        'CensoEnsSup',
        'Censo do Ensino Superior',
        'https://itaipuparquetec.sharepoint.com/:x:/r/sites/pti.org.br-TA.DT/Shared%20Documents/200%20TECNOLOGIAS%20APLICADAS/02.%20PROJETOS%20EM%20ANDAMENTO/Integra%C3%A7%C3%A3o%20CEPs/IT.DT/ObservaDH%20-%20MDHC/02%20-%20Documenta%C3%A7%C3%A3o%20T%C3%A9cnica/05%20-%20Data%20Analytics/Mapeamento%20de%20Fontes/Formul%C3%A1rios%20-%20Levantamento%20das%20Bases%20de%20Dados%20-%20ObservaDH%20-%20vers%C3%A3o%2028.03.2024%20-%20Final.xlsx?d=wb663c661fda5440399ea28f74a2a7b16&csf=1&web=1&e=KkuYBl&nav=MTVfe0NCRTc4NjlFLTk2MkQtNDlCQS1BQTJGLUY0RjU0Q0ZDQ0VDQX0'
    ),
    (
        26,
        '25',
        'CADUNICO',
        'Cadastro Único para Programas Sociais do Governo Federal',
        'https://itaipuparquetec.sharepoint.com/:x:/r/sites/pti.org.br-TA.DT/Shared%20Documents/200%20TECNOLOGIAS%20APLICADAS/02.%20PROJETOS%20EM%20ANDAMENTO/Integra%C3%A7%C3%A3o%20CEPs/IT.DT/ObservaDH%20-%20MDHC/02%20-%20Documenta%C3%A7%C3%A3o%20T%C3%A9cnica/05%20-%20Data%20Analytics/Mapeamento%20de%20Fontes/Formul%C3%A1rios%20-%20Levantamento%20das%20Bases%20de%20Dados%20-%20ObservaDH%20-%20vers%C3%A3o%2028.03.2024%20-%20Final.xlsx?d=wb663c661fda5440399ea28f74a2a7b16&csf=1&web=1&e=0j8jFz&nav=MTVfe0ZBRkJDRjczLUU1QkEtNDIyMC1BNjFBLTAyMTE3QjlCOUU3Qn0'
    ),
    (
        27,
        '26',
        'RMA',
        'Registro Mensal de Atendimentos',
        'https://itaipuparquetec.sharepoint.com/:x:/r/sites/pti.org.br-TA.DT/Shared%20Documents/200%20TECNOLOGIAS%20APLICADAS/02.%20PROJETOS%20EM%20ANDAMENTO/Integra%C3%A7%C3%A3o%20CEPs/IT.DT/ObservaDH%20-%20MDHC/02%20-%20Documenta%C3%A7%C3%A3o%20T%C3%A9cnica/05%20-%20Data%20Analytics/Mapeamento%20de%20Fontes/Formul%C3%A1rios%20-%20Levantamento%20das%20Bases%20de%20Dados%20-%20ObservaDH%20-%20vers%C3%A3o%2028.03.2024%20-%20Final.xlsx?d=wb663c661fda5440399ea28f74a2a7b16&csf=1&web=1&e=7tTMbm&nav=MTVfe0MzMkVDQUJGLTYzREQtNDQ2NC04ODY5LTE1QzA2Q0E5QjZBNH0'
    ),
    (
        28,
        '28',
        'SISVAN',
        'Sistema de Vigilância Alimentar e Nutricional (SISVAN)',
        'https://itaipuparquetec.sharepoint.com/:x:/r/sites/pti.org.br-TA.DT/Shared%20Documents/200%20TECNOLOGIAS%20APLICADAS/02.%20PROJETOS%20EM%20ANDAMENTO/Integra%C3%A7%C3%A3o%20CEPs/IT.DT/ObservaDH%20-%20MDHC/02%20-%20Documenta%C3%A7%C3%A3o%20T%C3%A9cnica/05%20-%20Data%20Analytics/Mapeamento%20de%20Fontes/Formul%C3%A1rios%20-%20Levantamento%20das%20Bases%20de%20Dados%20-%20ObservaDH%20-%20vers%C3%A3o%2028.03.2024%20-%20Final.xlsx?d=wb663c661fda5440399ea28f74a2a7b16&csf=1&web=1&e=r7I0a5&nav=MTVfezJFQjgyQzc1LTFCRTAtNDgzRC04MzZFLTAyMTMzRTkzNTJENn0'
    ),
    (
        29,
        '29',
        'CEROrto',
        'Painel CER e Oficinas Ortopédicas',
        'https://itaipuparquetec.sharepoint.com/:x:/r/sites/pti.org.br-TA.DT/Shared%20Documents/200%20TECNOLOGIAS%20APLICADAS/02.%20PROJETOS%20EM%20ANDAMENTO/Integra%C3%A7%C3%A3o%20CEPs/IT.DT/ObservaDH%20-%20MDHC/02%20-%20Documenta%C3%A7%C3%A3o%20T%C3%A9cnica/05%20-%20Data%20Analytics/Mapeamento%20de%20Fontes/Formul%C3%A1rios%20-%20Levantamento%20das%20Bases%20de%20Dados%20-%20ObservaDH%20-%20vers%C3%A3o%2028.03.2024%20-%20Final.xlsx?d=wb663c661fda5440399ea28f74a2a7b16&csf=1&web=1&e=4aNoOh&nav=MTVfezlGREEyNkJFLUUxMEQtNDkyRi1CQTFCLTcxQTY5NjNGRUUyOX0'
    ),
    (
        30,
        '30',
        'BDDCC',
        'Base de Dados da Central Nacional de Denúncias de Crimes Cibernéticos ',
        'https://itaipuparquetec.sharepoint.com/:x:/r/sites/pti.org.br-TA.DT/Shared%20Documents/200%20TECNOLOGIAS%20APLICADAS/02.%20PROJETOS%20EM%20ANDAMENTO/Integra%C3%A7%C3%A3o%20CEPs/IT.DT/ObservaDH%20-%20MDHC/02%20-%20Documenta%C3%A7%C3%A3o%20T%C3%A9cnica/05%20-%20Data%20Analytics/Mapeamento%20de%20Fontes/Formul%C3%A1rios%20-%20Levantamento%20das%20Bases%20de%20Dados%20-%20ObservaDH%20-%20vers%C3%A3o%2028.03.2024%20-%20Final.xlsx?d=wb663c661fda5440399ea28f74a2a7b16&csf=1&web=1&e=ogYitg&nav=MTVfe0Y0ODEzNDUyLTRDRjctNDYyNi04QUI3LTEyNzEwNjFBQjlDQn0'
    ),
    (
        31,
        '31',
        'ROP',
        'Relatório sobre as Ouvidorias de Polícia no Brasil - 2023',
        'https://itaipuparquetec.sharepoint.com/:x:/r/sites/pti.org.br-TA.DT/Shared%20Documents/200%20TECNOLOGIAS%20APLICADAS/02.%20PROJETOS%20EM%20ANDAMENTO/Integra%C3%A7%C3%A3o%20CEPs/IT.DT/ObservaDH%20-%20MDHC/02%20-%20Documenta%C3%A7%C3%A3o%20T%C3%A9cnica/05%20-%20Data%20Analytics/Mapeamento%20de%20Fontes/Formul%C3%A1rios%20-%20Levantamento%20das%20Bases%20de%20Dados%20-%20ObservaDH%20-%20vers%C3%A3o%2028.03.2024%20-%20Final.xlsx?d=wb663c661fda5440399ea28f74a2a7b16&csf=1&web=1&e=68Fdcv&nav=MTVfezQwNEExRjVDLTFEODQtNEU3Ny04NDFCLTEyNEQzNDBBMzQwRn0'
    ),
    (
        32,
        '32',
        'FPSR',
        'Formulário Estruturas municipais de políticas públicas para População de Situação de Rua',
        'https://itaipuparquetec.sharepoint.com/:x:/r/sites/pti.org.br-TA.DT/Shared%20Documents/200%20TECNOLOGIAS%20APLICADAS/02.%20PROJETOS%20EM%20ANDAMENTO/Integra%C3%A7%C3%A3o%20CEPs/IT.DT/ObservaDH%20-%20MDHC/02%20-%20Documenta%C3%A7%C3%A3o%20T%C3%A9cnica/05%20-%20Data%20Analytics/Mapeamento%20de%20Fontes/Formul%C3%A1rios%20-%20Levantamento%20das%20Bases%20de%20Dados%20-%20ObservaDH%20-%20vers%C3%A3o%2028.03.2024%20-%20Final.xlsx?d=wb663c661fda5440399ea28f74a2a7b16&csf=1&web=1&e=H2GnG0&nav=MTVfezgyNjk3OTRCLTY4RjQtNDY3Ny05RDZFLTE0MkJCNzhDRTY3Rn0'
    ),
    (
        33,
        '33',
        'FDH',
        'Formulário Estruturas estaduais de gestão de políticas públicas de Direitos Humanos',
        'https://itaipuparquetec.sharepoint.com/:x:/r/sites/pti.org.br-TA.DT/Shared%20Documents/200%20TECNOLOGIAS%20APLICADAS/02.%20PROJETOS%20EM%20ANDAMENTO/Integra%C3%A7%C3%A3o%20CEPs/IT.DT/ObservaDH%20-%20MDHC/02%20-%20Documenta%C3%A7%C3%A3o%20T%C3%A9cnica/05%20-%20Data%20Analytics/Mapeamento%20de%20Fontes/Formul%C3%A1rios%20-%20Levantamento%20das%20Bases%20de%20Dados%20-%20ObservaDH%20-%20vers%C3%A3o%2028.03.2024%20-%20Final.xlsx?d=wb663c661fda5440399ea28f74a2a7b16&csf=1&web=1&e=hP0vbV&nav=MTVfezE5NkUxMDlBLTU5MEUtNEIyNi1BN0E4LTA0RDgwQjJFM0Q4N30'
    ),
    (
        34,
        '34',
        'SIPIA-CT',
        'Sistema de Informação para a Infância e Adolescência – Conselho Tutelar (Sipia-CT)',
        'https://itaipuparquetec.sharepoint.com/:x:/r/sites/pti.org.br-TA.DT/Shared%20Documents/200%20TECNOLOGIAS%20APLICADAS/02.%20PROJETOS%20EM%20ANDAMENTO/Integra%C3%A7%C3%A3o%20CEPs/IT.DT/ObservaDH%20-%20MDHC/02%20-%20Documenta%C3%A7%C3%A3o%20T%C3%A9cnica/05%20-%20Data%20Analytics/Mapeamento%20de%20Fontes/Formul%C3%A1rios%20-%20Levantamento%20das%20Bases%20de%20Dados%20-%20ObservaDH%20-%20vers%C3%A3o%2028.03.2024%20-%20Final.xlsx?d=wb663c661fda5440399ea28f74a2a7b16&csf=1&web=1&e=NeFArK&nav=MTVfe0IzN0ZDNDg5LUQ4NjctNDdEQS1BRjk0LTc1QkE0NTg0NDE0MH0'
    ),
    (
        35,
        '35',
        'SISAB',
        'Sistema de Informação em Saúde para a Atenção Básica (SISAB)',
        'https://itaipuparquetec.sharepoint.com/:x:/r/sites/pti.org.br-TA.DT/Shared%20Documents/200%20TECNOLOGIAS%20APLICADAS/02.%20PROJETOS%20EM%20ANDAMENTO/Integra%C3%A7%C3%A3o%20CEPs/IT.DT/ObservaDH%20-%20MDHC/02%20-%20Documenta%C3%A7%C3%A3o%20T%C3%A9cnica/05%20-%20Data%20Analytics/Mapeamento%20de%20Fontes/Formul%C3%A1rios%20-%20Levantamento%20das%20Bases%20de%20Dados%20-%20ObservaDH%20-%20vers%C3%A3o%2028.03.2024%20-%20Final.xlsx?d=wb663c661fda5440399ea28f74a2a7b16&csf=1&web=1&e=9s3A8m&nav=MTVfe0VENDcwNUJCLUIzQTAtNEJGRC1CMjhBLUVDMUQzRjcxMDJBMn0'
    ),
    (
        36,
        '39',
        'SISDEPEN',
        'Sistema Nacional de Informações Penitenciárias (SISDEPEN)',
        NULL
    ),
    (
        37,
        '36',
        'DATAPREV',
        'Instituto Nacional do Seguro Social',
        NULL
    ),
    (
        38,
        '40',
        'SINCA',
        'Relação de nomes dos declarados anistiados políticos, em ordem numérica',
        'https://itaipuparquetec.sharepoint.com/:x:/r/sites/pti.org.br-TA.DT/_layouts/15/Doc.aspx?sourcedoc=%7BB663C661-FDA5-4403-99EA-28F74A2A7B16%7D&file=Formul%25u00e1rios%20-%20Levantamento%20das%20Bases%20de%20Dados%20-%20ObservaDH%20-%20vers%25u00e3o%2028.03.2024%20-%20Final.xlsx&nav=MTVfezQwNEExRjVDLTFEODQtNEU3Ny04NDFCLTEyNEQzNDBBMzQwRn0&action=default&mobileredirect=true'
    ),
    (
        39,
        '45',
        'DATAMIGRA',
        'Plataforma Datamigra',
        NULL
    ),
    (
        40,
        '44',
        'SCR',
        'Sistema de Informações de Créditos',
        'https://itaipuparquetec.sharepoint.com/:x:/r/sites/pti.org.br-TA.DT/_layouts/15/Doc.aspx?sourcedoc=%7BB663C661-FDA5-4403-99EA-28F74A2A7B16%7D&file=Formul%C3%A1rios%20-%20Levantamento%20das%20Bases%20de%20Dados%20-%20ObservaDH%20-%20vers%C3%A3o%2028.03.2024%20-%20Final.xlsx&action=default&mobileredirect=true'
    ),
    (
        41,
        '43',
        'TIC Kids Online',
        'Pesquisa TIC Kids Online Brasil - Crianças e Adolescentes',
        NULL
    ) ON CONFLICT (id) DO
UPDATE
SET
    code = EXCLUDED.code,
    acronym = EXCLUDED.acronym,
    description = EXCLUDED.description,
    link_to_doc = EXCLUDED.link_to_doc;

SELECT setval (
        'data_lake_control.source_index_id_seq', COALESCE(
            (
                SELECT MAX(id)
                FROM data_lake_control.source_index
            ), 0
        ), true
    );

COMMIT;