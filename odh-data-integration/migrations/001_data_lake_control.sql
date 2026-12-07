CREATE SCHEMA IF NOT EXISTS data_lake_control AUTHORIZATION CURRENT_USER;

CREATE TABLE IF NOT EXISTS data_lake_control.source_index (
  id           SERIAL PRIMARY KEY,
  code         VARCHAR(15),
  acronym      VARCHAR(25),
  description  TEXT,
  link_to_doc  TEXT
);

CREATE TABLE IF NOT EXISTS data_lake_control.layer_index (
  id           SERIAL PRIMARY KEY,
  "name"       VARCHAR(25),
  description  TEXT,
  is_s3_cloud  BOOLEAN,
  is_db        BOOLEAN,
  url_s3       TEXT
);

CREATE TABLE IF NOT EXISTS data_lake_control.raw_layer_control (
  id                    BIGSERIAL PRIMARY KEY,
  fk_source             INTEGER,
  fk_layer              INTEGER,
  path_in_bucket        TEXT,
  object_name           TEXT,
  hash                  TEXT,
  "version"             TEXT,
  is_current            BOOLEAN DEFAULT FALSE,
  is_base               BOOLEAN DEFAULT FALSE,
  is_standard_processed BOOLEAN DEFAULT FALSE,
  insert_date           TIMESTAMPTZ DEFAULT (CURRENT_TIMESTAMP AT TIME ZONE 'America/Sao_Paulo'),
  is_dict               BOOLEAN DEFAULT FALSE
);

DO $$
BEGIN
  IF NOT EXISTS (
    SELECT 1 FROM pg_constraint
    WHERE conname = 'raw_layer_control_fk_layer_fkey'
  ) THEN
    ALTER TABLE data_lake_control.raw_layer_control
      ADD CONSTRAINT raw_layer_control_fk_layer_fkey
      FOREIGN KEY (fk_layer) REFERENCES data_lake_control.layer_index(id);
  END IF;

  IF NOT EXISTS (
    SELECT 1 FROM pg_constraint
    WHERE conname = 'raw_layer_control_fk_source_fkey'
  ) THEN
    ALTER TABLE data_lake_control.raw_layer_control
      ADD CONSTRAINT raw_layer_control_fk_source_fkey
      FOREIGN KEY (fk_source) REFERENCES data_lake_control.source_index(id);
  END IF;
END $$;

CREATE TABLE IF NOT EXISTS data_lake_control.standard_layer_control (
  id                    BIGSERIAL PRIMARY KEY,
  fk_raw                BIGINT,
  fk_layer              INTEGER,
  path_in_bucket        TEXT,
  object_name           TEXT,    
  is_clean_processed    BOOLEAN DEFAULT FALSE,
  insert_date TIMESTAMPTZ DEFAULT (CURRENT_TIMESTAMP AT TIME ZONE 'America/Sao_Paulo')
);

DO $$
BEGIN
  IF NOT EXISTS (
    SELECT 1 FROM pg_constraint
    WHERE conname = 'standard_layer_control_fk_layer_fkey'
  ) THEN
    ALTER TABLE data_lake_control.standard_layer_control
      ADD CONSTRAINT standard_layer_control_fk_layer_fkey
      FOREIGN KEY (fk_layer) REFERENCES data_lake_control.layer_index(id);
  END IF;

  IF NOT EXISTS (
    SELECT 1 FROM pg_constraint
    WHERE conname = 'standard_layer_control_fk_raw_fkey'
  ) THEN
    ALTER TABLE data_lake_control.standard_layer_control
      ADD CONSTRAINT standard_layer_control_fk_raw_fkey
      FOREIGN KEY (fk_raw) REFERENCES data_lake_control.raw_layer_control(id);
  END IF;
END $$;

CREATE TABLE IF NOT EXISTS data_lake_control.clean_layer_control (
  id          BIGSERIAL PRIMARY KEY,
  fk_standard BIGINT,
  fk_layer    INTEGER,
  base_table  TEXT,
  insert_date TIMESTAMPTZ DEFAULT (CURRENT_TIMESTAMP AT TIME ZONE 'America/Sao_Paulo')
);

DO $$
BEGIN
  IF NOT EXISTS (
    SELECT 1 FROM pg_constraint
    WHERE conname = 'clean_layer_control_fk_layer_fkey'
  ) THEN
    ALTER TABLE data_lake_control.clean_layer_control
      ADD CONSTRAINT clean_layer_control_fk_layer_fkey
      FOREIGN KEY (fk_layer) REFERENCES data_lake_control.layer_index(id);
  END IF;

  IF NOT EXISTS (
    SELECT 1 FROM pg_constraint
    WHERE conname = 'clean_layer_control_fk_standard_fkey'
  ) THEN
    ALTER TABLE data_lake_control.clean_layer_control
      ADD CONSTRAINT clean_layer_control_fk_standard_fkey
      FOREIGN KEY (fk_standard) REFERENCES data_lake_control.standard_layer_control(id);
  END IF;
END $$;

COMMENT ON TABLE data_lake_control.source_index IS
'Catálogo de fontes de dados do Data Lake. Cada registro representa uma fonte oficial ou sistema de origem dos dados ingeridos.';

COMMENT ON COLUMN data_lake_control.source_index.id IS
'Identificador único da fonte de dados.';

COMMENT ON COLUMN data_lake_control.source_index.code IS
'Código padronizado da fonte de dados (ex: FONTE_08).';

COMMENT ON COLUMN data_lake_control.source_index.acronym IS
'Acrônimo ou nome curto da fonte (ex: RAIS, SINAN, SUAS).';

COMMENT ON COLUMN data_lake_control.source_index.description IS
'Descrição detalhada da fonte e do tipo de informação disponibilizada.';

COMMENT ON COLUMN data_lake_control.source_index.link_to_doc IS
'Link para documentação oficial ou página de referência da fonte.';

COMMENT ON TABLE data_lake_control.layer_index IS
'Catálogo das camadas do Data Lake. Define a organização lógica e física das camadas (Raw, Standard, Clean, Base).';

COMMENT ON COLUMN data_lake_control.layer_index.id IS
'Identificador único da camada do Data Lake.';

COMMENT ON COLUMN data_lake_control.layer_index.name IS
'Nome da camada (ex: raw, standard, clean, base).';

COMMENT ON COLUMN data_lake_control.layer_index.description IS
'Descrição funcional da camada e seu papel no pipeline de dados.';

COMMENT ON COLUMN data_lake_control.layer_index.is_s3_cloud IS
'Indica se a camada possui armazenamento em objeto (S3 / MinIO).';

COMMENT ON COLUMN data_lake_control.layer_index.is_db IS
'Indica se a camada possui persistência em banco de dados.';

COMMENT ON COLUMN data_lake_control.layer_index.url_s3 IS
'URI base do bucket ou prefixo S3 associado à camada.';

COMMENT ON TABLE data_lake_control.raw_layer_control IS
'Controle de ingestão da camada Raw. Registra cada arquivo bruto ingerido no Data Lake, permitindo rastreabilidade, versionamento e controle de processamento.';

COMMENT ON COLUMN data_lake_control.raw_layer_control.id IS
'Identificador único do registro de ingestão Raw.';

COMMENT ON COLUMN data_lake_control.raw_layer_control.fk_source IS
'Referência à fonte de dados associada ao arquivo ingerido.';

COMMENT ON COLUMN data_lake_control.raw_layer_control.fk_layer IS
'Referência à camada Raw no catálogo de camadas.';

COMMENT ON COLUMN data_lake_control.raw_layer_control.path_in_bucket IS
'Caminho (prefixo) do arquivo dentro do bucket de armazenamento.';

COMMENT ON COLUMN data_lake_control.raw_layer_control.object_name IS
'Nome do arquivo armazenado no bucket.';

COMMENT ON COLUMN data_lake_control.raw_layer_control.hash IS
'Hash do arquivo para verificação de integridade e controle de mudanças.';

COMMENT ON COLUMN data_lake_control.raw_layer_control.version IS
'Identificador lógico da versão do arquivo.';

COMMENT ON COLUMN data_lake_control.raw_layer_control.is_current IS
'Indica se este registro representa a versão atual do arquivo.';

COMMENT ON COLUMN data_lake_control.raw_layer_control.is_base IS
'Indica se o arquivo serve como base para geração de dados analíticos.';

COMMENT ON COLUMN data_lake_control.raw_layer_control.is_standard_processed IS
'Indica se o arquivo Raw já foi processado para a camada Standard.';

COMMENT ON COLUMN data_lake_control.raw_layer_control.insert_date IS
'Data e hora da ingestão do arquivo no Data Lake.';

COMMENT ON COLUMN data_lake_control.raw_layer_control.is_dict IS
'Indica se o arquivo corresponde a dicionário ou documento de metadados.';


COMMENT ON TABLE data_lake_control.standard_layer_control IS
'Controle da camada Standard. Registra os artefatos padronizados gerados a partir da camada Raw.';

COMMENT ON COLUMN data_lake_control.standard_layer_control.id IS
'Identificador único do registro Standard.';

COMMENT ON COLUMN data_lake_control.standard_layer_control.fk_raw IS
'Referência ao arquivo de origem na camada Raw.';

COMMENT ON COLUMN data_lake_control.standard_layer_control.fk_layer IS
'Referência à camada Standard no catálogo de camadas.';

COMMENT ON COLUMN data_lake_control.standard_layer_control.path_in_bucket IS
'Caminho do artefato gerado na camada Standard no storage.';

COMMENT ON COLUMN data_lake_control.standard_layer_control.object_name IS
'Nome do arquivo ou diretório produzido na camada Standard.';

COMMENT ON COLUMN data_lake_control.standard_layer_control.is_clean_processed IS
'Indica se o registro Standard já foi processado para a camada Clean.';

COMMENT ON COLUMN data_lake_control.standard_layer_control.insert_date IS
'Data e hora de criação do registro Standard.';


COMMENT ON TABLE data_lake_control.clean_layer_control IS
'Controle da camada Clean/Base. Registra as tabelas finais consolidadas e prontas para consumo analítico.';

COMMENT ON COLUMN data_lake_control.clean_layer_control.id IS
'Identificador único do registro Clean/Base.';

COMMENT ON COLUMN data_lake_control.clean_layer_control.fk_standard IS
'Referência ao registro de origem na camada Standard.';

COMMENT ON COLUMN data_lake_control.clean_layer_control.fk_layer IS
'Referência à camada Clean/Base no catálogo de camadas.';

COMMENT ON COLUMN data_lake_control.clean_layer_control.base_table IS
'Nome da tabela final criada no banco de dados analítico.';

COMMENT ON COLUMN data_lake_control.clean_layer_control.insert_date IS
'Data e hora de criação do registro Clean/Base.';
