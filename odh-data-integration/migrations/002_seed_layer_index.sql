BEGIN;

INSERT INTO data_lake_control.layer_index (id, name, description, is_s3_cloud, is_db) VALUES
    (1, 'raw', 'Camada de dados brutos, mantendo a integridade da fonte', true, false),
    (2, 'standard', 'Camada de dados padronizados em parquet no qual todo parquet é um data frame spark', true, false),
    (3, 'clean', 'Camada de dados limpos armazenados em tabelas de um banco postgresql', false, true)
ON CONFLICT (id) DO UPDATE
SET
    description = EXCLUDED.description,
    is_s3_cloud = EXCLUDED.is_s3_cloud,
    is_db       = EXCLUDED.is_db;

COMMIT;
