ALTER TABLE data_lake_control.raw_layer_control
ADD COLUMN IF NOT EXISTS erased_from_standard BOOLEAN DEFAULT FALSE;
