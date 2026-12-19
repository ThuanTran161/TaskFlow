CREATE TABLE taskflow_receipts (
  operation_name VARCHAR(64) NOT NULL,
  effect_key VARCHAR(256) NOT NULL,
  recorded_at TIMESTAMP WITH TIME ZONE NOT NULL DEFAULT CURRENT_TIMESTAMP,
  PRIMARY KEY (operation_name, effect_key)
);
