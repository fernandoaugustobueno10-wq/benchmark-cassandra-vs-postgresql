CREATE INDEX idx_voo_origem_data_horario ON voo (origem, data_voo, horario);
CREATE INDEX idx_voo_rota_data_horario   ON voo (origem, destino, data_voo, horario);
CREATE INDEX idx_voo_companhia_data      ON voo (companhia, data_voo);
CREATE INDEX idx_voo_cancelado_data      ON voo (data_voo) WHERE cancelado;
ANALYZE voo;
