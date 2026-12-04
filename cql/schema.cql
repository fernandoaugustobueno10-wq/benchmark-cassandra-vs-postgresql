CREATE KEYSPACE IF NOT EXISTS voos
  WITH replication = {'class': 'SimpleStrategy', 'replication_factor': 1};

CREATE TABLE IF NOT EXISTS voos.companhia (
  codigo text PRIMARY KEY, nome text
);

CREATE TABLE IF NOT EXISTS voos.aeroporto (
  codigo text PRIMARY KEY, nome text, cidade text, estado text, pais text,
  latitude double, longitude double
);

CREATE TABLE IF NOT EXISTS voos.voos_por_origem_data (
  origem text, data_voo date, horario int, id_voo bigint,
  companhia text, destino text, cidade_origem text, estado_origem text,
  atraso_partida int, atraso_chegada int, distancia int,
  cancelado boolean, desviado boolean,
  PRIMARY KEY ((origem, data_voo), horario, id_voo)
);

CREATE TABLE IF NOT EXISTS voos.voos_por_companhia_mes (
  companhia text, mes int, data_voo date, horario int, id_voo bigint,
  origem text, destino text, atraso_partida int, atraso_chegada int,
  cancelado boolean,
  PRIMARY KEY ((companhia, mes), data_voo, horario, id_voo)
);

CREATE TABLE IF NOT EXISTS voos.voos_por_atraso_companhia_mes (
  companhia text, mes int, atraso_chegada int, id_voo bigint,
  data_voo date, horario int, origem text, destino text, cancelado boolean,
  PRIMARY KEY ((companhia, mes), atraso_chegada, id_voo)
) WITH CLUSTERING ORDER BY (atraso_chegada DESC, id_voo ASC);

CREATE TABLE IF NOT EXISTS voos.ranking_companhia_mes (
  mes int, media_ordem double, companhia text, nome text,
  voos_total bigint, atraso_medio double, cancelamentos bigint, atraso_max int,
  PRIMARY KEY ((mes), media_ordem, companhia)
) WITH CLUSTERING ORDER BY (media_ordem DESC, companhia ASC);

CREATE TABLE IF NOT EXISTS voos.ranking_aeroporto_mes (
  mes int, cancelamentos bigint, aeroporto text, nome text, estado text,
  voos_total bigint, atraso_medio double, atraso_max int,
  PRIMARY KEY ((mes), cancelamentos, aeroporto)
) WITH CLUSTERING ORDER BY (cancelamentos DESC, aeroporto ASC);

CREATE TABLE IF NOT EXISTS voos.cancelados_por_data (
  data_voo date, horario int, id_voo bigint,
  companhia text, origem text, destino text,
  PRIMARY KEY ((data_voo), horario, id_voo)
);

CREATE TABLE IF NOT EXISTS voos.voos_por_estado_mes (
  estado_origem text, mes int, data_voo date, horario int, id_voo bigint,
  origem text, atraso_chegada int,
  PRIMARY KEY ((estado_origem, mes), data_voo, horario, id_voo)
);

CREATE TABLE IF NOT EXISTS voos.voos_por_rota_dia (
  origem text, destino text, data_voo date, horario int, id_voo bigint,
  companhia text, atraso_partida int, atraso_chegada int, distancia int,
  cancelado boolean, desviado boolean,
  PRIMARY KEY ((origem, destino, data_voo), horario, id_voo)
) WITH CLUSTERING ORDER BY (horario ASC, id_voo ASC);

CREATE TABLE IF NOT EXISTS voos.voo_por_id (
  id_voo bigint PRIMARY KEY,
  data_voo date, horario int, origem text, destino text, companhia text,
  numero_voo int, atraso_partida int, atraso_chegada int, distancia int,
  cancelado boolean, desviado boolean
)
