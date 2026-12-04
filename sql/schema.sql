DROP TABLE IF EXISTS voo, aeroporto, companhia, flights_raw CASCADE;

CREATE TABLE companhia (
  codigo varchar(3) PRIMARY KEY,
  nome   text NOT NULL
);

CREATE TABLE aeroporto (
  codigo    char(3) PRIMARY KEY,
  nome      text,
  cidade    text,
  estado    text,
  pais      text,
  latitude  real,
  longitude real
);

CREATE TABLE voo (
  id_voo         bigint PRIMARY KEY,
  data_voo       date    NOT NULL,
  companhia      varchar(3) NOT NULL REFERENCES companhia(codigo),
  numero_voo     int,
  origem         char(3) NOT NULL REFERENCES aeroporto(codigo),
  destino        char(3) NOT NULL REFERENCES aeroporto(codigo),
  horario        int,          -- SCHEDULED_DEPARTURE (hhmm)
  atraso_partida int,
  atraso_chegada int,
  distancia      int,
  cancelado      boolean,
  desviado       boolean
);

-- Staging: o CSV inteiro como texto; id = ordem das linhas no arquivo
CREATE TABLE flights_raw (
  id bigserial,
  year text, month text, day text, day_of_week text, airline text,
  flight_number text, tail_number text, origin_airport text,
  destination_airport text, scheduled_departure text, departure_time text,
  departure_delay text, taxi_out text, wheels_off text, scheduled_time text,
  elapsed_time text, air_time text, distance text, wheels_on text,
  taxi_in text, scheduled_arrival text, arrival_time text, arrival_delay text,
  diverted text, cancelled text, cancellation_reason text,
  air_system_delay text, security_delay text, airline_delay text,
  late_aircraft_delay text, weather_delay text
);
