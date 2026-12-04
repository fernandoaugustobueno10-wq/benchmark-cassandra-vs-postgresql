#!/usr/bin/env python3
"""Carga no PostgreSQL: COPY -> flights_raw -> tabelas finais -> índices. Mede cada etapa."""
import argparse, os, pathlib, time
import psycopg2

ROOT = pathlib.Path(__file__).resolve().parent.parent
p = argparse.ArgumentParser()
p.add_argument("--limit", type=int, default=0,
               help="usa só as N primeiras linhas do flights.csv (0 = tudo)")
p.add_argument("--host", default="localhost")
p.add_argument("--port", type=int, default=int(os.environ.get("PGPORT", "5433")))
a = p.parse_args()

RAW_COLS = ("year,month,day,day_of_week,airline,flight_number,tail_number,origin_airport,"
            "destination_airport,scheduled_departure,departure_time,departure_delay,taxi_out,"
            "wheels_off,scheduled_time,elapsed_time,air_time,distance,wheels_on,taxi_in,"
            "scheduled_arrival,arrival_time,arrival_delay,diverted,cancelled,"
            "cancellation_reason,air_system_delay,security_delay,airline_delay,"
            "late_aircraft_delay,weather_delay")

conn = psycopg2.connect(host=a.host, port=a.port, dbname="voos", user="postgres", password="senha")
conn.autocommit = True
cur = conn.cursor()
total = 0.0

def step(nome, sql, params=None):
    global total
    t = time.perf_counter()
    cur.execute(sql, params)
    dt = time.perf_counter() - t
    total += dt
    print(f"{nome:<40}{dt:9.2f} s")

cur.execute((ROOT / "sql/schema.sql").read_text())

step("COPY airlines.csv", "COPY companhia(codigo,nome) FROM '/data/airlines.csv' CSV HEADER")
step("COPY airports.csv",
     "COPY aeroporto(codigo,nome,cidade,estado,pais,latitude,longitude) "
     "FROM '/data/airports.csv' CSV HEADER")
step("COPY flights.csv -> flights_raw", f"COPY flights_raw({RAW_COLS}) FROM '/data/flights.csv' CSV HEADER")

lim = a.limit or 10**12
step("INSERT voo (transformação + FKs)", """
INSERT INTO voo
SELECT r.id,
       make_date(r.year::int, r.month::int, r.day::int),
       r.airline,
       NULLIF(r.flight_number,'')::int,
       r.origin_airport, r.destination_airport,
       NULLIF(r.scheduled_departure,'')::int,
       NULLIF(r.departure_delay,'')::real::int,
       NULLIF(r.arrival_delay,'')::real::int,
       NULLIF(r.distance,'')::real::int,
       (r.cancelled = '1'), (r.diverted = '1')
FROM flights_raw r
JOIN aeroporto o ON o.codigo = r.origin_airport
JOIN aeroporto d ON d.codigo = r.destination_airport
JOIN companhia c ON c.codigo = r.airline
WHERE r.id <= %s""", (lim,))

step("CREATE INDEX + ANALYZE", (ROOT / "sql/indexes.sql").read_text())

cur.execute("SELECT count(*) FROM flights_raw WHERE id <= %s", (lim,))
brutas = cur.fetchone()[0]
cur.execute("SELECT count(*) FROM voo")
final = cur.fetchone()[0]
cur.execute("SELECT pg_size_pretty(pg_table_size('voo')), pg_size_pretty(pg_indexes_size('voo')), "
            "pg_size_pretty(pg_total_relation_size('voo'))")
tab, idx, tot = cur.fetchone()
cur.execute("DROP TABLE flights_raw")

print(f"\nLinhas lidas: {brutas} | linhas em voo: {final} | descartadas (aeroporto/companhia sem cadastro): {brutas - final}")
print(f"Tempo total de importação: {total:.2f} s")
print(f"Disco: tabela {tab} + índices {idx} = {tot}")
