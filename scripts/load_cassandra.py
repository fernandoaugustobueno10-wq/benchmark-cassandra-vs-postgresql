#!/usr/bin/env python3
"""Carga no Cassandra: lê o CSV e grava as tabelas desnormalizadas do mesmo recorte do PostgreSQL."""
import argparse, csv, datetime, pathlib, time
from cassandra.cluster import Cluster
from cassandra.concurrent import execute_concurrent_with_args
from cassandra.query import UNSET_VALUE
try:  # Python 3.12+ não tem asyncore; usa o reactor asyncio
    from cassandra.io.asyncioreactor import AsyncioConnection
except Exception:
    AsyncioConnection = None

ROOT = pathlib.Path(__file__).resolve().parent.parent
DATA = ROOT / "data"
p = argparse.ArgumentParser()
p.add_argument("--limit", type=int, default=0, help="só as N primeiras linhas do flights.csv (0 = tudo)")
p.add_argument("--host", default="127.0.0.1")
p.add_argument("--batch", type=int, default=3000, help="linhas por rodada de escrita")
a = p.parse_args()

kw = {"connection_class": AsyncioConnection} if AsyncioConnection else {}
cluster = Cluster([a.host], **kw)
session = cluster.connect()
session.default_timeout = 120

for stmt in (ROOT / "cql/schema.cql").read_text().split(";"):
    if stmt.strip():
        session.execute(stmt)
TABLES = ["companhia", "aeroporto", "voos_por_origem_data", "voos_por_companhia_mes",
          "voos_por_atraso_companhia_mes", "cancelados_por_data", "voos_por_estado_mes"]
for t in TABLES:
    session.execute(f"TRUNCATE voos.{t}")

def i(v): return int(float(v)) if v not in ("", None) else UNSET_VALUE
def f(v): return float(v) if v not in ("", None) else UNSET_VALUE
def s(v): return v if v else UNSET_VALUE

t0 = time.perf_counter()

# dimensões
with open(DATA / "airlines.csv", newline="", encoding="utf-8") as fh:
    airlines = {r["IATA_CODE"]: r for r in csv.DictReader(fh)}
with open(DATA / "airports.csv", newline="", encoding="utf-8") as fh:
    airports = {r["IATA_CODE"]: r for r in csv.DictReader(fh)}
ins = session.prepare("INSERT INTO voos.companhia (codigo,nome) VALUES (?,?)")
execute_concurrent_with_args(session, ins, [(k, s(r["AIRLINE"])) for k, r in airlines.items()])
ins = session.prepare("INSERT INTO voos.aeroporto (codigo,nome,cidade,estado,pais,latitude,longitude) VALUES (?,?,?,?,?,?,?)")
execute_concurrent_with_args(session, ins, [
    (k, s(r["AIRPORT"]), s(r["CITY"]), s(r["STATE"]), s(r["COUNTRY"]), f(r["LATITUDE"]), f(r["LONGITUDE"]))
    for k, r in airports.items()])

ps = {
    "o": session.prepare("INSERT INTO voos.voos_por_origem_data (origem,data_voo,horario,id_voo,companhia,destino,"
                         "cidade_origem,estado_origem,atraso_partida,atraso_chegada,distancia,cancelado,desviado) "
                         "VALUES (?,?,?,?,?,?,?,?,?,?,?,?,?)"),
    "c": session.prepare("INSERT INTO voos.voos_por_companhia_mes (companhia,mes,data_voo,horario,id_voo,origem,"
                         "destino,atraso_partida,atraso_chegada,cancelado) VALUES (?,?,?,?,?,?,?,?,?,?)"),
    "a": session.prepare("INSERT INTO voos.voos_por_atraso_companhia_mes "
                         "(companhia,mes,atraso_chegada,id_voo,data_voo,horario,origem,destino,cancelado) "
                         "VALUES (?,?,?,?,?,?,?,?,?)"),
    "x": session.prepare("INSERT INTO voos.cancelados_por_data (data_voo,horario,id_voo,companhia,origem,destino) "
                         "VALUES (?,?,?,?,?,?)"),
    "e": session.prepare("INSERT INTO voos.voos_por_estado_mes (estado_origem,mes,data_voo,horario,id_voo,origem,"
                         "atraso_chegada) VALUES (?,?,?,?,?,?,?)"),
}
buf = {k: [] for k in ps}
counts = {k: 0 for k in ps}

def flush():
    for k in ps:
        if buf[k]:
            execute_concurrent_with_args(session, ps[k], buf[k], concurrency=128)
            counts[k] += len(buf[k])
            buf[k] = []

lidas = descartadas = 0
with open(DATA / "flights.csv", newline="", encoding="utf-8") as fh:
    for n, r in enumerate(csv.DictReader(fh), start=1):   # n = id_voo (igual ao PostgreSQL)
        if a.limit and n > a.limit:
            break
        lidas += 1
        o, d, al = r["ORIGIN_AIRPORT"], r["DESTINATION_AIRPORT"], r["AIRLINE"]
        if o not in airports or d not in airports or al not in airlines:
            descartadas += 1
            continue
        mes = int(r["MONTH"])
        data = datetime.date(int(r["YEAR"]), mes, int(r["DAY"]))
        hor = int(r["SCHEDULED_DEPARTURE"])
        canc, desv = r["CANCELLED"] == "1", r["DIVERTED"] == "1"
        ad, ac = i(r["DEPARTURE_DELAY"]), i(r["ARRIVAL_DELAY"])
        est = airports[o]["STATE"]
        buf["o"].append((o, data, hor, n, al, d, s(airports[o]["CITY"]), s(est), ad, ac,
                         i(r["DISTANCE"]), canc, desv))
        buf["c"].append((al, mes, data, hor, n, o, d, ad, ac, canc))
        if ac is not UNSET_VALUE:
            buf["a"].append((al, mes, ac, n, data, hor, o, d, canc))
        buf["e"].append((est, mes, data, hor, n, o, ac))
        if canc:
            buf["x"].append((data, hor, n, al, o, d))
        if lidas % a.batch == 0:
            flush()
    flush()

dt = time.perf_counter() - t0
print(f"Linhas lidas: {lidas} | descartadas: {descartadas} | gravadas em voos_por_origem_data: {counts['o']}")
print(dict(counts))
print(f"Tempo total de importação: {dt:.2f} s ({counts['o']/dt:.0f} voos/s)")
print("Para medir disco: docker exec ds340_cassandra nodetool flush voos && "
      "docker exec ds340_cassandra nodetool tablestats voos")
cluster.shutdown()
