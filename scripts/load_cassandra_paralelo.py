#!/usr/bin/env python3
"""Carga paralela no Cassandra: tabelas desnormalizadas por voo, prepared statements, varios processos.
Registra voos logicos/s e escritas fisicas/s. Use --limit 0 (padrao) para o conjunto completo."""
import argparse, csv, datetime, multiprocessing as mp, pathlib, time
from cassandra.cluster import Cluster
from cassandra.concurrent import execute_concurrent, execute_concurrent_with_args
from cassandra.query import UNSET_VALUE
try:  # Python 3.12+ nao tem asyncore; usa o reactor asyncio
    from cassandra.io.asyncioreactor import AsyncioConnection
except Exception:
    AsyncioConnection = None

ROOT = pathlib.Path(__file__).resolve().parent.parent
DATA = ROOT / "data"
TABELAS = ["companhia", "aeroporto", "voos_por_origem_data", "voos_por_companhia_mes",
           "voos_por_atraso_companhia_mes", "cancelados_por_data", "voos_por_estado_mes",
           "voos_por_rota_dia", "voo_por_id"]
FLUXO = {"o": "voos_por_origem_data", "c": "voos_por_companhia_mes",
         "a": "voos_por_atraso_companhia_mes", "x": "cancelados_por_data",
         "e": "voos_por_estado_mes", "r": "voos_por_rota_dia", "i": "voo_por_id"}


def conectar(host, protocolo=4, reator="asyncio", tentativas=5):
    """Conecta com timeout maior e novas tentativas (o no pode estar ocupado logo apos o TRUNCATE)."""
    kw = {"connect_timeout": 30, "control_connection_timeout": 30}
    if protocolo:
        kw["protocol_version"] = protocolo   # 4 evita o erro CRC mismatch do protocolo v5
    if reator == "asyncio" and AsyncioConnection:
        kw["connection_class"] = AsyncioConnection
    for n in range(tentativas):
        cluster = Cluster([host], **kw)
        try:
            session = cluster.connect()
            session.default_timeout = 120
            return cluster, session
        except Exception:
            cluster.shutdown()
            if n == tentativas - 1:
                raise
            time.sleep(3 * (n + 1))


def i(v): return int(float(v)) if v not in ("", None) else UNSET_VALUE
def f(v): return float(v) if v not in ("", None) else UNSET_VALUE
def s(v): return v if v else UNSET_VALUE


def ler_dimensoes():
    with open(DATA / "airlines.csv", newline="", encoding="utf-8") as fh:
        airlines = {r["IATA_CODE"]: r for r in csv.DictReader(fh)}
    with open(DATA / "airports.csv", newline="", encoding="utf-8") as fh:
        airports = {r["IATA_CODE"]: r for r in csv.DictReader(fh)}
    return airlines, airports


def _worker(args):
    k, nproc, limit, host, lote, conc, protocolo, reator = args
    time.sleep(1.5 * k)   # escalona a abertura das conexoes
    cluster, ses = conectar(host, protocolo, reator)
    airlines, airports = ler_dimensoes()
    P = ses.prepare
    ps = {
        "o": P("INSERT INTO voos.voos_por_origem_data (origem,data_voo,horario,id_voo,companhia,destino,"
               "cidade_origem,estado_origem,atraso_partida,atraso_chegada,distancia,cancelado,desviado) "
               "VALUES (?,?,?,?,?,?,?,?,?,?,?,?,?)"),
        "c": P("INSERT INTO voos.voos_por_companhia_mes (companhia,mes,data_voo,horario,id_voo,origem,"
               "destino,atraso_partida,atraso_chegada,cancelado) VALUES (?,?,?,?,?,?,?,?,?,?)"),
        "a": P("INSERT INTO voos.voos_por_atraso_companhia_mes "
               "(companhia,mes,atraso_chegada,id_voo,data_voo,horario,origem,destino,cancelado) "
               "VALUES (?,?,?,?,?,?,?,?,?)"),
        "x": P("INSERT INTO voos.cancelados_por_data (data_voo,horario,id_voo,companhia,origem,destino) "
               "VALUES (?,?,?,?,?,?)"),
        "e": P("INSERT INTO voos.voos_por_estado_mes (estado_origem,mes,data_voo,horario,id_voo,origem,"
               "atraso_chegada) VALUES (?,?,?,?,?,?,?)"),
        "r": P("INSERT INTO voos.voos_por_rota_dia (origem,destino,data_voo,horario,id_voo,companhia,"
               "atraso_partida,atraso_chegada,distancia,cancelado,desviado) VALUES (?,?,?,?,?,?,?,?,?,?,?)"),
        "i": P("INSERT INTO voos.voo_por_id (id_voo,data_voo,horario,origem,destino,companhia,numero_voo,"
               "atraso_partida,atraso_chegada,distancia,cancelado,desviado) VALUES (?,?,?,?,?,?,?,?,?,?,?,?)"),
    }
    buf = []
    cont = {t: 0 for t in ps}
    lidos = descartados = 0

    def add(t, params):
        buf.append((ps[t], params))
        cont[t] += 1

    def flush():
        if not buf:
            return
        for tentativa in range(6):
            try:
                execute_concurrent(ses, buf, concurrency=conc)
                break
            except Exception:
                if tentativa == 5:
                    raise
                time.sleep(2 * (tentativa + 1))   # espera e repete o lote (INSERT e idempotente)
        buf.clear()

    with open(DATA / "flights.csv", newline="", encoding="utf-8") as fh:
        for n, r in enumerate(csv.DictReader(fh), start=1):   # n = id_voo (igual ao PostgreSQL)
            if limit and n > limit:
                break
            if n % nproc != k:
                continue
            lidos += 1
            o, d, al = r["ORIGIN_AIRPORT"], r["DESTINATION_AIRPORT"], r["AIRLINE"]
            if o not in airports or d not in airports or al not in airlines:
                descartados += 1
                continue
            mes = int(r["MONTH"])
            data = datetime.date(int(r["YEAR"]), mes, int(r["DAY"]))
            hor = int(r["SCHEDULED_DEPARTURE"])
            canc, desv = r["CANCELLED"] == "1", r["DIVERTED"] == "1"
            ad, ac, dist = i(r["DEPARTURE_DELAY"]), i(r["ARRIVAL_DELAY"]), i(r["DISTANCE"])
            est, cid = airports[o]["STATE"], s(airports[o]["CITY"])
            add("o", (o, data, hor, n, al, d, cid, s(est), ad, ac, dist, canc, desv))
            add("c", (al, mes, data, hor, n, o, d, ad, ac, canc))
            if ac is not UNSET_VALUE:
                add("a", (al, mes, ac, n, data, hor, o, d, canc))
            add("e", (est, mes, data, hor, n, o, ac))
            add("r", (o, d, data, hor, n, al, ad, ac, dist, canc, desv))
            add("i", (n, data, hor, o, d, al, i(r["FLIGHT_NUMBER"]), ad, ac, dist, canc, desv))
            if canc:
                add("x", (data, hor, n, al, o, d))
            if len(buf) >= lote:
                flush()
    flush()
    cluster.shutdown()
    return lidos, descartados, cont


def worker(args):
    """Executa _worker e devolve o erro como texto (excecoes do driver nao sao serializaveis entre processos)."""
    try:
        return _worker(args)
    except BaseException as e:
        return ("erro", f"processo {args[0]}: {type(e).__name__}: {e}")


def main():
    p = argparse.ArgumentParser()
    p.add_argument("--limit", type=int, default=0, help="so as N primeiras linhas do flights.csv (0 = tudo)")
    p.add_argument("--host", default="127.0.0.1")
    p.add_argument("--procs", type=int, default=4, help="processos de carga em paralelo")
    p.add_argument("--lote", type=int, default=3000, help="escritas por rodada em cada processo")
    p.add_argument("--conc", type=int, default=64, help="requisicoes simultaneas em cada processo")
    p.add_argument("--rf", type=int, default=1, help="fator de replicacao do keyspace")
    p.add_argument("--protocolo", type=int, default=4, help="protocolo nativo (4 evita CRC mismatch; 0 = padrao)")
    p.add_argument("--reator", choices=["asyncio", "padrao"], default="asyncio")
    a = p.parse_args()

    cluster, ses = conectar(a.host, a.protocolo, a.reator)
    print(f"Protocolo nativo v{getattr(cluster, 'protocol_version', '?')}, reator {a.reator}")
    for stmt in (ROOT / "cql/schema.cql").read_text().split(";"):
        if stmt.strip():
            ses.execute(stmt)
    if a.rf != 1:
        ses.execute("ALTER KEYSPACE voos WITH replication = "
                    f"{{'class': 'SimpleStrategy', 'replication_factor': {a.rf}}}")
    for t in TABELAS:
        ses.execute(f"TRUNCATE voos.{t}")

    airlines, airports = ler_dimensoes()
    ins = ses.prepare("INSERT INTO voos.companhia (codigo,nome) VALUES (?,?)")
    execute_concurrent_with_args(ses, ins, [(k, s(r["AIRLINE"])) for k, r in airlines.items()])
    ins = ses.prepare("INSERT INTO voos.aeroporto (codigo,nome,cidade,estado,pais,latitude,longitude) "
                      "VALUES (?,?,?,?,?,?,?)")
    execute_concurrent_with_args(ses, ins, [
        (k, s(r["AIRPORT"]), s(r["CITY"]), s(r["STATE"]), s(r["COUNTRY"]), f(r["LATITUDE"]), f(r["LONGITUDE"]))
        for k, r in airports.items()])
    cluster.shutdown()

    t0 = time.perf_counter()
    with mp.Pool(a.procs) as pool:
        res = pool.map(worker, [(k, a.procs, a.limit, a.host, a.lote, a.conc, a.protocolo, a.reator) for k in range(a.procs)])
    dt = time.perf_counter() - t0

    erros = [r[1] for r in res if r[0] == "erro"]
    if erros:
        print("A carga falhou:")
        for e in erros:
            print("  " + e)
        print("Verifique 'docker compose ps' e 'docker logs ds340_cassandra --tail 40'; tente --procs 2 --conc 32.")
        raise SystemExit(1)

    lidos = sum(r[0] for r in res)
    descartados = sum(r[1] for r in res)
    por_tabela = {t: sum(r[2][t] for r in res) for t in FLUXO}
    logicos = por_tabela["i"]
    fisicas = sum(por_tabela.values())
    print(f"Linhas lidas: {lidos} | descartadas: {descartados} | voos logicos gravados: {logicos}")
    for t, nome in FLUXO.items():
        print(f"  {nome:<26}{por_tabela[t]:>10}")
    print(f"Tempo total de importacao: {dt:.2f} s")
    print(f"Voos logicos/s: {logicos/dt:.0f} | escritas fisicas/s: {fisicas/dt:.0f} (processos: {a.procs}, conc: {a.conc}, rf={a.rf})")
    print("Disco: docker exec ds340_cassandra nodetool flush voos  &&  "
          "docker exec ds340_cassandra nodetool tablestats voos")


if __name__ == "__main__":
    main()