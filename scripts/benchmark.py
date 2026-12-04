#!/usr/bin/env python3
"""Executa as operações equivalentes nos dois SGBDs. 1ª execução (aquecimento) à parte + média das demais."""
import argparse, csv, datetime, os, pathlib, statistics, time
import psycopg2
from cassandra.cluster import Cluster
from cassandra.concurrent import execute_concurrent_with_args
try:
    from cassandra.io.asyncioreactor import AsyncioConnection
except Exception:
    AsyncioConnection = None

ROOT = pathlib.Path(__file__).resolve().parent.parent
p = argparse.ArgumentParser()
p.add_argument("--runs", type=int, default=4, help="execuções por operação (1ª = aquecimento; média das outras)")
p.add_argument("--pg-host", default="localhost")
p.add_argument("--pg-port", type=int, default=int(os.environ.get("PGPORT", "5433")))
p.add_argument("--ca-host", default="127.0.0.1")
p.add_argument("--protocolo", type=int, default=0, help="protocolo nativo (0 = padrao do driver, como na rodada original)")
p.add_argument("--reator", choices=["asyncio", "padrao"], default="padrao")
a = p.parse_args()

D = datetime.date
DIA = D(2015, 1, 1)

pg = psycopg2.connect(host=a.pg_host, port=a.pg_port, dbname="voos", user="postgres", password="senha")
pg.autocommit = True
cur = pg.cursor()

kw = {}
if a.protocolo:
    kw["protocol_version"] = a.protocolo
if a.reator == "asyncio" and AsyncioConnection:
    kw["connection_class"] = AsyncioConnection
cluster = Cluster([a.ca_host], **kw)
cs = cluster.connect()
print(f"Cassandra: protocolo nativo v{getattr(cluster, 'protocol_version', '?')}")
cs.default_timeout = 120

# ---------- Cassandra: statements ----------
c_simple = cs.prepare("SELECT * FROM voos.voos_por_origem_data WHERE origem=? AND data_voo=?")
c_agg1 = cs.prepare("SELECT count(atraso_chegada), sum(atraso_chegada), min(atraso_chegada), max(atraso_chegada) "
                    "FROM voos.voos_por_companhia_mes WHERE companhia=? AND mes=?")
c_agg2 = cs.prepare("SELECT count(atraso_chegada), sum(atraso_chegada), max(atraso_chegada) "
                    "FROM voos.voos_por_estado_mes WHERE estado_origem=? AND mes=?")
u_o = cs.prepare("UPDATE voos.voos_por_origem_data SET atraso_chegada=? WHERE origem=? AND data_voo=? AND horario=? AND id_voo=?")
u_c = cs.prepare("UPDATE voos.voos_por_companhia_mes SET atraso_chegada=? WHERE companhia=? AND mes=? AND data_voo=? AND horario=? AND id_voo=?")
u_e = cs.prepare("UPDATE voos.voos_por_estado_mes SET atraso_chegada=? WHERE estado_origem=? AND mes=? AND data_voo=? AND horario=? AND id_voo=?")
u_r = cs.prepare("UPDATE voos.voos_por_rota_dia SET atraso_chegada=? WHERE origem=? AND destino=? AND data_voo=? AND horario=? AND id_voo=?")
u_i = cs.prepare("UPDATE voos.voo_por_id SET atraso_chegada=? WHERE id_voo=?")
q7_delete = cs.prepare(
    "DELETE FROM voos.voos_por_atraso_companhia_mes "
    "WHERE companhia=? AND mes=? AND atraso_chegada=? AND id_voo=?"
)
q7_insert = cs.prepare(
    "INSERT INTO voos.voos_por_atraso_companhia_mes "
    "(companhia, mes, atraso_chegada, id_voo, data_voo, horario, origem, destino, cancelado) "
    "VALUES (?,?,?,?,?,?,?,?,?)"
)

# dados auxiliares (fora da medição)
companhias = [r.codigo for r in cs.execute("SELECT codigo FROM voos.companhia")]
estados = sorted({r.estado for r in cs.execute("SELECT estado FROM voos.aeroporto") if r.estado})
alvo = cs.execute(c_simple, ("JFK", DIA)).one()      # voo usado na atualização
assert alvo is not None, "Nenhum voo JFK em 2015-01-01: a carga foi feita?"
pg_upd_val = {"v": 100}
ca_upd_val = {"v": 100, "atraso_anterior": alvo.atraso_chegada}

# ---------- operações ----------
def pg_simple():
    cur.execute("SELECT * FROM voo WHERE origem='JFK' AND data_voo='2015-01-01' ORDER BY horario")
    return len(cur.fetchall())

def ca_simple():
    return len(list(cs.execute(c_simple, ("JFK", DIA))))

def pg_update():
    pg_upd_val["v"] += 1
    cur.execute("UPDATE voo SET atraso_chegada=%s WHERE id_voo=%s", (pg_upd_val["v"], alvo.id_voo))
    return cur.rowcount

def ca_update():
    ca_upd_val["v"] += 1
    v = ca_upd_val["v"]
    futs = [
        cs.execute_async(u_o, (v, alvo.origem, alvo.data_voo, alvo.horario, alvo.id_voo)),
        cs.execute_async(u_c, (v, alvo.companhia, alvo.data_voo.month, alvo.data_voo, alvo.horario, alvo.id_voo)),
        cs.execute_async(u_e, (v, alvo.estado_origem, alvo.data_voo.month, alvo.data_voo, alvo.horario, alvo.id_voo)),
        cs.execute_async(u_r, (v, alvo.origem, alvo.destino, alvo.data_voo, alvo.horario, alvo.id_voo)),
        cs.execute_async(u_i, (v, alvo.id_voo)),
    ]
    anterior = ca_upd_val["atraso_anterior"]
    if anterior != v:
        if anterior is not None:
            futs.append(cs.execute_async(
                q7_delete, (alvo.companhia, alvo.data_voo.month, anterior, alvo.id_voo)
            ))
        futs.append(cs.execute_async(
            q7_insert, (alvo.companhia, alvo.data_voo.month, v, alvo.id_voo, alvo.data_voo,
                        alvo.horario, alvo.origem, alvo.destino, alvo.cancelado)
        ))
    for fut in futs:
        fut.result()
    ca_upd_val["atraso_anterior"] = v
    return 1

def pg_agg1():
    cur.execute("SELECT companhia, count(atraso_chegada), avg(atraso_chegada), min(atraso_chegada), max(atraso_chegada) "
                "FROM voo WHERE data_voo BETWEEN '2015-01-01' AND '2015-03-31' "
                "GROUP BY companhia ORDER BY 3 DESC")
    return len(cur.fetchall())

def ca_agg1():
    args = [(c, m) for c in companhias for m in (1, 2, 3)]
    acc = {}
    for (c, m), res in zip(args, execute_concurrent_with_args(cs, c_agg1, args, concurrency=16)):
        if not res.success:
            raise res.result_or_exc
        n, sm, mn, mx = res.result_or_exc.one()
        x = acc.setdefault(c, [0, 0, None, None])
        x[0] += n; x[1] += sm or 0
        if mn is not None: x[2] = mn if x[2] is None else min(x[2], mn)
        if mx is not None: x[3] = mx if x[3] is None else max(x[3], mx)
    out = sorted(((c, x[1] / x[0], x[2], x[3]) for c, x in acc.items() if x[0]), key=lambda t: -t[1])
    return len(out)

def pg_text1():
    cur.execute("SELECT * FROM aeroporto WHERE nome ILIKE %s", ("%international%",))
    return len(cur.fetchall())

def ca_text1():   # sem LIKE nativo: varredura da tabela + filtro no cliente
    return len([r for r in cs.execute("SELECT * FROM voos.aeroporto") if "international" in (r.nome or "").lower()])

def pg_text2():
    cur.execute("SELECT v.* FROM voo v JOIN aeroporto a ON a.codigo=v.origem "
                "WHERE a.cidade ILIKE %s AND v.data_voo='2015-01-01' ORDER BY v.origem, v.horario", ("%chicago%",))
    return len(cur.fetchall())

def ca_text2():   # 1) acha aeroportos pelo texto (cliente)  2) consulta por partição
    cods = [r.codigo for r in cs.execute("SELECT * FROM voos.aeroporto") if "chicago" in (r.cidade or "").lower()]
    total = 0
    for c in sorted(cods):
        total += len(list(cs.execute(c_simple, (c, DIA))))
    return total

def pg_agg2():
    cur.execute("SELECT a.estado, count(v.atraso_chegada), avg(v.atraso_chegada), max(v.atraso_chegada) "
                "FROM voo v JOIN aeroporto a ON a.codigo=v.origem "
                "WHERE v.data_voo BETWEEN '2015-01-01' AND '2015-01-31' GROUP BY a.estado ORDER BY 3 DESC")
    return len(cur.fetchall())

def ca_agg2():
    args = [(e, 1) for e in estados]
    out = []
    for (e, m), res in zip(args, execute_concurrent_with_args(cs, c_agg2, args, concurrency=16)):
        if not res.success:
            raise res.result_or_exc
        n, sm, mx = res.result_or_exc.one()
        if n:
            out.append((e, (sm or 0) / n, mx))
    out.sort(key=lambda t: -t[1])
    return len(out)

OPS = [
    ("Consulta simples (origem+data)", pg_simple, ca_simple),
    ("Atualização (atraso de 1 voo)", pg_update, ca_update),
    ("Agregação, 1 tabela (por companhia, jan-mar)", pg_agg1, ca_agg1),
    ("Busca de texto, 1 tabela (aeroporto)", pg_text1, ca_text1),
    ("Busca de texto, 2 tabelas (voos de Chicago)", pg_text2, ca_text2),
    ("Agregação, 2 tabelas (por estado, jan)", pg_agg2, ca_agg2),
]

def medir(fn):
    ts, n = [], None
    for _ in range(a.runs):
        t = time.perf_counter()
        n = fn()
        ts.append((time.perf_counter() - t) * 1000)
    return ts, n

pathlib.Path(ROOT / "resultados").mkdir(exist_ok=True)
saida = ROOT / "resultados" / f"benchmark_{datetime.datetime.now():%Y%m%d_%H%M%S}.csv"
print(f"{'Operação':<48}{'PG 1ª':>9}{'PG média':>10}{'CA 1ª':>9}{'CA média':>10}  linhas PG/CA")
with open(saida, "w", newline="") as fh:
    w = csv.writer(fh)
    w.writerow(["operacao", "sgbd", "run", "ms", "linhas"])
    for nome, fpg, fca in OPS:
        tp, npg = medir(fpg)
        tc, nca = medir(fca)
        for sgbd, ts, n in (("postgres", tp, npg), ("cassandra", tc, nca)):
            for k, t in enumerate(ts, 1):
                w.writerow([nome, sgbd, k, f"{t:.3f}", n])
        mp = statistics.mean(tp[1:]) if len(tp) > 1 else tp[0]
        mc = statistics.mean(tc[1:]) if len(tc) > 1 else tc[0]
        print(f"{nome:<48}{tp[0]:>7.1f}ms{mp:>8.1f}ms{tc[0]:>7.1f}ms{mc:>8.1f}ms  {npg}/{nca}")
print(f"\nTempos individuais salvos em {saida}")
cluster.shutdown()