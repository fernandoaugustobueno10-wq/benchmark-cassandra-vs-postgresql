#!/usr/bin/env python3
"""Q1-Q9 com clientes simultaneos. Mede req/s, linhas/s para Q6 e latencia (media, p50, p95, p99).
Cada cliente e uma thread em laco fechado. Parametros sorteados de data/amostra.csv (iguais nos dois bancos)."""
import argparse, csv, datetime, os, pathlib, random, statistics, threading, time
import psycopg2
from cassandra.cluster import Cluster
try:
    from cassandra.io.asyncioreactor import AsyncioConnection
except Exception:
    AsyncioConnection = None

ROOT = pathlib.Path(__file__).resolve().parent.parent
p = argparse.ArgumentParser()
p.add_argument("--sgbd", choices=["ambos", "postgres", "cassandra"], default="ambos")
p.add_argument("--consultas", default="Q1,Q2,Q3,Q4,Q5",
               help="consultas a medir: Q1-Q4, Q5 (update), Q6-Q9 (consultas analiticas)")
p.add_argument("--niveis", default="1,16,32,64,128")
p.add_argument("--duracao", type=float, default=15, help="segundos medidos por configuracao")
p.add_argument("--aquecimento", type=float, default=3, help="segundos descartados antes de medir")
p.add_argument("--repeticoes", type=int, default=3)
p.add_argument("--amostra", default=str(ROOT / "data" / "amostra.csv"))
p.add_argument("--pg-host", default="localhost")
p.add_argument("--pg-port", type=int, default=int(os.environ.get("PGPORT", "5433")))
p.add_argument("--ca-host", default="127.0.0.1")
p.add_argument("--so-validar", action="store_true", help="so compara os resultados das consultas de leitura")
p.add_argument("--sem-validar", action="store_true")
p.add_argument("--pre-aquecimento", type=float, default=0,
               help="segundos de aquecimento descartado (16 clientes) antes de medir cada consulta/SGBD")
p.add_argument("--protocolo", type=int, default=4,
               help="versao do protocolo nativo do Cassandra (4 evita o erro CRC mismatch do v5; 0 = padrao do driver)")
p.add_argument("--reator", choices=["asyncio", "padrao"], default="asyncio",
               help="leitor de rede do driver; padrao = o escolhido pelo driver (asyncore no Windows)")
p.add_argument("--log-driver", action="store_true",
               help="mostra os avisos do driver do Cassandra (host marcado como indisponivel etc.)")
a = p.parse_args()
if a.log_driver:
    import logging
    logging.basicConfig(level=logging.WARNING, format="%(asctime)s %(name)s %(message)s")
    logging.getLogger("cassandra").setLevel(logging.WARNING)

rows = []
with open(a.amostra, newline="", encoding="utf-8") as fh:
    for r in csv.DictReader(fh):
        mes = int(r["mes"]); h = int(r["horario"]); h0 = (h // 100) * 100
        rows.append(dict(id=int(r["id_voo"]), o=r["origem"], d=r["destino"],
                         dia=datetime.date.fromisoformat(r["data_voo"]), h=h, h0=h0, h1=h0 + 400,
                         c=r["companhia"], mes=mes, ini=datetime.date(2015, mes, 1),
                         fim=datetime.date(2015 + (mes == 12), mes % 12 + 1, 1), est=r["estado_origem"]))

PG_SQL = {
    "Q1": ("SELECT * FROM voo WHERE origem=%s AND data_voo=%s AND horario>=%s AND horario<%s "
           "ORDER BY horario, id_voo", lambda r: (r["o"], r["dia"], r["h0"], r["h1"])),
    "Q2": ("SELECT * FROM voo WHERE origem=%s AND destino=%s AND data_voo=%s "
           "ORDER BY horario, id_voo", lambda r: (r["o"], r["d"], r["dia"])),
    "Q3": ("SELECT * FROM voo WHERE companhia=%s AND data_voo>=%s AND data_voo<%s "
           "ORDER BY data_voo, horario, id_voo LIMIT 200", lambda r: (r["c"], r["ini"], r["fim"])),
    "Q4": ("SELECT * FROM voo WHERE id_voo=%s", lambda r: (r["id"],)),
    "Q6": ("SELECT id_voo, data_voo, horario, origem, destino, atraso_partida, atraso_chegada, cancelado "
           "FROM voo WHERE companhia=%s AND data_voo>=%s AND data_voo<%s "
           "ORDER BY data_voo, horario, id_voo", lambda r: (r["c"], r["ini"], r["fim"])),
    "Q7": ("SELECT id_voo, data_voo, companhia, horario, origem, destino, atraso_chegada, cancelado "
           "FROM voo WHERE companhia=%s AND data_voo>=%s AND data_voo<%s AND atraso_chegada>=%s "
           "ORDER BY atraso_chegada DESC, id_voo ASC LIMIT 100",
           lambda r: (r["c"], r["ini"], r["fim"], 60)),
    "Q8": ("SELECT c.codigo, c.nome, count(v.id_voo), avg(v.atraso_chegada), "
           "count(*) FILTER (WHERE v.cancelado), max(v.atraso_chegada) "
           "FROM voo v JOIN companhia c ON c.codigo=v.companhia "
           "WHERE v.data_voo>=%s AND v.data_voo<%s "
           "GROUP BY c.codigo, c.nome "
           "ORDER BY avg(v.atraso_chegada) DESC NULLS LAST, c.codigo ASC LIMIT 20",
           lambda r: (r["ini"], r["fim"])),
    "Q9": ("SELECT a.codigo, a.nome, a.estado, count(v.id_voo), "
           "count(*) FILTER (WHERE v.cancelado), avg(v.atraso_chegada), max(v.atraso_chegada) "
           "FROM voo v JOIN aeroporto a ON a.codigo=v.origem "
           "WHERE v.data_voo>=%s AND v.data_voo<%s "
           "GROUP BY a.codigo, a.nome, a.estado "
           "ORDER BY count(*) FILTER (WHERE v.cancelado) DESC, a.codigo ASC LIMIT 20",
           lambda r: (r["ini"], r["fim"])),
}
PG_UPD = "UPDATE voo SET atraso_chegada=%s WHERE id_voo=%s"


class PG:
    nome = "postgres"

    def abrir(self):
        c = psycopg2.connect(host=a.pg_host, port=a.pg_port, dbname="voos", user="postgres", password="senha")
        c.autocommit = True
        return c

    def fechar(self, c):
        c.close()

    def run(self, q, c, r, v):
        cur = c.cursor()
        try:
            if q == "Q5":
                cur.execute(PG_UPD, (v, r["id"]))
                return cur.rowcount
            sql, par = PG_SQL[q]
            cur.execute(sql, par(r))
            return cur.fetchall()
        finally:
            cur.close()

    def ids(self, q, c, r):
        return [x[0] for x in self.run(q, c, r, 0)]


class CA:
    nome = "cassandra"

    def __init__(self):
        kw = {"connect_timeout": 30, "control_connection_timeout": 30}
        if a.protocolo:
            kw["protocol_version"] = a.protocolo
        if a.reator == "asyncio" and AsyncioConnection:
            kw["connection_class"] = AsyncioConnection
        self.cl = Cluster([a.ca_host], **kw)
        self.s = self.cl.connect()
        print(f"Cassandra: protocolo nativo v{self.cl.protocol_version}, reator {a.reator}")
        self.s.default_timeout = 60
        P = self.s.prepare
        self.st = {
            "Q1": P("SELECT * FROM voos.voos_por_origem_data WHERE origem=? AND data_voo=? AND horario>=? AND horario<?"),
            "Q2": P("SELECT * FROM voos.voos_por_rota_dia WHERE origem=? AND destino=? AND data_voo=?"),
            "Q3": P("SELECT * FROM voos.voos_por_companhia_mes WHERE companhia=? AND mes=? LIMIT 200"),
            "Q4": P("SELECT * FROM voos.voo_por_id WHERE id_voo=?"),
            "Q6": P("SELECT id_voo, data_voo, horario, origem, destino, atraso_partida, atraso_chegada, cancelado "
                    "FROM voos.voos_por_companhia_mes WHERE companhia=? AND mes=?"),
            "Q7": P("SELECT id_voo, data_voo, companhia, horario, origem, destino, atraso_chegada, cancelado "
                    "FROM voos.voos_por_atraso_companhia_mes "
                    "WHERE companhia=? AND mes=? AND atraso_chegada>=? LIMIT 100"),
            "Q8": P("SELECT companhia, nome, voos_total, atraso_medio, cancelamentos, atraso_max "
                    "FROM voos.ranking_companhia_mes WHERE mes=? LIMIT 20"),
            "Q9": P("SELECT aeroporto, nome, estado, voos_total, cancelamentos, atraso_medio, atraso_max "
                    "FROM voos.ranking_aeroporto_mes WHERE mes=? LIMIT 20"),
        }
        self.args = {
            "Q1": lambda r: (r["o"], r["dia"], r["h0"], r["h1"]),
            "Q2": lambda r: (r["o"], r["d"], r["dia"]),
            "Q3": lambda r: (r["c"], r["mes"]),
            "Q4": lambda r: (r["id"],),
            "Q6": lambda r: (r["c"], r["mes"]),
            "Q7": lambda r: (r["c"], r["mes"], 60),
            "Q8": lambda r: (r["mes"],),
            "Q9": lambda r: (r["mes"],),
        }
        self.q5_ler_voo = P(
            "SELECT atraso_chegada, data_voo, horario, origem, destino, cancelado "
            "FROM voos.voos_por_companhia_mes "
            "WHERE companhia=? AND mes=? AND data_voo=? AND horario=? AND id_voo=?"
        )
        self.q5_apagar_atraso = P(
            "DELETE FROM voos.voos_por_atraso_companhia_mes "
            "WHERE companhia=? AND mes=? AND atraso_chegada=? AND id_voo=?"
        )
        self.q5_inserir_atraso = P(
            "INSERT INTO voos.voos_por_atraso_companhia_mes "
            "(companhia, mes, atraso_chegada, id_voo, data_voo, horario, origem, destino, cancelado) "
            "VALUES (?,?,?,?,?,?,?,?,?)"
        )
        self.q5_locks = {}
        self.q5_locks_guard = threading.Lock()
        # Q5 updates five base tables; the delay index also needs its clustering key moved.
        self.upd = [
            (P("UPDATE voos.voos_por_origem_data SET atraso_chegada=? WHERE origem=? AND data_voo=? AND horario=? AND id_voo=?"),
             lambda r, v: (v, r["o"], r["dia"], r["h"], r["id"])),
            (P("UPDATE voos.voos_por_companhia_mes SET atraso_chegada=? WHERE companhia=? AND mes=? AND data_voo=? AND horario=? AND id_voo=?"),
             lambda r, v: (v, r["c"], r["mes"], r["dia"], r["h"], r["id"])),
            (P("UPDATE voos.voos_por_estado_mes SET atraso_chegada=? WHERE estado_origem=? AND mes=? AND data_voo=? AND horario=? AND id_voo=?"),
             lambda r, v: (v, r["est"], r["mes"], r["dia"], r["h"], r["id"])),
            (P("UPDATE voos.voos_por_rota_dia SET atraso_chegada=? WHERE origem=? AND destino=? AND data_voo=? AND horario=? AND id_voo=?"),
             lambda r, v: (v, r["o"], r["d"], r["dia"], r["h"], r["id"])),
            (P("UPDATE voos.voo_por_id SET atraso_chegada=? WHERE id_voo=?"),
             lambda r, v: (v, r["id"])),
        ]

    def abrir(self):
        return None

    def fechar(self, c):
        pass

    def run(self, q, c, r, v):
        if q == "Q5":
            chave = (r["c"], r["mes"], r["dia"], r["h"], r["id"])
            with self.q5_locks_guard:
                lock = self.q5_locks.get(r["id"])
                if lock is None:
                    lock = threading.Lock()
                    self.q5_locks[r["id"]] = lock
            with lock:
                antigo = self.s.execute(self.q5_ler_voo, chave).one()
                if antigo is None:
                    raise RuntimeError(f"Voo {r['id']} nao encontrado na particao companhia/mes do Cassandra")
                futs = [self.s.execute_async(st, f(r, v)) for st, f in self.upd]
                if antigo.atraso_chegada != v:
                    if antigo.atraso_chegada is not None:
                        futs.append(self.s.execute_async(
                            self.q5_apagar_atraso,
                            (r["c"], r["mes"], antigo.atraso_chegada, r["id"]),
                        ))
                    futs.append(self.s.execute_async(
                        self.q5_inserir_atraso,
                        (r["c"], r["mes"], v, r["id"], antigo.data_voo, antigo.horario,
                         antigo.origem, antigo.destino, antigo.cancelado),
                    ))
                for fu in futs:
                    fu.result()
            return 1
        return list(self.s.execute(self.st[q], self.args[q](r)))

    def ids(self, q, c, r):
        return [x.id_voo for x in self.run(q, c, r, 0)]

    def fechar_tudo(self):
        self.cl.shutdown()


def validar(pg, ca, consultas=("Q1", "Q2", "Q3", "Q4"), n=50):
    rng = random.Random(7)
    amostra = rng.sample(rows, min(n, len(rows)))
    conn = pg.abrir()
    ok = True
    for q in consultas:
        amostra_q = amostra[:5] if q == "Q6" else amostra
        dif = tot = 0
        for r in amostra_q:
            x, y = pg.run(q, conn, r, 0), ca.run(q, None, r, 0)
            tot += 1
            if not resultados_iguais(q, x, y):
                dif += 1
        print(f"Validacao {q}: {tot - dif}/{tot} resultados equivalentes e na mesma ordem")
        ok = ok and dif == 0
    pg.fechar(conn)
    return ok


def resultados_iguais(q, x, y):
    if q in ("Q8", "Q9"):
        if len(x) != len(y):
            return False
        indice_media = 3 if q == "Q8" else 5
        for pg_row, ca_row in zip(x, y):
            pg_values, ca_values = tuple(pg_row), tuple(ca_row)
            if len(pg_values) != len(ca_values):
                return False
            for i, (pg_value, ca_value) in enumerate(zip(pg_values, ca_values)):
                if i == indice_media:
                    if pg_value is None or ca_value is None:
                        if pg_value is not ca_value:
                            return False
                    elif abs(float(pg_value) - float(ca_value)) > 1e-6:
                        return False
                elif pg_value != ca_value:
                    return False
        return True
    if q == "Q7":
        return [tuple(row) for row in x] == [tuple(row) for row in y]
    return [row[0] for row in x] == [row.id_voo for row in y]


def executar(db, q, n, rep, dur=None, aq=None):
    dur = a.duracao if dur is None else dur
    aq = a.aquecimento if aq is None else aq
    lat, erros, linhas_q6, lock = [], [0], [0], threading.Lock()
    tipos_tot = {}
    barrier = threading.Barrier(n + 1)
    t = {}

    def cliente(seed):
        rng = random.Random(seed)
        try:
            res = db.abrir()
        except Exception as e:
            print(f"  falha ao abrir conexao: {e}")
            barrier.abort()
            return
        loc, err, linhas_loc, tipos = [], 0, 0, {}
        try:
            barrier.wait()
            t_aq, t_fim = t["aq"], t["fim"]
            while True:
                t0 = time.perf_counter()
                if t0 >= t_fim:
                    break
                r, v = rng.choice(rows), rng.randint(0, 300)
                try:
                    resultado = db.run(q, res, r, v)
                except Exception as e:
                    err += 1
                    k = f"{type(e).__name__}: {str(e)[:220]}"
                    tipos[k] = tipos.get(k, 0) + 1
                    time.sleep(0.01)
                    continue
                qtd_linhas = len(resultado) if q == "Q6" else 0
                t1 = time.perf_counter()
                if t0 >= t_aq:
                    loc.append(t1 - t0)
                    linhas_loc += qtd_linhas
        except threading.BrokenBarrierError:
            pass
        finally:
            db.fechar(res)
            with lock:
                lat.extend(loc)
                erros[0] += err
                linhas_q6[0] += linhas_loc
                for k, c in tipos.items():
                    tipos_tot[k] = tipos_tot.get(k, 0) + c

    ths = [threading.Thread(target=cliente, args=(1000 * rep + k,)) for k in range(n)]
    for th in ths:
        th.start()
    t["aq"] = time.perf_counter() + aq
    t["fim"] = t["aq"] + dur
    try:
        barrier.wait()
    except threading.BrokenBarrierError:
        for th in ths:
            th.join()
        raise RuntimeError("nao foi possivel abrir todas as conexoes")
    for th in ths:
        th.join()
    top = sorted(tipos_tot.items(), key=lambda kv: -kv[1])[:3]
    resumo = " | ".join(f"{c}x {k}" for k, c in top)
    v = sorted(x * 1000 for x in lat)
    if not v:
        return dict(req_s=0, linhas_s=0, media=0, p50=0, p95=0, p99=0,
                    erros=erros[0], n=0, tipos=resumo)
    pc = lambda q_: v[min(len(v) - 1, int(q_ * len(v)))]
    return dict(req_s=len(v) / dur, linhas_s=linhas_q6[0] / dur, media=statistics.mean(v),
                p50=pc(0.50), p95=pc(0.95), p99=pc(0.99), erros=erros[0], n=len(v), tipos=resumo)


def main():
    consultas = [x.strip() for x in a.consultas.split(",")]
    dbs = []
    if a.sgbd in ("ambos", "postgres"):
        dbs.append(PG())
    ca = None
    if a.sgbd in ("ambos", "cassandra"):
        ca = CA()
        dbs.append(ca)
    if a.sgbd == "ambos" and not a.sem_validar:
        consultas_validacao = [q for q in consultas if q in ("Q1", "Q2", "Q3", "Q4", "Q6", "Q7", "Q8", "Q9")]
        if not consultas_validacao:
            consultas_validacao = ["Q1", "Q2", "Q3", "Q4"]
        ok = validar(dbs[0], ca, consultas_validacao)
        if not ok:
            print("ATENCAO: PostgreSQL e Cassandra nao retornam os mesmos voos. Corrija antes de medir.")
            if a.so_validar:
                raise SystemExit(1)
        if a.so_validar:
            raise SystemExit(0)
    elif a.so_validar:
        print("--so-validar exige --sgbd ambos")
        raise SystemExit(1)

    niveis = [int(x) for x in a.niveis.split(",")]
    saida = ROOT / "resultados" / f"concorrencia_{datetime.datetime.now():%Y%m%d_%H%M%S}.csv"
    saida.parent.mkdir(exist_ok=True)
    acc = {}
    with open(saida, "w", newline="") as fh:
        w = csv.writer(fh)
        w.writerow(["consulta", "sgbd", "clientes", "rep", "req_s", "media_ms", "p50_ms", "p95_ms", "p99_ms",
                    "linhas_s", "erros", "requisicoes", "tipos_erro"])
        for q in consultas:
            if a.pre_aquecimento > 0:
                for db in dbs:
                    print(f"{q} {db.nome}: pre-aquecimento de {a.pre_aquecimento:.0f} s (descartado)")
                    try:
                        executar(db, q, 16, 0, dur=a.pre_aquecimento, aq=0)
                    except RuntimeError as e:
                        print(f"  pre-aquecimento falhou: {e}")
            for n in niveis:
                for rep in range(1, a.repeticoes + 1):
                    for db in dbs:
                        m = executar(db, q, n, rep)
                        w.writerow([q, db.nome, n, rep, f"{m['req_s']:.1f}", f"{m['media']:.3f}", f"{m['p50']:.3f}",
                                    f"{m['p95']:.3f}", f"{m['p99']:.3f}",
                                    f"{m['linhas_s']:.1f}" if q == "Q6" else "",
                                    m["erros"], m["n"], m["tipos"]])
                        fh.flush()
                        acc.setdefault((q, db.nome, n), []).append(m)
                        detalhe_linhas = f"  {m['linhas_s']:.0f} linhas/s" if q == "Q6" else ""
                        print(f"{q} {db.nome:<9} {n:>3} clientes rep {rep}: {m['req_s']:8.0f} req/s  "
                              f"p50 {m['p50']:7.2f}  p95 {m['p95']:7.2f}  p99 {m['p99']:7.2f} ms  "
                              f"erros {m['erros']}{detalhe_linhas}")
                        if m["erros"]:
                            print(f"      tipos de erro: {m['tipos']}")
    print("\nResumo (media das repeticoes)")
    print(f"{'Q':<4}{'SGBD':<11}{'clientes':>9}{'req/s':>10}{'linhas/s':>12}"
          f"{'p50 ms':>9}{'p95 ms':>9}{'p99 ms':>9}{'erros':>7}")
    for (q, nome, n), ms in sorted(acc.items(), key=lambda kv: (kv[0][0], kv[0][2], kv[0][1])):
        mean = lambda k: statistics.mean(m[k] for m in ms)
        linhas = f"{mean('linhas_s'):.0f}" if q == "Q6" else "-"
        print(f"{q:<4}{nome:<11}{n:>9}{mean('req_s'):>10.0f}{linhas:>12}"
              f"{mean('p50'):>9.2f}{mean('p95'):>9.2f}"
              f"{mean('p99'):>9.2f}{sum(m['erros'] for m in ms):>7}")
    print(f"\nDetalhes por repeticao em {saida}")
    if ca:
        ca.fechar_tudo()


if __name__ == "__main__":
    main()