#!/usr/bin/env python3
"""Reconstrui os resumos mensais usados pelas consultas Q8 e Q9 no Cassandra."""
import argparse
import time

from cassandra.cluster import Cluster
from cassandra.concurrent import execute_concurrent_with_args

try:
    from cassandra.io.asyncioreactor import AsyncioConnection
except Exception:
    AsyncioConnection = None


def novo_acumulador():
    return {"voos": 0, "cancelamentos": 0, "soma_atraso": 0, "qtd_atraso": 0, "atraso_max": None}


def acumular(stats, chave, atraso, cancelado):
    s = stats.setdefault(chave, novo_acumulador())
    s["voos"] += 1
    if cancelado:
        s["cancelamentos"] += 1
    if atraso is not None:
        s["soma_atraso"] += atraso
        s["qtd_atraso"] += 1
        if s["atraso_max"] is None or atraso > s["atraso_max"]:
            s["atraso_max"] = atraso


def media(s):
    if not s["qtd_atraso"]:
        return None
    return s["soma_atraso"] / s["qtd_atraso"]


def main():
    p = argparse.ArgumentParser(description="Gera os rankings mensais materializados do Cassandra.")
    p.add_argument("--host", default="127.0.0.1")
    p.add_argument("--protocolo", type=int, default=4, help="protocolo nativo (4 recomendado)")
    p.add_argument("--reator", choices=["asyncio", "padrao"], default="padrao")
    a = p.parse_args()

    kw = {"connect_timeout": 30, "control_connection_timeout": 30}
    if a.protocolo:
        kw["protocol_version"] = a.protocolo
    if a.reator == "asyncio" and AsyncioConnection:
        kw["connection_class"] = AsyncioConnection
    cluster = Cluster([a.host], **kw)

    try:
        session = cluster.connect()
        session.default_timeout = 120
        print(f"Cassandra: protocolo nativo v{cluster.protocol_version}, reator {a.reator}")

        t_inicio = time.perf_counter()
        companhias = {
            row.codigo: row.nome
            for row in session.execute("SELECT codigo, nome FROM voos.companhia")
        }
        aeroportos = {
            row.codigo: (row.nome, row.estado)
            for row in session.execute("SELECT codigo, nome, estado FROM voos.aeroporto")
        }
        ler_particao = session.prepare(
            "SELECT origem, atraso_chegada, cancelado "
            "FROM voos.voos_por_companhia_mes WHERE companhia=? AND mes=?"
        )

        stats_companhia = {}
        stats_aeroporto = {}
        particoes_lidas = voos_lidos = 0
        for companhia in companhias:
            for mes in range(1, 13):
                particao = session.execute(ler_particao, (companhia, mes))
                encontrou = False
                for voo in particao:
                    encontrou = True
                    voos_lidos += 1
                    acumular(stats_companhia, (mes, companhia), voo.atraso_chegada, voo.cancelado)
                    if voo.origem not in aeroportos:
                        raise RuntimeError(f"Aeroporto {voo.origem!r} ausente da tabela voos.aeroporto")
                    acumular(stats_aeroporto, (mes, voo.origem), voo.atraso_chegada, voo.cancelado)
                if encontrou:
                    particoes_lidas += 1

        dados_companhia = []
        for (mes, companhia), s in sorted(stats_companhia.items()):
            avg = media(s)
            dados_companhia.append((
                mes, avg if avg is not None else -1e308, companhia, companhias[companhia],
                s["voos"], avg, s["cancelamentos"], s["atraso_max"],
            ))

        dados_aeroporto = []
        for (mes, codigo), s in sorted(stats_aeroporto.items()):
            nome, estado = aeroportos[codigo]
            dados_aeroporto.append((
                mes, s["cancelamentos"], codigo, nome, estado,
                s["voos"], media(s), s["atraso_max"],
            ))
        tempo_leitura = time.perf_counter() - t_inicio

        inserir_companhia = session.prepare(
            "INSERT INTO voos.ranking_companhia_mes "
            "(mes, media_ordem, companhia, nome, voos_total, atraso_medio, cancelamentos, atraso_max) "
            "VALUES (?,?,?,?,?,?,?,?)"
        )
        inserir_aeroporto = session.prepare(
            "INSERT INTO voos.ranking_aeroporto_mes "
            "(mes, cancelamentos, aeroporto, nome, estado, voos_total, atraso_medio, atraso_max) "
            "VALUES (?,?,?,?,?,?,?,?)"
        )
        session.execute("TRUNCATE voos.ranking_companhia_mes")
        session.execute("TRUNCATE voos.ranking_aeroporto_mes")
        inicio_companhia = time.perf_counter()
        if dados_companhia:
            execute_concurrent_with_args(session, inserir_companhia, dados_companhia, concurrency=64)
        tempo_companhia = time.perf_counter() - inicio_companhia
        inicio_aeroporto = time.perf_counter()
        if dados_aeroporto:
            execute_concurrent_with_args(session, inserir_aeroporto, dados_aeroporto, concurrency=64)
        tempo_aeroporto = time.perf_counter() - inicio_aeroporto

        print(f"Particoes companhia/mes lidas: {particoes_lidas}")
        print(f"Voos lidos: {voos_lidos}")
        print(f"Linhas resumo companhias: {len(dados_companhia)}")
        print(f"Linhas resumo aeroportos: {len(dados_aeroporto)}")
        print(f"Leitura e agregacao: {tempo_leitura:.2f} s")
        print(f"Escrita ranking companhias: {tempo_companhia:.2f} s")
        print(f"Escrita ranking aeroportos: {tempo_aeroporto:.2f} s")
        print(f"Tempo total de geracao: {time.perf_counter() - t_inicio:.2f} s")
    finally:
        cluster.shutdown()


if __name__ == "__main__":
    main()
