#!/usr/bin/env python3
"""Gera data/amostra.csv: voos sorteados do flights.csv (mesmo filtro e mesmo id_voo das cargas).
Os parametros do benchmark de concorrencia saem desta amostra, igual para os dois bancos."""
import argparse, csv, pathlib, random

ROOT = pathlib.Path(__file__).resolve().parent.parent
DATA = ROOT / "data"
p = argparse.ArgumentParser()
p.add_argument("--limit", type=int, default=0, help="usa so as N primeiras linhas (0 = tudo)")
p.add_argument("--tamanho", type=int, default=20000)
p.add_argument("--seed", type=int, default=42)
p.add_argument("--saida", default=str(DATA / "amostra.csv"))
a = p.parse_args()

rng = random.Random(a.seed)
with open(DATA / "airlines.csv", newline="", encoding="utf-8") as fh:
    airlines = {r["IATA_CODE"] for r in csv.DictReader(fh)}
with open(DATA / "airports.csv", newline="", encoding="utf-8") as fh:
    airports = {r["IATA_CODE"]: r["STATE"] for r in csv.DictReader(fh)}

amostra, vistos = [], 0
with open(DATA / "flights.csv", newline="", encoding="utf-8") as fh:
    for n, r in enumerate(csv.DictReader(fh), start=1):
        if a.limit and n > a.limit:
            break
        o, d, al = r["ORIGIN_AIRPORT"], r["DESTINATION_AIRPORT"], r["AIRLINE"]
        if o not in airports or d not in airports or al not in airlines:
            continue
        if r["CANCELLED"] == "1" or r["SCHEDULED_DEPARTURE"] == "":
            continue
        vistos += 1
        mes = int(r["MONTH"])
        linha = (n, o, d, f"{int(r['YEAR']):04d}-{mes:02d}-{int(r['DAY']):02d}",
                 int(r["SCHEDULED_DEPARTURE"]), al, mes, airports[o])
        if len(amostra) < a.tamanho:
            amostra.append(linha)
        else:
            j = rng.randrange(vistos)
            if j < a.tamanho:
                amostra[j] = linha

with open(a.saida, "w", newline="", encoding="utf-8") as fh:
    w = csv.writer(fh)
    w.writerow(["id_voo", "origem", "destino", "data_voo", "horario", "companhia", "mes", "estado_origem"])
    w.writerows(amostra)
print(f"Amostra com {len(amostra)} voos (de {vistos} elegiveis) salva em {a.saida}")
