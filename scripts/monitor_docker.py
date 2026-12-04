#!/usr/bin/env python3
"""Registra CPU e memoria dos contêineres a cada N segundos (rode em outro terminal; Ctrl+C para parar)."""
import argparse, datetime, pathlib, subprocess, time

ROOT = pathlib.Path(__file__).resolve().parent.parent
p = argparse.ArgumentParser()
p.add_argument("--intervalo", type=float, default=2)
p.add_argument("--containers", default="ds340_postgres,ds340_cassandra")
a = p.parse_args()
saida = ROOT / "resultados" / f"docker_stats_{datetime.datetime.now():%Y%m%d_%H%M%S}.csv"
saida.parent.mkdir(exist_ok=True)
fmt = "{{.Name}};{{.CPUPerc}};{{.MemUsage}}"
print(f"Gravando em {saida} (Ctrl+C para parar)")
with open(saida, "w", encoding="utf-8") as fh:
    fh.write("hora;container;cpu;memoria\n")
    try:
        while True:
            out = subprocess.run(["docker", "stats", "--no-stream", "--format", fmt, *a.containers.split(",")],
                                 capture_output=True, text=True).stdout
            agora = datetime.datetime.now().strftime("%H:%M:%S")
            for linha in out.strip().splitlines():
                fh.write(f"{agora};{linha}\n")
            fh.flush()
            time.sleep(a.intervalo)
    except KeyboardInterrupt:
        print("Encerrado.")
