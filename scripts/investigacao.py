"""Etapa 0 — investigação dos CSVs antes de modelar e carregar."""
import csv
import os
from collections import Counter

from config import DATA_DIR


def ler(nome):
    # encoding="utf-8" é obrigatório no Windows: sem ele o Python lê o arquivo
    # como cp1252 e estraga os nomes acentuados (Grêmio, São Paulo, técnicos)
    with open(os.path.join(DATA_DIR, f"campeonato-brasileiro-{nome}.csv"), encoding="utf-8") as f:
        return list(csv.DictReader(f))


partidas, gols, cartoes, estat = ler("full"), ler("gols"), ler("cartoes"), ler("estatisticas-full")
print(len(partidas), "partidas,", len(gols), "gols,", len(cartoes), "cartões,", len(estat), "linhas de estatística")

print("\nCampos vazios em partidas:")
for campo in partidas[0]:
    vazios = sum(1 for p in partidas if p[campo].strip() == "")
    print(f"  {campo:20s} {vazios:5d}")

print("\nPartidas por ANO DA DATA:", sorted(Counter(p["data"][-4:] for p in partidas).items()))
print("Valores de vencedor que não são clube:", Counter(p["vencedor"] for p in partidas if p["vencedor"] == "-"))
print("Arenas com espaço no início:", sum(1 for p in partidas if p["arena"] != p["arena"].strip()))
print("Primeiro ano com técnico:", min(p["data"][-4:] for p in partidas if p["tecnico_mandante"]))
print("Minutos que não são número (gols):", Counter(g["minuto"] for g in gols if not g["minuto"].isdigit()).most_common(5))
print("Tipos de gol:", Counter(g["tipo_de_gol"] for g in gols))
print("Posições nos cartões:", Counter(c["posicao"] for c in cartoes))
print("Primeira partida com gols detalhados:", min(int(g["partida_id"]) for g in gols))
print("Posse de bola (amostra):", Counter(e["posse_de_bola"] for e in estat).most_common(3))
