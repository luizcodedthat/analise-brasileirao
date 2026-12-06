"""Etapa 2 — ETL: lê os 4 CSVs de data/, limpa, transforma e carrega no MongoDB.

Modelagem: cada partida é UM documento. Gols, cartões e estatísticas da partida
ficam EMBUTIDOS nela (listas pequenas e sempre lidas junto com a partida).
Técnicos viram coleção própria, referenciada por tecnico_id (como diretores no modelo).

Problemas de qualidade tratados:
  P1 coluna "rodata" (erro de digitação) ........ renomeada para rodada
  P2 vencedor "-" .............................. empate -> vencedor null, resultado "empate"
  P3 temporada != ano da data ................... 2020 terminou em fev/2021 -> temporada derivada
  P4 arena com espaço no início ................. strip()
  P5 técnico/formação vazios (antes de 2014) .... null
  P6 minuto com acréscimo em texto ("90+3") ..... minuto 90 + acrescimo 3 (inteiros)
  P7 tipo de gol vazio/"Penalty"/"Gol Contra" ... normal / penalti / contra
  P8 posição vazia ou "Zagueira" ................ null / "Zagueiro"
  P9 estatísticas "None", vazias ou zeradas ..... sem coleta -> estatisticas null
  P10 placar x vencedor x gols detalhados ....... conferidos (inconsistências contadas)
Cada correção fica registrada em partidas.problemas_qualidade (rastreabilidade).
"""
import csv
import json
import os
import statistics
from collections import Counter, defaultdict
from datetime import datetime, timedelta

from config import DATA_DIR, RESULTS_DIR, get_db

db = get_db()
for c in ["partidas", "tecnicos"]:
    db[c].delete_many({})


def ler(nome):
    with open(os.path.join(DATA_DIR, f"campeonato-brasileiro-{nome}.csv"), encoding="utf-8") as f:
        return list(csv.DictReader(f))


brutos = ler("full")
log = Counter()
log["partidas_lidas"] = len(brutos)


def vazio_para_none(v):
    v = (v or "").strip()
    return None if v in ("", "None") else v


def minuto(texto):
    """'90+3' -> (90, 3);  '37' -> (37, 0)."""
    base, _, extra = texto.partition("+")
    return int(base), int(extra or 0)


# --- P3: temporada ------------------------------------------------------------
# A temporada 2020 (pandemia) foi de ago/2020 a fev/2021. Regra: a temporada de um
# ano começa perto da mediana das datas da rodada 1 daquele ano; partida anterior
# a isso (com folga de 30 dias) pertence à temporada do ano anterior.
data_de = {r["ID"]: datetime.strptime(f'{r["data"]} {r["hora"]}', "%d/%m/%Y %H:%M") for r in brutos}
rodada1 = defaultdict(list)
for r in brutos:
    if r["rodata"] == "1":
        rodada1[data_de[r["ID"]].year].append(data_de[r["ID"]])
inicio = {ano: statistics.median_low(ds) - timedelta(days=30) for ano, ds in rodada1.items()}


def temporada(d):
    return d.year if d >= inicio.get(d.year, d) else d.year - 1


# --- detalhes por partida (gols, cartões, estatísticas) ------------------------
gols_por, cartoes_por, estat_por = defaultdict(list), defaultdict(list), {}
probs_det = defaultdict(list)

tipos = {"": "normal", "Penalty": "penalti", "Gol Contra": "contra"}
for g in ler("gols"):
    m, extra = minuto(g["minuto"])
    if extra:
        log["P6_minuto_com_acrescimo"] += 1
    gols_por[g["partida_id"]].append({"clube": g["clube"], "atleta": g["atleta"], "minuto": m,
                                      "acrescimo": extra, "tipo": tipos[g["tipo_de_gol"]]})

for c in ler("cartoes"):
    m, extra = minuto(c["minuto"])
    if extra:
        log["P6_minuto_com_acrescimo"] += 1
    posicao = vazio_para_none(c["posicao"])
    if posicao is None:
        log["P8_posicao_vazia"] += 1
    elif posicao == "Zagueira":
        posicao = "Zagueiro"
        log["P8_posicao_corrigida"] += 1
    camisa = vazio_para_none(c["num_camisa"])
    cartoes_por[c["partida_id"]].append({
        "clube": c["clube"], "atleta": vazio_para_none(c["atleta"]),
        "num_camisa": None if camisa is None else int(camisa), "posicao": posicao,
        "cor": c["cartao"].lower(), "minuto": m, "acrescimo": extra})

numericos = ["chutes", "chutes_no_alvo", "passes", "faltas", "cartao_amarelo",
             "cartao_vermelho", "impedimentos", "escanteios"]
for e in ler("estatisticas-full"):
    valores = {k: int(e[k]) for k in numericos}
    posse, precisao = vazio_para_none(e["posse_de_bola"]), vazio_para_none(e["precisao_passes"])
    if not any(valores.values()) and posse is None:
        log["P9_estatistica_sem_coleta"] += 1
        estat_por[(e["partida_id"], e["clube"])] = None
        continue
    valores["posse_de_bola"] = None if posse is None else int(posse.rstrip("%"))
    valores["precisao_passes"] = None if precisao is None else int(precisao.rstrip("%"))
    estat_por[(e["partida_id"], e["clube"])] = valores

# --- dimensão técnicos (referência) ---------------------------------------------
nomes = sorted({r[k].strip() for r in brutos for k in ("tecnico_mandante", "tecnico_visitante") if r[k].strip()})
ids_tec = dict(zip(nomes, db.tecnicos.insert_many([{"nome": n} for n in nomes]).inserted_ids))

# --- fatos (partidas) -------------------------------------------------------------
partidas = []
for r in brutos:
    problemas = []
    pid, data = r["ID"], data_de[r["ID"]]
    temp = temporada(data)
    if temp != data.year:
        problemas.append("temporada_diferente_do_ano")
        log["P3_temporada_diferente_do_ano"] += 1

    arena = r["arena"].strip()
    if arena != r["arena"]:
        log["P4_arena_com_espaco"] += 1

    def lado(prefixo):
        tecnico = vazio_para_none(r[f"tecnico_{prefixo}"])
        return {"clube": r[prefixo], "estado": r[f"{prefixo}_Estado"],
                "gols": int(r[f"{prefixo}_Placar"]),
                "formacao": vazio_para_none(r[f"formacao_{prefixo}"]),
                "tecnico_id": ids_tec.get(tecnico),
                "estatisticas": estat_por.get((pid, r[prefixo]))}

    mandante, visitante = lado("mandante"), lado("visitante")
    if mandante["tecnico_id"] is None or visitante["tecnico_id"] is None:
        problemas.append("tecnico_ausente")
        log["P5_tecnico_ausente"] += 1

    # P2: vencedor "-" = empate; e confere vencedor contra o placar (P10)
    vencedor = None if r["vencedor"] == "-" else r["vencedor"]
    if vencedor is None:
        log["P2_vencedor_traco_empate"] += 1
    gm, gv = mandante["gols"], visitante["gols"]
    resultado = "mandante" if gm > gv else "visitante" if gv > gm else "empate"
    esperado = {"mandante": r["mandante"], "visitante": r["visitante"], "empate": None}[resultado]
    if vencedor != esperado:
        problemas.append("vencedor_inconsistente_com_placar")
        log["P10_vencedor_inconsistente"] += 1
        vencedor = esperado  # o placar é a fonte da verdade

    gols = gols_por.get(pid, [])
    if gols and len(gols) != gm + gv:
        problemas.append("gols_detalhados_diferem_do_placar")
        log["P10_gols_detalhados_diferem_do_placar"] += 1

    partidas.append({
        "_id": int(pid),  # mantém o ID original do CSV (rastreabilidade)
        "temporada": temp,
        "rodada": int(r["rodata"]),  # P1
        "data": data,
        "arena": arena,
        "mandante": mandante,
        "visitante": visitante,
        "vencedor": vencedor,
        "resultado": resultado,
        "gols": gols,
        "cartoes": cartoes_por.get(pid, []),
        "problemas_qualidade": problemas,
    })

res = db.partidas.insert_many(partidas)
log["partidas_carregadas"] = len(res.inserted_ids)
log["gols_embutidos"] = sum(len(p["gols"]) for p in partidas)
log["cartoes_embutidos"] = sum(len(p["cartoes"]) for p in partidas)

por_temporada = Counter(p["temporada"] for p in partidas)
log["P11_temporadas_com_partida_faltando"] = sum(
    1 for t, n in por_temporada.items() if n not in (380, 462, 552))  # 2016: Chapecoense x Atlético-MG

print("Relatório de carga:")
for k, v in sorted(log.items()):
    print(f"  {k:40s} {v:>8,}")
print(f"  {'tecnicos':40s} {db.tecnicos.count_documents({}):>8,}")
print("  partidas por temporada:", dict(sorted(por_temporada.items())))

with open(os.path.join(RESULTS_DIR, "relatorio_carga.json"), "w", encoding="utf-8") as f:
    json.dump(dict(log), f, indent=2, ensure_ascii=False)
