"""Respostas das perguntas Q2 a Q7 com aggregation pipelines (dataset do Brasileirão).

Q2. Classificação de cada temporada (materializada na coleção classificacao)
Q3. Maiores artilheiros (2014-2024)
Q4. Gols por faixa de minuto (2014-2024)
Q5. Maiores goleadas (2003-2024)
Q6. Cartões por jogo, por clube (2014-2024, mínimo 100 jogos)
Q7. Técnicos com melhor aproveitamento (2014-2024, mínimo 100 jogos)

Rode de dentro da pasta scripts:  py questoes.py

Por que 2014-2024 em Q3, Q4, Q6 e Q7? Gols, cartões e técnicos só aparecem no
dataset a partir de 2014. Em 2003-2013 essas listas estão vazias.

COMO LER ESTE ARQUIVO
- Um pipeline é uma LISTA de ESTÁGIOS ($match, $group, $sort...). A saída de um
  estágio é a entrada do próximo.
- "$campo" = valor do campo no documento atual; campos embutidos usam ponto:
  "$mandante.gols". Dentro de expressões de $map/$filter, "$$var" é uma variável.
- Cada partida tem DOIS clubes. Várias perguntas precisam de uma linha por clube
  por partida; o bloco POR_CLUBE abaixo faz isso e é reaproveitado (Q2, Q6, Q7).
"""
from config import get_db

db = get_db()


def titulo(texto):
    print("\n" + "=" * 72)
    print(texto)
    print("=" * 72)


DESDE_2014 = {"$match": {"temporada": {"$gte": 2014, "$lte": 2024}}}

# ---------------------------------------------------------------------------
# POR_CLUBE: transforma 1 partida em 2 documentos, um do ponto de vista de cada clube.
#   1. $project monta a lista "lados" com 2 itens (mandante e visitante), cada um com
#      gols pró, gols contra, técnico e os cartões DAQUELE clube ($filter).
#   2. $unwind desmonta a lista: 1 documento por item -> 2 documentos por partida.
#   3. $replaceRoot promove o item para a raiz (fica "$clube" em vez de "$lados.clube").
# ---------------------------------------------------------------------------
def lado(meu, dele):
    return {
        "temporada": "$temporada",
        "clube": f"${meu}.clube",
        "tecnico_id": f"${meu}.tecnico_id",
        "gp": f"${meu}.gols",
        "gc": f"${dele}.gols",
        # $filter mantém só os itens da lista que passam na condição
        "cartoes": {"$filter": {"input": "$cartoes", "as": "c",
                                "cond": {"$eq": ["$$c.clube", f"${meu}.clube"]}}},
    }


POR_CLUBE = [
    {"$project": {"lados": [lado("mandante", "visitante"), lado("visitante", "mandante")]}},
    {"$unwind": "$lados"},
    {"$replaceRoot": {"newRoot": "$lados"}},
    # pontos da partida: 3 vitória, 1 empate, 0 derrota ($switch = if/else if)
    {"$addFields": {"pontos": {"$switch": {"branches": [
        {"case": {"$gt": ["$gp", "$gc"]}, "then": 3},
        {"case": {"$eq": ["$gp", "$gc"]}, "then": 1}], "default": 0}}}},
]

# ===========================================================================
# Q2 — Classificação de cada temporada
# ===========================================================================
titulo("Q2. Classificação de cada temporada")
db.partidas.aggregate(POR_CLUBE + [
    # um grupo por (temporada, clube): _id composto
    {"$group": {
        "_id": {"temporada": "$temporada", "clube": "$clube"},
        "jogos": {"$sum": 1},
        "pontos": {"$sum": "$pontos"},
        "vitorias": {"$sum": {"$cond": [{"$eq": ["$pontos", 3]}, 1, 0]}},
        "empates": {"$sum": {"$cond": [{"$eq": ["$pontos", 1]}, 1, 0]}},
        "derrotas": {"$sum": {"$cond": [{"$eq": ["$pontos", 0]}, 1, 0]}},
        "gols_pro": {"$sum": "$gp"},
        "gols_contra": {"$sum": "$gc"},
    }},
    {"$addFields": {"saldo": {"$subtract": ["$gols_pro", "$gols_contra"]}}},
    # Posição dentro de cada temporada, com os critérios de desempate:
    # pontos, vitórias, saldo, gols pró. ($rank/$documentNumber do $setWindowFields
    # só aceitam UM critério de ordenação, por isso a técnica abaixo.)
    # 1. $sort ordena todos os clubes pelos critérios;
    # 2. $group por temporada com $push monta a tabela JÁ ORDENADA;
    # 3. $unwind com includeArrayIndex devolve 1 doc por clube + o índice (0, 1, 2...).
    {"$sort": {"pontos": -1, "vitorias": -1, "saldo": -1, "gols_pro": -1}},
    {"$group": {"_id": "$_id.temporada", "tabela": {"$push": "$$ROOT"}}},
    {"$unwind": {"path": "$tabela", "includeArrayIndex": "indice"}},
    {"$project": {"_id": 0, "temporada": "$_id", "clube": "$tabela._id.clube",
                  "posicao": {"$add": ["$indice", 1]},
                  "pontos": "$tabela.pontos", "jogos": "$tabela.jogos",
                  "vitorias": "$tabela.vitorias", "empates": "$tabela.empates",
                  "derrotas": "$tabela.derrotas", "gols_pro": "$tabela.gols_pro",
                  "gols_contra": "$tabela.gols_contra", "saldo": "$tabela.saldo"}},
    # $out grava o resultado como coleção (substitui a anterior). Não devolve documentos.
    {"$out": "classificacao"},
])
print(f"Coleção classificacao: {db.classificacao.count_documents({})} documentos\n")
print("Campeões:")
for d in db.classificacao.find({"posicao": 1}).sort("temporada", 1):
    print(f"  {d['temporada']}  {d['clube']:15s} {d['pontos']:3d} pts  "
          f"({d['vitorias']}V {d['empates']}E {d['derrotas']}D)")

# ===========================================================================
# Q3 — Maiores artilheiros (2014-2024)
# ===========================================================================
titulo("Q3. Maiores artilheiros (2014-2024)")
q3 = db.partidas.aggregate([
    DESDE_2014,
    {"$unwind": "$gols"},                          # 1 documento por gol
    {"$match": {"gols.tipo": {"$ne": "contra"}}},  # gol contra não conta para o artilheiro
    {"$group": {
        "_id": "$gols.atleta",
        "gols": {"$sum": 1},
        "penaltis": {"$sum": {"$cond": [{"$eq": ["$gols.tipo", "penalti"]}, 1, 0]}},
        "clubes": {"$addToSet": "$gols.clube"},  # $addToSet = lista sem repetição
    }},
    {"$sort": {"gols": -1, "_id": 1}},
    {"$limit": 10},
    {"$set": {"clubes": {"$sortArray": {"input": "$clubes", "sortBy": 1}}}},
])
for d in q3:
    print(f"  {d['_id']:31s} {d['gols']:4d} gols ({d['penaltis']} de pênalti)  {', '.join(d['clubes'])}")

# ===========================================================================
# Q4 — Gols por faixa de minuto (2014-2024)
# ===========================================================================
titulo("Q4. Gols por faixa de minuto (2014-2024)")
q4 = list(db.partidas.aggregate([
    DESDE_2014,
    {"$unwind": "$gols"},
    # Um gol aos 45+2 tem minuto 45 e acrescimo 2: entra na faixa 31-45.
    # Limite inferior incluído, superior excluído: [0,16) = 0-15 ... [76,91) = 76-90.
    {"$bucket": {"groupBy": "$gols.minuto", "boundaries": [0, 16, 31, 46, 61, 76, 91],
                 "default": "outros",
                 "output": {"gols": {"$sum": 1},
                            "acrescimos": {"$sum": {"$cond": [{"$gt": ["$gols.acrescimo", 0]}, 1, 0]}}}}},
]))
total = sum(d["gols"] for d in q4)
rotulos = {0: "0-15", 16: "16-30", 31: "31-45", 46: "46-60", 61: "61-75", 76: "76-90"}
for d in q4:
    print(f"  {rotulos.get(d['_id'], d['_id']):6s} {d['gols']:6,d} gols  {d['gols'] / total:6.1%}  "
          f"{d['acrescimos']:4d} nos acréscimos")

# ===========================================================================
# Q5 — Maiores goleadas (2003-2024)
# ===========================================================================
titulo("Q5. Maiores goleadas (2003-2024)")
q5 = db.partidas.aggregate([
    {"$addFields": {"diferenca": {"$abs": {"$subtract": ["$mandante.gols", "$visitante.gols"]}},
                    "total": {"$add": ["$mandante.gols", "$visitante.gols"]}}},
    {"$sort": {"diferenca": -1, "total": -1, "data": 1}},
    {"$limit": 10},
    # $dateToString formata a data no próprio banco
    {"$project": {"_id": 0, "rodada": 1, "mandante": 1, "visitante": 1,
                  "dia": {"$dateToString": {"date": "$data", "format": "%d/%m/%Y"}}}},
])
for d in q5:
    placar = f"{d['mandante']['clube']} {d['mandante']['gols']} x {d['visitante']['gols']} {d['visitante']['clube']}"
    print(f"  {d['dia']:20s} {placar:32s} (rodada {d['rodada']})")

# ===========================================================================
# Q6 — Cartões por jogo, por clube (2014-2024, mínimo 100 jogos)
# ===========================================================================
titulo("Q6. Cartões por jogo, por clube (2014-2024, mínimo 100 jogos)")
q6 = db.partidas.aggregate([DESDE_2014] + POR_CLUBE + [
    {"$group": {
        "_id": "$clube",
        "jogos": {"$sum": 1},
        "cartoes": {"$sum": {"$size": "$cartoes"}},  # $size = tamanho da lista
        # conta só os vermelhos: filtra a lista e mede o tamanho
        "vermelhos": {"$sum": {"$size": {"$filter": {
            "input": "$cartoes", "as": "c", "cond": {"$eq": ["$$c.cor", "vermelho"]}}}}},
    }},
    {"$match": {"jogos": {"$gte": 100}}},  # filtro depois do $group = HAVING
    {"$addFields": {"por_jogo": {"$divide": ["$cartoes", "$jogos"]}}},
    {"$sort": {"por_jogo": -1}},
])
print(f"  {'Clube':15s} {'Jogos':>5s} {'Cartões':>8s} {'Vermelhos':>10s} {'Por jogo':>9s}")
for d in q6:
    print(f"  {d['_id']:15s} {d['jogos']:5d} {d['cartoes']:8d} {d['vermelhos']:10d} {d['por_jogo']:9.2f}")

# ===========================================================================
# Q7 — Técnicos com melhor aproveitamento (2014-2024, mínimo 100 jogos)
# Aproveitamento = pontos ganhos / pontos disputados (3 por jogo).
# ===========================================================================
titulo("Q7. Técnicos com melhor aproveitamento (2014-2024, mínimo 100 jogos)")
q7 = db.partidas.aggregate([DESDE_2014] + POR_CLUBE + [
    {"$match": {"tecnico_id": {"$ne": None}}},
    {"$group": {"_id": "$tecnico_id", "jogos": {"$sum": 1}, "pontos": {"$sum": "$pontos"},
                "clubes": {"$addToSet": "$clube"}}},
    {"$match": {"jogos": {"$gte": 100}}},
    {"$addFields": {"aproveitamento": {"$divide": ["$pontos", {"$multiply": ["$jogos", 3]}]}}},
    {"$sort": {"aproveitamento": -1}},
    {"$limit": 10},
    # $lookup DEPOIS do $limit: junta só 10 documentos com a coleção tecnicos
    {"$lookup": {"from": "tecnicos", "localField": "_id", "foreignField": "_id", "as": "tecnico"}},
    {"$unwind": "$tecnico"},
])
for d in q7:
    print(f"  {d['tecnico']['nome']:24s} {d['jogos']:3d} jogos  {d['aproveitamento']:6.1%}  "
          f"{', '.join(sorted(d['clubes']))}")
