from datetime import datetime

from config import get_db

db = get_db()

# Create
novo = db.partidas.insert_one({
    "_id": 999999, "temporada": 2025, "rodada": 1, "data": datetime(2025, 3, 29, 16, 0),
    "mandante": {"clube": "Clube Teste A", "gols": 0},
    "visitante": {"clube": "Clube Teste B", "gols": 0},
    "vencedor": None, "resultado": "empate", "gols": [], "cartoes": []})
print("Inserido com _id:", novo.inserted_id)

# Read: find() devolve um cursor; os documentos só vêm quando você percorre
cursor = db.partidas.find({"mandante.clube": "Flamengo", "mandante.gols": {"$gte": 5}},
                          {"_id": 0, "temporada": 1, "visitante.clube": 1,
                           "mandante.gols": 1, "visitante.gols": 1}
                          ).sort("mandante.gols", -1).limit(3)
for partida in cursor:
    print(partida)

# Update: corrige o placar e registra o gol na lista embutida
r = db.partidas.update_one({"_id": novo.inserted_id},
                           {"$set": {"mandante.gols": 1, "vencedor": "Clube Teste A", "resultado": "mandante"},
                            "$push": {"gols": {"clube": "Clube Teste A", "atleta": "Jogador Teste",
                                               "minuto": 90, "acrescimo": 2, "tipo": "normal"},
                                      "problemas_qualidade": "registro_de_teste"}})
print("Atualizados:", r.modified_count)
print(db.partidas.find_one({"_id": novo.inserted_id},
                           {"_id": 0, "mandante": 1, "vencedor": 1, "gols": 1, "problemas_qualidade": 1}))

# Delete (rode para limpar o registro de teste antes de questoes.py)
r = db.partidas.delete_one({"_id": novo.inserted_id})
print("Removidos:", r.deleted_count)
