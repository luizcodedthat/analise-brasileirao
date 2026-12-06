from config import get_db

db = get_db()
for nome in ["partidas", "tecnicos", "classificacao"]:
    db.drop_collection(nome)

db.create_collection("tecnicos", validator={"$jsonSchema": {
    "bsonType": "object", "required": ["nome"],
    "properties": {"nome": {"bsonType": "string", "minLength": 1}}}})

# Lado da partida (mandante ou visitante): mesmo formato para os dois
lado = {
    "bsonType": "object",
    "required": ["clube", "gols"],
    "properties": {
        "clube": {"bsonType": "string", "minLength": 1},
        "estado": {"bsonType": "string", "minLength": 2, "maxLength": 2},
        "gols": {"bsonType": "int", "minimum": 0},
        "formacao": {"bsonType": ["string", "null"]},
        "tecnico_id": {"bsonType": ["objectId", "null"]},
        "estatisticas": {"bsonType": ["object", "null"]},
    },
}

db.create_collection("partidas", validator={"$jsonSchema": {
    "bsonType": "object",
    "required": ["temporada", "rodada", "data", "mandante", "visitante", "resultado"],
    "properties": {
        "temporada": {"bsonType": "int", "minimum": 2003, "maximum": 2030},
        "rodada": {"bsonType": "int", "minimum": 1, "maximum": 46},
        "data": {"bsonType": "date"},
        "mandante": lado,
        "visitante": lado,
        "vencedor": {"bsonType": ["string", "null"]},
        "resultado": {"enum": ["mandante", "visitante", "empate"]},
        "gols": {"bsonType": "array", "items": {
            "bsonType": "object", "required": ["clube", "atleta", "minuto", "tipo"],
            "properties": {
                "minuto": {"bsonType": "int", "minimum": 0, "maximum": 130},
                "acrescimo": {"bsonType": "int", "minimum": 0},
                "tipo": {"enum": ["normal", "penalti", "contra"]}}}},
        "cartoes": {"bsonType": "array", "items": {
            "bsonType": "object", "required": ["clube", "cor", "minuto"],
            "properties": {"cor": {"enum": ["amarelo", "vermelho"]},
                           "minuto": {"bsonType": "int", "minimum": 0, "maximum": 130}}}},
        "problemas_qualidade": {"bsonType": "array", "items": {"bsonType": "string"}},
    },
}}, validationAction="error")

# Prova de que a validação funciona
try:
    db.partidas.insert_one({"temporada": 1990, "rodada": 1})
except Exception as e:
    print("Documento inválido rejeitado:", type(e).__name__)
