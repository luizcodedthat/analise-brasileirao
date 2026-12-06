import os
import sys

from pymongo import MongoClient
from pymongo.errors import ServerSelectionTimeoutError

# Padrão: MongoDB instalado na máquina, na porta 27017.
# Com Docker (docker compose up -d), o container também responde em localhost:27017;
# se mudar a porta (MONGO_PORT no .env), ajuste MONGO_URI para a mesma porta.
MONGO_URI = os.getenv("MONGO_URI", "mongodb://localhost:27017")
DB_NAME = os.getenv("MONGO_DB", "brasileirao")

BASE_DIR = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
DATA_DIR = os.path.join(BASE_DIR, "data")
RESULTS_DIR = os.path.join(BASE_DIR, "resultados")
os.makedirs(RESULTS_DIR, exist_ok=True)


def get_db():
    client = MongoClient(MONGO_URI, serverSelectionTimeoutMS=5000)
    try:
        client.admin.command("ping")
    except ServerSelectionTimeoutError:
        sys.exit(f"Não consegui conectar ao MongoDB em {MONGO_URI}.\n"
                 "- MongoDB instalado: confira se o serviço está rodando.\n"
                 "- Sem MongoDB instalado: rode 'docker compose up -d' na raiz do projeto.\n"
                 "- Outra porta ou servidor: defina a variável MONGO_URI.")
    return client[DB_NAME]
