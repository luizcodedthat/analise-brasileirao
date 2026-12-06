# Análise do Brasileirão com MongoDB

Carga e análise de 22 temporadas do Campeonato Brasileiro (2003 a 2024) em MongoDB, com
Python e aggregation pipelines. O projeto segue o roteiro da atividade-modelo de filmes:
investigar os dados, criar coleções com validação, limpar e carregar, fazer um CRUD de
exemplo e responder perguntas com pipelines.

Os dados estão em `data/`: 8.785 partidas, 9.861 gols, 20.953 cartões e as estatísticas
de cada clube por partida.

## Começo rápido

```
pip install -r requirements.txt
cd scripts
python 01_criar_colecoes.py
python 02_etl_carga.py
python questoes.py
```

Os scripts esperam um MongoDB 7 ou mais novo em `mongodb://localhost:27017`. Se você não tem
o MongoDB instalado, a seção seguinte mostra como subir um com Docker.

## MongoDB: instalado ou via Docker

Com o MongoDB instalado na máquina, basta o serviço estar rodando. É o modo padrão e não
precisa de configuração.

Sem MongoDB instalado, suba um container a partir da raiz do projeto:

```
docker compose up -d      # sobe o MongoDB 7 em localhost:27017
docker compose down       # para o container; os dados ficam no volume
docker compose down -v    # para o container e apaga os dados
```

Os scripts são os mesmos nos dois casos. Se a porta 27017 já estiver em uso, suba o
container em outra porta e aponte os scripts para ela:

```
# PowerShell
$env:MONGO_PORT="27018"; docker compose up -d
$env:MONGO_URI="mongodb://localhost:27018"

# bash
MONGO_PORT=27018 docker compose up -d
export MONGO_URI=mongodb://localhost:27018
```

Os scripts leem duas variáveis de ambiente: `MONGO_URI` (padrão `mongodb://localhost:27017`)
e `MONGO_DB` (padrão `brasileirao`). Se o banco não responder em 5 segundos, eles param e
explicam o que conferir.

## Scripts

Rode na ordem abaixo, de dentro de `scripts/`.

| Script | O que faz |
|---|---|
| `investigacao.py` | Lê os CSVs e mostra campos vazios, formatos e valores estranhos |
| `01_criar_colecoes.py` | Cria `partidas` e `tecnicos` com validação `$jsonSchema` e testa a rejeição de um documento inválido |
| `02_etl_carga.py` | Limpa e carrega os dados; grava o relatório em `resultados/relatorio_carga.json` |
| `03_consultas.py` | Insere, lê, atualiza e remove uma partida de teste |
| `questoes.py` | Responde as perguntas Q2 a Q7; a Q2 grava a coleção `classificacao` |

## Como os dados ficam no banco

Cada partida é um documento. Mandante e visitante ficam dentro dele, e os gols e cartões
do jogo vão em listas no mesmo documento, porque são poucos e sempre lidos junto com a
partida:

```js
{
  _id: 4607,                      // ID original do CSV
  temporada: 2014, rodada: 1,
  data: ISODate("2014-04-19T18:28:00Z"),
  arena: "Maracanã",
  mandante:  { clube, estado, gols, formacao, tecnico_id, estatisticas },
  visitante: { clube, estado, gols, formacao, tecnico_id, estatisticas },
  vencedor: "Fluminense",         // null em empate
  resultado: "mandante",          // "mandante", "visitante" ou "empate"
  gols:    [ { clube, atleta, minuto, acrescimo, tipo } ],
  cartoes: [ { clube, atleta, num_camisa, posicao, cor, minuto, acrescimo } ],
  problemas_qualidade: [ "..." ]  // correções aplicadas pelo ETL
}
```

Os técnicos ficam na coleção `tecnicos` e as partidas guardam só o `tecnico_id`, como os
diretores no modelo de filmes. A coleção `classificacao` é gerada pela Q2 e tem 450
documentos, um por clube em cada temporada.

## Problemas nos dados e como o ETL trata cada um

| Problema | Ocorrências | Tratamento |
|---|---:|---|
| Coluna `rodata` com erro de digitação | todas | Vira `rodada` |
| Empate gravado como vencedor `-` | 2.322 | `vencedor` null e `resultado: "empate"` |
| Vencedor que contradiz o placar (partida 1114, Brasiliense 0x1 Vasco, com vencedor `-`) | 1 | O placar decide |
| Temporada 2020 terminou em fevereiro de 2021, então o ano da data não é a temporada | 112 | Temporada calculada a partir do início da rodada 1 de cada ano |
| Nome da arena com espaço no início | 5.077 | Espaço removido |
| Técnico ausente (não há técnicos antes de 2014) | 4.614 | null |
| Minuto com acréscimo em texto, como `90+3` | 4.234 | `minuto: 90, acrescimo: 3` |
| Posição vazia ou escrita `Zagueira` nos cartões | 1.198 e 22 | null e `Zagueiro` |
| Estatísticas vazias, zeradas ou com o texto `"None"` | 10.750 linhas | `estatisticas: null` |

Cada correção fica registrada em `problemas_qualidade` no documento da partida.

## Perguntas e respostas

Todas as consultas estão em `scripts/questoes.py`. Gols, cartões e técnicos só existem no
dataset a partir de 2014, por isso Q3, Q4, Q6 e Q7 usam o período 2014-2024:

```python
DESDE_2014 = {"$match": {"temporada": {"$gte": 2014, "$lte": 2024}}}
```

Q2, Q6 e Q7 precisam de uma linha por clube em cada partida. O trecho `POR_CLUBE` transforma
cada partida em dois documentos, um do ponto de vista de cada clube, com gols pró, gols
contra, técnico, os cartões daquele clube e os pontos ganhos no jogo:

```python
def lado(meu, dele):
    return {
        "temporada": "$temporada",
        "clube": f"${meu}.clube",
        "tecnico_id": f"${meu}.tecnico_id",
        "gp": f"${meu}.gols",
        "gc": f"${dele}.gols",
        "cartoes": {"$filter": {"input": "$cartoes", "as": "c",
                                "cond": {"$eq": ["$$c.clube", f"${meu}.clube"]}}},
    }


POR_CLUBE = [
    {"$project": {"lados": [lado("mandante", "visitante"), lado("visitante", "mandante")]}},
    {"$unwind": "$lados"},
    {"$replaceRoot": {"newRoot": "$lados"}},
    {"$addFields": {"pontos": {"$switch": {"branches": [
        {"case": {"$gt": ["$gp", "$gc"]}, "then": 3},
        {"case": {"$eq": ["$gp", "$gc"]}, "then": 1}], "default": 0}}}},
]
```

### Q2. Classificação de cada temporada

A pipeline soma pontos, vitórias, empates, derrotas e gols de cada clube por temporada,
ordena pelos critérios de desempate (pontos, vitórias, saldo, gols pró) e grava o resultado
na coleção `classificacao`. O MongoDB 7 não aceita mais de um critério de ordenação em
`$rank`, então a posição sai de um `$push` já ordenado seguido de `$unwind` com
`includeArrayIndex`.

```python
db.partidas.aggregate(POR_CLUBE + [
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
    {"$sort": {"pontos": -1, "vitorias": -1, "saldo": -1, "gols_pro": -1}},
    {"$group": {"_id": "$_id.temporada", "tabela": {"$push": "$$ROOT"}}},
    {"$unwind": {"path": "$tabela", "includeArrayIndex": "indice"}},
    {"$project": {"_id": 0, "temporada": "$_id", "clube": "$tabela._id.clube",
                  "posicao": {"$add": ["$indice", 1]},
                  "pontos": "$tabela.pontos", "jogos": "$tabela.jogos",
                  "vitorias": "$tabela.vitorias", "empates": "$tabela.empates",
                  "derrotas": "$tabela.derrotas", "gols_pro": "$tabela.gols_pro",
                  "gols_contra": "$tabela.gols_contra", "saldo": "$tabela.saldo"}},
    {"$out": "classificacao"},
])

campeoes = db.classificacao.find({"posicao": 1}).sort("temporada", 1)
```

A coleção `classificacao` ficou com 450 documentos. Os campeões:

| Temporada | Campeão | Pontos | V | E | D |
|---|---|---:|---:|---:|---:|
| 2003 | Cruzeiro | 100 | 31 | 7 | 8 |
| 2004 | Santos | 89 | 27 | 8 | 11 |
| 2005 | Corinthians | 81 | 24 | 9 | 9 |
| 2006 | São Paulo | 78 | 22 | 12 | 4 |
| 2007 | São Paulo | 77 | 23 | 8 | 7 |
| 2008 | São Paulo | 75 | 21 | 12 | 5 |
| 2009 | Flamengo | 67 | 19 | 10 | 9 |
| 2010 | Fluminense | 71 | 20 | 11 | 7 |
| 2011 | Corinthians | 71 | 21 | 8 | 9 |
| 2012 | Fluminense | 77 | 22 | 11 | 5 |
| 2013 | Cruzeiro | 76 | 23 | 7 | 8 |
| 2014 | Cruzeiro | 80 | 24 | 8 | 6 |
| 2015 | Corinthians | 81 | 24 | 9 | 5 |
| 2016 | Palmeiras | 80 | 24 | 8 | 6 |
| 2017 | Corinthians | 72 | 21 | 9 | 8 |
| 2018 | Palmeiras | 80 | 23 | 11 | 4 |
| 2019 | Flamengo | 90 | 28 | 6 | 4 |
| 2020 | Flamengo | 71 | 21 | 8 | 9 |
| 2021 | Atlético-MG | 84 | 26 | 6 | 6 |
| 2022 | Palmeiras | 81 | 23 | 12 | 3 |
| 2023 | Palmeiras | 70 | 20 | 10 | 8 |
| 2024 | Botafogo | 79 | 23 | 10 | 5 |

Para ver a tabela completa de um ano:
`db.classificacao.find({"temporada": 2019}).sort("posicao", 1)`.

### Q3. Maiores artilheiros (2014-2024)

Cada gol vira um documento com `$unwind`. Gols contra ficam de fora, e `$addToSet` junta
os clubes por onde o jogador marcou.

```python
db.partidas.aggregate([
    DESDE_2014,
    {"$unwind": "$gols"},
    {"$match": {"gols.tipo": {"$ne": "contra"}}},
    {"$group": {
        "_id": "$gols.atleta",
        "gols": {"$sum": 1},
        "penaltis": {"$sum": {"$cond": [{"$eq": ["$gols.tipo", "penalti"]}, 1, 0]}},
        "clubes": {"$addToSet": "$gols.clube"},
    }},
    {"$sort": {"gols": -1, "_id": 1}},
    {"$limit": 10},
    {"$set": {"clubes": {"$sortArray": {"input": "$clubes", "sortBy": 1}}}},
])
```

| Jogador | Gols | De pênalti | Clubes |
|---|---:|---:|---|
| Gabriel Barbosa | 101 | 24 | Flamengo, Santos |
| Fred | 81 | 15 | Atlético-MG, Cruzeiro, Fluminense, Goiás, Grêmio, Vitória |
| Diego Souza | 80 | 15 | Botafogo, Grêmio, São Paulo, Sport |
| Luciano da Rocha Neves | 75 | 8 | Corinthians, Fluminense, Grêmio, São Paulo |
| Pedro | 72 | 10 | Flamengo, Fluminense |
| Bruno Henrique | 66 | 2 | Flamengo, Goiás, Santos |
| Eduardo Sasha | 59 | 4 | Atlético-MG, Bragantino, Internacional, Santos |
| Giorgian De Arrascaeta | 59 | 2 | Cruzeiro, Flamengo |
| Eduardo Pereira Rodrigues | 56 | 0 | Grêmio, Palmeiras |
| Gilberto Oliveira Souza Junior | 56 | 10 | Bahia, Cruzeiro, Juventude, São Paulo |

### Q4. Gols por faixa de minuto (2014-2024)

`$bucket` separa os gols em faixas de 15 minutos. Um gol aos 45+2 tem `minuto: 45` e
`acrescimo: 2`, então entra na faixa 31-45 e é contado também como gol nos acréscimos.

```python
db.partidas.aggregate([
    DESDE_2014,
    {"$unwind": "$gols"},
    {"$bucket": {"groupBy": "$gols.minuto", "boundaries": [0, 16, 31, 46, 61, 76, 91],
                 "default": "outros",
                 "output": {"gols": {"$sum": 1},
                            "acrescimos": {"$sum": {"$cond": [{"$gt": ["$gols.acrescimo", 0]}, 1, 0]}}}}},
])
```

| Faixa | Gols | % do total | Nos acréscimos |
|---|---:|---:|---:|
| 0-15 | 1.201 | 12,2% | 0 |
| 16-30 | 1.330 | 13,5% | 0 |
| 31-45 | 1.838 | 18,6% | 343 |
| 46-60 | 1.548 | 15,7% | 0 |
| 61-75 | 1.623 | 16,5% | 0 |
| 76-90 | 2.321 | 23,5% | 682 |

Quase um quarto dos gols sai nos últimos 15 minutos, e 682 deles depois dos 90.

### Q5. Maiores goleadas (2003-2024)

A pipeline calcula a diferença de gols de cada jogo e ordena por diferença, depois por total
de gols e por data. `$dateToString` formata a data no próprio banco.

```python
db.partidas.aggregate([
    {"$addFields": {"diferenca": {"$abs": {"$subtract": ["$mandante.gols", "$visitante.gols"]}},
                    "total": {"$add": ["$mandante.gols", "$visitante.gols"]}}},
    {"$sort": {"diferenca": -1, "total": -1, "data": 1}},
    {"$limit": 10},
    {"$project": {"_id": 0, "rodada": 1, "mandante": 1, "visitante": 1,
                  "dia": {"$dateToString": {"date": "$data", "format": "%d/%m/%Y"}}}},
])
```

| Data | Partida | Rodada |
|---|---|---:|
| 27/04/2003 | Goiás 7 x 0 Juventude | 6 |
| 14/12/2003 | Bahia 0 x 7 Cruzeiro | 46 |
| 28/09/2004 | São Paulo 7 x 0 Paysandu | 33 |
| 27/10/2004 | Fluminense 7 x 1 Juventude | 38 |
| 06/11/2005 | Corinthians 7 x 1 Santos | 37 |
| 17/07/2008 | Figueirense 1 x 7 Grêmio | 14 |
| 22/10/2023 | Internacional 7 x 1 Santos | 28 |
| 07/08/2003 | Flamengo 6 x 0 Bahia | 24 |
| 02/11/2003 | Figueirense 6 x 0 Paysandu | 40 |
| 13/07/2004 | Athletico-PR 6 x 0 Goiás | 15 |

### Q6. Cartões por jogo, por clube (2014-2024, mínimo 100 jogos)

Com uma linha por clube em cada partida, `$size` conta os cartões do clube no jogo e um
`$filter` separa os vermelhos. O `$match` depois do `$group` funciona como o `HAVING` do SQL.

```python
db.partidas.aggregate([DESDE_2014] + POR_CLUBE + [
    {"$group": {
        "_id": "$clube",
        "jogos": {"$sum": 1},
        "cartoes": {"$sum": {"$size": "$cartoes"}},
        "vermelhos": {"$sum": {"$size": {"$filter": {
            "input": "$cartoes", "as": "c", "cond": {"$eq": ["$$c.cor", "vermelho"]}}}}},
    }},
    {"$match": {"jogos": {"$gte": 100}}},
    {"$addFields": {"por_jogo": {"$divide": ["$cartoes", "$jogos"]}}},
    {"$sort": {"por_jogo": -1}},
])
```

| Clube | Jogos | Cartões | Vermelhos | Por jogo |
|---|---:|---:|---:|---:|
| Coritiba | 266 | 766 | 40 | 2,88 |
| Juventude | 114 | 327 | 24 | 2,87 |
| Figueirense | 114 | 324 | 23 | 2,84 |
| Vasco | 266 | 753 | 48 | 2,83 |
| Vitória | 190 | 527 | 28 | 2,77 |
| Internacional | 380 | 1.038 | 56 | 2,73 |
| Ponte Preta | 114 | 308 | 17 | 2,70 |
| Avaí | 152 | 406 | 22 | 2,67 |
| Goiás | 228 | 609 | 27 | 2,67 |
| Ceará | 190 | 504 | 25 | 2,65 |
| Atlético-GO | 190 | 494 | 31 | 2,60 |
| Fluminense | 418 | 1.076 | 65 | 2,57 |
| Bragantino | 190 | 486 | 23 | 2,56 |
| Cruzeiro | 304 | 769 | 39 | 2,53 |
| Botafogo | 342 | 862 | 42 | 2,52 |
| São Paulo | 418 | 1.051 | 51 | 2,51 |
| Santos | 380 | 950 | 52 | 2,50 |
| Fortaleza | 228 | 565 | 33 | 2,48 |
| Palmeiras | 418 | 1.033 | 51 | 2,47 |
| Grêmio | 380 | 933 | 44 | 2,46 |
| Cuiabá | 152 | 373 | 17 | 2,45 |
| Bahia | 304 | 744 | 42 | 2,45 |
| Atlético-MG | 417 | 994 | 44 | 2,38 |
| Athletico-PR | 418 | 977 | 39 | 2,34 |
| Sport | 266 | 611 | 27 | 2,30 |
| Flamengo | 418 | 933 | 49 | 2,23 |
| Chapecoense | 265 | 587 | 22 | 2,22 |
| América-MG | 190 | 418 | 28 | 2,20 |
| Corinthians | 418 | 905 | 39 | 2,17 |

### Q7. Técnicos com melhor aproveitamento (2014-2024, mínimo 100 jogos)

Aproveitamento é a fração dos pontos disputados (3 por jogo) que o técnico ganhou. O
`$lookup` busca o nome em `tecnicos` e fica depois do `$limit`, então junta só 10
documentos.

```python
db.partidas.aggregate([DESDE_2014] + POR_CLUBE + [
    {"$match": {"tecnico_id": {"$ne": None}}},
    {"$group": {"_id": "$tecnico_id", "jogos": {"$sum": 1}, "pontos": {"$sum": "$pontos"},
                "clubes": {"$addToSet": "$clube"}}},
    {"$match": {"jogos": {"$gte": 100}}},
    {"$addFields": {"aproveitamento": {"$divide": ["$pontos", {"$multiply": ["$jogos", 3]}]}}},
    {"$sort": {"aproveitamento": -1}},
    {"$limit": 10},
    {"$lookup": {"from": "tecnicos", "localField": "_id", "foreignField": "_id", "as": "tecnico"}},
    {"$unwind": "$tecnico"},
])
```

| Técnico | Jogos | Aproveitamento | Clubes |
|---|---:|---:|---|
| A. Moreira Ferreira | 152 | 61,2% | Palmeiras |
| L. Scolari | 141 | 59,3% | Athletico-PR, Atlético-MG, Grêmio, Palmeiras |
| A. Stival | 212 | 58,5% | Athletico-PR, Atlético-MG, Corinthians, Palmeiras, Santos, São Paulo |
| Renato Gaúcho | 256 | 54,9% | Flamengo, Grêmio |
| L. Culpi | 141 | 54,8% | Atlético-MG, Fluminense, Santos |
| F. Carille | 102 | 54,2% | Athletico-PR, Corinthians, Santos |
| D. Silvestre Júnior | 203 | 53,9% | Athletico-PR, Ceará, Flamengo, Palmeiras, Santos, São Paulo |
| L. Venker de Menezes | 285 | 52,6% | Bahia, Corinthians, Cruzeiro, Fluminense, Internacional, Palmeiras |
| J. Vojvoda | 151 | 51,9% | Fortaleza |
| J. Mannarino | 127 | 51,4% | Botafogo, Cruzeiro, Flamengo, Fortaleza, Internacional, Vasco |

## Limitações

Gols, cartões, técnicos e formações só aparecem a partir de 2014. As estatísticas de jogo
cobrem praticamente só 2015 a 2023.

A classificação usa apenas os resultados de campo. Punições do tribunal, como a perda de
pontos de Portuguesa e Flamengo em 2013, não estão no dataset, então a parte de baixo de
algumas tabelas pode diferir da oficial.

Jogadores e técnicos são agrupados pelo nome exato do CSV. "Gabriel Barbosa Almeida" (11 gols)
conta separado de "Gabriel Barbosa", e "A. Ferreira" separado de "A. Moreira Ferreira".

A temporada 2016 tem 379 jogos porque Chapecoense x Atlético-MG, da última rodada, não foi
disputado.

Nas tabelas acima os nomes dos clubes estão acentuados para leitura. No banco eles seguem a
grafia do CSV, sem acento (`Sao Paulo`, `Gremio`, `Botafogo-RJ`).
