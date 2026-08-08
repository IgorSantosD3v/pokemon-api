import asyncio
import logging
import logging.config
import os
from datetime import datetime, timezone
from typing import List, Optional

import httpx
import yaml
from elasticsearch import Elasticsearch
from fastapi import Depends, FastAPI, HTTPException, Query, status
from fastapi.security import HTTPBasic, HTTPBasicCredentials
from pydantic import BaseModel, ConfigDict, Field
from sqlalchemy import Column, Integer, String, create_engine
from sqlalchemy.orm import Session, declarative_base, sessionmaker

from celery_app import celery_app
from kafka_producer import enviar_evento_pokemon
from tasks import calcular_dano, calcular_experiencia

# ---------------------------------------------------------------------------
# Configuração
# ---------------------------------------------------------------------------
NOME_REPOSITORIO = "pokemon-api"
URL_REPOSITORIO = "https://github.com/IgorSantosD3v/pokemon-api"

DATABASE_URL = os.getenv("DATABASE_URL", "sqlite:///./pokemons.db")
MEU_USUARIO = os.getenv("MEU_USUARIO", "admin")
MINHA_SENHA = os.getenv("MINHA_SENHA", "admin")
ELASTICSEARCH_URL = os.getenv("ELASTICSEARCH_URL", "http://localhost:9200")
ELASTICSEARCH_INDEX = os.getenv("ELASTICSEARCH_INDEX", "pokemons-logs")

# ---------------------------------------------------------------------------
# Logging
# ---------------------------------------------------------------------------
if os.path.exists("logging_config.yaml"):
    with open("logging_config.yaml", "r", encoding="utf-8") as f:
        logging.config.dictConfig(yaml.safe_load(f))
else:
    logging.basicConfig(level=logging.INFO)

logger = logging.getLogger("pokemon_api")

# ---------------------------------------------------------------------------
# Banco de dados
# ---------------------------------------------------------------------------
connect_args = {"check_same_thread": False} if DATABASE_URL.startswith("sqlite") else {}
engine = create_engine(DATABASE_URL, connect_args=connect_args)
SessionLocal = sessionmaker(autocommit=False, autoflush=False, bind=engine)
Base = declarative_base()


class PokemonDB(Base):
    __tablename__ = "pokemons"

    id_pokemon = Column(Integer, primary_key=True, index=True, autoincrement=True)
    nome_pokemon = Column(String, nullable=False, index=True)
    tipo1_pokemon = Column(String, nullable=False)
    tipo2_pokemon = Column(String, nullable=True)
    geracao_pokemon = Column(Integer, nullable=False)
    hp_pokemon = Column(Integer, nullable=False)
    ataque_pokemon = Column(Integer, nullable=False)
    defesa_pokemon = Column(Integer, nullable=False)
    velocidade_pokemon = Column(Integer, nullable=False)


Base.metadata.create_all(bind=engine)


def get_db():
    db = SessionLocal()
    try:
        yield db
    finally:
        db.close()


# ---------------------------------------------------------------------------
# Seed inicial — popula o banco com Pokémons reais da Geração 1 na primeira
# subida da aplicação, para facilitar testes e demonstração da API.
# ---------------------------------------------------------------------------
POKEMONS_SEED = [
    {"nome_pokemon": "Bulbasaur", "tipo1_pokemon": "Grama", "tipo2_pokemon": "Veneno", "geracao_pokemon": 1, "hp_pokemon": 45, "ataque_pokemon": 49, "defesa_pokemon": 49, "velocidade_pokemon": 45},
    {"nome_pokemon": "Charmander", "tipo1_pokemon": "Fogo", "tipo2_pokemon": None, "geracao_pokemon": 1, "hp_pokemon": 39, "ataque_pokemon": 52, "defesa_pokemon": 43, "velocidade_pokemon": 65},
    {"nome_pokemon": "Squirtle", "tipo1_pokemon": "Água", "tipo2_pokemon": None, "geracao_pokemon": 1, "hp_pokemon": 44, "ataque_pokemon": 48, "defesa_pokemon": 65, "velocidade_pokemon": 43},
    {"nome_pokemon": "Pikachu", "tipo1_pokemon": "Elétrico", "tipo2_pokemon": None, "geracao_pokemon": 1, "hp_pokemon": 35, "ataque_pokemon": 55, "defesa_pokemon": 40, "velocidade_pokemon": 90},
    {"nome_pokemon": "Charizard", "tipo1_pokemon": "Fogo", "tipo2_pokemon": "Voador", "geracao_pokemon": 1, "hp_pokemon": 78, "ataque_pokemon": 84, "defesa_pokemon": 78, "velocidade_pokemon": 100},
    {"nome_pokemon": "Gyarados", "tipo1_pokemon": "Água", "tipo2_pokemon": "Voador", "geracao_pokemon": 1, "hp_pokemon": 95, "ataque_pokemon": 125, "defesa_pokemon": 79, "velocidade_pokemon": 81},
    {"nome_pokemon": "Snorlax", "tipo1_pokemon": "Normal", "tipo2_pokemon": None, "geracao_pokemon": 1, "hp_pokemon": 160, "ataque_pokemon": 110, "defesa_pokemon": 65, "velocidade_pokemon": 30},
    {"nome_pokemon": "Mewtwo", "tipo1_pokemon": "Psíquico", "tipo2_pokemon": None, "geracao_pokemon": 1, "hp_pokemon": 106, "ataque_pokemon": 110, "defesa_pokemon": 90, "velocidade_pokemon": 130},
    {"nome_pokemon": "Gengar", "tipo1_pokemon": "Fantasma", "tipo2_pokemon": "Veneno", "geracao_pokemon": 1, "hp_pokemon": 60, "ataque_pokemon": 65, "defesa_pokemon": 60, "velocidade_pokemon": 110},
    {"nome_pokemon": "Dragonite", "tipo1_pokemon": "Dragão", "tipo2_pokemon": "Voador", "geracao_pokemon": 1, "hp_pokemon": 91, "ataque_pokemon": 134, "defesa_pokemon": 95, "velocidade_pokemon": 80},
]


def popular_banco_inicial() -> None:
    db = SessionLocal()
    try:
        if db.query(PokemonDB).count() > 0:
            return
        db.bulk_insert_mappings(PokemonDB, POKEMONS_SEED)
        db.commit()
        logger.info(f"Seed inicial aplicado: {len(POKEMONS_SEED)} pokémons cadastrados")
    finally:
        db.close()


popular_banco_inicial()

# ---------------------------------------------------------------------------
# Elasticsearch
# ---------------------------------------------------------------------------
es_client = Elasticsearch(ELASTICSEARCH_URL)


def registrar_log_es(acao: str, detalhes: dict) -> None:
    try:
        es_client.index(
            index=ELASTICSEARCH_INDEX,
            document={
                "acao": acao,
                "detalhes": detalhes,
                "timestamp": datetime.now(timezone.utc).isoformat(),
            },
        )
    except Exception as exc:  # Elasticsearch fora do ar não deve derrubar a API
        logger.warning(f"Falha ao enviar log para o Elasticsearch: {exc}")


def publicar_evento_kafka(tipo_evento: str, dados: dict) -> None:
    try:
        enviar_evento_pokemon(tipo_evento, dados)
    except Exception as exc:  # Kafka fora do ar não deve derrubar a API
        logger.warning(f"Falha ao publicar evento no Kafka: {exc}")


def enfileirar_tarefa_celery(tarefa, *args) -> dict:
    """Enfileira uma tarefa Celery sem derrubar a API caso o broker esteja indisponível."""
    try:
        task = tarefa.delay(*args)
        return {"task_id": task.id, "status": "enfileirado"}
    except Exception as exc:  # Redis/Celery fora do ar não deve derrubar a API
        logger.warning(f"Falha ao enfileirar tarefa Celery: {exc}")
        return {"task_id": None, "status": "falha_ao_enfileirar"}


# ---------------------------------------------------------------------------
# Schemas (Pydantic)
# ---------------------------------------------------------------------------
class PokemonBase(BaseModel):
    nome_pokemon: str = Field(..., min_length=1, examples=["Pikachu"])
    tipo1_pokemon: str = Field(..., min_length=1, examples=["Elétrico"])
    tipo2_pokemon: Optional[str] = Field(None, examples=[None])
    geracao_pokemon: int = Field(..., ge=1, le=9, examples=[1])
    hp_pokemon: int = Field(..., ge=1, examples=[35])
    ataque_pokemon: int = Field(..., ge=1, examples=[55])
    defesa_pokemon: int = Field(..., ge=1, examples=[40])
    velocidade_pokemon: int = Field(..., ge=1, examples=[90])


class PokemonCreate(PokemonBase):
    pass


class PokemonUpdate(PokemonBase):
    pass


class PokemonOut(PokemonBase):
    id_pokemon: int

    model_config = ConfigDict(from_attributes=True)


class PokemonPaginado(BaseModel):
    total: int
    page: int
    limit: int
    resultados: List[PokemonOut]


# ---------------------------------------------------------------------------
# Autenticação HTTP Basic
# ---------------------------------------------------------------------------
security = HTTPBasic()


def verificar_credenciais(credentials: HTTPBasicCredentials = Depends(security)) -> str:
    usuario_correto = credentials.username == MEU_USUARIO
    senha_correta = credentials.password == MINHA_SENHA
    if not (usuario_correto and senha_correta):
        raise HTTPException(
            status_code=status.HTTP_401_UNAUTHORIZED,
            detail="Credenciais inválidas",
            headers={"WWW-Authenticate": "Basic"},
        )
    return credentials.username


def buscar_pokemon_ou_404(id_pokemon: int, db: Session) -> PokemonDB:
    pokemon_db = db.query(PokemonDB).filter(PokemonDB.id_pokemon == id_pokemon).first()
    if not pokemon_db:
        raise HTTPException(status_code=404, detail="Pokémon não encontrado")
    return pokemon_db


# ---------------------------------------------------------------------------
# App
# ---------------------------------------------------------------------------
app = FastAPI(
    title="Pokémon API",
    description=(
        "API REST para gerenciamento de Pokémons, construída com FastAPI, Celery, "
        "Kafka e stack ELK para observabilidade."
    ),
    version="1.0.0",
    contact={"name": NOME_REPOSITORIO, "url": URL_REPOSITORIO},
)


@app.get("/", tags=["Health"])
def health_check():
    return {"status": "ok", "service": NOME_REPOSITORIO, "repositorio": URL_REPOSITORIO}


@app.get("/chamadas-externas", tags=["Demo"])
async def chamadas_externas():
    """Demonstra concorrência assíncrona buscando 3 Pokémons na PokeAPI simultaneamente."""
    ids = [1, 4, 7]  # Bulbasaur, Charmander, Squirtle

    async def buscar_pokemon_externo(client: httpx.AsyncClient, pokemon_id: int):
        resp = await client.get(f"https://pokeapi.co/api/v2/pokemon/{pokemon_id}")
        resp.raise_for_status()
        data = resp.json()
        return {
            "id": data["id"],
            "nome": data["name"],
            "tipos": [t["type"]["name"] for t in data["types"]],
        }

    async with httpx.AsyncClient(timeout=10) as client:
        resultados = await asyncio.gather(*(buscar_pokemon_externo(client, i) for i in ids))

    return {"chamadas_concorrentes": len(ids), "resultados": resultados}


# ---------------------------------------------------------------------------
# Tarefas em segundo plano (Celery)
# ---------------------------------------------------------------------------
@app.post("/calcular/dano", tags=["Tarefas"])
def enfileirar_dano(ataque: int, defesa: int, poder_movimento: int):
    return enfileirar_tarefa_celery(calcular_dano, ataque, defesa, poder_movimento)


@app.post("/calcular/experiencia", tags=["Tarefas"])
def enfileirar_experiencia(nivel_atual: int, nivel_alvo: int):
    return enfileirar_tarefa_celery(calcular_experiencia, nivel_atual, nivel_alvo)


@app.get("/tarefas/recentes", tags=["Tarefas"])
def tarefas_recentes():
    inspecionar = celery_app.control.inspect()
    ativas = inspecionar.active() or {}
    tarefas = [
        {"worker": worker, "task_id": t["id"], "nome": t["name"]}
        for worker, lista in ativas.items()
        for t in lista
    ]
    return {"tarefas_ativas": tarefas}


@app.post("/pokemons/{id_atacante}/atacar/{id_defensor}", tags=["Tarefas"])
def atacar_pokemon(
    id_atacante: int,
    id_defensor: int,
    poder_movimento: int = Query(..., ge=1, examples=[90]),
    db: Session = Depends(get_db),
):
    """Calcula o dano de um ataque usando os stats reais de dois pokémons cadastrados."""
    atacante = buscar_pokemon_ou_404(id_atacante, db)
    defensor = buscar_pokemon_ou_404(id_defensor, db)

    resultado = enfileirar_tarefa_celery(
        calcular_dano, atacante.ataque_pokemon, defensor.defesa_pokemon, poder_movimento
    )
    return {
        **resultado,
        "atacante": atacante.nome_pokemon,
        "defensor": defensor.nome_pokemon,
    }


# ---------------------------------------------------------------------------
# CRUD de Pokémons
# ---------------------------------------------------------------------------
@app.get("/pokemons", response_model=PokemonPaginado, tags=["Pokémons"])
def listar_pokemons(
    page: int = Query(1, ge=1),
    limit: int = Query(10, ge=1, le=100),
    db: Session = Depends(get_db),
    usuario: str = Depends(verificar_credenciais),
):
    total = db.query(PokemonDB).count()
    resultados = db.query(PokemonDB).offset((page - 1) * limit).limit(limit).all()
    return PokemonPaginado(total=total, page=page, limit=limit, resultados=resultados)


@app.get("/pokemons/{id_pokemon}", response_model=PokemonOut, tags=["Pokémons"])
def obter_pokemon(
    id_pokemon: int,
    db: Session = Depends(get_db),
    usuario: str = Depends(verificar_credenciais),
):
    return buscar_pokemon_ou_404(id_pokemon, db)


@app.post(
    "/adiciona",
    response_model=PokemonOut,
    status_code=status.HTTP_201_CREATED,
    tags=["Pokémons"],
)
def adicionar_pokemon(
    pokemon: PokemonCreate,
    db: Session = Depends(get_db),
    usuario: str = Depends(verificar_credenciais),
):
    novo_pokemon = PokemonDB(**pokemon.model_dump())
    db.add(novo_pokemon)
    db.commit()
    db.refresh(novo_pokemon)

    logger.info(f"Pokémon adicionado: {novo_pokemon.nome_pokemon}")
    registrar_log_es(
        "adicionar_pokemon", {"id": novo_pokemon.id_pokemon, "nome": novo_pokemon.nome_pokemon}
    )
    publicar_evento_kafka(
        "pokemon_criado", {"id": novo_pokemon.id_pokemon, "nome": novo_pokemon.nome_pokemon}
    )

    return novo_pokemon


@app.put("/atualiza/{id_pokemon}", response_model=PokemonOut, tags=["Pokémons"])
def atualizar_pokemon(
    id_pokemon: int,
    pokemon: PokemonUpdate,
    db: Session = Depends(get_db),
    usuario: str = Depends(verificar_credenciais),
):
    pokemon_db = buscar_pokemon_ou_404(id_pokemon, db)

    for campo, valor in pokemon.model_dump().items():
        setattr(pokemon_db, campo, valor)

    db.commit()
    db.refresh(pokemon_db)

    logger.info(f"Pokémon atualizado: {pokemon_db.nome_pokemon}")
    registrar_log_es(
        "atualizar_pokemon", {"id": pokemon_db.id_pokemon, "nome": pokemon_db.nome_pokemon}
    )
    publicar_evento_kafka(
        "pokemon_atualizado", {"id": pokemon_db.id_pokemon, "nome": pokemon_db.nome_pokemon}
    )

    return pokemon_db


@app.delete("/deletar/{id_pokemon}", tags=["Pokémons"])
def deletar_pokemon(
    id_pokemon: int,
    db: Session = Depends(get_db),
    usuario: str = Depends(verificar_credenciais),
):
    pokemon_db = buscar_pokemon_ou_404(id_pokemon, db)

    nome = pokemon_db.nome_pokemon
    db.delete(pokemon_db)
    db.commit()

    logger.info(f"Pokémon removido: {nome}")
    registrar_log_es("deletar_pokemon", {"id": id_pokemon, "nome": nome})
    publicar_evento_kafka("pokemon_removido", {"id": id_pokemon, "nome": nome})

    return {"mensagem": f"Pokémon '{nome}' removido com sucesso"}
