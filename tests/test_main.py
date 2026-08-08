import os

os.environ["DATABASE_URL"] = "sqlite:///./test_pokemons.db"

import pytest
from fastapi.testclient import TestClient

from main import app

client = TestClient(app)
AUTH = ("admin", "admin")


def test_health_check():
    resp = client.get("/")
    assert resp.status_code == 200
    body = resp.json()
    assert body["status"] == "ok"
    assert body["service"] == "pokemon-api"


def test_listar_pokemons_sem_auth_falha():
    resp = client.get("/pokemons")
    assert resp.status_code == 401


def test_seed_inicial_populado():
    resp = client.get("/pokemons?page=1&limit=100", auth=AUTH)
    assert resp.status_code == 200
    assert resp.json()["total"] >= 10


def test_crud_pokemon():
    payload = {
        "nome_pokemon": "Eevee",
        "tipo1_pokemon": "Normal",
        "tipo2_pokemon": None,
        "geracao_pokemon": 1,
        "hp_pokemon": 55,
        "ataque_pokemon": 55,
        "defesa_pokemon": 50,
        "velocidade_pokemon": 55,
    }
    resp = client.post("/adiciona", json=payload, auth=AUTH)
    assert resp.status_code == 201
    pokemon_id = resp.json()["id_pokemon"]

    resp = client.get(f"/pokemons/{pokemon_id}", auth=AUTH)
    assert resp.status_code == 200
    assert resp.json()["nome_pokemon"] == "Eevee"

    payload_upd = {**payload, "nome_pokemon": "Vaporeon", "tipo1_pokemon": "Água"}
    resp = client.put(f"/atualiza/{pokemon_id}", json=payload_upd, auth=AUTH)
    assert resp.status_code == 200
    assert resp.json()["nome_pokemon"] == "Vaporeon"

    resp = client.delete(f"/deletar/{pokemon_id}", auth=AUTH)
    assert resp.status_code == 200


def test_pokemon_inexistente_retorna_404():
    resp = client.get("/pokemons/99999", auth=AUTH)
    assert resp.status_code == 404

    payload = {
        "nome_pokemon": "X",
        "tipo1_pokemon": "Y",
        "tipo2_pokemon": None,
        "geracao_pokemon": 1,
        "hp_pokemon": 1,
        "ataque_pokemon": 1,
        "defesa_pokemon": 1,
        "velocidade_pokemon": 1,
    }
    resp = client.put("/atualiza/99999", json=payload, auth=AUTH)
    assert resp.status_code == 404


def test_atacar_usa_stats_reais_do_seed():
    resp = client.get("/pokemons?page=1&limit=100", auth=AUTH)
    pokemons = {p["nome_pokemon"]: p["id_pokemon"] for p in resp.json()["resultados"]}

    resp = client.post(
        f"/pokemons/{pokemons['Charizard']}/atacar/{pokemons['Bulbasaur']}?poder_movimento=90"
    )
    assert resp.status_code == 200
    body = resp.json()
    assert body["atacante"] == "Charizard"
    assert body["defensor"] == "Bulbasaur"
    # Sem Redis disponível no ambiente de teste, o enfileiramento falha graciosamente
    assert body["status"] in ("enfileirado", "falha_ao_enfileirar")
