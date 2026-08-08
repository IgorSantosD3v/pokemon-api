from celery_app import celery_app


@celery_app.task(name="calcular_dano")
def calcular_dano(ataque: int, defesa: int, poder_movimento: int) -> dict:
    """
    Fórmula simplificada de dano inspirada nos jogos principais da franquia,
    fixando o nível do atacante em 50 para simplificar o cálculo.
    """
    nivel = 50
    dano = (((2 * nivel / 5 + 2) * poder_movimento * (ataque / defesa)) / 50) + 2
    return {"dano_estimado": round(dano, 2)}


@celery_app.task(name="calcular_experiencia")
def calcular_experiencia(nivel_atual: int, nivel_alvo: int) -> dict:
    """Calcula a experiência necessária usando a curva de crescimento 'medium fast' (n^3)."""
    if nivel_alvo <= nivel_atual:
        return {"erro": "nivel_alvo deve ser maior que nivel_atual"}

    xp_atual = nivel_atual**3
    xp_alvo = nivel_alvo**3
    return {"xp_necessaria": xp_alvo - xp_atual}
