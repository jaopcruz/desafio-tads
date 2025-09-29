# config.py
import os

UPSTREAM_CLIENT_ID = os.environ.get(
    "UPSTREAM_CLIENT_ID", 
    "DEV_TEST_CLIENT_ID" # <--- Defina aqui o seu valor default
)

# URL do serviço externo que o Adapter irá chamar
UPSTREAM_URL = "https://score.hsborges.dev/api/score/"

# Limites e resiliência
RATE_LIMIT_SECONDS = 1.0       # Cadência máxima permitida pelo serviço externo (1 req/s)
PENALTY_ADDITION = 2.0         # Tempo extra de espera quando uma penalidade é detectada (RNF2)
QUEUE_TIMEOUT_SECONDS = 15.0   # Tempo máximo de espera na fila antes de dar timeout (RNF4)
CACHE_TTL_SECONDS = 60         # Tempo de vida dos resultados no cache (Missão 3)