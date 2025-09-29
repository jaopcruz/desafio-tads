import time
import httpx
from typing import Dict, Any
from models import RequestCommand
from config import UPSTREAM_URL

class PenaltyException(Exception):
    """Exceção levantada quando uma penalidade de rate limit é detectada no upstream."""
    pass

class CircuitBreaker:
    OPEN = "OPEN"
    CLOSED = "CLOSED"
    HALF_OPEN = "HALF_OPEN"

    def __init__(self, failure_threshold: int = 3, retry_timeout: int = 10):
        self.state = self.CLOSED
        self.failure_count = 0
        self.last_failure_time = 0.0
        self.failure_threshold = failure_threshold
        self.retry_timeout = retry_timeout

    def record_success(self):
        if self.state != self.CLOSED:
            print("🟢 [CB] Sucesso! Fechando circuito.")
        self.state = self.CLOSED
        self.failure_count = 0

    def record_failure(self):
        self.failure_count += 1
        print(f"🔴 [CB] Falha registrada. Contador: {self.failure_count}/{self.failure_threshold}")
        if self.failure_count >= self.failure_threshold:
            self.state = self.OPEN
            self.last_failure_time = time.time()
            print(f"❌ [CB] Abrindo circuito por {self.retry_timeout}s.")

    def check_state(self):
        if self.state == self.OPEN and time.time() > self.last_failure_time + self.retry_timeout:
            self.state = self.HALF_OPEN
            print("⚠️ [CB] Transição para HALF-OPEN (teste).")
        return self.state

SCORE_CIRCUIT = CircuitBreaker(failure_threshold=3, retry_timeout=10)

class UpstreamAdapter:
    def __init__(self, url: str):
        self.url = url
        # Aumentei o timeout para dar tempo da penalidade de +2s ocorrer e o CB agir, se for o caso.
        self.client = httpx.AsyncClient(timeout=10.0) 

    async def get_score(self, command: RequestCommand) -> Dict[str, Any]:
        state = SCORE_CIRCUIT.check_state()
        if state == CircuitBreaker.OPEN:
            raise Exception("Circuit Breaker Aberto: serviço externo offline.")
        is_half_open = (state == CircuitBreaker.HALF_OPEN)

        # 1. Parâmetros da Requisição (APENAS CPF)
        params = {"cpf": command.parameters["cpf"]}
        
        # 2. Cabeçalhos: Deixamos vazio, já que não há autenticação obrigatória
        headers = {} 

        try:
            # Envia a requisição sem o client ID secreto
            response = await self.client.get(
                self.url, 
                params=params,
                headers=headers # Sem cabeçalho de Client ID
            )
            response.raise_for_status()


            SCORE_CIRCUIT.record_success()
            if is_half_open:
                print("✅ [CB] Teste HALF-OPEN bem-sucedido. Fechando circuito.")

            return response.json()

        except httpx.TimeoutException:
            SCORE_CIRCUIT.record_failure()
            raise Exception("Timeout na chamada ao serviço externo.")

        except httpx.HTTPStatusError as e:
            # Se o provedor retornar 429 (Too Many Requests) ou similar,
            # tratamos como penalidade para o Controle Adaptativo (RNF2)
            if e.response.status_code == 429:
                # Não é um erro que deva abrir o Circuit Breaker, mas sim ajustar a cadência
                raise PenaltyException(f"Erro de penalidade: Status {e.response.status_code}") from e
                
            if 500 <= e.response.status_code < 600:
                SCORE_CIRCUIT.record_failure()
            raise Exception(f"Erro na requisição: Status {e.response.status_code}") from e

        except Exception as e:
            SCORE_CIRCUIT.record_failure()
            raise Exception(f"Erro de conexão inesperado: {e}")

# Instância global do adapter
UPSTREAM_ADAPTER = UpstreamAdapter(UPSTREAM_URL)