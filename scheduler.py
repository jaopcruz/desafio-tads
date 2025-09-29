# scheduler.py
import asyncio
import time
from models import RequestCommand
from cache_service import PROXY_CACHE
from config import RATE_LIMIT_SECONDS, PENALTY_ADDITION
from upstream_adapter import UPSTREAM_ADAPTER, PenaltyException # Importe a exceção

# Variáveis de estado globais para controle adaptativo (RNF2)
current_rate_limit = RATE_LIMIT_SECONDS # Cadência atual (começa em 1.0)
last_success_count = 0 # Contador para monitorar estabilidade e tentar reduzir a cadência

async def scheduler_worker(request_queue: asyncio.Queue):
    global current_rate_limit, last_success_count
    
    last_request_time = 0.0 # Marca o tempo da última chamada bem-sucedida ao upstream
    
    while True:
        # 1. Aplicar a Cadência Atual (Rate Limiter)
        time_since_last_req = time.time() - last_request_time
        time_to_wait = current_rate_limit - time_since_last_req
        
        if time_to_wait > 0:
            print(f"⏳ Aguardando {time_to_wait:.2f}s para respeitar a cadência de {current_rate_limit:.2f}s.")
            await asyncio.sleep(time_to_wait) 

        # 2. Consumir e Processar
        # Se a fila estiver vazia, espera até receber um novo comando
        command: RequestCommand = await request_queue.get()
        start_time = time.time()
        # last_request_time é atualizado após a espera e antes da chamada ao upstream
        last_request_time = start_time 
        
        print(f"➡️ [{command.request_id}] Processando Command. Fila restante: {request_queue.qsize()}")
        
        try:
            result = await UPSTREAM_ADAPTER.get_score(command) 
            
            # Cache e Resposta de Sucesso
            PROXY_CACHE.set(command.parameters, result)
            final_response = {"source": "upstream", "data": result}
            command.response_future.set_result(final_response)
            
            # Lógica de Sucesso e Tentativa de Redução de Cadência
            last_success_count += 1
            # Se a cadência atual for maior que a base (1.0s) e tivermos 5+ sucessos seguidos, 
            # tentamos reduzir a cadência para o valor ideal (RNF3)
            if current_rate_limit > RATE_LIMIT_SECONDS and last_success_count >= 5: 
                current_rate_limit = max(RATE_LIMIT_SECONDS, current_rate_limit - 0.1) 
                last_success_count = 0
                print(f"📉 Estabilidade. Reduzindo cadência para {current_rate_limit:.2f}s.")


        except PenaltyException as e:
            # Captura a penalidade e ajusta a cadência (RNF2)
            current_rate_limit += PENALTY_ADDITION
            last_success_count = 0
            command.response_future.set_result({
                "error": "Upstream Service Penalizado",
                "message": f"Penalidade detectada. Cadência ajustada para {current_rate_limit:.2f}s. Tente novamente.",
                "source": "proxy_adaptive_control"
            })
            print(f"⚠️ Penalidade detectada. AUMENTANDO cadência para {current_rate_limit:.2f}s.")
            
        except Exception as e:
            # Trata outros erros (Timeout, Circuit Breaker Aberto)
            last_success_count = 0 
            command.response_future.set_result({
                "error": "Upstream Service Error",
                "message": str(e),
                "source": "proxy_resilience"
            })
            
        finally:
            request_queue.task_done()
            print(f"✅ [{command.request_id}] Concluído em {time.time() - start_time:.2f}s")