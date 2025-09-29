# main.py
import asyncio
from fastapi import FastAPI, Query
from asyncio import Future, Queue, wait_for, TimeoutError as AsyncTimeoutError
import uvicorn
import uuid
from models import RequestCommand
from cache_service import PROXY_CACHE
from scheduler import scheduler_worker
from fastapi.responses import JSONResponse
# from upstream_adapter import UPSTREAM_ADAPTER # Não precisa importar se não usar aqui
from config import QUEUE_TIMEOUT_SECONDS

# -------------------------------------------------------------
# 1. Componentes Globais
REQUEST_QUEUE = Queue() # Fila/Buffer interno para lidar com picos [cite: 32]
app = FastAPI(title="Proxy API", description="API de proxy para score", version="1.0")

# -------------------------------------------------------------
# 2. API Gateway

@app.on_event("startup")
async def startup_event():
    # Inicia o scheduler que gerencia a fila e impõe o rate limit [cite: 33]
    asyncio.create_task(scheduler_worker(REQUEST_QUEUE)) 
    print("✅ Scheduler iniciado com sucesso.")

@app.get("/proxy/score")
async def get_score(
    # client_id não é usado no upstream, mas pode ser relevante internamente para logs/métricas
    client_id: str = Query(..., description="Identificador único do cliente"), 
    cpf: str = Query(..., description="CPF do cliente (somente números)")
):
    # RF1: Expor GET /proxy/score que aceita parâmetros [cite: 41]
    parameters = {"client_id": client_id, "cpf": cpf}

    # Verificar cache (Missão 3)
    cached_result = PROXY_CACHE.get(parameters)
    if cached_result:
        return {"source": "cache", "data": cached_result}

    # Criar Command e Future para comunicação assíncrona com o worker
    request_id = str(uuid.uuid4())
    response_future = Future()
    command = RequestCommand(
        parameters=parameters,
        response_future=response_future,
        request_id=request_id
    )

    print(f"[{request_id}] Cache MISS. Enviando Command para a fila. Tamanho: {REQUEST_QUEUE.qsize() + 1}")
    await REQUEST_QUEUE.put(command)

    try:
        # Espera pelo resultado com um timeout (RNF4)
        final_result = await wait_for(response_future, timeout=QUEUE_TIMEOUT_SECONDS) 
        return final_result

    except AsyncTimeoutError:
        # Resposta caso a requisição espere muito tempo na fila (descarte por timeout)
        return JSONResponse(
            status_code=503,
            content={
                "error": "Timeout",
                "message": f"A requisição esperou mais de {QUEUE_TIMEOUT_SECONDS}s na fila. Tente novamente.",
                "source": "proxy_queue"
            }
        )

# -------------------------------------------------------------
# 3. Inicialização
if __name__ == "__main__":
    uvicorn.run("main:app", host="127.0.0.1", port=8000, reload=True)