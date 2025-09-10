# Proxy Interno Resiliente

Serviço proxy desenvolvido em **FastAPI + asyncio + aiohttp**, projetado para consumir a API pública `score.hsborges.dev` respeitando o limite de **1 requisição por segundo**, mesmo sob rajadas internas.

---

## ✨ Funcionalidades
- **Rate limiting interno**: máximo 1 req/s para o upstream.  
- **Fila com backpressure**: FIFO, prioridade ou TTL configuráveis.  
- **Circuit Breaker**: abre em caso de falhas/timeout, retorna fallback/cache.  
- **Fallback/Cache**: respostas recentes armazenadas em memória.  
- **Observabilidade**: métricas Prometheus + logs estruturados em JSON.  
- **Configuração via variáveis de ambiente**.  

---

## 📦 Instalação

```bash
git clone <repo_url>
cd proxy-resiliente
python -m venv .venv
source .venv/bin/activate
pip install -r requirements.txt
