# 🚀 Proxy Interno com Resiliência e Rate Limiting

Serviço proxy para consumir a API [score.hsborges.dev](https://score.hsborges.dev) com:

- **Rate limit:** 1 req/s  
- **Resiliência:** fila assíncrona, cache, circuit breaker  
- **Abstração:** clientes internos não precisam lidar com credenciais externas  

---

## ⚡ Começando

### 1️⃣ Preparar Ambiente Virtual

| SO | Criar venv | Ativar venv |
|----|------------|-------------|
| Linux/macOS | `python3 -m venv venv` | `source venv/bin/activate` |
| Windows | `python -m venv venv` | `venv\Scripts\activate` |

---

### 2️⃣ Instalar Dependências

```bash
pip install -r requirements.txt
```

---

### 3️⃣ Configurar Client ID

```bash
export UPSTREAM_CLIENT_ID="SEU_CLIENT_ID_DA_EMPRESA"  
# default: DEV_TEST_CLIENT_ID
```
---

### 4️⃣ Executar

```bash
uvicorn main:app --reload
```

Acesse: [http://127.0.0.1:8000](http://127.0.0.1:8000)

---

## 🛠 Endpoints

#### 1. `/proxy/score` – Principal
- **Descrição:** Consulta score externo, gerenciando fila, cache e rate limit.  
- **Método:** GET  
- **Parâmetros:**  
  - `client_id` (string)  
  - `cpf` (string - apenas números)  
- **Exemplo cURL:**  
```bash
curl "http://127.0.0.1:8000/proxy/score?client_id=ClienteInterno1&cpf=12345678900"
```

---

## 🧩 Arquitetura & Resiliência

### Padrões de Projeto

- **Proxy:** abstrai o cliente e adiciona funcionalidades extras (cache, rate limit)  
- **Adapter:** padroniza comunicação com o upstream  
- **Command:** encapsula requisições na fila assíncrona  
- **Circuit Breaker:** protege contra falhas recorrentes  

### Estratégias de Resiliência

| Requisito | Solução | Status |
|-----------|--------|--------|
| Picos | asyncio.Queue | ✅ |
| Rate Limit | Scheduler com asyncio.sleep | ✅ |
| Ajuste Dinâmico | Captura PenaltyException e aumenta espera | ❌ |
| Caching | CacheService com TTL | ✅ |

### Trade-offs

- **Latência vs Throughput:** fila garante ~1 req/s, mas aumenta espera em picos  
- **Timeout de Fila:** 15s para evitar bloqueios; retorna 503 se sobrecarga  
- **Client ID:** abstraído para proteger credencial, mas falha se upstream exigir ID dinâmico

---

