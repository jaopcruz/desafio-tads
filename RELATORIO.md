# Relatório Técnico – Proxy Interno Resiliente

## Contexto
O time foi encarregado de construir um serviço **proxy interno** para consumir a API pública da empresa parceira disponível em [https://score.hsborges.dev/docs](https://score.hsborges.dev/docs).  
A API externa impõe limite rígido de **1 requisição por segundo**. Caso esse limite seja excedido, ocorre **penalidade de +2s de atraso em todas as respostas subsequentes**, impactando a experiência dos clientes internos.

O ambiente interno é ruidoso, com múltiplos serviços internos disparando requisições simultâneas. O proxy deve absorver esse ruído, respeitar o rate limit e expor observabilidade para análise.

---

## Requisitos

### Funcionais
- **RF1**: Expor `GET /proxy/score`, aceitando parâmetros da chamada para o upstream.  
- **RF2**: Expor `GET /metrics` com métricas Prometheus.  
- **RF3**: Expor `GET /health` (liveness/readiness).  

### Não Funcionais
- **RNF1**: Tolerar rajadas internas (e.g. 20 req/s) sem violar 1 req/s externo.  
- **RNF2**: Evitar penalidades recorrentes e se adaptar automaticamente se detectadas.  
- **RNF3**: Throughput sustentado próximo de 1 req/s.  
- **RNF4**: Tempo de espera previsível com fila controlada, TTL e políticas de descarte.  
- **RNF5**: Observabilidade via logs estruturados e métricas auditáveis.  

---

## Arquitetura e Decisões de Projeto

### 1. Fila/Buffer
- Implementada em memória, com suporte a **FIFO**, **prioridade** e **TTL**.  
- Tamanho máximo configurável.  
- Se cheia: aplica política de *shed load* (descarta novos itens ou menos prioritários).  

### 2. Scheduler
- Worker assíncrono garante **máx 1 req/s** ao upstream.  
- Intervalo adaptativo: aumenta temporariamente se detectar penalidade (+2s).  

### 3. Estratégia de Degradação
- **Cache simples in-memory** (TTL configurável).  
- Quando fila cheia, item expirado ou circuito aberto → retorna dado cacheado ou erro amigável.  

### 4. Circuit Breaker
- Abre após limiar de falhas/latência elevada.  
- Durante janela aberta → retorna fallback/cache, sem pressionar o upstream.  

### 5. Observabilidade
- Logs estruturados em JSON.  
- Métricas Prometheus:  
  - Taxa de enfileiramento, tamanho da fila, requisições descartadas.  
  - Latência upstream (histograma).  
  - Penalidades detectadas e evitadas.  
  - Estado do circuito.  

---

## Cenários de Teste (aceitação)

1. **Rajada controlada**  
   - 20 req/s para o proxy.  
   - Esperado: upstream recebe ~1 req/s; penalidades mínimas; fila cresce e estabiliza.  

2. **Penalidade proposital**  
   - Duas chamadas diretas ao upstream → penalidade aplicada.  
   - Mesma carga via proxy → sem penalidade; métrica `penalties_avoided` aumenta.  

3. **Timeout e Circuit Breaker**  
   - Simular API lenta (>3s) ou 5xx.  
   - CB abre após limiar; proxy retorna fallback/cache; CB fecha depois da janela.  

4. **Política de Fila**  
   - Configurar prioridades e TTL.  
   - Esperado: requisições prioritárias passam na frente; TTL expirado é descartado.  

5. **Observabilidade**  
   - Métricas expõem latência p50/p90/p99, taxa de erros, drops por política e penalidades.  

---

## Conclusão
O proxy projetado:  
- **Respeita o limite de 1 req/s** do upstream.  
- **Absorve rajadas internas** com fila e scheduler.  
- **Minimiza penalidades** por meio de adaptação dinâmica.  
- **Fornece fallback e observabilidade**, permitindo operação estável e auditável.  
