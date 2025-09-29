## Como rodar o projeto

1. **Crie e ative um ambiente virtual (venv):**

- **No Windows:**
    ```sh
    python -m venv venv
    venv\Scripts\activate
    ```

- **No Linux/Mac:**
    ```sh
    python3 -m venv venv
    source venv/bin/activate
    ```

2. **Instale as dependências:**
   ```sh
   pip install -r requirements.txt
   ```

3. **Execute a aplicação:**
   ```sh
   uvicorn main:app --reload
   ```

> Certifique-se de estar com o ambiente virtual ativado antes de instalar as dependências e rodar o servidor.

## Decisões de Design e Padrões Utilizados

- **Estrutura em camadas:** O projeto segue uma separação clara entre camadas, como API (rotas), lógica de negócio (services) e acesso a dados (repositories), facilitando manutenção e testes.
- **FastAPI:** Utilizado como framework principal para construção de APIs, aproveitando tipagem estática, validação automática e documentação interativa.
- **Padrão Pydantic:** Modelos de dados são definidos com Pydantic, garantindo validação e serialização/deserialização consistente.
- **Gerenciamento de dependências:** Uso de `requirements.txt` para controle de pacotes e ambientes reprodutíveis.
- **Ambiente virtual:** Recomendação do uso de `venv` para isolar dependências do projeto.
- **Boas práticas REST:** As rotas seguem convenções RESTful, tornando a API intuitiva e padronizada.
- **Organização modular:** Cada funcionalidade é separada em arquivos e pastas específicas, promovendo clareza e escalabilidade.
- **Execução com Uvicorn:** O servidor ASGI Uvicorn é utilizado para rodar a aplicação, aproveitando desempenho assíncrono.

Essas decisões visam garantir código limpo, fácil manutenção, escalabilidade e aderência a padrões modernos de desenvolvimento Python.

