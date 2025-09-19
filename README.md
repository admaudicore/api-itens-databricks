# API Guias Databricks

API de alta performance para consultar itens de guias médicas com cache inteligente e reconexão automática.

## 🚀 Funcionalidades

- ✅ Consulta de guias médicas no Databricks
- ✅ Cache inteligente com TTL configurável
- ✅ Reconexão automática em caso de falha de sessão
- ✅ Suporte a múltiplas consultas paralelas
- ✅ API RESTful com FastAPI
- ✅ Health checks e monitoramento

## 📋 Pré-requisitos

- Python 3.11+
- Conta no Databricks
- Azure App Service (opcional para deploy)

## 🔧 Instalação

1. Clone o repositório:
```bash
git clone https://github.com/SEU_USUARIO/api-guias-databricks.git
cd api-guias-databricks
```

2. Crie um ambiente virtual:
```bash
python -m venv venv
# Windows
venv\Scripts\activate
# Linux/Mac
source venv/bin/activate
```

3. Instale as dependências:
```bash
pip install -r requirements.txt
```

4. Configure as variáveis de ambiente:
```bash
# Crie um arquivo .env na raiz do projeto
cp .env.example .env
# Edite o arquivo .env com suas credenciais
```

## ⚙️ Configuração

Crie um arquivo `.env` com as seguintes variáveis:

```env
# Databricks
DATABRICKS_SERVER_HOSTNAME=your-server.azuredatabricks.net
DATABRICKS_HTTP_PATH=sql/1.0/endpoints/your-endpoint
DATABRICKS_ACCESS_TOKEN=your-token
DATABRICKS_CATALOG=your_catalog
DATABRICKS_SCHEMA=your_schema
DATABRICKS_TABLE_NAME=your_table

# Cache
CACHE_TTL=300
CACHE_MAX_SIZE=1000

# Workers
MAX_WORKERS=20
DEFAULT_LIMIT=100
```

## 🏃 Executando Localmente

```bash
python main.py
```

A API estará disponível em `http://localhost:8000`

## 📚 Documentação da API

Após iniciar, acesse:
- Swagger UI: `http://localhost:8000/docs`
- ReDoc: `http://localhost:8000/redoc`

### Endpoints Principais

- `GET /` - Status da API
- `GET /health` - Health check detalhado
- `GET /api/guia/{nro_gsp}` - Busca itens de uma guia
- `GET /api/guias/exemplos` - Lista exemplos de guias
- `GET /api/cache/stats` - Estatísticas do cache
- `POST /api/admin/reconnect` - Força reconexão com Databricks

## 🚀 Deploy no Azure

1. Prepare o pacote:
```bash
Compress-Archive -Path main.py, config.py, database_async.py, cache_manager.py, requirements.txt -DestinationPath deploy-complete.zip -Force
```

2. Deploy via Azure CLI:
```bash
az webapp deploy --resource-group rg-api-guias --name api-guias-medicore-2025 --src-path deploy-complete.zip --type zip --restart true
```

## 📊 Monitoramento

Ver logs em tempo real:
```bash
az webapp log tail --resource-group rg-api-guias --name api-guias-medicore-2025
```

## 🧪 Testes

```bash
# Teste básico
curl http://localhost:8000/health

# Teste de guia
curl http://localhost:8000/api/guia/2330590918
```

## 📈 Performance

- Cache reduz tempo de resposta em até 95%
- Suporta até 20 conexões paralelas com Databricks
- Reconexão automática em caso de falha

## 🛠️ Estrutura do Projeto

```
api-guias-databricks/
├── main.py              # Aplicação FastAPI
├── database_async.py    # Conexão assíncrona com Databricks
├── cache_manager.py     # Gerenciador de cache
├── config.py           # Configurações
├── requirements.txt    # Dependências
├── .env               # Variáveis de ambiente (não commitado)
├── .gitignore         # Arquivos ignorados pelo Git
└── README.md          # Este arquivo
```

## 🤝 Contribuindo

1. Fork o projeto
2. Crie sua feature branch (`git checkout -b feature/AmazingFeature`)
3. Commit suas mudanças (`git commit -m 'Add some AmazingFeature'`)
4. Push para a branch (`git push origin feature/AmazingFeature`)
5. Abra um Pull Request

## 📝 Licença

Este projeto está sob a licença MIT.

## 👥 Autor

- Seu Nome - [@seu_usuario](https://github.com/seu_usuario)

## 🙏 Agradecimentos

- FastAPI
- Databricks
- Azure