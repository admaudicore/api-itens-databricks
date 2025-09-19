import os
from dotenv import load_dotenv

load_dotenv()

class Config:
    # Databricks
    DATABRICKS_SERVER_HOSTNAME = os.getenv("DATABRICKS_SERVER_HOSTNAME")
    DATABRICKS_HTTP_PATH = os.getenv("DATABRICKS_HTTP_PATH")
    DATABRICKS_ACCESS_TOKEN = os.getenv("DATABRICKS_ACCESS_TOKEN")
    
    # Tabela
    CATALOG_NAME = os.getenv("CATALOG_NAME", "geap_prod")
    SCHEMA_NAME = os.getenv("SCHEMA_NAME", "003_gld_guias")
    TABLE_NAME = os.getenv("TABLE_NAME", "itens_detalhes")
    
    # Cache
    CACHE_TTL = int(os.getenv("CACHE_TTL", "300"))  # 5 minutos padrão
    CACHE_MAX_SIZE = int(os.getenv("CACHE_MAX_SIZE", "1000"))  # máximo de itens no cache
    
    # Performance
    MAX_WORKERS = int(os.getenv("MAX_WORKERS", "20"))  # threads para async
    DEFAULT_LIMIT = int(os.getenv("DEFAULT_LIMIT", "1000"))  # limite padrão de registros
    
    @property
    def full_table_name(self):
        return f"{self.CATALOG_NAME}.{self.SCHEMA_NAME}.{self.TABLE_NAME}"

config = Config()