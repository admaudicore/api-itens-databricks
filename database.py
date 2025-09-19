from databricks import sql
import logging
from config import config

logging.basicConfig(level=logging.INFO)
logger = logging.getLogger(__name__)

class DatabricksConnection:
    def __init__(self):
        self.connection = None
    
    def connect(self):
        """Estabelece conexão com Databricks usando Access Token"""
        try:
            logger.info("Conectando ao Databricks usando Access Token...")
            
            if not all([config.DATABRICKS_SERVER_HOSTNAME, 
                       config.DATABRICKS_HTTP_PATH,
                       config.DATABRICKS_ACCESS_TOKEN]):
                raise ValueError("Configurações do Databricks incompletas no .env")
            
            self.connection = sql.connect(
                server_hostname=config.DATABRICKS_SERVER_HOSTNAME,
                http_path=config.DATABRICKS_HTTP_PATH,
                access_token=config.DATABRICKS_ACCESS_TOKEN
            )
            
            logger.info("✅ Conectado ao Databricks com sucesso via Access Token!")
            return self.connection
            
        except Exception as e:
            logger.error(f"❌ Erro ao conectar: {str(e)}")
            raise
    
    def execute_query(self, query, params=None):
        """Executa uma query e retorna os resultados"""
        cursor = None
        try:
            if not self.connection:
                self.connect()
            
            cursor = self.connection.cursor()
            
            if params:
                cursor.execute(query, params)
            else:
                cursor.execute(query)
            
            if cursor.description:
                columns = [col[0] for col in cursor.description]
                results = cursor.fetchall()
                return [dict(zip(columns, row)) for row in results]
            return []
            
        except Exception as e:
            logger.error(f"Erro na query: {str(e)}")
            raise
        finally:
            if cursor:
                cursor.close()
    
    def test_connection(self):
        """Testa a conexão com uma query simples"""
        try:
            query = f"SELECT * FROM {config.full_table_name} LIMIT 1"
            result = self.execute_query(query)
            return len(result) > 0
        except:
            return False
    
    def close(self):
        """Fecha a conexão"""
        if self.connection:
            self.connection.close()
            logger.info("Conexão fechada")

db = DatabricksConnection()