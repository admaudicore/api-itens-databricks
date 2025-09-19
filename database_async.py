import asyncio
from concurrent.futures import ThreadPoolExecutor
from databricks import sql
from databricks.sql.exc import Error as DatabricksError
import logging
from typing import List, Dict, Any, Optional, Tuple
from config import config
from cache_manager import cache
import time

logging.basicConfig(level=logging.INFO)
logger = logging.getLogger(__name__)

class AsyncDatabricksConnection:
    """Conexão assíncrona otimizada com Databricks com reconexão automática"""
    
    def __init__(self, max_workers: int = None):
        self.connection = None
        self.max_workers = max_workers or config.MAX_WORKERS
        self.executor = ThreadPoolExecutor(max_workers=self.max_workers)
        self._connection_lock = asyncio.Lock()
        self._last_connection_time = 0
        self._connection_timeout = 3600  # Timeout de 1 hora
        self._max_retries = 3
        logger.info(f"Inicializando pool com {self.max_workers} workers")
    
    def _is_connection_valid(self) -> bool:
        """Verifica se a conexão atual é válida"""
        if not self.connection:
            return False
        
        # Verifica se a conexão não expirou por tempo
        if time.time() - self._last_connection_time > self._connection_timeout:
            logger.info("Conexão expirou por tempo")
            return False
        
        # Tenta executar query simples para verificar se a sessão ainda é válida
        try:
            cursor = self.connection.cursor()
            cursor.execute("SELECT 1")
            cursor.close()
            return True
        except Exception as e:
            logger.warning(f"Conexão inválida detectada: {e}")
            return False
    
    def _close_connection(self):
        """Fecha a conexão existente de forma segura"""
        if self.connection:
            try:
                self.connection.close()
                logger.info("Conexão anterior fechada")
            except Exception as e:
                logger.debug(f"Erro ao fechar conexão: {e}")
            finally:
                self.connection = None
    
    def _connect_sync(self, force_reconnect: bool = False):
        """Conexão síncrona com reconexão automática"""
        try:
            # Se forçar reconexão ou conexão inválida, fecha a atual
            if force_reconnect or not self._is_connection_valid():
                self._close_connection()
            
            # Se já tem conexão válida, retorna
            if self.connection:
                return self.connection
            
            logger.info("Estabelecendo nova conexão com Databricks...")
            
            if not all([config.DATABRICKS_SERVER_HOSTNAME, 
                       config.DATABRICKS_HTTP_PATH,
                       config.DATABRICKS_ACCESS_TOKEN]):
                raise ValueError("Configurações do Databricks incompletas no .env")
            
            self.connection = sql.connect(
                server_hostname=config.DATABRICKS_SERVER_HOSTNAME,
                http_path=config.DATABRICKS_HTTP_PATH,
                access_token=config.DATABRICKS_ACCESS_TOKEN
            )
            
            self._last_connection_time = time.time()
            logger.info("✅ Conectado ao Databricks com sucesso!")
            
            return self.connection
            
        except Exception as e:
            logger.error(f"❌ Erro ao conectar: {str(e)}")
            self.connection = None
            raise
    
    def _execute_query_sync_with_retry(self, query: str, params: Tuple = None, retry_count: int = 0) -> List[Dict]:
        """Execução síncrona com retry automático em caso de sessão inválida"""
        cursor = None
        try:
            conn = self._connect_sync()
            cursor = conn.cursor()
            
            # Formatação da query (mantém a lógica original)
            if params:
                if ' IN (' in query and '%s' in query:
                    placeholders_count = query.count('%s')
                    
                    if placeholders_count > 1 or (placeholders_count == 1 and ' IN (%s)' in query):
                        formatted_query = query
                        for param in params:
                            safe_param = str(param).replace("'", "''")
                            formatted_query = formatted_query.replace('%s', f"'{safe_param}'", 1)
                        cursor.execute(formatted_query)
                    else:
                        formatted_query = query
                        for i, param in enumerate(params):
                            safe_param = str(param).replace("'", "''")
                            formatted_query = formatted_query.replace('%s', f"'{safe_param}'", 1)
                        cursor.execute(formatted_query)
                else:
                    formatted_query = query
                    for i, param in enumerate(params):
                        safe_param = str(param).replace("'", "''")
                        formatted_query = formatted_query.replace('%s', f"'{safe_param}'", 1)
                    cursor.execute(formatted_query)
            else:
                cursor.execute(query)
            
            if cursor.description:
                columns = [col[0] for col in cursor.description]
                results = cursor.fetchall()
                return [dict(zip(columns, row)) for row in results]
            return []
            
        except Exception as e:
            error_msg = str(e)
            
            # Detecta erro de sessão inválida
            if 'Invalid SessionHandle' in error_msg or 'INVALID_STATE' in error_msg:
                logger.warning(f"Sessão inválida detectada. Tentativa {retry_count + 1} de {self._max_retries}")
                
                if retry_count < self._max_retries:
                    # Força reconexão
                    self._close_connection()
                    
                    # Aguarda um pouco antes de tentar novamente
                    time.sleep(1 * (retry_count + 1))  # Backoff exponencial simples
                    
                    # Tenta novamente
                    return self._execute_query_sync_with_retry(query, params, retry_count + 1)
                else:
                    logger.error(f"Máximo de tentativas excedido após {self._max_retries} tentativas")
                    raise
            
            # Outros erros de conexão também podem precisar reconexão
            elif 'Connection' in error_msg or 'connection' in error_msg.lower():
                logger.warning(f"Erro de conexão detectado: {error_msg}")
                
                if retry_count < self._max_retries:
                    self._close_connection()
                    time.sleep(1 * (retry_count + 1))
                    return self._execute_query_sync_with_retry(query, params, retry_count + 1)
                else:
                    logger.error(f"Máximo de tentativas excedido após {self._max_retries} tentativas")
                    raise
            
            # Para outros erros, apenas loga e lança
            logger.error(f"Erro na execução da query: {error_msg}")
            logger.error(f"Query: {query[:200]}...")
            logger.error(f"Params: {params}")
            raise
            
        finally:
            if cursor:
                try:
                    cursor.close()
                except:
                    pass  # Ignora erros ao fechar cursor
    
    async def connect(self):
        """Conecta de forma assíncrona com lock para evitar conexões simultâneas"""
        async with self._connection_lock:
            loop = asyncio.get_event_loop()
            await loop.run_in_executor(self.executor, self._connect_sync)
    
    async def execute_query(
        self, 
        query: str, 
        params: Tuple = None,
        use_cache: bool = True
    ) -> List[Dict]:
        """
        Execução assíncrona com cache opcional e reconexão automática
        
        Args:
            query: SQL query
            params: Parâmetros da query (para evitar SQL injection)
            use_cache: Se deve usar cache
        """
        # Gera chave do cache
        cache_key = cache.get_key(query, params) if use_cache else None
        
        # Verifica cache primeiro
        if use_cache and cache_key:
            cached_result = cache.get(cache_key)
            if cached_result is not None:
                logger.info(f"✅ Resultado retornado do cache!")
                return cached_result
        
        # Executa em thread separada com retry automático
        logger.info(f"Executando query no Databricks...")
        loop = asyncio.get_event_loop()
        
        # Usa a versão com retry
        result = await loop.run_in_executor(
            self.executor,
            self._execute_query_sync_with_retry,
            query,
            params
        )
        
        # Armazena no cache se habilitado
        if use_cache and cache_key and result:
            cache.set(cache_key, result)
            logger.info(f"💾 Resultado armazenado no cache")
        
        return result
    
    async def execute_multiple_queries(
        self, 
        queries: List[Dict[str, Any]]
    ) -> List[List[Dict]]:
        """
        Executa múltiplas queries em paralelo
        
        Args:
            queries: Lista de dicts com 'sql', 'params' (opcional) e 'use_cache' (opcional)
        """
        tasks = []
        for query_info in queries:
            task = self.execute_query(
                query_info['sql'],
                query_info.get('params'),
                query_info.get('use_cache', True)
            )
            tasks.append(task)
        
        logger.info(f"Executando {len(tasks)} queries em paralelo...")
        results = await asyncio.gather(*tasks, return_exceptions=True)
        
        # Trata erros
        for i, result in enumerate(results):
            if isinstance(result, Exception):
                logger.error(f"Erro na query {i}: {result}")
                results[i] = []
        
        return results
    
    async def execute_batch_in_queries(
        self,
        base_query: str,
        param_batches: List[List[str]],
        use_cache: bool = True
    ) -> List[Dict]:
        """
        Executa múltiplas queries IN em paralelo e combina os resultados.
        Útil quando você tem muitos IDs para buscar.
        
        Args:
            base_query: Query base com placeholder para IN clause
            param_batches: Lista de listas de parâmetros
            use_cache: Se deve usar cache
        """
        tasks = []
        for batch in param_batches:
            # Cria placeholders para o batch atual
            placeholders = ','.join(['%s'] * len(batch))
            query = base_query.replace('{placeholders}', placeholders)
            
            task = self.execute_query(
                query,
                tuple(batch),
                use_cache=use_cache
            )
            tasks.append(task)
        
        logger.info(f"Executando {len(tasks)} queries IN em paralelo...")
        results = await asyncio.gather(*tasks, return_exceptions=True)
        
        # Combina todos os resultados
        combined_results = []
        for i, result in enumerate(results):
            if isinstance(result, Exception):
                logger.error(f"Erro no batch {i}: {result}")
            elif result:
                combined_results.extend(result)
        
        return combined_results
    
    async def test_connection(self) -> bool:
        """Testa a conexão de forma assíncrona com reconexão se necessário"""
        try:
            query = "SELECT 1 as test"
            result = await self.execute_query(query, use_cache=False)
            return len(result) > 0
        except Exception as e:
            logger.error(f"Teste de conexão falhou: {e}")
            return False
    
    async def close(self):
        """Fecha conexão e executor de forma assíncrona"""
        if self.connection:
            loop = asyncio.get_event_loop()
            await loop.run_in_executor(
                self.executor,
                self._close_connection
            )
            logger.info("Conexão com Databricks fechada")
        
        self.executor.shutdown(wait=True)
        logger.info("Thread pool finalizado")
    
    async def get_table_info(self) -> Dict:
        """Obtém informações sobre a tabela"""
        query = f"""
        SELECT 
            COUNT(*) as total_records,
            COUNT(DISTINCT NroGsp) as total_guias
        FROM {config.full_table_name}
        """
        
        result = await self.execute_query(query, use_cache=False)
        return result[0] if result else {}
    
    async def optimize_large_in_query(
        self,
        gsps: List[str],
        batch_size: int = 50
    ) -> List[Dict]:
        """
        Otimiza queries com muitos valores IN dividindo em batches.
        
        Args:
            gsps: Lista de GSPs para buscar
            batch_size: Tamanho de cada batch
        """
        # Divide em batches
        batches = [gsps[i:i + batch_size] for i in range(0, len(gsps), batch_size)]
        
        logger.info(f"Dividindo {len(gsps)} GSPs em {len(batches)} batches de até {batch_size} items")
        
        # Query base com placeholder
        base_query = f"""
        SELECT * FROM {config.full_table_name}
        WHERE NroGsp IN ({{placeholders}})
        """
        
        # Executa em paralelo
        results = await self.execute_batch_in_queries(
            base_query,
            batches,
            use_cache=True
        )
        
        return results
    
    async def force_reconnect(self):
        """Força uma reconexão com o Databricks"""
        async with self._connection_lock:
            logger.info("Forçando reconexão com Databricks...")
            self._close_connection()
            loop = asyncio.get_event_loop()
            await loop.run_in_executor(self.executor, lambda: self._connect_sync(force_reconnect=True))
            logger.info("Reconexão forçada concluída")

# Instância global assíncrona
async_db = AsyncDatabricksConnection()