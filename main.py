from fastapi import FastAPI, HTTPException, Query, BackgroundTasks
from fastapi.middleware.cors import CORSMiddleware
from fastapi.responses import JSONResponse
from contextlib import asynccontextmanager
from datetime import datetime
from typing import List, Optional, Union
from pydantic import BaseModel, Field, validator
import logging
import asyncio
import time
from functools import wraps

from database_async import async_db
from cache_manager import cache
from config import config

# Configurar logging
logging.basicConfig(level=logging.INFO)
logger = logging.getLogger(__name__)

# Variável global para rastrear status da conexão
connection_status = {
    "is_healthy": True,
    "last_error": None,
    "last_error_time": None,
    "reconnection_attempts": 0,
    "last_successful_query": None
}

# Lifespan context manager
@asynccontextmanager
async def lifespan(app: FastAPI):
    # Startup
    max_startup_retries = 3
    startup_retry = 0
    
    while startup_retry < max_startup_retries:
        try:
            await async_db.connect()
            logger.info("✅ API iniciada e conectada ao Databricks")
            connection_status["is_healthy"] = True
            connection_status["last_successful_query"] = datetime.now()
            
            # Opcionalmente, pré-carrega cache com guias comuns
            if config.CACHE_TTL > 0:
                logger.info("Cache habilitado com TTL de %d segundos", config.CACHE_TTL)
            break
            
        except Exception as e:
            startup_retry += 1
            logger.error(f"❌ Tentativa {startup_retry}/{max_startup_retries} falhou: {e}")
            connection_status["is_healthy"] = False
            connection_status["last_error"] = str(e)
            connection_status["last_error_time"] = datetime.now()
            
            if startup_retry < max_startup_retries:
                await asyncio.sleep(2 ** startup_retry)  # Backoff exponencial
            else:
                logger.error("❌ Falha ao iniciar após múltiplas tentativas")
    
    yield
    
    # Shutdown
    await async_db.close()
    logger.info("API encerrada")

# Criar a aplicação FastAPI
app = FastAPI(
    title="API Guias Databricks - Versão Otimizada com Reconexão",
    description="API de alta performance para consultar itens de guias com cache, operações assíncronas e reconexão automática",
    version="2.1.0",
    lifespan=lifespan
)

# Configurar CORS
app.add_middleware(
    CORSMiddleware,
    allow_origins=["*"],  # Em produção, especifique os domínios
    allow_credentials=True,
    allow_methods=["*"],
    allow_headers=["*"],
)

# Middleware para capturar erros de sessão globalmente
@app.middleware("http")
async def handle_session_errors(request, call_next):
    try:
        response = await call_next(request)
        return response
    except Exception as e:
        error_msg = str(e)
        if "Invalid SessionHandle" in error_msg or "INVALID_STATE" in error_msg:
            logger.warning("Sessão inválida detectada no middleware, tentando reconexão...")
            connection_status["last_error"] = error_msg
            connection_status["last_error_time"] = datetime.now()
            connection_status["reconnection_attempts"] += 1
            
            # Tenta reconectar uma vez
            try:
                await async_db.force_reconnect()
                # Tenta processar a requisição novamente
                response = await call_next(request)
                connection_status["is_healthy"] = True
                connection_status["last_successful_query"] = datetime.now()
                return response
            except Exception as retry_error:
                logger.error(f"Falha na reconexão: {retry_error}")
                connection_status["is_healthy"] = False
                return JSONResponse(
                    status_code=503,
                    content={
                        "detail": "Serviço temporariamente indisponível - reconexão em andamento",
                        "error": str(retry_error),
                        "timestamp": datetime.now().isoformat()
                    }
                )
        else:
            raise

# Models Pydantic
class GuiaPath(BaseModel):
    nro_gsp: str = Field(..., min_length=1, description="Número da GSP ou lista separada por vírgula")
    
    @validator('nro_gsp')
    def validate_gsp(cls, v):
        # Remove espaços e valida formato básico
        v = v.strip()
        if not v:
            raise ValueError('GSP não pode ser vazia')
        return v

class ItemGuia(BaseModel):
    NroGsp: Optional[str] = None
    CodItem: Optional[str] = None
    DscItem: Optional[str] = None
    QtdItem: Optional[float] = None
    VlrGuia: Optional[float] = None

class GuiaResponse(BaseModel):
    nro_gsp: Union[str, List[str]]
    total_itens: int
    valor_total: Optional[float]
    itens: List[dict]
    tempo_resposta_ms: float
    from_cache: bool = False

class CacheStats(BaseModel):
    total_items: int
    max_size: int
    ttl_seconds: int
    hits: int
    misses: int
    hit_rate_percent: float

class ConnectionStatus(BaseModel):
    is_healthy: bool
    last_error: Optional[str]
    last_error_time: Optional[datetime]
    reconnection_attempts: int
    last_successful_query: Optional[datetime]
    uptime_seconds: Optional[float]

# Função auxiliar para parsear múltiplas GSPs
def parse_gsps(nro_gsp: str) -> List[str]:
    """
    Parseia uma string de GSPs que podem estar separadas por vírgula, ponto e vírgula ou pipe
    Exemplos: "GSP123,GSP456,GSP789" ou "GSP123;GSP456" ou "GSP123|GSP456"
    """
    # Separa por vírgula, ponto e vírgula ou pipe
    separators = [',', ';', '|']
    gsps = [nro_gsp]
    
    for sep in separators:
        if sep in nro_gsp:
            gsps = nro_gsp.split(sep)
            break
    
    # Limpa e valida cada GSP
    cleaned_gsps = []
    for gsp in gsps:
        gsp = gsp.strip()
        if gsp:
            # Remove aspas se houver
            gsp = gsp.strip('"').strip("'")
            cleaned_gsps.append(gsp)
    
    return list(set(cleaned_gsps))  # Remove duplicatas

# Decorator para auto-reconexão em endpoints críticos
def with_auto_reconnect(func):
    """Decorator que adiciona reconexão automática em caso de erro de sessão"""
    @wraps(func)  # CRITICAL: preserva assinatura e metadados da função original
    async def wrapper(*args, **kwargs):
        try:
            result = await func(*args, **kwargs)
            connection_status["is_healthy"] = True
            connection_status["last_successful_query"] = datetime.now()
            return result
        except Exception as e:
            error_msg = str(e)
            if "Invalid SessionHandle" in error_msg or "INVALID_STATE" in error_msg:
                logger.warning(f"Sessão inválida em {func.__name__}, tentando reconectar...")
                connection_status["reconnection_attempts"] += 1
                
                try:
                    await async_db.force_reconnect()
                    # Tenta executar novamente após reconexão
                    result = await func(*args, **kwargs)
                    connection_status["is_healthy"] = True
                    connection_status["last_successful_query"] = datetime.now()
                    return result
                except Exception as retry_error:
                    connection_status["is_healthy"] = False
                    connection_status["last_error"] = str(retry_error)
                    connection_status["last_error_time"] = datetime.now()
                    raise HTTPException(
                        status_code=503,
                        detail=f"Falha na reconexão: {str(retry_error)}"
                    )
            else:
                raise
    
    return wrapper

# Endpoints de Health Check
@app.get("/", tags=["Health"])
async def root():
    """Endpoint de teste básico"""
    return {
        "status": "online",
        "message": "API Guias Databricks v2.1 - Com Reconexão Automática",
        "timestamp": datetime.now().isoformat(),
        "features": ["async", "cache", "parallel_queries", "multi_gsp", "auto_reconnect"],
        "connection_healthy": connection_status["is_healthy"]
    }

@app.get("/health", tags=["Health"])
async def health_check():
    """Health check detalhado"""
    db_status = await async_db.test_connection()
    cache_stats = cache.get_stats()
    
    # Calcula uptime
    uptime = None
    if connection_status["last_successful_query"]:
        uptime = (datetime.now() - connection_status["last_successful_query"]).total_seconds()
    
    return {
        "status": "healthy" if db_status else "degraded",
        "database": {
            "connected": db_status,
            "is_healthy": connection_status["is_healthy"],
            "last_error": connection_status["last_error"],
            "last_error_time": connection_status["last_error_time"].isoformat() if connection_status["last_error_time"] else None,
            "reconnection_attempts": connection_status["reconnection_attempts"],
            "last_successful_query": connection_status["last_successful_query"].isoformat() if connection_status["last_successful_query"] else None,
            "uptime_seconds": uptime
        },
        "cache": cache_stats,
        "timestamp": datetime.now().isoformat()
    }

@app.get("/health/connection", tags=["Health"], response_model=ConnectionStatus)
async def get_connection_status():
    """Retorna status detalhado da conexão com o Databricks"""
    uptime = None
    if connection_status["last_successful_query"]:
        uptime = (datetime.now() - connection_status["last_successful_query"]).total_seconds()
    
    return ConnectionStatus(
        **connection_status,
        uptime_seconds=uptime
    )

# Endpoints de Administração
@app.post("/api/admin/reconnect", tags=["Admin"])
async def force_database_reconnect():
    """Força reconexão manual com o Databricks"""
    try:
        logger.info("Reconexão manual solicitada")
        await async_db.force_reconnect()
        
        # Testa a conexão
        test_result = await async_db.test_connection()
        
        if test_result:
            connection_status["is_healthy"] = True
            connection_status["last_successful_query"] = datetime.now()
            connection_status["reconnection_attempts"] = 0
            
            return {
                "status": "success",
                "message": "Reconexão realizada com sucesso",
                "timestamp": datetime.now().isoformat(),
                "connection_test": "passed"
            }
        else:
            raise Exception("Teste de conexão falhou após reconexão")
            
    except Exception as e:
        logger.error(f"Erro ao forçar reconexão: {e}")
        connection_status["is_healthy"] = False
        connection_status["last_error"] = str(e)
        connection_status["last_error_time"] = datetime.now()
        
        raise HTTPException(
            status_code=500,
            detail={
                "error": str(e),
                "message": "Falha ao reconectar com o Databricks",
                "timestamp": datetime.now().isoformat()
            }
        )

# Endpoints de Cache (mantidos como estavam)
@app.get("/api/cache/stats", tags=["Cache"], response_model=CacheStats)
async def get_cache_stats():
    """Retorna estatísticas do cache"""
    return cache.get_stats()

@app.post("/api/cache/clear", tags=["Cache"])
async def clear_cache():
    """Limpa todo o cache"""
    cache.clear()
    return {"message": "Cache limpo com sucesso", "timestamp": datetime.now().isoformat()}

@app.get("/api/cache/hot-keys", tags=["Cache"])
async def get_hot_keys(limit: int = Query(10, ge=1, le=50)):
    """Retorna as chaves mais acessadas do cache"""
    return {
        "hot_keys": cache.get_hot_keys(limit),
        "timestamp": datetime.now().isoformat()
    }

@app.post("/api/cache/preload", tags=["Cache"])
async def preload_cache(
    background_tasks: BackgroundTasks,
    limit: int = Query(50, ge=1, le=200)
):
    """Pré-carrega guias recentes no cache em background"""
    
    async def load_recent_guias():
        try:
            # Busca as guias mais recentes
            query = f"""
                SELECT DISTINCT NroGsp 
                FROM {config.full_table_name}
                WHERE NroGsp IS NOT NULL
                ORDER BY DatEmissao DESC
                LIMIT %s
            """
            
            guias = await async_db.execute_query(query, (limit,), use_cache=False)
            
            # Carrega cada guia no cache
            loaded = 0
            for guia in guias:
                if guia.get('NroGsp'):
                    query_items = f"""
                        SELECT * FROM {config.full_table_name}
                        WHERE NroGsp = %s
                        LIMIT {config.DEFAULT_LIMIT}
                    """
                    await async_db.execute_query(
                        query_items, 
                        (guia['NroGsp'],),
                        use_cache=True
                    )
                    loaded += 1
            
            logger.info(f"✅ {loaded} guias pré-carregadas no cache")
            
        except Exception as e:
            logger.error(f"Erro no pré-carregamento: {e}")
    
    background_tasks.add_task(load_recent_guias)
    return {
        "message": f"Pré-carregamento de {limit} guias iniciado em background",
        "timestamp": datetime.now().isoformat()
    }

# Endpoints de Estrutura
@app.get("/api/estrutura", tags=["Estrutura"])
@with_auto_reconnect
async def get_estrutura_tabela():
    """Mostra as colunas e metadados da tabela"""
    inicio = datetime.now()
    
    try:
        # Busca estrutura e estatísticas em paralelo
        queries = [
            {
                "sql": f"SELECT * FROM {config.full_table_name} LIMIT 1",
                "use_cache": True
            },
            {
                "sql": f"""
                    SELECT 
                        COUNT(*) as total_registros,
                        COUNT(DISTINCT NroGsp) as total_guias,
                        MIN(DatEmissao) as data_mais_antiga,
                        MAX(DatEmissao) as data_mais_recente
                    FROM {config.full_table_name}
                """,
                "use_cache": True
            }
        ]
        
        resultados = await async_db.execute_multiple_queries(queries)
        
        colunas = list(resultados[0][0].keys()) if resultados[0] else []
        estatisticas = resultados[1][0] if resultados[1] else {}
        
        tempo_resposta = (datetime.now() - inicio).total_seconds() * 1000
        
        return {
            "tabela": config.full_table_name,
            "colunas": colunas,
            "total_colunas": len(colunas),
            "estatisticas": estatisticas,
            "exemplo": resultados[0][0] if resultados[0] else {},
            "tempo_resposta_ms": tempo_resposta
        }
        
    except Exception as e:
        logger.error(f"Erro ao buscar estrutura: {e}")
        raise HTTPException(status_code=500, detail=str(e))

# Endpoint principal de Guias - COM RECONEXÃO AUTOMÁTICA
@app.get("/api/guia/{nro_gsp}", tags=["Guias"])
@with_auto_reconnect
async def buscar_itens_guia(
    nro_gsp: str,
    skip: int = Query(0, ge=0, description="Número de registros para pular"),
    limit: Optional[int] = Query(None, ge=1, description="Limite de registros (None = sem limite)"),
    force_refresh: bool = Query(False, description="Força atualização ignorando cache")
):
    """
    Busca itens de uma ou múltiplas guias com paginação e cache.
    
    Aceita:
    - Uma GSP: /api/guia/GSP123
    - Múltiplas GSPs: /api/guia/GSP123,GSP456,GSP789
    
    Recursos:
    - Reconexão automática em caso de sessão inválida
    - Cache inteligente
    - Suporte a múltiplas GSPs
    """
    inicio = datetime.now()
    
    try:
        # Parseia GSPs (pode ser uma ou múltiplas)
        gsps = parse_gsps(nro_gsp)
        
        # Cria placeholders para a query IN
        placeholders = ','.join(['%s'] * len(gsps))
        
        # Query modificada para usar IN ao invés de =
        if limit is None:
            # Sem limite - busca todos os registros
            query = f"""
            SELECT * 
            FROM {config.full_table_name}
            WHERE NroGsp IN ({placeholders})
            OFFSET {skip}
            """
        else:
            # Com limite especificado
            query = f"""
            SELECT * 
            FROM {config.full_table_name}
            WHERE NroGsp IN ({placeholders})
            LIMIT {limit} OFFSET {skip}
            """
        
        logger.info(f"Buscando {len(gsps)} GSP(s): {gsps}")
        
        resultados = await async_db.execute_query(
            query,
            tuple(gsps),
            use_cache=not force_refresh
        )
        
        if not resultados and skip == 0:
            raise HTTPException(
                status_code=404,
                detail=f"Nenhum item encontrado para a(s) GSP(s): {', '.join(gsps)}"
            )
        
        tempo_resposta = (datetime.now() - inicio).total_seconds() * 1000
        from_cache = tempo_resposta < 50  # Se < 50ms, provavelmente veio do cache
        
        # Calcula valor total
        valor_total = sum(item.get('VlrGuia', 0) or 0 for item in resultados)
        
        logger.info(f"✅ {len(resultados)} itens em {tempo_resposta:.2f}ms (cache: {from_cache})")
        
        return {
            "nro_gsp": gsps[0] if len(gsps) == 1 else gsps,
            "total_itens": len(resultados),
            "valor_total": round(valor_total, 2),
            "skip": skip,
            "limit": limit,
            "itens": resultados,
            "tempo_resposta_ms": round(tempo_resposta, 2),
            "from_cache": from_cache,
            "connection_healthy": connection_status["is_healthy"]
        }
        
    except HTTPException:
        raise
    except Exception as e:
        logger.error(f"Erro ao buscar GSP(s) {nro_gsp}: {e}")
        raise HTTPException(status_code=500, detail=str(e))

@app.get("/api/guia/{nro_gsp}/completo", tags=["Guias"])
@with_auto_reconnect
async def buscar_guia_completo(nro_gsp: str):
    """
    Busca dados completos de uma ou múltiplas guias executando múltiplas queries em paralelo
    """
    inicio = datetime.now()
    
    try:
        # Parseia GSPs
        gsps = parse_gsps(nro_gsp)
        
        # Cria placeholders
        placeholders = ','.join(['%s'] * len(gsps))
        
        # Define queries para execução paralela - SEM LIMITE
        queries = [
            {
                "sql": f"""
                    SELECT * FROM {config.full_table_name}
                    WHERE NroGsp IN ({placeholders})
                """,
                "params": tuple(gsps),
                "use_cache": True
            },
            {
                "sql": f"""
                    SELECT 
                        COUNT(*) as total_itens,
                        SUM(COALESCE(VlrGuia, 0)) as valor_total,
                        AVG(COALESCE(VlrGuia, 0)) as valor_medio,
                        MIN(VlrGuia) as valor_minimo,
                        MAX(VlrGuia) as valor_maximo
                    FROM {config.full_table_name}
                    WHERE NroGsp IN ({placeholders})
                """,
                "params": tuple(gsps),
                "use_cache": True
            },
            {
                "sql": f"""
                    SELECT 
                        TipGuia,
                        DatEmissao,
                        COUNT(*) as qtd_por_tipo
                    FROM {config.full_table_name}
                    WHERE NroGsp IN ({placeholders})
                    GROUP BY TipGuia, DatEmissao
                """,
                "params": tuple(gsps),
                "use_cache": True
            }
        ]
        
        logger.info(f"Executando 3 queries em paralelo para {len(gsps)} GSP(s)")
        
        # Executa tudo em paralelo
        resultados = await async_db.execute_multiple_queries(queries)
        
        if not resultados[0]:
            raise HTTPException(
                status_code=404,
                detail=f"GSP(s) não encontrada(s): {', '.join(gsps)}"
            )
        
        tempo_resposta = (datetime.now() - inicio).total_seconds() * 1000
        
        return {
            "nro_gsp": gsps[0] if len(gsps) == 1 else gsps,
            "resumo": resultados[1][0] if resultados[1] else {},
            "metadados": resultados[2],
            "total_itens_retornados": len(resultados[0]),
            "itens": resultados[0],
            "tempo_resposta_ms": round(tempo_resposta, 2),
            "queries_executadas": len(queries),
            "connection_healthy": connection_status["is_healthy"]
        }
        
    except HTTPException:
        raise
    except Exception as e:
        logger.error(f"Erro ao buscar dados completos: {e}")
        raise HTTPException(status_code=500, detail=str(e))

@app.get("/api/guia/{nro_gsp}/resumo", tags=["Guias"])
@with_auto_reconnect
async def buscar_resumo_guia(nro_gsp: str):
    """
    Busca apenas o resumo estatístico de uma ou múltiplas guias (muito rápido)
    """
    inicio = datetime.now()
    
    try:
        # Parseia GSPs
        gsps = parse_gsps(nro_gsp)
        
        # Cria placeholders
        placeholders = ','.join(['%s'] * len(gsps))
        
        query = f"""
        SELECT 
            COUNT(*) as total_itens,
            SUM(COALESCE(VlrGuia, 0)) as valor_total,
            AVG(COALESCE(VlrGuia, 0)) as valor_medio,
            MIN(DatEmissao) as data_primeira,
            MAX(DatEmissao) as data_ultima
        FROM {config.full_table_name}
        WHERE NroGsp IN ({placeholders})
        """
        
        resultados = await async_db.execute_query(query, tuple(gsps))
        
        if not resultados or resultados[0]['total_itens'] == 0:
            raise HTTPException(
                status_code=404,
                detail=f"GSP(s) não encontrada(s): {', '.join(gsps)}"
            )
        
        tempo_resposta = (datetime.now() - inicio).total_seconds() * 1000
        
        return {
            "nro_gsp": gsps[0] if len(gsps) == 1 else gsps,
            **resultados[0],
            "tempo_resposta_ms": round(tempo_resposta, 2),
            "connection_healthy": connection_status["is_healthy"]
        }
        
    except HTTPException:
        raise
    except Exception as e:
        logger.error(f"Erro ao buscar resumo: {e}")
        raise HTTPException(status_code=500, detail=str(e))

@app.get("/api/guias/buscar", tags=["Guias"])
@with_auto_reconnect
async def buscar_guias(
    data_inicio: Optional[str] = Query(None, description="Data inicial (YYYY-MM-DD)"),
    data_fim: Optional[str] = Query(None, description="Data final (YYYY-MM-DD)"),
    valor_min: Optional[float] = Query(None, description="Valor mínimo"),
    valor_max: Optional[float] = Query(None, description="Valor máximo"),
    limit: int = Query(100, ge=1, le=500)
):
    """
    Busca guias com filtros avançados
    """
    inicio = datetime.now()
    
    try:
        # Constrói query dinamicamente
        conditions = ["NroGsp IS NOT NULL"]
        params = []
        
        if data_inicio:
            conditions.append("DatEmissao >= %s")
            params.append(data_inicio)
        
        if data_fim:
            conditions.append("DatEmissao <= %s")
            params.append(data_fim)
        
        if valor_min is not None:
            conditions.append("VlrGuia >= %s")
            params.append(valor_min)
        
        if valor_max is not None:
            conditions.append("VlrGuia <= %s")
            params.append(valor_max)
        
        where_clause = " AND ".join(conditions)
        
        query = f"""
        SELECT 
            NroGsp,
            COUNT(*) as total_itens,
            SUM(VlrGuia) as valor_total,
            MIN(DatEmissao) as data_emissao
        FROM {config.full_table_name}
        WHERE {where_clause}
        GROUP BY NroGsp
        ORDER BY data_emissao DESC
        LIMIT {limit}
        """
        
        resultados = await async_db.execute_query(
            query,
            tuple(params) if params else None,
            use_cache=True
        )
        
        tempo_resposta = (datetime.now() - inicio).total_seconds() * 1000
        
        return {
            "filtros": {
                "data_inicio": data_inicio,
                "data_fim": data_fim,
                "valor_min": valor_min,
                "valor_max": valor_max
            },
            "total_guias": len(resultados),
            "guias": resultados,
            "tempo_resposta_ms": round(tempo_resposta, 2),
            "connection_healthy": connection_status["is_healthy"]
        }
        
    except Exception as e:
        logger.error(f"Erro na busca avançada: {e}")
        raise HTTPException(status_code=500, detail=str(e))

@app.get("/api/guias/exemplos", tags=["Guias"])
async def listar_guias_exemplo(limit: int = Query(10, ge=1, le=50)):
    """
    Lista números de GSP disponíveis para teste
    """
    try:
        query = f"""
        SELECT DISTINCT NroGsp, MAX(DatEmissao) as ultima_emissao
        FROM {config.full_table_name}
        WHERE NroGsp IS NOT NULL
        GROUP BY NroGsp
        ORDER BY ultima_emissao DESC
        LIMIT %s
        """
        
        resultados = await async_db.execute_query(query, (limit,))
        
        if not resultados:
            return {"message": "Nenhuma GSP encontrada", "guias": []}
        
        # Cria exemplo de uso com múltiplas GSPs
        exemplo_multiplas = ','.join([r['NroGsp'] for r in resultados[:3]])
        
        return {
            "total": len(resultados),
            "guias": resultados,
            "exemplos_uso": {
                "unica": f"/api/guia/{resultados[0]['NroGsp'] if resultados else 'GSP123'}",
                "multiplas": f"/api/guia/{exemplo_multiplas}"
            },
            "mensagem": "Use um destes números no endpoint /api/guia/{{nro_gsp}}",
            "connection_healthy": connection_status["is_healthy"]
        }
        
    except Exception as e:
        logger.error(f"Erro ao listar GSPs: {e}")
        raise HTTPException(status_code=500, detail=str(e))

# Para executar diretamente
if __name__ == "__main__":
    import uvicorn
    uvicorn.run(
        "main:app",
        host="0.0.0.0",
        port=8000,
        reload=True,
        log_level="info"
    )