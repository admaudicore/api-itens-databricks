from datetime import datetime, timedelta
import hashlib
import json
import logging
from typing import Any, Optional, Tuple
from config import config

logger = logging.getLogger(__name__)

class CacheManager:
    """Gerenciador de cache para melhorar performance das queries"""
    
    def __init__(self, ttl: int = None, max_size: int = None):
        self._cache = {}
        self._timestamps = {}
        self._hit_count = {}
        self.ttl = ttl or config.CACHE_TTL
        self.max_size = max_size or config.CACHE_MAX_SIZE
        self.stats = {
            "hits": 0,
            "misses": 0,
            "evictions": 0
        }
    
    def get_key(self, query: str, params: Tuple = None) -> str:
        """Gera uma chave única para a query"""
        cache_str = f"{query}_{params}" if params else query
        return hashlib.md5(cache_str.encode()).hexdigest()
    
    def get(self, key: str) -> Optional[Any]:
        """Busca no cache se ainda válido"""
        if key in self._cache:
            # Verifica se não expirou
            if datetime.now() - self._timestamps[key] < timedelta(seconds=self.ttl):
                self.stats["hits"] += 1
                self._hit_count[key] = self._hit_count.get(key, 0) + 1
                logger.debug(f"Cache hit para key: {key[:8]}...")
                return self._cache[key]
            else:
                # Remove se expirou
                self._remove_key(key)
        
        self.stats["misses"] += 1
        return None
    
    def set(self, key: str, value: Any) -> None:
        """Armazena no cache com LRU eviction"""
        # Se atingiu o limite, remove o menos usado
        if len(self._cache) >= self.max_size:
            self._evict_lru()
        
        self._cache[key] = value
        self._timestamps[key] = datetime.now()
        self._hit_count[key] = 0
        logger.debug(f"Valor armazenado no cache para key: {key[:8]}...")
    
    def _remove_key(self, key: str) -> None:
        """Remove uma chave do cache"""
        if key in self._cache:
            del self._cache[key]
            del self._timestamps[key]
            if key in self._hit_count:
                del self._hit_count[key]
    
    def _evict_lru(self) -> None:
        """Remove o item menos recentemente usado"""
        if not self._cache:
            return
        
        # Encontra o item menos usado
        lru_key = min(self._hit_count.keys(), key=lambda k: self._hit_count[k])
        self._remove_key(lru_key)
        self.stats["evictions"] += 1
        logger.debug(f"Item removido do cache (LRU): {lru_key[:8]}...")
    
    def clear(self) -> None:
        """Limpa todo o cache"""
        self._cache.clear()
        self._timestamps.clear()
        self._hit_count.clear()
        logger.info("Cache completamente limpo")
    
    def get_stats(self) -> dict:
        """Retorna estatísticas do cache"""
        total_requests = self.stats["hits"] + self.stats["misses"]
        hit_rate = (self.stats["hits"] / total_requests * 100) if total_requests > 0 else 0
        
        return {
            "total_items": len(self._cache),
            "max_size": self.max_size,
            "ttl_seconds": self.ttl,
            "hits": self.stats["hits"],
            "misses": self.stats["misses"],
            "evictions": self.stats["evictions"],
            "hit_rate_percent": round(hit_rate, 2),
            "total_requests": total_requests
        }
    
    def get_hot_keys(self, limit: int = 10) -> list:
        """Retorna as chaves mais acessadas"""
        sorted_keys = sorted(
            self._hit_count.items(), 
            key=lambda x: x[1], 
            reverse=True
        )[:limit]
        
        return [
            {"key": k[:8] + "...", "hits": v} 
            for k, v in sorted_keys
        ]

# Instância global do cache
cache = CacheManager()