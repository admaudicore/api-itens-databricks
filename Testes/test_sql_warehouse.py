import os
import time
import requests
from dotenv import load_dotenv
from databricks import sql
import signal
import sys

# Carrega variáveis de ambiente
load_dotenv()

def timeout_handler(signum, frame):
    print("\n⏰ Timeout! A conexão demorou muito para responder.")
    print("   Possíveis causas:")
    print("   - SQL Warehouse está parado ou iniciando")
    print("   - Problemas de rede/firewall")
    print("   - Warehouse sobrecarregado")
    sys.exit(1)

def test_warehouse_status():
    """Verifica o status do SQL Warehouse via API"""
    
    hostname = os.getenv("DATABRICKS_SERVER_HOSTNAME")
    token = os.getenv("DATABRICKS_ACCESS_TOKEN")
    http_path = os.getenv("DATABRICKS_HTTP_PATH")
    
    # Extrai o warehouse ID do HTTP path
    warehouse_id = None
    if http_path:
        parts = http_path.split("/")
        if len(parts) > 0:
            warehouse_id = parts[-1]
    
    print("=" * 60)
    print("TESTE DETALHADO DO SQL WAREHOUSE")
    print("=" * 60)
    
    print(f"\n📊 Warehouse ID: {warehouse_id}")
    print(f"🌐 Hostname: {hostname}")
    
    if hostname and token and warehouse_id:
        # 1. Verifica status do warehouse via API
        print("\n1. VERIFICANDO STATUS DO WAREHOUSE VIA API:")
        print("-" * 40)
        
        api_url = f"https://{hostname}/api/2.0/sql/warehouses/{warehouse_id}"
        headers = {"Authorization": f"Bearer {token}"}
        
        try:
            response = requests.get(api_url, headers=headers, timeout=10)
            
            if response.status_code == 200:
                warehouse_info = response.json()
                state = warehouse_info.get('state', 'UNKNOWN')
                
                print(f"✅ Warehouse encontrado!")
                print(f"   Nome: {warehouse_info.get('name', 'N/A')}")
                print(f"   Estado: {state}")
                print(f"   Tamanho: {warehouse_info.get('cluster_size', 'N/A')}")
                print(f"   Tipo: {warehouse_info.get('warehouse_type', 'N/A')}")
                
                if state == "RUNNING":
                    print("   ✅ Warehouse está RODANDO - Pronto para conexões!")
                elif state == "STOPPED":
                    print("   ⚠️ Warehouse está PARADO - Precisa ser iniciado!")
                    print("\n   SOLUÇÃO: Inicie o warehouse no Databricks UI ou via API")
                elif state == "STARTING":
                    print("   ⏳ Warehouse está INICIANDO - Aguarde alguns minutos")
                else:
                    print(f"   ❓ Estado inesperado: {state}")
                    
            elif response.status_code == 404:
                print("❌ Warehouse não encontrado!")
                print("   Verifique se o warehouse_id está correto no .env")
            elif response.status_code == 403:
                print("❌ Sem permissão para acessar este warehouse")
                print("   Solicite acesso ao administrador")
            else:
                print(f"❌ Erro {response.status_code}: {response.text[:200]}")
                
        except requests.exceptions.Timeout:
            print("❌ Timeout ao verificar status do warehouse")
        except Exception as e:
            print(f"❌ Erro ao verificar status: {str(e)}")
    
        # 2. Testa conexão SQL com timeout
        print("\n2. TESTANDO CONEXÃO SQL (timeout de 30 segundos):")
        print("-" * 40)
        
        # Configura timeout de 30 segundos
        signal.signal(signal.SIGALRM, timeout_handler)
        signal.alarm(30)
        
        try:
            print("Conectando ao SQL Warehouse...")
            start_time = time.time()
            
            connection = sql.connect(
                server_hostname=hostname,
                http_path=http_path,
                access_token=token,
                # Adiciona configurações de timeout
                http_headers={"Connection": "keep-alive"},
                _socket_timeout=30
            )
            
            elapsed = time.time() - start_time
            print(f"✅ Conexão estabelecida em {elapsed:.2f} segundos!")
            
            # Cancela o timeout
            signal.alarm(0)
            
            # Testa uma query simples
            cursor = connection.cursor()
            cursor.execute("SELECT 1 as test, current_timestamp() as timestamp")
            result = cursor.fetchone()
            
            print(f"\n3. TESTE DE QUERY:")
            print("-" * 40)
            print(f"✅ Query executada com sucesso!")
            print(f"   Resultado: {result[0]}")
            print(f"   Timestamp: {result[1]}")
            
            # Testa acesso ao catálogo
            print(f"\n4. TESTANDO ACESSO AO CATÁLOGO:")
            print("-" * 40)
            
            catalog = os.getenv("CATALOG_NAME", "geap_prod")
            schema = os.getenv("SCHEMA_NAME", "003_gld_guias")
            table = os.getenv("TABLE_NAME", "itens_detalhes")
            
            try:
                cursor.execute(f"SELECT COUNT(*) FROM {catalog}.{schema}.{table} LIMIT 1")
                count = cursor.fetchone()[0]
                print(f"✅ Acesso ao catálogo OK!")
                print(f"   Tabela: {catalog}.{schema}.{table}")
                print(f"   Registros: {count}")
            except Exception as e:
                print(f"❌ Erro ao acessar tabela: {str(e)}")
                print("   Verifique se o catálogo, schema e tabela estão corretos no .env")
            
            cursor.close()
            connection.close()
            
        except Exception as e:
            signal.alarm(0)  # Cancela o timeout
            error_msg = str(e)
            
            print(f"❌ Erro na conexão: {error_msg[:500]}")
            
            # Análise específica do erro
            if "does not belong to workspace" in error_msg:
                print("\n⚠️ PROBLEMA: Usuário sem acesso ao workspace")
                print("   SOLUÇÃO: Peça ao admin para adicionar seu usuário")
            elif "Timeout" in error_msg or "timed out" in error_msg.lower():
                print("\n⚠️ PROBLEMA: Conexão muito lenta ou warehouse não responde")
                print("   SOLUÇÕES:")
                print("   1. Verifique se o warehouse está rodando")
                print("   2. Tente novamente em alguns minutos")
                print("   3. Verifique configurações de rede/firewall")
            elif "Connection refused" in error_msg:
                print("\n⚠️ PROBLEMA: Conexão recusada")
                print("   SOLUÇÕES:")
                print("   1. Verifique se o HTTP path está correto")
                print("   2. Confirme se o warehouse está ativo")
    
    print("\n" + "=" * 60)
    print("FIM DO DIAGNÓSTICO")
    print("=" * 60)

if __name__ == "__main__":
    # No Windows, use threading timer ao invés de signal
    if sys.platform == "win32":
        import threading
        
        def windows_timeout():
            print("\n⏰ Timeout! A conexão demorou muito para responder.")
            print("   O warehouse pode estar parado ou iniciando.")
            os._exit(1)
        
        timer = threading.Timer(30, windows_timeout)
        timer.start()
        
        try:
            test_warehouse_status()
            timer.cancel()
        except Exception as e:
            timer.cancel()
            print(f"Erro: {e}")
    else:
        test_warehouse_status()