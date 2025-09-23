import os
from dotenv import load_dotenv
from databricks import sql
import requests

# Carrega variáveis de ambiente
load_dotenv()

def test_databricks_config():
    """Testa e exibe as configurações do Databricks"""
    
    print("=" * 60)
    print("DIAGNÓSTICO DE CONEXÃO DATABRICKS")
    print("=" * 60)
    
    # 1. Verifica variáveis de ambiente
    print("\n1. VARIÁVEIS DE AMBIENTE:")
    print("-" * 40)
    
    hostname = os.getenv("DATABRICKS_SERVER_HOSTNAME")
    http_path = os.getenv("DATABRICKS_HTTP_PATH")
    token = os.getenv("DATABRICKS_ACCESS_TOKEN")
    
    print(f"HOSTNAME: {hostname if hostname else '❌ NÃO CONFIGURADO'}")
    print(f"HTTP_PATH: {http_path if http_path else '❌ NÃO CONFIGURADO'}")
    print(f"TOKEN: {'✅ Configurado' if token else '❌ NÃO CONFIGURADO'}")
    
    if token:
        print(f"  - Primeiros 10 chars: {token[:10]}...")
        print(f"  - Tamanho: {len(token)} caracteres")
    
    # 2. Extrai workspace ID do hostname
    print("\n2. ANÁLISE DO WORKSPACE:")
    print("-" * 40)
    
    if hostname:
        # Tenta extrair workspace ID
        if "azuredatabricks.net" in hostname:
            parts = hostname.split(".")
            if len(parts) > 0:
                print(f"Workspace derivado do hostname: {parts[0]}")
        
        # Tenta fazer uma requisição para validar o token
        print("\n3. TESTE DE AUTENTICAÇÃO:")
        print("-" * 40)
        
        try:
            # Monta URL para testar o token
            api_url = f"https://{hostname}/api/2.0/clusters/list"
            headers = {
                "Authorization": f"Bearer {token}"
            }
            
            response = requests.get(api_url, headers=headers, timeout=10)
            
            if response.status_code == 200:
                print("✅ Token válido - Autenticação bem-sucedida!")
            elif response.status_code == 403:
                print("❌ ERRO 403: Token inválido ou sem permissões")
                print(f"   Mensagem: {response.text[:200]}")
            elif response.status_code == 401:
                print("❌ ERRO 401: Token expirado ou inválido")
            else:
                print(f"❌ ERRO {response.status_code}: {response.text[:200]}")
                
        except Exception as e:
            print(f"❌ Erro ao testar autenticação: {str(e)}")
    
    # 4. Tenta conexão real
    print("\n4. TESTE DE CONEXÃO SQL:")
    print("-" * 40)
    
    if all([hostname, http_path, token]):
        try:
            print("Tentando conectar ao SQL Warehouse...")
            
            connection = sql.connect(
                server_hostname=hostname,
                http_path=http_path,
                access_token=token
            )
            
            print("✅ Conexão estabelecida com sucesso!")
            
            # Tenta uma query simples
            cursor = connection.cursor()
            cursor.execute("SELECT current_user() as user, current_database() as database")
            result = cursor.fetchone()
            
            print(f"\n5. INFORMAÇÕES DA SESSÃO:")
            print("-" * 40)
            print(f"Usuário conectado: {result[0]}")
            print(f"Database padrão: {result[1]}")
            
            cursor.close()
            connection.close()
            
        except Exception as e:
            print(f"❌ Erro na conexão SQL: {str(e)}")
            
            # Analisa o erro
            error_msg = str(e)
            if "does not belong to workspace" in error_msg:
                print("\n⚠️  PROBLEMA IDENTIFICADO:")
                print("   O usuário não tem acesso ao workspace especificado.")
                print("\n   SOLUÇÕES:")
                print("   1. Verifique se o hostname está correto")
                print("   2. Peça ao admin do workspace para adicionar seu usuário")
                print("   3. Gere um novo token no workspace correto")
                
                # Tenta extrair o workspace ID do erro
                import re
                workspace_match = re.search(r'workspace: (\d+)', error_msg)
                if workspace_match:
                    print(f"\n   Workspace ID mencionado no erro: {workspace_match.group(1)}")
                    
            elif "Invalid access token" in error_msg:
                print("\n⚠️  Token inválido ou expirado")
                print("   Gere um novo token no Databricks")
            
    else:
        print("❌ Configurações incompletas. Verifique o arquivo .env")
    
    print("\n" + "=" * 60)
    print("FIM DO DIAGNÓSTICO")
    print("=" * 60)

if __name__ == "__main__":
    test_databricks_config()