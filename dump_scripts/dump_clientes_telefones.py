import os
import sys
from datetime import datetime

# Ajusta o path para encontrar o config.py na pasta pai
sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))

import pandas as pd
import firebirdsql
import config

pd.set_option("display.max_columns", None)
pd.set_option("display.width", 1800)

# Define a pasta de saída na raiz do projeto
parent_dir = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
OUTPUT_DIR = os.path.join(parent_dir, "output")
os.makedirs(OUTPUT_DIR, exist_ok=True)

CHARSETS = []
if getattr(config, "CHARSET", None):
    CHARSETS.append(config.CHARSET)
for cs in ["UTF8", "WIN1252", "ISO8859_1", "DOS850"]:
    if cs not in CHARSETS:
        CHARSETS.append(cs)

LIMIT_ROWS = None

def connect_with(cs: str):
    return firebirdsql.connect(
        host=config.DB_HOST,
        port=int(str(config.DB_PORT or "3369")),
        database=config.DB_PATH,
        user=config.DB_USER,
        password=config.DB_PASSWORD,
        charset=cs,
    )

def exec_sql(sql: str) -> tuple[pd.DataFrame, str]:
    last_error = None
    for idx, cs in enumerate(CHARSETS, 1):
        conn = None
        try:
            print(f"→ Tentativa {idx}/{len(CHARSETS)}: charset={cs}...", end=" ", flush=True)
            conn = connect_with(cs)
            df = pd.read_sql(sql, conn)
            print(f"✅ Sucesso! ({len(df)} linhas)")
            return df, cs
        except Exception as e:
            print(f"❌ Erro")
            last_error = e
        finally:
            if conn:
                try: conn.close()
                except: pass
    raise Exception(f"Falhou com todos os charsets. Último erro: {last_error}")

def main():
    inicio = datetime.now()
    print("=" * 60)
    print("📞 Iniciando dump de CLIENTES_TELEFONES")
    print("=" * 60)
    
    sql_full = "SELECT * FROM CLIENTES_TELEFONES"
    if LIMIT_ROWS:
        sql_full = f"SELECT FIRST {LIMIT_ROWS} * FROM CLIENTES_TELEFONES"
    
    try:
        df, charset_usado = exec_sql(sql_full)
        
        print(f"\n✅ Dados carregados: {len(df):,} linhas.")
        
        if len(df) > 0:
            print(f"\n📋 Preview (5 primeiras linhas):")
            print(df.head(5).to_string())
            
    except Exception as e:
        print(f"\n❌ ERRO FATAL: {e}")
        sys.exit(1)
    
    xlsx_path = os.path.join(OUTPUT_DIR, "CLIENTES_TELEFONES_FULL.xlsx")
    
    print(f"\n💾 Salvando em: {xlsx_path}")
    try:
        df.to_excel(xlsx_path, index=False, engine="openpyxl")
        tamanho_mb = os.path.getsize(xlsx_path) / (1024 * 1024)
        print(f"✅ Arquivo salvo ({tamanho_mb:.2f} MB)")
    except Exception as e:
        print(f"❌ ERRO ao salvar Excel: {e}")
    
    print("\n🏁 Concluído em " + str((datetime.now() - inicio).total_seconds())[:4] + "s")

if __name__ == "__main__":
    main()