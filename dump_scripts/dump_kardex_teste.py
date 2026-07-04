# dump_kardex_janeiro.py
# Dump do KARDEX para o período 01/01 a 12/01/2026
import os
import sys
sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))

import pandas as pd
import firebirdsql
import config
from datetime import datetime

pd.set_option("display.max_columns", None)
pd.set_option("display.width", 1800)

OUTPUT_DIR = "output"
os.makedirs(OUTPUT_DIR, exist_ok=True)

CHARSETS = []
if getattr(config, "CHARSET", None):
    CHARSETS.append(config.CHARSET)
for cs in ["UTF8", "WIN1252", "ISO8859_1", "DOS850"]:
    if cs not in CHARSETS:
        CHARSETS.append(cs)


def connect_with(cs: str):
    conn = firebirdsql.connect(
        host=config.DB_HOST,
        port=int(str(config.DB_PORT or "3369")),
        database=config.DB_PATH,
        user=config.DB_USER,
        password=config.DB_PASSWORD,
        charset=cs,
    )
    return conn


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
        except KeyboardInterrupt:
            print("\n⚠️ Interrompido pelo usuário (Ctrl+C)")
            sys.exit(1)
        except Exception as e:
            error_msg = str(e)
            if "op_code" in error_msg:
                error_msg = f"Erro de comunicação Firebird (op_code)"
            elif "transliteration" in error_msg.lower():
                error_msg = "Charset incompatível"
            print(f"❌ {error_msg}")
            last_error = e
        finally:
            if conn:
                try:
                    conn.close()
                except:
                    pass
    raise Exception(f"Falhou com todos os charsets. Último erro: {last_error}")


def main():
    inicio = datetime.now()
    print("=" * 60)
    print("📊 DUMP KARDEX - PERÍODO 01/01 a 12/01/2026")
    print("=" * 60)
    
    sql_full = """
        SELECT 
            LOJA,
            CAST(DATA_MOVIMENTO AS DATE) AS DATA_MOVIMENTO,
            HORA_MOVIMENTO,
            CODIGO_PRODUTO,
            COD_GRADE,
            DESCRICAO,
            QTDE_ENTRADA,
            QTDE_SAIDA,
            TIPO,
            HISTORICO,
            NOME_USUARIO,
            PRECO_CUST,
            PRECO_VEND,
            COD_GRADE_COR,
            COD_GRADE_TAMANHO,
            NUMERO_PEDIDO
        FROM KARDEX
        WHERE CAST(DATA_MOVIMENTO AS DATE) BETWEEN '2026-01-01' AND '2026-01-12'
        ORDER BY DATA_MOVIMENTO, HORA_MOVIMENTO
    """
    
    try:
        print("\n📊 Lendo dados da tabela KARDEX...")
        df, charset_usado = exec_sql(sql_full)
        
        print(f"\n✅ Dados carregados com sucesso!")
        print(f"   • Charset: {charset_usado}")
        print(f"   • Linhas: {len(df):,}")
        print(f"   • Colunas: {len(df.columns)}")
        
        # Resumo por dia
        if len(df) > 0:
            print(f"\n📊 Resumo por dia:")
            resumo_dia = df.groupby('DATA_MOVIMENTO').size().reset_index(name='QTDE_REGISTROS')
            print(resumo_dia.to_string(index=False))
            
    except Exception as e:
        print(f"\n❌ ERRO FATAL: {e}")
        sys.exit(1)
    
    # Salvar em CSV (mais leve e não precisa de openpyxl)
    csv_path = os.path.join(OUTPUT_DIR, "KARDEX_JANEIRO.csv")
    
    print(f"\n💾 Salvando em CSV...")
    print(f"   Arquivo: {csv_path}")
    
    try:
        df.to_csv(csv_path, index=False, encoding='utf-8')
        tamanho_kb = os.path.getsize(csv_path) / 1024
        print(f"\n✅ Arquivo salvo com sucesso!")
        print(f"   • Tamanho: {tamanho_kb:.2f} KB")
    except Exception as e:
        print(f"\n❌ ERRO ao salvar: {e}")
        sys.exit(1)
    
    fim = datetime.now()
    duracao = (fim - inicio).total_seconds()
    
    print("\n" + "=" * 60)
    print(f"🏁 Concluído em {duracao:.1f} segundos")
    print("=" * 60)


if __name__ == "__main__":
    try:
        main()
    except KeyboardInterrupt:
        print("\n\n⚠️ Processo interrompido pelo usuário")
        sys.exit(1)