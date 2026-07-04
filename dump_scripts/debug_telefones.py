import os
import sys
from datetime import datetime

# Ajuste de Path
current_dir = os.path.dirname(os.path.abspath(__file__))
parent_dir = os.path.dirname(current_dir)
sys.path.insert(0, parent_dir)

import pandas as pd
import firebirdsql
import config

OUTPUT_DIR = os.path.join(parent_dir, "output")
os.makedirs(OUTPUT_DIR, exist_ok=True)

def main():
    inicio = datetime.now()
    print("=" * 80)
    print("🔍 RELATÓRIO COMPARATIVO DE FONTES DE CONTATO (PÓS 01/07/2025)")
    print("=" * 80)
    
    # Buscamos apenas clientes que compraram na sua nova operação
    sql_pedidos = """
    SELECT 
        COD_CLIENTE, 
        NOME_CLIENTE, 
        TELEFONE AS TEL_PEDIDO, 
        CELULAR AS CEL_PEDIDO,
        MAX(DATA_VENDA) AS ULTIMA_COMPRA
    FROM PEDIDOS
    WHERE DATA_VENDA >= '2025-07-01' AND NOME_CLIENTE <> 'CONSUMIDOR FINAL'
    GROUP BY COD_CLIENTE, NOME_CLIENTE, TELEFONE, CELULAR
    """

    # Buscamos TODOS os telefones extras (sem filtro de data, pois o join será pelo código)
    sql_extras = """
    SELECT 
        COD_CLIENTE, 
        LIST(DISTINCT TELEFONE) AS TELEFONES_EXTRAS 
    FROM CLIENTES_TELEFONES 
    GROUP BY COD_CLIENTE
    """
    
    try:
        conn = firebirdsql.connect(
            host=config.DB_HOST, port=int(str(config.DB_PORT or "3369")),
            database=config.DB_PATH, user=config.DB_USER,
            password=config.DB_PASSWORD, charset="WIN1252"
        )
        
        print("📊 Coletando dados de Pedidos recentes...")
        df_pedidos = pd.read_sql(sql_pedidos, conn)
        
        print("📞 Coletando todos os Telefones Extras...")
        df_extras = pd.read_sql(sql_extras, conn)
        conn.close()

        # Join das duas fontes
        print("⚙️ Cruzando informações...")
        df_comp = pd.merge(df_pedidos, df_extras, on='COD_CLIENTE', how='left')

        # Adiciona colunas de "Qualidade" (Contagem de dígitos)
        def count_digits(val):
            if pd.isna(val): return 0
            return len("".join(filter(str.isdigit, str(val))))

        df_comp['Dígitos_Tel_Pedido'] = df_comp['TEL_PEDIDO'].apply(count_digits)
        df_comp['Dígitos_Cel_Pedido'] = df_comp['CEL_PEDIDO'].apply(count_digits)
        
        # Salvamento
        xlsx_path = os.path.join(OUTPUT_DIR, "COMPARATIVO_CONTATOS_BRUTO.xlsx")
        df_comp.sort_values(by='ULTIMA_COMPRA', ascending=False).to_excel(xlsx_path, index=False)
        
        print(f"\n✅ Relatório gerado: {xlsx_path}")
        print(f"   • Total de Clientes na Operação Atual: {len(df_comp)}")
        print(f"   • Clientes com Fone Extra encontrado: {df_comp['TELEFONES_EXTRAS'].notna().sum()}")
        
    except Exception as e:
        print(f"❌ Erro: {e}")

if __name__ == "__main__":
    main()