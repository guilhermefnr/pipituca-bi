import os
import sys
from datetime import datetime
from collections import Counter

# RESOLUÇÃO DE PATH
current_dir = os.path.dirname(os.path.abspath(__file__))
parent_dir = os.path.dirname(current_dir)
sys.path.insert(0, parent_dir)

import pandas as pd
import firebirdsql
import config

OUTPUT_DIR = os.path.join(parent_dir, "output")
os.makedirs(OUTPUT_DIR, exist_ok=True)

def clean_val(val):
    if pd.isna(val) or val is None: return ""
    return "".join(filter(str.isdigit, str(val)))

def is_valid_phone(phone_clean):
    if len(phone_clean) < 10 or len(phone_clean) > 11:
        return False
    if len(set(phone_clean)) <= 2: 
        return False
    return True

def get_best_phone(list_of_phones):
    candidates = [p for p in [clean_val(x) for x in list_of_phones] if is_valid_phone(p)]
    if not candidates: return ""
    mobiles = [p for p in candidates if len(p) == 11]
    return mobiles[0] if mobiles else candidates[0]

def main():
    inicio = datetime.now()
    print("=" * 80)
    print("🚀 BASE ELITE KOMMO V7: MARCA (SCHEMA OFICIAL) + PENTANGULAÇÃO")
    print("=" * 80)
    
    # SQL 1: Cadastro e Localização
    sql_base = """
    SELECT 
        p.COD_CLIENTE, p.NOME_CLIENTE, 
        p.TELEFONE AS TEL_PED, p.CELULAR AS CEL_PED,
        c.FONE AS TEL_CAD, c.CELULAR AS CEL_CAD,
        p.CPF, p.CPF_CNPJ, p.CIDADE, p.UF, p.VALOR_FINAL, p.DATA_VENDA,
        c.EMAIL
    FROM PEDIDOS p
    LEFT JOIN CLIENTES c ON p.COD_CLIENTE = c.CODIGO
    WHERE p.DATA_VENDA >= '2025-07-01' AND p.NOME_CLIENTE <> 'CONSUMIDOR FINAL'
    """

    # SQL 2: Telefones Extras
    sql_extras = "SELECT COD_CLIENTE, LIST(DISTINCT TELEFONE) as FONES_EXTRAS FROM CLIENTES_TELEFONES GROUP BY COD_CLIENTE"

    # SQL 3: Categorias e Marcas (Baseado estritamente no schema.xlsx)
    sql_interesses = """
    SELECT 
        p.COD_CLIENTE, 
        g.NOME_GRUPO AS CATEGORIA,
        m.NOME_MARCA AS MARCA_NOME
    FROM PEDIDOS p
    JOIN PEDITEM i ON p.CODIGO = i.NUMERO_PEDIDO
    JOIN PRODUTOS pr ON i.COD_INTERNO = pr.CODIGO
    LEFT JOIN GRUPOS g ON pr.GRUPO = g.CODIGO
    LEFT JOIN MARCAS m ON pr.MARCA = m.CODIGO
    WHERE p.DATA_VENDA >= '2025-07-01'
    """

    try:
        conn = firebirdsql.connect(
            host=config.DB_HOST, port=int(str(config.DB_PORT or "3369")),
            database=config.DB_PATH, user=config.DB_USER,
            password=config.DB_PASSWORD, charset="WIN1252"
        )
        print("📊 Coletando dados (Pedidos, Cadastro, Marcas e Categorias)...")
        df_base = pd.read_sql(sql_base, conn)
        df_extras = pd.read_sql(sql_extras, conn)
        df_interesses = pd.read_sql(sql_interesses, conn)
        conn.close()

        df_base['DATA_VENDA'] = pd.to_datetime(df_base['DATA_VENDA'])
        extra_map = df_extras.set_index('COD_CLIENTE')['FONES_EXTRAS'].to_dict()

        # Cálculo de Categoria e Marca Preferida por Frequência (Moda)
        print("⚙️ Analisando preferências de consumo por cliente...")
        cat_pref = df_interesses.groupby('COD_CLIENTE')['CATEGORIA'].apply(lambda x: Counter(x.dropna()).most_common(1)[0][0] if not x.dropna().empty else "").to_dict()
        marca_pref = df_interesses.groupby('COD_CLIENTE')['MARCA_NOME'].apply(lambda x: Counter(x.dropna()).most_common(1)[0][0] if not x.dropna().empty else "").to_dict()

        # Pentangulação de Contato
        def find_contact(row):
            sources = [row['TEL_PED'], row['CEL_PED'], row['TEL_CAD'], row['CEL_CAD']]
            extras = extra_map.get(row['COD_CLIENTE'], "")
            if extras: sources.extend(extras.split(','))
            return get_best_phone(sources)

        print("🧹 Consolidando faturamento e higienizando contatos...")
        df_base['Contato_Limpo'] = df_base.apply(find_contact, axis=1)
        df_base['Categoria_Preferida'] = df_base['COD_CLIENTE'].map(cat_pref).fillna("Não Identificado")
        df_base['Marca_Preferida'] = df_base['COD_CLIENTE'].map(marca_pref).fillna("Não Identificado")
        
        df_validos = df_base[df_base['Contato_Limpo'] != ""].copy()
        
        # Unificação por Documento > Telefone > Nome
        df_validos['Doc_Limpo'] = (df_validos['CPF'].fillna(df_validos['CPF_CNPJ'])).apply(clean_val)
        df_validos['CHAVE_UNICA'] = df_validos['Doc_Limpo']
        df_validos.loc[df_validos['CHAVE_UNICA'] == "", 'CHAVE_UNICA'] = df_validos['Contato_Limpo']
        df_validos.loc[df_validos['CHAVE_UNICA'] == "", 'CHAVE_UNICA'] = df_validos['NOME_CLIENTE'].str.upper().str.strip()

        # Agrupamento e Recorrência MM/YY
        df_final = df_validos.groupby('CHAVE_UNICA').agg({
            'COD_CLIENTE': lambda x: ", ".join(sorted(set(x.astype(str).str.split('.').str[0]))),
            'NOME_CLIENTE': 'first',
            'Contato_Limpo': 'first',
            'EMAIL': 'first',
            'Doc_Limpo': 'first',
            'CIDADE': 'first',
            'UF': 'first',
            'Categoria_Preferida': 'first',
            'Marca_Preferida': 'first',
            'VALOR_FINAL': 'sum',
            'DATA_VENDA': lambda x: ", ".join(sorted(list(set(x.dt.strftime('%m/%y'))), key=lambda d: datetime.strptime(d, '%m/%y')))
        }).reset_index(drop=True)

        df_final = df_final.rename(columns={'DATA_VENDA': 'Recorrência', 'VALOR_FINAL': 'TOTAL_VALOR_COMPRADO', 'Doc_Limpo': 'Documento'})
        df_final['QTD_PEDIDOS'] = df_validos.groupby('CHAVE_UNICA')['DATA_VENDA'].count().values

        # Ordem das colunas para facilitar importação no CRM
        cols = ['COD_CLIENTE', 'NOME_CLIENTE', 'Contato_Limpo', 'EMAIL', 'Documento', 
                'CIDADE', 'UF', 'Categoria_Preferida', 'Marca_Preferida', 'TOTAL_VALOR_COMPRADO', 'QTD_PEDIDOS', 'Recorrência']
        df_final = df_final[cols]

        xlsx_path = os.path.join(OUTPUT_DIR, "BASE_KOMMO.xlsx")
        df_final.sort_values(by="TOTAL_VALOR_COMPRADO", ascending=False).to_excel(xlsx_path, index=False)
        
        print(f"\n✅ SUCESSO! Base enriquecida gerada: {xlsx_path}")
        print(f"👥 Total de Leads Únicos: {len(df_final)}")

    except Exception as e:
        print(f"❌ Erro durante o processamento: {e}")

if __name__ == "__main__":
    main()