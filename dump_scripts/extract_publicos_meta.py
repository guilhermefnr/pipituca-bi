import os
import sys
import unicodedata
from datetime import datetime
from collections import Counter

# RESOLUÇÃO DE PATH (padrão do projeto)
current_dir = os.path.dirname(os.path.abspath(__file__))
parent_dir = os.path.dirname(current_dir)
sys.path.insert(0, parent_dir)

import pandas as pd
import firebirdsql
import config

OUTPUT_DIR = os.path.join(parent_dir, "output")
os.makedirs(OUTPUT_DIR, exist_ok=True)

DATA_INICIO = "2025-07-01"   # início da operação atual
VIP_CORTE = 250.0            # régua da lista VIP
GERAR_XLSX_KOMMO = True      # False se não quiser mais o xlsx do CRM

# ---------------- HIGIENIZAÇÃO DE CONTATO (herdado do extract V7) ----------------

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

# ---------------- NORMALIZAÇÃO PADRÃO META ----------------

def normalizar_telefone_meta(d):
    """Recebe telefone já limpo (10-11 dígitos) e devolve +55DDD9XXXXXXXX."""
    if len(d) == 11:
        return "+55" + d
    if len(d) == 10:
        if d[2] in "6789":                    # celular antigo sem o 9º dígito
            return "+55" + d[:2] + "9" + d[2:]
        return "+55" + d                       # fixo: sobe assim mesmo
    return ""

def sem_acento(texto):
    if pd.isna(texto): return ""
    nfkd = unicodedata.normalize("NFKD", str(texto))
    return "".join(c for c in nfkd if not unicodedata.combining(c))

def norm_txt(texto):
    return sem_acento(texto).strip().lower()

def separar_nome(nome):
    partes = str(nome).strip().split() if pd.notna(nome) else []
    if not partes: return "", ""
    if len(partes) == 1: return norm_txt(partes[0]), ""
    return norm_txt(partes[0]), norm_txt(" ".join(partes[1:]))

# ---------------- PIPELINE ----------------

def main():
    inicio = datetime.now()
    print("=" * 80)
    print("🎯 EXTRAÇÃO + PÚBLICOS META ADS (pipeline unificado)")
    print("=" * 80)

    sql_base = f"""
    SELECT
        p.COD_CLIENTE, p.NOME_CLIENTE,
        p.TELEFONE AS TEL_PED, p.CELULAR AS CEL_PED,
        c.FONE AS TEL_CAD, c.CELULAR AS CEL_CAD,
        p.CPF, p.CPF_CNPJ, p.CIDADE, p.UF, p.VALOR_FINAL, p.DATA_VENDA,
        c.EMAIL
    FROM PEDIDOS p
    LEFT JOIN CLIENTES c ON p.COD_CLIENTE = c.CODIGO
    WHERE p.DATA_VENDA >= '{DATA_INICIO}' AND p.NOME_CLIENTE <> 'CONSUMIDOR FINAL'
    """

    sql_extras = "SELECT COD_CLIENTE, LIST(DISTINCT TELEFONE) as FONES_EXTRAS FROM CLIENTES_TELEFONES GROUP BY COD_CLIENTE"

    sql_interesses = f"""
    SELECT
        p.COD_CLIENTE,
        g.NOME_GRUPO AS CATEGORIA,
        m.NOME_MARCA AS MARCA_NOME
    FROM PEDIDOS p
    JOIN PEDITEM i ON p.CODIGO = i.NUMERO_PEDIDO
    JOIN PRODUTOS pr ON i.COD_INTERNO = pr.CODIGO
    LEFT JOIN GRUPOS g ON pr.GRUPO = g.CODIGO
    LEFT JOIN MARCAS m ON pr.MARCA = m.CODIGO
    WHERE p.DATA_VENDA >= '{DATA_INICIO}'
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
    except Exception as e:
        print(f"❌ Erro na consulta ao banco: {e}")
        sys.exit(1)

    df_base['DATA_VENDA'] = pd.to_datetime(df_base['DATA_VENDA'])
    extra_map = df_extras.set_index('COD_CLIENTE')['FONES_EXTRAS'].to_dict()

    print("⚙️ Analisando preferências de consumo por cliente...")
    cat_pref = df_interesses.groupby('COD_CLIENTE')['CATEGORIA'].apply(
        lambda x: Counter(x.dropna()).most_common(1)[0][0] if not x.dropna().empty else "").to_dict()
    marca_pref = df_interesses.groupby('COD_CLIENTE')['MARCA_NOME'].apply(
        lambda x: Counter(x.dropna()).most_common(1)[0][0] if not x.dropna().empty else "").to_dict()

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
        'DATA_VENDA': lambda x: ", ".join(sorted(list(set(x.dt.strftime('%m/%y'))),
                                                 key=lambda d: datetime.strptime(d, '%m/%y')))
    }).reset_index(drop=True)

    df_final = df_final.rename(columns={'DATA_VENDA': 'Recorrência',
                                        'VALOR_FINAL': 'TOTAL_VALOR_COMPRADO',
                                        'Doc_Limpo': 'Documento'})
    df_final['QTD_PEDIDOS'] = df_validos.groupby('CHAVE_UNICA')['DATA_VENDA'].count().values

    print(f"👥 Leads únicos consolidados: {len(df_final)}")

    # ---------------- SAÍDA 1 (opcional): XLSX estilo Kommo ----------------
    if GERAR_XLSX_KOMMO:
        cols_kommo = ['COD_CLIENTE', 'NOME_CLIENTE', 'Contato_Limpo', 'EMAIL', 'Documento',
                      'CIDADE', 'UF', 'Categoria_Preferida', 'Marca_Preferida',
                      'TOTAL_VALOR_COMPRADO', 'QTD_PEDIDOS', 'Recorrência']
        xlsx_path = os.path.join(OUTPUT_DIR, "BASE_KOMMO.xlsx")
        df_final[cols_kommo].sort_values(by="TOTAL_VALOR_COMPRADO", ascending=False)\
            .to_excel(xlsx_path, index=False)
        print(f"💾 XLSX CRM: {xlsx_path}")

    # ---------------- SAÍDAS 2 e 3: CSVs padrão Meta ----------------
    df_final['phone'] = df_final['Contato_Limpo'].apply(normalizar_telefone_meta)
    df_final[['fn', 'ln']] = df_final['NOME_CLIENTE'].apply(lambda n: pd.Series(separar_nome(n)))
    df_final['email'] = df_final['EMAIL'].apply(
        lambda e: norm_txt(e) if pd.notna(e) and "@" in str(e) else "")
    df_final['ct'] = df_final['CIDADE'].apply(norm_txt)
    df_final['st'] = df_final['UF'].apply(norm_txt)
    df_final['country'] = "br"
    df_final['value'] = df_final['TOTAL_VALOR_COMPRADO'].round(2)
    df_final['currency'] = "BRL"

    meta_ok = df_final[df_final['phone'] != ""].copy()
    cols_meta = ['phone', 'email', 'fn', 'ln', 'ct', 'st', 'country', 'value', 'currency']

    lal_path = os.path.join(OUTPUT_DIR, "meta_lal_valor.csv")
    meta_ok[cols_meta].to_csv(lal_path, index=False, encoding="utf-8")
    print(f"✅ Base 1 (LAL de Valor): {len(meta_ok)} contatos -> {lal_path}")

    vip = meta_ok[meta_ok['value'] >= VIP_CORTE]
    vip_path = os.path.join(OUTPUT_DIR, f"meta_vip_{int(VIP_CORTE)}.csv")
    vip[cols_meta].to_csv(vip_path, index=False, encoding="utf-8")
    print(f"✅ Base 2 (VIP >= R${VIP_CORTE:.0f}): {len(vip)} contatos -> {vip_path}")

    # ---------------- PERFIL VIP (insumo de criativo) ----------------
    print("\n👑 PERFIL DOS VIPs")
    print(f"Ticket médio: R$ {vip['value'].mean():.2f} | Mediana: R$ {vip['value'].median():.2f}")
    print("\nTop categorias:")
    print(vip['Categoria_Preferida'].value_counts().head(5).to_string())
    print("\nTop marcas:")
    print(vip['Marca_Preferida'].value_counts().head(5).to_string())

    print(f"\n🏁 Concluído em {(datetime.now() - inicio).total_seconds():.1f}s")

if __name__ == "__main__":
    main()