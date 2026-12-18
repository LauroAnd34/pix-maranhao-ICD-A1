"""
Uso:
    uv run python src/catalogo.py
"""

import re
from pathlib import Path

import duckdb

DIR_GOLD = Path("data/gold")

if not (DIR_GOLD / "fato_pix_mensal.parquet").exists():
    raise SystemExit(f"{DIR_GOLD}/ não encontrado: rode antes o src/transform.py e o src/model.py")

con = duckdb.connect()


# 1. Uma view por fato, com as dimensões ao lado ---------------------------------

# Granularidade: um município em um mês (217 municípios x 24 meses = 5.208 linhas).
# Toda junção é de muitos para um.
con.sql("""
    CREATE VIEW pix_mensal AS
    SELECT f.municipio_sk,
           d.ano,
           d.mes,
           d.nome_mes,
           d.trimestre,
           d.semestre,
           m.codigo_ibge,
           m.nome_municipio,
           m.regiao,
           f.vl_pagador_pf,
           f.vl_pagador_pj,
           f.vl_recebedor_pf,
           f.vl_recebedor_pj,
           (f.vl_pagador_pf + f.vl_pagador_pj) AS vl_pago,
           (f.vl_recebedor_pf + f.vl_recebedor_pj) AS vl_recebido,
           f.vl_total,
           f.qt_pagador_pf,
           f.qt_pagador_pj,
           f.qt_recebedor_pf,
           f.qt_recebedor_pj,
           f.qt_total,
           f.qt_pes_pagador_pf,
           f.qt_pes_pagador_pj,
           f.qt_pes_recebedor_pf,
           f.qt_pes_recebedor_pj,
           f.saldo_relativo
    FROM 'data/gold/fato_pix_mensal.parquet' f
    JOIN 'data/gold/dim_data.parquet' d USING (data)
    JOIN 'data/gold/dim_municipio.parquet' m USING (municipio_sk)
""")

# Granularidade: um município em um ano (217 municípios x 2 anos = 434 linhas).
# Toda junção é de muitos para um.
con.sql("""
    CREATE VIEW pix_anual AS
    SELECT f.municipio_sk,
           f.ano,
           m.codigo_ibge,
           m.nome_municipio,
           m.regiao,
           f.meses,
           f.vl_recebido_anual,
           f.vl_pago_anual,
           f.vl_total_anual,
           f.qt_total_transacoes,
           f.saldo_relativo_anual
    FROM 'data/gold/fato_pix_anual_municipio.parquet' f
    JOIN 'data/gold/dim_municipio.parquet' m USING (municipio_sk)
""")


# 2. O catálogo de métricas ---------------------------------------------------------

CATALOGO = {
    "fatos": {
        "pix_mensal": {
            "granularidade": "um município em um mês",
            "dimensoes": ["ano", "mes", "nome_mes", "trimestre", "semestre",
                          "codigo_ibge", "nome_municipio", "regiao"],
        },
        "pix_anual": {
            "granularidade": "um município em um ano",
            "dimensoes": ["ano", "codigo_ibge", "nome_municipio", "regiao"],
        },
    },
    "metricas": {
        # --- KPIs de Gestão ---
        "valor_pago": {
            "fato": "pix_mensal",
            "formula": "SUM(vl_pago)",
            "filtro": "TRUE",
            "kpi": True,
        },
        "valor_recebido": {
            "fato": "pix_mensal",
            "formula": "SUM(vl_recebido)",
            "filtro": "TRUE",
            "kpi": True,
        },
        "saldo_relativo": {
            "fato": "pix_mensal",
            "formula": "(SUM(vl_recebido) - SUM(vl_pago)) / SUM(vl_total)",
            "filtro": "TRUE",
            "kpi": True,
        },
        "participacao_pj_recebido": {
            "fato": "pix_mensal",
            "formula": "SUM(vl_recebedor_pj) / SUM(vl_recebido)",
            "filtro": "TRUE",
            "kpi": True,
        },
        "transacoes": {
            "fato": "pix_mensal",
            "formula": "SUM(qt_total)",
            "filtro": "TRUE",
            "kpi": True,
        },

        # --- Métricas Auxiliares e de Diagnóstico (P1, P2, P3) ---
        "volume_movimentado_bruto": {
            "fato": "pix_mensal",
            "formula": "SUM(vl_total)",
            "filtro": "TRUE",
            "kpi": False,
        },
        "valor_recebedor_pj": {
            "fato": "pix_mensal",
            "formula": "SUM(vl_recebedor_pj)",
            "filtro": "TRUE",
            "kpi": False,
        },
        "valor_recebedor_pf": {
            "fato": "pix_mensal",
            "formula": "SUM(vl_recebedor_pf)",
            "filtro": "TRUE",
            "kpi": False,
        },
        "valor_pagador_pj": {
            "fato": "pix_mensal",
            "formula": "SUM(vl_pagador_pj)",
            "filtro": "TRUE",
            "kpi": False,
        },
        "valor_pagador_pf": {
            "fato": "pix_mensal",
            "formula": "SUM(vl_pagador_pf)",
            "filtro": "TRUE",
            "kpi": False,
        },
        "participacao_pj_pago": {
            "fato": "pix_mensal",
            "formula": "SUM(vl_pagador_pj) / SUM(vl_pago)",
            "filtro": "TRUE",
            "kpi": False,
        },
        "ticket_medio_geral": {
            "fato": "pix_mensal",
            "formula": "SUM(vl_total) / SUM(qt_total)",
            "filtro": "TRUE",
            "kpi": False,
        },
        # Semi-aditiva: média mensal de usuários pagadores PF (não soma no tempo)
        "media_mensal_pagadores_pf": {
            "fato": "pix_mensal",
            "formula": "AVG(qt_pes_pagador_pf)",
            "filtro": "TRUE",
            "kpi": False,
        },
        # Proporção de registros município-mês com saldo positivo (P1 e P3)
        "pct_meses_saldo_positivo": {
            "fato": "pix_mensal",
            "formula": "COUNT(*) FILTER (WHERE saldo_relativo > 0)::DOUBLE / COUNT(*)",
            "filtro": "TRUE",
            "kpi": False,
        },

        # Razão sobre a fato agregada (para conferência contra a atômica)
        "saldo_relativo_agregada": {
            "fato": "pix_anual",
            "formula": "(SUM(vl_recebido_anual) - SUM(vl_pago_anual)) / SUM(vl_total_anual)",
            "filtro": "TRUE",
            "kpi": False,
        },

        # --- Métricas Derivadas YoY (2025 vs 2024 para os 5 cartões de KPI) ---
        "valor_pago_yoy": {
            "base": "valor_pago",
            "deslocamento_meses": 12,
            "comparacao": "%",
            "kpi": False,
        },
        "valor_recebido_yoy": {
            "base": "valor_recebido",
            "deslocamento_meses": 12,
            "comparacao": "%",
            "kpi": False,
        },
        "saldo_relativo_yoy": {
            "base": "saldo_relativo",
            "deslocamento_meses": 12,
            "comparacao": "p.p.",
            "kpi": False,
        },
        "participacao_pj_recebido_yoy": {
            "base": "participacao_pj_recebido",
            "deslocamento_meses": 12,
            "comparacao": "p.p.",
            "kpi": False,
        },
        "transacoes_yoy": {
            "base": "transacoes",
            "deslocamento_meses": 12,
            "comparacao": "%",
            "kpi": False,
        },
    },
}


def sql_simples(metrica, agrupamento, recorte, nome):
    m = CATALOGO["metricas"][metrica]
    dimensoes = CATALOGO["fatos"][m["fato"]]["dimensoes"]
    assert set(agrupamento) <= set(dimensoes), f"{metrica} não se agrupa por {agrupamento}"
    colunas = ", ".join([*agrupamento, f"{m['formula']} AS {nome}"])
    return f"""SELECT {colunas} FROM {m['fato']}
        WHERE {m['filtro']} AND {recorte} GROUP BY ALL"""


def sql_derivada(metrica, agrupamento, recorte):
    m = CATALOGO["metricas"][metrica]
    assert "ano" in agrupamento, f"{metrica}: agrupe por ano e escolha a linha do período"
    assert not re.search(r"\b(ano|mes)\b", recorte), (
        f"{metrica}: o período vai no agrupamento, e não no recorte; escolha a linha depois")
    assert m["deslocamento_meses"] % 12 == 0 or "mes" in agrupamento, (
        f"{metrica}: agrupe também por mes")
    periodo = "ano * 12 + mes" if "mes" in agrupamento else "ano * 12"
    outras = [d for d in agrupamento if d not in ("ano", "mes")]
    juncao = " AND ".join([f"ant.periodo = atual.periodo - {m['deslocamento_meses']}",
                           *[f"ant.{d} = atual.{d}" for d in outras]])
    if m["comparacao"] == "p.p.":
        variacao = "100 * (atual.v - ant.v)"
    else:
        variacao = "100 * (atual.v / ant.v - 1)"
    colunas = ", ".join([f"atual.{d}" for d in agrupamento] + [f"{variacao} AS {metrica}"])
    return f"""WITH b AS (SELECT *, {periodo} AS periodo
                         FROM ({sql_simples(m['base'], agrupamento, recorte, 'v')}))
        SELECT {colunas} FROM b atual LEFT JOIN b ant ON {juncao}"""


def consulta(metricas, agrupamento=(), recorte="TRUE"):
    if isinstance(metricas, str):
        metricas = [metricas]
    partes = []
    for metrica in metricas:
        if "base" in CATALOGO["metricas"][metrica]:
            partes.append(f"({sql_derivada(metrica, agrupamento, recorte)})")
        else:
            partes.append(f"({sql_simples(metrica, agrupamento, recorte, metrica)})")
    juncao = " NATURAL JOIN " if agrupamento else " CROSS JOIN "
    resultado = con.sql("SELECT * FROM " + juncao.join(partes) + " ORDER BY ALL").df()
    if agrupamento or len(metricas) > 1:
        return resultado
    return resultado[metricas[0]].item()


# 3. A conferência antes de entrar no catálogo ------------------------------------

# 1) Soma dos 3 KPIs de volume contra a fato da gold lida diretamente (sem view)
gold_vp, gold_vr, gold_qt = con.sql("""
    SELECT
        SUM(vl_pagador_pf + vl_pagador_pj)   AS vp,
        SUM(vl_recebedor_pf + vl_recebedor_pj) AS vr,
        SUM(qt_total)                        AS qt
    FROM 'data/gold/fato_pix_mensal.parquet'
""").fetchall()[0]

pago_cat = consulta("valor_pago")
recebido_cat = consulta("valor_recebido")
transacoes_cat = consulta("transacoes")

assert abs(pago_cat - gold_vp) < 0.01, "valor_pago do catálogo não bate com a gold"
assert abs(recebido_cat - gold_vr) < 0.01, "valor_recebido do catálogo não bate com a gold"
assert abs(transacoes_cat - gold_qt) < 0.01, "transacoes do catálogo não bate com a gold"

# 2) Conferência específica de 2024 (~R$ 436,9 bi validados na Etapa 2)
pago_2024 = consulta("valor_pago", recorte="ano = 2024")
assert abs(pago_2024 - 436_900_000_000) < 100_000_000, f"pago 2024 inesperado: {pago_2024}"

# 3) Razão na fato agregada (pix_anual) contra a fato atômica (pix_mensal)
sr_agregada = consulta("saldo_relativo_agregada")
sr_atomica = consulta("saldo_relativo")
assert abs(sr_agregada - sr_atomica) < 1e-6, "saldo_relativo da agregada não bate com a atômica"

# 4) Conferência pelas partes de participacao_pj_recebido
vl_rec_pj = consulta("valor_recebedor_pj")
part_pj = consulta("participacao_pj_recebido")
assert abs((vl_rec_pj / recebido_cat) - part_pj) < 1e-9, "participacao_pj_recebido não fecha pelas partes"

if __name__ == "__main__":
    kpis = [nome for nome, meta in CATALOGO["metricas"].items() if meta.get("kpi")]
    yoy = [f"{k}_yoy" for k in kpis]
    resumo = consulta(kpis + yoy, ["ano"]).set_index("ano")

    print(f"Catálogo conferido contra a gold: {len(CATALOGO['metricas'])} métricas ({len(kpis)} KPIs).\n")
    print("Panorama 2024 vs 2025 (KPIs):")
    print(f"  {'Métrica (KPI)':<26} {'2024':>16} {'2025':>16} {'Variação YoY':>16}")
    print("  " + "-" * 76)

    for k in kpis:
        v24 = resumo.loc[2024, k]
        v25 = resumo.loc[2025, k]
        var = resumo.loc[2025, f"{k}_yoy"]
        comp = CATALOGO["metricas"][f"{k}_yoy"]["comparacao"]

        if k in ("valor_pago", "valor_recebido"):
            s24, s25 = f"R$ {v24 / 1e9:.2f} bi", f"R$ {v25 / 1e9:.2f} bi"
        elif k == "transacoes":
            s24, s25 = f"{v24 / 1e9:.2f} bi", f"{v25 / 1e9:.2f} bi"
        elif k == "participacao_pj_recebido":
            s24, s25 = f"{100 * v24:.2f}%", f"{100 * v25:.2f}%"
        else:  # saldo_relativo
            s24, s25 = f"{v24:.4f}", f"{v25:.4f}"

        s_var = f"{var:+.2f} {comp}"
        print(f"  {k:<26} {s24:>16} {s25:>16} {s_var:>16}")