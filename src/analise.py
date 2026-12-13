"""
Etapa 3 - Análise: confere na parte guardada (2025) as hipóteses da exploração.

Lê a camada trusted e responde, para P1, P2 e P3 de analises/exploracao.qmd, se a
previsão feita com 2024 se repete em 2025. Em cada comparação:

  1. a menor diferença que mudaria a decisão está escrita AQUI, antes de qualquer
     cálculo (seção LIMIARES), com o motivo;
  2. a diferença vem com intervalo de 95% (bootstrap por município, semente fixa);
  3. o veredito segue o critério da aula (a ordem Q1<Q2<Q3<Q4 e a amplitude por quartil
     são informação, não entram no veredito; ver "Teste de sanidade das regras"):
       - confirmada:           o intervalo fica inteiro do lado previsto do limiar;
       - não confirmada:       o intervalo fica inteiro do outro lado;
       - os dados não decidem: o intervalo cruza o limiar.

Os grupos (quartis de volume e de valor recebido por PJ) são definidos só com 2024
e congelados: 2025 não escolhe nem os grupos nem os limiares.

Saída: resumo no terminal e data/analise/resultados.json, que o relatório lê.

Uso: uv run python src/analise.py
"""
import json
import sys
from pathlib import Path

import duckdb
import numpy as np

# ---------------------------------------------------------------------------
# LIMIARES, escritos antes de olhar 2025. Não mudam depois do resultado.
# ---------------------------------------------------------------------------
SEMENTE = 2026
N_BOOTSTRAP = 10_000
NIVEL = 95  # intervalo de 95%

# saldo_relativo = (recebido - pago) / (recebido + pago). Uma diferença de 0,01
# entre grupos é 1 ponto percentual do volume movimentado virando saldo. Abaixo
# disso, saber se o município é grande ou pequeno (P1) ou tem mais ou menos
# receita de empresas (P3) não mudaria nenhuma ação do gestor: seria ruído de
# arredondamento diante dos saldos típicos de -0,02 a -0,04 da exploração.
LIMIAR_DIFERENCA_GRUPOS = 0.01

# P1 e P3: a pergunta "o grupo ainda fica no negativo?" muda de resposta no zero,
# porque saldo 0 é o município pagar e receber o mesmo valor.
LIMIAR_SALDO_ZERO = 0.0

# P2: amplitude = maior menos menor mediana mensal. Em 2024 foi 0,008. Com 0,015
# (quase o dobro) a variação entre meses já seria grande o bastante para exigir
# ajuste sazonal no saldo, e é daí que vem o limite do quadro de hipóteses.
LIMIAR_AMPLITUDE_MENSAL = 0.015

# P3: em 2024, 2,4% dos meses-município de PJ_Q1 e 22,8% dos de PJ_Q4 tinham saldo
# positivo. 15% está entre os dois: abaixo disso PJ_Q4 voltaria a se parecer com
# os municípios que quase não recebem de empresas, e não valeria modelar a fatia PJ.
LIMIAR_PCT_POSITIVO = 15.0

# Teste de sanidade das regras: toda regra tem de conseguir confirmar o padrão de 2024
# de onde ela saiu, senão ela não testa nada. Duas exigências da primeira versão
# falhavam já em 2024 e por isso ficaram só como informação, fora do veredito:
#   - ordem estritamente crescente Q1 < Q2 < Q3 < Q4 (P1): só em 77% das reamostragens
#     de 2024, porque Q2 e Q3 ficam a 0,004 um do outro;
#   - amplitude de cada quartil abaixo do limiar (P2): com cerca de 54 municípios por
#     quartil o intervalo de 2024 já cruzava 0,015 em todos os quartis.
# O que decide P1 é Q4 acima de Q1 e Q4 ainda negativo; o que decide P2 é a amplitude
# do estado. A ordem e os quartis seguem nos resultados, para o leitor ver.
# Variação do saldo anual entre 2024 e 2025 de cada município, para o ranking:
# só variações de 0,01 ou mais em módulo contam como mudança relevante.
LIMIAR_VARIACAO_ANUAL = 0.01

ANO_EXPLORADO = 2024
ANO_GUARDADO = 2025
RAZAO_EXTREMO = 5  # mesma regra do diagnóstico: > 5x a mediana do próprio município

RAIZ = Path(__file__).resolve().parent.parent
TRUSTED = RAIZ / "data" / "trusted" / "pix_maranhao_trusted.parquet"
SAIDA = RAIZ / "data" / "analise" / "resultados.json"


def veredito(inf, sup, limiar, previsto):
    """Critério da aula. previsto: 'acima' ou 'abaixo' do limiar."""
    if previsto == "acima":
        if inf > limiar:
            return "confirmada"
        if sup < limiar:
            return "não confirmada"
    else:
        if sup < limiar:
            return "confirmada"
        if inf > limiar:
            return "não confirmada"
    return "os dados não decidem"


def combina(vereditos):
    """Previsão com várias partes: só confirma se todas confirmam."""
    if all(v == "confirmada" for v in vereditos):
        return "confirmada"
    if any(v == "não confirmada" for v in vereditos):
        return "não confirmada"
    return "os dados não decidem"


def intervalo(reps):
    alfa = (100 - NIVEL) / 2
    inf, sup = np.percentile(reps, [alfa, 100 - alfa])
    return float(inf), float(sup)


# ---------------------------------------------------------------------------
# Dado
# ---------------------------------------------------------------------------
def carregar():
    if not TRUSTED.exists():
        sys.exit(f"Falta {TRUSTED}. Rode antes: src/ingest.py e src/transform.py.")
    con = duckdb.connect()
    colunas_num = [
        c for (c,) in con.sql(f"SELECT column_name FROM (DESCRIBE SELECT * FROM '{TRUSTED}')").fetchall()
        if c.startswith(("VL_", "QT_"))
    ]
    razoes = ", ".join(f"{c} / median({c}) OVER (PARTITION BY Municipio) AS r_{c}" for c in colunas_num)
    maior = "GREATEST(" + ", ".join(f"r_{c}" for c in colunas_num) + ")"
    df = con.sql(f"""
        WITH r AS (
            SELECT *, YEAR(AnoMes) AS ano, MONTH(AnoMes) AS mes,
                   (VL_RecebedorPF + VL_RecebedorPJ + VL_PagadorPF + VL_PagadorPJ) AS volume_total,
                   {razoes}
            FROM '{TRUSTED}')
        SELECT Municipio_Ibge, Municipio, ano, mes, saldo_relativo, volume_total,
               VL_RecebedorPJ, VL_RecebedorPF, VL_PagadorPF, VL_PagadorPJ,
               ({maior} > {RAZAO_EXTREMO}) AS extremo
        FROM r ORDER BY Municipio_Ibge, ano, mes
    """).df()
    return df


def painel(df, ano, coluna, municipios):
    """Matriz município x mês (12 colunas) de uma coluna, na ordem de 'municipios'."""
    p = df[df["ano"] == ano].pivot(index="Municipio_Ibge", columns="mes", values=coluna)
    p = p.loc[municipios]
    assert p.shape[1] == 12 and not p.isna().any().any(), "painel incompleto"
    return p.to_numpy()


def quartis_2024(df, coluna):
    """Quartil de cada município pela mediana de 2024 (Q1 = menor). Só usa 2024."""
    d = df[df["ano"] == ANO_EXPLORADO]
    med = d.groupby("Municipio_Ibge")[coluna].median().sort_values(kind="stable")
    n = len(med)
    # mesma divisão do NTILE(4) da exploração: grupos de tamanho n//4, com o resto nos primeiros
    base, resto = divmod(n, 4)
    tamanhos = [base + (1 if i < resto else 0) for i in range(4)]
    rotulo = np.repeat([1, 2, 3, 4], tamanhos)
    return dict(zip(med.index, rotulo))


# ---------------------------------------------------------------------------
# Hipóteses
# ---------------------------------------------------------------------------
def testa(df, rotulo):
    """Roda P1, P2 e P3 em 2025 (e repete 2024 como conferência). Devolve um dict."""
    rng = np.random.default_rng(SEMENTE)
    municipios = np.sort(df["Municipio_Ibge"].unique())

    q_vol = quartis_2024(df, "volume_total")
    q_pj = quartis_2024(df, "VL_RecebedorPJ")
    g_vol = np.array([q_vol[m] for m in municipios])
    g_pj = np.array([q_pj[m] for m in municipios])

    out = {"rotulo": rotulo}
    for ano in (ANO_EXPLORADO, ANO_GUARDADO):
        S = painel(df, ano, "saldo_relativo", municipios)
        ext = painel(df, ano, "extremo", municipios).astype(bool) if rotulo == "sem extremos" else None
        if ext is not None:
            S = np.where(ext, np.nan, S)
        out[ano] = {}

        def mediana(x):
            return float(np.nanmedian(x))

        def pct_pos(x):
            v = x[~np.isnan(x)]
            return float(100 * np.mean(v > 0))

        # ---- P1: saldo por quartil de volume --------------------------------
        idx = {q: np.where(g_vol == q)[0] for q in (1, 2, 3, 4)}
        med = {q: mediana(S[idx[q]]) for q in idx}
        difs, monot, q4 = [], [], []
        for _ in range(N_BOOTSTRAP):
            m = {q: np.nanmedian(S[rng.choice(idx[q], len(idx[q]))]) for q in idx}
            difs.append(m[4] - m[1])
            q4.append(m[4])
            monot.append(m[1] < m[2] < m[3] < m[4])
        d_inf, d_sup = intervalo(difs)
        q4_inf, q4_sup = intervalo(q4)
        prop_ordem = float(np.mean(monot))
        v_ordem = ("confirmada" if prop_ordem >= NIVEL / 100
                   else "não confirmada" if prop_ordem <= 1 - NIVEL / 100
                   else "os dados não decidem")
        v1a = veredito(d_inf, d_sup, LIMIAR_DIFERENCA_GRUPOS, "acima")
        v1b = veredito(q4_inf, q4_sup, LIMIAR_SALDO_ZERO, "abaixo")
        out[ano]["P1"] = {
            "mediana_por_quartil": {f"Q{q}": med[q] for q in idx},
            "dif_Q4_menos_Q1": mediana(S[idx[4]]) - mediana(S[idx[1]]),
            "dif_ic": [d_inf, d_sup], "veredito_dif": v1a,
            "Q4_mediana_ic": [q4_inf, q4_sup], "veredito_Q4_negativo": v1b,
            "prop_ordem_crescente": prop_ordem, "veredito_ordem": v_ordem,
            "veredito": combina([v1a, v1b]),
        }

        # ---- P2: amplitude da mediana mensal --------------------------------
        def amplitude(M):
            med_mes = np.nanmedian(M, axis=0)
            return float(med_mes.max() - med_mes.min())

        todos = np.arange(len(municipios))
        amp_ref = amplitude(S)
        amps = [amplitude(S[rng.choice(todos, len(todos))]) for _ in range(N_BOOTSTRAP)]
        a_inf, a_sup = intervalo(amps)
        v2a = veredito(a_inf, a_sup, LIMIAR_AMPLITUDE_MENSAL, "abaixo")
        por_q, v2q = {}, []
        for q in idx:
            ref = amplitude(S[idx[q]])
            reps = [amplitude(S[rng.choice(idx[q], len(idx[q]))]) for _ in range(N_BOOTSTRAP)]
            i, s = intervalo(reps)
            v = veredito(i, s, LIMIAR_AMPLITUDE_MENSAL, "abaixo")
            mes_pico = int(np.nanargmax(np.nanmedian(S[idx[q]], axis=0)) + 1)
            por_q[f"Q{q}"] = {"amplitude": ref, "ic": [i, s], "mes_do_pico": mes_pico, "veredito": v}
            v2q.append(v)
        v2b = combina(v2q)
        meses = np.nanmedian(S, axis=0)
        out[ano]["P2"] = {
            "mediana_por_mes": [float(x) for x in meses],
            "amplitude": amp_ref, "ic": [a_inf, a_sup], "veredito_amplitude": v2a,
            "por_quartil": por_q, "veredito_quartis": v2b,
            "veredito": v2a,
        }

        # ---- P3: saldo por quartil de valor recebido por PJ ------------------
        jdx = {q: np.where(g_pj == q)[0] for q in (1, 4)}
        med3 = {q: mediana(S[jdx[q]]) for q in jdx}
        pos = {q: pct_pos(S[jdx[q]]) for q in jdx}
        difs3, pos4 = [], []
        for _ in range(N_BOOTSTRAP):
            s1 = S[rng.choice(jdx[1], len(jdx[1]))]
            s4 = S[rng.choice(jdx[4], len(jdx[4]))]
            difs3.append(np.nanmedian(s4) - np.nanmedian(s1))
            pos4.append(pct_pos(s4))
        e_inf, e_sup = intervalo(difs3)
        p_inf, p_sup = intervalo(pos4)
        v3a = veredito(e_inf, e_sup, LIMIAR_DIFERENCA_GRUPOS, "acima")
        v3b = veredito(p_inf, p_sup, LIMIAR_PCT_POSITIVO, "acima")
        out[ano]["P3"] = {
            "mediana_PJ_Q1": med3[1], "mediana_PJ_Q4": med3[4],
            "dif_Q4_menos_Q1": med3[4] - med3[1], "dif_ic": [e_inf, e_sup], "veredito_dif": v3a,
            "pct_positivo_PJ_Q1": pos[1], "pct_positivo_PJ_Q4": pos[4],
            "pct_positivo_Q4_ic": [p_inf, p_sup], "veredito_pct": v3b,
            "veredito": combina([v3a, v3b]),
        }
    return out


# ---------------------------------------------------------------------------
# Ranking das variações 2024 -> 2025, com e sem as linhas extremas
# ---------------------------------------------------------------------------
def ranking(df):
    def saldo_anual(d):
        g = d.assign(rec=d.VL_RecebedorPF + d.VL_RecebedorPJ, pag=d.VL_PagadorPF + d.VL_PagadorPJ)
        g = g.groupby(["Municipio", "ano"])[["rec", "pag"]].sum()
        return ((g.rec - g.pag) / (g.rec + g.pag)).unstack("ano")

    com = saldo_anual(df)
    sem = saldo_anual(df[~df["extremo"]])
    t = com.rename(columns={2024: "s24_com", 2025: "s25_com"}).join(
        sem.rename(columns={2024: "s24_sem", 2025: "s25_sem"}))
    t["var_com"] = t.s25_com - t.s24_com
    t["var_sem"] = t.s25_sem - t.s24_sem
    t["pos_com"] = t.var_com.abs().rank(ascending=False, method="min").astype(int)
    t["pos_sem"] = t.var_sem.abs().rank(ascending=False, method="min").astype(int)
    inverte = t[t.var_com * t.var_sem < 0]
    top_com = set(t[t.pos_com <= 10].index)
    top_sem = set(t[t.pos_sem <= 10].index)
    marcados = sorted(df[df.extremo].Municipio.unique())
    return {
        "linhas_extremas": int(df.extremo.sum()),
        "municipios_com_extremo": marcados,
        "mediana_variacao_estado": float(t.var_com.median()),
        "municipios_acima_do_limiar": int((t.var_com.abs() >= LIMIAR_VARIACAO_ANUAL).sum()),
        "top10_com": [(m, round(float(t.loc[m, "var_com"]), 4)) for m in t.sort_values("pos_com").index[:10]],
        "top10_sem": [(m, round(float(t.loc[m, "var_sem"]), 4)) for m in t.sort_values("pos_sem").index[:10]],
        "sinal_invertido": {m: [round(float(t.loc[m, "var_com"]), 4), round(float(t.loc[m, "var_sem"]), 4)]
                            for m in inverte.index},
        "saem_do_top10": sorted(top_com - top_sem),
        "entram_no_top10": sorted(top_sem - top_com),
        "arame_benedito": {m: {"var_com": round(float(t.loc[m, "var_com"]), 4),
                               "pos_com": int(t.loc[m, "pos_com"]),
                               "var_sem": round(float(t.loc[m, "var_sem"]), 4),
                               "pos_sem": int(t.loc[m, "pos_sem"])}
                           for m in ("ARAME", "BENEDITO LEITE") if m in t.index},
    }


def imprime(r):
    for rotulo in ("com extremos", "sem extremos"):
        x = r["hipoteses"][rotulo]
        print(f"\n=== Hipóteses ({rotulo}) ===")
        for ano in (ANO_EXPLORADO, ANO_GUARDADO):
            tag = "exploração (conferência)" if ano == ANO_EXPLORADO else "PARTE GUARDADA"
            p1, p2, p3 = x[ano]["P1"], x[ano]["P2"], x[ano]["P3"]
            print(f"-- {ano} {tag}")
            print("  P1 medianas Q1..Q4:", {k: round(v, 3) for k, v in p1["mediana_por_quartil"].items()},
                  "| Q4-Q1 =", round(p1["dif_Q4_menos_Q1"], 4), "IC", [round(v, 4) for v in p1["dif_ic"]],
                  "| Q4 IC", [round(v, 4) for v in p1["Q4_mediana_ic"]],
                  "| ordem", round(p1["prop_ordem_crescente"], 3), "->", p1["veredito"])
            print("  P2 amplitude =", round(p2["amplitude"], 4), "IC", [round(v, 4) for v in p2["ic"]],
                  "| quartis", {q: (round(v["amplitude"], 4), v["veredito"]) for q, v in p2["por_quartil"].items()},
                  "->", p2["veredito"])
            print("  P3 PJ_Q4-PJ_Q1 =", round(p3["dif_Q4_menos_Q1"], 4), "IC", [round(v, 4) for v in p3["dif_ic"]],
                  "| % positivo PJ_Q4 =", round(p3["pct_positivo_PJ_Q4"], 2), "IC",
                  [round(v, 2) for v in p3["pct_positivo_Q4_ic"]], "->", p3["veredito"])
    k = r["ranking"]
    print("\n=== Ranking 2024 -> 2025 ===")
    print(f"linhas extremas: {k['linhas_extremas']} | sinal invertido: {k['sinal_invertido']}")
    print("saem do top 10:", k["saem_do_top10"], "| entram:", k["entram_no_top10"])
    print("top 10 com:", k["top10_com"])
    print("top 10 sem:", k["top10_sem"])


def main():
    df = carregar()
    assert sorted(df["ano"].unique()) == [ANO_EXPLORADO, ANO_GUARDADO], "esperava 2024 e 2025"
    assert len(df) == 5208, f"esperava 5.208 linhas, vieram {len(df)}"
    resultado = {
        "limiares": {
            "semente": SEMENTE, "reamostragens": N_BOOTSTRAP, "nivel_ic": NIVEL,
            "diferenca_entre_grupos": LIMIAR_DIFERENCA_GRUPOS, "saldo_zero": LIMIAR_SALDO_ZERO,
            "amplitude_mensal": LIMIAR_AMPLITUDE_MENSAL, "pct_positivo": LIMIAR_PCT_POSITIVO,
            "variacao_anual": LIMIAR_VARIACAO_ANUAL,
        },
        "hipoteses": {"com extremos": testa(df, "com extremos"),
                      "sem extremos": testa(df, "sem extremos")},
        "ranking": ranking(df),
    }
    # chaves de ano viram texto no JSON
    SAIDA.parent.mkdir(parents=True, exist_ok=True)
    SAIDA.write_text(json.dumps(resultado, ensure_ascii=False, indent=2, default=str), encoding="utf-8")
    imprime(resultado)
    print(f"\nGravado em {SAIDA.relative_to(RAIZ)}")


if __name__ == "__main__":
    main()
