#!/usr/bin/env python3
"""Análise dos resultados da Parte 2: médias com IC de 95%, tabelas e gráficos.

    python3 testes/analise.py [diretório de resultados]

Lê testes/resultados/{funcionais,falhas,desempenho} e escreve em
testes/resultados/analise/: tabelas.md, metricas.json e os gráficos PNG.
"""
import csv
import glob
import json
import math
import os
import re
import statistics as st
import sys
from collections import defaultdict

import matplotlib

matplotlib.use("Agg")
import matplotlib.pyplot as plt  # noqa: E402
from scipy import stats  # noqa: E402

RES = sys.argv[1] if len(sys.argv) > 1 else os.path.join(os.path.dirname(__file__), "resultados")
OUT = os.path.join(RES, "analise")
os.makedirs(OUT, exist_ok=True)
MD = []
METRICAS = {}

plt.rcParams.update({"figure.figsize": (7, 4.2), "axes.grid": True, "grid.alpha": 0.3, "font.size": 10})
AZUL, LARANJA, VERDE, VERMELHO, CINZA = "#2a6fdb", "#e8833a", "#2e9e5b", "#d64545", "#777777"


# ---------------------------------------------------------------- utilidades
def ic95(valores):
    """(média, meia-largura do IC 95% pela t de Student, n)."""
    v = [x for x in valores if x is not None and not (isinstance(x, float) and math.isnan(x))]
    n = len(v)
    if n == 0:
        return float("nan"), float("nan"), 0
    m = st.mean(v)
    if n == 1:
        return m, float("nan"), 1
    h = stats.t.ppf(0.975, n - 1) * st.stdev(v) / math.sqrt(n)
    return m, h, n


def fmt(m, h, casas=1):
    if math.isnan(m):
        return "—"
    if math.isnan(h):
        return f"{m:.{casas}f}"
    return f"{m:.{casas}f} ± {h:.{casas}f}"


def tabela(cab, linhas):
    MD.append("| " + " | ".join(cab) + " |")
    MD.append("|" + "|".join(["---"] * len(cab)) + "|")
    for l in linhas:
        MD.append("| " + " | ".join(str(x) for x in l) + " |")
    MD.append("")


def ler_csv(p):
    if not os.path.exists(p):
        return []
    with open(p, newline="") as f:
        return list(csv.DictReader(f))


def ler_json(p):
    try:
        with open(p) as f:
            return json.load(f)
    except (OSError, json.JSONDecodeError):
        return None


def eventos(d):
    return [(int(r["ts_unix_ms"]), r["evento"]) for r in ler_csv(os.path.join(d, "eventos.csv"))]


def evento_ts(evs, padrao):
    for ts, e in evs:
        if re.search(padrao, e):
            return ts
    return None


def salvar(fig, nome):
    p = os.path.join(OUT, nome)
    fig.tight_layout()
    fig.savefig(p, dpi=130)
    plt.close(fig)
    return f"![{nome}](analise/{nome})"


# ------------------------------------------------------------ funcionais
def funcionais():
    linhas = ler_csv(os.path.join(RES, "funcionais", "resultado.csv"))
    if not linhas:
        return
    MD.append("## Testes funcionais\n")
    tabela(["ID", "Objetivo", "Esperado", "Status", "Observação"],
           [[l["id"], l["objetivo"], l["esperado"], l["status"], l["detalhe"]] for l in linhas])
    cont = defaultdict(int)
    for l in linhas:
        cont[l["status"]] += 1
    METRICAS["funcionais"] = dict(cont)
    MD.append(f"Total: {len(linhas)} testes — " + ", ".join(f"{v} {k}" for k, v in cont.items()) + ".\n")


# ------------------------------------------------------------ falhas
def serie_cluster(d):
    rows = []
    for r in ler_csv(os.path.join(d, "cluster.csv")):
        if r.get("error"):
            rows.append((int(r["ts_unix_ms"]), None))
            continue
        rows.append((int(r["ts_unix_ms"]), {k: int(r[k]) for k in
                                             ("alive", "suspect", "dead", "draining", "healthy", "under_replicated", "unavailable", "pending")}))
    return rows


def ops(d, nome="ops.csv"):
    out = []
    for r in ler_csv(os.path.join(d, nome)):
        out.append({"t": int(r["start_unix_ms"]), "op": r["op"], "lat": float(r["latency_ms"]),
                    "ok": r["ok"] == "true", "bytes": int(r["bytes"]), "err": r["err_class"]})
    return out


def analisar_falha(d):
    evs = eventos(d)
    t_f = evento_ts(evs, r"^FALHA")
    serie = serie_cluster(d)
    m = {"dir": os.path.basename(d)}
    if t_f is None:
        return m
    # detecção: primeiro instante em que algum nó aparece morto
    t_det = next((t for t, s in serie if t >= t_f and s and s["dead"] > 0), None)
    t_susp = next((t for t, s in serie if t >= t_f and s and (s["suspect"] > 0 or s["dead"] > 0)), None)
    degradado = [t for t, s in serie if t >= t_f and s and (s["under_replicated"] > 0 or s["unavailable"] > 0)]
    t_deg0 = degradado[0] if degradado else None
    # recuperação: último instante degradado + 1 amostra
    t_rec = None
    if degradado:
        depois = [t for t, s in serie if t > degradado[-1] and s]
        t_rec = depois[0] if depois else None
    if t_rec is None:
        t_rec = evento_ts(evs, r"restabelecid|substitu")
    m["deteccao_suspeito_s"] = (t_susp - t_f) / 1000 if t_susp else None
    m["deteccao_morto_s"] = (t_det - t_f) / 1000 if t_det else None
    m["recuperacao_s"] = (t_rec - t_f) / 1000 if t_rec else None
    m["janela_vulnerabilidade_s"] = (t_rec - t_deg0) / 1000 if (t_rec and t_deg0) else None
    m["max_sub_replicados"] = max((s["under_replicated"] for t, s in serie if t >= t_f and s), default=0)
    m["max_indisponiveis"] = max((s["unavailable"] for t, s in serie if t >= t_f and s), default=0)
    m["amostras_sem_resposta_do_mestre"] = sum(1 for t, s in serie if t >= t_f and s is None)
    params = {r[0]: r[1] for r in csv.reader(open(os.path.join(d, "parametros.csv")))} if os.path.exists(
        os.path.join(d, "parametros.csv")) else {}
    vol = params.get("volume_MiB_no_storage-2")
    if vol and t_rec and t_det:
        m["volume_perdido_MiB"] = float(vol)
        m["vazao_rereplicacao_MBps"] = float(vol) * 1.048576 / ((t_rec - t_det) / 1000) if t_rec > t_det else None
    o = ops(d)
    if o:
        fim = t_rec or o[-1]["t"]
        antes = [x for x in o if x["t"] < t_f]
        durante = [x for x in o if t_f <= x["t"] <= fim]
        m["disponibilidade_durante_%"] = 100 * sum(x["ok"] for x in durante) / len(durante) if durante else None
        m["ops_durante"] = len(durante)
        m["falhas_durante"] = sum(not x["ok"] for x in durante)
        falhas_ops = [x["t"] for x in o if x["t"] >= t_f and not x["ok"]]
        m["ops_com_erro"] = len(falhas_ops)
        m["ultima_op_com_erro_s"] = (max(falhas_ops) - t_f) / 1000 if falhas_ops else 0.0
        for nome, grupo in (("antes", antes), ("durante", durante)):
            lat = sorted(x["lat"] for x in grupo if x["ok"])
            if lat:
                m[f"lat_p50_{nome}_ms"] = lat[len(lat) // 2]
                m[f"lat_p95_{nome}_ms"] = lat[int(0.95 * (len(lat) - 1))]
    integ = []
    for nome in ("verify_base.json", "verify_carga.json"):
        v = ler_json(os.path.join(d, nome))
        if v:
            integ.append((v["ok"], v["files"]))
    if integ:
        ok, tot = sum(a for a, _ in integ), sum(b for _, b in integ)
        m["integridade_final"] = f"{ok}/{tot}"
        m["integridade_%"] = 100 * ok / tot if tot else None
    m["eventos"] = [(round((ts - t_f) / 1000, 2), e) for ts, e in evs]
    return m


def timeline(d, titulo, nome, opsfile="ops.csv"):
    o = ops(d, opsfile)
    if not o:
        return None
    evs = eventos(d)
    t_f = evento_ts(evs, r"^FALHA") or o[0]["t"]
    serie = serie_cluster(d)
    t0 = o[0]["t"]
    passo = 2000
    bins = defaultdict(lambda: {"ok": 0, "fail": 0, "lat": [], "bytes": 0})
    for x in o:
        b = (x["t"] - t0) // passo
        if x["ok"]:
            bins[b]["ok"] += 1
            bins[b]["lat"].append(x["lat"])
            bins[b]["bytes"] += x["bytes"]
        else:
            bins[b]["fail"] += 1
    xs = sorted(bins)
    tx = [(b * passo + passo / 2) / 1000 for b in xs]
    fig, (a1, a2, a3) = plt.subplots(3, 1, figsize=(8, 7.5), sharex=True)
    a1.plot(tx, [bins[b]["bytes"] / 1e6 / (passo / 1000) for b in xs], color=AZUL)
    a1.set_ylabel("vazão (MB/s)")
    a1.set_ylim(bottom=0)
    a1b = a1.twinx()
    a1b.bar(tx, [bins[b]["fail"] for b in xs], width=passo / 1000 * 0.8, color=VERMELHO, alpha=0.5)
    a1b.set_ylabel("falhas / 2 s", color=VERMELHO)
    a1b.set_ylim(0, max(1, max(bins[b]["fail"] for b in xs)) * 1.2)
    a1b.grid(False)
    p95 = [sorted(bins[b]["lat"])[int(0.95 * (len(bins[b]["lat"]) - 1))] if bins[b]["lat"] else float("nan") for b in xs]
    p50 = [st.median(bins[b]["lat"]) if bins[b]["lat"] else float("nan") for b in xs]
    a2.plot(tx, p50, color=VERDE, label="p50")
    a2.plot(tx, p95, color=LARANJA, label="p95")
    a2.set_ylabel("latência (ms)")
    a2.set_yscale("log")
    a2.legend(loc="upper left")
    ts = [(t - t0) / 1000 for t, s in serie if s]
    a3.plot(ts, [s["under_replicated"] for t, s in serie if s], color=LARANJA, label="sub-replicados")
    a3.plot(ts, [s["unavailable"] for t, s in serie if s], color=VERMELHO, label="indisponíveis")
    a3.plot(ts, [s["alive"] for t, s in serie if s], color=VERDE, label="nós vivos")
    a3.set_ylabel("arquivos / nós")
    a3.set_xlabel("tempo desde o início da carga (s)")
    a3.legend(loc="upper right", fontsize=8)
    marcas = [("falha", t_f, VERMELHO)]
    t_det = next((t for t, s in serie if t >= t_f and s and s["dead"] > 0), None)
    if t_det:
        marcas.append(("detecção", t_det, CINZA))
    t_rec = evento_ts(evs, r"restabelecid|substitu")
    if t_rec:
        marcas.append(("recuperação", t_rec, VERDE))
    for rot, t, cor in marcas:
        for a in (a1, a2, a3):
            a.axvline((t - t0) / 1000, color=cor, ls="--", lw=1)
        a1.text((t - t0) / 1000, a1.get_ylim()[1] * 0.95, " " + rot, color=cor, fontsize=8, va="top")
    a1.set_title(titulo)
    return salvar(fig, nome)


def falhas():
    base = os.path.join(RES, "falhas")
    if not os.path.isdir(base):
        return
    MD.append("## Testes de tolerância a falhas\n")
    por_teste = defaultdict(list)
    for d in sorted(glob.glob(os.path.join(base, "T*_r*"))):
        t = os.path.basename(d).split("_")[0]
        por_teste[t].append(analisar_falha(d))
    METRICAS["falhas"] = por_teste
    campos = [("deteccao_suspeito_s", "Detecção: suspeito (s)"), ("deteccao_morto_s", "Detecção: morto (s)"),
              ("recuperacao_s", "Recuperação completa (s)"), ("janela_vulnerabilidade_s", "Janela de vulnerabilidade (s)"),
              ("vazao_rereplicacao_MBps", "Vazão de re-replicação (MB/s)"), ("disponibilidade_durante_%", "Disponibilidade durante a falha (%)"),
              ("lat_p95_antes_ms", "Latência p95 antes (ms)"), ("lat_p95_durante_ms", "Latência p95 durante (ms)"),
              ("max_sub_replicados", "Máx. arquivos sub-replicados"), ("max_indisponiveis", "Máx. arquivos indisponíveis"),
              ("integridade_%", "Arquivos íntegros no fim (%)"),
              ("ops_com_erro", "Operações de cliente com erro após a falha"),
              ("ultima_op_com_erro_s", "Última operação com erro (s após a falha)")]
    linhas = []
    for t, runs in sorted(por_teste.items()):
        for chave, rot in campos:
            if t == "T08" and chave not in ("ops_com_erro", "ultima_op_com_erro_s", "integridade_%", "lat_p95_antes_ms"):
                continue
            vals = [r.get(chave) for r in runs if r.get(chave) is not None]
            if vals:
                m, h, n = ic95(vals)
                linhas.append([t, rot, fmt(m, h, 1), n])
    tabela(["Teste", "Métrica", "Média ± IC95%", "n"], linhas)
    for t, runs in sorted(por_teste.items()):
        MD.append(f"### {t} — linha do tempo ({runs[0]['dir']})\n")
        for rel, e in runs[0].get("eventos", []):
            MD.append(f"- t = {rel:+.2f} s — {e}")
        MD.append("")
    for t in ("T01", "T02", "T08", "T10"):
        d = os.path.join(base, f"{t}_r1")
        if os.path.isdir(d):
            img = timeline(d, f"{t}: carga contínua com falha", f"{t.lower()}_linha_do_tempo.png")
            if img:
                MD.append(img + "\n")


# ------------------------------------------------------------ desempenho
def resumo(d, fase):
    return ler_json(os.path.join(d, f"{fase}.json"))


def agrupar(exp, padrao):
    base = os.path.join(RES, "desempenho", exp)
    g = defaultdict(list)
    for d in sorted(glob.glob(os.path.join(base, "*_r*"))):
        m = re.match(padrao, os.path.basename(d))
        if m:
            g[m.group(1)].append(d)
    return g


def met(dirs, fase, campo):
    out = []
    for d in dirs:
        s = resumo(d, fase)
        if s and fase in s and s[fase]["ok"] > 0:
            out.append(s[fase][campo])
    return out


def recurso(d, chave):
    p = os.path.join(d, "recursos.csv")
    if not os.path.exists(p):
        return None
    for r in csv.reader(open(p)):
        if r[0] == chave:
            return float(r[1])
    return None


def curva(exp, padrao, xconv, rotx, nome, titulo, logx=False):
    g = agrupar(exp, padrao)
    if not g:
        return None, None
    xs = sorted(g, key=xconv)
    linhas = []
    res = {}
    fig, (a1, a2) = plt.subplots(1, 2, figsize=(10, 4))
    for fase, cor in (("write", AZUL), ("read", LARANJA)):
        mv, hv, ml, hl = [], [], [], []
        for x in xs:
            m, h, n = ic95(met(g[x], fase, "throughput_MBps"))
            l, hl_, _ = ic95(met(g[x], fase, "latency_ms_p95"))
            o, ho, _ = ic95(met(g[x], fase, "ops_per_s"))
            l50, h50, _ = ic95(met(g[x], fase, "latency_ms_avg"))
            ok, _, _ = ic95(met(g[x], fase, "success_rate"))
            mv.append(m); hv.append(0 if math.isnan(h) else h); ml.append(l); hl.append(0 if math.isnan(hl_) else hl_)
            linhas.append([x, "escrita" if fase == "write" else "leitura", fmt(m, h, 1), fmt(o, ho, 1), fmt(l50, h50, 0), fmt(l, hl_, 0),
                           f"{100 * ok:.1f}" if not math.isnan(ok) else "—", n])
            res.setdefault(x, {})[fase] = {"MBps": m, "ic": h, "ops_s": o, "lat_avg": l50, "lat_p95": l, "n": n}
        px = [xconv(x) for x in xs]
        a1.errorbar(px, mv, yerr=hv, marker="o", capsize=3, color=cor, label="escrita" if fase == "write" else "leitura")
        a2.errorbar(px, ml, yerr=hl, marker="o", capsize=3, color=cor, label="escrita" if fase == "write" else "leitura")
    for a in (a1, a2):
        a.set_xlabel(rotx)
        if logx:
            a.set_xscale("log")
        a.legend()
    a1.set_ylabel("vazão agregada (MB/s)")
    a2.set_ylabel("latência p95 (ms)")
    fig.suptitle(titulo)
    img = salvar(fig, nome)
    tabela([rotx, "Operação", "Vazão (MB/s)", "Ops/s", "Latência média (ms)", "Latência p95 (ms)", "Sucesso (%)", "n"], linhas)
    return img, res


def tamanho_bytes(s):
    m = re.match(r"(\d+)(KiB|MiB|GiB)?", s)
    mult = {"KiB": 1024, "MiB": 1024 ** 2, "GiB": 1024 ** 3, None: 1}[m.group(2)]
    return int(m.group(1)) * mult


def desempenho():
    base = os.path.join(RES, "desempenho")
    if not os.path.isdir(base):
        return
    MD.append("## Testes de escalabilidade e desempenho\n")
    D = {}

    MD.append("### E1 — Escalabilidade horizontal (8 clientes, arquivos de 10 MiB)\n")
    img, D["E1"] = curva("E1", r"nos(\d+)_r", int, "nós de armazenamento", "e1_nos.png", "E1: vazão x número de nós")
    if img:
        MD.append(img + "\n")
        xs = sorted(D["E1"], key=int)
        b = xs[0]
        linhas = []
        for x in xs:
            for fase in ("write", "read"):
                v = D["E1"][x][fase]["MBps"]
                s = v / D["E1"][b][fase]["MBps"]
                linhas.append([x, "escrita" if fase == "write" else "leitura", f"{s:.2f}", f"{s / (int(x) / int(b)):.2f}"])
        MD.append(f"Speedup e eficiência em relação a {b} nós:\n")
        tabela(["Nós", "Fase", "Speedup", "Eficiência"], linhas)
        g = agrupar("E1", r"nos(\d+)_r")
        tabela(["Nós", "CPU do mestre (s)", "CPU de todos os processos do cluster (s)"],
               [[x, fmt(*ic95([recurso(d, "cpu_master_s") for d in g[x]])[:2], 2),
                 fmt(*ic95([recurso(d, "cpu_cluster_s") for d in g[x]])[:2], 1)] for x in xs])

    MD.append("### E2 — Escalabilidade de carga (5 nós, arquivos de 1 MiB)\n")
    img, D["E2"] = curva("E2", r"cli(\d+)_r", int, "clientes simultâneos", "e2_clientes.png", "E2: vazão e latência x clientes", logx=True)
    if img:
        MD.append(img + "\n")

    MD.append("### E3 — Tamanho dos arquivos (5 nós, 4 clientes)\n")
    img, D["E3"] = curva("E3", r"tam(\w+?)_r", tamanho_bytes, "tamanho do arquivo (bytes)", "e3_tamanho.png", "E3: vazão e latência x tamanho", logx=True)
    if img:
        MD.append(img + "\n")
        g = agrupar("E3", r"tam(\w+?)_r")
        tabela(["Tamanho", "CPU do mestre na fase (s)"],
               [[x, fmt(*ic95([recurso(d, "cpu_master_s") for d in g[x]])[:2], 2)] for x in sorted(g, key=tamanho_bytes)])

    MD.append("### E5 — Custo da replicação (5 nós, 4 clientes, 10 MiB)\n")
    img, D["E5"] = curva("E5", r"rep(\d+)_r", int, "fator de replicação N", "e5_replicacao.png", "E5: vazão x fator de replicação")
    if img:
        MD.append(img + "\n")
        g = agrupar("E5", r"rep(\d+)_r")
        tabela(["N", "Espaço em disco (MiB) para 120 MiB de dados", "Sobrecarga (espaço ÷ dado)"],
               [[x, fmt(*ic95([recurso(d, "disco_usado_MiB") for d in g[x]])[:2], 1),
                 fmt(*ic95([recurso(d, "disco_usado_MiB") / 120 for d in g[x] if recurso(d, "disco_usado_MiB")])[:2], 2)]
                for x in sorted(g, key=int)])

    MD.append("### E6 — Custo do hash e da criptografia (5 nós, 4 clientes, 10 MiB)\n")
    g = agrupar("E6", r"(sem|com)_r")
    if g:
        linhas = []
        res = {}
        for x in ("sem", "com"):
            for fase in ("write", "read"):
                m, h, n = ic95(met(g[x], fase, "throughput_MBps"))
                c, hc, _ = ic95([resumo(d, fase)["client_cpu_s"] for d in g[x] if resumo(d, fase)])
                res[(x, fase)] = (m, c)
                linhas.append([f"{x} cifra", "escrita" if fase == "write" else "leitura", fmt(m, h, 1), fmt(c, hc, 2), n])
        tabela(["Configuração", "Fase", "Vazão (MB/s)", "CPU do cliente (s)", "n"], linhas)
        for fase in ("write", "read"):
            s, c = res[("sem", fase)], res[("com", fase)]
            MD.append(f"- {'Escrita' if fase == 'write' else 'Leitura'}: perda de vazão com cifra = "
                      f"{100 * (1 - c[0] / s[0]):.1f}%; CPU do cliente +{100 * (c[1] / s[1] - 1):.0f}%.")
        cpu = ler_json(os.path.join(base, "E6", "cpu_etapas.json"))
        if cpu:
            MD.append("")
            tabela(["Etapa (bloco de 4 MiB, 1 núcleo)", "MB/s"], [[k, f"{v:.0f}"] for k, v in cpu.items()])
        D["E6"] = {f"{k[0]}_{k[1]}": v for k, v in res.items()}

    MD.append("### E7 — Recuperação em escala\n")
    linhas = []
    pts = defaultdict(list)
    for d in sorted(glob.glob(os.path.join(base, "E7", "vol*"))):
        m = re.match(r"vol(\d+)_mr(\d+)_nos(\d+)", os.path.basename(d))
        vol, mr, nos = map(int, m.groups())
        a = analisar_falha(d)
        params = {r[0]: r[1] for r in csv.reader(open(os.path.join(d, "parametros.csv")))}
        perdido = float(params.get("volume_MiB_no_perdido", "nan"))
        rec = a.get("recuperacao_s")
        det = a.get("deteccao_morto_s")
        vz = perdido * 1.048576 / (rec - det) if rec and det and rec > det else None
        o = ops(d, "leitura_ops.csv")
        evs = eventos(d)
        t_f = evento_ts(evs, "^FALHA")
        t_r = evento_ts(evs, "restabelecid")
        lat_a = sorted(x["lat"] for x in o if x["ok"] and x["t"] < t_f)
        lat_d = sorted(x["lat"] for x in o if x["ok"] and t_f and t_r and t_f <= x["t"] <= t_r)
        p = lambda l: l[int(0.95 * (len(l) - 1))] if l else float("nan")
        linhas.append([f"{perdido:.0f}", mr, nos, f"{det:.1f}" if det else "—", f"{rec:.1f}" if rec else "—",
                       f"{vz:.2f}" if vz else "—", f"{p(lat_a):.0f}", f"{p(lat_d):.0f}"])
        if rec:
            pts[(mr, nos)].append((perdido, rec))
    if linhas:
        tabela(["Volume no nó perdido (MiB)", "Cópias por varredura", "Nós", "Detecção (s)", "Recuperação desde a falha (s)",
                "Vazão de re-replicação (MB/s)", "Leitura p95 antes (ms)", "Leitura p95 na recuperação (ms)"], linhas)
        fig, a = plt.subplots()
        for (mr, nos), v in sorted(pts.items()):
            v.sort()
            a.plot([x for x, _ in v], [y for _, y in v], marker="o", label=f"{mr} cópias/varredura, {nos} nós")
        a.set_xlabel("volume no nó perdido (MiB)")
        a.set_ylabel("tempo até replicação completa (s)")
        a.legend()
        a.set_title("E7: tempo de recuperação x volume perdido")
        MD.append(salvar(fig, "e7_recuperacao.png") + "\n")

    MD.append("### E8 — Entrada de nó novo sob carga\n")
    linhas = []
    for d in sorted(glob.glob(os.path.join(base, "E8", "r*"))):
        evs = eventos(d)
        t0 = evento_ts(evs, "iniciado")
        t1 = evento_ts(evs, "descoberto")
        t2 = evento_ts(evs, "primeiro bloco")
        o = ops(d)
        lat_a = sorted(x["lat"] for x in o if x["ok"] and t0 and x["t"] < t0)
        lat_d = sorted(x["lat"] for x in o if x["ok"] and t0 and x["t"] >= t0)
        p = lambda l: l[int(0.95 * (len(l) - 1))] if l else float("nan")
        linhas.append([os.path.basename(d), (t1 - t0) / 1000 if t1 else "—", (t2 - t0) / 1000 if t2 else "—",
                       f"{p(lat_a):.0f}", f"{p(lat_d):.0f}"])
    if linhas:
        desc = ic95([l[1] for l in linhas if l[1] != "—"])
        prim = ic95([l[2] for l in linhas if l[2] != "—"])
        tabela(["Execução", "Descoberta (s)", "Primeiro bloco (s)", "Escrita p95 antes (ms)", "Escrita p95 depois (ms)"], linhas)
        MD.append(f"Média: descoberta {fmt(desc[0], desc[1], 2)} s; primeiro bloco {fmt(prim[0], prim[1], 2)} s.\n")

    MD.append("### E9 — Desempenho sob falha\n")
    runs = [analisar_falha(d) for d in sorted(glob.glob(os.path.join(base, "E9", "r*")))]
    if runs:
        linhas = []
        for chave, rot in (("deteccao_morto_s", "Detecção (s)"), ("recuperacao_s", "Recuperação (s)"),
                           ("disponibilidade_durante_%", "Disponibilidade na janela (%)"),
                           ("lat_p50_antes_ms", "Latência p50 antes (ms)"), ("lat_p50_durante_ms", "Latência p50 durante (ms)"),
                           ("lat_p95_antes_ms", "Latência p95 antes (ms)"), ("lat_p95_durante_ms", "Latência p95 durante (ms)")):
            m, h, n = ic95([r.get(chave) for r in runs])
            linhas.append([rot, fmt(m, h, 1), n])
        tabela(["Métrica", "Média ± IC95%", "n"], linhas)
        img = timeline(os.path.join(base, "E9", "r1"), "E9: carga contínua (50% leitura) com queda de um nó", "e9_linha_do_tempo.png")
        if img:
            MD.append(img + "\n")
        METRICAS["E9"] = runs

    dp = os.path.join(base, "E9pesado_r1")
    if os.path.isdir(dp):
        a = analisar_falha(dp)
        serie = serie_cluster(dp)
        t_f = evento_ts(eventos(dp), "^FALHA")
        pico = max((s["under_replicated"] for t, s in serie if s and t >= t_f), default=0)
        fim = [s["under_replicated"] for t, s in serie if s][-1]
        dur = (serie[-1][0] - t_f) / 1000
        MD.append(f"E9 com carga pesada (4 clientes, 50% escrita, 1 execução): pico de {pico} arquivos sub-replicados; "
                  f"{dur:.0f} s após a falha ainda restavam {fim}. Disponibilidade na janela: "
                  f"{a.get('disponibilidade_durante_%', float('nan')):.1f}%.\n")
        img = timeline(dp, "E9 (carga pesada): re-replicação mais lenta que a chegada de arquivos", "e9_pesado_linha_do_tempo.png")
        if img:
            MD.append(img + "\n")

    MD.append("### E4 — Quantidade de arquivos e metadados\n")
    linhas = []
    for d in sorted(glob.glob(os.path.join(base, "E4", "arq*")), key=lambda p: int(re.sub(r"\D", "", os.path.basename(p)))):
        n = int(re.sub(r"\D", "", os.path.basename(d)))
        ins = resumo(d, "insercao")
        md = {r["metrica"]: r["valor"] for r in ler_csv(os.path.join(d, "metadados.csv"))}
        w = ins.get("write", {}) if ins else {}
        linhas.append([n, f"{w.get('ops_per_s', float('nan')):.1f}", f"{w.get('latency_ms_p95', float('nan')):.0f}",
                       md.get("ls_com_stat_ms", "—"), md.get("stat_medio_ms", "—"), md.get("reinicio_mestre_ms", "—"),
                       md.get("rss_mestre_MiB", "—"), md.get("snapshot_mestre_KiB", "—")])
        o = ops(d, "insercao_ops.csv")
        if o:
            pts.setdefault("e4", []).append((n, o))
    if linhas:
        tabela(["Arquivos", "Inserções/s", "Inserção p95 (ms)", "ls do diretório (ms)", "stat (ms)", "Reinício do mestre (ms)",
                "RSS do mestre (MiB)", "Snapshot (KiB)"], linhas)
        if pts.get("e4"):
            fig, a = plt.subplots()
            for n, o in pts["e4"]:
                o = sorted(o, key=lambda x: x["t"])
                k = max(1, len(o) // 50)
                xs = list(range(0, len(o), k))
                a.plot(xs, [st.mean(x["lat"] for x in o[i:i + k]) for i in xs], label=f"{n} arquivos")
            a.set_xlabel("arquivos já inseridos")
            a.set_ylabel("latência média da inserção (ms)")
            a.set_title("E4: latência de inserção cresce com o tamanho do snapshot")
            a.legend()
            MD.append(salvar(fig, "e4_insercao.png") + "\n")
    METRICAS["desempenho"] = {k: v for k, v in D.items() if v}


funcionais()
falhas()
desempenho()
with open(os.path.join(RES, "tabelas.md"), "w") as f:
    f.write("\n".join(MD) + "\n")
with open(os.path.join(OUT, "metricas.json"), "w") as f:
    json.dump(METRICAS, f, indent=2, ensure_ascii=False, default=str)
print(f"escrito {os.path.join(RES, 'tabelas.md')} e {OUT}/")
