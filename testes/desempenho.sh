#!/usr/bin/env bash
# Experimentos de escalabilidade e desempenho E1–E9 (Parte 2).
# Cada execução sobe um cluster novo, roda o bench e guarda o resumo JSON e o
# CSV por operação em testes/resultados/desempenho/<E>/<config>_r<N>/.
#
#   bash testes/desempenho.sh              # todos
#   bash testes/desempenho.sh E1 E5        # alguns
#   REPETICOES=5 bash testes/desempenho.sh E2
#
# Parâmetros (variáveis de ambiente) para ambientes maiores:
#   E1_NOS="3 5 8 12"  E2_CLIENTES="1 2 4 8 16 32"  E4_ARQUIVOS="1000 5000 10000"
#   E7_VOLUMES="128 256 512" (MiB por nó)   DURACAO=8s (fase de cada medição)
source "$(dirname "$0")/lib.sh"

OUT_BASE="${RESULTADOS:-$ROOT/testes/resultados}/desempenho"
REPETICOES="${REPETICOES:-3}"
DURACAO="${DURACAO:-8s}"
E1_NOS="${E1_NOS:-3 5 8 12}"
E2_CLIENTES="${E2_CLIENTES:-1 2 4 8 16 32}"
E3_TAMANHOS="${E3_TAMANHOS:-4KiB 64KiB 1MiB 10MiB 100MiB}"
E4_ARQUIVOS="${E4_ARQUIVOS:-1000 5000 10000}"
E5_REPLICAS="${E5_REPLICAS:-1 2 3 4}"
E7_VOLUMES="${E7_VOLUMES:-128 256 512}"
KEY=0123456789abcdef0123456789abcdef
mkdir -p "$OUT_BASE"

# medir <dir> <rótulo> [flags do bench...]: escrita e depois leitura dos mesmos arquivos
medir() {
  local d="$1" label="$2"; shift 2
  mkdir -p "$d"
  $BENCH load -op write -label "$label" -prefix /exp -out "$d/write_ops.csv" -summary "$d/write.json" "$@" >/dev/null 2>"$d/write.err"
  $BENCH load -op read -label "$label" -prefix /exp -out "$d/read_ops.csv" -summary "$d/read.json" "$@" >/dev/null 2>"$d/read.err"
}

# cpu dos processos do cluster entre dois instantes (s de CPU)
cpu_cluster() { local t=0 f; for f in "$ROOT"/cluster/run/*.pid; do t=$(awk -v a="$t" -v b="$(cpu_s "$(cat "$f")")" 'BEGIN{print a+b}'); done; echo "$t"; }
cpu_master() { cpu_s "$(pid_de master)"; }

# --------------------------------------------------------------------------

e1() { # escalabilidade horizontal: mais nós, carga fixa (8 clientes, 10 MiB)
  for n in $E1_NOS; do
    for ((r = 1; r <= REPETICOES; r++)); do
      echo "E1 nós=$n r=$r"
      cluster_novo "$n"
      local d="$OUT_BASE/E1/nos${n}_r$r"
      local c0 m0; c0=$(cpu_cluster); m0=$(cpu_master)
      medir "$d" "nos=$n" -clients 8 -size 10MiB -count 3
      echo "cpu_cluster_s,$(awk -v a="$(cpu_cluster)" -v b="$c0" 'BEGIN{print a-b}')" >"$d/recursos.csv"
      echo "cpu_master_s,$(awk -v a="$(cpu_master)" -v b="$m0" 'BEGIN{print a-b}')" >>"$d/recursos.csv"
    done
  done
}

e2() { # escalabilidade de carga: mais clientes, 5 nós, arquivos de 1 MiB
  for c in $E2_CLIENTES; do
    for ((r = 1; r <= REPETICOES; r++)); do
      echo "E2 clientes=$c r=$r"
      cluster_novo 5
      medir "$OUT_BASE/E2/cli${c}_r$r" "clientes=$c" -clients "$c" -size 1MiB -duration "$DURACAO"
    done
  done
}

e3() { # tamanho dos arquivos: metadados x dados
  for s in $E3_TAMANHOS; do
    for ((r = 1; r <= REPETICOES; r++)); do
      echo "E3 tamanho=$s r=$r"
      cluster_novo 5
      local d="$OUT_BASE/E3/tam${s}_r$r"
      local m0; m0=$(cpu_master)
      medir "$d" "tamanho=$s" -clients 4 -size "$s" -duration "$DURACAO"
      echo "cpu_master_s,$(awk -v a="$(cpu_master)" -v b="$m0" 'BEGIN{print a-b}')" >"$d/recursos.csv"
    done
  done
}

e4() { # quantidade de arquivos e metadados
  for n in $E4_ARQUIVOS; do
    echo "E4 arquivos=$n"
    cluster_novo 5
    local d="$OUT_BASE/E4/arq$n"
    mkdir -p "$d"
    local por=$((n / 16))
    $BENCH load -op write -clients 16 -size 1KiB -count "$por" -prefix /meta -run m \
      -out "$d/insercao_ops.csv" -summary "$d/insercao.json" >/dev/null 2>"$d/insercao.err"
    {
      echo "metrica,valor"
      local t0 t1
      t0=$(agora_ms); $CL ls /meta >/dev/null; t1=$(agora_ms)
      echo "ls_com_stat_ms,$((t1 - t0))"
      local amostra; amostra=$($CL ls /meta | awk 'NR>1 {print $NF}' | head -20)
      t0=$(agora_ms); for f in $amostra; do $CL stat "$f" >/dev/null; done; t1=$(agora_ms)
      echo "stat_medio_ms,$(((t1 - t0) / 20))"
      echo "rss_mestre_MiB,$(rss_mb "$(pid_de master)")"
      echo "snapshot_mestre_KiB,$(du -k "$ROOT/cluster/data/master/master-state.json" | cut -f1)"
      t0=$(agora_ms)
      bash "$CLUSTER" restart-master >/dev/null
      until $CL ls / >/dev/null 2>&1; do sleep 0.05; done
      t1=$(agora_ms)
      echo "reinicio_mestre_ms,$((t1 - t0))"
      echo "rss_mestre_apos_reinicio_MiB,$(rss_mb "$(pid_de master)")"
    } >"$d/metadados.csv"
    cat "$d/metadados.csv"
  done
}

e5() { # custo da replicação: N = 1..4
  for n in $E5_REPLICAS; do
    for ((r = 1; r <= REPETICOES; r++)); do
      echo "E5 replicas=$n r=$r"
      REPLICAS=$n cluster_novo 5
      local d="$OUT_BASE/E5/rep${n}_r$r"
      medir "$d" "replicas=$n" -clients 4 -size 10MiB -count 3 -replicas "$n"
      echo "dados_originais_MiB,120" >"$d/recursos.csv"
      echo "disco_usado_MiB,$(uso_disco_mb)" >>"$d/recursos.csv"
    done
  done
}

e6() { # custo do hash e da criptografia
  mkdir -p "$OUT_BASE/E6"
  $BENCH cpu -out "$OUT_BASE/E6/cpu_etapas.json" >/dev/null
  for cifra in sem com; do
    for ((r = 1; r <= REPETICOES; r++)); do
      echo "E6 cifra=$cifra r=$r"
      cluster_novo 5
      local d="$OUT_BASE/E6/${cifra}_r$r"
      local c0; c0=$(cpu_cluster)
      if [[ $cifra == com ]]; then
        medir "$d" "cifra=$cifra" -clients 4 -size 10MiB -count 3 -key "$KEY"
      else
        medir "$d" "cifra=$cifra" -clients 4 -size 10MiB -count 3
      fi
      echo "cpu_cluster_s,$(awk -v a="$(cpu_cluster)" -v b="$c0" 'BEGIN{print a-b}')" >"$d/recursos.csv"
    done
  done
}

e7() { # recuperação em escala: volume perdido x banda de re-replicação x nós
  local cfgs="${E7_CONFIGS:-}"
  if [[ -z "$cfgs" ]]; then
    for v in $E7_VOLUMES; do cfgs+="$v:2:5 "; done
    for v in $E7_VOLUMES; do cfgs+="$v:8:5 "; done
    cfgs+="256:8:8"
  fi
  for c in $cfgs; do
    IFS=: read -r vol mr nos <<<"$c"
    echo "E7 volume_por_no=${vol}MiB max_repairs=$mr nos=$nos"
    MASTER_ARGS="-max-repairs $mr" cluster_novo "$nos"
    local d="$OUT_BASE/E7/vol${vol}_mr${mr}_nos${nos}"
    rm -rf "$d"; mkdir -p "$d"
    # volume total para que cada nó guarde ~vol MiB com 3 réplicas
    local total=$((vol * nos / 3)) arqs
    arqs=$((total / 8))
    $BENCH load -op write -clients 4 -size 8MiB -count $(((arqs + 3) / 4)) -prefix /vol -run v -summary "$d/carga_inicial.json" >/dev/null 2>&1
    $BENCH watch -interval 250ms -out "$d/cluster.csv" &
    local w=$!
    # leitura leve durante todo o experimento, para medir o impacto nos clientes
    $BENCH load -op read -clients 1 -duration 900s -prefix /vol -pause 200ms -timeout 10s -out "$d/leitura_ops.csv" -summary "$d/leitura.json" >/dev/null 2>&1 &
    local l=$!
    sleep 8
    echo "volume_MiB_no_perdido,$(volume_no_mb storage-2)" >"$d/parametros.csv"
    echo "max_repairs,$mr" >>"$d/parametros.csv"
    echo "nos,$nos" >>"$d/parametros.csv"
    evento "$d/eventos.csv" "FALHA: kill -9 storage-2"
    bash "$CLUSTER" kill storage-2 >/dev/null
    esperar_morto storage-2 60 && evento "$d/eventos.csv" "mestre declarou storage-2 morto"
    esperar_integro 1500 && evento "$d/eventos.csv" "replicação restabelecida" || evento "$d/eventos.csv" "TIMEOUT"
    sleep 5
    kill -TERM $l; wait $l 2>/dev/null
    kill $w; wait $w 2>/dev/null
    cp "$ROOT/cluster/logs/master.log" "$d/"
  done
}

volume_no_mb() { du -sk "$DATA/$1" | awk '{printf "%.1f", $1/1024}'; }

e8() { # entrada de um nó novo sob carga
  for ((r = 1; r <= REPETICOES; r++)); do
    echo "E8 r=$r"
    cluster_novo 5
    local d="$OUT_BASE/E8/r$r"
    rm -rf "$d"; mkdir -p "$d"
    $BENCH watch -interval 250ms -out "$d/cluster.csv" &
    local w=$!
    $BENCH load -op write -clients 4 -size 1MiB -duration 40s -prefix /e8 -out "$d/ops.csv" -summary "$d/carga.json" >/dev/null 2>&1 &
    local l=$!
    sleep 15
    evento "$d/eventos.csv" "nó storage-6 iniciado"
    bash "$CLUSTER" revive storage-6 >/dev/null
    esperar_vivos 6 30 && evento "$d/eventos.csv" "storage-6 descoberto (vivo no mestre)"
    local k
    for ((k = 0; k < 400; k++)); do
      if ls "$DATA/storage-6/"*.blk >/dev/null 2>&1; then
        evento "$d/eventos.csv" "storage-6 recebeu o primeiro bloco"; break
      fi
      sleep 0.05
    done
    wait $l
    kill $w; wait $w 2>/dev/null
    echo "blocos_storage-6_ao_final,$(ls "$DATA/storage-6/"*.blk 2>/dev/null | wc -l | tr -d ' ')" >"$d/parametros.csv"
  done
}

e9() { # desempenho sob falha: linha do tempo
  for ((r = 1; r <= REPETICOES; r++)); do
    echo "E9 r=$r"
    cluster_novo 5
    local d="$OUT_BASE/E9/r$r"
    rm -rf "$d"; mkdir -p "$d"
    $BENCH load -op write -clients 4 -size 1MiB -count 10 -prefix /e9 -run base >/dev/null 2>&1
    $BENCH watch -interval 250ms -out "$d/cluster.csv" &
    local w=$!
    # carga moderada (2 clientes, 80% leitura): a carga pesada (4 clientes, 50% escrita) gera
    # tantos arquivos novos que a re-replicação passa de 7 min (ver E9pesado_r1 no relatório)
    $BENCH load -op mixed -read-ratio 0.8 -clients 2 -size 1MiB -duration 150s -pause 100ms -timeout 10s -prefix /e9 -out "$d/ops.csv" -summary "$d/carga.json" >/dev/null 2>&1 &
    local l=$!
    sleep 30
    evento "$d/eventos.csv" "FALHA: kill -9 storage-2"
    bash "$CLUSTER" kill storage-2 >/dev/null
    esperar_morto storage-2 60 && evento "$d/eventos.csv" "mestre declarou storage-2 morto"
    esperar_integro 400 && evento "$d/eventos.csv" "replicação restabelecida" || evento "$d/eventos.csv" "TIMEOUT"
    wait $l
    kill $w; wait $w 2>/dev/null
    cp "$ROOT/cluster/logs/master.log" "$d/"
  done
}

# --------------------------------------------------------------------------

EXP=("$@")
[[ ${#EXP[@]} -gt 0 ]] || EXP=(E1 E2 E3 E5 E6 E9 E8 E7 E4)
for e in "${EXP[@]}"; do
  echo "=== $e — $(agora)"
  fn="$(echo "$e" | tr 'E' 'e')"
  "$fn"
  bash "$CLUSTER" stop >/dev/null
done
echo "fim — $(agora)"
