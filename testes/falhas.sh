#!/usr/bin/env bash
# Testes de tolerância a falhas (Parte 2). Procedimento de cada execução:
#  1. grava um conjunto conhecido de arquivos (/base, conteúdo determinístico);
#  2. inicia carga contínua de leitura e escrita (/carga) e o monitor do cluster;
#  3. injeta a falha anotando a hora exata (eventos.csv);
#  4. espera a detecção e a re-replicação (cluster.csv);
#  5. baixa todos os arquivos e confere os hashes (verify_*.json).
#
#   bash testes/falhas.sh                 # todos
#   bash testes/falhas.sh T01 T04         # alguns
#   REPETICOES=5 bash testes/falhas.sh T01
#
# Saída: testes/resultados/falhas/<TESTE>_r<N>/
source "$(dirname "$0")/lib.sh"

OUT_BASE="${RESULTADOS:-$ROOT/testes/resultados}/falhas"
REPETICOES="${REPETICOES:-3}"
mkdir -p "$OUT_BASE"

# --------------------------------------------------------------------------
# Peças comuns

preparar() { # <dir>: cluster novo, conjunto base e monitor
  D="$1"
  rm -rf "$D"; mkdir -p "$D"
  cluster_novo "$N_NOS"
  $BENCH load -clients 4 -op write -size 1MiB -count 8 -prefix /base -run b1 -summary "$D/base1.json" >/dev/null
  $BENCH load -clients 4 -op write -size 6MiB -count 1 -prefix /base -run b6 -summary "$D/base6.json" >/dev/null
  $BENCH watch -interval 250ms -out "$D/cluster.csv" &
  WATCH=$!
  CARGA=""
  evento "$D/eventos.csv" "conjunto base gravado (36 arquivos, 56 MiB)"
}

carga() { # <dir> <duração>: carga contínua (90% leitura) em segundo plano
  $BENCH load -clients 2 -op mixed -read-ratio 0.9 -size 256KiB -duration "$2" -pause 250ms \
    -timeout 10s -prefix /carga -run c -out "$1/ops.csv" -summary "$1/carga.json" >"$1/carga.out" 2>&1 &
  CARGA=$!
  # semente para as leituras
  sleep 2
}

parar_carga() { kill -TERM "$CARGA" 2>/dev/null; wait "$CARGA" 2>/dev/null || true; }

finalizar() { # <dir>
  local d="$1"
  $BENCH verify -prefix /base -out "$d/verify_base.json" >/dev/null 2>&1
  local vc="sem carga"
  if [[ -n "$CARGA" ]]; then
    $BENCH verify -prefix /carga -out "$d/verify_carga.json" >/dev/null 2>&1
    vc="$(jq_rate "$d/verify_carga.json")"
  fi
  evento "$d/eventos.csv" "verificação final: base=$(jq_rate "$d/verify_base.json") carga=$vc"
  kill "$WATCH" 2>/dev/null; wait "$WATCH" 2>/dev/null || true
  $CL status >"$d/status_final.txt" 2>&1 || true
  bash "$CLUSTER" stop >/dev/null
  mkdir -p "$d/logs"; cp "$ROOT"/cluster/logs/*.log "$d/logs/"
}

jq_rate() { python3 -c "import json,sys; d=json.load(open(sys.argv[1])); print(str(d['ok'])+'/'+str(d['files']))" "$1" 2>/dev/null || echo "?"; }

# arquivos e réplicas que um nó guarda (para estimar o volume a recuperar)
volume_no() { du -sk "$DATA/$1" 2>/dev/null | awk '{printf "%.1f", $1/1024}'; }

# --------------------------------------------------------------------------

t01() { # queda de 1 nó (kill -9) sob carga
  preparar "$1"; local d="$1"
  carga "$d" 300s
  sleep 8
  echo "volume_MiB_no_storage-2,$(volume_no storage-2)" >"$d/parametros.csv"
  evento "$d/eventos.csv" "FALHA: kill -9 storage-2"
  bash "$CLUSTER" kill storage-2 >/dev/null
  esperar_morto storage-2 60 && evento "$d/eventos.csv" "mestre declarou storage-2 morto"
  esperar_integro 400 && evento "$d/eventos.csv" "replicação restabelecida (status sem sub-replicados)" ||
    evento "$d/eventos.csv" "TIMEOUT esperando recuperação"
  sleep 5; parar_carga
  finalizar "$d"
}

t02() { # queda simultânea de 2 nós (N-1 com N=3)
  preparar "$1"; local d="$1"
  carga "$d" 400s
  sleep 8
  echo "volume_MiB_nos,$(volume_no storage-2)+$(volume_no storage-4)" >"$d/parametros.csv"
  evento "$d/eventos.csv" "FALHA: kill -9 storage-2 e storage-4"
  bash "$CLUSTER" kill storage-2 >/dev/null; bash "$CLUSTER" kill storage-4 >/dev/null
  esperar_morto storage-2 60 && esperar_morto storage-4 60 && evento "$d/eventos.csv" "mestre declarou storage-2 e storage-4 mortos"
  esperar_integro 600 && evento "$d/eventos.csv" "replicação restabelecida (status sem sub-replicados)" ||
    evento "$d/eventos.csv" "TIMEOUT esperando recuperação"
  sleep 5; parar_carga
  finalizar "$d"
}

t03() { # queda de N=3 nós (limite): perda de disponibilidade esperada, sem dado errado
  preparar "$1"; local d="$1"
  carga "$d" 300s
  sleep 8
  evento "$d/eventos.csv" "FALHA: kill -9 storage-1, storage-2 e storage-3"
  for n in 1 2 3; do bash "$CLUSTER" kill storage-$n >/dev/null; done
  esperar_morto storage-3 60 && evento "$d/eventos.csv" "mestre declarou os 3 nós mortos"
  sleep 3
  $BENCH verify -prefix /base -out "$d/verify_durante.json" >/dev/null 2>&1
  evento "$d/eventos.csv" "leitura com 3 nós fora: base=$(jq_rate "$d/verify_durante.json")"
  evento "$d/eventos.csv" "nós storage-1..3 voltam (mesmos dados em disco)"
  for n in 1 2 3; do bash "$CLUSTER" revive storage-$n >/dev/null; done
  esperar_vivos "$N_NOS" 30
  esperar_integro 400 && evento "$d/eventos.csv" "replicação restabelecida" || evento "$d/eventos.csv" "TIMEOUT esperando recuperação"
  sleep 3; parar_carga
  finalizar "$d"
}

# corrompe <qtd> cópias de blocos de /base; <posição> 1 = primeira réplica
# listada (a que o cliente tenta primeiro no bloco 0), 2 = segunda.
corromper() {
  local d="$1" qtd="$2" pos="$3" i=0 f
  for f in $($CL ls /base | awk 'NR>1 {print $NF}' | head -"$qtd"); do
    local bid no
    bid=$($CL stat "$f" | awk '/^  0/ {print $2}')
    no=$(replicas_de "$f" | head -1 | awk -v p="$pos" '{print $p}' | cut -d@ -f1)
    printf 'XXXXXXXX' | dd of="$DATA/$no/$bid-v1.blk" bs=1 seek=10 conv=notrunc 2>/dev/null
    echo "$f,$bid,$no" >>"$d/corrompidos.csv"
    i=$((i + 1))
  done
  evento "$d/eventos.csv" "FALHA: $i cópias de blocos corrompidas (posição $pos)"
}

# espera até nenhuma das cópias corrompidas constar no mestre e tudo íntegro
esperar_correcao() {
  local d="$1" limite="$2" k
  for ((k = 0; k < limite * 4; k++)); do
    local resta=0
    while IFS=, read -r f bid no; do
      replicas_de "$f" | head -1 | grep -q "$no@" && resta=$((resta + 1))
    done <"$d/corrompidos.csv"
    if [[ $resta == 0 ]] && esperar_integro 1; then return 0; fi
    sleep 0.25
  done
  return 1
}

t04() { # corrupção detectada na leitura
  preparar "$1"; local d="$1"
  corromper "$d" 5 1
  evento "$d/eventos.csv" "leitura de todos os arquivos de /base"
  $BENCH verify -prefix /base -out "$d/verify_leitura.json" >/dev/null 2>&1
  evento "$d/eventos.csv" "leitura concluída: $(jq_rate "$d/verify_leitura.json") corretos"
  esperar_correcao "$d" 120 && evento "$d/eventos.csv" "cópias corrompidas substituídas e réplicas restabelecidas" ||
    evento "$d/eventos.csv" "TIMEOUT esperando correção"
  grep -h "corruption\|DataLoss\|repaired" "$ROOT"/cluster/logs/*.log >"$d/linhas_log.txt" || true
  finalizar "$d"
}

t05() { # corrupção detectada pelo scrubbing, sem leitura
  SCRUB_INTERVAL=5s preparar "$1"; local d="$1"
  corromper "$d" 3 2
  esperar_correcao "$d" 120 && evento "$d/eventos.csv" "cópias corrompidas substituídas (sem nenhuma leitura de cliente)" ||
    evento "$d/eventos.csv" "TIMEOUT esperando correção"
  grep -h "scrub periódico.*corrupt=[1-9]\|corrupção reportada\|repaired" "$ROOT"/cluster/logs/*.log >"$d/linhas_log.txt" || true
  finalizar "$d"
}

t06() { # queda do cliente no meio de um upload grande
  preparar "$1"; local d="$1"
  $BENCH load -clients 1 -op write -size 400MiB -count 1 -prefix /grande -run g -summary "$d/upload.json" >/dev/null 2>&1 &
  local p=$!
  sleep 4
  evento "$d/eventos.csv" "FALHA: kill -9 no cliente durante o upload de 400 MiB"
  kill -9 $p; wait $p 2>/dev/null
  sleep 1
  $CL ls /grande >"$d/ls_grande.txt" 2>&1
  $CL status >"$d/status_apos.txt"
  local vis; vis=$(awk 'NR>1' "$d/ls_grande.txt" | wc -l | tr -d ' ')
  evento "$d/eventos.csv" "arquivos visíveis em /grande: $vis; $(grep '^arquivos:' "$d/status_apos.txt")"
  evento "$d/eventos.csv" "blocos órfãos no disco dos nós: $(du -sk "$DATA"/storage-* | awk '{s+=$1} END {printf "%.0f MiB", s/1024}') no total"
  finalizar "$d"
}

t07() { # queda de um nó de destino no meio de um upload
  preparar "$1"; local d="$1"
  $BENCH load -clients 1 -op write -size 600MiB -count 1 -prefix /grande -run g -timeout 10s -out "$d/upload_ops.csv" -summary "$d/upload.json" >/dev/null 2>&1 &
  local p=$!
  sleep 4
  evento "$d/eventos.csv" "FALHA: kill -9 storage-3 durante o upload de 600 MiB"
  bash "$CLUSTER" kill storage-3 >/dev/null
  wait $p
  evento "$d/eventos.csv" "upload terminou: $(python3 -c 'import json;d=json.load(open("'"$d"'/upload.json"));print("ok" if d["write"]["ok"] else "falhou", "-", list(d["write"]["errors"]))')"
  $CL ls /grande >"$d/ls_grande.txt" 2>&1
  $CL status >"$d/status_apos.txt"
  evento "$d/eventos.csv" "visíveis em /grande: $(awk 'NR>1' "$d/ls_grande.txt" | wc -l | tr -d ' '); $(grep '^arquivos:' "$d/status_apos.txt")"
  sleep 16 # storage-3 marcado como morto
  $BENCH load -clients 1 -op write -size 300MiB -count 1 -prefix /grande -run g2 -summary "$d/upload2.json" >/dev/null 2>&1
  evento "$d/eventos.csv" "novo upload sem storage-3: $(python3 -c 'import json;d=json.load(open("'"$d"'/upload2.json"));print("ok" if d["write"]["ok"] else "falhou")')"
  finalizar "$d"
}

t08() { # reinício do mestre (kill -9) sob carga
  preparar "$1"; local d="$1"
  carga "$d" 120s
  sleep 8
  evento "$d/eventos.csv" "FALHA: kill -9 no mestre"
  kill -9 "$(pid_de master)"
  sleep 3
  evento "$d/eventos.csv" "mestre reiniciado"
  bash "$CLUSTER" start-nobuild 0 >/dev/null 2>&1 || true
  esperar_vivos "$N_NOS" 30 && evento "$d/eventos.csv" "todos os nós registrados de novo"
  sleep 10; parar_carga
  finalizar "$d"
}

t09() { # nó morto volta ao cluster
  preparar "$1"; local d="$1"
  carga "$d" 300s
  sleep 5
  evento "$d/eventos.csv" "FALHA: kill -9 storage-2"
  bash "$CLUSTER" kill storage-2 >/dev/null
  esperar_morto storage-2 60 && evento "$d/eventos.csv" "mestre declarou storage-2 morto"
  esperar_integro 400 && evento "$d/eventos.csv" "replicação restabelecida sem storage-2"
  evento "$d/eventos.csv" "storage-2 volta com os dados antigos"
  bash "$CLUSTER" revive storage-2 >/dev/null
  esperar_vivos "$N_NOS" 30 && evento "$d/eventos.csv" "storage-2 registrado e vivo de novo"
  sleep 10; parar_carga
  echo "disco_MiB_storage-2_ao_final,$(volume_no storage-2)" >"$d/parametros.csv"
  finalizar "$d"
}

t10() { # nó congelado (SIGSTOP): simula nó travado / partição de rede
  preparar "$1"; local d="$1"
  carga "$d" 300s
  sleep 8
  evento "$d/eventos.csv" "FALHA: SIGSTOP em storage-2 (processo vivo, sem responder)"
  kill -STOP "$(pid_de storage-2)"
  esperar_morto storage-2 60 && evento "$d/eventos.csv" "mestre declarou storage-2 morto"
  esperar_integro 400 && evento "$d/eventos.csv" "replicação restabelecida"
  evento "$d/eventos.csv" "SIGCONT em storage-2 (nó volta a responder)"
  kill -CONT "$(pid_de storage-2)"
  esperar_vivos "$N_NOS" 30 && evento "$d/eventos.csv" "storage-2 vivo de novo"
  sleep 5; parar_carga
  finalizar "$d"
}

# --------------------------------------------------------------------------

reps() { case "$1" in T01 | T02 | T04 | T05 | T08) echo "$REPETICOES" ;; *) echo 1 ;; esac; }
TESTES=("$@")
[[ ${#TESTES[@]} -gt 0 ]] || TESTES=(T01 T02 T03 T04 T05 T06 T07 T08 T09 T10)

for t in "${TESTES[@]}"; do
  fn="t$(printf '%02d' "$((10#${t#T}))")"
  for ((r = 1; r <= $(reps "$t"); r++)); do
    echo "=== $t repetição $r — $(agora)"
    "$fn" "$OUT_BASE/${t}_r$r"
  done
done
