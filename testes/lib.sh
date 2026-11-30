# Funções comuns aos scripts de teste. Uso: source testes/lib.sh
# Variáveis: RESULTADOS (diretório de saída), N_NOS (padrão 5), REPLICAS (padrão 3).
set -uo pipefail

ROOT="$(cd -- "$(dirname -- "${BASH_SOURCE[0]}")/.." && pwd)"
cd "$ROOT"
export BIBOUS_MASTER="${BIBOUS_MASTER:-127.0.0.1:50051}"
N_NOS="${N_NOS:-5}"
export REPLICAS="${REPLICAS:-3}"
CL="$ROOT/bin/client -q"
BENCH="$ROOT/bin/bench"
CLUSTER="$ROOT/scripts/local-cluster.sh"
DATA="$ROOT/cluster/data"
TMP="${TMPDIR:-/tmp}/bibous-testes-$$"
mkdir -p "$TMP"

agora_ms() { python3 -c 'import time; print(int(time.time()*1000))'; }
agora() { date '+%Y-%m-%dT%H:%M:%S%z'; }

# evento <arquivo_csv> <descrição>: registra a hora exata de uma ação.
evento() {
  local f="$1"; shift
  [[ -s "$f" ]] || echo "ts_unix_ms,quando,evento" >"$f"
  echo "$(agora_ms),$(agora),\"$*\"" >>"$f"
  echo "[$(agora)] $*"
}

# cluster_novo [n]: derruba tudo, apaga dados e sobe mestre + n nós.
cluster_novo() {
  local n="${1:-$N_NOS}"
  bash "$CLUSTER" clean >/dev/null 2>&1 || true
  bash "$CLUSTER" start-nobuild "$n" >/dev/null
  esperar_vivos "$n" 30
}

compilar() { bash "$CLUSTER" stop >/dev/null 2>&1 || true
  go build -o bin/master ./cmd/master && go build -o bin/storage ./cmd/storage &&
  go build -o bin/client ./cmd/client && go build -o bin/bench ./cmd/bench; }

vivos() { $CL status 2>/dev/null | awk '$4=="vivo"' | wc -l | tr -d ' '; }

# esperar_vivos n timeout_s
esperar_vivos() {
  local n="$1" limite="$2" i
  for ((i = 0; i < limite * 4; i++)); do
    [[ "$(vivos)" -ge "$n" ]] && return 0
    sleep 0.25
  done
  return 1
}

# esperar_morto <nó> timeout_s: espera o mestre declarar o nó morto.
esperar_morto() {
  local no="$1" limite="$2" i
  for ((i = 0; i < limite * 4; i++)); do
    $CL status 2>/dev/null | awk -v n="$no" '$1==n && $4=="morto" {f=1} END {exit !f}' && return 0
    sleep 0.25
  done
  return 1
}

# esperar_integro timeout_s: espera todos os arquivos voltarem a íntegros.
esperar_integro() {
  local limite="$1" i linha
  for ((i = 0; i < limite * 4; i++)); do
    linha="$($CL status 2>/dev/null | grep '^arquivos:')"
    if [[ "$linha" =~ ([0-9]+)\ sub-replicados,\ ([0-9]+)\ indispon ]] &&
      [[ "${BASH_REMATCH[1]}" == 0 && "${BASH_REMATCH[2]}" == 0 ]]; then
      return 0
    fi
    sleep 0.25
  done
  return 1
}

# gerar <arquivo> <tamanho em bytes>
gerar() { head -c "$2" /dev/urandom >"$1"; }

sha() { if command -v sha256sum >/dev/null; then sha256sum "$1" | cut -d' ' -f1; else shasum -a 256 "$1" | cut -d' ' -f1; fi; }

pid_de() { cat "$ROOT/cluster/run/$1.pid" 2>/dev/null; }

# Tempo de CPU (s) de um processo, a partir de /proc (Linux).
cpu_s() {
  local pid="$1"
  if [[ -r "/proc/$pid/stat" ]]; then
    awk -v hz="$(getconf CLK_TCK)" '{printf "%.2f", ($14+$15)/hz}' "/proc/$pid/stat"
  else
    ps -o cputime= -p "$pid" | awk -F'[:.]' '{print $1*60+$2}'
  fi
}

rss_mb() { ps -o rss= -p "$1" 2>/dev/null | awk '{printf "%.1f", $1/1024}'; }

uso_disco_mb() { du -sk "$DATA"/storage-* 2>/dev/null | awk '{s+=$1} END {printf "%.1f", s/1024}'; }

# Mostra no log onde estão as réplicas de cada bloco de um arquivo.
# (uma linha por bloco, nós separados por espaço)
replicas_de() { $CL stat "$1" | awk '/^  [0-9]/' | while read -r l; do echo "$l" | grep -oE 'storage-[0-9]+@[0-9.:]+' | tr '\n' ' '; echo; done; }

# nao_existe <caminho>: verdadeiro se o mestre responde NotFound.
nao_existe() { local o; o="$($CL stat "$1" 2>&1)"; [[ "$o" == *NotFound* ]]; }
