#!/usr/bin/env bash
# Registra o ambiente de testes: CPU, memória, disco, rede e versões.
# Saída: testes/resultados/ambiente.txt (e ambiente.csv)
source "$(dirname "$0")/lib.sh"
OUT="${RESULTADOS:-$ROOT/testes/resultados}"
mkdir -p "$OUT"
F="$OUT/ambiente.txt"

{
  echo "data: $(agora)"
  echo "host: $(uname -a)"
  if [[ -r /proc/cpuinfo ]]; then
    echo "cpu: $(grep -m1 'model name' /proc/cpuinfo | cut -d: -f2-) x $(nproc) núcleos"
    echo "memória: $(awk '/MemTotal/ {printf "%.1f GiB", $2/1048576}' /proc/meminfo)"
  else
    echo "cpu: $(sysctl -n machdep.cpu.brand_string 2>/dev/null) x $(sysctl -n hw.ncpu)"
    echo "memória: $(sysctl -n hw.memsize | awk '{printf "%.1f GiB", $1/1073741824}')"
  fi
  echo "disco (sistema de arquivos dos dados): $(df -h "$ROOT" | tail -1)"
  echo "go: $(go version 2>/dev/null)"
  echo "python: $(python3 --version 2>&1)"
  echo
  echo "--- vazão bruta do disco (dd, 1 GiB, com fsync)"
  dd if=/dev/zero of="$TMP/dd.bin" bs=4M count=256 conv=fsync 2>&1 | tail -1
  echo "--- leitura do disco (dd, cache descartado se possível)"
  sync; (echo 3 >/proc/sys/vm/drop_caches) 2>/dev/null || echo "(sem permissão para limpar o cache: leitura pode vir da memória)"
  dd if="$TMP/dd.bin" of=/dev/null bs=4M 2>&1 | tail -1
  rm -f "$TMP/dd.bin"
  echo "--- rede: todos os processos rodam na mesma máquina (interface loopback)"
  ping -c 5 127.0.0.1 2>/dev/null | tail -1 || echo "(ping indisponível)"
  python3 - <<'PY'
import socket, threading, time
N = 1 << 30
srv = socket.socket(); srv.bind(("127.0.0.1", 0)); srv.listen(1)
port = srv.getsockname()[1]
def sink():
    c, _ = srv.accept(); got = 0
    while got < N:
        b = c.recv(1 << 20)
        if not b: break
        got += len(b)
threading.Thread(target=sink, daemon=True).start()
s = socket.create_connection(("127.0.0.1", port)); buf = b"x" * (1 << 20); t = time.time()
for _ in range(N >> 20): s.sendall(buf)
s.close(); dt = time.time() - t
print(f"vazão TCP loopback (1 GiB, Python): {N/1e6/dt:.0f} MB/s")
PY
} 2>&1 | tee "$F"
