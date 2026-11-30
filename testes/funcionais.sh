#!/usr/bin/env bash
# Testes funcionais (Parte 2). Cada teste tem identificador, objetivo, passos
# e resultado esperado; a saída de cada um vira evidência em
#   testes/resultados/funcionais/evidencias/<ID>.log
# e o resumo vai para testes/resultados/funcionais/resultado.csv.
#
#   bash testes/funcionais.sh            # roda todos
#   bash testes/funcionais.sh F04 F10    # só alguns
source "$(dirname "$0")/lib.sh"

OUT="${RESULTADOS:-$ROOT/testes/resultados}/funcionais"
EVID="$OUT/evidencias"
mkdir -p "$EVID"
CSV="$OUT/resultado.csv"
echo "id,objetivo,esperado,status,detalhe,inicio,duracao_s" >"$CSV"

# teste ID "objetivo" "esperado" funcao
teste() {
  local id="$1" obj="$2" esp="$3" fn="$4"
  if [[ ${#SELECAO[@]} -gt 0 && ! " ${SELECAO[*]} " =~ " $id " ]]; then return; fi
  local ini fim st detalhe
  ini="$(agora)"; local t0; t0=$(agora_ms)
  {
    echo "### $id — $obj"
    echo "### esperado: $esp"
    echo "### início: $ini"
    echo
  } >"$EVID/$id.log"
  DETALHE=""
  set -x
  "$fn" >>"$EVID/$id.log" 2>&1
  st=$?
  { set +x; } 2>/dev/null
  case $st in 0) st=passou ;; 2) st=parcial ;; *) st=falhou ;; esac
  fim=$(agora_ms)
  echo "### resultado: $st ${DETALHE}" >>"$EVID/$id.log"
  printf '%s,"%s","%s",%s,"%s",%s,%.1f\n' "$id" "$obj" "$esp" "$st" "$DETALHE" "$ini" \
    "$(awk -v a="$fim" -v b="$t0" 'BEGIN{print (a-b)/1000}')" >>"$CSV"
  printf '%-4s %-8s %s %s\n' "$id" "$st" "$obj" "${DETALHE:+($DETALHE)}"
}

falha() { DETALHE="$*"; echo "FALHA: $*"; return 1; }

# --------------------------------------------------------------------------

f01() { # cluster sobe e todos os nós se registram sozinhos
  $CL status
  [[ "$(vivos)" == "$N_NOS" ]] || falha "esperava $N_NOS nós vivos, vi $(vivos)"
}

f02() { # descoberta automática de nó novo, sem reiniciar nada
  local novo=$((N_NOS + 1))
  local t0; t0=$(agora_ms)
  bash "$CLUSTER" revive "storage-$novo"
  esperar_vivos "$novo" 20 || falha "storage-$novo não apareceu"
  local t1; t1=$(agora_ms)
  $CL status
  DETALHE="descoberto em $(((t1 - t0)))ms"
  # o nó continua no cluster (6 nós) para os testes seguintes
}

f03() { # diretórios: mkdir, mkdir -p e pai inexistente
  $CL mkdir /f03 || return 1
  if $CL mkdir /f03/a/b 2>&1; then falha "mkdir sem -p num pai inexistente deveria falhar"; return; fi
  $CL mkdir -p /f03/a/b || return 1
  $CL mkdir -p /f03/a/b || falha "mkdir -p num diretório existente deveria passar"
  $CL ls /f03/a | grep -q '/f03/a/b/' || falha "ls não mostra o subdiretório"
}

roundtrip() { # tamanho remoto
  gerar "$TMP/in" "$1"
  $CL put "$TMP/in" "$2" || return 1
  $CL get "$2" "$TMP/out" || return 1
  [[ "$(sha "$TMP/in")" == "$(sha "$TMP/out")" ]] || { falha "hash difere"; return 1; }
  echo "sha256 local=$(sha "$TMP/in") baixado=$(sha "$TMP/out")"
}

f04() { $CL mkdir -p /f04 && roundtrip 1024 /f04/pequeno.bin; }
f05() { $CL mkdir -p /f05 && roundtrip $((9 * 1024 * 1024 + 7)) /f05/medio.bin && $CL stat /f05/medio.bin; }
f06() { $CL mkdir -p /f06 && roundtrip 0 /f06/vazio.bin; }

f07() { # sobrescrita só com -f
  $CL mkdir -p /f07
  gerar "$TMP/a" 2000; gerar "$TMP/b" 3000
  $CL put "$TMP/a" /f07/x || return 1
  if $CL put "$TMP/b" /f07/x 2>&1; then falha "put sem -f sobrescreveu"; return; fi
  $CL put -f "$TMP/b" /f07/x || return 1
  $CL get /f07/x "$TMP/out" && [[ "$(sha "$TMP/out")" == "$(sha "$TMP/b")" ]] || falha "conteúdo não é o novo"
}

f08() { # ls com arquivos e diretórios
  $CL mkdir -p /f08/sub && gerar "$TMP/a" 10 && $CL put "$TMP/a" /f08/arq
  $CL ls /f08 | tee "$TMP/ls"
  grep -q '/f08/sub/' "$TMP/ls" && grep -q '/f08/arq' "$TMP/ls" || falha "ls incompleto"
}

f09() { # stat: tamanho, hash, datas, estado, réplicas
  $CL mkdir -p /f09 && gerar "$TMP/a" 5000 && $CL put "$TMP/a" /f09/a
  $CL stat /f09/a | tee "$TMP/st"
  for campo in caminho tamanho sha256 estado replicação criado modificado blocos; do
    grep -q "^$campo:" "$TMP/st" || { falha "falta o campo $campo"; return 1; }
  done
  grep -q "$(sha "$TMP/a")" "$TMP/st" || falha "hash do stat difere do arquivo"
}

f10() { # N réplicas em nós e máquinas distintos
  $CL mkdir -p /f10 && gerar "$TMP/a" $((10 * 1024 * 1024)) && $CL put "$TMP/a" /f10/a || return 1
  $CL stat /f10/a
  local ruim=0
  while read -r linha; do
    local n; n=$(echo "$linha" | tr ' ' '\n' | grep -c storage)
    local u; u=$(echo "$linha" | tr ' ' '\n' | grep storage | cut -d@ -f1 | sort -u | wc -l | tr -d ' ')
    [[ "$n" == "$REPLICAS" && "$u" == "$REPLICAS" ]] || ruim=1
  done < <(replicas_de /f10/a)
  [[ $ruim == 0 ]] || falha "algum bloco sem $REPLICAS réplicas distintas"
  # cada storage-N roda com MACHINE_ID maquina-N, logo nós distintos = máquinas distintas
}

f11() { # fator de replicação por arquivo (-replicas)
  $CL mkdir -p /f11 && gerar "$TMP/a" 100
  $CL -replicas 2 put "$TMP/a" /f11/r2 || return 1
  $CL stat /f11/r2 | grep -q '^replicação:  2' || falha "replicação não é 2"
  [[ "$(replicas_de /f11/r2 | wc -w | tr -d ' ')" == 2 ]] || falha "bloco não tem 2 réplicas"
}

f12() { # mais réplicas do que máquinas disponíveis
  $CL mkdir -p /f12 && gerar "$TMP/a" 100
  if $CL -replicas $((N_NOS + 3)) put "$TMP/a" /f12/x 2>&1; then falha "aceitou mais réplicas que nós"; return; fi
  nao_existe /f12/x || falha "arquivo parcial ficou visível"
}

f13() { # mv preserva conteúdo
  $CL mkdir -p /f13/d && gerar "$TMP/a" 7000 && $CL put "$TMP/a" /f13/a || return 1
  $CL mv /f13/a /f13/d/b || return 1
  $CL get /f13/d/b "$TMP/out" && [[ "$(sha "$TMP/out")" == "$(sha "$TMP/a")" ]] || falha "conteúdo mudou"
  nao_existe /f13/a || falha "origem continua existindo"
}

f14() { # mv sobre existente exige -f
  $CL mkdir -p /f14 && gerar "$TMP/a" 10 && gerar "$TMP/b" 20
  $CL put "$TMP/a" /f14/a && $CL put "$TMP/b" /f14/b || return 1
  if $CL mv /f14/a /f14/b 2>&1; then falha "mv sobrescreveu sem -f"; return; fi
  $CL mv -f /f14/a /f14/b || return 1
  $CL get /f14/b "$TMP/out" && [[ "$(sha "$TMP/out")" == "$(sha "$TMP/a")" ]] || falha "conteúdo errado após mv -f"
}

f15() { # rm remove do mestre e apaga os blocos nos nós
  $CL mkdir -p /f15 && gerar "$TMP/a" $((5 * 1024 * 1024)) && $CL put "$TMP/a" /f15/a || return 1
  local ids; ids=$($CL stat /f15/a | awk '/^  [0-9]/ {print $2}')
  $CL rm /f15/a | tee "$TMP/rm"
  local sobra=0
  local b; for b in $ids; do sobra=$((sobra + $(ls "$DATA"/storage-*/"$b"-v*.blk 2>/dev/null | wc -l))); done
  echo "arquivos .blk restantes: $sobra"
  [[ $sobra == 0 ]] || falha "$sobra cópias de blocos ficaram nos nós"
}

f16() { # rmdir vazio, não vazio e -r
  $CL mkdir -p /f16/a/b && gerar "$TMP/a" 10 && $CL put "$TMP/a" /f16/a/b/x
  $CL mkdir /f16/vazio && $CL rmdir /f16/vazio || return 1
  if $CL rmdir /f16/a 2>&1; then falha "removeu diretório não vazio sem -r"; return; fi
  $CL rmdir -r /f16/a || return 1
  [[ -z "$($CL ls /f16 | sed 1d)" ]] || falha "sobrou conteúdo"
}

f17() { # criptografia: nós guardam só texto cifrado
  local K=0123456789abcdef0123456789abcdef
  $CL mkdir -p /f17
  yes "TEXTO-CLARO-BIBOUS" | head -c 200000 >"$TMP/claro"
  $CL -key $K put "$TMP/claro" /f17/s || return 1
  local bid; bid=$($CL stat /f17/s | awk '/^  0/ {print $2}')
  local hits; hits=$(grep -l "TEXTO-CLARO-BIBOUS" "$DATA"/storage-*/"$bid"-v*.blk 2>/dev/null | wc -l | tr -d ' ')
  echo "cópias do bloco com texto claro: $hits"
  [[ $hits == 0 ]] || { falha "texto claro gravado nos nós"; return; }
  $CL -key $K get /f17/s "$TMP/dec" && cmp "$TMP/claro" "$TMP/dec" || { falha "não decifrou"; return; }
  if $CL -key XXXXXXXXXXabcdef0123456789abcdef get /f17/s "$TMP/x" 2>&1; then falha "chave errada decifrou"; fi
}

f18() { # estado do cluster (RF11)
  $CL status | tee "$TMP/st"
  grep -q "MÁQUINA/DISCO" "$TMP/st" && grep -q "^arquivos:" "$TMP/st" || falha "status incompleto"
}

f19() { # escrita concorrente no mesmo caminho: só uma vence
  $CL mkdir -p /f19
  gerar "$TMP/a" $((3 * 1024 * 1024)); gerar "$TMP/b" $((3 * 1024 * 1024))
  $CL put "$TMP/a" /f19/x >"$TMP/ra" 2>&1 & local pa=$!
  $CL put "$TMP/b" /f19/x >"$TMP/rb" 2>&1 & local pb=$!
  wait $pa; local sa=$?; wait $pb; local sb=$?
  cat "$TMP/ra" "$TMP/rb"
  echo "códigos de saída: a=$sa b=$sb"
  [[ $((sa + sb)) -ge 1 && ($sa == 0 || $sb == 0) ]] || { falha "esperava exatamente um sucesso"; return; }
  $CL get /f19/x "$TMP/out" || return 1
  local h; h=$(sha "$TMP/out")
  [[ "$h" == "$(sha "$TMP/a")" || "$h" == "$(sha "$TMP/b")" ]] || falha "conteúdo misturado"
}

f20() { # leitura durante sobrescrita nunca devolve arquivo parcial
  $CL mkdir -p /f20
  gerar "$TMP/a" $((6 * 1024 * 1024)); gerar "$TMP/b" $((6 * 1024 * 1024))
  $CL put "$TMP/a" /f20/x || return 1
  local ha hb; ha=$(sha "$TMP/a"); hb=$(sha "$TMP/b")
  ( for i in 1 2 3 4; do $CL put -f "$TMP/b" /f20/x; $CL put -f "$TMP/a" /f20/x; done ) >"$TMP/w" 2>&1 &
  local pw=$!
  local ok=0 ausente=0 ruim=0
  while kill -0 $pw 2>/dev/null; do
    if $CL get /f20/x "$TMP/r" >/dev/null 2>&1; then
      h=$(sha "$TMP/r")
      if [[ "$h" == "$ha" || "$h" == "$hb" ]]; then ok=$((ok + 1)); else ruim=$((ruim + 1)); fi
    else ausente=$((ausente + 1)); fi
  done
  wait $pw
  echo "leituras íntegras=$ok falharam(arquivo ausente na troca)=$ausente parciais/misturadas=$ruim"
  DETALHE="$ok íntegras, $ausente sem arquivo na troca, $ruim parciais"
  [[ $ruim == 0 ]] || return 1
  [[ $ausente == 0 ]] || return 2 # nunca parcial, mas a troca não é atômica
}

f21() { # drain
  $CL mkdir -p /f21 && gerar "$TMP/a" $((8 * 1024 * 1024)) && $CL put "$TMP/a" /f21/a || return 1
  local alvo; alvo=$(replicas_de /f21/a | head -1 | awk '{print $1}' | cut -d@ -f1)
  $CL drain "$alvo" || return 1
  gerar "$TMP/b" $((8 * 1024 * 1024)) && $CL put "$TMP/b" /f21/b || return 1
  if replicas_de /f21/b | grep -q "$alvo@"; then falha "nó em drenagem recebeu réplica nova"; return; fi
  sleep 12
  $CL stat /f21/a
  if replicas_de /f21/a | grep -q "$alvo@"; then falha "blocos ainda no nó drenado após 12 s"; return 2; fi
  DETALHE="drenado: $alvo"
}

f22() { # persistência dos metadados: reinício do mestre
  $CL mkdir -p /f22 && gerar "$TMP/a" 3000 && $CL put "$TMP/a" /f22/a || return 1
  local t0; t0=$(agora_ms)
  bash "$CLUSTER" restart-master
  # leitura logo após o reinício, antes de todos os nós se registrarem de novo
  sleep 1
  $CL status
  $CL get /f22/a "$TMP/cedo" || echo "leitura 1 s após o reinício falhou"
  esperar_vivos "$((N_NOS + 1))" 30 || falha "nós não voltaram a se registrar"
  echo "todos os nós registrados de novo em $(($(agora_ms) - t0)) ms"
  $CL ls /f22 | grep -q /f22/a || { falha "árvore perdida após reinício"; return; }
  $CL get /f22/a "$TMP/out" && cmp "$TMP/a" "$TMP/out" || falha "arquivo ilegível após reinício"
}

f23() { # logs estruturados (RF12): data/hora, componente, evento, id
  echo "--- mestre"; tail -5 "$ROOT/cluster/logs/master.log"
  echo "--- storage-1"; tail -5 "$ROOT/cluster/logs/storage-1.log"
  grep -qE '^[0-9]{4}/[0-9]{2}/[0-9]{2} [0-9:]{8} .*(block|node)[_=]' "$ROOT/cluster/logs/storage-1.log" || return 1
  DETALHE="data/hora e chave=valor, mas sem campo de componente e sem formato JSON"
  return 2
}

f24() { # métricas (observabilidade): latência, vazão, réplicas por estado, recuperação
  $CL status | tail -1
  DETALHE="réplicas por estado via status; latência/vazão/recuperação só pelo bench e pelos logs (sem /metrics)"
  return 2
}

SELECAO=("$@")
echo "testes funcionais — $(agora)"
cluster_novo "$N_NOS"
teste F01 "Nós se registram sozinhos no mestre" "$N_NOS nós vivos" f01
teste F02 "Descoberta automática de nó novo" "nó novo vivo sem reiniciar nada" f02
teste F03 "Criar diretórios (mkdir, -p)" "pai inexistente falha; -p cria e é idempotente" f03
teste F04 "Gravar e ler arquivo pequeno (1 KB)" "hash igual" f04
teste F05 "Gravar e ler arquivo médio (9 MB, 3 blocos)" "hash igual" f05
teste F06 "Gravar e ler arquivo vazio" "hash igual" f06
teste F07 "Sobrescrita só com -f" "sem -f falha; com -f troca o conteúdo" f07
teste F08 "Listar diretório" "mostra arquivos e subdiretórios" f08
teste F09 "Metadados (stat)" "tamanho, hash, datas, estado, réplicas" f09
teste F10 "Replicação sem repetição de nó/máquina" "$REPLICAS réplicas distintas por bloco" f10
teste F11 "Fator de replicação configurável" "-replicas 2 gera 2 réplicas" f11
teste F12 "Replicação maior que o nº de máquinas" "erro e nada publicado" f12
teste F13 "Renomear/mover arquivo" "conteúdo igual; origem some" f13
teste F14 "mv sobre arquivo existente" "sem -f falha; com -f substitui" f14
teste F15 "Remover arquivo apaga blocos nos nós" "nenhum .blk restante" f15
teste F16 "Remover diretório (vazio, não vazio, -r)" "não vazio exige -r" f16
teste F17 "Criptografia AES-256-GCM no cliente" "nós sem texto claro; chave errada falha" f17
teste F18 "Visibilidade do estado (status)" "nós, espaço e arquivos por estado" f18
teste F19 "Escrita concorrente no mesmo caminho" "uma vence, a outra recebe conflito" f19
teste F20 "Leitura durante sobrescrita" "nunca devolve arquivo parcial" f20
teste F21 "Drain de um nó" "não recebe réplicas novas e é esvaziado" f21
teste F22 "Persistência dos metadados (reinício do mestre)" "árvore e arquivos intactos" f22
teste F23 "Logs estruturados (RF12)" "data/hora, componente, evento, id" f23
teste F24 "Métricas expostas (observabilidade)" "latência, vazão, réplicas por estado" f24
bash "$CLUSTER" stop >/dev/null
cp "$ROOT"/cluster/logs/*.log "$EVID/" 2>/dev/null || true
echo
