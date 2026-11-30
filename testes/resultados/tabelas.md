## Testes funcionais

| ID | Objetivo | Esperado | Status | Observação |
|---|---|---|---|---|
| F01 | Nós se registram sozinhos no mestre | 5 nós vivos | passou |  |
| F02 | Descoberta automática de nó novo | nó novo vivo sem reiniciar nada | passou | descoberto em 299ms |
| F03 | Criar diretórios (mkdir, -p) | pai inexistente falha; -p cria e é idempotente | passou |  |
| F04 | Gravar e ler arquivo pequeno (1 KB) | hash igual | passou |  |
| F05 | Gravar e ler arquivo médio (9 MB, 3 blocos) | hash igual | passou |  |
| F06 | Gravar e ler arquivo vazio | hash igual | passou |  |
| F07 | Sobrescrita só com -f | sem -f falha; com -f troca o conteúdo | passou |  |
| F08 | Listar diretório | mostra arquivos e subdiretórios | passou |  |
| F09 | Metadados (stat) | tamanho, hash, datas, estado, réplicas | passou |  |
| F10 | Replicação sem repetição de nó/máquina | 3 réplicas distintas por bloco | passou |  |
| F11 | Fator de replicação configurável | -replicas 2 gera 2 réplicas | passou |  |
| F12 | Replicação maior que o nº de máquinas | erro e nada publicado | passou |  |
| F13 | Renomear/mover arquivo | conteúdo igual; origem some | passou |  |
| F14 | mv sobre arquivo existente | sem -f falha; com -f substitui | passou |  |
| F15 | Remover arquivo apaga blocos nos nós | nenhum .blk restante | passou |  |
| F16 | Remover diretório (vazio, não vazio, -r) | não vazio exige -r | passou |  |
| F17 | Criptografia AES-256-GCM no cliente | nós sem texto claro; chave errada falha | passou |  |
| F18 | Visibilidade do estado (status) | nós, espaço e arquivos por estado | passou |  |
| F19 | Escrita concorrente no mesmo caminho | uma vence, a outra recebe conflito | passou |  |
| F20 | Leitura durante sobrescrita | nunca devolve arquivo parcial | parcial | 29 íntegras, 21 sem arquivo na troca, 0 parciais |
| F21 | Drain de um nó | não recebe réplicas novas e é esvaziado | passou | drenado: storage-6 |
| F22 | Persistência dos metadados (reinício do mestre) | árvore e arquivos intactos | passou |  |
| F23 | Logs estruturados (RF12) | data/hora, componente, evento, id | parcial | data/hora e chave=valor, mas sem campo de componente e sem formato JSON |
| F24 | Métricas expostas (observabilidade) | latência, vazão, réplicas por estado | parcial | réplicas por estado via status; latência/vazão/recuperação só pelo bench e pelos logs (sem /metrics) |

Total: 24 testes — 21 passou, 3 parcial.

## Testes de tolerância a falhas

| Teste | Métrica | Média ± IC95% | n |
|---|---|---|---|
| T01 | Detecção: suspeito (s) | 10.5 ± 0.0 | 3 |
| T01 | Detecção: morto (s) | 16.5 ± 0.0 | 3 |
| T01 | Recuperação completa (s) | 53.5 ± 4.3 | 3 |
| T01 | Janela de vulnerabilidade (s) | 43.0 ± 4.3 | 3 |
| T01 | Vazão de re-replicação (MB/s) | 1.1 ± 0.1 | 3 |
| T01 | Disponibilidade durante a falha (%) | 100.0 ± 0.0 | 3 |
| T01 | Latência p95 antes (ms) | 35.9 ± 6.5 | 3 |
| T01 | Latência p95 durante (ms) | 36.4 ± 6.2 | 3 |
| T01 | Máx. arquivos sub-replicados | 27.3 ± 3.8 | 3 |
| T01 | Máx. arquivos indisponíveis | 0.0 ± 0.0 | 3 |
| T01 | Arquivos íntegros no fim (%) | 100.0 ± 0.0 | 3 |
| T01 | Operações de cliente com erro após a falha | 0.0 ± 0.0 | 3 |
| T01 | Última operação com erro (s após a falha) | 0.0 ± 0.0 | 3 |
| T02 | Detecção: suspeito (s) | 10.6 ± 0.4 | 3 |
| T02 | Detecção: morto (s) | 16.6 ± 0.4 | 3 |
| T02 | Recuperação completa (s) | 95.6 ± 8.4 | 3 |
| T02 | Janela de vulnerabilidade (s) | 85.0 ± 8.6 | 3 |
| T02 | Disponibilidade durante a falha (%) | 99.0 ± 1.3 | 3 |
| T02 | Latência p95 antes (ms) | 37.7 ± 21.1 | 3 |
| T02 | Latência p95 durante (ms) | 65.6 ± 86.6 | 3 |
| T02 | Máx. arquivos sub-replicados | 44.0 ± 4.3 | 3 |
| T02 | Máx. arquivos indisponíveis | 0.0 ± 0.0 | 3 |
| T02 | Arquivos íntegros no fim (%) | 100.0 ± 0.0 | 3 |
| T02 | Operações de cliente com erro após a falha | 7.3 ± 8.7 | 3 |
| T02 | Última operação com erro (s após a falha) | 8.9 ± 3.3 | 3 |
| T03 | Detecção: suspeito (s) | 10.5 | 1 |
| T03 | Detecção: morto (s) | 16.5 | 1 |
| T03 | Recuperação completa (s) | 31.5 | 1 |
| T03 | Janela de vulnerabilidade (s) | 21.0 | 1 |
| T03 | Disponibilidade durante a falha (%) | 86.7 | 1 |
| T03 | Latência p95 antes (ms) | 35.5 | 1 |
| T03 | Latência p95 durante (ms) | 10.5 | 1 |
| T03 | Máx. arquivos sub-replicados | 46.0 | 1 |
| T03 | Máx. arquivos indisponíveis | 5.0 | 1 |
| T03 | Arquivos íntegros no fim (%) | 100.0 | 1 |
| T03 | Operações de cliente com erro após a falha | 30.0 | 1 |
| T03 | Última operação com erro (s após a falha) | 27.6 | 1 |
| T04 | Recuperação completa (s) | 8.6 ± 0.6 | 3 |
| T04 | Janela de vulnerabilidade (s) | 8.5 ± 0.6 | 3 |
| T04 | Máx. arquivos sub-replicados | 5.0 ± 0.0 | 3 |
| T04 | Máx. arquivos indisponíveis | 0.0 ± 0.0 | 3 |
| T04 | Arquivos íntegros no fim (%) | 100.0 ± 0.0 | 3 |
| T05 | Recuperação completa (s) | 8.6 ± 0.0 | 3 |
| T05 | Janela de vulnerabilidade (s) | 5.8 ± 0.4 | 3 |
| T05 | Máx. arquivos sub-replicados | 3.0 ± 0.0 | 3 |
| T05 | Máx. arquivos indisponíveis | 0.0 ± 0.0 | 3 |
| T05 | Arquivos íntegros no fim (%) | 100.0 ± 0.0 | 3 |
| T05antes | Máx. arquivos sub-replicados | 0.0 | 1 |
| T05antes | Máx. arquivos indisponíveis | 0.0 | 1 |
| T05antes | Arquivos íntegros no fim (%) | 100.0 | 1 |
| T06 | Máx. arquivos sub-replicados | 0.0 | 1 |
| T06 | Máx. arquivos indisponíveis | 0.0 | 1 |
| T06 | Arquivos íntegros no fim (%) | 100.0 | 1 |
| T07 | Detecção: suspeito (s) | 10.7 | 1 |
| T07 | Detecção: morto (s) | 16.7 | 1 |
| T07 | Máx. arquivos sub-replicados | 19.0 | 1 |
| T07 | Máx. arquivos indisponíveis | 0.0 | 1 |
| T07 | Arquivos íntegros no fim (%) | 100.0 | 1 |
| T08 | Latência p95 antes (ms) | 36.3 ± 3.9 | 3 |
| T08 | Arquivos íntegros no fim (%) | 100.0 ± 0.0 | 3 |
| T08 | Operações de cliente com erro após a falha | 44.0 ± 0.0 | 3 |
| T08 | Última operação com erro (s após a falha) | 5.5 ± 0.1 | 3 |
| T09 | Detecção: suspeito (s) | 10.7 | 1 |
| T09 | Detecção: morto (s) | 16.7 | 1 |
| T09 | Recuperação completa (s) | 52.7 | 1 |
| T09 | Janela de vulnerabilidade (s) | 42.0 | 1 |
| T09 | Disponibilidade durante a falha (%) | 100.0 | 1 |
| T09 | Latência p95 antes (ms) | 33.3 | 1 |
| T09 | Latência p95 durante (ms) | 37.2 | 1 |
| T09 | Máx. arquivos sub-replicados | 26.0 | 1 |
| T09 | Máx. arquivos indisponíveis | 0.0 | 1 |
| T09 | Arquivos íntegros no fim (%) | 100.0 | 1 |
| T09 | Operações de cliente com erro após a falha | 0.0 | 1 |
| T09 | Última operação com erro (s após a falha) | 0.0 | 1 |
| T10 | Detecção: suspeito (s) | 10.5 | 1 |
| T10 | Detecção: morto (s) | 16.5 | 1 |
| T10 | Recuperação completa (s) | 52.5 | 1 |
| T10 | Janela de vulnerabilidade (s) | 42.0 | 1 |
| T10 | Disponibilidade durante a falha (%) | 100.0 | 1 |
| T10 | Latência p95 antes (ms) | 28.5 | 1 |
| T10 | Latência p95 durante (ms) | 35.9 | 1 |
| T10 | Máx. arquivos sub-replicados | 27.0 | 1 |
| T10 | Máx. arquivos indisponíveis | 0.0 | 1 |
| T10 | Arquivos íntegros no fim (%) | 100.0 | 1 |
| T10 | Operações de cliente com erro após a falha | 0.0 | 1 |
| T10 | Última operação com erro (s após a falha) | 0.0 | 1 |

### T01 — linha do tempo (T01_r1)

- t = -10.03 s — conjunto base gravado (36 arquivos, 56 MiB)
- t = +0.00 s — FALHA: kill -9 storage-2
- t = +16.48 s — mestre declarou storage-2 morto
- t = +52.33 s — replicação restabelecida (status sem sub-replicados)
- t = +58.37 s — verificação final: base=36/36 carga=61/61

### T02 — linha do tempo (T02_r1)

- t = -10.03 s — conjunto base gravado (36 arquivos, 56 MiB)
- t = +0.00 s — FALHA: kill -9 storage-2 e storage-4
- t = +16.79 s — mestre declarou storage-2 e storage-4 mortos
- t = +91.64 s — replicação restabelecida (status sem sub-replicados)
- t = +97.62 s — verificação final: base=36/36 carga=62/62

### T03 — linha do tempo (T03_r1)

- t = -10.03 s — conjunto base gravado (36 arquivos, 56 MiB)
- t = +0.00 s — FALHA: kill -9 storage-1, storage-2 e storage-3
- t = +16.54 s — mestre declarou os 3 nós mortos
- t = +20.81 s — leitura com 3 nós fora: base=32/36
- t = +20.83 s — nós storage-1..3 voltam (mesmos dados em disco)
- t = +31.64 s — replicação restabelecida
- t = +35.50 s — verificação final: base=36/36 carga=19/19

### T04 — linha do tempo (T04_r1)

- t = -0.14 s — conjunto base gravado (36 arquivos, 56 MiB)
- t = +0.00 s — FALHA: 5 cópias de blocos corrompidas (posição 1)
- t = +0.02 s — leitura de todos os arquivos de /base
- t = +0.55 s — leitura concluída: 36/36 corretos
- t = +8.78 s — cópias corrompidas substituídas e réplicas restabelecidas
- t = +9.31 s — verificação final: base=36/36 carga=sem carga

### T05 — linha do tempo (T05_r1)

- t = -0.11 s — conjunto base gravado (36 arquivos, 56 MiB)
- t = +0.00 s — FALHA: 3 cópias de blocos corrompidas (posição 2)
- t = +8.70 s — cópias corrompidas substituídas (sem nenhuma leitura de cliente)
- t = +9.29 s — verificação final: base=36/36 carga=sem carga

### T05antes — linha do tempo (T05antes_r1)

- t = -0.09 s — conjunto base gravado (36 arquivos, 56 MiB)
- t = +0.00 s — FALHA: 3 cópias de blocos corrompidas (posição 2)
- t = +141.65 s — TIMEOUT esperando correção
- t = +142.20 s — verificação final: base=36/36 carga=sem carga

### T06 — linha do tempo (T06_r1)

- t = -4.07 s — conjunto base gravado (36 arquivos, 56 MiB)
- t = +0.00 s — FALHA: kill -9 no cliente durante o upload de 400 MiB
- t = +1.08 s — arquivos visíveis em /grande: 0; arquivos: 36 íntegros, 0 sub-replicados, 0 indisponíveis; 1 uploads pendentes
- t = +1.10 s — blocos órfãos no disco dos nós: 996 MiB no total
- t = +1.64 s — verificação final: base=36/36 carga=sem carga

### T07 — linha do tempo (T07_r1)

- t = -4.05 s — conjunto base gravado (36 arquivos, 56 MiB)
- t = +0.00 s — FALHA: kill -9 storage-3 durante o upload de 600 MiB
- t = +1.92 s — upload terminou: falhou - ['indisponivel']
- t = +1.96 s — visíveis em /grande: 0; arquivos: 36 íntegros, 0 sub-replicados, 0 indisponíveis; 0 uploads pendentes
- t = +30.68 s — novo upload sem storage-3: ok
- t = +31.24 s — verificação final: base=36/36 carga=sem carga

### T08 — linha do tempo (T08_r1)

- t = -10.03 s — conjunto base gravado (36 arquivos, 56 MiB)
- t = +0.00 s — FALHA: kill -9 no mestre
- t = +3.02 s — mestre reiniciado
- t = +5.64 s — todos os nós registrados de novo
- t = +16.48 s — verificação final: base=36/36 carga=20/20

### T09 — linha do tempo (T09_r1)

- t = -7.03 s — conjunto base gravado (36 arquivos, 56 MiB)
- t = +0.00 s — FALHA: kill -9 storage-2
- t = +16.57 s — mestre declarou storage-2 morto
- t = +52.61 s — replicação restabelecida sem storage-2
- t = +52.63 s — storage-2 volta com os dados antigos
- t = +52.95 s — storage-2 registrado e vivo de novo
- t = +63.86 s — verificação final: base=36/36 carga=58/58

### T10 — linha do tempo (T10_r1)

- t = -10.02 s — conjunto base gravado (36 arquivos, 56 MiB)
- t = +0.00 s — FALHA: SIGSTOP em storage-2 (processo vivo, sem responder)
- t = +16.48 s — mestre declarou storage-2 morto
- t = +52.53 s — replicação restabelecida
- t = +52.56 s — SIGCONT em storage-2 (nó volta a responder)
- t = +52.60 s — storage-2 vivo de novo
- t = +58.57 s — verificação final: base=36/36 carga=47/47

![t01_linha_do_tempo.png](analise/t01_linha_do_tempo.png)

![t02_linha_do_tempo.png](analise/t02_linha_do_tempo.png)

![t08_linha_do_tempo.png](analise/t08_linha_do_tempo.png)

![t10_linha_do_tempo.png](analise/t10_linha_do_tempo.png)

## Testes de escalabilidade e desempenho

### E1 — Escalabilidade horizontal (8 clientes, arquivos de 10 MiB)

| nós de armazenamento | Operação | Vazão (MB/s) | Ops/s | Latência média (ms) | Latência p95 (ms) | Sucesso (%) | n |
|---|---|---|---|---|---|---|---|
| 3 | escrita | 34.2 ± 7.1 | 3.3 ± 0.7 | 2273 ± 525 | 2948 ± 654 | 100.0 | 3 |
| 5 | escrita | 41.0 ± 3.6 | 3.9 ± 0.3 | 1871 ± 187 | 2510 ± 450 | 100.0 | 3 |
| 8 | escrita | 40.9 ± 2.3 | 3.9 ± 0.2 | 1882 ± 160 | 2301 ± 135 | 100.0 | 3 |
| 12 | escrita | 41.0 ± 0.4 | 3.9 ± 0.0 | 1867 ± 55 | 2364 ± 82 | 100.0 | 3 |
| 3 | leitura | 178.4 ± 16.9 | 17.0 ± 1.6 | 384 ± 43 | 508 ± 87 | 100.0 | 3 |
| 5 | leitura | 173.8 ± 2.3 | 16.6 ± 0.2 | 389 ± 17 | 540 ± 71 | 100.0 | 3 |
| 8 | leitura | 171.4 ± 16.6 | 16.3 ± 1.6 | 376 ± 55 | 664 ± 102 | 100.0 | 3 |
| 12 | leitura | 167.0 ± 14.3 | 15.9 ± 1.4 | 410 ± 22 | 649 ± 215 | 100.0 | 3 |

![e1_nos.png](analise/e1_nos.png)

Speedup e eficiência em relação a 3 nós:

| Nós | Fase | Speedup | Eficiência |
|---|---|---|---|
| 3 | escrita | 1.00 | 1.00 |
| 3 | leitura | 1.00 | 1.00 |
| 5 | escrita | 1.20 | 0.72 |
| 5 | leitura | 0.97 | 0.58 |
| 8 | escrita | 1.20 | 0.45 |
| 8 | leitura | 0.96 | 0.36 |
| 12 | escrita | 1.20 | 0.30 |
| 12 | leitura | 0.94 | 0.23 |

| Nós | CPU do mestre (s) | CPU de todos os processos do cluster (s) |
|---|---|---|
| 3 | 2.66 ± 0.28 | 9.9 ± 1.1 |
| 5 | 2.66 ± 0.10 | 10.1 ± 0.5 |
| 8 | 2.60 ± 0.01 | 10.3 ± 0.4 |
| 12 | 2.65 ± 0.10 | 10.4 ± 0.3 |

### E2 — Escalabilidade de carga (5 nós, arquivos de 1 MiB)

| clientes simultâneos | Operação | Vazão (MB/s) | Ops/s | Latência média (ms) | Latência p95 (ms) | Sucesso (%) | n |
|---|---|---|---|---|---|---|---|
| 1 | escrita | 17.3 ± 1.7 | 16.5 ± 1.6 | 58 ± 6 | 71 ± 16 | 100.0 | 3 |
| 2 | escrita | 21.1 ± 1.6 | 20.1 ± 1.5 | 95 ± 7 | 117 ± 12 | 100.0 | 3 |
| 4 | escrita | 24.7 ± 0.4 | 23.5 ± 0.4 | 163 ± 4 | 211 ± 10 | 100.0 | 3 |
| 8 | escrita | 27.0 ± 1.9 | 25.7 ± 1.8 | 300 ± 19 | 399 ± 41 | 100.0 | 3 |
| 16 | escrita | 28.2 ± 1.6 | 26.9 ± 1.5 | 576 ± 34 | 811 ± 113 | 100.0 | 3 |
| 32 | escrita | 29.2 ± 1.6 | 27.8 ± 1.5 | 1104 ± 67 | 1565 ± 36 | 100.0 | 3 |
| 1 | leitura | 71.5 ± 4.8 | 68.2 ± 4.5 | 12 ± 1 | 15 ± 1 | 100.0 | 3 |
| 2 | leitura | 105.8 ± 8.2 | 100.9 ± 7.8 | 16 ± 1 | 23 ± 2 | 100.0 | 3 |
| 4 | leitura | 122.4 ± 2.8 | 116.7 ± 2.6 | 30 ± 1 | 45 ± 1 | 100.0 | 3 |
| 8 | leitura | 131.0 ± 5.4 | 124.9 ± 5.2 | 58 ± 3 | 95 ± 8 | 100.0 | 3 |
| 16 | leitura | 135.4 ± 2.8 | 129.1 ± 2.7 | 117 ± 3 | 215 ± 54 | 100.0 | 3 |
| 32 | leitura | 139.3 ± 11.8 | 132.8 ± 11.3 | 231 ± 21 | 540 ± 315 | 100.0 | 3 |

![e2_clientes.png](analise/e2_clientes.png)

### E3 — Tamanho dos arquivos (5 nós, 4 clientes)

| tamanho do arquivo (bytes) | Operação | Vazão (MB/s) | Ops/s | Latência média (ms) | Latência p95 (ms) | Sucesso (%) | n |
|---|---|---|---|---|---|---|---|
| 4KiB | escrita | 0.2 ± 0.0 | 53.0 ± 1.6 | 74 ± 2 | 106 ± 9 | 100.0 | 3 |
| 64KiB | escrita | 3.1 ± 0.1 | 47.0 ± 1.8 | 84 ± 3 | 114 ± 10 | 100.0 | 3 |
| 1MiB | escrita | 23.2 ± 1.3 | 22.1 ± 1.3 | 174 ± 10 | 218 ± 28 | 100.0 | 3 |
| 10MiB | escrita | 37.9 ± 2.2 | 3.6 ± 0.2 | 1033 ± 42 | 1268 ± 178 | 100.0 | 3 |
| 100MiB | escrita | 41.4 ± 2.5 | 0.4 ± 0.0 | 9612 ± 623 | 9724 ± 581 | 100.0 | 3 |
| 4KiB | leitura | 2.8 ± 0.1 | 683.6 ± 16.6 | 5 ± 0 | 9 ± 0 | 100.0 | 3 |
| 64KiB | leitura | 35.0 ± 2.0 | 533.4 ± 31.0 | 7 ± 0 | 11 ± 1 | 100.0 | 3 |
| 1MiB | leitura | 117.1 ± 3.3 | 111.7 ± 3.2 | 31 ± 1 | 48 ± 2 | 100.0 | 3 |
| 10MiB | leitura | 160.8 ± 5.0 | 15.3 ± 0.5 | 209 ± 8 | 280 ± 25 | 100.0 | 3 |
| 100MiB | leitura | 171.1 ± 7.1 | 1.6 ± 0.1 | 1874 ± 102 | 2109 ± 260 | 100.0 | 3 |

![e3_tamanho.png](analise/e3_tamanho.png)

| Tamanho | CPU do mestre na fase (s) |
|---|---|
| 4KiB | 4.67 ± 0.24 |
| 64KiB | 4.33 ± 0.19 |
| 1MiB | 3.57 ± 0.02 |
| 10MiB | 3.87 ± 0.21 |
| 100MiB | 4.37 ± 0.14 |

### E5 — Custo da replicação (5 nós, 4 clientes, 10 MiB)

| fator de replicação N | Operação | Vazão (MB/s) | Ops/s | Latência média (ms) | Latência p95 (ms) | Sucesso (%) | n |
|---|---|---|---|---|---|---|---|
| 1 | escrita | 84.6 ± 10.2 | 8.1 ± 1.0 | 436 ± 57 | 542 ± 40 | 100.0 | 3 |
| 2 | escrita | 50.1 ± 1.9 | 4.8 ± 0.2 | 767 ± 57 | 935 ± 76 | 100.0 | 3 |
| 3 | escrita | 35.5 ± 4.1 | 3.4 ± 0.4 | 1105 ± 108 | 1348 ± 252 | 100.0 | 3 |
| 4 | escrita | 28.6 ± 2.1 | 2.7 ± 0.2 | 1388 ± 123 | 1598 ± 161 | 100.0 | 3 |
| 1 | leitura | 145.2 ± 51.3 | 13.8 ± 4.9 | 221 ± 65 | 304 ± 95 | 100.0 | 3 |
| 2 | leitura | 159.5 ± 23.7 | 15.2 ± 2.3 | 212 ± 43 | 275 ± 99 | 100.0 | 3 |
| 3 | leitura | 158.2 ± 4.4 | 15.1 ± 0.4 | 206 ± 4 | 248 ± 49 | 100.0 | 3 |
| 4 | leitura | 152.0 ± 20.4 | 14.5 ± 1.9 | 220 ± 20 | 274 ± 79 | 100.0 | 3 |

![e5_replicacao.png](analise/e5_replicacao.png)

| N | Espaço em disco (MiB) para 120 MiB de dados | Sobrecarga (espaço ÷ dado) |
|---|---|---|
| 1 | 120.1 ± 0.0 | 1.00 ± 0.00 |
| 2 | 240.1 ± 0.0 | 2.00 ± 0.00 |
| 3 | 360.1 ± 0.0 | 3.00 ± 0.00 |
| 4 | 480.1 ± 0.0 | 4.00 ± 0.00 |

### E6 — Custo do hash e da criptografia (5 nós, 4 clientes, 10 MiB)

| Configuração | Fase | Vazão (MB/s) | CPU do cliente (s) | n |
|---|---|---|---|---|
| sem cifra | escrita | 37.5 ± 4.9 | 1.08 ± 0.04 | 3 |
| sem cifra | leitura | 154.8 ± 27.8 | 0.89 ± 0.06 | 3 |
| com cifra | escrita | 35.3 ± 2.7 | 1.45 ± 0.15 | 3 |
| com cifra | leitura | 159.7 ± 4.6 | 0.84 ± 0.08 | 3 |

- Escrita: perda de vazão com cifra = 5.9%; CPU do cliente +35%.
- Leitura: perda de vazão com cifra = -3.2%; CPU do cliente +-6%.

| Etapa (bloco de 4 MiB, 1 núcleo) | MB/s |
|---|---|
| aes_gcm_open_MBps | 1814 |
| aes_gcm_seal_MBps | 883 |
| sha256_MBps | 1504 |

### E7 — Recuperação em escala

| Volume no nó perdido (MiB) | Cópias por varredura | Nós | Detecção (s) | Recuperação desde a falha (s) | Vazão de re-replicação (MB/s) | Leitura p95 antes (ms) | Leitura p95 na recuperação (ms) |
|---|---|---|---|---|---|---|---|
| 136 | 2 | 5 | 14.2 | 56.2 | 3.40 | 114 | 162 |
| 132 | 8 | 5 | 17.0 | 23.0 | 23.07 | 79 | 160 |
| 224 | 2 | 5 | 14.7 | 90.0 | 3.12 | 74 | 158 |
| 276 | 8 | 5 | 14.9 | 33.4 | 15.64 | 88 | 173 |
| 296 | 8 | 8 | 14.2 | 36.2 | 14.11 | 79 | 162 |
| 512 | 2 | 5 | 15.7 | 198.9 | 2.93 | 103 | 166 |
| 516 | 8 | 5 | 16.2 | 58.2 | 12.88 | 81 | 162 |

![e7_recuperacao.png](analise/e7_recuperacao.png)

### E8 — Entrada de nó novo sob carga

| Execução | Descoberta (s) | Primeiro bloco (s) | Escrita p95 antes (ms) | Escrita p95 depois (ms) |
|---|---|---|---|---|
| r1 | 0.364 | 0.403 | 308 | 257 |
| r2 | 0.356 | 0.376 | 223 | 291 |
| r3 | 0.382 | 0.422 | 235 | 281 |

Média: descoberta 0.37 ± 0.03 s; primeiro bloco 0.40 ± 0.06 s.

### E9 — Desempenho sob falha

| Métrica | Média ± IC95% | n |
|---|---|---|
| Detecção (s) | 15.1 ± 0.4 | 3 |
| Recuperação (s) | 126.1 ± 20.1 | 3 |
| Disponibilidade na janela (%) | 98.8 ± 0.9 | 3 |
| Latência p50 antes (ms) | 14.4 ± 0.8 | 3 |
| Latência p50 durante (ms) | 15.0 ± 1.7 | 3 |
| Latência p95 antes (ms) | 78.3 ± 11.1 | 3 |
| Latência p95 durante (ms) | 113.8 ± 2.6 | 3 |

![e9_linha_do_tempo.png](analise/e9_linha_do_tempo.png)

E9 com carga pesada (4 clientes, 50% escrita, 1 execução): pico de 325 arquivos sub-replicados; 463 s após a falha ainda restavam 44. Disponibilidade na janela: 97.4%.

![e9_pesado_linha_do_tempo.png](analise/e9_pesado_linha_do_tempo.png)

### E4 — Quantidade de arquivos e metadados

| Arquivos | Inserções/s | Inserção p95 (ms) | ls do diretório (ms) | stat (ms) | Reinício do mestre (ms) | RSS do mestre (MiB) | Snapshot (KiB) |
|---|---|---|---|---|---|---|---|
| 1000 | 43.3 | 589 | 254 | 8 | 595 | 18.9 | 648 |
| 5000 | 14.4 | 1944 | 953 | 9 | 599 | 23.2 | 3256 |

![e4_insercao.png](analise/e4_insercao.png)

