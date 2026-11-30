# Relatório de testes e avaliação — Bibous (Parte 2)

Sistema distribuído de armazenamento de arquivos — Sistemas Distribuídos (DComp/UFS).

## Resumo

- **Funcionais:** 24 testes: 21 passaram e 3 passaram parcialmente. Nenhum teste devolveu conteúdo errado; os três parciais são de semântica de sobrescrita, formato de logs e ausência de endpoint de métricas.
- **Falhas:** com fator de replicação N = 3, o sistema não perdeu dados nem entregou conteúdo errado com 1 ou 2 nós fora (N − 1). Todo arquivo voltou a 3 réplicas sozinho. O nó morto é detectado em 16,5 s e a recuperação completa leva 53,5 ± 4,3 s (1 nó, 56 MiB) e 95,6 ± 8,4 s (2 nós). Com 3 nós fora (= N), 4 de 36 arquivos ficaram ilegíveis até os nós voltarem, como esperado.
- **Integridade:** cópias corrompidas foram detectadas tanto na leitura quanto no *scrubbing* e substituídas em ~8,6 s; a leitura nunca devolveu bloco corrompido.
- **Desempenho:** neste ambiente (2 núcleos, todos os processos na mesma máquina) a escrita satura em ~41 MB/s e a leitura em ~175 MB/s, e **não cresce com mais nós**: o limite é a CPU compartilhada, não o desenho. Replicar custa o esperado (N = 3 grava 3,00× o dado e escreve ~2,4× mais devagar que N = 1); a cifra custa pouco na vazão.
- **Principais gargalos encontrados:** (1) a re-replicação é limitada a 2 cópias de bloco a cada 3 s, cerca de 1 MB/s com blocos de 1 MiB, e passa pelo mestre; (2) o mestre relê todas as réplicas no *commit*, então todo dado escrito também passa por ele; (3) cada operação de metadados regrava o estado inteiro em JSON com *fsync*, o que torna a inserção cada vez mais lenta conforme o número de arquivos cresce (E4).
- **Correções feitas durante a Parte 2:** 4 erros encontrados pelos próprios testes e corrigidos (seção 6).

## 1. Ambiente e versão testada

| Item | Valor |
|---|---|
| Máquina | 1 VM Linux (kernel 6.18), x86_64 |
| CPU | Intel Xeon @ 2,10 GHz, **2 núcleos** (compartilhados por todos os processos) |
| Memória | 7,8 GiB |
| Disco | virtual (`/dev/vda`), 28 GiB livres; escrita sequencial com *fsync*: 794 MB/s (`dd`, 1 GiB) |
| Rede | *loopback* (todos os processos na mesma máquina); TCP ~2,6 GB/s |
| Componentes | 1 mestre + 5 nós (até 12 no E1) + gerador de carga, todos na mesma VM |
| Software | Go 1.26.0, Python 3.13 (análise), gRPC 1.85 |

Detalhes e saídas brutas: `testes/resultados/ambiente.txt`.

**Versão testada.** O código foi congelado na tag `v1.0-parte1` (commit `f979096`, estado entregue na Parte 1). As correções feitas durante os testes estão no commit seguinte, marcado com a tag `v1.1-parte2`; os resultados deste relatório foram obtidos com essa versão, exceto onde indicado (F22 e T05 têm também a execução que falhou antes da correção).

**Limitações do ambiente, que afetam a leitura dos números:**

- Mestre, 5 a 12 nós de armazenamento e o gerador de carga rodam **na mesma VM de 2 núcleos**. Cada nó usa `MACHINE_ID` diferente para o mestre tratá-los como máquinas distintas, mas na prática todos dividem CPU, memória e disco. Por isso os testes de escala medem principalmente a contenção da CPU.
- A rede é a interface *loopback*: não há latência nem limite de banda de rede real. `iperf3` e `ping` não estavam disponíveis; a vazão TCP de *loopback* foi medida com um script em Python.
- Cada nó anuncia um disco virtual de 10 GiB (`CAPACITY`), porque todos estão no mesmo disco físico.
- Os scripts são reproduzíveis em outra máquina (`testes/*.sh`); recomendamos repetir os testes de escala em máquinas separadas antes de tirar conclusões de vazão absoluta.

## 2. Metodologia

- **Gerador de carga próprio** (`cmd/bench`): `load` dispara *C* clientes concorrentes (escrita, leitura ou mista), mede cada operação no cliente e grava uma linha por operação (`ops.csv`) e um resumo (`*.json`: vazão, ops/s, latência média/p50/p95, taxa de sucesso, CPU do cliente). O conteúdo de cada arquivo é derivado do caminho (ChaCha8 com semente = SHA-256 do caminho), então **toda leitura é conferida** contra o hash esperado sem guardar cópias locais.
- **Monitor** (`bench watch`): amostra o estado do cluster a cada 250 ms (nós vivos/suspeitos/mortos e arquivos íntegros/sub-replicados/indisponíveis). Dele saem o tempo de detecção, a janela de vulnerabilidade e o tempo de recuperação.
- **Eventos:** toda ação do teste (falha injetada, detecção, recuperação) é registrada com hora em milissegundos em `eventos.csv`.
- **Verificação final** (`bench verify`): ao fim de cada teste de falha, todos os arquivos são baixados e comparados com o hash esperado.
- **Repetições:** 3 por configuração (salvo onde indicado), cluster recriado do zero em cada uma. Apresentamos média ± meia-largura do **intervalo de confiança de 95%** (t de Student com n − 1 graus de liberdade). Com n = 3 o intervalo é largo; quando os intervalos de duas configurações se sobrepõem, não afirmamos diferença.
- **Massa de dados:** pequenos (1 KiB, 4 KiB, 64 KiB, 256 KiB), médios (1 MiB, 6 MiB, 8 MiB, 10 MiB) e grandes (100 MiB, 300–600 MiB). Não usamos 1 GiB por causa do espaço em disco da VM (28 GiB livres com 3 réplicas).
- **Configuração padrão:** N = 3 réplicas, 5 nós, mestre com detecção em 9 s (suspeito) e 15 s (morto), varredura a cada 3 s e até 2 cópias de bloco por varredura.

Todos os dados brutos, logs e scripts estão em `testes/` (seção 8).

## 3. Testes funcionais

Script: `testes/funcionais.sh` (24 testes, ~1 min). Cada teste guarda a saída completa em `testes/resultados/funcionais/evidencias/<ID>.log` (comandos executados, saída e resultado), e o resumo em `resultado.csv`.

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

**Sobre os parciais:**

- **F20 (leitura durante sobrescrita).** Nenhuma leitura devolveu arquivo parcial ou misturado: o requisito do RF8 é atendido. Mas parte das leituras falhou com "arquivo não encontrado", porque `put -f` não é atômico: o cliente grava a nova versão num caminho temporário, apaga a antiga e só então renomeia. Entre o apagar e o renomear o arquivo não existe. A correção seria uma operação de troca atômica no mestre (substituir o mapa de blocos do caminho numa única transação).
- **F23 (logs).** Os logs têm data/hora, evento e identificadores (`node=`, `block=`, `file=`), mas são texto livre em português/inglês, sem campo de componente nem formato JSON. Para os testes, as horas dos eventos vieram de `eventos.csv` e do monitor, não dos logs.
- **F24 (métricas).** O estado de replicação está disponível (`client status`, RPC `GetClusterStatus`), mas latência, vazão e tempo de recuperação não são expostos pelo sistema; foram medidos pelo `bench` e pelo monitor.

**Semântica de concorrência adotada (RF8):** o mestre serializa todas as operações de metadados com um único *mutex*. O primeiro `PrepareUpload` para um caminho **reserva** o caminho; outro cliente que tente gravar o mesmo caminho enquanto a reserva existe recebe conflito (F19: exatamente um dos dois uploads simultâneos venceu, o outro recebeu `AlreadyExists`, e o conteúdo final é íntegro). Um arquivo só se torna visível no `CommitUpload`, depois que o mestre conferiu o hash de todas as réplicas: uma leitura nunca vê um arquivo pela metade (F12, F20, T06, T07). Blocos são imutáveis e cada upload gera novos `block_id`, então não há leitura de versão antiga misturada com nova.

## 4. Testes de tolerância a falhas

Script: `testes/falhas.sh`. Procedimento de cada execução, conforme o enunciado: (1) cluster novo com 5 nós e N = 3; grava 36 arquivos conhecidos (32 × 1 MiB e 4 × 6 MiB = 56 MiB, 40 blocos) em `/base`; (2) inicia o monitor e uma carga contínua de 2 clientes (90% leitura, arquivos de 256 KiB, em `/carga`); (3) injeta a falha anotando a hora; (4) espera o mestre declarar o nó morto e todos os arquivos voltarem a N réplicas; (5) baixa todos os arquivos de `/base` e `/carga` e confere os hashes.

| ID | Falha injetada | Resultado | Status |
|---|---|---|---|
| T01 | `kill -9` em 1 nó, sob carga (3×) | Zero perda; 100% das operações de cliente bem-sucedidas; replicação restaurada sozinha | passou |
| T02 | `kill -9` em 2 nós ao mesmo tempo (N − 1), sob carga (3×) | Zero perda e 100% das leituras; mas 7,3 ± 8,7 escritas falharam nos ~10 s antes de os nós serem marcados suspeitos | passou com ressalva |
| T03 | `kill -9` em 3 nós (= N) e depois volta deles | Com 3 nós fora, 4 de 36 arquivos ficaram ilegíveis (erro explícito, nunca dado errado); com os nós de volta, tudo íntegro | comportamento esperado |
| T04 | 5 cópias de blocos corrompidas, seguidas de leitura (3×) | 36/36 arquivos lidos corretamente; o cliente detectou, leu de outra réplica e avisou o mestre, que refez as cópias | passou |
| T05 | 3 cópias corrompidas, sem nenhuma leitura (3×) | Na versão congelada: detectado pelo *scrubbing*, mas o mestre nunca soube (142 s sem correção). Após a correção C2: cópias refeitas em 8,6 s | falhou → corrigido |
| T06 | `kill -9` no cliente no meio de um upload de 400 MiB | Arquivo não ficou visível (atomicidade ok); ~828 MiB de blocos órfãos ficaram nos nós e a reserva do caminho fica 10 min ativa | parcial |
| T07 | `kill -9` num nó de destino no meio de um upload de 600 MiB | Upload falhou em 1,9 s com erro claro, foi abortado (0 pendentes) e nada ficou visível; novo upload sem o nó funcionou | passou |
| T08 | `kill -9` no mestre sob carga, reinício após 3 s (3×) | Estado intacto (verificação 100%); 44 operações de cliente falharam numa janela de 5,5 ± 0,1 s | passou com ressalva |
| T09 | Nó morto volta com os dados antigos | Volta a se registrar sozinho; os blocos antigos dele (41 MiB no disco ao final) ficam lá sem ser usados nem apagados, porque o mestre já tinha recriado as cópias em outros nós | passou |
| T10 | Nó congelado (`SIGSTOP`, simula travamento/partição) e depois descongelado | Tratado como morto em 16,5 s; recuperação em 52,5 s; ao descongelar, volta a se registrar | passou |

**Métricas (média ± IC 95%; n = número de execuções):**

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

**Análise:**

- **Detecção (16,5 s).** O nó vira *suspeito* 10,5 s após a falha e *morto* 16,5 s após, de forma muito estável (IC ± 0,0–0,4 s). Isso é o que a configuração determina: suspeito após 9 s sem heartbeat e morto após 15 s, verificados a cada 3 s (o arredondamento para a próxima varredura explica os ~1,5 s a mais). A re-replicação já começa quando o nó fica suspeito, porque o mestre só conta réplicas em nós vivos.
- **Recuperação e janela de vulnerabilidade.** A recuperação de 1 nó levou 53,5 ± 4,3 s e a janela com algum arquivo abaixo de 3 réplicas durou 43 ± 4,3 s. Com 2 nós, quase o dobro (95,6 ± 8,4 s), porque há o dobro de cópias a refazer. Nos dois casos o mínimo de réplicas foi N − k e nenhum arquivo ficou indisponível (máx. indisponíveis = 0). A recuperação é limitada pelo mestre, que refaz no máximo **2 cópias de bloco a cada 3 s**, uma de cada vez, lendo do nó de origem e gravando no de destino por intermédio dele mesmo: com blocos de 1 MiB isso dá ~1,1 MB/s, muito abaixo do que disco e rede permitiriam. O gráfico de T01 mostra a escada: o número de arquivos sub-replicados cai 2 a cada 3 s.
- **Disponibilidade.** Leituras ficaram em 100% em todos os testes com até N − 1 falhas: o cliente tenta a próxima réplica quando uma não responde. As escritas são o ponto fraco: até o nó ser marcado suspeito, o mestre ainda pode escolhê-lo como destino, e como o *commit* exige todas as réplicas, a escrita falha (T02). O cliente não pede um novo plano ao mestre excluindo o nó que falhou. Em T01 e T10 isso não apareceu por acaso: o nó derrubado era o com menos espaço livre e o mestre escolhe os nós mais vazios. Pelo mesmo motivo, em T10 nenhuma operação chegou a ser direcionada ao nó congelado, e o teste **não exercitou o timeout do cliente** contra um nó que aceita conexão e não responde.
- **Corrupção.** Na leitura (T04), a verificação de hash no cliente impediu que qualquer bloco corrompido fosse entregue, e a cópia ruim foi substituída em 8,6 ± 0,6 s. No *scrubbing* (T05), o mesmo tempo, sem nenhum cliente envolvido, depois da correção C2.
- **Quedas no meio da escrita (T06, T07).** A escrita é "tudo ou nada" do ponto de vista do espaço de nomes: um upload incompleto nunca aparece. Mas o que já foi gravado nos nós não é apagado quando o cliente morre (T06), e o mestre não tem coleta de lixo de blocos sem dono.
- **Mestre (T08).** O estado sobrevive a `kill -9` porque cada alteração é gravada em disco antes de ser aplicada (snapshot com *fsync* e *rename* atômico). A indisponibilidade total de 5,5 s inclui os 3 s em que deixamos o mestre fora; o resto é o reinício e o novo registro dos nós (o registro de nós não é persistido, então logo após o reinício nenhum arquivo tem réplica conhecida, ver F22 e C1). Durante esse tempo **todas** as operações falham: o mestre é ponto único de falha.

Linhas do tempo (vazão e falhas por 2 s, latência p50/p95 e estado do cluster, com as marcas de falha, detecção e recuperação):

![t01](resultados/analise/t01_linha_do_tempo.png)

![t02](resultados/analise/t02_linha_do_tempo.png)

![t08](resultados/analise/t08_linha_do_tempo.png)

## 5. Testes de escalabilidade e desempenho

Script: `testes/desempenho.sh`. Cada configuração roda num cluster novo; a fase de escrita grava arquivos novos e a de leitura lê esses arquivos (conferindo o conteúdo). Vazão = bytes de operações bem-sucedidas ÷ duração total da fase; latência medida no cliente por operação.

**Capacidade bruta do ambiente**, o limite teórico: disco ~794 MB/s em escrita sequencial com *fsync*; TCP *loopback* ~2,6 GB/s; SHA-256 ~1,5 GB/s e AES-256-GCM ~0,9–1,8 GB/s por núcleo. Nenhum desses é o gargalo nos números abaixo: o limite é a CPU, com 2 núcleos divididos entre mestre, nós, cliente e gerador de carga.

#### E1 — Escalabilidade horizontal (8 clientes, arquivos de 10 MiB)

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

![e1_nos.png](resultados/analise/e1_nos.png)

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

#### E2 — Escalabilidade de carga (5 nós, arquivos de 1 MiB)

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

![e2_clientes.png](resultados/analise/e2_clientes.png)

#### E3 — Tamanho dos arquivos (5 nós, 4 clientes)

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

![e3_tamanho.png](resultados/analise/e3_tamanho.png)

| Tamanho | CPU do mestre na fase (s) |
|---|---|
| 4KiB | 4.67 ± 0.24 |
| 64KiB | 4.33 ± 0.19 |
| 1MiB | 3.57 ± 0.02 |
| 10MiB | 3.87 ± 0.21 |
| 100MiB | 4.37 ± 0.14 |

#### E5 — Custo da replicação (5 nós, 4 clientes, 10 MiB)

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

![e5_replicacao.png](resultados/analise/e5_replicacao.png)

| N | Espaço em disco (MiB) para 120 MiB de dados | Sobrecarga (espaço ÷ dado) |
|---|---|---|
| 1 | 120.1 ± 0.0 | 1.00 ± 0.00 |
| 2 | 240.1 ± 0.0 | 2.00 ± 0.00 |
| 3 | 360.1 ± 0.0 | 3.00 ± 0.00 |
| 4 | 480.1 ± 0.0 | 4.00 ± 0.00 |

#### E6 — Custo do hash e da criptografia (5 nós, 4 clientes, 10 MiB)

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

#### E7 — Recuperação em escala

| Volume no nó perdido (MiB) | Cópias por varredura | Nós | Detecção (s) | Recuperação desde a falha (s) | Vazão de re-replicação (MB/s) | Leitura p95 antes (ms) | Leitura p95 na recuperação (ms) |
|---|---|---|---|---|---|---|---|
| 136 | 2 | 5 | 14.2 | 56.2 | 3.40 | 114 | 162 |
| 132 | 8 | 5 | 17.0 | 23.0 | 23.07 | 79 | 160 |
| 224 | 2 | 5 | 14.7 | 90.0 | 3.12 | 74 | 158 |
| 276 | 8 | 5 | 14.9 | 33.4 | 15.64 | 88 | 173 |
| 296 | 8 | 8 | 14.2 | 36.2 | 14.11 | 79 | 162 |
| 512 | 2 | 5 | 15.7 | 198.9 | 2.93 | 103 | 166 |
| 516 | 8 | 5 | 16.2 | 58.2 | 12.88 | 81 | 162 |

![e7_recuperacao.png](resultados/analise/e7_recuperacao.png)

#### E8 — Entrada de nó novo sob carga

| Execução | Descoberta (s) | Primeiro bloco (s) | Escrita p95 antes (ms) | Escrita p95 depois (ms) |
|---|---|---|---|---|
| r1 | 0.364 | 0.403 | 308 | 257 |
| r2 | 0.356 | 0.376 | 223 | 291 |
| r3 | 0.382 | 0.422 | 235 | 281 |

Média: descoberta 0.37 ± 0.03 s; primeiro bloco 0.40 ± 0.06 s.

#### E9 — Desempenho sob falha

| Métrica | Média ± IC95% | n |
|---|---|---|
| Detecção (s) | 15.1 ± 0.4 | 3 |
| Recuperação (s) | 126.1 ± 20.1 | 3 |
| Disponibilidade na janela (%) | 98.8 ± 0.9 | 3 |
| Latência p50 antes (ms) | 14.4 ± 0.8 | 3 |
| Latência p50 durante (ms) | 15.0 ± 1.7 | 3 |
| Latência p95 antes (ms) | 78.3 ± 11.1 | 3 |
| Latência p95 durante (ms) | 113.8 ± 2.6 | 3 |

![e9_linha_do_tempo.png](resultados/analise/e9_linha_do_tempo.png)

E9 com carga pesada (4 clientes, 50% escrita, 1 execução): pico de 325 arquivos sub-replicados; 463 s após a falha ainda restavam 44. Disponibilidade na janela: 97.4%.

![e9_pesado_linha_do_tempo.png](resultados/analise/e9_pesado_linha_do_tempo.png)

#### E4 — Quantidade de arquivos e metadados

| Arquivos | Inserções/s | Inserção p95 (ms) | ls do diretório (ms) | stat (ms) | Reinício do mestre (ms) | RSS do mestre (MiB) | Snapshot (KiB) |
|---|---|---|---|---|---|---|---|
| 1000 | 43.3 | 589 | 254 | 8 | 595 | 18.9 | 648 |
| 5000 | 14.4 | 1944 | 953 | 9 | 599 | 23.2 | 3256 |

![e4_insercao.png](resultados/analise/e4_insercao.png)

**Análise por experimento:**

- **E1 (mais nós).** A vazão **não cresce** com o número de nós: a escrita vai de 34 MB/s (3 nós) para ~41 MB/s (5 a 12 nós) e a leitura fica em ~170 MB/s. *Speedup* ≈ 1,2 e eficiência caindo para 0,30 com 12 nós. A causa é o ambiente: todos os processos dividem 2 núcleos, e o tempo de CPU somado do cluster (~10 s) mais o do cliente (~2 s) numa fase de ~6 s mostra os dois núcleos ocupados. Mais nós só dividem a mesma CPU. O mestre gastou os mesmos ~2,6 s de CPU com qualquer número de nós, porque o *commit* relê todas as réplicas: **cada byte escrito passa 3 vezes pelo mestre**. Em máquinas separadas, o crescimento das escritas pararia aí, no mestre, bem antes da rede ou dos discos.
- **E2 (mais clientes).** O "joelho" fica em torno de **4–8 clientes**: a escrita passa de 17 MB/s (1 cliente) para 25 MB/s (4) e para só 29 MB/s com 32 clientes, enquanto a latência p95 sobe de 71 ms para 1,6 s. A partir daí a latência cresce na proporção do número de clientes, sem ganho de vazão, o padrão de um recurso saturado (lei de Little). Na leitura o joelho é parecido: 122 MB/s com 4 clientes e 139 MB/s com 32, com o p95 indo de 45 ms para 540 ms e ficando muito variável (± 315 ms).
- **E3 (tamanho).** Arquivos pequenos expõem o custo de metadados: com 4 KiB são só **53 escritas/s** (0,2 MB/s), contra **684 leituras/s**. Cada escrita custa duas transações no mestre (`PrepareUpload` e `CommitUpload`), cada uma regravando o estado inteiro em disco com *fsync*, mais 3 gravações nos nós; a leitura custa uma consulta ao mestre e uma leitura num nó. Arquivos grandes atingem os maiores valores: 41 MB/s na escrita e 171 MB/s na leitura com 100 MiB. Para arquivos pequenos o gargalo é o mestre (metadados); para grandes, a CPU gasta movendo e verificando dados, incluindo a releitura no mestre.
- **E5 (fator de replicação).** O espaço ocupado é exatamente N vezes o dado (120 MiB → 120, 240, 360, 480 MiB: sobrecarga 1,00×, 2,00×, 3,00×, 4,00×). A vazão de escrita cai quase como 1/N (84,6 → 50,1 → 35,5 → 28,6 MB/s), porque o cliente envia N cópias e o mestre relê N cópias. A leitura não deveria depender de N, já que lê uma réplica só; de fato, ficou entre 145 e 160 MB/s para N = 1 a 4, com intervalos que se sobrepõem (não há diferença significativa).
- **E6 (hash e cifra).** Com cifra, a escrita perdeu 5,9% de vazão e a leitura não mudou; nos dois casos os intervalos de confiança se sobrepõem, então **a diferença não é significativa** com n = 3. O custo aparece na CPU do cliente: +35% na escrita. Parte disso é desperdício: o cliente cifra cada bloco duas vezes, uma para calcular o hash antes do `PrepareUpload` e outra ao enviar. O hash não pode ser desligado no sistema, então o custo por etapa foi medido isoladamente (`bench cpu`): SHA-256 a ~1.500 MB/s por núcleo. Com N = 3 cada byte escrito é processado por SHA-256 8 vezes (2 no cliente, 3 nos nós ao gravar, 3 no mestre no *commit*); a 41 MB/s isso dá ~330 MB/s de hash, cerca de 0,2 núcleo, uma parte pequena mas não desprezível dos 2 núcleos.
- **E7 (recuperação em escala).** Derrubamos um nó guardando ~130, ~250 e ~510 MiB, com o limite padrão do mestre (2 cópias de bloco por varredura de 3 s) e com 8 cópias por varredura, e uma vez com 8 nós em vez de 5 (1 execução por configuração, por tempo de VM). **O tempo de recuperação cresce linearmente com o volume perdido**: com o padrão, 56 s, 90 s e 199 s, ou seja uma vazão de re-replicação quase constante de ~3 MB/s, definida pelo limite de cópias e não pelo hardware. Com 8 cópias por varredura, a recuperação ficou 2,5–3,4× mais rápida (23 s, 33 s e 58 s; 13–23 MB/s). **Mais nós não ajudam** (8 nós: 36 s, contra 33 s com 5), porque toda cópia é feita pelo mestre, uma de cada vez: os nós extras não participam como origem nem em paralelo. O impacto nos clientes foi moderado: a latência p95 de leitura subiu de ~80–110 ms para ~160–170 ms durante a recuperação, sem nenhuma falha de leitura. Há portanto uma troca direta: quanto maior o limite de cópias, menor a janela de vulnerabilidade e maior a interferência nos clientes.
- **E8 (nó novo sob carga).** O nó novo é descoberto 0,37 ± 0,03 s depois de iniciado e recebe o primeiro bloco 0,40 ± 0,06 s depois, sem reiniciar nada. Isso acontece tão rápido porque o mestre escolhe sempre os nós com mais espaço livre: o nó novo, vazio, passa a receber praticamente todas as escritas. É bom para equilibrar o espaço, mas concentra a carga de escrita num só nó (*hot spot*). Não houve efeito significativo na latência (p95 antes e depois dentro da variação entre execuções).
- **E9 (desempenho sob falha).** Carga contínua de 2 clientes (80% leitura, 1 MiB) por 150 s, com a queda de um nó aos 30 s (3 execuções). A disponibilidade na janela entre a falha e a recuperação foi de 98,8 ± 0,9%: as falhas são escritas destinadas ao nó morto antes de ele ser marcado suspeito (limitação 1); nenhuma leitura falhou. A latência p50 não mudou (14 ms → 15 ms) e a p95 subiu de 78 ± 11 ms para 114 ± 3 ms, por causa da re-replicação concorrendo pela CPU. A recuperação completa levou 126 ± 20 s, mais que em T01, porque a própria carga cria arquivos novos que também ficam com réplica no nó perdido. Com carga mais pesada (4 clientes, 50% escrita; 1 execução), o pico chegou a 325 arquivos sub-replicados e **7,7 min depois da falha ainda restavam 44**: a re-replicação a 2 blocos por 3 s não acompanha a criação de arquivos pequenos.
- **E4 (quantidade de arquivos).** Inserimos 1.000 e 5.000 arquivos de 1 KiB com 16 clientes (1 execução cada). A taxa de inserção caiu de **43 para 14 arquivos/s** e a latência média subiu de 0,36 s para 1,1 s: cinco vezes mais arquivos levaram 15 vezes mais tempo (23 s → 346 s). O gráfico mostra a latência subindo continuamente conforme o diretório cresce. A causa é a persistência: cada operação regrava o snapshot JSON inteiro com *fsync* (648 KiB com 1.000 arquivos, 3,2 MiB com 5.000), então o custo por inserção é proporcional ao número de arquivos e o custo total é quadrático. Por isso **não rodamos 10.000 e 100.000**: extrapolando, 10.000 levariam ~25 min e 100.000 mais de um dia. A leitura de metadados não sofre do mesmo modo: `stat` levou 8–9 ms (dominado pela inicialização do processo do cliente), o reinício do mestre ~0,6 s nos dois casos, e a memória do mestre ficou em 19–23 MiB. O `ls` com tamanho e estado de cada arquivo fez uma consulta por arquivo e levou 0,25 s e 0,95 s.

## 6. Problemas encontrados, correções e limitações

### Correções feitas durante a Parte 2 (commit da tag `v1.1-parte2`)

| # | Encontrado por | Erro | Causa | Correção |
|---|---|---|---|---|
| C1 | F22 | Logo após reiniciar o mestre, qualquer leitura falhava com "réplica sem node_id ou endereço", mesmo depois de parte dos nós ter voltado. | O mapa arquivo → blocos → réplicas é persistido, mas o registro de nós (endereços) não; o cliente rejeitava o arquivo inteiro se alguma réplica estivesse sem endereço. | O cliente ignora réplicas sem endereço e lê das conhecidas; só falha (com mensagem clara) se nenhuma réplica tiver endereço. (`internal/client/blocks.go`) |
| C2 | T05 | O *scrubbing* dos nós detectava blocos corrompidos, mas o mestre nunca era avisado: o arquivo continuava "íntegro" e a cópia ruim nunca era refeita (T05 na versão congelada: 142 s sem correção). | O nó só marcava o bloco como `CORRUPT` localmente. | Após cada *scrubbing*, o nó chama `ReportCorruption` no mestre para cada bloco corrompido; o mestre tira a réplica do mapa e agenda uma nova cópia. Cópias refeitas em 8,6 s. (`internal/storage/master_link.go`, `store.go`, `cmd/storage/main.go`) |
| C3 | Preparação dos testes | `scripts/local-cluster.sh stop` e `clean` terminavam com erro e não apagavam os dados, então um "cluster novo" herdava dados do anterior. | `set -e` com `[[ ... ]] && ...` como último comando do laço. | Laços reescritos com `if`. |
| C4 | T07 | O `bench` gravava um resumo JSON vazio quando todas as operações falhavam. | Latência `NaN`, que JSON não aceita. (Ferramenta de teste, não o sistema.) | Campos de latência omitidos quando não há sucesso. |

Também foram adicionadas ao mestre as opções `-max-repairs` e `-scan-interval` (antes constantes no código), necessárias para o E7. Não mudam o comportamento padrão.

### Limitações que permanecem

1. **Escritas falham nos ~10 s após a queda de um nó** (T02): até o nó ficar suspeito, o mestre ainda o escolhe como destino e o *commit* exige todas as réplicas. O cliente não refaz o plano excluindo o nó que falhou.
2. **Re-replicação lenta e centralizada:** no máximo 2 cópias de bloco a cada 3 s, sequenciais e passando pelo mestre (~1 MB/s com blocos de 1 MiB). Com muitos arquivos pequenos, recuperar um nó leva minutos (E9 com carga pesada: mais de 7 min).
3. **O *commit* relê todas as réplicas pelo mestre:** todo dado escrito passa N vezes pelo mestre, contrariando a separação entre plano de dados e plano de controle e tornando o mestre o gargalo de escrita.
4. **Persistência dos metadados por snapshot completo a cada operação:** cada alteração regrava o estado inteiro em JSON com *fsync*. O custo de cada operação cresce com o número de arquivos (E4).
5. **Sem coleta de lixo de blocos:** blocos de uploads interrompidos (T06), de nós que voltam após serem dados como mortos (T09) e cópias em quarentena nunca são apagados. Um upload interrompido também reserva o caminho por 10 min.
6. **Operações compostas não atômicas:** `put -f`, `mv -f` e `rmdir -r` são feitos pelo cliente em vários passos; uma falha no meio pode deixar estado intermediário, e há uma janela em que o arquivo sobrescrito não existe (F20).
7. **Registro de nós volátil:** após reiniciar o mestre, há ~3 s sem nenhuma leitura possível, até os nós se registrarem de novo (F22, T08).
8. **Mestre como ponto único de falha:** não há réplica nem *standby*; enquanto ele está fora, todas as operações falham (T08).
9. **Observabilidade parcial:** logs em texto livre e sem endpoint de métricas (F23, F24).
10. **Arquivo cifrado lido sem a chave** devolve o conteúdo cifrado sem erro, porque o mestre não registra que o arquivo foi cifrado.
11. **Colocação concentrada:** o mestre escolhe sempre os nós mais vazios, então um nó novo recebe praticamente todas as escritas novas (E8).

## 7. Análise crítica

**Gargalos.** Neste ambiente, a CPU compartilhada limita tudo, o que esconde a escalabilidade horizontal (E1). Separando esse efeito, os gargalos do desenho estão no mestre: (a) a releitura de todas as réplicas no *commit* (dados passando pelo plano de controle); (b) a persistência por snapshot completo com *fsync* a cada operação, que limita operações de metadados e piora com o número de arquivos (E3, E4); (c) a re-replicação sequencial pelo mestre, que domina o tempo de recuperação (T01, T02, E7, E9).

**Riscos.** O maior é o mestre como ponto único de falha: ele reinicia sem perder estado (RF10 atendido), mas fica indisponível enquanto isso. O segundo é a janela de vulnerabilidade longa: com a recuperação a ~1 MB/s, um nó com centenas de GB levaria dias para ser reconstruído, e uma segunda e uma terceira falha nesse período causariam perda de dados.

**O que mudaria para escalar 10× e 100×:**

- *Commit* sem mover dados: os nós já conferem o hash ao gravar (`PutBlock` rejeita conteúdo com hash errado); o mestre pode aceitar as confirmações dos nós (ou pedir só o hash, não o conteúdo).
- Re-replicação nó a nó, em paralelo e com limite de banda configurável, em vez de passar pelo mestre, como o *pipeline* de réplicas do HDFS.
- Metadados com log de operações (WAL) e snapshots periódicos, ou um banco embutido (BoltDB/SQLite); para 100×, particionar o espaço de nomes entre vários mestres ou usar um armazenamento de metadados replicado (Raft/etcd), o que também resolve o ponto único de falha.
- Escritas resilientes: o cliente pede ao mestre um novo destino quando um nó falha durante o envio, e o *commit* aceita W < N réplicas, completando as demais em segundo plano.
- Colocação aleatória ponderada pelo espaço livre, para não concentrar escritas num nó novo.
- Coleta de lixo: os nós enviam periodicamente a lista de blocos que guardam (*block report*) e apagam os que o mestre não reconhece.
- *Erasure coding* para dados frios, para reduzir a sobrecarga de N× (E5) para ~1,5×.

**Modelo de consistência e CAP.** O sistema adota consistência forte para escritas: W = N, com o *commit* confirmado só depois que todas as N réplicas foram gravadas e verificadas, e um único mestre ordenando todas as operações de metadados. Leituras usam R = 1, o que é seguro porque blocos são imutáveis e cada versão tem um identificador novo. Em termos de CAP, é um sistema **CP**: sob partição (ou com o mestre fora) ele prefere recusar operações a aceitar escritas que possam divergir. Os testes confirmam isso: em T02 e T08 houve operações recusadas, mas nenhuma leitura incorreta em nenhum teste.

**Comparação com sistemas reais.**

- **HDFS:** a arquitetura é a mais parecida: o mestre corresponde ao NameNode e os nós aos DataNodes, e a regra de máquinas e discos distintos lembra o *rack awareness*. Diferenças: o HDFS usa blocos de 128 MiB, replica em *pipeline* entre DataNodes (o NameNode nunca vê os dados), persiste metadados com *edit log* + *fsimage*, reconstrói o mapa de blocos a partir dos *block reports* e tem NameNode em alta disponibilidade (*standby* + JournalNodes).
- **Ceph:** não tem servidor central de localização: o algoritmo CRUSH calcula onde cada objeto fica; monitores replicados com Paxos mantêm o mapa do cluster, e os OSDs replicam, fazem *scrubbing* e se recuperam entre si, em paralelo.
- **MinIO:** armazenamento de objetos sem servidor de metadados central, com *erasure coding* entre discos, hash por fragmento contra *bit rot* e *healing* distribuído.

Nosso sistema segue o modelo centralizado do HDFS, mas sem as otimizações que tiram o mestre do caminho dos dados (*pipeline*, *block reports*, HA), e é exatamente ali que os testes mostraram os limites.

## 8. Anexos (no repositório)

| Caminho | Conteúdo |
|---|---|
| `testes/lib.sh`, `funcionais.sh`, `falhas.sh`, `desempenho.sh`, `ambiente.sh` | Scripts de teste (reexecutáveis) |
| `testes/analise.py` | Cálculo das médias, IC 95%, tabelas e gráficos |
| `cmd/bench/` | Gerador de carga, monitor do cluster, verificador e medição de custo de hash/cifra |
| `testes/resultados/ambiente.txt` | Descrição do ambiente medido |
| `testes/resultados/funcionais/` | `resultado.csv` e evidências por teste (`evidencias/F*.log`) |
| `testes/resultados/falhas/T*_r*/` | Por execução: `eventos.csv`, `cluster.csv` (estado a cada 250 ms), `ops.csv` (cada operação), `verify_*.json`, logs de todos os componentes |
| `testes/resultados/desempenho/E*/` | Por configuração e repetição: resumos JSON, CSV por operação, uso de CPU e disco |
| `testes/resultados/tabelas.md`, `analise/` | Todas as tabelas geradas, `metricas.json` e os gráficos |
