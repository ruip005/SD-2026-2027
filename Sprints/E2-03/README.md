# E2-03 — Comunicação líder–réplicas, colocação e escrita replicada

Dois projetos Maven (Java 17+, pacote `tpf`):

- `tpf-lider/`: o `LeaderBot` da E2-02 com o hub pub/sub (`PubSubHub`), o registo de réplicas
  (`ReplicaRegistry`, `HeartbeatMonitor`), a colocação (`Placement`), o catálogo (`Catalog`,
  `EntradaCatalogo`) e o caminho de escrita replicada (`Replicacao`). O arquivo, a selagem e a cifra
  continuam como na E2-02 (ver `../E2-02/README.md`).
- `tpf-replica/`: o `ReplicaService`, sem dependências externas (`java.net.http.WebSocket` e
  Ed25519 do JDK).

As réplicas só recebem chunks já cifrados (`.bin` e `.hdr`). Nunca recebem a `master.key`, o
catálogo nem registos em claro.

## Compilar e arrancar

Em cada uma das duas pastas: `mvn package`.

**Líder com Discord** (configuração da E2-01/E2-02: `DISCORD_TOKEN` e `GUILD_ID` ou
`leader.properties`), na pasta `tpf-lider`:

```powershell
java -jar target/tpf-lider-0.1.0.jar
```

**Líder sem Discord**, para as experiências. Aceita na consola `registar <texto>`,
`rajada <n> <intervaloMs>`, `estado`, `token`, `remover <id>` e `sair`:

```powershell
java -cp target/tpf-lider-0.1.0.jar tpf.LiderConsola
```

**Réplica**: `ReplicaService <id> <url> <quotaBytes> [token]`. O token só é preciso no 1.º arranque.
Cada réplica guarda os dados em `dados-<id>/` e os eventos em `eventos-<id>.txt`, na pasta onde é
lançada.

```powershell
java -jar target/tpf-replica-0.1.0.jar r1 ws://127.0.0.1:8765 8000000 <token>
```

**N réplicas**: gerar N tokens com `/replica-token` (ou `token` na consola) e lançar uma réplica por
token, cada uma com um id diferente. Por exemplo, numa janela PowerShell na pasta `tpf-replica`, com
os tokens um por linha em `tokens.txt` (ficheiro local, fora do Git):

```powershell
$tokens = Get-Content tokens.txt
for ($i = 0; $i -lt $tokens.Count; $i++) {
    Start-Process java -ArgumentList "-jar", "target/tpf-replica-0.1.0.jar", "r$($i + 1)", "ws://127.0.0.1:8765", "8000000", $tokens[$i]
}
```

Nos arranques seguintes, o mesmo comando sem o token. A réplica cria `dados-<id>/registada` quando
o registo fica confirmado e passa a enviar só `OLA;<id>`.

### Parâmetros

Todos se mudam com `-D<propriedade>=<valor>` antes de `-jar` ou `-cp`.

| Constante | Propriedade | Omissão |
| --- | --- | ---: |
| porto do hub | `tpf.porto` | 8765 |
| `PERIODO_HB_MS` | `tpf.periodoHbMs` | 2000 |
| `SUSPEITA_MS` | `tpf.suspeitaMs` | 6000 |
| `MORTA_MS` | `tpf.mortaMs` | 10000 |
| `TOKEN_VALIDADE_MS` | `tpf.tokenValidadeMs` | 600000 |
| `R` | `tpf.r` | 3 |
| `W_MIN` | `tpf.wMin` | 2 |
| `ACK_TIMEOUT_MS` | `tpf.ackTimeoutMs` | 4000 |
| `MAX_RONDAS` | `tpf.maxRondas` | 3 |
| `MARGEM_BYTES` | `tpf.margemBytes` | 65536 |
| `ALFA` | `tpf.alfa` | 1.0 |
| `BACKOFF_MIN_MS` / `BACKOFF_MAX_MS` | `tpf.backoffMinMs` / `tpf.backoffMaxMs` | 1000 / 30000 |

A maioria não é um parâmetro: `Wire.maioria(R) = ⌊R/2⌋+1`. Um chunk passa a `DURAVEL` com
`Wire.acksDuravel(R) = max(W_MIN, ⌊R/2⌋+1)` ACK válidos: 2 com R = 3, 3 com R = 5.

Na réplica, `-Dtpf.falha=hash-errado` e `-Dtpf.falha=id-alheio:<outroId>` introduzem de propósito
as falhas das experiências 8 e 9. Não se usam fora dessas experiências.

## Mensagens

Texto UTF-8, campos separados por `;`, binários em Base64. Os ids de réplica têm 1 a 64 caracteres
`[A-Za-z0-9_-]`. Os `chunkId` são o SHA-256 do `.bin` em hexadecimal minúsculo (64 caracteres).

**Réplica → hub**

| Mensagem | Quando |
| --- | --- |
| `OLA;<id>;<chavePublicaB64>;<token>` | 1.º registo. A chave é a pública Ed25519 em X.509. |
| `OLA;<id>` | Ligações seguintes. |
| `PROVA;<id>;<assinaturaB64>` | Resposta ao desafio: assinatura Ed25519 de `"tpf-registo|" + id + "|" + nonceB64` em UTF-8. |
| `SUB;<topico>` | Só `tpf-r-<o seu id>` e `tpf-ctl`. |
| `PUB;tpf-lider;<mensagem>` | Só para `tpf-lider`; o hub entrega `<mensagem>` ao líder com o id autenticado da ligação. |

**Hub → réplica**

| Mensagem | Tópico |
| --- | --- |
| `DESAFIO;<nonceB64>` | Diretamente na ligação, depois de `OLA`. O nonce tem 32 bytes de `SecureRandom`. |
| `STORE;<chunkId>;<hdrB64>;<binB64>` | `tpf-r-<id>`. `hdr` é a linha `keyVersion;salt;nonce` do `.hdr` e `bin` o chunk cifrado. |

`tpf-ctl` ainda não tem mensagens neste sprint.

**Réplica → líder** (dentro de `PUB;tpf-lider;...`)

| Mensagem | Quando |
| --- | --- |
| `HB;<id>;<usados>;<quota>` | A cada `PERIODO_HB_MS`. `usados` é a soma dos `.bin` em bytes. |
| `INVENTARIO;<id>;<chunkId1>,<chunkId2>,...` | Depois de cada autenticação (lista vazia se não tiver chunks). |
| `ACK;<id>;<chunkId>;<sha256>` | Depois de gravar `.hdr` e `.bin`, ou se o chunk já existia. |

Qualquer mensagem fora de ordem desliga o cliente (código 1008) e regista `ERRO` no líder: algo antes
de `OLA`, algo que não seja `PROVA` depois do `DESAFIO`, um segundo `OLA` ou `PROVA`, `SUB` ou `PUB`
em tópicos não autorizados, ou uma mensagem binária.

### Registo e autenticação

1. `OLA` com 4 campos: o token tem de existir, não ter sido usado e ter menos de
   `TOKEN_VALIDADE_MS`. Um id já registado com outra chave é recusado.
2. O hub responde com `DESAFIO`. O nonce serve para uma única tentativa.
3. O hub verifica a `PROVA` com a chave do `OLA` (1.º registo) ou com a de `replicas.txt`.
4. Só depois de uma `PROVA` válida é que o token é consumido e `id;chavePublicaB64` é acrescentado
   a `replicas.txt` (temporário + `ATOMIC_MOVE`). Se a escrita falhar, o token volta a ficar válido.

## Ficheiros

**Líder** (pasta de trabalho, todos fora do Git): `registos.log`, `master.key`, `selados/` (E2-02),
`replicas.txt` (`id;chavePublicaB64`), `catalogo.txt` e `eventos-lider.txt`.

`catalogo.txt` tem uma linha por chunk, `chunkId;lsnDe;lsnAte;tamanho;replicas;estado`. `tamanho` é o
do `.bin` em bytes e `replicas` são as réplicas com cópia confirmada, separadas por vírgulas. O
estado é `SELADO` ou `DURAVEL`. Subreplicado (menos de R cópias) não é um estado: deriva do número
de cópias. O catálogo é carregado no arranque e reescrito por inteiro (temporário + fsync +
`ATOMIC_MOVE`) a cada alteração. A memória só muda depois de a escrita ter corrido bem. Os chunks
de `selados/` que ainda não estão no catálogo, por exemplo depois de uma falha entre a selagem e o
catálogo, são acrescentados no arranque e replicados.

Eventos do líder (`instante;evento;detalhe`), além dos da E2-02:

| Evento | Detalhe |
| --- | --- |
| `HUB` | porto em que o hub está a escutar |
| `TOKEN` | instante de expiração (o token nunca é escrito) |
| `REGISTADA`, `AUTENTICADA`, `DESLIGADA`, `REMOVIDA` | id da réplica |
| `ERRO` | id ou endereço e motivo |
| `ESTADO` | `<id> <antigo> -> <novo>` |
| `INVENTARIO` | `<id> <n> chunks` |
| `RONDA` | `<chunkId> <k>` |
| `STORE` | `<chunkId> -> <id>` |
| `ACK` | `<chunkId> <id>` |
| `ACK-REJEITADO` | `<chunkId> <id> <motivo>`, com motivo `hash-diferente`, `id-<x>-diferente-da-ligacao` ou `sem-store` |
| `DURAVEL` | `<chunkId>` |
| `SUBREPLICADO` | `<chunkId> <n>/<R>` |

**Réplica**: `dados-<id>/chave.pk8` (privada, PKCS#8) e `dados-<id>/chave.pub` (pública, X.509),
ambas só com acesso para o dono, `dados-<id>/<chunkId>.bin` e `.hdr`, `dados-<id>/registada` e
`eventos-<id>.txt` (`LIGADO`, `DESLIGADO`, `RELIGAR <ms>`, `STORE`, `QUOTA`, `ERRO`).

## Caminho de escrita

1. Quando o `ArquivoLider` grava um chunk em `selados/`, entrega-o à replicação, que o acrescenta ao
   catálogo como `SELADO`.
2. `reserveAndChoose(chunkId, tamanho, R − confirmadas, excluídas)` escolhe as réplicas e reserva-lhes
   o espaço. Se escolher menos do que faltam, regista `SUBREPLICADO` e envia às que houver.
3. `STORE` é publicado em `tpf-r-<id>` de cada escolhida.
4. Um `ACK` só conta se o hash for igual ao `chunkId`, se o id da mensagem for o id autenticado da
   ligação e se essa réplica tiver recebido `STORE` deste chunk. A reserva passa então a `usados`
   (`confirmarReserva`) e a réplica entra nas cópias do catálogo.
5. Com `acksDuravel(R)` cópias o chunk passa a `DURAVEL`.
6. Ao fim de `ACK_TIMEOUT_MS` com menos de R cópias, liberta as reservas das réplicas que não
   responderam e faz nova ronda, excluindo todas as já tentadas, até R cópias ou `MAX_RONDAS`. Isto
   continua depois de o chunk estar `DURAVEL`.

Na réplica, o `STORE` recusa ids que não sejam 64 algarismos hexadecimais, regista `QUOTA` se
`usados + tamanho > quota` e recusa se o SHA-256 do `.bin` for diferente do `chunkId`. Grava o `.hdr` e
depois o `.bin`, cada um com temporário, fsync e `ATOMIC_MOVE`, e só então envia `ACK`. Um `STORE` de
um chunk que já tem responde com `ACK` sem reescrever.

## Colocação

`Placement.choose` é uma função pura. Mantém os candidatos não excluídos com
`livre ≥ tamanho + MARGEM_BYTES`, dá a cada um a pontuação `livre^α / −ln(u)` e devolve os `count`
melhores. `u` vem dos primeiros 53 bits de `SHA-256(chunkId + "|" + replicaId)`, mapeados para
`(v + 0,5) / 2^53`, dentro de ]0,1[. O desempate é pelo id, para que a mesma entrada dê sempre a
mesma escolha. São candidatas as réplicas que não estão `MORTA`, com
`livre = quota − usados − reservados`.

## Threads e sincronização

**Líder**

| Thread | Faz |
| --- | --- |
| eventos JDA | comandos (`/registar`, `/estado`, `/replica-token`, `/replica-remover`) e mensagens de `#arquivo` |
| `rajada-lider` | `/rajada` |
| `selagem-lider` | selagem por tempo (E2-02) |
| threads do `WebSocketServer` | `onOpen`, `onMessage`, `onClose` do hub e, por elas, `HB`, `INVENTARIO` e `ACK` |
| `replicacao-lider` | início de cada escrita, tratamento dos `ACK` e temporizadores de `ACK_TIMEOUT_MS` |
| `heartbeats-lider` | `atualizarEstados` a cada `PERIODO_HB_MS / 2` |

| Estrutura | Partilhada por | Proteção |
| --- | --- | --- |
| `ArquivoLider` | JDA, `rajada-lider`, `selagem-lider` | métodos `synchronized` (E2-02). No fim da selagem só submete uma tarefa à replicação, sem chamar mais nada com o lock. |
| `ReplicaRegistry` | WebSocket (`HB`), `replicacao-lider` (reservas, ACK, timeouts), `heartbeats-lider`, JDA (`/estado`, `/replica-remover`) | métodos `synchronized`. `reserveAndChoose` constrói os candidatos, escolhe e reserva dentro do mesmo lock. |
| `Catalog` | `replicacao-lider` (escreve), JDA (`/estado`) | métodos `synchronized`; `/estado` recebe cópias. |
| escritas em curso (`Replicacao.pendentes`) | só `replicacao-lider` | confinamento a uma thread. O hub e a selagem só submetem tarefas ao executor, sem lock. |
| estado de cada ligação do hub | callbacks dessa ligação | `synchronized (ligacao)`: NOVA → DESAFIADA → AUTENTICADA, nonce e tópicos subscritos. |
| `registadas` e `replicas.txt` | WebSocket (1.º registo), JDA (`/replica-remover`) | lock do hub. O token é consumido dentro deste lock. |
| `subscricoes`, `tokens`, `ligadas` | WebSocket, `replicacao-lider` (`publish`), JDA (`gerarToken`) | `ConcurrentHashMap`. `tokens.remove` é atómico, por isso um token só pode ser consumido uma vez. |
| `Eventos` | todas | `synchronized`; não chama nada com o lock. |

A ordem dos locks é sempre ligação → hub e ligação → `ReplicaRegistry`. O `Catalog` e o
`ReplicaRegistry` nunca se chamam um ao outro, e o `Eventos` é sempre o último. O hub nunca fecha
uma ligação enquanto tem o seu próprio lock, porque `close` pode chamar `onClose` na mesma thread.
Sem ciclos na ordem dos locks não há deadlock.

**Réplica**

| Thread | Faz |
| --- | --- |
| `main` | ciclo de ligação e backoff (1 s, 2 s, ... até 30 s; volta a 1 s depois de uma ligação bem-sucedida, isto é, autenticada e aberta pelo menos um período de heartbeat depois da `PROVA`) |
| callbacks do `HttpClient` | juntam os fragmentos de cada mensagem e passam-na a `trabalho` |
| `trabalho-<id>` | `DESAFIO` e `STORE`, um de cada vez e por ordem |
| `envio-<id>` | envios, um de cada vez, como exige `java.net.http.WebSocket` |
| `hb-<id>` | `HB` a cada `PERIODO_HB_MS` |

A ligação atual, o indicador de autenticação e o instante da `PROVA` mudam juntos sob o lock do
`ReplicaService`. Cada envio leva a ligação em que foi pedido e é descartado se ela já não for a
atual. Assim, um `ACK` ou `HB` de uma ligação antiga nunca segue por uma ligação nova antes da `PROVA`.
O `Armazem` tem os métodos `synchronized` (`trabalho` escreve, `hb-<id>` lê `usados`).

## Testes e experiências

Testes sem Discord nem réplicas reais (na pasta de cada projeto, depois de `mvn package`):

```powershell
java -cp "target/tpf-lider-0.1.0.jar;target/test-classes" tpf.TestesReplicacao
java -cp "target/tpf-lider-0.1.0.jar;target/test-classes" tpf.TestesLogica
java -cp "target/tpf-lider-0.1.0.jar;target/test-classes" tpf.TestesChunkCrypto
java -cp "target/tpf-lider-0.1.0.jar;target/test-classes" tpf.TestesArquivoLider
java -cp "target/classes;target/test-classes" tpf.TestesArmazem
```

`TestesReplicacao` cobre:

- a colocação e o `HeartbeatMonitor`;
- 50 reservas concorrentes numa réplica com espaço para 10;
- o catálogo com R = 3 e R = 5;
- o hub sobre WebSocket real: tokens reutilizados ou expirados, `PROVA` com outra chave, outro id ou
  repetida, mensagens fora de ordem e tópicos alheios;
- o caminho de escrita: ACK com hash errado, sem `STORE` ou com id alheio, `DURAVEL` com 2 ACK e
  3.ª cópia numa nova ronda.

A experiência 5 corre `Placement.choose` diretamente sobre 10 000 `chunkId` para α = 0, 1 e 2:

```powershell
java -cp "target/tpf-lider-0.1.0.jar;target/test-classes" tpf.ExperienciaColocacao 10000
```

As restantes experiências fazem-se com o líder (Discord ou `LiderConsola`) e réplicas reais:

| Exp. | Como |
| ---: | --- |
| 2 | Matar uma réplica e seguir `ESTADO` em `eventos-lider.txt` ou `/estado`. Relançá-la e ver `INVENTARIO`. |
| 3 | Parar o líder e ver `RELIGAR` em `eventos-<id>.txt`. |
| 4 | Com 3 réplicas, usar `/rajada`; confirmar `catalogo.txt` e o SHA-256 dos `.bin` de cada réplica (`Get-FileHash -Algorithm SHA256`). |
| 6 | Parar réplicas até ficarem 2 e depois 1, e repetir a rajada. |
| 7 | Lançar uma réplica com quota pequena. |
| 8, 9 | Relançar uma réplica com `-Dtpf.falha=hash-errado` ou `-Dtpf.falha=id-alheio:<outroId>`. |

## Questões de reflexão

**1. Porque é preciso o token, se a réplica já se autentica com Ed25519? E se for intercetado?**
O desafio-resposta só prova que quem está do outro lado tem a chave privada daquela chave pública.
Qualquer pessoa pode gerar um par de chaves. O token é a prova de que um administrador autorizou a
entrada de uma chave nova. Depois do 1.º registo já não é preciso, porque a chave fica em
`replicas.txt`. Se alguém intercetar o token nos 10 minutos, pode registar uma réplica sua com a sua
chave, desde que o faça antes do dono, porque o token é de uso único. A réplica legítima seria então
recusada. A réplica intrusa receberia chunks, mas só bytes cifrados, e um administrador pode
revogá-la com `/replica-remover`. Por isso o token entrega-se à mão e a resposta a `/replica-token`
é efémera.

**2. Porque é que a réplica assina o id e um prefixo junto com o nonce?**
Para prender a assinatura ao contexto. Com o id, a prova só serve para aquele id: não pode ser
apresentada como prova de outra réplica. Com o prefixo `tpf-registo|`, uma assinatura deste
protocolo não pode ser reaproveitada noutro sítio que assine dados com a mesma chave, nem vice-versa.
O nonce, novo em cada ligação e usado uma vez, impede repetir provas antigas.

**3. Porque é que a escolha e a reserva têm de estar na mesma secção sincronizada?**
Para evitar um check-then-act. Exemplo: a réplica A tem 100 KB livres e selam-se dois chunks de
70 KB ao mesmo tempo. A thread 1 lê 100 KB livres e escolhe A. Antes de reservar, a thread 2 também
lê 100 KB livres e escolhe A. As duas reservam e A fica com 140 KB atribuídos para 100 KB de espaço.
O segundo `STORE` dá `QUOTA` ou a quota é ultrapassada. Dentro da mesma secção, a segunda escolha já
vê os 70 KB reservados pela primeira.

**4. Porque é que a durabilidade exige `W_MIN` e a maioria de R? O que muda com R = 5?**
A maioria acompanha R: quanto mais cópias se pedem, mais têm de estar confirmadas. O mínimo absoluto
garante que nunca basta uma só cópia, mesmo que a maioria de um R pequeno fosse 1. Com R = 5 são
precisos 3 ACK (a maioria). Com W = 1, se essa única réplica falhar antes de haver mais cópias, o chunk
perde-se fora do líder; se o líder também falhar, perde-se de vez. Exigir as R confirmações
tornava cada escrita tão lenta como a réplica mais lenta, e qualquer réplica em baixo bloqueava o
`DURAVEL`. As cópias que faltam são completadas nas rondas seguintes.

**5. Porque é que aqui não há o problema de consistência dos quóruns?**
Só o líder escreve, e cada chunk é imutável e identificado pelo SHA-256 dos seus bytes. Não há
versões diferentes do mesmo chunk nem escritores concorrentes a decidir qual ganha. Duas cópias com
o mesmo `chunkId` têm obrigatoriamente os mesmos bytes, e uma cópia corrompida deteta-se pelo hash.
A maioria aqui serve para durabilidade (sobreviver a falhas), não para escolher o valor mais recente.

**6. Qual é o efeito de α? Com α = 0, o espaço livre ainda influencia a escolha?**
α controla o peso do espaço livre. Com α = 1, cada réplica é a primeira escolha em proporção ao seu
espaço livre. Com α = 2, a proporção é ao quadrado, o que favorece ainda mais as réplicas grandes.
Com α = 0, `livre^0 = 1` e a escolha fica uniforme. Mesmo assim, o espaço livre ainda influencia
pelo filtro, porque uma réplica com `livre < tamanho + MARGEM_BYTES` nunca é candidata. Também
influencia indiretamente porque as reservas reduzem o livre.

**7. Porque é que a réplica só pode enviar `ACK` depois de gravar com `ATOMIC_MOVE`?**
O líder conta o ACK como uma cópia durável e pode marcar o chunk `DURAVEL` com ele. Se a réplica
respondesse antes, uma falha a meio deixava o catálogo a apontar para uma cópia que não existe. Com
temporário, fsync e `ATOMIC_MOVE`, o ficheiro com o nome final ou não existe ou está completo. Um
`.bin` parcial nunca tem o nome do chunk, por isso o inventário e os `STORE` seguintes também não se
enganam.

**8. Porque é que o líder usa o id autenticado da ligação, e não o `<id>` escrito no `ACK`?**
O texto da mensagem é escrito pela réplica e pode mentir. Uma réplica autenticada pode escrever o id
de outra no ACK. O único id em que o líder pode confiar é o que foi provado no desafio-resposta
daquela ligação. Se usasse o id da mensagem, uma réplica podia fazer contar cópias que nunca foram
gravadas noutra réplica, e um chunk podia ficar `DURAVEL` sem ter as cópias. Por isso um ACK com um
id diferente do da ligação é rejeitado.
