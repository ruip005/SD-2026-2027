# E2-04 — Manutenção da replicação, manifesto e recuperação

Dois projetos Maven (Java 17+, pacote `tpf`):

- `tpf-lider/`: o `LeaderBot` da E2-02 com o hub pub/sub (`PubSubHub`), o registo de réplicas
  (`ReplicaRegistry`, `HeartbeatMonitor`), a colocação (`Placement`), o catálogo (`Catalog`,
  `EntradaCatalogo`) e o caminho de escrita replicada (`Replicacao`). Novos na E2-04: o `Reconciler`
  (reparação, excesso, posse, manifesto), o `Recovery` (`/recuperar` e `recuperarTudo`), o `Manifestos`
  (cifra e versão do manifesto), `Pedidos` (liga respostas a pedidos), `Desafios` (`desafios.txt`) e a
  ferramenta `ArquivoCheck`. O arquivo, a selagem e a cifra continuam como na E2-02 (ver
  `../E2-02/README.md`).
- `tpf-replica/`: o `ReplicaService`, sem dependências externas (`java.net.http.WebSocket` e
  Ed25519 do JDK).

As réplicas só recebem chunks já cifrados (`.bin` e `.hdr`) e o manifesto, também cifrado. Nunca
recebem a `master.key`, o catálogo nem registos em claro, e nunca decifram nada.

## Compilar e arrancar

Em cada uma das duas pastas: `mvn package`.

**Líder com Discord** (configuração da E2-01/E2-02: `DISCORD_TOKEN` e `GUILD_ID` ou
`leader.properties`), na pasta `tpf-lider`:

```powershell
java -jar target/tpf-lider-0.1.0.jar
```

**Líder sem Discord**, para as experiências. Aceita na consola `registar <texto>`,
`rajada <n> <intervaloMs>`, `estado`, `token`, `remover <id>`, `recuperar <de> <ate>`, `config r <n>`
e `sair`:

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
| `RECONCILIACAO_MS` | `tpf.reconciliacao` | 5000 |
| `MANIFESTO_MS` | `tpf.manifesto` | 30000 |
| `ESPERA_MANIFESTO_MS` | `tpf.esperaManifesto` | 10000 |
| `REPARACOES_POR_RONDA` | `tpf.reparacoes` | 20 |
| `DESAFIOS_POR_CHUNK`, `DESAFIO_BYTES` | (constantes) | 8, 1024 |

A maioria não é um parâmetro: `Wire.maioria(R) = ⌊R/2⌋+1`. Um chunk passa a `DURAVEL` com
`Wire.acksDuravel(R) = min(R, max(W_MIN, ⌊R/2⌋+1))` ACK válidos: 2 com R = 3, 3 com R = 5. O `min`
(novo) só conta com `/config r 1`, onde a única cópia tem de poder tornar o chunk `DURAVEL`.

**Porque `MANIFESTO_MS` = 30 s.** O manifesto não depende deste período para ser atual: o reconciliador
volta a publicá-lo cerca de 200 ms depois de qualquer alteração ao catálogo (ACK, `DURAVEL`, reparação,
remoção, inventário), por isso uma cópia que acabou de ficar `DURAVEL` já consta de um manifesto antes
de o líder poder falhar de forma relevante. `MANIFESTO_MS` só fixa de quanto em quanto tempo a última
versão é repetida (sem a incrementar) a quem a possa ter perdido. 30 s são 6 rondas de reconciliação e
cerca de 3 × `ACK_TIMEOUT_MS`: uma réplica que se ligue tarde fica em dia em menos de meio minuto, e o
custo é desprezável (uma linha de cerca de 150 bytes por chunk, a cada 30 s e por réplica). Com um
período menor a rede fica ocupada sem benefício, e com um muito maior uma réplica regressada podia
guardar um manifesto antigo durante muito tempo. Uma réplica que regressa recebe logo a última versão,
quando envia o seu `INVENTARIO`.

**Falhas das experiências.** `-Dtpf.falha=<nome>[,<nome>...]`, lido nos dois projetos. Não se usam fora
das experiências.

| Falha | Nome | Onde | Efeito |
| --- | --- | --- | --- |
| E2-03 | `hash-errado`, `id-alheio:<id>` | réplica | o ACK sai com hash ou id errados |
| 1 | `sem-reserva` | líder | `reserveAndChoose` deixa de reservar espaço |
| 2 | `chunkid-claro` | líder | o `chunkId` passa a ser o SHA-256 do texto em claro |
| 3 | `ack-antes-de-gravar` | réplica | o ACK sai e o chunk só é gravado `-Dtpf.falha.atrasoMs` (3000) depois |
| 4 | `so-vivas` | líder | o reconciliador só conta cópias em réplicas `VIVA` |
| 5 | `manifesto-primeiro` | líder | `recuperarTudo` aceita o 1.º manifesto que autentica |
| 6 | `nonce-zero` | líder | o nonce de todos os chunks é zero. A chave de cada chunk deriva de um sal aleatório próprio, por isso a cifra continua a abrir (e a repetição só se vê no `ArquivoCheck`); com um sal também fixo, o GCM ficaria quebrado |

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

| `FETCH;<pedido>;<chunkId>` | `tpf-r-<id>` |
| `DELETE;<chunkId>` | `tpf-r-<id>` |
| `MANIFESTO;<versao>;<chunkId>;<versaoChave>;<salt>;<nonce>;<dados>` | `tpf-r-<id>` |
| `MANIFESTO?;<pedido>` | `tpf-ctl` |
| `INVENTARIO?;<pedido>` | `tpf-r-<id>` ou `tpf-ctl` |
| `POSSE?;<pedido>;<chunkId>;<inicio>;<comprimento>;<nonce>` | `tpf-r-<id>` |

Cada mensagem tem `encode()` e `decode(String)` em `Wire` (dos dois projetos). O `decode` recusa o que
estiver mal formado: ids que não são 64 algarismos hexadecimais, pedidos fora de `[A-Za-z0-9_-]{1,64}`,
Base64 inválido, um `n` de `INVENTARIO` diferente do número de ids, ou um `POSSE?` de mais de 1 MiB.
O `<pedido>` é gerado pelo líder (`Pedidos.novoId`); `-` é o pedido do inventário espontâneo.

**Réplica → líder** (dentro de `PUB;tpf-lider;...`)

| Mensagem | Quando |
| --- | --- |
| `HB;<id>;<usados>;<quota>;<versaoManifesto>` | A cada `PERIODO_HB_MS`. `usados` é a soma dos `.bin` em bytes. O líder também aceita o `HB` de 4 campos da E2-03. |
| `INVENTARIO;<id>;<pedido>;<n>;<chunkId1>,<chunkId2>,...` | Depois de cada autenticação (pedido `-`, lista vazia se não tiver chunks) e como resposta a `INVENTARIO?`. |
| `DATA;<id>;<pedido>;<chunkId>;<versaoChave>;<salt>;<nonce>;<dados>` | Resposta a `FETCH`. Sem o chunk, não responde. Não verifica o que devolve. |
| `MANIFESTO;<versao>;<chunkId>;<versaoChave>;<salt>;<nonce>;<dados>` | Resposta a `MANIFESTO?`, se tiver um. |
| `POSSE;<id>;<pedido>;<sha256>` | `SHA-256(nonce ‖ bytes)` do intervalo pedido, em hexadecimal. Sem os bytes, não responde. |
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
`replicas.txt` (`id;chavePublicaB64`), `catalogo.txt`, `eventos-lider.txt` e, da E2-04,
`desafios.txt`, `manifesto.versao` e (só durante uma recuperação total) `recuperacao.em-curso`.

`desafios.txt`: uma linha `chunkId;inicio;comprimento;nonceB64;esperado` por desafio por usar. O líder
gera `DESAFIOS_POR_CHUNK` quando sela o chunk, com `esperado = SHA-256(nonce ‖ bytes[inicio, inicio +
comprimento))` em hexadecimal. Ao usar um desafio, a linha sai do ficheiro. `manifesto.versao`: a última
versão de manifesto reservada, gravada antes de ser usada.

**Formato do manifesto.** O texto em claro é `versao;<n>` numa linha e depois o conteúdo de
`catalogo.txt` (uma linha por chunk, por ordem de inserção). Cifra-se com `ChunkCrypto.seal`, tal como
um chunk (HKDF a partir da `master.key` e de um sal novo, AES-256-GCM, `aad` = prefixo, versão de chave, sal e nonce), e o
`chunkId` do manifesto é o SHA-256 do texto cifrado. A versão repete-se dentro do cifrado: ao abrir,
a de fora tem de ser igual à de dentro. Uma réplica que mude o número da mensagem para fazer passar
um manifesto antigo por mais recente é assim apanhada.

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
| `SUBREPLICADO` | `<chunkId> <n>/<R>` (cópias em réplicas não `MORTA`) |
| `REPARACAO` | `<chunkId>;<origem>;<destino>`, com `origem` = `selados` ou a réplica do `FETCH` |
| `EXCESSO` | `<chunkId>;<n>/<R>` |
| `REMOVIDO` | `<chunkId>;<replica>` (excesso ou chunk desconhecido) |
| `DESCONHECIDO` | `<chunkId>;<replica>`: chunk de um inventário que o catálogo não conhece |
| `COPIA-EM-FALTA` | `<chunkId>;<replica>`: o catálogo atribuía-lhe uma cópia que o inventário não tem |
| `REGRESSO` | `<replica>`: inventário de uma réplica que estava `MORTA` |
| `POSSE`, `POSSE_FALHOU` | `<chunkId>;<replica>` |
| `INTEGRIDADE` | `<chunkId>;<replica>`: hash ou etiqueta GCM falharam (cópia retirada do catálogo e apagada) |
| `MANIFESTO` | `<versao>` publicada. `MANIFESTO-RECUPERADO` e `MANIFESTO-IGNORADO`: `<versao>;<replica>` |
| `ADOTADO` | `<chunkId>;<lsnDe>;<lsnAte>`: chunk selado depois do último manifesto, aberto com a chave e aceite |
| `RECUPERACAO`, `RECUPERADO` | início/nada a recuperar; `<lsnDe>;<lsnAte>;<nRegistos>` |
| `CONFIG` | `r <antes> -> <depois>` |

**Réplica**: `dados-<id>/chave.pk8` (privada, PKCS#8) e `dados-<id>/chave.pub` (pública, X.509),
ambas só com acesso para o dono, `dados-<id>/<chunkId>.bin` e `.hdr`, `dados-<id>/registada` e
`eventos-<id>.txt` (`LIGADO`, `DESLIGADO`, `RELIGAR <ms>`, `STORE`, `QUOTA`, `ERRO` e, da E2-04, `FETCH`,
`REMOVIDO`, `MANIFESTO`, `MANIFESTO?`, `POSSE`, `FALHA`), `dados-<id>/manifesto.bin` (a mensagem
`MANIFESTO` de maior versão, escrita de forma atómica, que a réplica nunca abre) e `dados-<id>/quota.txt`
(para o `ArquivoCheck`).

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

## Manutenção, manifesto e recuperação (E2-04)

**Reconciliador.** `Reconciler.ronda()` corre a cada `RECONCILIACAO_MS` na thread `reconciliador-lider`.
Cada passo está protegido por `try/catch`: uma ronda que falha nunca impede as seguintes.

1. *Reparar.* Para cada chunk conta as cópias em réplicas `VIVA` ou `SUSPEITA` (uma réplica desconhecida
   conta como `MORTA`). Com menos de R, regista `SUBREPLICADO` (só quando o número muda), ordena por menos
   cópias e, no máximo `REPARACOES_POR_RONDA` por ronda, obtém os bytes de `selados/` (confirma o hash) ou,
   se não os tiver, por `FETCH` à réplica viva mais rápida, e entrega-os à `Replicacao.reparar`. Esta cria
   uma escrita pendente, escolhe o destino com `reserveAndChoose` (excluindo as réplicas que já têm o chunk,
   mesmo `MORTA`) e envia `STORE`. O `ACK` é validado pelo mesmo caminho da E2-03, com as mesmas rondas e
   temporizadores. Regista `REPARACAO`.
2. *Excesso.* Com mais de R cópias não `MORTA`, apaga (`DELETE`) das réplicas com menos espaço livre até
   restarem R, retira-as do catálogo e regista `EXCESSO` e `REMOVIDO`.
3. *Posse.* Um `POSSE?` por ronda, a uma réplica `VIVA` e a um chunk dela escolhidos ao acaso, com um
   desafio que ainda não tenha sido usado (se o chunk os gastou todos e o líder ainda tem o `.bin` em
   `selados/`, geram-se outros). Resposta errada: `POSSE_FALHOU`, a cópia sai do catálogo e é apagada na
   réplica. Sem resposta em `ACK_TIMEOUT_MS`: `POSSE_FALHOU` e a cópia só sai do catálogo. A reposição
   fica para a ronda seguinte.
4. *Manifesto.* Publica quando o catálogo mudou, ou repete a última versão a cada `MANIFESTO_MS`. Cada
   publicação nova reserva a versão `max(versão local, maior versão vista nos HB) + 1`.

Um inventário (`onInventario`) acrescenta ao catálogo as cópias que a réplica tem e o catálogo não sabia,
retira as que o catálogo lhe atribuía e ela já não tem, manda apagar os chunks que o catálogo não
conhece (exceto os que ainda estão em `selados/`, que o arranque vai registar) e remove o excesso que
isto crie. Antes de o reconciliador estar ativo os inventários ficam em fila: com o catálogo por
reconstruir, tudo pareceria desconhecido e seria apagado.

**Recuperação parcial** (`/recuperar <de> <ate>`, `Recovery.recuperarComRelatorio`). Só lê das réplicas:
para cada chunk do catálogo que cubra o intervalo, `FETCH` às réplicas não `MORTA` por ordem de tempo de
resposta (média móvel do atraso dos últimos heartbeats e dos `FETCH`). Em cada resposta confirma
`SHA-256(dados) = chunkId` **antes** de abrir, depois abre com `ChunkCrypto.open` (etiqueta GCM) e confirma
o intervalo de LSN. Qualquer falha de integridade regista `INTEGRIDADE`, retira a cópia do catálogo, manda
apagá-la e passa à réplica seguinte; a falta de resposta passa à seguinte sem `INTEGRIDADE`. Um chunk sem
nenhuma cópia válida dá `ERRO` e o intervalo de LSN em falta. O relatório distingue os LSN em falta dos que
ainda não têm chunk (registos no chunk aberto).

**Recuperação total** (`Recovery.recuperarTudo`). O `Lider` decide-o antes de criar qualquer ficheiro:
há `master.key` e não há `catalogo.txt` (ou ficou uma `recuperacao.em-curso` de uma tentativa a meio).
Passos: (1) escreve a marca; (2) publica `MANIFESTO?` em `tpf-ctl` a cada segundo, durante
`ESPERA_MANIFESTO_MS` (as réplicas que ainda estão em backoff só aparecem depois: se ainda não há nenhum
manifesto e faltam réplicas por ligar, espera mais, até `BACKOFF_MAX_MS`); (3) abre cada manifesto
(hash, GCM, versão de dentro = versão de fora) e escolhe a **versão mais alta que autentica**,
registando os outros em `MANIFESTO-IGNORADO` e os inválidos em `INTEGRIDADE`; (4) pede `INVENTARIO?` e
aplica `onInventario`. Os chunks que as réplicas têm e o manifesto não (selados depois da última versão)
e que o líder consegue abrir são adotados (`ADOTADO`) em vez de apagados; (5) vai buscar todos os chunks,
exigindo LSN contíguos desde 1; (6) escreve `selados/`, `desafios.txt`, `registos.log` e por fim apaga a
marca (o `catalogo.txt` é escrito logo no passo 4). A versão de manifesto passa a ser, pelo menos, a mais
alta recuperada. O `ArquivoLider` arranca depois e encontra `registos.log` e `selados/` coerentes, por
isso o LSN seguinte é o último recuperado + 1.

O líder **não arranca** (exceção com mensagem) se as réplicas têm chunks mas nenhum manifesto autentica,
se faltam LSN, se um chunk não tem nenhuma cópia válida, ou se `registos.log` ou `selados/` já têm
dados locais sem a marca. Prefere-se parar a apagar, via inventário, o que não se percebeu.

Perde-se o que ainda não estava num chunk selado e `DURAVEL`: o chunk aberto (até `SELAGEM_MS` = 5 s) e
um chunk selado à espera dos `ACK` (até `ACK_TIMEOUT_MS` = 4 s por ronda). A janela é de cerca de 9 s
(`SELAGEM_MS + ACK_TIMEOUT_MS`) mais o tempo de uma publicação do manifesto (cerca de 200 ms depois do
`DURAVEL`). Um chunk selado depois do último manifesto, mas já gravado numa réplica, é adotado.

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
| `replicacao-lider` | início de cada escrita, tratamento dos `ACK`, temporizadores de `ACK_TIMEOUT_MS` e, na E2-04, todas as alterações às cópias: reparações, remoção de excesso, descarte de cópias e inventários |
| `heartbeats-lider` | `atualizarEstados` a cada `PERIODO_HB_MS / 2` |
| `reconciliador-lider` | `Reconciler.ronda` e a publicação do manifesto. Pode bloquear à espera de `FETCH` e `POSSE` |
| `recuperar-lider` | `/recuperar` (rede e disco, fora da thread do JDA) |

| Estrutura | Partilhada por | Proteção |
| --- | --- | --- |
| `ArquivoLider` | JDA, `rajada-lider`, `selagem-lider` | métodos `synchronized` (E2-02). No fim da selagem só submete uma tarefa à replicação, sem chamar mais nada com o lock. |
| `ReplicaRegistry` | WebSocket (`HB`), `replicacao-lider` (reservas, ACK, timeouts), `heartbeats-lider`, JDA (`/estado`, `/replica-remover`) | métodos `synchronized`. `reserveAndChoose` constrói os candidatos, escolhe e reserva dentro do mesmo lock. |
| `Catalog` | `replicacao-lider` (escreve), `reconciliador-lider` (lê instantâneos), JDA (`/estado`), `recuperar-lider` | métodos `synchronized`; as leituras devolvem cópias. `geracao` sobe a cada alteração. |
| `Pedidos` | WebSocket (entrega respostas), `reconciliador-lider` e `recuperar-lider` (esperam) | `ConcurrentHashMap` e `CompletableFuture`. Uma resposta só conta se vier da réplica interrogada (id autenticado) e de um pedido ainda aberto. |
| `Desafios` | `replicacao-lider` (gera), `reconciliador-lider` (usa) | métodos `synchronized`; cada uso reescreve `desafios.txt` de forma atómica. |
| `Manifestos` (versão) | `reconciliador-lider`, `recuperar-lider` | métodos `synchronized`; a versão grava-se antes de ser usada. |
| escritas em curso (`Replicacao.pendentes`) | só `replicacao-lider` | confinamento a uma thread. O hub e a selagem só submetem tarefas ao executor, sem lock. |
| estado de cada ligação do hub | callbacks dessa ligação | `synchronized (ligacao)`: NOVA → DESAFIADA → AUTENTICADA, nonce e tópicos subscritos. |
| `registadas` e `replicas.txt` | WebSocket (1.º registo), JDA (`/replica-remover`) | lock do hub. O token é consumido dentro deste lock. |
| `subscricoes`, `tokens`, `ligadas` | WebSocket, `replicacao-lider` (`publish`), JDA (`gerarToken`) | `ConcurrentHashMap`. `tokens.remove` é atómico, por isso um token só pode ser consumido uma vez. |
| `Eventos` | todas | `synchronized`; não chama nada com o lock. |

A ordem dos locks é sempre ligação → hub e ligação → `ReplicaRegistry`. O `Catalog` e o
`ReplicaRegistry` nunca se chamam um ao outro (`Catalog.copiasNaoMortas` copia as cópias com o lock do
catálogo e só depois consulta o registo), e o `Eventos` é sempre o último.

**Como se evita que o reconciliador leia o catálogo a meio de um `ACK`.** Há duas defesas.
(1) `Catalog` é `synchronized` e cada alteração é uma só operação (um `ACK` acrescenta a réplica, ou o
estado `DURAVEL`, de uma vez), por isso uma leitura vê o antes ou o depois, nunca a meio. A ronda trabalha
com uma cópia (`entradas()`), nunca com a lista viva. (2) Mesmo uma cópia correta pode ficar antiga: a
ronda vê 2 cópias, entretanto chega o 3.º `ACK`, e reparar agora criaria uma 4.ª. Por isso o
reconciliador só *decide* na sua thread; quem *age* é a `replicacao-lider`, a mesma que trata dos `ACK`.
Aí relê as cópias (`repararAgora` e `removerExcessoAgora`) e desiste se já não for preciso. Como os `ACK`
e as reparações passam todos por esta thread, nenhum `ACK` chega a meio de uma ação. Se uma reparação
estiver a decorrer para o chunk (`emReparacao`) a ronda não lança outra. A `reconciliador-lider` espera
pela `replicacao-lider`, nunca o contrário, por isso não há ciclo. O hub nunca fecha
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

Testes sem Discord (na pasta de cada projeto, depois de `mvn package`):

```powershell
java -cp "target/tpf-lider-0.1.0.jar;target/test-classes" tpf.TestesReplicacao
java -cp "target/tpf-lider-0.1.0.jar;target/test-classes" tpf.TestesE204
java -cp "target/tpf-lider-0.1.0.jar;target/test-classes" tpf.TestesLogica
java -cp "target/tpf-lider-0.1.0.jar;target/test-classes" tpf.TestesChunkCrypto
java -cp "target/tpf-lider-0.1.0.jar;target/test-classes" tpf.TestesArquivoLider
java -cp "target/classes;target/test-classes" tpf.TestesArmazem          # em tpf-replica
```

`TestesReplicacao` (E2-03) cobre a colocação, o `HeartbeatMonitor`, as reservas concorrentes, o hub
sobre WebSocket real e o caminho de escrita. `TestesE204` cobre, sem rede: o `encode`/`decode` de todas as
mensagens novas e as recusas, `Catalog` (remover cópias, `chunksEntre`, manifesto ida e volta,
`substituir`), o manifesto (chave errada, versão de fora diferente da de dentro, byte alterado com o hash
refeito, versão persistida), `Desafios`, `Pedidos`, o tempo de resposta do `HeartbeatMonitor` e as falhas
2 e 6. `TestesArmazem` (réplica) cobre `FETCH`, `DELETE`, `POSSE?` e o manifesto.

`TestesRecuperacao` é de ponta a ponta: um `Lider` real e réplicas reais (processos `ReplicaService`),
com os prazos encurtados. Precisa das classes da réplica:

```powershell
java -Dtpf.replicaClasses=..\tpf-replica\target\classes -cp "target/tpf-lider-0.1.0.jar;target/test-classes" tpf.TestesRecuperacao
```

Cenário 1: quatro réplicas, `kill -9` a uma, reparação até R cópias nas vivas, regresso com `REGRESSO`,
`EXCESSO` e `REMOVIDO`, manifesto igual em todas, uma cópia apagada e outra zerada à mão, `POSSE_FALHOU` nas
duas e reposição. Cenário 2 (a Figura 4): uma réplica fica parada com o manifesto antigo, o líder continua,
perde o disco (só `master.key` e `replicas.txt`), recupera (`RECUPERADO`, manifesto antigo ignorado,
`registos.log` igual ao original, `selados/` repostos), `/recuperar` devolve os registos, a numeração
continua e a réplica antiga regressa e fica com o número certo de cópias. Os dois terminam com o
`ArquivoCheck`.

### ArquivoCheck

```powershell
java -cp target/tpf-lider-0.1.0.jar tpf.ArquivoCheck <pastaLider> dados-A dados-B dados-C dados-D [falhas.txt]
```

`falhas.txt`: uma linha `<replica>;<instante>` por falha (ISO-8601, por exemplo
`A;2026-12-07T10:15:30Z`, ou milissegundos desde 1970). O `ArquivoCheck` só lê ficheiros. Termina com
código 1 se houver registos duráveis perdidos, texto em claro nas réplicas, chunks com o SHA-256 diferente
do `chunkId`, nonces repetidos ou uma réplica acima da quota.

- A *referência* da secção 1 são os eventos `REGISTO` de `eventos-lider*.txt`. Se o disco do líder vai
  ser apagado, **antes** disso copie o `eventos-lider.txt` para a pasta final com outro nome (por exemplo
  `eventos-lider-antes.txt`).
- Secção 5: procura em todos os ficheiros das pastas das réplicas, com uma janela de 9 caracteres, cada
  sequência de 9 caracteres dos textos de `registos.log`, e o conteúdo da `master.key`.

### Experiências

As experiências 11(a) a 11(f) e as falhas 1 a 6 fazem-se com o líder (Discord ou `LiderConsola`) e 4
réplicas reais, R = 3, α = 1. Provocam-se as falhas com `kill -9`, `kill -STOP` e `kill -CONT`
(`Stop-Process -Force` no Windows). Guardar sempre as pastas e o `falhas.txt`.

| Exp. | Como (resumo) |
| --- | --- |
| 11(a) | 90 registos, falhar A, esperar a reparação, 5 registos, copiar `eventos-lider.txt`, apagar o disco do líder (só `master.key` e `replicas.txt`), arrancar, fazer A regressar. Esperado: `RECUPERADO;1;90;90`, `MANIFESTO-IGNORADO` da v1 de A, `REMOVIDO` do excesso, LSN 91 a 95 perdidos. |
| 11(b) | `/rajada 400 50` até `SUBREPLICADO`, com `-Dtpf.alfa=0`, `1` e `2`. `ArquivoCheck`, secção 3. |
| 11(c) | `/rajada 300 100` e falhar uma réplica diferente de cada vez, três vezes. `ArquivoCheck` com `falhas.txt`, secção 4. |
| 11(d) | `/config r 2`, `4`, `3`. Juntar a réplica E (10 MB) e registar 200 registos. |
| 11(e) | `/rajada 300 100`, `kill -9` ao líder, apagar o disco, recuperar. Os registos perdidos têm de estar no chunk aberto ou à espera de `ACK`. |
| 11(e) variante | O mesmo, trocando antes o `manifesto.bin` de uma réplica por uma cópia antiga. |
| 11(f) | Alterar um byte de um `.bin` em B, trocar dois `.bin` em C, apagar três em D. Depois, recuperação total. |
| Falha 1 | `-Dtpf.falha=sem-reserva` no líder e `/rajada 200 10` com quotas pequenas. |
| Falha 2 | `-Dtpf.falha=chunkid-claro` no líder: as réplicas recusam o `STORE` (o SHA-256 do `.bin` não é o `chunkId`) e nenhum chunk chega a `DURAVEL`. |
| Falha 3 | `-Dtpf.falha=ack-antes-de-gravar` numa réplica e `kill -9` logo depois do ACK. |
| Falha 4 | `-Dtpf.falha=so-vivas` no líder e `kill -STOP` 10 s a uma réplica (sem `MORTA`: use `-Dtpf.mortaMs` maior). |
| Falha 5 | `-Dtpf.falha=manifesto-primeiro` no líder, com o ensaio 11(e) variante. |
| Falha 6 | `-Dtpf.falha=nonce-zero` no líder. O `ArquivoCheck` conta os nonces repetidos. |

Antes de qualquer experiência, `TestesRecuperacao` mostra o comportamento esperado em ponto pequeno.

## 13. Resultados

Preencher com os valores medidos nas execuções (`eventos-lider.txt` e `ArquivoCheck`). Não estão preenchidos
neste repositório: dependem das máquinas e dos tempos de cada execução.

**Desempenho**

| Medida | Experiência | Valor |
| --- | --- | --- |
| Ocupação por réplica e desvio-padrão, α = 0 / 1 / 2 | 11(b) | |
| Instante de `MORTA` → 1.ª `REPARACAO` → último `ACK` | 11(c), 3 falhas | |
| Chunks reparados / excesso removido no regresso | 11(c) | |
| Tempo de convergência de `/config r` (2, 4, 3) | 11(d) | |
| Fração dos chunks novos recebida por E | 11(d) | |
| Duração de `recuperarTudo` e nº de registos | 11(a), 11(e) | |

**Cenários de falha**

| Cenário | Escritas aceites durante a falha | Menor nº de cópias de um chunk | Registos perdidos | Quem detetou e quando | Reposição automática? |
| --- | --- | --- | --- | --- | --- |
| 11(a) | | | | | |
| 11(c), réplica 1 | | | | | |
| 11(c), réplica 2 | | | | | |
| 11(c), réplica 3 | | | | | |
| 11(e) | | | | | |
| 11(e) variante | | | | | |
| 11(f), B (byte alterado) | | | | | |
| 11(f), C (`.bin` trocados) | | | | | |
| 11(f), D (3 apagados) | | | | | |
| Falha 1 | | | | | |
| Falha 2 | | | | | |
| Falha 3 | | | | | |
| Falha 4 | | | | | |
| Falha 5 | | | | | |
| Falha 6 | | | | | |

## Questões de reflexão

**1. Porque é que é o catálogo, e não as réplicas, que torna os dados recuperáveis? O que se perderia se só existissem os chunks?**
Cada chunk é um bloco cifrado e anónimo: o nome é um hash, o conteúdo só se abre com a `master.key`, e nada
diz que LSN contém, em que ordem vem, nem que existe outro chunk. O catálogo (`chunkId`, `lsnDe`, `lsnAte`,
réplicas) é o que dá ordem e estrutura: sabe-se quais são os chunks que formam o arquivo, que não falta
nenhum LSN e onde está cada cópia. Só com os chunks, abrir cada um daria os registos, mas não se
saberia se faltava algum (um chunk perdido seria invisível), nem quais pertencem a este arquivo e quais são
lixo, nem em que réplica pedir cada um. Em contrapartida, o catálogo sem os chunks não recupera registo
nenhum. Por isso são precisos os dois, e o catálogo é guardado (cifrado) nas réplicas, no manifesto.

**2. Na Figura 4, o que acontece a c1 quando A regressa em t = 62 s com o manifesto v1? Porque é que v1 é ignorado, e o que garante que uma réplica não consegue fazer passar um manifesto falso?**
Quando A regressa, c1 já foi reparada noutra réplica e tem, portanto, R cópias vivas mais a de A:
R + 1 cópias. O `INVENTARIO` de A faz o líder registar essa cópia e o `removerExcesso` manda `DELETE` à
réplica com menos espaço livre, até restarem R. v1 é um manifesto autêntico, mas antigo: na recuperação
total o líder escolhe a versão mais alta que autentica, por isso v1 só aparece como `MANIFESTO-IGNORADO`.
Uma réplica não consegue forjar um manifesto porque não tem a `master.key`: sem ela não produz um cifrado
que passe a etiqueta GCM. Também não consegue passar um antigo por recente trocando o número, porque a
versão está repetida dentro do cifrado e `Manifestos.abrir` exige que a de fora seja igual. O que pode
fazer é devolver um antigo, e é para isso que serve escolher a versão mais alta.

**3. Que informação dá o manifesto v3 a uma réplica que o guarda? Justificar com o modelo zero-knowledge.**
Só vê um `chunkId` (hash do cifrado), a versão da chave, o sal, o nonce, o tamanho aproximado e o número
da versão (v3). Não vê os `chunkId` de que o catálogo é feito, os LSN, os tamanhos nem as réplicas, porque
tudo isso está dentro do cifrado AES-256-GCM e a chave nunca sai do líder. Aprende, no máximo, que o
catálogo mudou três vezes e quanto ocupa, o que também o seu próprio `HB` já lhe diz. Não consegue
abri-lo, alterá-lo sem ser detetada (GCM) nem decidir nada com ele: guarda-o e devolve-o.

**4. Porque é que o `chunkId` é calculado sobre o texto cifrado e não sobre o texto em claro? Relacionar com a Falha 2.**
Há duas razões. A réplica, que nunca decifra, só consegue verificar a integridade de algo que vê:
`SHA-256(.bin) = chunkId` verifica-se sem chave. Se o id fosse o hash do claro, a réplica teria de
confiar no líder. Além disso, o hash do claro revelaria algo sobre o conteúdo: qualquer pessoa com um
palpite do texto (ou do conjunto de textos possíveis) confirmava-o calculando o hash, e dois chunks com o
mesmo texto teriam o mesmo id. Com a Falha 2 (`chunkid-claro`) o id deixa de ser o hash do `.bin`: as
réplicas recusam o `STORE` (hash diferente) e nenhum chunk chega a `DURAVEL`. Se uma réplica deixasse
passar, perdia-se a deteção de corrupção sem chave, e o `chunkId` deixava de proteger o conteúdo.

**5. Mostrar no código onde se constrói o `aad`, onde se verifica o hash antes de decifrar e como `recuperarTudo` escolhe a versão mais alta.**
- O `aad` constrói-se em `ChunkCrypto.cipher(...)` (`updateAAD` com o prefixo, a versão de chave, o sal e o
  nonce) e é o mesmo para chunks e manifestos, porque o manifesto usa `ChunkCrypto.seal` em
  `Manifestos.selar`.
- O hash verifica-se antes de decifrar em `ChunkCrypto.open` (compara `SHA-256(cifrado)` com o `chunkId`
  antes de `doFinal`). Nos chunks, `Recovery.obter` repete a verificação logo à chegada
  (`Placement.hex(d.dados())` contra o `chunkId`), antes de chamar `open`. Nos manifestos,
  `Manifestos.abrir` chama `open`.
- `Recovery.recuperarTudo` percorre os manifestos recebidos, abre cada um com `Manifestos.abrir`
  (descarta os que falham) e fica com o de maior `versao()`. Com `-Dtpf.falha=manifesto-primeiro` fica com o
  primeiro que autentica.

**6. Que inconsistência pode ocorrer se o reconciliador ler o catálogo durante o processamento de um `ACK`? Como foi evitada?**
Duas. Uma leitura a meio da alteração (a cópia já na lista mas o estado `DURAVEL` ainda não), que o lock do
`Catalog` e as leituras por cópia impedem. E uma decisão com dados já antigos: a ronda vê 2 cópias, o 3.º
`ACK` chega logo a seguir e a reparação cria uma 4.ª cópia, a apagar depois como excesso. Evitou-se fazendo
as ações na `replicacao-lider`, a thread dos `ACK`, com as cópias relidas lá dentro (ver "Como se evita que
o reconciliador leia o catálogo a meio de um `ACK`"). O excesso que mesmo assim apareça é removido.

**7. Porque é que as cópias de réplicas `SUSPEITA` continuam a contar? Comparar com os resultados da Falha 4.**
`SUSPEITA` quer dizer só que falharam alguns heartbeats: uma máquina que reinicia, uma pausa do GC ou uma
rede lenta. Quase sempre a réplica volta, ainda com as cópias. Reparar logo copiaria dados para nada e,
quando ela regressasse, ficaria tudo em excesso para apagar. Com a Falha 4 (`so-vivas`) o reconciliador
repara logo que uma réplica fica `SUSPEITA`: uma réplica parada 10 s com `kill -STOP` provoca
`SUBREPLICADO` e `REPARACAO`, e depois `EXCESSO` e `REMOVIDO` quando volta. O custo (tráfego de reparação e de
`DELETE`, mais carga nas outras réplicas) fica registado na tabela da secção 13.

**8. No ensaio 11(e), quantos registos se perderam? Coincidem com os do chunk aberto ou à espera de `ACK`? Relacionar com a janela de durabilidade.**
O número depende da execução e fica na secção 13 (`ArquivoCheck`, secção 1: *nunca selados* e *selados
sem `DURAVEL`*). O que o desenho garante é que os registos perdidos são só os que, no instante da falha,
estavam (a) no chunk aberto, que pode ter até `SELAGEM_MS` de registos, ou (b) num chunk selado cujos `ACK`
ainda não tinham dado `DURAVEL` (até `ACK_TIMEOUT_MS` por ronda). Juntos, a janela é de cerca de 9 s de
escritas a `/rajada 300 100`. O manifesto é publicado cerca de 200 ms depois de cada alteração, por isso um
chunk `DURAVEL` consta do manifesto quase de imediato. Um chunk selado, já gravado numa réplica mas ainda
sem `DURAVEL` no líder, é adotado na recuperação (`ADOTADO`) e reduz a perda.

**9. Porque é que os desafios de posse são pré-calculados pelo líder e não podem ser reutilizados?**
Para responder a `POSSE?` o líder tem de saber a resposta certa, e só a calcula a partir dos bytes. Os
bytes estão em `selados/` quando o chunk é selado, mas podem já não estar mais tarde (o disco perdeu-se), e
ler um chunk inteiro de uma réplica por cada desafio custaria tanto como um `FETCH`. Calcular os desafios
na selagem permite verificar a posse sem os bytes. Um desafio reutilizado perdia o valor: a réplica podia
guardar só a resposta (`SHA-256(nonce ‖ bytes)`, um valor de 32 bytes) e apagar o chunk. Por isso cada
desafio sai de `desafios.txt` quando é usado, com nonce novo e intervalo aleatório, e a réplica só o
conhece quando o recebe.

**10. A recuperação depende de um único líder. Que problema novo surge ao substituí-lo por um conjunto de candidatos que partilhem a master key?**
Passa a poder haver dois líderes a escrever ao mesmo tempo (partição, falha de deteção). Cada um tem o seu
catálogo, o seu contador de LSN e as suas versões de manifesto, e publica manifestos de versão igual ou
com LSN diferentes: as réplicas ficam com um deles e a recuperação com um catálogo que não é o de ninguém,
com LSN repetidos para registos diferentes. Para escolher a "versão mais alta" tem de haver uma ordem
total entre os líderes (épocas ou *terms*, como no Raft), e é preciso um acordo sobre quem é o líder, o
que é a eleição que o âmbito do trabalho deixa de fora. A chave partilhada também aumenta o raio de dano
de uma fuga: qualquer candidato comprometido abre todos os chunks e forja manifestos.

## Questões de reflexão da E2-03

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
