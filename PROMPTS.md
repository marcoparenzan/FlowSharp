# Prompts

Log cronologico delle richieste, scritto da RalfAI.

## 1. "Leggi ANALYSIS.md e PROMPT.md in questa cartella. PROMPT.md è il tuo incarico,"

Leggi ANALYSIS.md e PROMPT.md in questa cartella. PROMPT.md è il tuo incarico,
ANALYSIS.md è il design. Seguili. Il flow di esempio è in
D:\Configurations\FlowSharp\projects\demo-plant\flow.yaml.
Parti dal Gate 0 (spike) e fermati al termine per riferire: cosa hai costruito,
cosa hai provato davvero, cosa è fallito, cosa non hai testato.
Non fare commit né push, non installare tool globali, non pubblicare.

_2026-11-13 13:25_

## 2. "Gt  aettato. Pass al Gate 1 com da PRMPm, con queste decisini:"

Gt  aettato. Pass al Gate 1 com da PRMPm, con queste decisini:

1. Aggiungi gli helper di bindin Has(obj,key), Get(obj,key,defaul) e
   Set(obj,key,value). Gli script non devono uare msg.Payload("k") =v né set_Item
2. u moifcre il fixture D:\ofigurations\FlowSharp\projects\demo-plantlow.yaml
   solo persare Set(...) nel nodo decode-raw. Fai prima un backup in
   D:onfigurations\FlowSharp\backups\ e dimmelo.
3. Tieni il ponte JSON di FowerSharp (no dipendere da QBSharp.StandardLibrary).
   Documenta la semantica di msg.Payload in ARCHITECURE.md.
4. Il loader deve supportare include come stringa e come {file, as, params},
   con confinamento nella cartella dei flow, profondità massima 8, rilevamento dei
   cicli e collisioni di er i sub-flow scegli una semantica semplice
   e documentala in OPENPOINTS.md.
5. Context: persistenza opzionale in state\, con scritture atomiche.
6. Includi nei test lo schedler (mailbox, backpressure, fan-out con clone, max-hops,
   catch) e un soak da 100k messaggi su 5 nodi con memoria misurata a intervalli.
7. Gli errori del loader e del paser QBSharp devono ndicare filee riga del YAML.

Fermati alla fine del Gate 1 e riporta come pria cosa hi costruito osa hai
provato davero, cosa è fallito, cosa non hai testato.Nessun commit, push,
ublish o installazione globale.

_2026-11-13 13:53_

## 8. "Gate 1: non lo accetto ancora. Chiudilo così, in quest'ordine:"

Gate 1: non lo accetto ancora. Chiudilo così, in quest'ordine:

1. Riesegui build e test completi in Debug e Release dopo l'ultima modifica e incolla
   il riepilogo reale (passati/falliti/saltati).
2. Esegui davvero il comando headless demo su demo-plant e riporta l'output e il
   codice di uscita. Le credenziali fittizie devono valere solo per quel comando:
   il loader normale deve continuare a fallire con un errore chiaro se una variabile
   ${env:...} manca. Aggiungi un test che lo dimostri.
3. Finalizza la documentazione: ARCHITECTURE.md con la semantica completa di
   msg.Payload (JSON, binary, text) e dei sub-flow/include, USAGE.md con
   l'installazione per prima, ROADMAP.md e OPENPOINTS.md aggiornati. Scrivi in USAGE
   che i commenti YAML non sopravvivono quando il grafo è riscritto dal writer,
   e che ogni scrittura crea un backup.
4. Esegui un soak da 1.000.000 di mesaggi su cinque nodi con l'interprete vero,
   campiona memoria managed e working set ogni 100.000 messaggi, salva il report in
   D:\Dev\BuildArtifacts\FlowSharp\reports e descrivi l'andamento senza
   dichiarare stabilità se non c'è un plateau.

Poi fermati e riporta nell'ordine: cosa hai costruito, cosa hai provato davvero,
cosa è fallito, cosa non hai testato. Non iniziare il Gate 2 finché non ti dico
che il Gate 1 è accettato. Nessun commit, push, publish o installazione globale.

_2026-11-13 14:27_

## 9. "Gate 1 accettato. Inizia il Gate 2, ma SOLO il connettore 1: MQTT. Non toccare OPC UA,"

Gate 1 accettato. Inizia il Gate 2, ma SOLO il connettore 1: MQTT. Non toccare OPC UA,
HTTP, Folder, Event Hub: ognuno avrà il suo gate.

Segui PROMPT.md e ANALYSIS.md. Requisiti MQTT:
- nodi mqtt-in e mqtt-out, connessione di tipo mqtt condivisa e ref-counted dal
  connection manager;
- MQTTnet, protocolliv1.1 e v5, TLS e certificato client, LWT, QoS 0/1/2, retain,
  riconnessione automatica con backoff esponenziale e jitter, stato della connessione
  esposto come NodeStatus;
- payload binary per default; decode json|text|binary su mqtt-in, encode su mqtt-out;
- metadati in msg.Properties (mqtt.topic, mqtt.qos, mqtt.retain, user properties v5);
- segreti solo come ${env:...} / ${secret:...}, redatti nei log;
- backpressure: se la mailbox è piena si applica la policy del flow, senza perdere
  l'ack in modo silenzioso. Documenta la semantica di consegna (at-most-once per
  default, cosa succede su QoS 1/2).

Test:
- unit test con un fake del client;
- integrazione con un broker MQTTnet in-process avviato dal test: nessuna installazione.
  Se pensi che serva un broker esterno (Mosquitto), non installarlo: spiegami perché e
  attendi;
- prova end-to-end con demo-plant: dal broker in-process al nodo scale, fino a mqtt-out
  con valori attesi (25 °C -> 77 °F) e al ramo binario;
- test di riconnessione (broker fermato e riavviato), caso di opic con wildcard,
  payload vuoto e payload grande (1 MiB), messaggio non JSON con decode json.

Tieni la stessa disciplina del Gate 1: build e test completi in Debug e Release con
riepilogo reale, documentazione aggiornata (ARCHITECTURE, USAGE, ROADMAP, OPENPOINTS),
nessun commit, push, publish o installazione globale. Il fixture si cambia solo se
serve, con backup e dichiarandolo.

Alla fine fermati e riporta nell'ordine: cosa hai costruito, cosa hai provato davvero,
cosa è fallito, cosa non hai testato. Non iniziare OPC UA.

_2026-11-13 15:52_

## 10. "scusa, riprendi"

_2026-11-13 15:59_

## 11. "Gate 1 accettato. Inizia il Gate 2, ma SOLO il connettore 1: MQTT. Non toccare OPC UA,"

Gate 1 accettato. Inizia il Gate 2, ma SOLO il connettore 1: MQTT. Non toccare OPC UA,
HTTP, Folder, Event Hub: ognuno avrà il suo gate.

Segui PROMPT.md e ANALYSIS.md. Requisiti MQTT:
- nodi mqtt-in e mqtt-out, connessione di tipo mqtt condivisa e ref-counted dal
  connection manager;
- MQTTnet, protocolli v3.1.1 e v5, TLS e certificato client, LWT, QoS 0/1/2, retain,
  riconnessione automatia con backoff esponenziale e jitter, stato della connessione
  esposto come NodeStatus;
- payload binary per default; decode json|text|binary su mqtt-in, encode su mqtt-out;
- metadati in msg.Properties (mqtt.topic, mqtt.qos, mqtt.retain, user properties v5);
- segreti solo come ${env:...} / ${secret:...}, redatti nei log;
- backpressure: se la mailbox è piena si applica la policy del flow, senza perdere
  l'ack in modo silenzioso. Documenta la semantica di consegna (at-most-once per
  default, cosa succede su QoS 1/2).

Test:
- unit test con un fake del client;
- integrazione con un broker MQTTnet in-process avviato dal test: nessuna installazione.
  Se pensi che serva un broker esterno (Mosquitto), non installarlo: spiegami perché e
  attendi;
- prova end-to-end con demo-plant: dal broker in-process al nodo scale, fino a mqtt-out
  con valori attesi (25 °C -> 77 °F) e al ramo binario;
- test di riconnessione (broker fermato e riavviato),caso di topic con wildcard,
  payload vuoto e payload grande (1 MiB), messaggio non JSON con decode json.

Tieni la stessa disciplina del Gate 1: build e test completi in Debug e Release con
riepilogo reale, documentazione aggiornata (ARCHITECTURE, USAGE, ROADMAP, OPENPOINTS),
nessun commit, push, publish o installazione globale. Il fixture si cambia solo se
serve, con backup e dichiarandolo.

Alla fine fermati e riporta nell'ordine: cosa hai costruito, cosa hai provato davvero,
cosa è fallito, cosa non hai testato. Non iniziare OPC UA.

_2026-11-13 16:00_

## 12. "dividi in task più piccoli?"

_2026-11-13 16:31_

## 13. "Ho già accettato. Procedi"

_2026-11-13 16:35_

## 14. "riprendi"

_2026-11-13 17:20_

## 15. "si l'ho già detto n volte"

_2026-11-13 17:21_

## 16. "riprova"

_2026-11-13 17:32_

## 17. "procedi"

_2026-11-13 17:39_

## 18. "procedi"

_2026-11-13 17:50_

## 19. "procedi"

_2026-11-13 18:15_

## 20. "ancora?"

ancora?
Rprendi, continua

_2026-11-13 18:20_

## 21. "procedi"

_2026-11-13 19:42_

## 22. "procedi"

_2026-11-13 20:20_

## 23. "procedi"

_2026-11-13 20:37_

## 24. "procedi"

_2026-11-13 20:37_

## 25. "dove siamo?"

_2026-11-13 20:37_

## 26. "procedi"

_2026-11-13 20:37_

## 27. "procedi"

_2026-11-13 20:48_

## 28. "Stato: Gate 2, solo MQTT. Hai chiuso i task 2.2, 2.3 e 2.4. Prosegui così, senza"

Stato: Gate 2, solo MQTT. Hai chiuso i task 2.2, 2.3 e 2.4. Prosegui così, senza
iniziare OPC UA.

1. Task 2.5: backpressure e rimozione concorrente di una sottoscrizione durante la
   ricezione. Mailbox piena con policy block e dropOldest, recupero dopo saturazione,
   consegna parziale su fan-out Documenta la semantica nei file di documentazione.

2. Task di integrazione reale, con un broker MQTTnet in-process avviato dal test
   (nessuna installazione). Includi i test "wire" e di integrazione oggi esclusi dal
   filtro, e conta ogni test come passato, fallito o saltato:
   - MQTT 3.1.1 e 5: sottoscrizioni, QoS 0/1/2, retain, wildcard, user properties v5;
   - LWT, riconnessione con broker fermato e riavviato, TLS con certificato di test
     generato dal test stesso (nessun certificato scritto in D:\Configurations);
   - payload vuoto, 1 MiB, non JSON con decode json;
   - end-to-end con demo-plant: dal broker in-process al nodo scale fino a mqtt-out,
     25 °C -> 77 °F, più il ramo binario.

3. Pulizia: elimina Class1.cs (scaffolding) spostandolo in
   D:\Dev\BuildArtifacts\trash. Controlla che non restino altri residui del template.

4. Chiusura: build e test completi in Debug e Release con riepilogo reale
   (passati/falliti/saltati), documentazione aggiornata (ARCHITECTURE, USAGE, ROADMAP,
   OPENPOIN). Se il tuo contesto è molto grande, riassumi lo stato in OPENPOINTS.md
   prima di continuare.

Regole invariate: nessun commit, push, publish, pack o installazione globale; nessuna
modifica alla configurazione esterna senza backup e senza dirmelo.

Alla fine FERMATI e riporta, in questo ordine: cosa hai costruito, cosa hai provato
davvero, cosa è fallito, cosa non hai testato. Non dichiarare MQTT concluso se resta
qualcosa di non provato su rete: dimmelo. Non iniziare OPC UA finché non te lo dico.

_2026-11-13 22:01_

## 29. "riprova"

_2026-11-13 22:02_

## 30. "Tsk 2.6 accettato. Non fermarti più dopo ogni task: prosegui con il 2.7 e con tutti"

Tsk 2.6 accettato. Non fermarti più dopo ogni task: prosegui con il 2.7 e con tutti
i task MQTT rimanenti fino alla fine del Gate 2 (solo MQTT), poi fermati una sola volta.
Non iniziare OPC UA.

Da fare, in ordine:
1. Task 2.7, integrazione MQTT con broker MQTTnet in-process (nessuna installazione):
   - sottoscrizioni v3.1.1 e v5, QoS 0/1/2, retain, wildcard, user properties v5;
   - riconnessione con broker fermato e riavviato (le sottoscrizioni tornano attive,
     i publish in volo falliscono senza replay silenzioso);
   - payload vuoto, 1 MiB, non JSON con decode json;
   - end-to-end con demo-plant: dal broker al nodo scale fino a mqtt-out,
     25 °C -> 77 °F, più il ramo binario e il ramo con valore assente.
2. Task 2.5, se non è completo: backpressure (block e dropOldest), recupero dopo
   saturazione, rimozione concorrente di una sottoscrizione durante la ricezione.
3. Pulizia: sposta Class1.cs in D:\Dev\BuildArtifacts\trash (se c'è ancora) e controlla
   che non restino altri residui del template.
4. Chiusura: build e suite COMPLETA in Debug e Release (tutti i progetti di test,
   snza filtri, test wire e di integrazione inclusi), con il riepilogo reale
   passati/falliti/saltati. Aggiorna ARCHITECTURE, USAGE, ROADMAP, OPENPOINTS.
   Non attribuire a questa esecuzione risultati di esecuzioni precedenti.

Regole invariate: nessun commit, push, publish, pack o installazione globale; nessuna
modifica alla configurazione esterna senza backup e senza dirmelo.

Alla fine riporta, in questo ordine: cosa hai costruito, cosa hai provato davvero, cosa
è fallito, cosa non hai testato. Se qualcosa di MQTT non è provato su rete vera,
dillo: l'unica prova con un broker esterno la farà l'utente.

_2026-11-13 22:19_

## 31. "Gte2 Tettato. Inizia il connettore 2: OPC UA. Solo OPC UA: non toccare HTTP,"

Gte2 Tettato. Inizia il connettore 2: OPC UA. Solo OPC UA: non toccare HTTP,
Folder, Event Hub. Segui PROMPT.md e ANALYSIS.md e la stessa disciplina di MQTT:
procedi per task piccoli ma senza fermarti tra un task e l'altro; fermati una sola
volta alla fine del oettore.

Requisiti:
- progetto FlowSharp.Connectors.OpcUa, libreria OPC Foundation (client .NET Standard),
  connessione di tipo opcua condivisa e ref-counted dal connection manager;
- nodi: opcua-subscribe (monitored items, sorgente), opcua-read, opcua-write,
  opcuaowse, opcua-call;
- sessione con keep-alive e riconnessione (backoff esponenziale con jitter), ripristino
  di sottoscrizioni e monitored items dopo la riconnessione, stato della connessione
  come NodeStatus;
- sicurezza: security policy e mode configurabili (None, Basic256Sha256, ...),
  identità anonymous / user / certificate, certificati in
  D:\Configrations\FlowSharp\pki (own, trusted, rejected): NON scrivere nulla in
  quella cartella nei test, usa cartelle temporanee dei test; rifiuto dei certificati
  server non attendibili per default;
- DataValue -> msg.Payload JSON {value, quality, sourceTs, serverTs}, più
  msg.Properties (pcua.nodeId, opcua.statusCode, ...); tipi: scalari, array, stringhe,
  datetime, ByteString (-> binary), StatusCode non-Good gestiti senza eccezioni;
- segreti solo come ${env:...} / ${secret:...}, redatti nei log; nessun password
  nel testo degli errori;
- backpressure e policy di mailbox come perMQTT; documenta la semantica di consegna
  (nessuna garanzia durevole, cosa si perde durante una disconnessione, sampling e
  publishing interval, queue size dei monitored items).

Test, con un server OPC UA in-process avviato dal test (libreria server OPC Foundation,
dipendenza di test da NuGet: nssuna installazione globale; se serve altro, chiedi):
- lettura/scrittura di nodi di tipi diversi, sottoscrizione con cambi di valore,
  browse, chiamata di metodo;
- policy None e Basic256Sha256 con certificati di test generati dal test; identità
  user/password e certificato; rifiuto di certificato non attendibile;
- riconnessione con server fermatoe riavviato (sottoscrizioni ripristinate), scrittura
  in volo che fallisce senza replay silenzioso;
- end-to-end con demo-plant: ora l'opcua-write reale riceve il valore scalato
  (25 °C -> 77 °F) dal ramo MQTT in-process, e un valore letto dal server entra nel flow.

Chiusura: build e suite COMPLETA senza filtri in Debug e Release con riepilogo reale
passati/falliti/saltati; aggiorna ARCHITECTURE, USAGE, RODMAP, OPENPOINTS. Non
attribuire risultati di esecuzioni precedenti. Il fixture esterno si cambia solo se
serve, con backup e dichiarandolo. Nessun commit, push, publish, pack o installazione
globale.

Alla fine riporta: cosa hai costruito, cosa hai provato davvero, cosa è fallito, cosa
non hai testato. Non iniziare HTTP.
ate 2 MQTT accettato. Inizia il connettore 2: OPC UA. Solo OPC UA: non toccare HTTP,
Folder, Event Hub. Segui PROMPT.md e ANALYSIS.md e la stessa disciplina di MQTT:
procedi per task piccoli ma senza fermarti tra un task e l'altro; fermati una sola
volta alla fine del connettore.

Requisiti:
- progetto FlowSharp.Connectors.OpcUa, libreria OPC Foundation (client .NET Standard),
  connessione di tipo opcua condivisa e ref-counted dal connection manager;
- nodi: opcua-subscribe (monitored items, sorgente), opcua-read, opcua-write,
  opcua-browse, opcua-call;
- sessione con keep-alive e riconnessione (backoff esponenziale con jitter), ripristino
  di sottoscrizioni e monitored items dopo la riconnessione, tato della connessione
  come NodeStatus;
- sicurezza: security policy e mode configurabili (None, Basic256Sha256, ...),
  identità anonymous / user / certificate, certificati in
  D:\Configurations\FlowSharp\pki (own, trusted, rejected): NON scrivere nulla in
  quella cartella nei test, usa cartelle temporanee dei test; rifiuto dei certificati
  server non attendibili per default;
- DataValue -> msg.Payload JSON {v

[…richiesta troncata]

_2026-11-13 22:36_

## 32. "Gte 2 OPC UA accettato. Ora i connettori 3 e 4: HTTP e poi Folder. Non toccare Event"

Gte 2 OPC UA accettato. Ora i connettori 3 e 4: HTTP e poi Folder. Non toccare Event
Hub. Stessa disciplina di MQTT e OPC UA: task piccoli senza fermarti tra l'uno e
l'altro, una sola fermata alla fine di entrambi. Segui PROMPT.md e ANALYSIS.md.

HTTP (progetto FlowSharp.Connectors.Http):
- http-in: Kestrel ospitato nel runtime su una porta SEPARATA da quella dell'editor,
  bind a localhost per default; route e metodo da YAML; body json/text/binary secondo
  Content-Type; limite di dimensione del body e timeout configurabili;
- http-response: risposta correlata tramite msg.Properties["http.replyId"];
  timeout se nessun nodo risponde (504), una sola risposta per richiesta, replyId
  sconosciuto o duplicato = errore gestito;
- http-request: HttpClient, timeout, headers, body json/text/binary, redirect e TLS
  configurabili; i segreti negli header solo come ${env:...}/${secret:...} e redatti;
- autenticazione opzionale per http-in (API key da ${secret:...}); HTTPS opzionale;
- limiti di concorrenza e backpressure coerenti con le mailbox; semantica documentata.
Test: server Kestrel in-process e HttpClient reali su socket locali; richiesta -> flow ->
risposta; timeout 504; body da 1 MiB e oltre i limite; payload non JSON; route sbagliata
(404) e metodo non consentito (405); http-request verso un server di test locale.

Folder (progetto FlowSharp.Connectors.Folder):
- folder-watch: eventi created/changed/renamed, filtro glob, debounce, rilevamento
  "file stabile" (dimensione costante / apribile in lettura), recupero dopo perdita del
  watcher con riscansione periodica; folder-read (text/json/binary, soglia di
  dimensione), folder-write (scrittura atomica tramite file temporaneo + move),
  folder-move;
- percorsi confinati alle radici configurate; nessun reparse point seguito; nessun
  path traversal; nomi file non fidati nei msg.Properties;
Test: cartelle temporanee sotto D:\Dev\BuildArtifacts, mai dentro D:\Configurations
né nel repository; file grandi, scritture lente, rinomine, cancellazioni durante la
lettura, symlink/junction, `..` nei percorsi, nomi con caratteri strani.

Chiusura: build e suite COMPLETA senza filtri in Debug e Release con riepilogo reale
passati/falliti/saltati; demo en-to-end per ciascuno dei due connettori; aggiorna
ARCHITECTURE, USAGE, ROADMAP, OPENPOINTS. Non attribuire risultati di esecuzioni
precedenti. Nessun commit, push, publish, pack o installazione globale; fixture esterno
solo con backup e dichiarandolo.

Alla fine riporta: cosa hai costruito, cosa hai provato davvero, cosa è fallito, cosa non
hai testato. Non iniziare Event Hub.

_2026-11-13 23:00_
