# Plan: Chunk-orientierte Verarbeitung

Stand: 2026-12-10 · Geltung: USM 5.3 HF10 B023, Jython 2.7.2

Ziel: Die Geschäftslogik läuft weiter pro Stage-Zeile, aber Lesen und Schreiben
werden gebündelt:

1. Einen Block von z. B. 1.000 Stage-Zeilen lesen.
2. Die Zielobjekte und Relationen dieses Blocks mit wenigen Abfragen vorladen
   (Prefetch, Cache).
3. Die Logik pro Zeile im Speicher ausführen.
4. Die Änderungen gebündelt schreiben (ein Commit pro Block).

## Wo heute die Roundtrips entstehen

| Stelle | Kosten pro Stage-Zeile |
|---|---|
| `MappingProcessorFactory.get_target_bo` → `get_bo` → `find` | 1 SELECT |
| `RelationField.get_or_create_related_bo` → `get_bo` | 1 SELECT pro RelationField |
| `RelationProcessorFactoryBase.get_source_bo` / `get_target_bo` | 2 SELECTs |
| `link_nm` → `getCollection()` | Lädt die Collection beim ersten Zugriff, falls sie noch nicht geladen ist (vermutlich 1 SELECT) |
| `get_bo` → `createFilterForNewObjects` | Durchsucht alle neuen Objekte der Transaktion; wird quadratisch teurer, je länger nicht committet wird |
| `Reconciler.run` → `VM.findBObjectMoniker` | 1 SELECT pro zu deaktivierendem Objekt |

## 1. Gebündelt lesen

- **Stage-Zeilen blockweise lesen:** `ApiBOIterator.readIncrement(n)` legt fest,
  wie viele Objekte pro Leseschritt geholt werden. Den Chunk baut man in Python
  selbst: n-mal `next()` aufrufen und in einer Liste sammeln.
- **Zielobjekte vorladen:** ein Iterator mit Werteliste,
  `bot.createIterator(tr, "in(key, 'a', 'b', …)")`, statt n-mal `find`.
  Das Ergebnis kommt in ein Dict `wert → BO`.
- **Relationen mitladen:** `withResolved(["rel", "rel.sub"])` auf dem
  Vorlade-Iterator. Laut Javadoc entstehen dann beim späteren Zugriff auf diese
  Relationen keine weiteren SELECTs (betrifft `link_nm`/`getCollection()`).
- **Zeitbezug:** `limitedTo(meta.trl_type)` auf dem Vorlade-Iterator. Der
  Cache-Schlüssel muss die TRL enthalten.

Besonderheiten des USM-ORM, die man im Cache selbst nachbauen muss:

1. **Groß-/Kleinschreibung:** Ein `==` in OQL kann je nach DB/Customizing
   unabhängig von Groß-/Kleinschreibung vergleichen (`getQueryCaseSensitivity`),
   ein Python-Dict nicht. Den Cache-Schlüssel normalisieren (auch Leerzeichen am
   Ende, Zahl gegen String).
2. **Mehrdeutigkeit:** Doppelte Schlüssel beim Vorladen als „mehrdeutig“
   markieren und erst bei der Abfrage `MultipleRecordsFoundError` werfen
   (bisheriges Verhalten von `strict=True`).
3. **Negativ-Cache und neu angelegte Objekte:** „Nicht gefunden“ nur
   zwischenspeichern, wenn neue Objekte nach dem Anlegen sofort im Cache
   registriert werden. Damit ersetzt der Cache `createFilterForNewObjects`.
4. **Lange `in()`-Listen:** in Teillisten von z. B. 500 Werten aufteilen (Limit
   nicht belegt; Oracle erlaubt typischerweise 1000 Ausdrücke in einer
   IN-Liste). Werte nur über `oql_str()` einsetzen. Das heutige `"%s == '%s'"`
   bricht bei Werten mit `'`.
5. **Nach einem Commit:** Der Cache lebt pro Chunk und wird nach jedem Commit
   geleert (vgl. `tr.containsBO`/`tr.get` in `assert_cached_bo`).

**Freie Bedingungen** (`processor_func`, `target_lookup_func`) lassen sich nicht
allgemein vorladen. Dafür gibt es drei Wege:

- (a) Ergebnisse pro Bedingungs-String und Chunk merken.
- (b) Ein optionaler deklarativer Hook an der Field-Klasse, z. B.
  `prefetch_spec = (bot, attr)`.
- (c) Ohne Prefetch weiterhin `get_bo` pro Zeile als Rückfallweg.

## 2. Gebündelt schreiben

- Das ORM sammelt Änderungen schon heute in der Transaktion, bis committet wird.
  Gebündelt schreiben heißt also: ein Commit pro Chunk. Ob USM beim Commit
  JDBC-Batches nutzt, ist nicht belegt.
- `commitedAfter(n)` passt nicht zu selbst gebauten Chunks. Stattdessen eine
  eigene Chunk-Schleife mit `tr.doCommitResume()` am Chunk-Ende und danach
  `cache.clear()`.
- **Schlüssel für neue Objekte:** `bot.makeKeyReservation(n)` für
  Primärschlüssel; `bot.getBusinessKeyBlock(n, prefix)` mit
  `createBOWithKeyBlock(tr, block)` für Geschäftsschlüssel (Beispiel:
  `vm/APC/item.py`). Nach dem Prefetch steht fest, wie viele Objekte neu
  angelegt werden.
- **Was beim Commit zusätzlich Zeit kostet:** `setValidateOnCommit` und
  `setRunSaveWorkflowOnCommit` sind ab VM 5.0 standardmäßig `False`.
  `setCollectTouchedObjects(False)` würde Arbeit sparen, schaltet aber die
  Propagation ab; das ist eine bewusste Entscheidung pro Import.
  `enableUniqueIndexCheck` nur bei Bedarf einschalten.
- **Mengen-Updates direkt in der DB:** `bot.updateOnDatabase(cond, map)` für den
  Reconciler und `_mark_as_processed` mit `in(id, …)`. Geht nur bei generischen
  Typen mit Integer-Primärschlüssel und läuft am ORM vorbei. Ob Historie und
  Workflows dabei laufen, ist nicht belegt (vermutlich nicht). Nur gezielt
  einsetzen.

## 3. Fehlerbehandlung im Chunk

- **Pro Zeile:** bleibt beim bewährten Mechanismus: erst alle Werte berechnen
  (`map_value`), dann schreiben (`set_target_value`); bei einer
  `ValidationError` wird ein neu angelegtes Ziel per `remove()` entfernt.
  **Kein** `setSyncPoint`/`doRollBack` pro Zeile: Nach einem Rollback ist die
  USM-Transaktion laut Beobachtung nicht mehr zu gebrauchen (es bräuchte eine
  neue Transaktion), im Chunk-Modus wären alle offenen Zeilen betroffen.
- **Pro Chunk:** Wenn der Commit scheitert, den Chunk zeilenweise mit Commit pro
  Zeile wiederholen, um die fehlerhafte Zeile zu isolieren.

## 4. Einbau ins Framework (abwärtskompatibel)

1. **`process_all(tr, commit_batch_size=None, chunk_size=None)`:** Ohne
   `chunk_size` bleibt das heutige Verhalten. Mit `chunk_size` gilt für jeden
   Chunk: `prefetch` → Schleife pro Zeile (wie heute) → Commit →
   `lookups.clear()`.
2. **`factory.prefetch(tr, chunk)` sammelt die Werte:**
   - aus dem Match-Key-Feld (`get_match_key()`, inklusive seiner
     `processor_func`),
   - aus allen `RelationField`s mit `target_lookup_field`,
   - aus den Chain-Factories von `ChainedRelationField` (rekursiv),
   - beim `RelationProcessorFactoryBase` aus `stage_bo_source_attribute` und
     `stage_bo_target_attribute`.
3. **Ein `LookupCache` als gemeinsam genutzter Dienst:** Er wird über
   `build_processor` bzw. den `ProcessingContext` an die Felder weitergereicht.
   `get_bo` fragt zuerst den Cache und nur bei einem Fehltreffer `find`. Beim
   Anlegen (`get_or_create_target`, `_create_related_bo`) wird das neue Objekt
   im Cache registriert.
4. **Die Geschäftslogik bleibt unverändert:** `process_row`, die
   Processor-Klassen und die Hooks laufen weiter pro Zeile.

### Skizze

```python
MISSING = object()
AMBIGUOUS = object()

def oql_str(v):
    if v is None:
        return "null"
    return "'" + unicode(v).replace("\\", "\\\\").replace("'", "\\'") + "'"

def chunked(iterator, size):
    iterator.readIncrement(size)
    chunk = []
    while iterator.hasNext():
        chunk.append(iterator.next())
        if len(chunk) >= size:
            yield chunk
            chunk = []
    if chunk:
        yield chunk

class LookupCache(object):
    IN_BATCH = 500  # ANNAHME: sichere Größe der in()-Liste

    def __init__(self, normalize=None):
        self._maps = {}
        self._normalize = normalize or (lambda v: v)

    def _map(self, bot, attr, trl):
        return self._maps.setdefault((bot.getName(), attr, trl), {})

    def prefetch(self, tr, bot, attr, values, trl, resolve=None):
        m = self._map(bot, attr, trl)
        todo = sorted(set(self._normalize(v) for v in values if v) - set(m.keys()))
        for i in range(0, len(todo), self.IN_BATCH):
            part = todo[i:i + self.IN_BATCH]
            cond = "in(%s, %s)" % (attr, ", ".join(oql_str(v) for v in part))
            it = bot.createIterator(tr, cond).limitedTo(trl).readIncrement(self.IN_BATCH)
            if resolve:
                it.withResolved(resolve)
            for v in part:
                m[v] = MISSING
            while it.hasNext():
                bo = it.next()
                key = self._normalize(bo.getBOField(attr).getValue())
                m[key] = AMBIGUOUS if m.get(key) not in (None, MISSING) else bo

    def lookup(self, bot, attr, value, trl):
        # BO, MISSING, AMBIGUOUS oder None (= nicht vorgeladen -> Fallback find)
        return self._map(bot, attr, trl).get(self._normalize(value))

    def register(self, bot, attr, value, bo, trl):
        self._map(bot, attr, trl)[self._normalize(value)] = bo

    def clear(self):
        self._maps.clear()

def process_all_chunked(factory, tr, chunk_size=1000):
    iterator = factory.repository.get_unprocessed_records(tr)
    for chunk in chunked(iterator, chunk_size):
        factory.prefetch(tr, chunk)
        for record in chunk:
            factory.process_one_safely(tr, record)  # heutiger Schleifenrumpf
        tr.doCommitResume()
        factory.lookups.clear()
```

`check_script.py` meldet für die Skizze keine Befunde (statische Prüfung; die
dynamisch gebaute `in()`-Query wird nicht geprüft).

## Offen – nur zur Laufzeit klärbar

- [ ] Wo die Grenze für die Länge der `in()`-Liste liegt (Annahme: 500 Werte pro
      Teilliste).
- [ ] Ob `withResolved` die Collections für `link_nm` wirklich mitlädt.
- [ ] Ob `find` zuerst im Transaktions-Cache sucht, bevor es die DB fragt.
- [ ] Wie sich gecachte Objekte nach `doCommitResume` und nach
      `doRollBack(sp)` verhalten.
- [ ] Wie die DB bei den Schlüsselattributen Groß-/Kleinschreibung behandelt
      (bestimmt die Normalisierungsfunktion).
- [ ] Wie die Transaktion nach einem fehlgeschlagenen `doCommitResume` aussieht.
- [ ] Randfälle der `ValidationError` (ohne Rollback nicht abgedeckt):
      Objekte, die in `map_value` schon angelegt wurden (`on_not_found_create`,
      `ChainedRelationField`), bleiben stehen, wenn ein späteres Feld scheitert;
      eine `ValidationError` in `pre_process`/`post_process` lässt bei einem
      bestehenden Ziel bereits gesetzte Werte stehen. Klären, ob das in der
      Praxis vorkommt.

## Reihenfolge der Umsetzung

1. [x] Ergebnisse von `get_bo` pro Chunk merken (kaum Eingriff) und mit
       SQL-Trace die SELECTs pro Zeile zählen. *(Branch
       `feature/chunk-processing`: `LookupCache`, `chunk_size` in
       `process_all`/`ImportOrchestrator.run`; SQL-Trace-Messung steht noch aus.)*
2. [x] Den Match-Key vorladen (größter Gewinn). *(`MappingProcessorFactory.prefetch`;
       Match-Keys mit `processor_func` nur mit `PlainField(..., prefetch=True)`;
       das frühere `prefetch_processed_match_keys` an der Factory ist veraltet.)*
       *Literale über `query_literal`/`string_literal` (USM `getAsQueryLiteral`) statt eigener `oql_str`; Match-/Relationsbedingungen via `equals_condition`.*
3. [x] Tests für Chunk-Modus und `LookupCache`, Pipeline und Fehlerverhalten
       (`tests/unit/test_chunk_processing.py`, `tests/unit/test_factory_pipeline.py`);
       Fake-Harness um `vm.core.api`, `getFunctionProvider`, `in()`-Bedingungen
       und die Iterator-API erweitert; bestehende Tests auf `RowResult` umgestellt.
4. [x] Die RelationFields vorladen (Chain-Factories nicht). *(Zweite Stufe in
       `MappingProcessorFactory.prefetch` für `target_lookup_field`; neue Option
       `lookup_value_func`, vorgeladen nur mit `prefetch=True` am Feld.
       `target_lookup_func` und `processor_func` bleiben unverändert und werden
       nicht vorgeladen. Siehe „Umgesetzt: Relationen vorladen“.)*
5. [ ] Key-Blöcke für neue Objekte; `updateOnDatabase` für Reconciler und
       Statusmarkierung.

## Messungen mit produktionsnaher Last (PASS-Import, 11.12.2026)

Gesamtlauf mit ca. 52.000 Staging-Zeilen, `chunk_size` vermutlich 500, ohne
Reconciliation und Folge-Workflows:

| | ohne Chunks | mit Chunks |
|---|---|---|
| Factory 1 (`VulnerabilityProcessor`) | 4:48 | 3:50 |
| Factory 2 (`VulnerabilityMgtProcessor`) | 19:26 | 16:13 |
| Gesamt | 24:14 | 20:03 (−17 %) |

Thread-Dumps (Script-Thread zu 60–90 % auf der CPU, also ein Kern voll):

- Factory 1 (20 Stichproben): 10× `find` der CVE-Relation (inkl. JDBC-Rollback
  beim Freigeben der Session), 3× `createFilterForNewObjects`, 3× `log_` über
  den `VM`-Proxy (`vm.core.upperframe` läuft bei jedem `VM.x` den ganzen
  Python-Stack ab).
- Factory 2 (40 Stichproben): **32× `createFilterForNewObjects`**, fast immer
  beim Durchlaufen einer internen HashMap in `S3Transaction.selectNewlyCreated`.
  ANNAHME: Die Methode durchläuft alle in der Transaktion registrierten Objekte;
  die Transaktion wächst über den Lauf (`doCommitResume` entfernt nichts).
  Prüfskript: `measure_new_object_filter.py` (nur lesend).

## Umgesetzt: `get_bo` ohne ständiges `createFilterForNewObjects`

Vorbild BOA `findFirst` (dort ist die Suche in neuen Objekten optional und
kommt nach `find`):

1. Reihenfolge: Cache-Treffer → `find` → **nur wenn nichts gefunden**
   `createFilterForNewObjects`.
2. Was das Framework selbst anlegt, kommt als Treffer unter seiner Bedingung in
   den Cache (`LookupCache.add_created`): neue Ziele aus `resolve_target`,
   Rückgaben von `on_not_found_create` (auch reaktivierte Objekte). Wird ein
   neues Ziel nach `ValidationError` wieder entfernt, vergisst der Cache es
   (`LookupCache.discard`).
3. Cache-Eintrag „nicht gefunden“: trotzdem `createFilterForNewObjects`
   (Objekte aus eigenem Code, z. B. `post_process`).
4. Verhaltensänderungen: Passt ein Objekt aus der Datenbank und ein neues aus
   der Transaktion, gewinnt das aus der Datenbank. `strict` meldet eine
   mehrdeutige Datenbank-Suche jetzt auch dann, wenn zusätzlich ein neues
   Objekt passt.
5. Statistik im Log: `new-object checks` und `registered new objects`.
6. Tests mit einem Fake-Pool für noch nicht committete Objekte
   (`fake_bo.NEW_OBJECTS`): dasselbe neue Ziel bzw. dieselbe neue Relation
   zweimal in einem Chunk und ohne Chunks, Commit zwischen Chunks,
   `ValidationError` auf neuem Ziel.

Ohne die Prüfung entstünden Dubletten, wenn mehrere Zeilen im selben
Commit-Fenster dasselbe **neue** Objekt brauchen (in Debug-Läufen nie gesehen,
weil dort fast alles schon existierte).

## Umgesetzt: Zugriffe auf `VM`

In einer Library ist `VM` ein Proxy (`vm.core.upperframe`), der bei **jedem**
`VM.x` den Python-Stack bis zum Workflow-Skript abläuft und pro Frame
`f_locals` erzeugt.

- `LOG_*`/`TRL_*` als Modulkonstanten aus `de.usu.s3.api.Application`
  (statische Konstanten, kein Stack-Durchlauf).
- `bound_vm()`: löst `VM` einmal pro Lauf über `vm.core.api.getVM` auf und
  bindet es pro Thread; `process_all`, `Reconciler.run` und
  `ImportOrchestrator.run` binden selbst. Framework-Code nutzt `_vm()`.
- `ImportOrchestrator` ohne `tr`: die echte Transaktion über
  `vm.core.api.getTransaction` statt des `transaction`-Proxys.
- `set_log_level(level)`: optionaler Schwellenwert im Framework (Standard:
  alles durchlassen); weniger wichtige Meldungen gehen gar nicht erst an USM.
- ANNAHME: `getVM`/`getTransaction` gibt es in `vm.core.api` auch unter USM
  5.5 HF06 (Referenz 5.3); sonst greift der langsame, aber korrekte Proxy.

## Messung nach `get_bo`- und `VM`-Optimierung (11.12.2026, 10:51)

Gleiche Last wie die Läufe von 08:08/08:38 (gleiche Staging-Bedingung,
identische Lookup-Statistik):

| Lauf | Factory 1 | Factory 2 | Gesamt |
|---|---|---|---|
| ohne Chunks (08:08) | 4:48 | 19:26 | 24:14 |
| Chunks, alter Stand (08:38) | 3:50 | 16:13 | 20:03 |
| Chunks, neuer Stand (10:51) | 0:51 | 4:54 | 5:45 |

Dumps in Factory 2 (40 Stichproben): kein `createFilterForNewObjects`, kein
`VM`-Proxy mehr; der Skript-Thread nutzt nur noch ca. 11 % eines Kerns.
22× `find` für `vulnerabilityMgtDetails` (über `target_lookup_func`, je zur
Hälfte SELECT und Rollback beim Freigeben der DB-Session), 11× `link_nm` →
`getCollection()` (Nachladen der Detail-Liste), 3× Commit, 4× Python.
`new-object checks: 0`: in diesem Lauf existierte alles schon, der Weg für
neue Objekte lief nicht.

## Umgesetzt: Relationen vorladen

- `MappingProcessorFactory.prefetch` lädt in einer zweiten Stufe die Lookups
  aller `RelationField`s mit `target_lookup_field` für den ganzen Chunk per
  `in()` (eine Abfrage pro BO-Typ, Attribut und TRL). Typischer Nutzen:
  Referenzdaten wie `SystemType`/`SystemClass` kosten eine Abfrage pro Chunk
  und Feld statt eines `find` pro Wert und Chunk.
- Neue Option `RelationField(lookup_value_func=...)`: berechnet den
  Vergleichswert für `target_lookup_field` (z. B. einen Hash). Vorgeladen nur
  mit `prefetch=True` am Feld; die Funktion bekommt dann vorab
  einen `LookupContext` mit dem Ziel aus Stufe 1 (`None` bei neuem Ziel). Wirft
  sie, bleibt es für diesen Lookup beim `find`.
- Der Schalter sitzt am Feld (`prefetch=None/True/False` an `PlainField` als
  Match-Key und an `RelationField`), weil die Funktion entscheidet, ob sie
  zweimal laufen darf, und bei Rules jeder Prozessor für seine Felder. Die
  Factory-Attribute `prefetch_processed_match_keys`/`prefetch_processed_lookups`
  wirken weiter für Felder mit `prefetch=None`, sind aber veraltet und
  schreiben einmal pro Factory eine Warnung. Anlass: ein Messlauf, in dem das
  Factory-Attribut fehlte und jedes Detail einzeln per `find` kam.
- Bedingungen für `target_lookup_field` jetzt über `equals_condition` (vorher
  selbst gebautes `"%s == '%s'"`; `'` im Wert war nicht sicher).
- Der Cache hängt an der genauen Bedingung: weicht der Wert beim Mapping vom
  vorab berechneten ab, wird der vorgeladene Eintrag nicht benutzt.
- Offen: Nachladen von Collections in `link_nm` (`withResolved` beim
  Vorladen der Ziele), erst nach einer Messung.
