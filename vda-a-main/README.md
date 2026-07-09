  ## Architektur

  Für die Speicherung der Daten wurde MongoDB als verteiltes Replica Set mit **drei Knoten** eingesetzt. Die Speicherung
  erfolgt über **Persistent Volume Claims (PVCs)**. Stationäre Käufe werden zunächst über **Kafka** verarbeitet. Das
  Kafka-Topic wurde in **drei Partitionen** aufgeteilt und von **drei parallelen Consumern** derselben Consumer-Group
  gelesen. Dadurch konnten stationäre Events parallel verarbeitet werden.

  Die Architektur besteht aus folgenden zentralen Komponenten:

  - MongoDB Replica Set mit 3 Knoten
  - Kafka als Zwischenschicht für stationäre Käufe
  - 3 Kafka-Partitionen
  - 3 parallele Mongo-Consumer
  - PVC für Importdaten (`orders.csv`, `returns.csv`, Stammdaten)
  - direkte Verarbeitung von Online-Käufen
  - asynchrone Verarbeitung stationärer Käufe über Kafka

  Die Replikation über MongoDB dient primär der **Datensicherheit und Verfügbarkeit**. Die eigentlichen
  **Performanceverbesserungen** wurden vor allem durch Parallelisierung, Batching und optimierte Datenmodellierung
  erreicht.

  Die CSV-Importdaten werden nicht im Docker-Image gespeichert. Das Image enthält nur Anwendungscode. Für den Import
  wird ein eigenes PVC (`import-data-pvc`) unter `/data` in den Loader-Job gemountet. Damit liegen sowohl die
  Datenbankdaten als auch die übertragenen Importdaten auf Persistent Volumes.

  Das Importdaten-PVC wird von der Pipeline automatisch befüllt. Der Deploy-Job startet dafür kurzzeitig den Pod
  `import-data-upload`, kopiert die CSV-Dateien aus dem CI-Workspace nach `/data` und löscht den Pod danach wieder.

  Manuell kann das PVC bei Bedarf so befüllt werden:

  ```bash
  kubectl apply -f deploy/import-data-pvc.yaml
  kubectl apply -f deploy/import-data-upload-pod.yaml
  kubectl wait --for=condition=Ready pod/import-data-upload --timeout=120s
  kubectl cp data/. import-data-upload:/data
  kubectl delete pod import-data-upload
  ```

  ## Datenimport und Verarbeitungslogik

  Die bereitgestellten Datensätze `orders.csv` und `returns.csv` wurden über die `orderID` logisch zusammengeführt und
  anhand des Attributs `date` aufsteigend verarbeitet. Anschließend wurden die Daten zeilenweise in das verteilte
  Datenbanksystem übertragen.

  Dabei wurde zwischen zwei Verarbeitungswegen unterschieden:

  - **Online-Käufe (`online = 1`)** werden direkt verarbeitet und in MongoDB geschrieben.
  - **Stationäre Käufe (`online = 0`)** werden zunächst in Kafka geschrieben und anschließend durch die Consumer in
  MongoDB übertragen.

  Zusätzlich wurden die fachlichen Bedingungen aus der Aufgabe umgesetzt:

  - Ein Artikel kann nur verkauft werden, wenn Bestand vorhanden ist.
  - Eine Retoure wird nur akzeptiert, wenn die Widerrufsfrist eingehalten wird.
  - Nicht zulässige Bestellungen oder Retouren werden als `rejected` gespeichert.

  ## Optimierungsmaßnahmen

  Im Projekt wurden mehrere Maßnahmen umgesetzt, um die Import- und Abfrageleistung zu verbessern.

  ### Direkt gemessen

  Die folgenden Maßnahmen wurden mit konkreten Messwerten bewertet:

  - Erhöhung der Batchgrößen (`BATCH_SIZE`, `ONLINE_BATCH_SIZE`)
  - Parallelisierung der stationären Verarbeitung über mehrere Kafka-Consumer
  - Verwendung von `bulk_write()` bzw. Sammelschreiboperationen gegenüber Einzeloperationen
  - verzögerte Erstellung der Performance-Indizes bis nach dem Import
  - analyseoptimierte Collection `sales_events`
  - Compound-Indizes auf `sales_events`
  - Textindex auf `artikel.beschreibung`

  ### Technisch begründet

  Die folgenden Maßnahmen waren Bestandteil der optimierten Gesamtkonfiguration, wurden jedoch nicht als eigene
  isolierte Messreihe benchmarked:

  - Kompression über `gzip`
  - reduzierte Acknowledgements (`acks=1`)

  ## Durchsatzmessungen beim Import

  Für die Bewertung der Importleistung wurden identische Datensätze mit insgesamt **295.187 Events** verarbeitet.
  Gemessen wurden die Gesamtlaufzeit sowie der daraus resultierende Durchsatz in **Events pro Minute**.

  ### 1. Einfluss der Batchgrößen

  | Batchgröße | Laufzeit (Sek.) | Laufzeit (Min.) | Durchsatz (Events/Min.) |
  |-----------|-----------:|-----------:|-----------:|
  | 10 | 1614,24 | 26,90 | 10.971 |
  | 100 | 517,12 | 8,62 | 34.249 |
  | 1000 | 305,66 | 5,09 | 57.943 |

  #### Auswertung

  Die Batchgröße hatte einen sehr deutlichen Einfluss auf den Importdurchsatz:

  - Bei einer Batchgröße von **10** dauerte der Import **1.614,24 Sekunden**.
  - Bei einer Batchgröße von **100** reduzierte sich die Laufzeit auf **517,12 Sekunden**.
  - Bei einer Batchgröße von **1000** wurde mit **305,66 Sekunden** die beste gemessene Laufzeit erreicht.

  Der Durchsatz stieg dabei von:

  10.971 Events/Minute
  → 34.249 Events/Minute
  → 57.943 Events/Minute

  Die Konfiguration mit Batchgröße 1000 war damit gegenüber Batchgröße 10 ungefähr:

  57.943 / 10.971 ≈ 5,28

  also mehr als fünfmal schneller.

### 2. Einfluss der Consumer-Anzahl

Zusätzlich wurde die Parallelisierung der stationären Verarbeitung betrachtet.

| Konfiguration | Laufzeit (Sek.) | Laufzeit (Min.) | Durchsatz (Events/Min.) |
|-----------|-----------:|-----------:|-----------:|
| 1 Consumer | > 7200 | > 120 | nicht vollständig abgeschlossen da zu lange gedauert |
| 3 Consumer | 305,66 | 5,09 | 57.943 |

  #### Auswertung

  Die Verwendung von drei parallelen Consumern anstelle eines einzelnen Consumers erhöhte den Durchsatz massiv. Während
  der Import mit nur einem Consumer nach 120 Minuten noch nicht abgeschlossen war, konnte dieselbe Datenmenge mit drei
  Consumern in etwa 5 Minuten verarbeitet werden.

  Diese Maßnahme war damit eine der wichtigsten Verbesserungen für den Gesamtdurchsatz des Systems.

  ### 3. Einfluss der Index-Erstellung auf den Import

  Zusätzlich wurde betrachtet, ob Analyse-Indizes bereits vor dem Import vorhanden sind oder erst nach dem Import
  erzeugt werden.

  | Konfiguration | Laufzeit (Sek.) | Laufzeit (Min.) | Durchsatz (Events/Min.) |
  |-----------|-----------:|-----------:|-----------:|
  | Ohne vorab angelegte Indizes | 289,35 | 4,82 | 61.210 |
  | Mit vorab angelegten Indizes | 307,84 | 5,13 | 57.533 |

  #### Auswertung

  Bereits vorhandene Analyse-Indizes verlangsamen den Import messbar:

  - ohne vorab angelegte Indizes: 289,35 s
  - mit vorab angelegten Indizes: 307,84 s

  Das entspricht einem Performanceverlust von ungefähr 6,4 %. Die verzögerte Erstellung der Indizes nach Abschluss des
  Imports ist daher sinnvoll und verbessert die Befüllungsleistung.

  ### 4. Einfluss von Sammelschreiboperationen (bulk_write) gegenüber Einzeloperationen

  Für diesen Vergleich wurde dieselbe Importkonfiguration einmal mit Sammelschreiboperationen und einmal mit
  Einzeloperationen (insert_one / update_one) ausgeführt.

  | Schreibmodus | Laufzeit (Sek.) | Laufzeit (Min.) | Durchsatz (Events/Min.) |
  |-----------|-----------:|-----------:|-----------:|
  | Mit Sammelschreiboperationen (bulk) | 342,13 | 5,70 | 51.767 |
  | Ohne Sammelschreiboperationen (single) | 14.853,95 | 247,57 | 1.192 |

  #### Auswertung

  Der Unterschied zwischen Sammelschreiboperationen und Einzeloperationen war sehr deutlich:

  - mit bulk_write() bzw. Sammelschreiboperationen: 342,13 s
  - mit Einzeloperationen: 14.853,95 s

  Der Durchsatz sank dabei von:

  51.767 Events/Minute
  → 1.192 Events/Minute

  Das zeigt, dass Sammelschreiboperationen für die Befüllung des Systems eine der wichtigsten technischen Optimierungen
  sind.

  ### Optional betrachteter Sicherheitsmodus

  Zusätzlich wurde testweise der sichere Verarbeitungsmodus mit Aktivierung von processed_events betrachtet
  (FAST_IMPORT=false). Dabei werden bereits verarbeitete Events in einer separaten Collection protokolliert, um doppelte
  Verarbeitung zu vermeiden.

  Auf Basis des beobachteten Zwischenstands von etwa 2615 Events/min ergab sich eine hochgerechnete Gesamtdauer von
  ungefähr 113 Minuten für den vollständigen Import. Damit lag dieser Modus deutlich über der für die finale
  Konfiguration verwendeten schnellen Variante mit FAST_IMPORT=true.

  Da processed_events primär der Konsistenzsicherung und Idempotenz dient, nicht jedoch der Durchsatzoptimierung, wurde
  dieser Modus nicht als finale Importkonfiguration verwendet.

  ## Zeitreihenmessung der Befüllung

  Für die Befüllung wurde zusätzlich eine Zeitreihenmessung pro Minute erzeugt. Online-Events wurden direkt im Loader
  gezählt. Stationäre Events wurden erst dann gezählt, wenn sie durch die Consumer erfolgreich im DBS verarbeitet
  wurden. Da drei Consumer-Pods parallel arbeiteten, wurden die stationären Minutenwerte über alle drei Pods
  aufsummiert.

  Hinweis: Die Zeitreihen messen verarbeitete Vorgänge pro Minute. Für stationäre Käufe wurde der Wert erst nach
  erfolgreicher Verarbeitung im DBS gezählt und entspricht damit der Anforderung der Aufgabenstellung.

  ### Batchgröße 10

  #### Online-Durchsatz pro Minute

  | Minute | Online-Durchsatz (Vorgänge/min) |
  |---|---:|
  | 1 | 2570 |
  | 2 | 2760 |
  | 3 | 2790 |
  | 4 | 2770 |
  | 5 | 2520 |
  | 6 | 2710 |
  | 7 | 2580 |
  | 8 | 2400 |
  | 9 | 2550 |
  | 10 | 2390 |
  | 11 | 2680 |
  | 12 | 2720 |
  | 13 | 2460 |
  | 14 | 2560 |
  | 15 | 2530 |
  | 16 | 2680 |
  | 17 | 2570 |
  | 18 | 2220 |
  | 19 | 2530 |
  | 20 | 2270 |
  | 21 | 2550 |
  | 22 | 2510 |
  | 23 | 2620 |
  | 24 | 2590 |
  | 25 | 2540 |
  | 26 | 2380 |
  | 27 | 2382 |

  #### Stationärer Durchsatz pro Minute

  | Minute | Stationär im DBS angekommen (Vorgänge/min) |
  |---|---:|
  | 1 | 29 |
  | 2 | 0 |
  | 3 | 4744 |
  | 4 | 8797 |
  | 5 | 8597 |
  | 6 | 8166 |
  | 7 | 7795 |
  | 8 | 8034 |
  | 9 | 8370 |
  | 10 | 7444 |
  | 11 | 7610 |
  | 12 | 7221 |
  | 13 | 7963 |
  | 14 | 8184 |
  | 15 | 7431 |
  | 16 | 7854 |
  | 17 | 8060 |
  | 18 | 7840 |
  | 19 | 8022 |
  | 20 | 6661 |
  | 21 | 7096 |
  | 22 | 7411 |
  | 23 | 7341 |
  | 24 | 7575 |
  | 25 | 8157 |
  | 26 | 8355 |
  | 27 | 8016 |
  | 28 | 7528 |
  | 29 | 7494 |
  | 30 | 8006 |
  | 31 | 6087* |

  * Minute 31 war unvollständig, da nicht alle Consumer-Pods einen vollständigen Minutenwert geliefert haben.

  #### Auswertung

  Bei Batchgröße 10 lag der Online-Durchsatz überwiegend zwischen etwa 2.200 und 2.800 Vorgängen pro Minute. Der
  stationäre Durchsatz war nach dem Anlaufen der Consumer deutlich höher und bewegte sich meist zwischen etwa 7.000 und
  8.400 Vorgängen pro Minute. Ein Einbruch um Minute 20 war sowohl online als auch stationär sichtbar und deutet auf
  einen höheren Anteil an Retouren bzw. abgelehnten Events in diesem Zeitraum hin.

  ### Batchgröße 100

  #### Online-Durchsatz pro Minute

  | Minute | Online-Durchsatz (Vorgänge/min) |
  |---|---:|
  | 1 | 7400 |
  | 2 | 8300 |
  | 3 | 7700 |
  | 4 | 7200 |
  | 5 | 8000 |
  | 6 | 8000 |
  | 7 | 8400 |
  | 8 | 8400 |
  | 9 | 5432 |

  #### Stationärer Durchsatz pro Minute

  | Minute | Stationär im DBS angekommen (Vorgänge/min) |
  |---|---:|
  | 1 | 300 |
  | 2 | 8588 |
  | 3 | 24658 |
  | 4 | 25835 |
  | 5 | 23837 |
  | 6 | 24006 |
  | 7 | 24615 |
  | 8 | 24636 |
  | 9 | 26394 |
  | 10 | 25943 |

  #### Auswertung

  Mit Batchgröße 100 stieg der Online-Durchsatz deutlich auf meist 7.200 bis 8.400 Vorgänge pro Minute. Die stationäre
  Verarbeitung erreichte durch die parallelen Consumer bereits ab Minute 2 sehr hohe Werte und lag danach überwiegend
  zwischen 23.000 und 26.000 Vorgängen pro Minute.

  ### Batchgröße 1000

  #### Online-Durchsatz pro Minute

  | Minute | Online-Durchsatz (Vorgänge/min) |
  |---|---:|
  | 1 | 14000 |
  | 2 | 15000 |
  | 3 | 15000 |
  | 4 | 12000 |
  | 5 | 12000 |
  | 6 | 832 |

  #### Stationärer Durchsatz pro Minute

  | Minute | Stationär im DBS angekommen (Vorgänge/min) |
  |---|---:|
  | 1 | 577 |
  | 2 | 12729 |
  | 3 | 49557 |
  | 4 | 45838 |
  | 5 | 44971 |
  | 6 | 39931 |

  #### Auswertung

  Bei Batchgröße 1000 wurden die höchsten Durchsatzwerte erreicht. Der Online-Durchsatz lag in den ersten Minuten bei
  12.000 bis 15.000 Vorgängen pro Minute. Die stationäre Verarbeitung erreichte ihren Höhepunkt in Minute 3 mit fast
  50.000 Vorgängen pro Minute. Danach blieb der stationäre Durchsatz weiterhin auf sehr hohem Niveau.

  ## Verarbeitete Daten

  Bei allen Importmessungen wurde derselbe Datensatz verarbeitet.

  | Kennzahl | Anzahl |
  |-----------|-----------:|
  | Gesamtzahl Events | 295.187 |
  | Online-Bestellungen | 65.613 |
  | Online-Retouren | 1.520 |
  | Rejected Events | 1.699 |
  | Online gesamt verarbeitet | 68.832 |
  | Stationäre Bestellungen (Kafka) | 215.465 |
  | Stationäre Retouren (Kafka) | 10.890 |
  | Insgesamt stationäre Events | 226.355 |

  ## Analyseoptimierte Datenmodellierung

  Zur Beschleunigung der Analyseabfragen wurde zusätzlich die Collection sales_events eingeführt. Dabei wird jede
  Verkaufsposition einer Bestellung als eigenes Dokument gespeichert.

  Dadurch können Analyseabfragen direkt auf einzelnen Verkaufsereignissen ausgeführt werden, ohne zunächst
  verschachtelte Bestellungen und deren Positionen per $unwind auflösen zu müssen. Dies reduziert den Aufwand für
  Aggregationen erheblich.

  Besonders relevant ist dies für:

  - umsatzstärkste Kunden je Kategorie
  - Verkaufsanalysen über Zeiträume
  - kundenbezogene Kaufhistorien
  - Produktempfehlungen

  Ergänzend wurden passende Indizes angelegt, insbesondere:

  (kategorie, datum, kunde)
  (kunde, datum)
  (artikel)

  Zusätzlich wurde ein Textindex auf artikel.beschreibung angelegt, um die Empfehlungsabfrage zu unterstützen.

  ## Benchmark der Analyseabfragen

  Zur Bewertung der Zugriffszeiten wurden die Analyseabfragen jeweils 100-mal ausgeführt. Anschließend wurden
  Mittelwert, Standardabweichung, Minimum und Maximum bestimmt.

  ### 1. Umsatzstärkste Kunden je Kategorie der letzten 60 Tage

  #### Ohne sales_events, ohne Indexe

  | Kennzahl | Wert |
  |-----------|-----------:|
  | Durchläufe | 100 |
  | Mittelwert | 257,87 ms |
  | Standardabweichung | 42,61 ms |
  | Minimum | 232,92 ms |
  | Maximum | 482,83 ms |

  #### Ohne sales_events, mit Indexen

  | Kennzahl | Wert |
  |-----------|-----------:|
  | Durchläufe | 100 |
  | Mittelwert | 186,61 ms |
  | Standardabweichung | 37,16 ms |
  | Minimum | 160,54 ms |
  | Maximum | 484,63 ms |

  #### Mit sales_events, ohne Indexe

  | Kennzahl | Wert |
  |-----------|-----------:|
  | Durchläufe | 100 |
  | Mittelwert | 273,46 ms |
  | Standardabweichung | 4,46 ms |
  | Minimum | 266,80 ms |
  | Maximum | 295,50 ms |

  #### Mit sales_events und Indexen

  | Kennzahl | Wert |
  |-----------|-----------:|
  | Durchläufe | 100 |
  | Mittelwert | 62,69 ms |
  | Standardabweichung | 90,52 ms |
  | Minimum | 24,86 ms |
  | Maximum | 563,30 ms |

  #### Auswertung

  Ohne zusätzliche Indexe war sales_events bei dieser Abfrage noch nicht schneller als die verschachtelte
  Bestellstruktur. Die Variante ohne sales_events lag bei 257,87 ms, während sales_events ohne Indexe bei 273,46 ms lag.
  Das zeigt, dass das flache Datenmodell allein nicht ausreicht, wenn MongoDB die relevanten Dokumente weiterhin ohne
  passenden Zugriffspfad suchen muss.

  Erst die Kombination aus analyseoptimierter Collection sales_events und geeigneten Compound-Indizes konnte die
  mittlere Zugriffszeit der Top-Kunden-Abfrage deutlich reduzieren:

  186,61 ms → 62,69 ms

  Das entspricht ungefähr einer Beschleunigung um den Faktor:

  186,61 / 62,69 ≈ 2,98

  also nahezu Faktor 3.

  Die erhöhte Standardabweichung in der optimierten Variante ist vor allem auf langsamere erste Läufe zurückzuführen.
  Danach stabilisierten sich die Laufzeiten deutlich auf einem niedrigeren Niveau.

  ### 2. Fünf Artikel-Empfehlungen für einen Kunden

  Für diese Abfrage wurde keine Variante ohne Textindex gemessen. Die implementierte Empfehlungslogik verwendet den
  MongoDB-Operator `$text`, um anhand der Beschreibungen bereits gekaufter Artikel ähnliche Artikel zu finden. MongoDB
  kann `$text` nur ausführen, wenn auf der durchsuchten Collection ein Textindex existiert. Ohne den Textindex auf
  `artikel.beschreibung` bricht die Abfrage daher mit einem Fehler ab und liefert keine vergleichbaren Laufzeitwerte.
  Die folgenden Messungen vergleichen deshalb nur die Herkunft der Kaufhistorie (`bestellungen` gegenüber
  `sales_events`), während der Textindex in beiden Varianten vorhanden ist.

  #### Ohne sales_events, mit Textindex

  | Kennzahl | Wert |
  |-----------|-----------:|
  | Durchläufe | 100 |
  | Mittelwert | 28,77 ms |
  | Standardabweichung | 18,56 ms |
  | Minimum | 15,77 ms |
  | Maximum | 185,60 ms |

  #### Mit sales_events und Textindex

  | Kennzahl | Wert |
  |-----------|-----------:|
  | Durchläufe | 100 |
  | Mittelwert | 36,44 ms |
  | Standardabweichung | 26,67 ms |
  | Minimum | 18,57 ms |
  | Maximum | 240,49 ms |

  #### Auswertung
  Die Empfehlungsabfrage basiert auf einer $text-Suche auf den Artikelbeschreibungen. Die Kaufhistorie eines Kunden kann
  entweder aus den verschachtelten Bestellungen (`bestellungen.positionen.artikel`) oder aus der flachen Collection
  `sales_events` gelesen werden.

  In der Messung war die Variante ohne sales_events mit durchschnittlich 28,77 ms schneller als die Variante mit
  sales_events mit 36,44 ms. Das zeigt, dass sales_events bei dieser Abfrage keinen messbaren Vorteil bringt. Der
  Grund ist, dass die Laufzeit hier vor allem durch die Textsuche auf `artikel.beschreibung` bestimmt wird. Die
  Ermittlung der Kaufhistorie eines einzelnen Kunden ist dagegen vergleichsweise klein und kann über den Index auf
  `bestellungen.kunde` effizient ausgeführt werden.

  Der Nutzen von sales_events liegt daher vor allem bei analytischen Aggregationen über viele Verkaufspositionen, zum
  Beispiel bei der Abfrage nach den umsatzstärksten Kunden je Kategorie. Für die Empfehlungsabfrage ist dagegen der
  Textindex auf `artikel.beschreibung` die entscheidende Optimierungsmaßnahme. Ohne diesen Textindex war die Abfrage in
  dieser Form nicht ausführbar, da MongoDB den verwendeten `$text`-Operator nur auf Collections mit vorhandenem
  Textindex ausführen kann. Eine vollständige Vergleichsmessung der Empfehlungsabfrage ohne Textindex wurde deshalb
  nicht durchgeführt; der Textindex ist hier funktionale Voraussetzung und Optimierungsmaßnahme zugleich.

  ## Beitrag der einzelnen Maßnahmen

  Die folgende Übersicht fasst zusammen, welchen Beitrag die einzelnen Maßnahmen geleistet haben.

  | Maßnahme | Beitrag |
  |-----------|-----------|
  | Batchgrößen erhöhen | deutliche Reduktion der Importdauer und starker Anstieg des Durchsatzes |
  | 3 Consumer statt 1 Consumer | massive Beschleunigung der stationären Verarbeitung |
  | 3 Kafka-Partitionen | technische Voraussetzung für parallele Verarbeitung durch 3 Consumer |
  | bulk_write() / Sammelschreiboperationen | massive Verringerung des Schreib-Overheads gegenüber Einzeloperationen |
  | Indizes erst nach Import | weniger Insert-Overhead während des Ladens |
  | sales_events | deutlich schnellere aggregierende Analyseabfragen, insbesondere Top-Kunden je Kategorie |
  | Compound-Indizes | schnellere Filterung und Aggregation auf sales_events |
  | Textindex auf artikel.beschreibung | Empfehlungsabfrage erst dadurch ausführbar und performant |
  | processed_events / FAST_IMPORT=false | höhere Sicherheit gegen doppelte Verarbeitung, aber deutlicher
  Performanceverlust |
  | gzip | Verringerung des Datenvolumens zwischen Producer und Kafka |
  | acks=1 | geringere Kommunikationskosten und höherer Sendedurchsatz |

  ## Gesamtfazit

  Die durchgeführten Optimierungen verbesserten sowohl den Importdurchsatz als auch die Antwortzeiten der
  Analyseabfragen deutlich.

  Die wichtigsten Ergebnisse sind:

  - Der Import wurde durch größere Batchgrößen massiv beschleunigt.
  - Die beste gemessene Importkonfiguration (1000) war mehr als fünfmal schneller als die Konfiguration mit Batchgröße
    10.
  - Die Parallelisierung über drei Consumer reduzierte die Verarbeitungszeit im Vergleich zu einem einzelnen Consumer
    drastisch.
  - Bereits vor dem Import vorhandene Analyse-Indizes verlangsamen die Befüllung messbar, weshalb die verzögerte Index-
    Erstellung sinnvoll ist.
  - Die Verwendung von Sammelschreiboperationen (bulk_write) war gegenüber Einzeloperationen eine der stärksten
    technischen Optimierungen.
  - Die stationären Zeitreihenwerte zeigen deutlich, dass die Kafka-basierte Parallelverarbeitung vor allem bei größeren
    Batchgrößen sehr hohe Durchsätze im DBS erreicht.
  - Die analyseoptimierte Collection sales_events reduzierte die mittlere Zugriffszeit der Top-Kunden-Abfrage um fast
    Faktor 3.
  - Bei der Empfehlungsabfrage zeigte sales_events dagegen keinen Vorteil, da hier die Textsuche auf
    artikel.beschreibung dominiert.
  - Der Textindex auf artikel.beschreibung war für die Empfehlungsabfrage funktional notwendig und ermöglichte
    gleichzeitig gute Antwortzeiten.
  - Der sichere Modus mit processed_events erhöhte zwar die Konsistenzsicherheit, verursachte jedoch einen erheblichen
    Performanceverlust und wurde daher nicht als finale Importkonfiguration verwendet.

  Damit konnten die Anforderungen an eine performante Befüllung sowie an schnelle Analyseabfragen im verteilten
  Datenbanksystem insgesamt gut erfüllt werden.

  ## Lasttest der Clusterkonfiguration

  Für die Untersuchung unter Last wird ein MongoDB-Treiber-basierter Workload-Generator in `load_test.py` verwendet.
  Die Testdaten werden ausschließlich in den separaten Collections `load_test_documents` und `load_test_runs`
  gespeichert. Bestehende Bestellungen, Artikel und Analyseergebnisse werden dadurch nicht verändert.

  ### Workload und Testphasen

  Jeder der 200 parallelen Clients führt seine Datenbankoperationen sequenziell aus. Die globale Operationsfolge ist
  deterministisch im Verhältnis 60/30/10 aufgebaut:

  - 60 % Schreiboperationen: jeweils zur Hälfte Inserts und atomare Updates
  - 30 % punktuelle Leseoperationen
  - 10 % aggregierende Abfragen mit Filterung, Gruppierung, Summierung und Top-N-Begrenzung

  Der vollständige Test dauert 15 Minuten:

  | Phase | Dauer | Parallelität |
  |-------|------:|-------------:|
  | Ramp-up | 3 Minuten | linear steigend bis 200 Clients |
  | konstante Last | 9 Minuten | 200 Clients |
  | Ramp-down | 3 Minuten | linear fallend bis 0 Clients |

  Lese- und Aggregationsoperationen verwenden `secondaryPreferred`, damit die Secondaries des Replica Sets an der
  Leselast beteiligt werden können. Schreiboperationen werden auf dem Primary mit `w=majority` bestätigt.

  ### Gemessene Kennzahlen

  Im Abstand von einer Minute wird eine Zeile mit dem Präfix `LASTTEST_METRIK` ausgegeben und zusätzlich in
  `load_test_runs` gespeichert. Sie enthält:

  - Durchsatz in Operationen pro Sekunde
  - Anzahl von Inserts, Updates, Reads und Aggregationen
  - durchschnittliche Latenz sowie p50, p95 und p99 je Operationstyp
  - Fehleranzahl je Operationstyp
  - aktive Clients und aktuelle Testphase
  - Zustand jedes MongoDB-Knotens, Replikationsverzögerung, Verbindungen, Speicher und Operationszähler

  CPU- und Arbeitsspeicherverbrauch der Kubernetes-Pods werden parallel über `kubectl top pods` beobachtet. Die
  Operationszähler der einzelnen MongoDB-Knoten zeigen zusätzlich, wie sich Schreib-, Lese- und Replikationslast im
  Cluster verteilen.

  ### Vollständigen Lasttest ausführen

  Nach einer erfolgreichen Pipeline wird der Job gestartet:

  ```powershell
  kubectl delete job mongodb-load-test --ignore-not-found
  kubectl apply -f deploy/load-test-metrics-rbac.yaml
  kubectl apply -f deploy/load-test-job.yaml
  kubectl logs -f job/mongodb-load-test
  ```

  Ressourcen während des Tests beobachten:

  ```powershell
  1..15 | ForEach-Object { Get-Date; kubectl top pods; Start-Sleep -Seconds 60 }
  ```

  Die Minutenwerte können anschließend aus MongoDB gelesen werden:

  ```javascript
  db.load_test_runs.find({status:"completed"}).sort({completed_at:-1}).limit(1).next().minute_metrics
  ```

  Eine direkt in die Dokumentation übernehmbare Markdown-Tabelle erzeugt:

  ```powershell
  $pod = kubectl get pods -l app=mongo-consumer -o jsonpath="{.items[0].metadata.name}"
  kubectl exec $pod -- python load_test_report.py
  ```

  ### Konsistenzprüfung

  Nach dem Lasttest liest `consistency_check.py` die aggregierten Werte direkt von allen drei Replica-Set-Knoten. Dabei
  werden die Anzahl erfolgreicher Inserts und die Summe aller atomaren Updates mit den im Lasttest protokollierten
  Erfolgszahlen verglichen. Zusätzlich müssen alle drei Knoten dieselben Dokumentanzahlen und Summen liefern.

  ```powershell
  kubectl delete job mongodb-consistency-check --ignore-not-found
  kubectl apply -f deploy/consistency-check-job.yaml
  kubectl logs -f job/mongodb-consistency-check
  ```

  Ein erfolgreicher Abschluss wird mit `KONSISTENZ_OK` ausgegeben. Bei noch nicht abgeschlossener Replikation wartet die
  Prüfung bis zu 120 Sekunden und vergleicht die Knoten erneut.

  ### Einminütige Live-Demonstration

  Für die Präsentation existiert ein separater Job, der unmittelbar mit 200 Clients startet und genau eine Minute unter
  Volllast läuft:

  ```powershell
  kubectl delete job mongodb-load-test-live --ignore-not-found
  kubectl apply -f deploy/load-test-live-job.yaml
  kubectl logs -f job/mongodb-load-test-live
  ```

  Nach einer Minute wird eine kompakte Tabelle mit Durchsatz, Latenzen, Ressourcenverbrauch und Clusterzustand sowie
  anschließend eine Zusammenfassung ausgegeben. Der Live-Job verwendet dafür `OUTPUT_FORMAT=human`; der vollständige
  Test speichert weiterhin alle JSON-Messwerte in `load_test_runs`. Einzelne Operationen können auf Nachfrage direkt mit `mongosh` gegen die
  `load_test_documents`-Collection ausgeführt werden.

  Dazu wird zuerst eine interaktive Shell auf dem Primary geöffnet:

  ```powershell
  kubectl exec -it mongodb-0 -- mongosh "mongodb://mongodb-0.mongodb:27017/ecommerce?replicaSet=rs0"
  ```

  In `mongosh` können anschließend die vier Operationstypen einzeln gezeigt werden:

  ```javascript
  db.load_test_documents.insertOne({_id:"live-demo",run_id:"live-demo",kind:"insert",category:1,value:10,created_at:new Date()})
  db.load_test_documents.updateOne({_id:"live-demo"},{$inc:{value:1,update_count:1}})
  db.load_test_documents.findOne({_id:"live-demo"})
  db.load_test_documents.aggregate([{$match:{run_id:"live-demo"}},{$group:{_id:"$category",anzahl:{$sum:1},summe:{$sum:"$value"}}},{$sort:{summe:-1}},{$limit:10}]).toArray()
  ```

  ### Auswertung

  Der vollständige Testlauf `load-20260705-120630-b09186` dauerte 900,20 Sekunden. Insgesamt wurden 455.774
  Datenbankoperationen ohne Fehler ausgeführt. Die Verteilung entsprach der geforderten Last nahezu exakt:

  | Operation | Anzahl | Anteil |
  |-----------|-------:|-------:|
  | Inserts | 136.734 | 30,00 % |
  | Updates | 136.732 | 30,00 % |
  | Reads | 136.731 | 30,00 % |
  | Aggregationen | 45.577 | 10,00 % |
  | Gesamt | 455.774 | 100,00 % |

  #### Dokumentierte Minutenmessungen

  Die folgenden Werte wurden während des vollständigen 15-Minuten-Laufs im Abstand von jeweils einer Minute erzeugt
  und in `load_test_runs.minute_metrics` gespeichert:

  | Minute | Phase | Clients | Durchsatz (Ops/s) | Insert p95 | Update p95 | Read p95 | Aggregation p95 | Fehler | Max. Replikationslag |
  |-------:|-------|--------:|-------------------:|-----------:|-----------:|---------:|----------------:|-------:|---------------------:|
  | 1 | Ramp-up | 66 | 463,15 | 208,16 ms | 209,76 ms | 61,13 ms | 71,97 ms | 0 | 0 s |
  | 2 | Ramp-up | 133 | 750,12 | 325,60 ms | 324,13 ms | 159,24 ms | 196,43 ms | 0 | 0 s |
  | 3 | Ramp-up | 200 | 781,88 | 580,05 ms | 581,03 ms | 184,28 ms | 318,31 ms | 0 | 0 s |
  | 4 | Volllast | 200 | 709,78 | 664,34 ms | 662,33 ms | 619,20 ms | 1.670,97 ms | 0 | 0 s |
  | 5 | Volllast | 200 | 637,63 | 820,29 ms | 824,91 ms | 150,02 ms | 523,55 ms | 0 | 0 s |
  | 6 | Volllast | 200 | 575,12 | 712,10 ms | 713,45 ms | 514,81 ms | 3.579,05 ms | 0 | 1 s |
  | 7 | Volllast | 200 | 597,70 | 743,09 ms | 740,02 ms | 139,45 ms | 647,73 ms | 0 | 0 s |
  | 8 | Volllast | 200 | 505,90 | 928,26 ms | 926,25 ms | 142,62 ms | 1.013,65 ms | 0 | 0 s |
  | 9 | Volllast | 200 | 466,15 | 1.044,57 ms | 1.044,62 ms | 137,18 ms | 949,93 ms | 0 | 1 s |
  | 10 | Volllast | 200 | 438,37 | 1.122,48 ms | 1.119,16 ms | 135,84 ms | 1.039,56 ms | 0 | 1 s |
  | 11 | Volllast | 200 | 364,72 | 931,83 ms | 930,45 ms | 1.036,32 ms | 8.214,40 ms | 0 | 0 s |
  | 12 | Volllast | 199 | 373,83 | 934,63 ms | 932,60 ms | 409,55 ms | 8.550,34 ms | 0 | 0 s |
  | 13 | Ramp-down | 133 | 334,93 | 1.292,25 ms | 1.300,71 ms | 146,60 ms | 1.846,83 ms | 0 | 0 s |
  | 14 | Ramp-down | 66 | 346,22 | 723,80 ms | 723,42 ms | 93,75 ms | 1.303,56 ms | 0 | 0 s |
  | 15 | Ramp-down | 0 | 250,73 | 364,27 ms | 356,70 ms | 73,67 ms | 738,79 ms | 0 | 0 s |

  #### Ressourcenverbrauch und clusterinterne Effekte

  Der Workload-Generator speicherte pro Minute für jeden MongoDB-Knoten den Resident Memory, die Anzahl offener
  Verbindungen, den Knotenzustand, die Replikationsverzögerung sowie lokale und replizierte Operationszähler. Die
  Zähler bestätigten die erwartete Lastverteilung: Inserts und Updates liefen auf dem Primary; Lese- und
  Aggregationsoperationen wurden durch `secondaryPreferred` auch von den beiden Secondaries bearbeitet. Die Secondaries
  übernahmen zusätzlich die replizierten Schreiboperationen.

  | Minute | MongoDB CPU gesamt | MongoDB RAM gesamt | Lastgenerator CPU | Lastgenerator RAM | Max. Replikationslag |
  |-------:|-------------------:|--------------------:|------------------:|------------------:|---------------------:|
  | 1 | 2.089 m | 4.153,67 MiB | 521 m | 38,80 MiB | 0 s |
  | 2 | 4.150 m | 4.131,99 MiB | 1.165 m | 44,89 MiB | 0 s |
  | 3 | 4.014 m | 4.159,69 MiB | 1.954 m | 50,16 MiB | 0 s |
  | 4 | 4.206 m | 4.382,19 MiB | 1.129 m | 52,71 MiB | 0 s |
  | 5 | 4.148 m | 4.469,02 MiB | 1.129 m | 53,63 MiB | 0 s |
  | 6 | 3.765 m | 4.602,93 MiB | 1.005 m | 53,61 MiB | 1 s |
  | 7 | 3.101 m | 4.854,83 MiB | 850 m | 54,22 MiB | 0 s |
  | 8 | 3.460 m | 4.922,12 MiB | 943 m | 53,34 MiB | 0 s |
  | 9 | 4.392 m | 5.010,59 MiB | 443 m | 53,84 MiB | 1 s |
  | 10 | 3.287 m | 5.058,02 MiB | 725 m | 53,85 MiB | 1 s |
  | 11 | 3.600 m | 5.339,53 MiB | 347 m | 55,00 MiB | 0 s |
  | 12 | 3.316 m | 5.333,22 MiB | 687 m | 54,84 MiB | 0 s |
  | 13 | 1.463 m | 5.502,68 MiB | 750 m | 54,91 MiB | 0 s |
  | 14 | 2.957 m | 5.547,74 MiB | 941 m | 54,14 MiB | 0 s |
  | 15 | 3.219 m | 5.540,31 MiB | 745 m | 54,40 MiB | 0 s |

  `m` steht für Millicores; 1.000 m entsprechen einem CPU-Kern. Die MongoDB-Werte sind jeweils über alle drei
  Replica-Set-Pods summiert. Die vollständigen Einzelwerte pro Pod und Container bleiben im jeweiligen Minutenmesspunkt
  in MongoDB gespeichert.

  Die Kubernetes-Metriken wurden bei allen 15 Messpunkten erfolgreich unter `minute_metrics.kubernetes.pods`
  gespeichert. Die MongoDB-Pods erreichten Spitzenwerte von 1.664, 1.683 und 1.317 Millicores. Ihr maximaler
  Arbeitsspeicherverbrauch lag bei 2.221,98 MiB, 1.768,96 MiB und 1.556,80 MiB und damit jeweils unter dem Limit von
  4 GiB. Der Lastgenerator erreichte maximal 1.954 Millicores bei nur etwa 55 MiB RAM. Kafka und die im Leerlauf
  befindlichen Import-Consumer verursachten während dieses Tests nur geringe zusätzliche Last.

  Der Primary verarbeitete die Inserts und Updates. Durch `secondaryPreferred` wurden Lese- und Aggregationsoperationen
  auch auf beide Secondaries verteilt; deren replizierte Operationszähler bestätigten gleichzeitig die Übernahme der
  Schreibvorgänge. Es wurden maximal 232 Verbindungen am Primary sowie 222 und 91 Verbindungen an den Secondaries
  beobachtet. Die Replikationsverzögerung betrug höchstens eine Sekunde und lag am Testende wieder bei 0 Sekunden.

  Der mittlere Gesamtdurchsatz lag bei rund 506 Operationen pro Sekunde. In der neunminütigen Volllastphase wurden
  durchschnittlich rund 519 Operationen pro Sekunde erreicht. Der Durchsatz sank in dieser Phase von 709,78 auf
  364,72 Operationen pro Sekunde.

  Gleichzeitig stiegen die p95-Latenzen deutlich an. Inserts und Updates erreichten zeitweise etwa 1,12 Sekunden,
  Reads 1,04 Sekunden und Aggregationen 8,55 Sekunden. Trotz dieser Spitzen traten keine Operationsfehler auf.

  Das zeigt einen Sättigungseffekt bei 200 parallelen Clients: Das Cluster blieb verfügbar und verarbeitete alle
  Operationen erfolgreich. Die hohe Parallelität führte unter anhaltender Volllast aber nicht zu mehr Durchsatz,
  sondern vor allem zu längeren Wartezeiten. Besonders die Aggregationen konkurrierten mit den Schreiboperationen um
  CPU, Arbeitsspeicher und Datenträgerzugriffe. Die minütlich gespeicherten Kubernetes-Metriken zeigen dabei eine hohe
  CPU-Auslastung mehrerer MongoDB-Pods und des Lastgenerators.

  ### Ergebnis der Konsistenzprüfung

  Die Konsistenzprüfung des Testlaufs `load-20260705-120630-b09186` wurde direkt auf dem Primary und beiden Secondaries
  ausgeführt. Alle drei Knoten lieferten identische Ergebnisse:

  | Kennzahl | Ergebnis auf jedem Knoten |
  |----------|--------------------------:|
  | eingefügte Dokumente | 136.734 |
  | Summe der Insert-Werte | 6.907.017 |
  | Seed-Dokumente | 10.000 |
  | Summe der Seed-Werte | 136.732 |
  | erfolgreiche Update-Inkremente | 136.732 |

  Die Dokumentanzahl und die Update-Inkremente stimmen exakt mit den Erfolgszählern des Lastgenerators überein. Die
  Prüfung endete mit `KONSISTENZ_OK`. Damit wurden alle bestätigten Schreiboperationen vollständig auf beide
  Secondaries repliziert; zwischen den drei Knoten wurden keine Abweichungen festgestellt.

  ### Gesamtbewertung

  Die Clusterkonfiguration verhielt sich während des Lasttests funktional stabil: Es traten keine Operationsfehler auf,
  das Replica Set blieb verfügbar und der abschließende Vergleich aller drei Knoten war konsistent. Die Konfiguration
  bewältigt 200 parallele Clients, erreicht dabei unter längerer Volllast aber ihre Leistungsgrenze. Für eine bessere
  Skalierbarkeit wären mehr CPU- und I/O-Kapazität, eine getrennte analytische Last oder eine horizontale Verteilung
  mittels Sharding zu prüfen.
  Weitere Replica-Set-Knoten allein würden die Schreibkapazität nicht erhöhen, könnten aber zusätzliche Reads übernehmen.
