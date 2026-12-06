# Plan: Konfiguration zur Laufzeit ändern

## Ziel und Rahmen

- [ ] Die vom Server verwendeten Umgebungsvariablen beim Start einlesen.
  Laufzeitkonfiguration über eine authentifizierte REST-API ohne Neustart
  ändern können; Listener-IP-Adressen und -Ports bleiben unveränderlich.
- [ ] Änderungen standardmäßig ausschließlich im RAM halten. Nach einem
  Neustart gelten wieder die beim Start vorhandenen Umgebungsvariablen und
  Standardwerte; die API schreibt weder in die Umgebung noch in SQLite.
- [ ] Bereits bestehende WebDAV-, API- und P2P-Funktionen sowie das Sync-
  Wireformat beibehalten. Die bestehenden SQLite-Dateien für Dateimetadaten
  und der P2P-Identitätsschlüssel sind von der neuen Konfiguration getrennt.
- [ ] `env!("CARGO_PKG_VERSION")` als Compile-Zeit-Metadatum behandeln, nicht
  als zur Laufzeit änderbare Umgebungsvariable. Fest kodierte Pfade und
  Konstanten sind ebenfalls nicht Teil dieses Vorhabens.

## Bestandsaufnahme und gewünschtes Verhalten

| Variable | Bisher | Verhalten nach Änderung |
| --- | --- | --- |
| `WEBDAV_HOST`, `WEBDAV_PORT` | Bind-Adresse beim Start | Nur beim Start konfigurierbar; Änderung erfordert einen Neustart. |
| `API_HOST`, `API_PORT` | Bind-Adresse beim Start | Nur beim Start konfigurierbar; Änderung erfordert einen Neustart. |
| `P2P_PORT` | Listener und Name der Identitätsdatei beim Start | Nur beim Start konfigurierbar; Änderung erfordert einen Neustart. |
| `P2P_SYNC_PIPELINE_DEPTH` | Einmalig in `SyncConfig` gelesen; gültig 1–4 | Für neue Transfers übernehmen; laufende Transfers verwenden ihre bisherige Tiefe bis zum Abschluss. |
| `P2P_SYNC_MAX_INBOUND_CHUNKS` | Einmaliges globales Limit; gültig 1–4 | Neues Limit für die Planung übernehmen; beim Absenken laufende Jobs abschließen lassen und keine neuen starten, bis das Limit wieder eingehalten wird. |
| `WEB_DIR` | Beim Start geprüft und im Router eingebaut | Neue UI-Quelle validieren und für neue Anfragen übernehmen; API-Routen und SPA-Fallback bleiben erhalten. |
| `WEBDAV_USER`, `WEBDAV_PASS` | Getrennt für API und WebDAV eingelesen und kopiert | Gemeinsame Zugangsdaten atomar aktualisieren; ab der Übernahme gelten sie für neue Anfragen auf beiden Diensten, auch auf bestehenden Verbindungen. |

Der P2P-Port bestimmt beim **Start** den Pfad zur Identitätsdatei. Bei einem
geänderten Start-Port kann deshalb eine andere PeerId entstehen. Dieses
Verhalten beibehalten, dokumentieren und testen.

## Umsetzung

### 1. Gemeinsame Konfiguration

- [ ] Eine typisierte, zentral validierte Startkonfiguration einführen und alle
  oben genannten Variablen einschließlich Defaults und erlaubter Bereiche
  erfassen. Beim Einlesen bisheriges Startverhalten und bestehende öffentliche
  Schnittstellen berücksichtigen; ungültige API-Eingaben niemals stillschweigend
  durch Defaults ersetzen.
- [ ] Gemeinsamen, synchronisierten Laufzeitstatus und einen zentralen
  Änderungskoordinator schaffen. Keine Prozess-Umgebungsvariablen zur Laufzeit
  verändern; stattdessen erhalten API, WebDAV und P2P Zugriff auf denselben
  gültigen Konfigurationsstand bzw. ihre jeweils zuständigen Steuerkanäle.
- [ ] Zugangsdaten nicht pro Verbindung festhalten: Authentifizierung liest
  bei jeder Anfrage einen konsistenten Stand. Benutzername und Passwort können
  gemeinsam in einem Schritt rotiert werden. Bestehende unbeantwortete
  Anfragen dürfen mit dem beim Authentifizierungszeitpunkt gültigen Stand
  abgeschlossen werden; bestehende WebDAV-`OPTIONS`- und `/health`-Regeln
  bleiben unverändert.
- [ ] Gleichzeitige Änderungen serialisieren und mit einer Revision vor
  verlorenen Updates schützen. Validierung und Vorbereitung erfolgen vor der
  Übernahme; bei Fehlern bleibt der vorherige wirksame Stand erhalten. Keine
  Locks über Netzwerk- oder andere lang laufende Operationen halten.

### 2. REST-Schnittstelle

- [ ] `GET /api/v1/config` für den wirksamen nicht geheimen Stand und eine
  Revision hinzufügen. `WEBDAV_PASS` niemals zurückgeben, auch nicht maskiert
  als wiederverwendbaren Wert, und keine Geheimnisse in Status, Fehlern,
  Logs oder Traces ausgeben. Listener-Einstellungen als nur lesbar
  kennzeichnen.
- [ ] `PATCH /api/v1/config` für partielle Änderungen mit erwarteter Revision
  anbieten. JSON-Felder verwenden die oben genannten Variablennamen; unbekannte
  Felder, falsche Typen, ungültige Kombinationen und ungültige Werte explizit
  ablehnen. Beispiel:

  ```json
  {
    "revision": 1,
    "changes": {
      "P2P_SYNC_PIPELINE_DEPTH": 3,
      "P2P_SYNC_MAX_INBOUND_CHUNKS": 3
    }
  }
  ```

- [ ] Änderungen an `WEBDAV_HOST`, `WEBDAV_PORT`, `API_HOST`, `API_PORT` und
  `P2P_PORT` explizit ablehnen, auch wenn sie mit anderen Änderungen kombiniert
  werden. Der gesamte Request bleibt dann ohne Wirkung. Die fest kodierte
  P2P-Listener-IP wird ebenfalls nicht zur Laufzeit konfigurierbar gemacht.
- [ ] Nur erfolgreiche Übernahme mit neuer Revision und wirksamen nicht
  geheimen Werten bestätigen. Konflikte durch veraltete Revision, ungültige
  Eingaben und interne Fehler mit passenden HTTP-Statuscodes
  und verständlicher, geheimnisfreier Fehlermeldung unterscheiden.
- [ ] Änderungen an Benutzername und Passwort im selben Request zulassen.
  Einen Request vollständig übernehmen oder
  vollständig ablehnen: Ressourcen vorab vorbereiten, bei Fehlern freigeben
  und keine Teiländerungen als erfolgreich ausweisen. Falls eine Änderung
  technisch nicht ohne Zwischenzustand transaktional ausführbar ist, die
  betreffende Kombination vor einer Änderung explizit ablehnen und
  dokumentieren; Einzeländerungen müssen weiterhin zur Laufzeit möglich sein.
- [ ] Den Zugriff auf beide Konfigurationsendpunkte ausdrücklich
  authentifizieren; `OPTIONS` bleibt ausschließlich für CORS/Preflight offen
  und führt keine Änderung aus. Mutierende Requests gegen Browser-CSRF
  absichern: JSON-Content-Type verlangen, unerwartete Browser-Origins
  ablehnen und eine geeignete, dokumentierte Origin-Policy implementieren.
  Das bestehende offene CORS nicht unverändert für Konfigurationsänderungen
  übernehmen.
- [ ] Basic Auth schützt ohne TLS weder Passwort noch Änderungen auf dem
  Transportweg. Für Zugriff außerhalb von Loopback einen TLS-terminierenden,
  vertrauenswürdigen Reverse-Proxy und passende Origin-Konfiguration
  dokumentieren; keine Sicherheit durch Base64 suggerieren.

### 3. Komponenten umschalten

- [ ] WebDAV-, API- und P2P-Listener unverändert für die gesamte Laufzeit
  beibehalten. Ihre Startkonfiguration bleibt wie bisher über die jeweiligen
  Umgebungsvariablen möglich.
- [ ] `WEB_DIR` dynamisch auflösen, ohne den Schutz der `/api/...`-Routen zu
  umgehen. Für eine Laufzeitänderung ein lesbares Verzeichnis mit `index.html`
  verlangen; bei Fehler die bisherige UI beibehalten. Das bestehende Verhalten
  beim Start ohne `index.html` bleibt unverändert.
- [ ] Sync-Konfiguration an den P2P-Worker übergeben und dynamisch anwenden:
  Pipeline-Tiefe für jeden neuen Transfer übernehmen und das globale
  Inbound-Limit bei jeder Entscheidung zum Starten wartender Jobs verwenden.
  Beim Herabsetzen keine laufenden Jobs abbrechen; kurzzeitig höhere bestehende
  Belegung ist bis zu deren Abschluss zulässig.

### 4. Passwortschutz

- [ ] Standardlösung ohne Datenbank-Persistenz umsetzen. Das Startpasswort wird
  weiterhin aus `WEBDAV_PASS` übernommen; sein Klartext soll anschließend
  möglichst kurz und mit möglichst wenigen Kopien im Prozessspeicher liegen.
  Die geerbte Prozessumgebung und ihre Offenlegung durch Betriebssystem oder
  Deployment sind dadurch nicht automatisch geschützt und müssen dokumentiert
  werden.
- [ ] Für die Prüfung einen zeitgemäßen Passwort-Hash, z. B. Argon2id mit
  zufälligem Salt und geeigneten, dokumentierten Kostenparametern, verwenden;
  Passwort nicht umkehrbar verschlüsseln oder mit CRC32/SHA allein hashen.
  Hash-Berechnung und -Prüfung dürfen den asynchronen Runtime-Thread nicht
  blockieren; Aufwand und begrenzte Parallelität gegen Ressourcenerschöpfung
  auf Zielgeräten testen. Auch Hashes und Basic-Auth-Header nicht ausgeben.
- [ ] Keine Passwort-Persistenz als Teil dieser Umsetzung einführen. Sollte sie
  später ausdrücklich notwendig werden, nur einen gesalzenen Argon2id-Hash
  mit Parametern speichern, niemals das Klartextpasswort; Speicherrechte,
  Migration, Rotation und Wiederherstellung gesondert planen. Das eigentliche
  Passwort ist aus einem Hash nicht wiederherstellbar.

## Tests und Abnahmekriterien

- [ ] Start mit bisherigen Defaults und Umgebungsvariablen sowie bestehende
  API-, WebDAV-, P2P- und Sync-Tests bleiben erfolgreich.
- [ ] Jede der fünf änderbaren Variablen lässt sich per authentifiziertem Request ändern;
  ihre tatsächliche Wirkung wird nachgewiesen, nicht nur der API-Status.
  Ungültige Werte, unbekannte Felder, veraltete Revisionen, konkurrierende
  Updates und fehlgeschlagene Übernahmen lassen den alten Stand unverändert.
- [ ] Für alle fünf Listener-Variablen Änderungsversuche einzeln und zusammen
  mit gültigen Änderungen ablehnen; Listener und übrige Konfiguration bleiben
  unverändert. Ihre Startwerte bleiben über die API nur lesbar.
- [ ] Rotation von Benutzername und Passwort auf API und WebDAV einschließlich
  vorhandener Keep-alive-Verbindungen prüfen: neue Zugangsdaten funktionieren,
  alte nicht; keine Passwörter oder Hashes in Responses und Logs.
- [ ] Listener-Adressen und -Ports beim Start konfigurieren und deren
  Erreichbarkeit prüfen. P2P-PeerId und portabhängige Identitätsauswahl beim
  Neustart unverändert halten.
- [ ] Sync-Limits während aktiver und wartender Transfers erhöhen und senken;
  Transferabschluss, Queue-Verhalten und das oben definierte temporäre
  Überschreiten beim Absenken prüfen.
- [ ] UI-Verzeichnis wechseln und ungültigen Pfad ablehnen; API-Routing und
  SPA-Fallback überprüfen. Fehlende Authentifizierung, fremde Browser-Origin
  und ungeeignete Content-Types für mutierende Requests testen.
- [ ] Nach erfolgreicher Änderung Prozess neu starten und prüfen, dass wieder
  die Startumgebung gilt und keine Konfiguration oder Passwörter in SQLite
  geschrieben wurden.

## Dokumentation aktualisieren

- [ ] Den nächsten Release als Version `0.2.0` vorbereiten und die
  Versionsangaben in `Cargo.toml`, `Cargo.lock` und der Dokumentation
  entsprechend aktualisieren.
- [ ] `README.md` um API-Vertrag, änderbare und nur beim Start konfigurierbare
  Werte, Passwortschutz, Neustartverhalten und Transportabsicherung ergänzen.
- [ ] In `README.md` und `AGENTS.md` die neuen REST-Endpunkte einschließlich
  Authentifizierung, Beispiel-Payloads für Anfragen und Antworten sowie
  Fehlerantworten dokumentieren. Keine echten Zugangsdaten in Beispiele aufnehmen.
- [ ] `CHANGELOG.md` um die Änderungen an Laufzeitkonfiguration, REST-API und
  Authentifizierung ergänzen.
- [ ] `AGENTS.md` an die neue Konfiguration, API und das Verhalten der
  betroffenen Komponenten anpassen.
