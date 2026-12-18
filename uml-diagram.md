# Diagram sekwencji UML: zdarzenie → walidacja → zapis albo kwarantanna

Publikacja, usługa ingest, redrive z dead-letter, loader batchowy i raport jakości. Opis projektu: [README](README.md).

```mermaid
sequenceDiagram
    autonumber
    actor O as Operator
    participant GEN as :Generator
    participant PUB as :Publisher
    participant QS as :KwarantannaZrodla
    participant T as :TematPurchaseEvents
    participant SUB as :SubskrypcjaPush
    participant RUN as :UslugaIngest
    participant SINK as :Sink
    participant DLQ as :DeadLetter
    participant RD as :Redrive
    participant BL as :LoaderBatch
    participant FS as :KatalogLoadow
    participant REP as :Raport

    Note over O,REP: Etap 1: dane i publikacja

    O->>GEN: dq-gen (liczba rekordów, odsetek błędów, ziarno)
    GEN--)O: plik NDJSON
    O->>PUB: dq-pubsub publish plik
    loop każda linia pliku
        alt opcja skip-validation (producent legacy)
            PUB-)T: oryginalne bajty
        else walidacja u źródła
            PUB->>PUB: kontrakt i pamięć transakcji
            alt nowe i poprawne
                PUB-)T: oryginalne bajty
            else powtórka, ta sama treść
                PUB->>PUB: pomiń
            else błąd kontraktu albo duplikat z inną treścią
                PUB->>QS: rekord kwarantanny, stage = source
            end
        end
    end
    T-)PUB: potwierdzenia publikacji
    PUB--)O: liczba opublikowanych i zatrzymanych u źródła

    Note over O,REP: Etap 2: usługa ingest, jedna wiadomość

    T-)SUB: wiadomość
    SUB->>RUN: POST / (na Cloud Run z tokenem OIDC)
    alt koperta niezgodna z formatem push
        RUN--)SUB: 422
    else koperta poprawna
        RUN->>RUN: kontrakt, potem pamięć transakcji (zapamiętuje nową)
        alt nowe i poprawne
            RUN->>SINK: zapis do events
            alt zapis udany
                SINK--)RUN: OK
                RUN--)SUB: 204
            else awaria zapisu
                SINK--)RUN: wyjątek
                RUN--)SUB: 500
            end
        else powtórka, ta sama treść
            RUN--)SUB: 204 bez zapisu
        else błąd kontraktu, zły JSON albo duplikat
            RUN->>SINK: zapis do quarantine z powodem
            alt zapis udany
                SINK--)RUN: OK
                RUN--)SUB: 204
            else awaria zapisu
                SINK--)RUN: wyjątek
                RUN--)SUB: 500
            end
        end
    end

    opt odpowiedź 422 albo 500
        SUB->>RUN: ponowienie (backoff od 10 do 600 s)
        alt przyjęte zdarzenie wraca do tej samej instancji
            RUN--)SUB: 204 bez zapisu, rekord nie trafia do events
        else inna instancja, restart, kwarantanna albo zła koperta
            RUN--)SUB: wynik jak w pierwszej próbie, zależny od sinka
        end
    end
    opt 5 nieudanych prób
        SUB-)DLQ: przenieś wiadomość
    end

    Note over O,REP: Etap 3: redrive po usunięciu awarii

    O->>RD: dq-pubsub redrive (opcje expected, timeout)
    loop do pustej odpowiedzi przy komplecie wiadomości albo do limitu czasu
        RD->>DLQ: pull bez ack
        DLQ--)RD: wiadomości albo pusto
    end
    alt limit czasu minął, brakuje wiadomości
        RD--)O: TimeoutError, nic nie jest potwierdzone
    else komplet
        RD-)T: publikacja z atrybutem redriven = true
        T-)RD: potwierdzenie publikacji
        opt pobrano wiadomości
            RD->>DLQ: acknowledge
        end
        RD--)O: liczba przeniesionych
    end

    Note over O,REP: Etap 4: batch

    O->>BL: dq-batch pliki
    loop każdy plik, w podanej kolejności
        BL->>BL: SHA-256 treści pliku
        BL->>FS: czy load o tym skrócie ma manifest
        FS--)BL: tak albo nie
        alt manifest istnieje
            BL--)O: skipped
        else nowy plik
            BL->>FS: odczytaj events.jsonl wcześniejszych loadów
            FS--)BL: transaction_id i treść do odcisków
            loop każda linia pliku
                BL->>BL: kontrakt i pamięć transakcji
                alt nowe i poprawne
                    BL->>FS: events.jsonl w katalogu roboczym
                else powtórka, ta sama treść
                    BL->>BL: pomiń
                else błąd kontraktu albo duplikat
                    BL->>FS: quarantine.jsonl w katalogu roboczym
                end
            end
            alt wyjątek albo Ctrl+C w trakcie loadu
                BL->>FS: usuń katalog roboczy
                BL--)O: błąd, katalog loads bez zmian
            else load doszedł do końca
                BL->>FS: zapisz _load.json i przenieś katalog (os.replace)
                alt przeniesienie udane
                    BL--)O: loaded
                else inny proces załadował ten sam plik
                    BL->>FS: usuń katalog roboczy
                    BL--)O: skipped
                end
            end
        end
    end

    Note over O,REP: Etap 5: raport z plików JSONL

    O->>REP: dq-report katalog
    alt katalog data/stream (sink lokalny)
        REP->>QS: odczytaj kwarantannę źródła
        QS--)REP: rekordy
        REP->>SINK: odczytaj events i quarantine usługi ingest
        SINK--)REP: rekordy
    else katalog data/batch/loads
        REP->>FS: odczytaj events i quarantine wszystkich loadów
        FS--)REP: rekordy
    end
    REP--)O: przyjęte i kwarantanna według etapu i powodu
```
