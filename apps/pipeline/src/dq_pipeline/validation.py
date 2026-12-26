"""Werdykt kontraktu dla pojedynczej wiadomości - wspólny dla wszystkich etapów pipeline'u.

Kolejność sprawdzeń jest częścią logiki, nie szczegółem implementacji:

1. Czy to w ogóle JSON? Nie - kwarantanna z powodem `malformed_payload`.
2. Czy spełnia schemat kontraktu? Nie - kwarantanna z powodem z `ValidationError`.
3. Czy transakcja była już przyjęta?
   - z identyczną treścią - to powtórka (replay): pomijamy bez zapisu,
   - z inną treścią - to duplikat: kwarantanna.

Rejestr transakcji widzi WYŁĄCZNIE rekordy, które przeszły punkt 2. Gdyby rejestrować
identyfikator przed walidacją schematu, rekord odrzucony za złą walutę „zająłby"
swój `transaction_id`, a jego poprawiona wersja wysłana chwilę później zostałaby
uznana za duplikat - czyli naprawienie danych byłoby karane.

Rozróżnienie powtórki od duplikatu wynika z gwarancji „co najmniej raz". Pub/Sub może
dostarczyć tę samą wiadomość drugi raz, redrive może ją opublikować ponownie, a batch
może dostać ten sam plik jeszcze raz. To są zdarzenia transportu, nie błędy danych -
gdyby lądowały w kwarantannie, raport jakości rósłby od samych ponowień. Duplikat to
co innego: producent wysłał DWA różne rekordy z tym samym identyfikatorem transakcji
i jeden z nich jest fałszywy. To już jest problem danych i trafia do kwarantanny.

Uszkodzony JSON trafia do kwarantanny, a nie na dead-letter. Ponowne dostarczenie tych
samych bajtów da ten sam błąd, więc retry tylko opóźnia decyzję i zajmuje kolejkę.
Dead-letter jest dla awarii przetwarzania, po których ponowienie MA szansę się udać.
"""

import hashlib
import json
import threading
from collections.abc import Iterable
from dataclasses import dataclass
from decimal import Decimal
from enum import Enum
from typing import Any, Final

from pydantic import ValidationError

from dq_contracts import (
    DuplicateTransactionError,
    LineItem,
    PipelineStage,
    PurchaseEvent,
    RejectedRecord,
    to_rejected_record,
    to_rejected_record_from_business_error,
    to_rejected_record_from_malformed,
)

# Kod błędu pydantic dla tekstu, który nie jest poprawnym JSON-em. Obejmuje też bajty
# spoza UTF-8 i pustą wiadomość - sprawdzone empirycznie, nie założone.
_JSON_INVALID = "json_invalid"


@dataclass(frozen=True, slots=True)
class Accepted:
    """Rekord przyjęty - zwalidowany model gotowy do zapisu w tabeli `events`."""

    event: PurchaseEvent


@dataclass(frozen=True, slots=True)
class Replayed:
    """Powtórka rekordu już przyjętego - poprawna, ale nie do ponownego zapisu.

    `write_pending` mówi, że pierwszy egzemplarz jest dopiero zapisywany (`validate` z
    `track_write=True`) i zapis może jeszcze paść - takiej powtórki nie wolno potwierdzić.
    """

    event: PurchaseEvent
    write_pending: bool = False


@dataclass(frozen=True, slots=True)
class Rejected:
    """Rekord odrzucony - gotowy wiersz kwarantanny z powodem i surowym payloadem."""

    record: RejectedRecord


Verdict = Accepted | Replayed | Rejected


class Seen(Enum):
    """Wynik sprawdzenia transakcji w pamięci pipeline'u."""

    NEW = "new"
    REPLAY = "replay"
    DUPLICATE = "duplicate"


# Pola kwotowe czytane z kontraktu: nowe pole `Decimal` w zdarzeniu albo pozycji wejdzie
# do normalizacji odcisku bez zmiany w tym pliku.
_MONEY_FIELDS: Final = frozenset(
    name
    for model in (PurchaseEvent, LineItem)
    for name, field in model.model_fields.items()
    if field.annotation is Decimal
)


def fingerprint(data: str | bytes) -> bytes:
    """Skrót treści: BLAKE2b, 128 bitów.

    Szybszy od SHA-256 i z prawdopodobieństwem kolizji pomijalnym przy dowolnej realnej
    liczbie transakcji. To nie jest zabezpieczenie kryptograficzne - nikt tu nie podrabia
    rekordów - tylko tani identyfikator treści.
    """
    return hashlib.blake2b(
        data.encode() if isinstance(data, str) else data, digest_size=16
    ).digest()


def event_fingerprint(event_json: str | bytes) -> bytes:
    """Odcisk zdarzenia zapisanego przez `PurchaseEvent.model_dump_json()`.

    Dwa zapisy tego samego zakupu muszą dać ten sam odcisk, inaczej powtórka trafi do
    kwarantanny jako duplikat. Strefę czasu i układ JSON-a ujednolica już walidacja.
    Tutaj dochodzą dwie rzeczy, których ona nie rusza:

    - kwoty: `Decimal` pamięta liczbę zer, więc `0` i `0.00` to równe kwoty, ale różny tekst,
    - `contract_version`: opisuje kontrakt, a nie zakup. Gdy producent jej nie przysyła,
      wpada wartość domyślna, więc podbicie wersji zmieniałoby odcisk każdego rekordu.

    Wejściem jest JSON, a nie model, bo batch liczy odciski także z linii zapisanych
    wcześniej - bez ponownej walidacji, której starsze rekordy mogłyby już nie przejść.
    """

    def normalise_money(obj: dict[str, Any]) -> dict[str, Any]:
        for name in _MONEY_FIELDS & obj.keys():
            # `+ 0` usuwa znak ujemnego zera: "-0.00" to ta sama kwota co "0.00".
            obj[name] = str(Decimal(obj[name]).quantize(Decimal("0.01")) + 0)
        return obj

    payload = json.loads(event_json, object_hook=normalise_money)
    payload.pop("contract_version", None)
    # sort_keys: odcisk nie zależy od kolejności pól w modelu.
    return fingerprint(json.dumps(payload, sort_keys=True))


class TransactionLedger:
    """Pamięć przyjętych transakcji: identyfikator -> odcisk treści.

    W odróżnieniu od `TransactionRegistry` z kontraktu, który pamięta same identyfikatory,
    ta pamięć odróżnia powtórkę od duplikatu. Żyje w pipelinie, a nie w kontrakcie, bo to
    stan przetwarzania (co już przyjęliśmy), a nie reguła danych (czym jest poprawny
    rekord). Zmiana tego mechanizmu nie zmienia kontraktu, więc nie podbija jego wersji.

    Zakres pamięci: jeden proces. Batch zasila ją identyfikatorami z wcześniejszych
    loadów (`seed`), co daje idempotentność między uruchomieniami; usługa ingest
    startuje z pustą pamięcią - w chmurze jeden wiersz na transakcję gwarantuje
    dopiero widok `events_deduplicated` w BigQuery.
    """

    def __init__(self) -> None:
        self._seen: dict[str, bytes] = {}
        self.replays = 0
        self.duplicates = 0

    def seed(self, entries: Iterable[tuple[str, bytes]]) -> None:
        """Wczytuje transakcje przyjęte wcześniej, np. w poprzednich loadach batchowych."""
        self._seen.update(entries)

    def __len__(self) -> int:
        return len(self._seen)

    def classify(self, transaction_id: str, digest: bytes) -> Seen:
        """Klasyfikuje transakcję i zapamiętuje ją, jeśli jest nowa.

        Pierwszy rekord z danym identyfikatorem wygrywa. Dla strumienia to jedyna
        sensowna reguła - nie wiemy, czy przyjdzie trzeci - a dla batcha daje wynik
        zgodny z kolejnością w pliku, więc powtarzalny.
        """
        known = self._seen.get(transaction_id)
        if known is None:
            self._seen[transaction_id] = digest
            return Seen.NEW
        if known == digest:
            self.replays += 1
            return Seen.REPLAY
        self.duplicates += 1
        return Seen.DUPLICATE

    def forget(self, transaction_id: str) -> None:
        """Wycofuje zapamiętaną transakcję, której nie udało się zapisać."""
        self._seen.pop(transaction_id, None)


def _decode(raw: bytes) -> str:
    # `replace` zamiast `strict`: payload z błędnym kodowaniem też musi dać się zapisać
    # w kwarantannie. Utracone bajty zamieniają się w U+FFFD - to i tak więcej, niż
    # zostałoby po wyjątku UnicodeDecodeError, który wywróciłby obsługę błędu.
    return raw.decode("utf-8", errors="replace")


class RecordValidator:
    """Waliduje wiadomości dla jednego etapu pipeline'u, z pamięcią o transakcjach.

    Jedna instancja na proces i etap. Usługa ingest obsługuje żądania równolegle
    (FastAPI uruchamia synchroniczne endpointy w puli wątków), a para „sprawdź, czy
    było - zapamiętaj" nie jest atomowa. Bez blokady dwa równoległe żądania z tym samym
    `transaction_id` mogłyby oba przejść jako pierwsze. Blokada obejmuje tylko pamięć
    transakcji - walidacja schematu jest bezstanowa i może działać równolegle.
    """

    def __init__(self, stage: PipelineStage, ledger: TransactionLedger | None = None) -> None:
        self.stage = stage
        self.ledger = ledger if ledger is not None else TransactionLedger()
        self._lock = threading.Lock()
        # Transakcje przyjęte, których zapis jeszcze trwa - tylko dla `track_write=True`.
        self._pending: set[str] = set()

    def confirm(self, event: PurchaseEvent) -> None:
        """Oznacza zapis zdarzenia (`Accepted`) jako zakończony - powtórki dostaną ack."""
        with self._lock:
            self._pending.discard(event.transaction_id)

    def release(self, event: PurchaseEvent) -> None:
        """Wycofuje zdarzenie przyjęte (`Accepted`), którego zapis się nie powiódł.

        `validate` zapamiętuje transakcję od razu, żeby dwa równoległe żądania nie zapisały
        jej podwójnie. Bez wycofania ponowienie po błędzie zapisu wyglądałoby na powtórkę,
        dostałoby ack i rekord by przepadł. Wołać tylko dla `Accepted` - przy powtórce
        i duplikacie pamięć należy do wcześniejszego żądania.
        """
        with self._lock:
            self._pending.discard(event.transaction_id)
            self.ledger.forget(event.transaction_id)

    def validate(self, raw: bytes, *, track_write: bool = False) -> Verdict:
        """Werdykt dla jednej wiadomości.

        `track_write=True` zobowiązuje wołającego do zakończenia każdego `Accepted` przez
        `confirm` albo `release`. Potrzebuje tego ingest, bo potwierdza pojedyncze
        wiadomości. Batch i publisher nie: tam awaria przerywa cały przebieg.
        """
        try:
            event = PurchaseEvent.model_validate_json(raw)
        except ValidationError as exc:
            text = _decode(raw)
            if any(error["type"] == _JSON_INVALID for error in exc.errors()):
                return Rejected(to_rejected_record_from_malformed(text, self.stage))
            return Rejected(to_rejected_record(text, exc, self.stage))

        # Odcisk liczony poza blokadą - serializacja to najdroższa część tego kroku,
        # a nie potrzebuje wyłączności.
        digest = event_fingerprint(event.model_dump_json())
        with self._lock:
            seen = self.ledger.classify(event.transaction_id, digest)
            # Stan zapisu odczytany pod tą samą blokadą co werdykt. Sprawdzony później
            # mógłby trafić już po `release` i powtórka utraconego zapisu dostałaby ack.
            write_pending = event.transaction_id in self._pending
            if seen is Seen.NEW and track_write:
                self._pending.add(event.transaction_id)
        if seen is Seen.NEW:
            return Accepted(event)
        if seen is Seen.REPLAY:
            return Replayed(event, write_pending)
        error = DuplicateTransactionError(event.transaction_id)
        return Rejected(to_rejected_record_from_business_error(_decode(raw), error, self.stage))
