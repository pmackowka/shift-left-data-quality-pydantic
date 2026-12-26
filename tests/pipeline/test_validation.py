"""Werdykt walidatora: przyjęcie, kwarantanna z powodem, uszkodzony JSON, powtórki i duplikaty."""

import json
from concurrent.futures import ThreadPoolExecutor
from datetime import UTC, datetime, timedelta, timezone
from decimal import Decimal

import pytest

from dq_contracts import PipelineStage, QuarantineReason
from dq_datagen import FAULT_CATALOG, GeneratorConfig, generate
from dq_pipeline.validation import (
    Accepted,
    RecordValidator,
    Rejected,
    Replayed,
    TransactionLedger,
    event_fingerprint,
)


def test_valid_record_is_accepted(valid_line: bytes) -> None:
    verdict = RecordValidator(PipelineStage.INGEST).validate(valid_line)
    assert isinstance(verdict, Accepted)
    assert verdict.event.transaction_id == "T-PIPE-000001"


def test_generated_stream_matches_the_oracle() -> None:
    """Walidator pipeline'u zgadza się z odpowiedzią wzorcową generatora dla każdego rekordu."""
    validator = RecordValidator(PipelineStage.BATCH)
    config = GeneratorConfig(count=1000, error_rate=0.3, seed=5, reference_time=datetime.now(UTC))
    for record in generate(config):
        verdict = validator.validate(record.line.encode())
        if record.fault is None:
            assert isinstance(verdict, Accepted), record
        else:
            assert isinstance(verdict, Rejected), record
            assert verdict.record.reason is FAULT_CATALOG[record.fault].expected_reason
            assert verdict.record.stage is PipelineStage.BATCH


@pytest.mark.parametrize("raw", [b"{broken", b"", b"\xff\xfe{}"])
def test_unparseable_payload_is_quarantined_as_malformed(raw: bytes) -> None:
    """Uszkodzony JSON to kwarantanna, nie wyjątek - i nie dead-letter."""
    verdict = RecordValidator(PipelineStage.INGEST).validate(raw)
    assert isinstance(verdict, Rejected)
    assert verdict.record.reason is QuarantineReason.MALFORMED_PAYLOAD


def test_invalid_utf8_is_kept_in_quarantine_instead_of_crashing() -> None:
    verdict = RecordValidator(PipelineStage.INGEST).validate(b'{"a": "\xff"')
    assert isinstance(verdict, Rejected)
    assert "�" in verdict.record.raw_payload


def test_json_that_is_not_an_object_is_a_type_mismatch() -> None:
    verdict = RecordValidator(PipelineStage.INGEST).validate(b"[1, 2]")
    assert isinstance(verdict, Rejected)
    assert verdict.record.reason is QuarantineReason.TYPE_MISMATCH


def test_identical_record_again_is_a_replay_not_a_duplicate(valid_line: bytes) -> None:
    """Ponowienie dostarczenia albo ponowne wgranie pliku nie jest błędem danych."""
    validator = RecordValidator(PipelineStage.INGEST)
    assert isinstance(validator.validate(valid_line), Accepted)

    assert isinstance(validator.validate(valid_line), Replayed)
    assert (validator.ledger.replays, validator.ledger.duplicates) == (1, 0)


def test_same_transaction_with_different_content_is_a_duplicate(
    valid_line: bytes, conflicting_line: bytes
) -> None:
    validator = RecordValidator(PipelineStage.INGEST)
    assert isinstance(validator.validate(valid_line), Accepted)

    verdict = validator.validate(conflicting_line)
    assert isinstance(verdict, Rejected)
    assert verdict.record.reason is QuarantineReason.DUPLICATE_TRANSACTION
    assert verdict.record.transaction_id == "T-PIPE-000001"
    assert validator.ledger.duplicates == 1


def test_replay_is_recognised_despite_different_formatting(valid_line: bytes) -> None:
    """Odcisk liczony z postaci kanonicznej: inna strefa czasu i spacje to wciąż ten sam rekord."""
    payload = json.loads(valid_line)
    utc = datetime.fromisoformat(payload["event_timestamp"])
    payload["event_timestamp"] = utc.astimezone(timezone(timedelta(hours=2))).isoformat()
    reformatted = json.dumps(payload, indent=2).encode()

    validator = RecordValidator(PipelineStage.BATCH)
    assert isinstance(validator.validate(valid_line), Accepted)
    assert isinstance(validator.validate(reformatted), Replayed)


def test_replay_is_recognised_despite_different_money_notation(valid_line: bytes) -> None:
    """`0`, `0.0`, `-0.00` i `0.00` to ta sama kwota, choć `Decimal` pamięta zapis."""
    payload = json.loads(valid_line)
    items_total = sum(Decimal(i["price"]) * i["quantity"] for i in payload["items"])
    payload |= {"shipping": "0.00", "discount": "0.00", "value": str(items_total)}
    rewritten = payload | {"shipping": "0", "discount": "-0.0", "value": float(items_total)}

    validator = RecordValidator(PipelineStage.BATCH)
    assert isinstance(validator.validate(json.dumps(payload).encode()), Accepted)
    assert isinstance(validator.validate(json.dumps(rewritten).encode()), Replayed)


def test_replay_is_recognised_after_contract_version_bump(valid_line: bytes) -> None:
    """Wersja kontraktu nie jest treścią zakupu - jej zmiana nie robi z powtórki duplikatu."""
    bumped = json.loads(valid_line) | {"contract_version": "9.0.0"}

    validator = RecordValidator(PipelineStage.BATCH)
    assert isinstance(validator.validate(valid_line), Accepted)
    assert isinstance(validator.validate(json.dumps(bumped).encode()), Replayed)


def test_seeded_ledger_remembers_earlier_runs(valid_line: bytes, conflicting_line: bytes) -> None:
    """Pamięć zasilona z poprzedniego przebiegu: powtórka pominięta, konflikt odrzucony."""
    first = RecordValidator(PipelineStage.BATCH)
    accepted = first.validate(valid_line)
    assert isinstance(accepted, Accepted)

    ledger = TransactionLedger()
    ledger.seed(
        [(accepted.event.transaction_id, event_fingerprint(accepted.event.model_dump_json()))]
    )
    second = RecordValidator(PipelineStage.BATCH, ledger)

    assert len(ledger) == 1
    assert isinstance(second.validate(valid_line), Replayed)
    assert isinstance(second.validate(conflicting_line), Rejected)


def test_rejected_record_does_not_reserve_its_transaction_id(valid_line: bytes) -> None:
    """Poprawiona wersja odrzuconego rekordu przechodzi - naprawa danych nie jest karana."""
    broken = json.loads(valid_line)
    broken["currency"] = "BTC"
    validator = RecordValidator(PipelineStage.INGEST)

    assert isinstance(validator.validate(json.dumps(broken).encode()), Rejected)
    assert isinstance(validator.validate(valid_line), Accepted)


def test_concurrent_copies_are_accepted_exactly_once(valid_line: bytes) -> None:
    """Ten sam rekord z wielu wątków naraz: przyjęty raz, reszta to powtórki."""
    validator = RecordValidator(PipelineStage.INGEST)
    with ThreadPoolExecutor(max_workers=16) as pool:
        verdicts = list(pool.map(validator.validate, [valid_line] * 200))
    assert sum(isinstance(v, Accepted) for v in verdicts) == 1
    assert validator.ledger.replays == 199
