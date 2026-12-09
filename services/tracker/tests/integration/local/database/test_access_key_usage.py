from datetime import UTC, datetime

import pytest
from sqlmodel import Session

from tests.factories import make_benchmark
from tests.utils import TEST_ORG_ID
from tracker.database.models import Org
from tracker.repositories.access_key_listing import AccessKeyListingRepository
from tracker.repositories.access_key_usage import AccessKeyUsageRepository
from tracker.repositories.benchmark import BenchmarkRepository
from tracker.types import AgentContractRequest


@pytest.mark.description(
    "Out-of-order replica batches cannot replace a key's newer last-use timestamp or cross tenants."
)
def test_usage_is_monotonic_and_tenant_scoped(postgres_session: Session) -> None:
    repository = AccessKeyUsageRepository(postgres_session)
    newer = datetime(2026, 12, 6, tzinfo=UTC)
    older = datetime(2026, 12, 5, tzinfo=UTC)
    repository.record_batch({("acme", "K1"): newer, ("other", "K1"): older})
    repository.record_batch({("acme", "K1"): older})
    assert repository.last_used("acme", ["K1"])["K1"] == newer
    assert repository.last_used("other", ["K1"])["K1"] == older


@pytest.mark.description(
    "A key list refresh that started before a key change cannot overwrite the change in PostgreSQL."
)
def test_listing_refresh_cannot_overwrite_a_newer_key_change(postgres_session: Session) -> None:
    repository = AccessKeyListingRepository(postgres_session)
    refreshed_at = datetime(2026, 12, 6, tzinfo=UTC)
    repository.save("acme", None, [{"id": "K1"}], refreshed_at)
    repository.save("acme", None, [{"id": "racing"}], refreshed_at)
    listing = repository.get("acme")
    assert listing is not None and listing.keys == [{"id": "K1"}]

    repository.invalidate("acme")
    repository.save("acme", listing.generation, [{"id": "K1"}], refreshed_at)

    invalidated = repository.get("acme")
    assert invalidated is not None and invalidated.keys is None
    repository.save("acme", invalidated.generation, [{"id": "K2"}], refreshed_at)
    assert (saved := repository.get("acme")) is not None and saved.keys == [{"id": "K2"}]
    assert saved.refreshed_at == refreshed_at


@pytest.mark.description(
    "Recorded secret references read correctly from PostgreSQL run JSON without fetching secret values."
)
def test_secret_usage_reads_postgres_json(postgres_session: Session) -> None:
    postgres_session.add(Org(id=TEST_ORG_ID, name="default"))
    postgres_session.commit()
    postgres_session.add(make_benchmark(contract=AgentContractRequest(name="agent-a", secrets={"API_KEY": "api-key"})))
    postgres_session.commit()
    assert BenchmarkRepository(postgres_session).recorded_secret_uses(TEST_ORG_ID) == [
        ("agent-a", {"API_KEY": "api-key"})
    ]
