from collections.abc import Callable
from concurrent.futures import ThreadPoolExecutor
from decimal import Decimal
from uuid import uuid4

import pytest
from sqlalchemy import Engine
from sqlmodel import Session, select

from tests.factories import make_benchmark
from tracker.database.models import BenchmarkStatus, Org, RunCost
from tracker.repositories.cost import CostRepository
from tracker.search_cost import SearchCharge, parse_search_costs, search_cost_source_id


@pytest.mark.description(
    "Unidentified search charges from two steps of one attempt are saved as two rows, and a repeated report adds none."
)
def test_each_step_of_an_attempt_keeps_its_own_search_charge(postgres_session: Session) -> None:
    org = Org(id=uuid4(), name="search-cost-steps")
    postgres_session.add(org)
    postgres_session.commit()
    run = make_benchmark(status=BenchmarkStatus.FINISHED, org_id=org.id, session=postgres_session)
    repository = CostRepository(postgres_session)
    charges = [SearchCharge("exa", Decimal("0.007"))]

    saved = [
        repository.add_search_costs(
            benchmark_id=run.id, attempt_id=search_cost_source_id("task:attempt", step), charges=charges
        )
        for step in ("one", "two")
    ]
    postgres_session.commit()
    repeated = repository.add_search_costs(
        benchmark_id=run.id, attempt_id=search_cost_source_id("task:attempt", "one"), charges=charges
    )

    rows = postgres_session.exec(select(RunCost.source_id).where(RunCost.benchmark_id == run.id)).all()
    assert saved == [1, 1]
    assert repeated == 0
    assert sorted(rows) == ["task:attempt:one", "task:attempt:two"]


@pytest.mark.description(
    "Two overlapping reports of one step's search charge save one row, and the later report adds none."
)
def test_overlapping_reports_of_one_step_save_one_search_row(
    postgres_engine: Engine, wait_for_database_lock: Callable[[], None]
) -> None:
    with Session(postgres_engine) as setup:
        org = Org(id=uuid4(), name="search-cost-overlap")
        setup.add(org)
        setup.commit()
        run_id = make_benchmark(status=BenchmarkStatus.FINISHED, org_id=org.id, session=setup).id
    attempt_id = search_cost_source_id("task:attempt", "one")
    charges = [SearchCharge("exa", Decimal("0.007"))]

    def report(session: Session) -> int:
        saved = CostRepository(session).add_search_costs(benchmark_id=run_id, attempt_id=attempt_id, charges=charges)
        session.commit()
        return saved

    with Session(postgres_engine) as first, Session(postgres_engine) as second, ThreadPoolExecutor(1) as pool:
        first_saved = CostRepository(first).add_search_costs(
            benchmark_id=run_id, attempt_id=attempt_id, charges=charges
        )
        second_report = pool.submit(report, second)
        wait_for_database_lock()
        first.commit()
        second_saved = second_report.result(timeout=30)

    with Session(postgres_engine) as check:
        rows = check.exec(select(RunCost.source_id).where(RunCost.benchmark_id == run_id)).all()
    assert (first_saved, second_saved) == (1, 0)
    assert rows == ["task:attempt:one"]


@pytest.mark.description(
    "A run's credits lines are priced at the configured rate in its cost breakdown, beside an old amount_usd line."
)
def test_credit_lines_show_priced_in_the_run_cost_breakdown(postgres_session: Session) -> None:
    org = Org(id=uuid4(), name="search-cost-credits")
    postgres_session.add(org)
    postgres_session.commit()
    run = make_benchmark(status=BenchmarkStatus.FINISHED, org_id=org.id, session=postgres_session)
    report = "\n".join(
        [
            '{"provider": "tavily", "credits": 1, "source_id": "c60ef190-5a03-4962-9cf2-3d1d3ae6841d"}',
            '{"provider": "tavily", "credits": 2, "source_id": "4ffd30f0-24ac-4150-95a7-d23bb066a11c"}',
            '{"provider": "exa", "amount_usd": "0.007"}',
        ]
    )
    charges, invalid = parse_search_costs(report)
    repository = CostRepository(postgres_session)

    repository.add_search_costs(benchmark_id=run.id, attempt_id="task:attempt", charges=charges)
    postgres_session.commit()

    rows = [tuple(row) for row in repository.run_resource_costs(run.id)]
    assert invalid == 0
    assert rows == [
        ("search", "exa", None, None, None, pytest.approx(0.007)),
        ("search", "tavily", None, "credit", 3.0, pytest.approx(0.0129)),
    ]
