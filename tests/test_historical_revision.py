"""Execute the revision compare-and-swap guard against real SQL rows."""
import pytest
from sqlalchemy import create_engine, event, text
from engines.strategy_deterministic_engine.db.upserts import PREPARE_STRATEGY_RUN_SQL


@pytest.mark.parametrize("expected,account,captured,accepted", [
    (None, "XJ1877", True, False),
    ("wrong", "XJ1877", True, False),
    ("old", "other", True, False),
    ("old", "XJ1877", False, False),
    ("old", "XJ1877", True, True),
])
def test_completed_revision_requires_exact_account_acquisition_and_retained_capture(expected, account, captured, accepted):
    engine = create_engine("sqlite://")
    @event.listens_for(engine, "connect")
    def configure(connection, record):
        connection.create_function("now", 0, lambda: "2026-11-17")
    with engine.begin() as conn:
        conn.execute(text("""CREATE TABLE strategy_deterministic_engine_runs (
            id INTEGER PRIMARY KEY, run_date TEXT UNIQUE, generated_by_user_id TEXT,
            source TEXT, status TEXT, started_at TEXT, finished_at TEXT,
            total_symbols INTEGER, public_results_count INTEGER, invalid_count INTEGER,
            requested_symbols_count INTEGER, prepared_symbols_count INTEGER,
            evaluated_symbols_count INTEGER, input_exclusion_count INTEGER,
            input_exclusions_json TEXT, historical_acquisition_id TEXT, updated_at TEXT)"""))
        conn.execute(text("""CREATE TABLE recommendation_snapshots (
            source_run_id INTEGER, source_historical_acquisition_id TEXT, capture_state TEXT)"""))
        conn.execute(text("""INSERT INTO strategy_deterministic_engine_runs
            (id,run_date,generated_by_user_id,status,historical_acquisition_id,requested_symbols_count)
            VALUES (193,'2026-11-16','XJ1877','COMPLETED','old',224)"""))
        if captured:
            conn.execute(text("INSERT INTO recommendation_snapshots VALUES (193,'old','CAPTURED')"))
        params = dict(run_date="2026-11-16", generated_by_user_id=account,
                      requested_symbols_count=224, prepared_symbols_count=224,
                      input_exclusion_count=0, input_exclusions_json="[]",
                      historical_acquisition_id="new", allow_unverified_completed_restart=False,
                      supersede_acquisition_id=expected)
        row = conn.execute(PREPARE_STRATEGY_RUN_SQL, params).fetchone()
        assert (row is not None) == accepted
        current = conn.execute(text("SELECT status,historical_acquisition_id FROM strategy_deterministic_engine_runs")).one()
        assert current == (("INPUTS_PREPARED", "new") if accepted else ("COMPLETED", "old"))
        assert conn.execute(text("SELECT count(*) FROM recommendation_snapshots WHERE source_historical_acquisition_id='old'")).scalar() == int(captured)
