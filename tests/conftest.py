"""Shared pytest fixtures using a temporary SQLite DB and in-memory queue."""

from collections.abc import Generator
from pathlib import Path

import pytest
from fastapi.testclient import TestClient
from sqlalchemy.orm import Session, sessionmaker

from app.config import Settings, get_settings
from app.database import Base, build_engine, get_db
from app.main import app, get_queue
from app.queue import InMemoryDeliveryQueue


@pytest.fixture()
def db_session(tmp_path: Path) -> Generator[Session, None, None]:
    """Create a fresh SQLite database per test."""
    db_file = tmp_path / "test_webhooks.db"
    engine = build_engine(f"sqlite:///{db_file}")
    Base.metadata.create_all(bind=engine)
    testing_session = sessionmaker(bind=engine, autoflush=False, autocommit=False, expire_on_commit=False)

    session = testing_session()
    try:
        yield session
    finally:
        session.close()
        engine.dispose()


@pytest.fixture()
def queue() -> InMemoryDeliveryQueue:
    """Return a clean in-memory delivery queue."""
    return InMemoryDeliveryQueue()


@pytest.fixture()
def test_settings() -> Settings:
    """Return deterministic settings with short retry delays for tests."""
    return Settings(
        database_url="sqlite:///:memory:",
        redis_url="redis://localhost:6379/0",
        max_delivery_attempts=3,
        base_retry_delay_seconds=2,
        max_retry_delay_seconds=10,
        delivery_timeout_seconds=2.0,
    )


@pytest.fixture()
def client(
    db_session: Session,
    queue: InMemoryDeliveryQueue,
    test_settings: Settings,
) -> Generator[TestClient, None, None]:
    """Provide a FastAPI TestClient wired to the test DB and in-memory queue."""

    def _override_db() -> Generator[Session, None, None]:
        yield db_session

    app.dependency_overrides[get_db] = _override_db
    app.dependency_overrides[get_queue] = lambda: queue
    app.dependency_overrides[get_settings] = lambda: test_settings
    with TestClient(app) as test_client:
        yield test_client
    app.dependency_overrides.clear()
