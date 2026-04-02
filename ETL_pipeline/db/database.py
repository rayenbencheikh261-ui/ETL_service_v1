"""
Connexion PostgreSQL — ETL Pipeline v2
Compatible Airflow 2.8.1 / SQLAlchemy
"""
import os
from contextlib import contextmanager

from sqlalchemy import create_engine, text
from sqlalchemy.orm import sessionmaker
from sqlalchemy.pool import QueuePool

from db.models import Base

DATABASE_URL = os.environ.get(
    "DATABASE_URL",
    "postgresql://airflow:airflow@postgres/airflow"
)

engine = create_engine(
    DATABASE_URL,
    poolclass=QueuePool,
    pool_size=5,
    max_overflow=10,
    pool_pre_ping=True,
    pool_recycle=3600,
)

SessionLocal = sessionmaker(
    bind=engine,
    autoflush=False,
    autocommit=False,
)


def create_tables() -> None:
    """Crée les tables SQLAlchemy si elles n'existent pas."""
    Base.metadata.create_all(bind=engine)


@contextmanager
def get_session():
    """
    Session SQLAlchemy avec commit / rollback automatique.
    """
    session = SessionLocal()
    try:
        yield session
        session.commit()
    except Exception:
        session.rollback()
        raise
    finally:
        session.close()


def execute_sql(sql: str, params: dict | None = None) -> list[dict]:
    """
    Exécute une requête SQL brute.

    - utilise une transaction via engine.begin()
    - retourne une liste de dict si la requête renvoie des lignes
    - sinon retourne []
    """
    with engine.begin() as conn:
        result = conn.execute(text(sql), params or {})

        if getattr(result, "returns_rows", False):
            return [dict(row._mapping) for row in result]

        return []