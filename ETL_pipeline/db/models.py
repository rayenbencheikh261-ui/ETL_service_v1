import uuid

from sqlalchemy import (
    Column,
    String,
    Text,
    Integer,
    Numeric,
    Date,
    DateTime,
    func,
)
from sqlalchemy.dialects.postgresql import UUID, JSONB
from sqlalchemy.orm import declarative_base

Base = declarative_base()


class RawLead(Base):
    __tablename__ = "raw_leads"

    id = Column(UUID(as_uuid=True), primary_key=True, default=uuid.uuid4)

    source = Column(String(50), nullable=False, index=True)
    source_id = Column(String(255), nullable=False, index=True)

    siren = Column(String(9), nullable=True, index=True)
    siret = Column(String(14), nullable=True, index=True)

    nom = Column(Text, nullable=True)
    secteur_activite = Column(Text, nullable=True)
    forme_juridique = Column(String(150), nullable=True)
    ville = Column(String(150), nullable=True)
    code_postal = Column(String(30), nullable=True)
    pays = Column(String(100), nullable=True)
    num_tel = Column(String(50), nullable=True)

    taille_entrep = Column(String(50), nullable=True)
    categorie_entreprise = Column(String(100), nullable=True)

    nb_locaux = Column(Integer, nullable=True)
    ca = Column(Numeric(18, 2), nullable=True)

    date_creation_entreprise = Column(Date, nullable=True)

    donnees_brutes = Column(JSONB, nullable=False, default=dict)
    sources_champs = Column(JSONB, nullable=False, default=dict)

    date_modification_source = Column(DateTime, nullable=True, index=True)
    run_id = Column(String(255), nullable=True, index=True)

    created_at = Column(DateTime, nullable=False, server_default=func.now())
    updated_at = Column(DateTime, nullable=False, server_default=func.now(), onupdate=func.now())


class CleanLead(Base):
    __tablename__ = "clean_leads"

    id = Column(UUID(as_uuid=True), primary_key=True, default=uuid.uuid4)

    canonical_key = Column(String(255), unique=True, nullable=True, index=True)

    source = Column(String(50), nullable=True, index=True)
    source_id = Column(String(255), nullable=True, index=True)

    siren = Column(String(9), nullable=True, index=True)
    siret = Column(String(14), nullable=True, index=True)

    nom = Column(Text, nullable=True)
    secteur_activite = Column(Text, nullable=True)
    forme_juridique = Column(String(150), nullable=True)
    ville = Column(String(150), nullable=True)
    code_postal = Column(String(30), nullable=True)
    pays = Column(String(100), nullable=True)
    num_tel = Column(String(50), nullable=True)

    taille_entrep = Column(String(50), nullable=True)
    categorie_entreprise = Column(String(100), nullable=True)

    nb_locaux = Column(Integer, nullable=True)
    ca = Column(Numeric(18, 2), nullable=True)

    date_creation_entreprise = Column(Date, nullable=True)

    donnees_brutes = Column(JSONB, nullable=False, default=dict)
    sources_champs = Column(JSONB, nullable=False, default=dict)

    date_modification_source = Column(DateTime, nullable=True, index=True)
    date_modification = Column(DateTime, nullable=False, server_default=func.now(), index=True)
    last_run_id = Column(String(255), nullable=True)

    created_at = Column(DateTime, nullable=False, server_default=func.now())
    updated_at = Column(DateTime, nullable=False, server_default=func.now(), onupdate=func.now())


class SyncState(Base):
    __tablename__ = "sync_state"

    source = Column(String(50), primary_key=True)
    last_successful_sync = Column(DateTime, nullable=True)
    last_run_id = Column(String(255), nullable=True)
    status = Column(String(50), nullable=True)
    records_processed = Column(Integer, nullable=False, default=0)
    updated_at = Column(DateTime, nullable=False, server_default=func.now(), onupdate=func.now())