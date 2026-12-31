import logging
from sqlalchemy import (
    create_engine, Column, Integer, Float, Text, Boolean,
    String, DateTime, LargeBinary, UniqueConstraint, Index
)
from sqlalchemy.orm import declarative_base, sessionmaker
from datetime import datetime, timezone

from config import DATABASE_URL

engine = create_engine(DATABASE_URL, echo=False)
SessionLocal = sessionmaker(bind=engine)
Base = declarative_base()


class Provider(Base):
    __tablename__ = "providers"

    id = Column(Integer, primary_key=True)  # WordPress post ID
    slug = Column(String, nullable=False)
    title = Column(String, nullable=False)
    description = Column(Text)
    content_text = Column(Text)
    url = Column(String, nullable=False)
    address = Column(String)
    latitude = Column(Float)
    longitude = Column(Float)
    encoded_address = Column(String)
    geocoded_address = Column(String)
    grade_start = Column(Integer)  # -1=PreK, 0=K, 1-12, 13=Post-Secondary
    grade_end = Column(Integer)
    age_range_start = Column(String)
    age_range_end = Column(String)
    education_style = Column(String)  # public, private, homeschool, charter, enrichment, online
    styles_raw = Column(String)  # Comma-separated style names
    focus = Column(String)
    website = Column(String)
    contact_name = Column(String)
    contact_email = Column(String)
    contact_phone = Column(String)
    contact_page = Column(String)
    online_only = Column(Boolean, default=False)
    date_published = Column(String)
    date_modified = Column(String)
    ingested_at = Column(DateTime, default=lambda: datetime.now(timezone.utc))


class ContentPage(Base):
    __tablename__ = "content_pages"

    id = Column(Integer, primary_key=True)  # WordPress post/page ID
    content_type = Column(String, nullable=False)  # 'post' or 'page'
    slug = Column(String, nullable=False)
    title = Column(String, nullable=False)
    content_text = Column(Text)
    excerpt = Column(Text)
    url = Column(String, nullable=False)
    author_id = Column(Integer)
    date_published = Column(String)
    date_modified = Column(String)
    ingested_at = Column(DateTime, default=lambda: datetime.now(timezone.utc))


class StyleTaxonomy(Base):
    __tablename__ = "style_taxonomy"

    id = Column(Integer, primary_key=True)  # WordPress taxonomy term ID
    name = Column(String, nullable=False)
    slug = Column(String, nullable=False)
    parent_id = Column(Integer)
    description = Column(Text)
    count = Column(Integer, default=0)


class RSASection(Base):
    __tablename__ = "rsa_sections"

    id = Column(Integer, primary_key=True, autoincrement=True)
    title_no = Column(String)
    chapter_no = Column(String)
    section_no = Column(String)
    title_name = Column(String)
    chapter_name = Column(String)
    section_name = Column(String)
    rsa_text = Column(Text)
    entire_rsa = Column(String)
    ingested_at = Column(DateTime, default=lambda: datetime.now(timezone.utc))

    __table_args__ = (
        UniqueConstraint("chapter_no", "section_no", name="uq_rsa_chapter_section"),
    )


class Legislation(Base):
    __tablename__ = "legislation"

    id = Column(Integer, primary_key=True)  # Local row number, NOT the GenCourt id (see legislation_store.py)
    bill_number = Column(String, nullable=False)  # e.g., 'HB 1268'
    title = Column(String, nullable=False)
    session_year = Column(Integer)
    general_status = Column(String)
    house_status = Column(String)
    senate_status = Column(String)
    subject_code = Column(String)
    bill_text_summary = Column(Text)
    committee_name = Column(String)
    next_hearing_date = Column(String)
    next_hearing_room = Column(String)
    docket_summary = Column(Text)
    ingested_at = Column(DateTime, default=lambda: datetime.now(timezone.utc))


class LegislationSponsor(Base):
    __tablename__ = "legislation_sponsors"

    id = Column(Integer, primary_key=True, autoincrement=True)
    legislation_id = Column(Integer, nullable=False)
    person_id = Column(Integer)
    first_name = Column(String)
    last_name = Column(String)
    party = Column(String)
    district = Column(String)
    legislative_body = Column(String)  # 'H' or 'S'
    is_prime_sponsor = Column(Boolean, default=False)


class EducationStatistic(Base):
    __tablename__ = "education_statistics"

    id = Column(Integer, primary_key=True, autoincrement=True)
    stat_type = Column(String, nullable=False)  # district_enrollment, home_education, cost_per_pupil, nonpublic_enrollment, free_reduced_lunch, school_enrollment
    school_year = Column(String)  # e.g., '2025-26', 'FY2024'
    sau_number = Column(Integer)
    sau_name = Column(String)
    district_number = Column(Integer)
    district_name = Column(String)
    school_number = Column(Integer)
    school_name = Column(String)
    town = Column(String)
    data_json = Column(Text, nullable=False)  # JSON blob with stat-specific metrics
    ingested_at = Column(DateTime, default=lambda: datetime.now(timezone.utc))


class SelfTestResult(Base):
    __tablename__ = "self_test_results"

    id = Column(Integer, primary_key=True, autoincrement=True)
    persona = Column(String)           # supplementer, switcher, customizer
    direction = Column(String)         # academics, personalization, whole_child
    activation = Column(Integer)       # readiness - friction score
    bottleneck = Column(String)        # awareness, fit, affordability, goals
    affordability = Column(String)     # actual, perceived, process, none
    triggers = Column(String)          # comma-separated trigger values
    support_prefs = Column(String)     # comma-separated Q8 values
    answers_json = Column(Text)        # raw Q1-Q8 answers as JSON
    created_at = Column(DateTime, default=lambda: datetime.now(timezone.utc))


class ContentEmbedding(Base):
    __tablename__ = "content_embeddings"

    id = Column(Integer, primary_key=True, autoincrement=True)
    content_type = Column(String, nullable=False)  # provider, post, page, rsa, legislation
    content_id = Column(Integer, nullable=False)
    chunk_index = Column(Integer, default=0)
    text_chunk = Column(Text, nullable=False)
    embedding = Column(LargeBinary, nullable=False)  # 384-dim float32 numpy bytes
    created_at = Column(DateTime, default=lambda: datetime.now(timezone.utc))

    __table_args__ = (
        UniqueConstraint("content_type", "content_id", "chunk_index",
                         name="uq_embedding_content_chunk"),
    )


class ChatSession(Base):
    __tablename__ = "chat_sessions"

    id = Column(String, primary_key=True)  # UUID
    created_at = Column(DateTime, default=lambda: datetime.now(timezone.utc))
    last_active = Column(DateTime, default=lambda: datetime.now(timezone.utc))
    ip_address = Column(String)
    metadata_json = Column(Text)


class ChatMessage(Base):
    __tablename__ = "chat_messages"

    id = Column(Integer, primary_key=True, autoincrement=True)
    session_id = Column(String, nullable=False)
    role = Column(String, nullable=False)  # 'user' or 'assistant'
    content = Column(Text, nullable=False)
    tool_calls_json = Column(Text)
    created_at = Column(DateTime, default=lambda: datetime.now(timezone.utc))


# Indexes
Index("idx_providers_location", Provider.latitude, Provider.longitude)
Index("idx_providers_style", Provider.education_style)
Index("idx_providers_grades", Provider.grade_start, Provider.grade_end)
Index("idx_content_type", ContentPage.content_type)
Index("idx_rsa_chapter", RSASection.chapter_no)
Index("idx_legislation_bill", Legislation.bill_number)
Index("idx_embeddings_type", ContentEmbedding.content_type, ContentEmbedding.content_id)
Index("idx_messages_session", ChatMessage.session_id, ChatMessage.created_at)
Index("idx_sessions_active", ChatSession.last_active)
Index("idx_edstats_type", EducationStatistic.stat_type)
Index("idx_edstats_district", EducationStatistic.district_name)
Index("idx_edstats_school", EducationStatistic.school_name)
Index("idx_edstats_town", EducationStatistic.town)


def init_db():
    """Create all tables."""
    Base.metadata.create_all(engine)


def get_db():
    """Get a database session."""
    db = SessionLocal()
    try:
        yield db
    finally:
        db.close()


def remove_gone(db, model, live_ids, **where) -> int:
    """Delete rows EdOpt.org no longer publishes, so the chatbot stops recommending them.

    A short or empty answer from WordPress must never empty the table, so nothing is
    deleted when more than a tenth of the stored rows (and more than five) would go.
    """
    stored = {row_id for (row_id,) in db.query(model.id).filter_by(**where)}
    gone = stored - set(live_ids)
    if not gone:
        return 0
    if len(gone) > max(5, len(stored) // 10):
        logging.getLogger("models").error(
            f"{model.__tablename__}: {len(gone)} of {len(stored)} rows are missing from WordPress; kept them all"
        )
        return 0
    db.query(model).filter(model.id.in_(gone)).delete(synchronize_session=False)
    return len(gone)
