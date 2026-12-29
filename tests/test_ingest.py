import pytest

import ingest
from models import ContentEmbedding

VEC = b"\0" * 384 * 4


def records(per_type=4, tag="new"):
    return [(t, i, 0, tag) for t in ingest.REQUIRED_EMBEDDING_TYPES for i in range(per_type)]


def stored(db):
    db.expire_all()
    return sorted(e.text_chunk for e in db.query(ContentEmbedding))


@pytest.fixture
def old(db):
    ingest.replace_embeddings(db, records(tag="old"), [VEC] * 28)
    return ["old"] * 28


def test_replaces_whole_set(db, old):
    ingest.replace_embeddings(db, records(), [VEC] * 28)
    assert stored(db) == ["new"] * 28


@pytest.mark.parametrize("recs,vecs", [
    (records(), [VEC] * 27),                                   # one missing
    (records(), [VEC] * 27 + [b"short"]),                      # wrong size
    (records(1), [VEC] * 7),                                   # shrank by more than half
    (records()[4:], [VEC] * 24),                               # a whole type missing
    (records() + [("rsa", 0, 0, "dup")], [VEC] * 29),          # fails inside the transaction
])
def test_bad_set_keeps_old(db, old, recs, vecs):
    with pytest.raises(Exception):
        ingest.replace_embeddings(db, recs, vecs)
    assert stored(db) == old


def test_model_failure_keeps_old(db, old, monkeypatch):
    """What happened on 27 Dec 2026: the model could not load."""
    def boom(_):
        raise OSError("PermissionError at /nonexistent")
    monkeypatch.setattr(ingest, "generate_batch_embeddings", boom)
    with pytest.raises(OSError):
        ingest.generate_all_embeddings(db)
    assert stored(db) == old


def test_main_stops_before_writing_if_model_cannot_load(db, monkeypatch):
    def boom():
        raise OSError("no cache")
    monkeypatch.setattr(ingest, "get_model", boom)
    monkeypatch.setattr(ingest, "ingest_wordpress", lambda db: pytest.fail("wrote first"))
    with pytest.raises(SystemExit):
        ingest.main()
