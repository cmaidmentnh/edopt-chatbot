import os
import sys
import tempfile

# Before any app import: a throwaway database, and no real credentials.
os.environ["DATABASE_PATH"] = os.path.join(tempfile.mkdtemp(), "test.db")
for name in ("GENCOURT_HOST", "GENCOURT_USER", "GENCOURT_PASS", "ANTHROPIC_API_KEY"):
    os.environ[name] = ""
sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))

import pytest

import models


@pytest.fixture
def db():
    models.Base.metadata.drop_all(models.engine)
    models.init_db()
    session = models.SessionLocal()
    yield session
    session.close()
