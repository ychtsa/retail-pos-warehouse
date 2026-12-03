import os
from uuid import uuid4

import pytest
from psycopg.conninfo import make_conninfo

from retail.pipeline import connect, initialize


@pytest.fixture
def dsn():
    base = os.environ["TEST_DSN"]
    namespace = "test_" + uuid4().hex
    with connect(base) as admin:
        admin.execute(f"CREATE SCHEMA {namespace}")
        isolated = make_conninfo(base, options=f"-csearch_path={namespace}")
        try:
            with connect(isolated) as conn:
                initialize(conn)
            yield isolated
        finally:
            admin.execute(f"DROP SCHEMA {namespace} CASCADE")
