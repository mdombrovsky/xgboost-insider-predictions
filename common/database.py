from contextlib import contextmanager

from psycopg2 import sql
from sqlalchemy import create_engine
from sqlalchemy.orm import scoped_session
from sqlalchemy.orm import sessionmaker

DATABASE_URL = "postgresql+psycopg2:///p680"


class Database:
    def __init__(self):
        self.engine = create_engine(
            DATABASE_URL,
            echo=False,
            future=True,
            pool_pre_ping=True,
            pool_recycle=3600,
        )
        self.session_factory = scoped_session(sessionmaker(bind=self.engine))

    @contextmanager
    def session_scope(self):
        session = self.session_factory()
        try:
            yield session
            session.commit()
        except Exception:
            session.rollback()
            raise
        finally:
            session.close()

    def replace_table_from_csv(self, table, columns, file_path):
        """Replace a table from a CSV without loading the file into memory.

        PostgreSQL runs the removal and bulk load in one transaction, so a
        failed load restores the table's previous contents.
        """
        if table.schema:
            table_identifier = sql.Identifier(table.schema, table.name)
        else:
            table_identifier = sql.Identifier(table.name)
        column_identifiers = sql.SQL(", ").join(
            sql.Identifier(column) for column in columns
        )
        truncate_statement = sql.SQL("TRUNCATE TABLE {}").format(table_identifier)
        copy_statement = sql.SQL(
            "COPY {} ({}) FROM STDIN WITH (FORMAT CSV, HEADER TRUE)"
        ).format(table_identifier, column_identifiers)

        with self.session_scope() as session:
            driver_connection = session.connection().connection.driver_connection
            with driver_connection.cursor() as cursor:
                cursor.execute(truncate_statement)
                with file_path.open(newline="", encoding="utf-8") as csv_file:
                    cursor.copy_expert(copy_statement.as_string(cursor), csv_file)

    def close(self):
        self.session_factory.remove()
        self.engine.dispose()
