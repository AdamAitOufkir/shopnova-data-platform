"""Small, explicit migration runner. Add a new numbered SQL file for schema changes."""
import hashlib
from pathlib import Path

import psycopg


def migrate():
    with psycopg.connect("") as conn:
        # Serialize startup/migration attempts; released automatically at commit.
        conn.execute("SELECT pg_advisory_xact_lock(71001)")
        conn.execute("CREATE TABLE IF NOT EXISTS public.schema_migrations (name text PRIMARY KEY, checksum text NOT NULL, applied_at timestamptz NOT NULL DEFAULT now())")
        for path in sorted((Path(__file__).resolve().parent.parent / "sql").glob("[0-9]*.sql")):
            content = path.read_text()
            checksum = hashlib.sha256(content.encode()).hexdigest()
            existing = conn.execute("SELECT checksum FROM public.schema_migrations WHERE name=%s", (path.name,)).fetchone()
            if existing:
                if existing[0] != checksum:
                    raise RuntimeError(f"Applied migration {path.name} changed; restore it and add a new migration")
                continue
            conn.execute(content)
            conn.execute("INSERT INTO public.schema_migrations(name,checksum) VALUES (%s,%s)", (path.name, checksum))
            print(f"Applied {path.name}", flush=True)


if __name__ == "__main__":
    migrate()
