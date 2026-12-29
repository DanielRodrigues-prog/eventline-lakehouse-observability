"""Run the curated read-only analytical SQL against a generated demo database."""
import argparse
from pathlib import Path
import sqlite3

def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("db", nargs="?", default="workspace/lakehouse.sqlite")
    args = parser.parse_args()
    sql = (Path(__file__).resolve().parents[1] / "sql" / "analytics.sql").read_text()
    # Each checked-in query is one SELECT, comments are removed before splitting.
    statements = "\n".join(line for line in sql.splitlines() if not line.lstrip().startswith("--")).split(";")
    uri = Path(args.db).resolve().as_uri() + "?mode=ro"
    with sqlite3.connect(uri, uri=True) as conn:
        for index, statement in enumerate(s for s in statements if s.strip()):
            cursor = conn.execute(statement)
            print(f"\nQuery {index+1}")
            print(" | ".join(d[0] for d in cursor.description))
            for row in cursor:
                print(" | ".join(str(v) for v in row))

if __name__ == "__main__":
    main()
