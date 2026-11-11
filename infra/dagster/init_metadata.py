"""Explicitly approved, idempotent Dagster-only DB/role initialization.

PLAN by default. Run --execute only after owner authorizes the displayed DDL.
Existing database/role attributes are verified, never reset or reassigned.
"""

import argparse
import os
import re

import psycopg2
from psycopg2 import sql


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--execute", action="store_true")
    args = parser.parse_args()
    user = os.getenv("DAGSTER_DB_USER", "dagster_m1")
    database = os.getenv("DAGSTER_DB_NAME", "dagster_metadata")
    if any(not re.fullmatch(r"dagster_[a-z0-9_]+", v) for v in (user, database)):
        raise ValueError("setup targets must be isolated dagster_* identifiers")
    print(f"TARGET existing postgres service / database {database} / role {user}")
    print(
        f"CREATE ROLE {user} LOGIN NOSUPERUSER NOCREATEDB NOCREATEROLE PASSWORD <env>;"
    )
    print(f"CREATE DATABASE {database} OWNER {user};")
    if not args.execute:
        print("PLAN ONLY: no connection or DDL")
        return
    password = os.environ["DAGSTER_DB_PASSWORD"]
    if not password:
        raise ValueError("DAGSTER_DB_PASSWORD must be configured")
    connection = psycopg2.connect(
        host="postgres",
        dbname="postgres",
        user=os.environ["ICEBERG_DB_USER"],
        password=os.environ["ICEBERG_DB_PASSWORD"],
    )
    connection.autocommit = True
    try:
        with connection.cursor() as cursor:
            cursor.execute(
                "SELECT rolsuper, rolcreatedb, rolcreaterole, rolcanlogin "
                "FROM pg_roles WHERE rolname=%s",
                (user,),
            )
            role = cursor.fetchone()
            if role and role != (False, False, False, True):
                raise ValueError("existing role privileges conflict; no changes made")
            cursor.execute(
                "SELECT pg_get_userbyid(datdba) FROM pg_database WHERE datname=%s",
                (database,),
            )
            owner = cursor.fetchone()
            if owner and owner[0] != user:
                raise ValueError("existing database owner mismatch; no changes made")
            if not role:
                cursor.execute(
                    sql.SQL(
                        "CREATE ROLE {} LOGIN NOSUPERUSER NOCREATEDB "
                        "NOCREATEROLE PASSWORD {}"
                    ).format(sql.Identifier(user), sql.Literal(password))
                )
            if not owner:
                cursor.execute(
                    sql.SQL("CREATE DATABASE {} OWNER {}").format(
                        sql.Identifier(database), sql.Identifier(user)
                    )
                )
        print("Dagster-only database/role ready; catalog untouched")
    finally:
        connection.close()


if __name__ == "__main__":
    main()
