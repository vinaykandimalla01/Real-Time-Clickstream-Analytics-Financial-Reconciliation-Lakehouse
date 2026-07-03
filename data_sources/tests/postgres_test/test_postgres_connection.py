"""
Test Suite for PostgreSQLService (Milestone 1)

This script validates:

1. PostgreSQL connection
2. Connection pool
3. Health check
4. Database initialization
5. Schema existence
6. Table existence
7. Index existence
"""

from data_sources.postgres_setup.postgres_main.postgres_service import postgres_service


def print_header(title: str):
    print("\n" + "=" * 70)
    print(title)
    print("=" * 70)


def main():

    # --------------------------------------------------------
    # Test 1 - Import
    # --------------------------------------------------------
    print_header("TEST 1 : IMPORT")

    print("✅ PostgreSQLService imported successfully.")

    # --------------------------------------------------------
    # Test 2 - Connection Pool
    # --------------------------------------------------------
    print_header("TEST 2 : CONNECTION POOL")

    if postgres_service._pool:
        print("✅ Connection pool created.")
    else:
        print("❌ Connection pool not created.")

    # --------------------------------------------------------
    # Test 3 - Health Check
    # --------------------------------------------------------
    print_header("TEST 3 : HEALTH CHECK")

    if postgres_service.health_check():
        print("✅ PostgreSQL connection successful.")
    else:
        print("❌ PostgreSQL connection failed.")
        return

    # --------------------------------------------------------
    # Test 4 - Initialize Database
    # --------------------------------------------------------
    print_header("TEST 4 : DATABASE INITIALIZATION")

    postgres_service.initialize_database()

    print("✅ Database initialized.")

    # --------------------------------------------------------
    # Test 5 - Verify Schema
    # --------------------------------------------------------
    print_header("TEST 5 : VERIFY SCHEMA")

    with postgres_service.get_connection() as conn:

        with conn.cursor() as cur:

            cur.execute(
                """
                SELECT schema_name
                FROM information_schema.schemata
                WHERE schema_name='master_data';
                """
            )

            result = cur.fetchone()

            if result:
                print("✅ Schema master_data exists.")
            else:
                print("❌ Schema not found.")

    # --------------------------------------------------------
    # Test 6 - Verify Tables
    # --------------------------------------------------------
    print_header("TEST 6 : VERIFY TABLES")

    expected_tables = [
        "users",
        "products",
        "orders",
        "shipping_events",
    ]

    with postgres_service.get_connection() as conn:

        with conn.cursor() as cur:

            cur.execute(
                """
                SELECT table_name
                FROM information_schema.tables
                WHERE table_schema='master_data';
                """
            )

            tables = {row[0] for row in cur.fetchall()}

            for table in expected_tables:

                if table in tables:
                    print(f"✅ {table}")
                else:
                    print(f"❌ {table}")

    # --------------------------------------------------------
    # Test 7 - Verify Indexes
    # --------------------------------------------------------
    print_header("TEST 7 : VERIFY INDEXES")

    with postgres_service.get_connection() as conn:

        with conn.cursor() as cur:

            cur.execute(
                """
                SELECT indexname
                FROM pg_indexes
                WHERE schemaname='master_data';
                """
            )

            indexes = [row[0] for row in cur.fetchall()]

            for index in indexes:
                print(f"✅ {index}")

    # --------------------------------------------------------
    # Test 8 - Verify Row Counts
    # --------------------------------------------------------
    print_header("TEST 8 : VERIFY ROW COUNTS")

    with postgres_service.get_connection() as conn:

        with conn.cursor() as cur:

            for table in expected_tables:

                cur.execute(
                    f"""
                    SELECT COUNT(*)
                    FROM master_data.{table};
                    """
                )

                count = cur.fetchone()[0]

                print(f"{table:<20} : {count}")

    print_header("ALL TESTS COMPLETED")


if __name__ == "__main__":
    main()