"""
================================================================================
PostgreSQL Service
================================================================================

Author  : Vinay Project
Purpose : Central PostgreSQL Service Layer

Responsibilities
----------------
1. Connection Pool Management
2. Database Initialization
3. Schema Creation
4. Table Creation
5. Index Creation
6. Batch Inserts
7. Cache Management
8. Utility Functions

NOTE:
This file is the ONLY layer allowed to communicate with PostgreSQL.
No other module in the project should execute SQL directly.

Future Services

Bootstrap Service
User Generator
Clickstream Generator
Order Generator
Shipping Generator

All of them must communicate through this service.

================================================================================
"""

from __future__ import annotations

import logging
import random
import threading

from contextlib import contextmanager

from typing import Generator
from typing import Optional
from typing import List
from typing import Dict

import psycopg2

from psycopg2 import pool

from psycopg2.extensions import connection

from psycopg2.extras import execute_values

from configs.settings import (

    POSTGRES_HOST,
    POSTGRES_PORT,
    POSTGRES_DATABASE,
    POSTGRES_USER,
    POSTGRES_PASSWORD,

    POSTGRES_MIN_CONNECTIONS,
    POSTGRES_MAX_CONNECTIONS,

    POSTGRES_SCHEMA,

)

###############################################################################
# LOGGER
###############################################################################

logging.basicConfig(

    level=logging.INFO,

    format="%(asctime)s | %(levelname)s | %(message)s",

)

logger = logging.getLogger(__name__)


###############################################################################
# POSTGRESQL SERVICE
###############################################################################


class PostgreSQLService:

    """
    Production PostgreSQL Service.

    Singleton style service used by

    - Bootstrap Service
    - User Generator
    - Clickstream Generator
    - Order Generator
    - Shipping Generator
    """

    ###########################################################################
    # Constructor
    ###########################################################################

    def __init__(self):

        self.host = POSTGRES_HOST

        self.port = POSTGRES_PORT

        self.database = POSTGRES_DATABASE

        self.user = POSTGRES_USER

        self.password = POSTGRES_PASSWORD

        self.schema = POSTGRES_SCHEMA

        self.min_connections = POSTGRES_MIN_CONNECTIONS

        self.max_connections = POSTGRES_MAX_CONNECTIONS

        self._pool: Optional[
            pool.SimpleConnectionPool
        ] = None

        #######################################################################
        # Runtime Cache
        #######################################################################

        self.user_cache: List[Dict] = []

        self.product_cache: List[Dict] = []

        self._cache_lock = threading.RLock()

        #######################################################################

        self.create_connection_pool()

    ###########################################################################
    # Connection Pool
    ###########################################################################

    def create_connection_pool(self) -> None:

        """
        Creates PostgreSQL Connection Pool.
        """

        if self._pool is not None:

            return

        logger.info(
            "Creating PostgreSQL Connection Pool..."
        )

        self._pool = pool.SimpleConnectionPool(

            minconn=self.min_connections,

            maxconn=self.max_connections,

            host=self.host,

            port=self.port,

            database=self.database,

            user=self.user,

            password=self.password,

        )

        logger.info(
            "Connection Pool Created Successfully."
        )

    ###########################################################################
    # Context Manager
    ###########################################################################

    @contextmanager

    def get_connection(

        self,

    ) -> Generator[connection, None, None]:

        """
        Returns a pooled PostgreSQL connection.
        """

        if self._pool is None:

            self.create_connection_pool()

        conn = self._pool.getconn()

        try:

            yield conn

            conn.commit()

        except Exception:

            conn.rollback()

            raise

        finally:

            self._pool.putconn(conn)

    ###########################################################################
    # Health Check
    ###########################################################################

    def health_check(self) -> bool:

        """
        Verify PostgreSQL connectivity.
        """

        try:

            with self.get_connection() as conn:

                with conn.cursor() as cursor:

                    cursor.execute("SELECT 1;")

                    value = cursor.fetchone()[0]

                    return value == 1

        except Exception as exc:

            logger.exception(exc)

            return False

    ###########################################################################
    # Database Initialization
    ###########################################################################

    def initialize_database(self):

        """
        Initializes the complete PostgreSQL database.

        Order

        Schema

        Tables

        Indexes
        """

        logger.info(
            "Initializing PostgreSQL Database..."
        )

        self.create_schema()

        self.create_tables()

        self.ensure_order_shipping_columns()

        self.create_indexes()

        logger.info(
            "Database Initialization Completed."
        )

    ###########################################################################
    # Schema Creation
    ###########################################################################

    def create_schema(self):

        sql = f"""

        CREATE SCHEMA IF NOT EXISTS
        {self.schema};

        """

        with self.get_connection() as conn:

            with conn.cursor() as cursor:

                cursor.execute(sql)

        logger.info(
            "Schema Verified."
        )

    ###########################################################################
    # Table Creation
    ###########################################################################

    def create_tables(self):

        """
        Creates all required master tables.

        Tables

        - users
        - products
        - orders
        - shipping_events
        """

        sql = f"""

        -----------------------------------------------------------------------
        -- USERS
        -----------------------------------------------------------------------

        CREATE TABLE IF NOT EXISTS {self.schema}.users (

            user_id                 VARCHAR(20) PRIMARY KEY,

            first_name              VARCHAR(100) NOT NULL,

            last_name               VARCHAR(100) NOT NULL,

            email                   VARCHAR(255) UNIQUE NOT NULL,

            country                 VARCHAR(100) NOT NULL,

            account_created_at      TIMESTAMP NOT NULL

        );

        -----------------------------------------------------------------------
        -- PRODUCTS
        -----------------------------------------------------------------------

        CREATE TABLE IF NOT EXISTS {self.schema}.products (

            product_id              VARCHAR(20) PRIMARY KEY,

            product_name            VARCHAR(255) NOT NULL,

            category                VARCHAR(100) NOT NULL,

            subcategory             VARCHAR(100) NOT NULL,

            brand                   VARCHAR(100) NOT NULL,

            price                   NUMERIC(12,2) NOT NULL,

            currency                VARCHAR(10) NOT NULL,

            inventory_quantity      INTEGER NOT NULL,

            product_status          VARCHAR(50) NOT NULL,

            launch_date             DATE NOT NULL

        );

        -----------------------------------------------------------------------
        -- ORDERS
        -----------------------------------------------------------------------

        CREATE TABLE IF NOT EXISTS {self.schema}.orders (

            order_id                VARCHAR(30) PRIMARY KEY,

            user_id                 VARCHAR(20)
                                    REFERENCES {self.schema}.users(user_id),

            session_id              VARCHAR(100),

            product_id              VARCHAR(20)
                                    REFERENCES {self.schema}.products(product_id),

            quantity                INTEGER,

            unit_price              NUMERIC(12,2),

            order_amount            NUMERIC(12,2) NOT NULL,

            payment_method          VARCHAR(50),

            payment_status          VARCHAR(30) NOT NULL,

            order_status            VARCHAR(30),

            created_at              TIMESTAMP NOT NULL

        );

        -----------------------------------------------------------------------
        -- SHIPPING EVENTS
        -----------------------------------------------------------------------

        CREATE TABLE IF NOT EXISTS {self.schema}.shipping_events (

            tracking_id             VARCHAR(30) PRIMARY KEY,

            order_id                VARCHAR(30)
                                    REFERENCES {self.schema}.orders(order_id),

            user_id                 VARCHAR(20)
                                    REFERENCES {self.schema}.users(user_id),

            product_id              VARCHAR(20)
                                    REFERENCES {self.schema}.products(product_id),

            session_id              VARCHAR(100),

            carrier_name            VARCHAR(100) NOT NULL,

            service_type            VARCHAR(100) NOT NULL,

            current_status          VARCHAR(50) NOT NULL,

            status_update_time      TIMESTAMP NOT NULL,

            estimated_delivery      DATE NOT NULL

        );

        -----------------------------------------------------------------------
        -- SAFE UPGRADES FOR EXISTING LOCAL VOLUMES
        -----------------------------------------------------------------------

        ALTER TABLE {self.schema}.orders
        ADD COLUMN IF NOT EXISTS session_id VARCHAR(100);

        ALTER TABLE {self.schema}.orders
        ADD COLUMN IF NOT EXISTS quantity INTEGER;

        ALTER TABLE {self.schema}.orders
        ADD COLUMN IF NOT EXISTS unit_price NUMERIC(12,2);

        ALTER TABLE {self.schema}.orders
        ADD COLUMN IF NOT EXISTS payment_method VARCHAR(50);

        ALTER TABLE {self.schema}.orders
        ADD COLUMN IF NOT EXISTS order_status VARCHAR(30);

        ALTER TABLE {self.schema}.shipping_events
        ADD COLUMN IF NOT EXISTS user_id VARCHAR(20);

        ALTER TABLE {self.schema}.shipping_events
        ADD COLUMN IF NOT EXISTS product_id VARCHAR(20);

        ALTER TABLE {self.schema}.shipping_events
        ADD COLUMN IF NOT EXISTS session_id VARCHAR(100);

        """

        with self.get_connection() as conn:

            with conn.cursor() as cursor:

                cursor.execute(sql)

        logger.info("Tables Verified.")

    ###########################################################################
    # Index Creation
    ###########################################################################

    def create_indexes(self):

        sql = f"""

        -----------------------------------------------------------------------
        -- USERS
        -----------------------------------------------------------------------

        CREATE INDEX IF NOT EXISTS
        idx_users_email
        ON {self.schema}.users(email);

        CREATE INDEX IF NOT EXISTS
        idx_users_country
        ON {self.schema}.users(country);

        -----------------------------------------------------------------------
        -- PRODUCTS
        -----------------------------------------------------------------------

        CREATE INDEX IF NOT EXISTS
        idx_products_category
        ON {self.schema}.products(category);

        CREATE INDEX IF NOT EXISTS
        idx_products_subcategory
        ON {self.schema}.products(subcategory);

        CREATE INDEX IF NOT EXISTS
        idx_products_brand
        ON {self.schema}.products(brand);

        -----------------------------------------------------------------------
        -- ORDERS
        -----------------------------------------------------------------------

        CREATE INDEX IF NOT EXISTS
        idx_orders_user
        ON {self.schema}.orders(user_id);

        CREATE INDEX IF NOT EXISTS
        idx_orders_product
        ON {self.schema}.orders(product_id);

        CREATE INDEX IF NOT EXISTS
        idx_orders_session
        ON {self.schema}.orders(session_id);

        CREATE INDEX IF NOT EXISTS
        idx_orders_created_at
        ON {self.schema}.orders(created_at);

        -----------------------------------------------------------------------
        -- SHIPPING
        -----------------------------------------------------------------------

        CREATE INDEX IF NOT EXISTS
        idx_shipping_order
        ON {self.schema}.shipping_events(order_id);

        CREATE INDEX IF NOT EXISTS
        idx_shipping_user
        ON {self.schema}.shipping_events(user_id);

        CREATE INDEX IF NOT EXISTS
        idx_shipping_product
        ON {self.schema}.shipping_events(product_id);

        CREATE INDEX IF NOT EXISTS
        idx_shipping_session
        ON {self.schema}.shipping_events(session_id);

        CREATE INDEX IF NOT EXISTS
        idx_shipping_status
        ON {self.schema}.shipping_events(current_status);

        """

        with self.get_connection() as conn:

            with conn.cursor() as cursor:

                cursor.execute(sql)

        logger.info("Indexes Verified.")

    ###########################################################################
    # Schema Compatibility Helpers
    ###########################################################################

    def ensure_order_shipping_columns(self) -> None:

        """
        Ensures the orders and shipping_events tables contain the
        columns required by the current order/shipping pipeline.
        This keeps existing databases compatible with newer code.
        """

        sql = f"""

        ALTER TABLE {self.schema}.orders
        ADD COLUMN IF NOT EXISTS session_id VARCHAR(100);

        ALTER TABLE {self.schema}.orders
        ADD COLUMN IF NOT EXISTS quantity INTEGER;

        ALTER TABLE {self.schema}.orders
        ADD COLUMN IF NOT EXISTS unit_price NUMERIC(12,2);

        ALTER TABLE {self.schema}.orders
        ADD COLUMN IF NOT EXISTS payment_method VARCHAR(50);

        ALTER TABLE {self.schema}.orders
        ADD COLUMN IF NOT EXISTS order_status VARCHAR(30);

        ALTER TABLE {self.schema}.shipping_events
        ADD COLUMN IF NOT EXISTS user_id VARCHAR(20);

        ALTER TABLE {self.schema}.shipping_events
        ADD COLUMN IF NOT EXISTS product_id VARCHAR(20);

        ALTER TABLE {self.schema}.shipping_events
        ADD COLUMN IF NOT EXISTS session_id VARCHAR(100);

        """

        with self.get_connection() as conn:

            with conn.cursor() as cursor:

                cursor.execute(sql)

        logger.info(
            "Schema compatibility columns verified for orders/shipping_events."
        )

    ###########################################################################
    # Database Verification
    ###########################################################################

    def verify_tables(self):

        """
        Prints every table inside the configured schema.
        """

        sql = """

        SELECT
            table_name

        FROM information_schema.tables

        WHERE table_schema = %s

        ORDER BY table_name;

        """

        with self.get_connection() as conn:

            with conn.cursor() as cursor:

                cursor.execute(
                    sql,
                    (self.schema,)
                )

                tables = cursor.fetchall()

        logger.info("Database Objects")

        for table in tables:

            logger.info(table[0])

    ###########################################################################
    # Development Utility
    ###########################################################################

    def reset_schema(self):

        """
        Drops the complete schema.

        Development only.
        """

        logger.warning(
            "Dropping Schema %s",
            self.schema
        )

        sql = f"""

        DROP SCHEMA IF EXISTS
        {self.schema}
        CASCADE;

        """

        with self.get_connection() as conn:

            with conn.cursor() as cursor:

                cursor.execute(sql)

        logger.warning(
            "Schema Dropped Successfully."
        )
    ###########################################################################
    # Product Operations
    ###########################################################################

    def insert_products_batch(
        self,
        products: List[Dict]
    ) -> None:

        """
        Bulk insert product catalog.

        Uses execute_values() for maximum performance.

        Safe to execute multiple times because of UPSERT.
        """

        if not products:

            logger.warning(
                "No products supplied."
            )
            return

        logger.info(
            "Inserting %d products...",
            len(products)
        )

        sql = f"""

        INSERT INTO {self.schema}.products (

            product_id,

            product_name,

            category,

            subcategory,

            brand,

            price,

            currency,

            inventory_quantity,

            product_status,

            launch_date

        )

        VALUES %s

        ON CONFLICT(product_id)

        DO UPDATE SET

            product_name = EXCLUDED.product_name,

            category = EXCLUDED.category,

            subcategory = EXCLUDED.subcategory,

            brand = EXCLUDED.brand,

            price = EXCLUDED.price,

            currency = EXCLUDED.currency,

            inventory_quantity = EXCLUDED.inventory_quantity,

            product_status = EXCLUDED.product_status,

            launch_date = EXCLUDED.launch_date;

        """

        values = [

            (

                product["product_id"],

                product["product_name"],

                product["category"],

                product["subcategory"],

                product["brand"],

                product["price"],

                product["currency"],

                product["inventory_quantity"],

                product["product_status"],

                product["launch_date"]

            )

            for product in products

        ]

        with self.get_connection() as conn:

            with conn.cursor() as cursor:

                execute_values(

                    cursor,

                    sql,

                    values,

                    page_size=100

                )

        logger.info(
            "%d products inserted successfully.",
            len(products)
        )

    ###########################################################################

    def load_product_cache(self):

        """
        Loads the complete product catalog
        into memory.

        Used by

        Clickstream Generator

        Order Generator

        Recommendation Engine
        """

        logger.info(
            "Loading Product Cache..."
        )

        sql = f"""

        SELECT

            product_id,

            product_name,

            category,

            subcategory,

            brand,

            price,

            currency,

            inventory_quantity,

            product_status,

            launch_date

        FROM {self.schema}.products

        ORDER BY product_id;

        """

        with self.get_connection() as conn:

            with conn.cursor() as cursor:

                cursor.execute(sql)

                rows = cursor.fetchall()

        product_cache = [

            {

                "product_id": row[0],

                "product_name": row[1],

                "category": row[2],

                "subcategory": row[3],

                "brand": row[4],

                "price": float(row[5]),

                "currency": row[6],

                "inventory_quantity": row[7],

                "product_status": row[8],

                "launch_date": row[9]

            }

            for row in rows

        ]

        with self._cache_lock:

            self.product_cache = product_cache

        logger.info(

            "Product Cache Loaded (%d Products).",

            len(self.product_cache)

        )

    ###########################################################################

    def get_all_products(self) -> List[Dict]:

        """
        Returns the in-memory product cache.
        """

        with self._cache_lock:

            return list(self.product_cache)

    ###########################################################################

    def get_random_product(self) -> Dict:

        """
        Returns one random product.

        Used by Clickstream Generator.
        """

        if not self.product_cache:

            self.load_product_cache()

        with self._cache_lock:

            if not self.product_cache:

                raise RuntimeError(
                    "Product cache is empty. Run master bootstrap first."
                )

            return random.choice(
                self.product_cache
            )

    ###########################################################################

    ###############################################################################

    def products_exist(self) -> bool:
        """
          Returns True if the products table already
          contains data.
        """

        sql = f"""

        SELECT EXISTS(

          SELECT 1

          FROM {self.schema}.products

          LIMIT 1
 
       );

      """

        with self.get_connection() as conn:

            with conn.cursor() as cursor:

                cursor.execute(sql)

                return cursor.fetchone()[0]

    def product_exists(
        self,
        product_id: str
    ) -> bool:

        sql = f"""

        SELECT EXISTS(

            SELECT 1

            FROM {self.schema}.products

            WHERE product_id = %s

        );

        """

        with self.get_connection() as conn:

            with conn.cursor() as cursor:

                cursor.execute(

                    sql,

                    (product_id,)

                )

                return cursor.fetchone()[0]

    ###########################################################################
    # User Operations
    ###########################################################################

    def insert_users_batch(
        self,
        users: List[Dict]
    ) -> None:

        """
        Bulk inserts users using execute_values().
        Safe to execute multiple times because of UPSERT.
        """

        if not users:

            logger.warning("No users supplied.")
            return

        logger.info(
            "Inserting %d users...",
            len(users)
        )

        sql = f"""

        INSERT INTO {self.schema}.users (

            user_id,

            first_name,

            last_name,

            email,

            country,

            account_created_at

        )

        VALUES %s

        ON CONFLICT(user_id)

        DO UPDATE SET

            first_name = EXCLUDED.first_name,

            last_name = EXCLUDED.last_name,

            email = EXCLUDED.email,

            country = EXCLUDED.country,

            account_created_at = EXCLUDED.account_created_at;

        """

        values = [

            (

                user["user_id"],

                user["first_name"],

                user["last_name"],

                user["email"],

                user["country"],

                user["account_created_at"]

            )

            for user in users

        ]

        with self.get_connection() as conn:

            with conn.cursor() as cursor:

                execute_values(

                    cursor,

                    sql,

                    values,

                    page_size=100

                )

        logger.info(
            "%d users inserted successfully.",
            len(users)
        )

    ###########################################################################

    def load_user_cache(self):

        """
        Loads every user into memory.
        """

        logger.info("Loading User Cache...")

        sql = f"""

        SELECT

            user_id,

            first_name,

            last_name,

            email,

            country,

            account_created_at

        FROM {self.schema}.users

        ORDER BY user_id;

        """

        with self.get_connection() as conn:

            with conn.cursor() as cursor:

                cursor.execute(sql)

                rows = cursor.fetchall()

        user_cache = [

            {

                "user_id": row[0],

                "first_name": row[1],

                "last_name": row[2],

                "email": row[3],

                "country": row[4],

                "account_created_at": row[5]

            }

            for row in rows

        ]

        with self._cache_lock:

            self.user_cache = user_cache

        logger.info(

            "User Cache Loaded (%d Users).",

            len(self.user_cache)

        )

    ###########################################################################

    def get_all_users(self):

        with self._cache_lock:

            return list(self.user_cache)

    ###########################################################################

    def set_user_cache(
        self,
        users: List[Dict]
    ) -> None:

        """
        Replaces the runtime user cache with a committed user batch.
        """

        with self._cache_lock:

            self.user_cache = list(users)

        logger.info(
            "User Cache Refreshed From Batch (%d Users).",
            len(self.user_cache)
        )

    ###########################################################################

    def get_random_user(self):

        if not self.user_cache:

            self.load_user_cache()

        with self._cache_lock:

            if not self.user_cache:

                raise RuntimeError(
                    "User cache is empty. Generate users before sessions."
                )

            return random.choice(self.user_cache)

    ###########################################################################

    def user_exists(
        self,
        user_id: str
    ) -> bool:

        sql = f"""

        SELECT EXISTS(

            SELECT 1

            FROM {self.schema}.users

            WHERE user_id = %s

        );

        """

        with self.get_connection() as conn:

            with conn.cursor() as cursor:

                cursor.execute(sql, (user_id,))

                return cursor.fetchone()[0]

    ###########################################################################
    # Order Operations
    ###########################################################################

    def insert_order(
        self,
        order: Dict
    ) -> None:

        """
        Inserts one order generated from a Purchase Click event.
        """

        self.ensure_order_shipping_columns()

        logger.info(
            "Inserting order into PostgreSQL: %s",
            order["order_id"]
        )

        sql = f"""

        INSERT INTO {self.schema}.orders (

            order_id,

            user_id,

            session_id,

            product_id,

            quantity,

            unit_price,

            order_amount,

            payment_method,

            payment_status,

            order_status,

            created_at

        )

        VALUES %s

        ON CONFLICT(order_id)

        DO UPDATE SET

            user_id = EXCLUDED.user_id,

            session_id = EXCLUDED.session_id,

            product_id = EXCLUDED.product_id,

            quantity = EXCLUDED.quantity,

            unit_price = EXCLUDED.unit_price,

            order_amount = EXCLUDED.order_amount,

            payment_method = EXCLUDED.payment_method,

            payment_status = EXCLUDED.payment_status,

            order_status = EXCLUDED.order_status,

            created_at = EXCLUDED.created_at;

        """

        values = [

            (

                order["order_id"],

                order["user_id"],

                order["session_id"],

                order["product_id"],

                order["quantity"],

                order["unit_price"],

                order["order_amount"],

                order["payment_method"],

                order["payment_status"],

                order["order_status"],

                order["created_at"]

            )

        ]

        with self.get_connection() as conn:

            with conn.cursor() as cursor:

                execute_values(

                    cursor,

                    sql,

                    values

                )

        logger.info(
            "Order Inserted : %s",
            order["order_id"]
        )

    ###########################################################################
    # Shipping Operations
    ###########################################################################

    def insert_shipping_event(
        self,
        shipping_event: Dict
    ) -> None:

        """
        Inserts one shipping event generated from a committed order.
        """

        self.ensure_order_shipping_columns()

        logger.info(
            "Inserting shipping event into PostgreSQL: %s",
            shipping_event["tracking_id"]
        )

        carrier_details = shipping_event[
            "carrier_details"
        ]

        fulfillment = shipping_event[
            "fulfillment"
        ]

        sql = f"""

        INSERT INTO {self.schema}.shipping_events (

            tracking_id,

            order_id,

            user_id,

            product_id,

            session_id,

            carrier_name,

            service_type,

            current_status,

            status_update_time,

            estimated_delivery

        )

        VALUES %s

        ON CONFLICT(tracking_id)

        DO UPDATE SET

            order_id = EXCLUDED.order_id,

            user_id = EXCLUDED.user_id,

            product_id = EXCLUDED.product_id,

            session_id = EXCLUDED.session_id,

            carrier_name = EXCLUDED.carrier_name,

            service_type = EXCLUDED.service_type,

            current_status = EXCLUDED.current_status,

            status_update_time = EXCLUDED.status_update_time,

            estimated_delivery = EXCLUDED.estimated_delivery;

        """

        values = [

            (

                shipping_event["tracking_id"],

                shipping_event["order_id"],

                shipping_event["user_id"],

                shipping_event["product_id"],

                shipping_event["session_id"],

                carrier_details["carrier_name"],

                carrier_details["service_type"],

                fulfillment["current_status"],

                fulfillment["status_update_time"],

                fulfillment["estimated_delivery"]

            )

        ]

        with self.get_connection() as conn:

            with conn.cursor() as cursor:

                execute_values(

                    cursor,

                    sql,

                    values

                )

        logger.info(
            "Shipping Event Inserted : %s",
            shipping_event["tracking_id"]
        )

    ###########################################################################
    # Restart-safe Helpers
    ###########################################################################

    def get_last_user_id(self) -> int:

        """
        Returns the NEXT numeric user id.

        Example

        usr_000250

        returns

        251
        """

        sql = f"""

        SELECT MAX(user_id)

        FROM {self.schema}.users;

        """

        with self.get_connection() as conn:

            with conn.cursor() as cursor:

                cursor.execute(sql)

                result = cursor.fetchone()[0]

        if result is None:

            return 1

        return int(result.split("_")[1]) + 1

    ###########################################################################

    def get_last_order_id(self):

        sql = f"""

        SELECT MAX(order_id)

        FROM {self.schema}.orders;

        """

        with self.get_connection() as conn:

            with conn.cursor() as cursor:

                cursor.execute(sql)

                return cursor.fetchone()[0]

    ###########################################################################
    # Development Helpers
    ###########################################################################

    def truncate_users(self):

        with self.get_connection() as conn:

            with conn.cursor() as cursor:

                cursor.execute(

                    f"TRUNCATE TABLE {self.schema}.users CASCADE;"

                )

        with self._cache_lock:

            self.user_cache.clear()

    ###########################################################################

    def truncate_products(self):

        with self.get_connection() as conn:

            with conn.cursor() as cursor:
                cursor.execute(

                    f"TRUNCATE TABLE {self.schema}.products CASCADE;"

                )

        with self._cache_lock:

            self.product_cache.clear()

    ###########################################################################
    # Shutdown
    ###########################################################################

    def close(self):

        if self._pool:

            logger.info(

                "Closing PostgreSQL Connection Pool..."

            )

            self._pool.closeall()

            logger.info(

                "Connection Pool Closed."

            )


###############################################################################
# Singleton Instance
###############################################################################

postgres_service = PostgreSQLService()


###############################################################################
# Main
###############################################################################

if __name__ == "__main__":

    postgres_service.initialize_database()

    postgres_service.verify_tables()

    postgres_service.load_product_cache()

    postgres_service.load_user_cache()

    if postgres_service.health_check():

        print()

        print("=" * 80)

        print("POSTGRESQL SERVICE READY")

        print("=" * 80)

        print()

    else:

        print()

        print("=" * 80)

        print("POSTGRESQL HEALTH CHECK FAILED")

        print("=" * 80)

        print()

    postgres_service.close()
