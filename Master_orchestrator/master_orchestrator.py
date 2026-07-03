"""
===============================================================================
MASTER ORCHESTRATOR

One-Time Bootstrap Container

Responsibilities

1. Verify PostgreSQL
2. Initialize Database
3. Generate Product Catalog
4. Insert Products
5. Load Product Cache
6. Exit Successfully

===============================================================================
"""

from __future__ import annotations

import logging

from data_sources.postgres_setup.postgres_main.postgres_service import postgres_service
from master_data.products_generator import generate_products


###############################################################################
# LOGGER
###############################################################################

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s | %(levelname)s | %(message)s"
)

logger = logging.getLogger("master-bootstrap")


###############################################################################
# MASTER BOOTSTRAP
###############################################################################

class MasterOrchestrator:
    """
    One-time bootstrap service.

    This container prepares PostgreSQL for the entire platform
    and then exits successfully.
    """

    ###########################################################################
    # INITIALIZATION
    ###########################################################################

    def initialize(self):

        logger.info("=" * 80)
        logger.info("INITIALIZING PLATFORM")
        logger.info("=" * 80)

        if not postgres_service.health_check():

            raise RuntimeError(
                "Unable to connect to PostgreSQL."
            )

        postgres_service.initialize_database()

        postgres_service.verify_tables()

        logger.info("Database Ready.")

    ###########################################################################
    # PRODUCT BOOTSTRAP
    ###########################################################################

    def bootstrap(self):

        logger.info("=" * 80)
        logger.info("BOOTSTRAPPING PRODUCT CATALOG")
        logger.info("=" * 80)

        if postgres_service.products_exist():

            logger.info(
                "Product catalog already exists. Skipping generation."
            )

        else:

            logger.info(
                "Generating Product Catalog..."
            )

            products = generate_products()

            postgres_service.insert_products_batch(products)

        postgres_service.load_product_cache()

        logger.info(
            "Products Loaded : %d",
            len(postgres_service.product_cache)
        )

    ###########################################################################
    # SHUTDOWN
    ###########################################################################

    def shutdown(self):

        logger.info("=" * 80)
        logger.info("BOOTSTRAP COMPLETED")
        logger.info("=" * 80)

        postgres_service.close()

        logger.info("Bootstrap Container Exiting.")

    ###########################################################################
    # RUN
    ###########################################################################

    def run(self):

        try:

            self.initialize()

            self.bootstrap()

        finally:

            self.shutdown()


###############################################################################
# MAIN
###############################################################################

def main():

    MasterOrchestrator().run()


if __name__ == "__main__":

    main()
