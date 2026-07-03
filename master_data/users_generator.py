"""
===============================================================================
users_generator.py

Production Grade Users Generator

Flow

Generate Users
        ↓
Validate Users
        ↓
Return list[dict]
        ↓
PostgreSQL Service inserts batch

No CSV files
No JSON files
No Local Storage

===============================================================================
"""

from __future__ import annotations

import logging
import threading
import time
import random

from datetime import datetime
from datetime import timedelta

from typing import Dict
from typing import List

from configs.settings import (

    USER_BATCH_SIZE,
    USER_GENERATOR_SEED,
    USER_EMAIL_DOMAIN,
    USER_ACCOUNT_START_DATE,
    DEFAULT_COUNTRIES,
    USER_GENERATOR_SERVICE_NAME,
    USER_GENERATION_INTERVAL

)

from data_sources.postgres_setup.postgres_main.postgres_service import postgres_service

from data_sources.runners.kafka_events_runner import (
    run_event_stream,
)

from data_sources.producer.kafka_producer import (
    close_producers,
)


###############################################################################
# LOGGER
###############################################################################

logging.basicConfig(

    level=logging.INFO,

    format="%(asctime)s | %(levelname)s | %(message)s"

)

logger = logging.getLogger(USER_GENERATOR_SERVICE_NAME)


###############################################################################
# RANDOM SEED
###############################################################################

random.seed(USER_GENERATOR_SEED)


###############################################################################
# MASTER DATA
###############################################################################

FIRST_NAMES = [

    "Aarav",
    "Vivaan",
    "Aditya",
    "Arjun",
    "Krishna",
    "Rahul",
    "Priya",
    "Ananya",
    "Aisha",
    "Neha",

    "John",
    "James",
    "Michael",
    "David",
    "Robert",
    "William",
    "Daniel",
    "Emma",
    "Olivia",
    "Sophia",

    "Liam",
    "Noah",
    "Mason",
    "Lucas",
    "Ethan",
    "Charlotte",
    "Amelia",
    "Mia",
    "Harper",
    "Evelyn",

    "Benjamin",
    "Henry",
    "Jack",
    "Leo",
    "Samuel",
    "Grace",
    "Ella",
    "Lily",
    "Chloe",
    "Zoe",

    "Akira",
    "Yuki",
    "Haruto",
    "Sakura",
    "Ren",
    "Mei",
    "Wei",
    "Jun",
    "Chen",
    "Lin",

    "Carlos",
    "Mateo",
    "Diego",
    "Sofia",
    "Isabella",
    "Valentina",
    "Camila",
    "Maria",
    "Jose",
    "Luis",

]

LAST_NAMES = [

    "Sharma",
    "Verma",
    "Patel",
    "Reddy",
    "Gupta",
    "Singh",
    "Kumar",

    "Johnson",
    "Smith",
    "Brown",
    "Jones",
    "Williams",
    "Miller",
    "Davis",
    "Wilson",
    "Taylor",

    "Anderson",
    "Thomas",
    "Jackson",
    "White",
    "Martin",
    "Thompson",
    "Moore",
    "Clark",
    "Lewis",

    "Lee",
    "Walker",
    "Hall",
    "Allen",
    "Young",
    "King",
    "Wright",
    "Scott",
    "Green",
    "Baker",

    "Adams",
    "Nelson",
    "Hill",
    "Campbell",
    "Mitchell",

    "Garcia",
    "Martinez",
    "Rodriguez",
    "Lopez",
    "Gonzalez",
    "Perez",
    "Sanchez",
    "Torres",
    "Flores",
    "Rivera",

]


###############################################################################
# USER GENERATION SERVICE
###############################################################################

class UserGenerationService:

    """
    Production User Generation Service.

    Responsibilities

    1. Read last user id from PostgreSQL
    2. Generate user batches
    3. Validate users
    4. Return list[dict]

    PostgreSQL insertion is handled by postgres_service.
    """

    def __init__(self):

        logger.info(
            "Initializing User Generation Service..."
        )

        self.batch_size = USER_BATCH_SIZE

        self.next_user_id = postgres_service.get_last_user_id()

        self.account_start_date = datetime.strptime(
            USER_ACCOUNT_START_DATE,
            "%Y-%m-%d"
        )
        self.threads = []
 
        self.shutdown_event = threading.Event()

        logger.info(
            "Starting User ID : usr_%06d",
            self.next_user_id
        )
      
    ###########################################################################
    # Helpers
    ###########################################################################

    def random_account_created(self):

        end = datetime.utcnow()

        delta = end - self.account_start_date

        return self.account_start_date + timedelta(

            seconds=random.randint(

                0,

                int(delta.total_seconds())

            )

        )

    ###########################################################################
    # Batch Generation
    ###########################################################################

    def generate_batch(self) -> List[Dict]:

        logger.info(

            "Generating %d users...",

            self.batch_size

        )

        users = []

        used_names = set()

        while len(users) < self.batch_size:

            first_name = random.choice(FIRST_NAMES)

            last_name = random.choice(LAST_NAMES)

            if (first_name, last_name) in used_names:

                continue

            used_names.add(

                (first_name, last_name)

            )

            user_id = (

                f"usr_{self.next_user_id:06d}"

            )

            email = (

                f"{first_name.lower()}."

                f"{last_name.lower()}."

                f"{self.next_user_id}"

                f"@{USER_EMAIL_DOMAIN}"

            )

            users.append(

                {

                    "user_id": user_id,

                    "first_name": first_name,

                    "last_name": last_name,

                    "email": email,

                    "country": random.choice(

                        DEFAULT_COUNTRIES

                    ),

                    "account_created_at":

                        self.random_account_created().strftime(

                            "%Y-%m-%d %H:%M:%S"

                        ),

                }

            )

            self.next_user_id += 1

        self.validate_batch(users)

        logger.info(

            "Successfully generated %d users.",

            len(users)

        )

        return users

    ###########################################################################
    # Validation
    ###########################################################################

    def validate_batch(

        self,

        users: List[Dict]

    ) -> None:

        """
        Validate generated users before sending them
        to PostgreSQL.
        """

        logger.info(

            "Validating user batch..."

        )

        if not users:

            raise ValueError(

                "Generated batch is empty."

            )

        #######################################################################
        # Duplicate User IDs
        #######################################################################

        user_ids = [

            user["user_id"]

            for user in users

        ]

        if len(user_ids) != len(set(user_ids)):

            raise ValueError(

                "Duplicate user_id values detected."

            )

        #######################################################################
        # Duplicate Emails
        #######################################################################

        emails = [

            user["email"]

            for user in users

        ]

        if len(emails) != len(set(emails)):

            raise ValueError(

                "Duplicate email addresses detected."

            )

        #######################################################################
        # Required Columns
        #######################################################################

        required_columns = {

            "user_id",

            "first_name",

            "last_name",

            "email",

            "country",

            "account_created_at",

        }

        for user in users:

            missing_columns = (

                required_columns -

                set(user.keys())

            )

            if missing_columns:

                raise ValueError(

                    f"Missing columns: {missing_columns}"

                )

        logger.info(

            "User validation completed successfully."

        )

    ###########################################################################
    # Counter Management
    ###########################################################################

    def reset_counter(self):

        """
        Resets the internal counter by reading
        the last generated user from PostgreSQL.
        """

        self.next_user_id = (

            postgres_service.get_last_user_id()

        )

        logger.info(

            "User counter reset."

        )

        ###########################################################################
    # USER GENERATION LOOP
    ###########################################################################

    def user_generation_loop(self):
        """
        Continuous User Generation Loop.

        Flow

        Generate Users
              ↓
        Insert into PostgreSQL
              ↓
        Refresh User Cache From Inserted Batch
              ↓
        Wait
              ↓
        Generate Clickstream, Orders, Shipping
              ↓
        Repeat Forever
        """

        logger.info("User Generation Loop Started.")

        while not self.shutdown_event.is_set():

            ####################################################################
            # Generate Users
            ####################################################################

            users = self.generate_batch()

            ####################################################################
            # Insert into PostgreSQL
            ####################################################################

            postgres_service.insert_users_batch(users)

            ####################################################################
            # Refresh User Cache From Committed Batch
            ####################################################################

            postgres_service.set_user_cache(users)

            ####################################################################
            # Statistics
            ####################################################################

            logger.info(
                "Current Cached Users : %d",
                len(postgres_service.user_cache)
            )

            ####################################################################
            # Wait before generating clickstreams from committed users
            ####################################################################

            logger.info(
                "Waiting %d seconds before clickstream generation...",
                USER_GENERATION_INTERVAL
            )

            if self.shutdown_event.wait(
                USER_GENERATION_INTERVAL
            ):

                break

            ####################################################################
            # Generate Clickstream, Orders, Shipping
            ####################################################################

            run_event_stream(

                shutdown_event=self.shutdown_event,

                total_sessions=len(users),

                write_generated_orders=True,

                close_on_exit=False

            )

        logger.info("User Generation Loop Stopped.")
        ###########################################################################
    # START RUNTIME SERVICES
    ###########################################################################

    def start_runtime_services(self):

        logger.info("=" * 80)
        logger.info("STARTING RUNTIME SERVICES")
        logger.info("=" * 80)

        postgres_service.load_product_cache()

        if not postgres_service.product_cache:

            raise RuntimeError(
                "Product cache is empty. Run master-bootstrap successfully first."
            )

        logger.info(
            "Products Loaded : %d",
            len(postgres_service.product_cache)
        )

        logger.info("Runtime Dependencies Ready.")

    ###########################################################################
    # Service Runner
    ###########################################################################
    ###########################################################################
    # SERVICE RUNNER
    ###########################################################################

    def run(self):

            

        logger.info("=" * 80)
        logger.info("USER GENERATION RUNTIME STARTED")
        logger.info("=" * 80)

        try:

            self.start_runtime_services()

            self.user_generation_loop()

        except KeyboardInterrupt:

           logger.info("Shutdown Signal Received.")

        except Exception as exc:

            logger.exception(exc)

            raise

        finally:

            self.shutdown()
    

       ###########################################################################
    # SHUTDOWN
    ###########################################################################

    def shutdown(self):

        logger.info("=" * 80)
        logger.info("Stopping Runtime Services...")
        logger.info("=" * 80)

        self.shutdown_event.set()

        for thread in self.threads:

             if thread.is_alive():

                 thread.join(timeout=2)

        close_producers()

        postgres_service.close()

        logger.info("Runtime Services Stopped.")

###############################################################################
# Main
###############################################################################

def main():

    service = UserGenerationService()

    service.run()


if __name__ == "__main__":

    main()
