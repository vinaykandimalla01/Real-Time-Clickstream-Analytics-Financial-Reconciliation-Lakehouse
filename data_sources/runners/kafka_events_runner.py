import logging

from configs.settings import (
    CLICKSTREAM_TOPIC,
    SERVER_LOG_TOPIC
)

from data_sources.clickstream_generator.orchestrators.clickstream_orchestrator import (
    generate_clickstream_journey
)

from data_sources.log_generator.server_log_generator import (
    generate_server_log
)

from data_sources.producer.kafka_producer import (
    send_clickstream_event,
    send_log_event,
    close_producers
)

from data_sources.postgres_setup.generators.orders_generator import (
    generate_order_from_purchase
)

from data_sources.logistics_simulator.generators.shipping_generator import (
    generate_shipping_record
)

from data_sources.postgres_setup.postgres_main.postgres_service import (
    postgres_service
)

# ==========================================================
# LOGGING
# ==========================================================

logging.basicConfig(
    level=logging.INFO,
    format=(
        "%(asctime)s - "
        "%(levelname)s - "
        "%(message)s"
    )
)


# ==========================================================
# TEST VOLUME
# ==========================================================

TOTAL_SESSIONS = 1000


# ==========================================================
# EVENT STREAM
# ==========================================================

def run_event_stream(
    shutdown_event=None,
    total_sessions=TOTAL_SESSIONS,
    write_generated_orders=True,
    close_on_exit=True
):
    """
    Generate clickstream events and matching backend logs from the same journey.
    """

    total_clickstream_events = 0
    total_server_logs = 0
    total_orders = 0
    total_shipping_events = 0

    try:

        logging.info(
            "Master Event Runner Started"
        )

        session_number = 0

        while (
            total_sessions is None
            or session_number < total_sessions
        ):

            if (
                shutdown_event is not None
                and shutdown_event.is_set()
            ):

                break

            journey = (
                generate_clickstream_journey()
            )

            for event in journey:

                # =================================
                # PURCHASE → ORDER → SHIPPING
                # =================================

                if (
                    event["event_type"]
                    == "purchase_click"
                    and write_generated_orders
                ):

                    logging.info(
                        "Purchase click detected: %s",
                        event.get("event_id")
                    )

                    order = (
                        generate_order_from_purchase(
                            event
                        )
                    )

                    logging.info(
                        "Generated order: %s",
                        order.get("order_id")
                    )

                    postgres_service.insert_order(
                        order
                    )

                    total_orders += 1

                    shipping_event = (
                        generate_shipping_record(
                            order
                        )
                    )

                    logging.info(
                        "Generated shipping event: %s",
                        shipping_event.get("tracking_id")
                    )

                    postgres_service.insert_shipping_event(
                        shipping_event
                    )

                    total_shipping_events += 1

                # =================================
                # CLICKSTREAM EVENT
                # =================================

                send_clickstream_event(
                    CLICKSTREAM_TOPIC,
                    event
                )

                total_clickstream_events += 1

                # =================================
                # MATCHING SERVER LOG
                # =================================

                server_log = (
                    generate_server_log(
                        event
                    )
                )

                send_log_event(
                    SERVER_LOG_TOPIC,
                    server_log
                )

                total_server_logs += 1

            session_number += 1

            logging.info(

                f"Completed Session "
                f"{session_number} | "
                f"Journey Events="
                f"{len(journey)}"
            )

        logging.info(

            f"Runner Finished | "
            f"Clickstream Events="
            f"{total_clickstream_events} | "
            f"Server Logs="
            f"{total_server_logs} | "
            f"Orders="
            f"{total_orders} | "
            f"Shipping Events="
            f"{total_shipping_events}"
        )

    except Exception as e:

        logging.error(
            f"Runner Failed: {e}"
        )

        raise

    finally:

        if close_on_exit:

            close_producers()


# ==========================================================
# MASTER RUNNER
# ==========================================================

def main():

    run_event_stream()


# ==========================================================
# ENTRY POINT
# ==========================================================

if __name__ == "__main__":

    main()
