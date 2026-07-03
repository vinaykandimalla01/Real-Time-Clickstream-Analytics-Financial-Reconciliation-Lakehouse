import logging


logger = logging.getLogger(__name__)


def generate_order_from_purchase(
    purchase_click_event
):
    """
    Convert Purchase Click event
    into PostgreSQL order record.
    """

    payload = purchase_click_event[
        "payload"
    ]

    return {

        "order_id":
            payload["order_id"],

        "user_id":
            purchase_click_event[
                "user_id"
            ],

        "session_id":
            purchase_click_event[
                "session_id"
            ],

        "product_id":
            purchase_click_event[
                "product_id"
            ],

        "quantity":
            payload[
                "quantity"
            ],

        "unit_price":
            payload[
                "unit_price"
            ],

        "order_amount":
            payload[
                "transaction_amount"
            ],

        "payment_method":
            payload[
                "payment_method"
            ],

        "payment_status":
            "SUCCESS",

        "order_status":
            "CREATED",

        "created_at":
            purchase_click_event[
                "event_timestamp"
            ]
    }
