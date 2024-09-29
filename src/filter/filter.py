#!/usr/bin/env python3
import os
from mom_queue import MOMQueue

receiving_queue = MOMQueue(os.environ["RECEIVING_QUEUE"])
sending_queue_name = os.environ.get("SENDING_QUEUE", "").strip()  # Default to empty string if not set
sending_queue = None

# Only create MOMQueue if SENDING_QUEUE is defined and not empty
if sending_queue_name:
    sending_queue = MOMQueue(sending_queue_name)


def filter_logic(message_body):
    print(f"Processing message: {message_body}")
    if sending_queue:
        sending_queue.send_message(message_body)
    else:
        print(f"Message passed all filters: {message_body}")


receiving_queue.receive_messages(filter_logic)
