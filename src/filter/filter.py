#!/usr/bin/env python3
import os
from mom_queue import MOMQueue
from mom_exchange import MOMExchange, ExchangeMode

receiving_queue_name = os.environ.get("RECEIVING_QUEUE", "").strip()  # Default to empty string if not set
sending_queue_name = os.environ.get("SENDING_QUEUE", "").strip()

exchange_publisher_name = os.environ.get("EXCHANGE_PUBLISHER", "").strip()
exchange_subscriber_name = os.environ.get("EXCHANGE_SUBSCRIBER", "").strip()

receiving_queue = None
sending_queue = None
exchange_publisher = None
exchange_subscriber = None

if receiving_queue_name:
    receiving_queue = MOMQueue(receiving_queue_name)

if sending_queue_name:
    sending_queue = MOMQueue(sending_queue_name)

if exchange_subscriber_name:
    exchange_type = os.environ.get("EXCHANGE_TYPE", "").strip()
    routing_keys = os.environ.get("ROUTING_KEY", ",").strip().split(',')
    exchange_subscriber = MOMExchange(exchange_subscriber_name,
                                      ExchangeMode.SUBSCRIBE, exchange_type, routing_keys)

if exchange_publisher_name:
    exchange_publisher = MOMExchange(exchange_publisher_name, ExchangeMode.PUBLISH)


def filter_logic(message_body):
    print(f"Processing message: {message_body}")


if receiving_queue:
    while True:
        with receiving_queue.next() as message:
            if message is None:
                break
            filter_logic(message)
            if sending_queue:
                sending_queue.send_message(message)
            elif exchange_publisher:
                exchange_publisher.send_message(message)
            else:
                print(f"Message passed all filters: {message}")
elif exchange_subscriber:
    while True:
        with exchange_subscriber.next() as message:
            if message is None:
                print("Message is None")
                break
            filter_logic(message)
            if sending_queue:
                sending_queue.send_message(message)
            elif exchange_publisher:
                exchange_publisher.send_message(message)
            else:
                print(f"Message passed all filters: {message}")
else:
    print("Receiving queue is not defined or empty.")
