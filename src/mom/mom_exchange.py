#!/usr/bin/env python3
from enum import Enum
import pika


class ExchangeMode(Enum):
    SUBSCRIBE = 1
    PUBLISH = 2


class ExchangeType(Enum):
    FANOUT = 'fanout'
    DIRECT = 'direct'
    TOPIC = 'topic'


class MOMExchange:
    def __init__(self, exchange_name, mode=ExchangeMode.SUBSCRIBE, exchange_type=ExchangeType.FANOUT,
                 routing_keys=[], host='rabbitmq'):
        """
        Initializes the MOMExchange class for RabbitMQ exchange interaction.

        :param exchange_name: The name of the RabbitMQ exchange.
        :param mode: Mode for the exchange (SUBSCRIBE or PUBLISH).
        :param exchange_type: Type of the exchange (fanout, direct, topic, etc.).
        :param host: RabbitMQ server host (default is 'rabbitmq').
        """
        self.method_frame = None
        self.current_message = None
        self.exchange_name = exchange_name
        self.mode = mode
        self.connection = pika.BlockingConnection(pika.ConnectionParameters(host=host))
        self.channel = self.connection.channel()
        self.channel.exchange_declare(exchange=self.exchange_name, exchange_type=exchange_type)

        if mode == ExchangeMode.SUBSCRIBE:
            result = self.channel.queue_declare(queue='', durable=True, exclusive=True)
            self.queue_name = result.method.queue
            if routing_keys:
                for key in routing_keys:
                    self.channel.queue_bind(
                        exchange=self.exchange_name, queue=self.queue_name, routing_key=key)
            else:
                self.channel.queue_bind(exchange=self.exchange_name, queue=self.queue_name)
            print(f"[MOMExchange] Bound to exchange: {self.exchange_name} with queue: {self.queue_name}")
        else:
            self.queue_name = None

    def send_message(self, message, key=''):
        """
        Publishes a message to the exchange.

        :param message: The message to publish.
        :param key: The routing key for the message.
        """
        self.channel.basic_publish(
            exchange=self.exchange_name,
            routing_key=key,
            body=message,
            properties=pika.BasicProperties(delivery_mode=2)  # Make the message persistent
        )
        print(f"[MOMExchange] Sent message to exchange: {self.exchange_name}")

    def receive_message(self, user_callback):
        """
        Subscribes to the queue and processes messages with the provided callback.

        :param user_callback: A user-defined function to process the message.
        """
        def callback_wrapper(ch, method, properties, body):
            self._internal_callback(ch, method, properties, body, user_callback)

        self.channel.basic_qos(prefetch_count=1)
        self.channel.basic_consume(queue=self.queue_name, on_message_callback=callback_wrapper, auto_ack=False)
        print("[MOMExchange] Waiting for messages.")
        self.channel.start_consuming()

    def next(self):
        """
        Retrieves the next message from the exchange in a blocking manner.
        Returns the message body.
        """
        self.current_message = None
        self.method_frame = None

        # Use basic_consume to process messages as they arrive
        def on_message(ch, method, properties, body):
            self.current_message = body
            self.method_frame = method
            self.channel.stop_consuming()  # Stop after receiving one message

        self.channel.basic_qos(prefetch_count=1)
        self.channel.basic_consume(queue=self.queue_name, on_message_callback=on_message, auto_ack=False)
        print("[MOMExchange] Waiting for the next message.")
        self.channel.start_consuming()  # Blocking call

        return self

    def __enter__(self):
        """
        Makes the object usable within a 'with' statement.
        Returns the message body if one is received.
        """
        return self.current_message

    def __exit__(self, exc_type, exc_value, traceback):
        """
        Handles message acknowledgment and closes the connection on exit.
        """
        if exc_type is None and self.method_frame:
            # Acknowledge the message if no exception occurred
            self.channel.basic_ack(delivery_tag=self.method_frame.delivery_tag)
            return
        self.close()

    def close(self):
        """
        Closes the connection to RabbitMQ.
        """
        self.connection.close()

    def _internal_callback(self, ch, method, properties, body, user_callback):
        """Internal callback that hides RabbitMQ details and calls the user-provided callback."""
        print(f"[MOMExchange] Received: {body} from {self.queue_name}")
        user_callback(body)
        ch.basic_ack(delivery_tag=method.delivery_tag)
