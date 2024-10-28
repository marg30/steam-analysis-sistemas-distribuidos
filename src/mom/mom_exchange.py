#!/usr/bin/env python3
from enum import Enum
from typing import Optional
import pika
import logging


class ExchangeType(Enum):
    FANOUT = 'fanout'
    DIRECT = 'direct'
    TOPIC = 'topic'



class MOMExchange:
    def __init__(self, exchange_name, exchange_type=ExchangeType.FANOUT,
                 host='rabbitmq'):
        self.exchange_name = exchange_name
        self.connection = pika.BlockingConnection(pika.ConnectionParameters(host=host, heartbeat=3600))
        self.channel = self.connection.channel()
        self.channel.exchange_declare(exchange=self.exchange_name, exchange_type=exchange_type, durable=True)

    def close(self):
        """
        Closes the connection to RabbitMQ.
        """
        logging.debug(f"Closing exchange connection {self.exchange_name}...")
        if self.connection.is_open:
            self.connection.close()


class SuscriberExchange(MOMExchange):
    def __init__(self, exchange_name, exchange_type=ExchangeType.TOPIC,
                 host='rabbitmq', routing_keys=None, queue_name=''):
        """
        Initializes the MOMExchange class for RabbitMQ exchange interaction.

        :param exchange_name: The name of the RabbitMQ exchange.
        :param mode: Mode for the exchange (SUBSCRIBE or PUBLISH).
        :param exchange_type: Type of the exchange (fanout, direct, topic, etc.).
        :param routing_keys: The routing_keys to suscribe to.
        :param host: RabbitMQ server host (default is 'rabbitmq').
        """
        super().__init__(exchange_name, exchange_type, host)
        self.method_frame = None
        self.current_message = None
        result = self.channel.queue_declare(queue=queue_name, durable=True, exclusive=False)
        self.queue_name = result.method.queue
        self.is_open = True
        if routing_keys:
            for key in routing_keys:
                self.channel.queue_bind(
                    exchange=self.exchange_name, queue=self.queue_name, routing_key=key)
        else:
            self.channel.queue_bind(exchange=self.exchange_name, queue=self.queue_name)
        logging.debug(f"[MOMExchange] Bound to exchange: {self.exchange_name} with queue: {self.queue_name}")

    def receive_message(self, user_callback):
        """
        Subscribes to the queue and processes messages with the provided callback.

        :param user_callback: A user-defined function to process the message.
        """
        def callback_wrapper(ch, method, properties, body):
            self._internal_callback(ch, method, properties, body, user_callback)

        self.channel.basic_qos(prefetch_count=1)
        self.channel.basic_consume(queue=self.queue_name, on_message_callback=callback_wrapper, auto_ack=False)
        logging.debug("[MOMExchange] Waiting for messages.")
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
        logging.debug("[MOMExchange] Waiting for the next message.")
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

    def _internal_callback(self, ch, method, properties, body, user_callback):
        """Internal callback that hides RabbitMQ details and calls the user-provided callback."""
        logging.debug(f"[MOMExchange] Received: {body} from {self.queue_name}")
        user_callback(body)
        ch.basic_ack(delivery_tag=method.delivery_tag)

    def stop(self):
        try:
            self.channel.stop_consuming()
            self.is_open = False
        except pika.exceptions.ChannelClosed as e:
            logging.error(f"Channel closed error: {e}")
        except Exception as e:
            logging.error(f"Unexpected error during channel stop consuming: {e}")

    def close(self):
        """
        Closes the connection to RabbitMQ.
        """
        if self.is_open:
            self.stop()
        super().close()

class PublisherExchange(MOMExchange):
    def __init__(
            self,
            exchange_name,
            exchange_type=ExchangeType.TOPIC,
            host='rabbitmq',
            sharding_fn: Optional[callable] = None
        ):
        """
        Initializes the MOMExchange class for RabbitMQ exchange interaction.

        :param exchange_name: The name of the RabbitMQ exchange.
        :param exchange_type: Type of the exchange (fanout, direct, topic, etc.).
        :param host: RabbitMQ server host (default is 'rabbitmq').
        :param sharding_fn: Sharding callable on message to generate routing key.
        """
        super().__init__(exchange_name, exchange_type, host)
        self.sharding_fn = sharding_fn

    def send_message(self, message, routing_key=None) -> str:
        """
        Publishes a message to the exchange.

        :param message: The message to publish.
        """
        params = {
            "exchange": self.exchange_name,
            "body": message,
            "properties": pika.BasicProperties(delivery_mode=2)  # Make the message
        }
        if routing_key:
            params["routing_key"] = routing_key
        elif self.sharding_fn:
            params["routing_key"] = self.sharding_fn(message)
        self.channel.basic_publish(**params)
        logging.debug(f"[MOMExchange] Sent message to exchange: {self.exchange_name}")
        return params["routing_key"]
