#!/usr/bin/env python3
import pika
import logging


class MOMQueue:
    def __init__(self, queue_name, host='rabbitmq'):
        """
        Initializes the MOMQueue class for RabbitMQ interaction.

        :param queue_name: The queue name for receiving messages
        :param host: The RabbitMQ server host (default is 'rabbitmq')
        """
        self.queue_name = queue_name
        self.connection = self.connect_to_rabbitmq(host)
        self.channel = self.connection.channel()
        self.channel.queue_declare(queue=self.queue_name, durable=True)
        self.current_message = None
        self.method_frame = None

    def send_message(self, message) -> str:
        """
        Sends a message to the queue.

        :param message: The message to send.
        """
        self.channel.basic_publish(
            exchange='',
            routing_key=self.queue_name,
            body=message,
            properties=pika.BasicProperties(delivery_mode=2))  # Make message persistent
        logging.debug(f"[MOMQueue] Sent: {message} to {self.queue_name}")
        return self.queue_name

    def connect_to_rabbitmq(self, host, heartbeat=3600):
        """
        Establishes a connection to RabbitMQ.

        :param host: The RabbitMQ host.
        :param heartbeat: The RabbitMQ heartbeat interval.
        :return: A BlockingConnection object.
        """
        credentials = pika.PlainCredentials('guest', 'guest')
        
        parameters = pika.ConnectionParameters(
            host=host,
            credentials=credentials,
            heartbeat=heartbeat
        )
        return pika.BlockingConnection(parameters)


    def receive_messages(self, user_callback):
        """
        Receives a message synchronously from the queue. This method waits for a message to arrive.

        :param auto_ack: Whether to automatically acknowledge the message after receipt.
        :return: The message body if a message is received, otherwise None.
        """
        def callback_wrapper(ch, method, properties, body):
            self._internal_callback(ch, method, properties, body, user_callback)

        self.channel.basic_qos(prefetch_count=1)
        self.channel.basic_consume(queue=self.queue_name, on_message_callback=callback_wrapper)
        logging.debug("[MOMQueue] Waiting for messages.")
        self.channel.start_consuming()

    def next(self):
        """
        Retrieves the next message from the queue and return it.
        """
        self.current_message = None
        self.method_frame = None

        # Use basic_consume to process messages as they arrive
        def on_message(ch, method, properties, body):
            self.current_message = body
            self.method_frame = method
            self.channel.stop_consuming()  # Stop consuming after receiving one message

        self.channel.basic_qos(prefetch_count=1)
        self.channel.basic_consume(queue=self.queue_name, on_message_callback=on_message)
        self.channel.start_consuming()  # Blocking call, waits for messages

        return self

    def __enter__(self):
        """
        Makes the object usable within a 'with' statement.
        """
        return self.current_message

    def __exit__(self, exc_type, exc_value, traceback):
        """
        Acknowledges the message when exiting the 'with' statement, or close the connection on failure.
        """
        if exc_type is None and self.method_frame:
            # Acknowledge the message if no exception occurred
            self.channel.basic_ack(delivery_tag=self.method_frame.delivery_tag)
            return
        self.close()

    def close(self):
        """Closes the connection to RabbitMQ."""
        self.connection.close()

    def _internal_callback(self, ch, method, properties, body, user_callback):
        """Internal callback that hides RabbitMQ details and calls the user-provided callback."""
        logging.debug(f"[MOMQueue] Received: {body} from {self.queue_name}")
        user_callback(body)
        ch.basic_ack(delivery_tag=method.delivery_tag)
