#!/usr/bin/env python3
import pika


class MOMQueue:
    def __init__(self, queue_name, host='rabbitmq'):
        self.queue_name = queue_name
        self.connection = pika.BlockingConnection(pika.ConnectionParameters(host=host))
        self.channel = self.connection.channel()
        self.channel.queue_declare(queue=self.queue_name, durable=True)

    def send_message(self, message):
        self.channel.basic_publish(
            exchange='',
            routing_key=self.queue_name,
            body=message,
            properties=pika.BasicProperties(delivery_mode=2))  # Make message persistent
        print(f"[MOMQueue] Sent: {message} to {self.queue_name}")

    def receive_messages(self, user_callback):
        def callback_wrapper(ch, method, properties, body):
            self._internal_callback(ch, method, properties, body, user_callback)

        self.channel.basic_qos(prefetch_count=1)
        self.channel.basic_consume(queue=self.queue_name, on_message_callback=callback_wrapper)
        print("[MOMQueue] Waiting for messages.")
        self.channel.start_consuming()

    def close(self):
        self.connection.close()

    def _internal_callback(self, ch, method, properties, body, user_callback):
        """Internal callback that hides RabbitMQ details and calls the user-provided callback."""
        print(f"[MOMQueue] Received: {body} from {self.queue_name}")
        user_callback(body)
        ch.basic_ack(delivery_tag=method.delivery_tag)
