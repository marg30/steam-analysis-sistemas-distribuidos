import logging
import sys
from typing import Optional, Callable, Any
try:
    from mom_exchange import PublisherExchange, ExchangeType
except ImportError:
    from src.mom.mom_exchange import PublisherExchange, ExchangeType

class PublisherUniformExchange(PublisherExchange):
    def __init__(
            self,
            exchange_name: str,
            consumers_amount: int,
            topic_prefix: Optional[str] = None,
            host: str = 'rabbitmq',
        ):
        """
        Initializes the PublisherExchange class for RabbitMQ exchange interaction.

        :param exchange_name: The name of the RabbitMQ exchange.
        :param exchange_type: Type of the exchange (fanout, direct, topic, etc.).
        :param host: RabbitMQ server host (default is 'rabbitmq').
        """
        self.consumers_amount = consumers_amount
        self.topic_prefix = topic_prefix
        super().__init__(
            exchange_name,
            exchange_type=ExchangeType.TOPIC,
            host=host,
            sharding_fn=self._uniform_sharding_fn,
        )

    def _uniform_sharding_fn(self, msg):
        key = str((hash(msg)%((sys.maxsize+1)*2)%self.consumers_amount)+1)
        if self.topic_prefix:
            return f"{self.topic_prefix}.{key}"
        return key

    def _routing_keys(self):
        for i in range(1, self.consumers_amount+1):
            topic = f"{self.topic_prefix}.{i}" if self.topic_prefix else str(i)
            yield topic

    def send_fanout(self, data: dict, msg_builder: Callable[[str], Any]):
        """
        Sends a message to all consumers.

        :param data: The data to be sent. It should be a dictionary which contains
            every possible routing key.
        :param msg_builder: A function that receives a routing key and returns the
            message to be sent.

        Raises:
            ValueError: If the data is not a dictionary or not contains every possible
                routing key.
        """
        if not isinstance(data, dict):
            raise ValueError("Data should be a dictionary")
        if set(data.keys()) != set(self._routing_keys()):
            logging.error("Data: %s", data)
            raise ValueError("Data should contain every possible routing key")
        for key, value in data.items():
            self.send_message(key, msg_builder(value))
