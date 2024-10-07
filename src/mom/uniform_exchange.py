from typing import Optional
import sys
from mom_exchange import PublisherExchange, ExchangeType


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

    def send_fanout(self, msg):
        for i in range(1, self.consumers_amount+1):
            topic = f"{self.topic_prefix}.{i}" if self.topic_prefix else i
            self.send_message(msg, routing_key=topic)
