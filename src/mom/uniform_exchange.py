import logging
import sys
from typing import Callable, Any, Dict, List
try:
    from mom.mom_exchange import PublisherExchange, ExchangeType
except ImportError:
    from src.mom.mom_exchange import PublisherExchange, ExchangeType


class PublisherUniformExchange(PublisherExchange):
    def __init__(
            self,
            exchange_name: str,
            consumers: Dict[str, int],
            host: str = 'rabbitmq',
        ):
        """
        Initializes the PublisherExchange class for RabbitMQ exchange interaction.
        """
        self.base_routing_keys = list(consumers.keys())
        self.consumers = consumers
        # TODO: Create the target queues
        super().__init__(
            exchange_name,
            exchange_type=ExchangeType.TOPIC,
            host=host,
            sharding_fn=self._uniform_sharding_fn,
        )

    def _uniform_sharding_fn(self, msg, base_routing_key):
        key = str((hash(msg)%((sys.maxsize+1)*2)%self.consumers[base_routing_key])+1)
        return f"{base_routing_key}.{key}"

    def _routing_keys(self):
        for base_key in self.base_routing_keys:
            for i in range(1, self.consumers[base_key]+1):
                yield f"{base_key}.{i}"

    def send_messages(self, messages: dict):
        for topic, msg in messages.items():
            super().send_message(msg, topic)

    def send_message(self, message, routing_key=None) -> str:
        if len(self.base_routing_keys) == 1:
            routing_key = self.base_routing_keys[0]
        elif routing_key is None:
            raise ValueError("Routing key should be provided when there are more than one base routing key")
        routing_key = self._uniform_sharding_fn(message, routing_key)
        return super().send_message(message, routing_key)
