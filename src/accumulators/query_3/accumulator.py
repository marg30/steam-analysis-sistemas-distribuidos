import json
from mom.mom_exchange import SuscriberExchange, PublisherExchange
from base_accumulator import BaseAccumulator

class TopIndiePositiveAccumulator(BaseAccumulator):
    name = "Query3Accumulator"
    output_type = "query_3_pre_result"

    def _init_communication(self, node_id, post_amount):
        self.input_source = SuscriberExchange(
            "output_sentiment_non_uniform",
            routing_keys=[f"indie_positive.{node_id}"],
            queue_name=f"{self.name}_{node_id}",
        )
        self.output_queue = PublisherExchange(
            "query_3_input",
            sharding_fn=lambda x: str((int(json.loads(x)["petition_id"]) % post_amount) + 1),
        )

    def _get_value_to_add(self, _data):
        return 1
