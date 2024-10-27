import json
from mom.mom_exchange import SuscriberExchange, PublisherExchange
from base_accumulator import BaseAccumulator

class PercentileReviewsAccumulator(BaseAccumulator):
    name = "Query5Accumulator"
    output_type = "query_5_pre_result"

    def _init_communication(self, node_id, post_amount):
        self.input_source = SuscriberExchange(
            "output_sentiment_non_uniform",
            routing_keys=[f"shooter_negative_for_query_5.{node_id}"],
            queue_name=f"{self.name}_{node_id}",
        )
        self.output_queue = PublisherExchange(
            "query_5_input",
            sharding_fn=lambda x: str((int(json.loads(x)["petition_id"]) % post_amount) + 1),
        )

    def _get_value_to_add(self, data):
        return 1
