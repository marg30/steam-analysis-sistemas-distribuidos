"""Main module for joiner package."""
import logging
import json

from config import Query3Config
from mom.mom_exchange import SuscriberExchange, PublisherExchange
from node.node import Node
from query import TopReviewsAccumulator

def main():
    """Main function"""
    config = Query3Config("config.ini")
    logging.basicConfig(level=config.logging_level)
    input_source = SuscriberExchange(
        "query_3_input",
        routing_keys=[f"{config.node_id}"],
        queue_name=f"Query3_{config.node_id}",
    )
    output_mom = PublisherExchange(
        config.output_queue,
        sharding_fn=lambda x: json.loads(x)["petition_id"],
    )
    Node(
        config.node_name,
        TopReviewsAccumulator,
        input_source,
        output_mom,
        top_number=config.top_number,
        pre_amount=config.pre_amount,
    ).run()

if __name__ == "__main__":
    main()