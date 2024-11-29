import logging

from config import AccumulatorConfig
from node.node import Node
from query_2.accumulator import TopReviewsAccumulator
from query_3.accumulator import TopIndiePositiveAccumulator
from query_5.accumulator import PercentileReviewsAccumulator

ACCUMULATOR_MAP = {
    "top_reviews": TopReviewsAccumulator,
    "top_indie_positive": TopIndiePositiveAccumulator,
    "percentile_reviews": PercentileReviewsAccumulator,
}

class AccumulatorFactory:
    @staticmethod
    def get_accumulator(config: AccumulatorConfig):
        if config.accumulator_type in ACCUMULATOR_MAP:
            return ACCUMULATOR_MAP[config.accumulator_type]

        raise ValueError(f"Unknown accumulator type {config.accumulator_type}")


def main():
    """Main function"""
    config = AccumulatorConfig("config.ini")
    logging.basicConfig(level=config.logging_level)
    Node(
        config.node_name,
        AccumulatorFactory.get_accumulator(config),
        config.node_id,
        config.pre_amount,
        config.post_amount
    ).run()

if __name__ == "__main__":
    main()
