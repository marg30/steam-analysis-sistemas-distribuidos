import logging

from config import AccumulatorConfig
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
        args = (config.node_id, config.pre_amount, config.post_amount)
        if config.accumulator_type in ACCUMULATOR_MAP:
            return ACCUMULATOR_MAP[config.accumulator_type](*args)

        raise ValueError(f"Unknown accumulator type {config.accumulator_type}")

def main():
    """Main function"""
    config = AccumulatorConfig("config.ini")
    logging.basicConfig(level=config.logging_level)
    accumulator = AccumulatorFactory.get_accumulator(config)
    accumulator()

if __name__ == "__main__":
    main()