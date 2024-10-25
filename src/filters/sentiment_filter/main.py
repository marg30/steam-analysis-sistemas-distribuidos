import logging
from config import SentimentConfig
from sentiment_filter import SentimentFilter


def main():
    config = SentimentConfig("config.ini")
    logging.basicConfig(level=config.logging_level)
    sentiment_filter = SentimentFilter(config, config.pre_amount)
    sentiment_filter.start()


if __name__ == "__main__":
    main()
