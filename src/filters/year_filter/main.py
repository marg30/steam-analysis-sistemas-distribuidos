import logging
from config import YearConfig
from year_filter import YearFilter


def main():
    config = YearConfig("config.ini")
    logging.basicConfig(level=config.logging_level)
    year_filter = YearFilter(config, config.pre_amount)
    year_filter.start()


if __name__ == "__main__":
    main()
