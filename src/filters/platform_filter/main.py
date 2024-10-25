import logging
from config import PlatformConfig
from platform_filter import PlatformFilter


def main():
    config = PlatformConfig("config.ini")
    logging.basicConfig(level=config.logging_level)
    platform_filter = PlatformFilter(config, config.pre_amount)
    platform_filter.start()


if __name__ == "__main__":
    main()
