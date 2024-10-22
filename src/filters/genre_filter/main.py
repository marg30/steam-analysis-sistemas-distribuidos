import logging
import time
from config import GenreFilterConfig
from genre_filter import GenreFilter

def main():
    config = GenreFilterConfig('config.ini')
    logging.basicConfig(level=config.logging_level)
    genre_filter = GenreFilter(config, config.pre_amount)
    time.sleep(50)
    genre_filter.start()

if __name__ == "__main__":
    main()
