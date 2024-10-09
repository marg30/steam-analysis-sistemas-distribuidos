import logging
from filter import GenreFilter, PlatformFilter, YearFilter, SentimentFilter, LanguageFilter
from mom.mom_exchange import ExchangeType
from utils.config import FilterConfig
import signal

GENRE_FILTER = 'genre'
YEAR_FILTER = 'year'
SENTIMENT_FILTER = 'sentiment'
LANGUAGE_FILTER = 'language'
PLATFORM_FILTER = 'platform'
FILTER_TYPES = [GENRE_FILTER, YEAR_FILTER, SENTIMENT_FILTER, LANGUAGE_FILTER, PLATFORM_FILTER]


class FilterManager:
    def __init__(self, config: FilterConfig):
        self.config = config
        self._run = True
        self.filters = []
        signal.signal(signal.SIGTERM, self.__handle_sigterm)

    def setup_filters(self):
        """Sets up the filters with multiple output queues."""
        for filter_type in FILTER_TYPES:
            count = self.config.get_filter_count(filter_type)
            for _ in range(count):
                filter_process = self.create_filter(filter_type)
                self.filters.append(filter_process)

    def create_filter(self, filter_type: str):
        """
        Factory method to create filters based on filter type.
        """
        if filter_type == GENRE_FILTER:
            return GenreFilter(self.config, self.config.genre_pre_amount)
        elif filter_type == YEAR_FILTER:
            return YearFilter(self.config, self.config.year_pre_amount)
        elif filter_type == SENTIMENT_FILTER:
            return SentimentFilter(self.config, self.config.sentiment_pre_amount)
        elif filter_type == LANGUAGE_FILTER:
            return LanguageFilter(self.config, self.config.language_pre_amount)
        elif filter_type == PLATFORM_FILTER:
            return PlatformFilter(self.config, self.config.platform_pre_amount)
        else:
            raise ValueError(f"Unknown filter type: {filter_type}")

    def start_filters(self):
        """
        Starts all filter processes.
        """
        for filter_process in self.filters:
            filter_process.start()

    def stop_filters(self):
        """
        Stops all filter processes.
        """
        for filter_process in self.filters:
            filter_process.terminate()
            filter_process.join()

    def run(self):
        """Main loop of the filter manager"""
        try:
            while self._run:
                pass
        except KeyboardInterrupt:
            logging.info("Shutting down filters...")
            self.stop_filters()

    def __handle_sigterm(self, _signum, _frame):
        self._run = False
        self.stop_filters()