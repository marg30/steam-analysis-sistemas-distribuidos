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
    def __init__(self, config: FilterConfig, args):
        self.config = config
        self._run = True
        self.args = args
        self.filters = []
        signal.signal(signal.SIGTERM, self.__handle_sigterm)

    def setup_filters(self):
        """Sets up the filters with multiple output queues."""
        for filter_type in FILTER_TYPES:
            count = self.config.get_filter_count(filter_type)

            input_type = getattr(self.args, f"{filter_type}_input_type")
            input_source_name = getattr(self.args, f"{filter_type}_input_queue")
            routing_keys = getattr(self.args, f"{filter_type}_routing_key")
            exchange_type = getattr(self.args, f"{filter_type}_exchange_type")
            output_type = getattr(self.args, f"{filter_type}_output_type")
            output_queues_names = getattr(self.args, f"{filter_type}_output_queues").split(',')
            
            logging.info(f"Setting up {filter_type} filter with input: {input_source_name} and outputs: {output_queues_names}")
            
            for _ in range(count):
                filter_process = self.create_filter(filter_type, input_type, input_source_name, output_type, output_queues_names, exchange_type, routing_keys)
                self.filters.append(filter_process)

    def create_filter(self, filter_type, input_type, input_source_name, output_type, output_queues_names, exchange_type, routing_keys):
        """
        Factory method to create filters based on filter type.
        """
        if filter_type == GENRE_FILTER:
            return GenreFilter(filter_name=GENRE_FILTER, input_type=input_type, input_source_name=input_source_name, output_type=output_type, output_queues_names=output_queues_names, exchange_type=exchange_type, routing_keys=routing_keys)
        elif filter_type == YEAR_FILTER:
            return YearFilter(filter_name=YEAR_FILTER, input_type=input_type, input_source_name=input_source_name, output_type=output_type, output_queues_names=output_queues_names, exchange_type=exchange_type, routing_keys=routing_keys)
        elif filter_type == SENTIMENT_FILTER:
            return SentimentFilter(filter_name=SENTIMENT_FILTER, input_type=input_type, input_source_name=input_source_name, output_type=output_type, output_queues_names=output_queues_names, exchange_type=exchange_type, routing_keys=routing_keys)
        elif filter_type == LANGUAGE_FILTER:
            return LanguageFilter(filter_name=LANGUAGE_FILTER, input_type=input_type, input_source_name=input_source_name, output_type=output_type, output_queues_names=output_queues_names, exchange_type=exchange_type, routing_keys=routing_keys)
        elif filter_type == PLATFORM_FILTER:
            # TODO : unhardcode routing key
            return PlatformFilter(filter_name=PLATFORM_FILTER, input_type=input_type, input_source_name=input_source_name, output_type=output_type, output_queues_names=output_queues_names, exchange_type=ExchangeType.TOPIC, routing_keys=["games"])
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