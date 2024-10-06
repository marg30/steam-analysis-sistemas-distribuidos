import logging
from filter import GenreFilter, YearFilter, SentimentFilter, LanguageFilter
from mom.mom_queue import MOMQueue
from utils.config import FilterConfig
from utils.parser import FilterArgumentParser
from models import JoinedData, GameInfo, Review
import random
from datetime import datetime
import time
import signal

GENRE_FILTER = 'genre'
YEAR_FILTER = 'year'
SENTIMENT_FILTER = 'sentiment'
LANGUAGE_FILTER = 'language'
FILTER_TYPES = [GENRE_FILTER, YEAR_FILTER, SENTIMENT_FILTER, LANGUAGE_FILTER]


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
            output_queues_names = getattr(self.args, f"{filter_type}_output_queues").split(',')
            
            logging.info(f"Setting up {filter_type} filter with input: {input_source_name} and outputs: {output_queues_names}")
            
            for _ in range(count):
                filter_process = self.create_filter(filter_type, input_type, input_source_name, output_queues_names)
                self.filters.append(filter_process)

    def create_filter(self, filter_type, input_type, input_source_name, output_queues_names):
        """
        Factory method to create filters based on filter type.
        """
        if filter_type == GENRE_FILTER:
            return GenreFilter(filter_name=GENRE_FILTER, input_type=input_type, input_source_name=input_source_name, output_queues_names=output_queues_names)
        elif filter_type == YEAR_FILTER:
            return YearFilter(filter_name=YEAR_FILTER, input_type=input_type, input_source_name=input_source_name, output_queues_names=output_queues_names)
        elif filter_type == SENTIMENT_FILTER:
            return SentimentFilter(filter_name=SENTIMENT_FILTER, input_type=input_type, input_source_name=input_source_name, output_queues_names=output_queues_names)
        elif filter_type == LANGUAGE_FILTER:
            return LanguageFilter(filter_name=LANGUAGE_FILTER, input_type=input_type, input_source_name=input_source_name, output_queues_names=output_queues_names)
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

    def generate_random_date(self):
        start_date = datetime(2010, 1, 1)
        end_date = datetime(2019, 1, 1)
        random_date = start_date + (end_date - start_date) * random.random()
        return random_date.strftime("%b %d, %Y")


    def generate_random_game(self):
        genres = ["shooter", "action", "indie"]
        date = self.generate_random_date()
        id = random.randint(1, 1000)
        return GameInfo(1, id, f"Game_{id}", date, [random.choice(genres)], random.randint(1, 1000), ['Windows'])

    def generate_random_review(self, app_id, name):
        scores = [1, -1]
        return Review(
            1,
            app_id, 
            name,
            f"Review_{random.randint(1, 1000)}",
            random.choice(scores)
        )

    def run(self):
        """Main loop of the filter manager"""
        try:
            queue = MOMQueue('input_queue_1')
            while self._run:
                for i in range(2000):
                    game = self.generate_random_game()
                    review = self.generate_random_review(game.app_id, game.name)
                    data = JoinedData(game, review)
                    # print(data.__dict__)
                    queue.send_message(data.as_bytes())
                time.sleep(30)

        except KeyboardInterrupt:
            logging.info("Shutting down filters...")
            self.stop_filters()

    def __handle_sigterm(self, _signum, _frame):
        self._run = False
        self.stop_filters()