import signal
import logging
import langid
from multiprocessing import Process
from models import JoinedData, GameInfoSimplified, ReviewInfoSimplified
from mom.mom_queue import MOMQueue
from mom.mom_exchange import MOMExchange

class Filter(Process):
    def __init__(self, filter_name, input_type, input_source_name, output_queues_names):
        """
        Base class for filters.
        :param filter_name: Name of the filter (e.g., 'genre', 'year', etc.).
        :param input_type: Type of input (queue or exchange).
        :param input_source_name: Name of the input source (queue or exchange).
        :param output_queues_names: List of output queue names.
        """
        super().__init__()
        self.filter_name = filter_name
        self.input_type = input_type
        self.input_source_name = input_source_name
        self.output_queues_names = output_queues_names
        self.output_rules = []
        self._run = True
        self._input_source = None
        self.output_queues = []
        signal.signal(signal.SIGTERM, self.__handle_sigterm)

    def _process_data(self, serialized_data):
        raise NotImplementedError("This method should be implemented by subclasses")

    def __handle_sigterm(self, _signum, _frame):
        self._run = False
        if self._input_source:
            self._input_source.close()
        if self.output_queues:
            for queue in self.output_queues:
                queue.close()

    def run(self):
        """
        Main process loop for receiving and processing messages.
        """
        self._input_source = self._create_input_source()
        self.output_queues = [MOMQueue(queue) for queue in self.output_queues_names]

        logging.info(f"Starting {self.filter_name} filter...")
        while True:
            with self._input_source.next() as encoded_msg:
                if encoded_msg:
                    self._process_data(encoded_msg)

    def _create_input_source(self):
        """
        Factory method to create either a MOMQueue or MOMExchange based on the input type.
        """
        if self.input_type == "queue":
            return MOMQueue(self.input_source_name)
        elif self.input_type == "exchange":
            return MOMExchange(self.input_source_name)
        else:
            raise ValueError(f"Unknown input type: {self.input_type}")

class GenreFilter(Filter):
    def _process_data(self, serialized_data):
        joined_data = JoinedData.from_bytes(serialized_data)
        logging.info(f"Processing data in GenreFilter: {joined_data}")
        
        self._send_year_message(joined_data)
        self._send_sentiment_message(joined_data)

    def _send_year_message(self, joined_data):
        """Send a year message if the genre is indie."""
        if 'indie' in joined_data.game.genres:
            year_message = GameInfoSimplified.from_game(joined_data.game)
            self.output_queues[0].send_message(year_message.as_bytes())

    def _send_sentiment_message(self, joined_data):
        """Send a sentiment message for indie or shooter genres."""
        if any(genre in joined_data.game.genres for genre in ['indie', 'shooter']):
            sentiment_message = ReviewInfoSimplified.from_review(joined_data.review, joined_data.game.genres)
            self.output_queues[1].send_message(sentiment_message.as_bytes())


class YearFilter(Filter):
    def _process_data(self, serialized_data):
        data = GameInfoSimplified.from_bytes(serialized_data)
        logging.info(f"Processing data in YearFilter: {data}")
        if self._is_from_10s_decade(data.release_date):
            self.output_queues[0].send_message(data.as_bytes())

    def _is_from_10s_decade(self, release_data):
        year = int(release_data.split(',')[-1])
        return 2010 <= year <= 2019


class SentimentFilter(Filter):
    def __init__(self, filter_name, input_type, input_source_name, output_queues_names):
        super().__init__(filter_name, input_type, input_source_name, output_queues_names)
        self.output_rules = [
            lambda data: 'indie' in data.genres and data.score > 0,  # Positive indie reviews
            lambda data: 'shooter' in data.genres and  data.score < 0,  # Negative shooter reviews
            lambda data: 'shooter' in data.genres and data.score < 0  # Negative shooter reviews
        ]

    def _process_data(self, serialized_data):
        data = ReviewInfoSimplified.from_bytes(serialized_data)
        logging.info(f"Processing data in SentimentFilter: {data}")
        for index, rule in enumerate(self.output_rules):
            if rule(data):
                self.output_queues[index].send_message(data.as_bytes())

class LanguageFilter(Filter):
    def __init__(self, filter_name, input_type, input_source_name, output_queues_names):
        super().__init__(filter_name, input_type, input_source_name, output_queues_names)
        self.output_rules = [
            lambda data: self._detect_language(data.review_text) == "en"
        ]

    def _process_data(self, serialized_data):
        data = ReviewInfoSimplified.from_bytes(serialized_data)
        for index, rule in enumerate(self.output_rules):
            if rule(data):
                self.output_queues[index].send_message(data.as_bytes())
        logging.info(f"Processing data in LanguageFilter: {data}")

    def _detect_language(self, text):
        language, _ = langid.classify(text)
        return language