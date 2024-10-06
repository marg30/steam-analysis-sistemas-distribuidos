import signal
import logging
import json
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
        self._run = True
        self._input_source = None
        self.output_queues = []

    def _process_data(self, serialized_data):
        raise NotImplementedError("This method should be implemented by subclasses")

    def terminate(self) -> None:
        self._run = False

    def close(self):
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
        while self._run:
            with self._input_source.next() as encoded_msg:
                if encoded_msg:
                    self._process_data(encoded_msg)
        self.close()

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
        joined_data = json.loads(serialized_data)
        logging.info(f"Processing data in GenreFilter: {joined_data}")
        logging.info(f"GenreFilter has indie? {'Indie' in joined_data['genres']}")
        self._send_year_message(joined_data)
        self._send_sentiment_message(joined_data)

    def _send_year_message(self, joined_data):
        """Send a year message if the genre is indie."""
        if 'Indie' in joined_data['genres']:
            logging.info(f"GenreFilter has indie!")
            year_message = GameInfoSimplified.from_dict(joined_data)
            self.output_queues[0].send_message(json.dumps(year_message.__dict__))

    def _send_sentiment_message(self, joined_data):
        """Send a sentiment message for indie or shooter genres."""
        if any(genre in joined_data['genres'] for genre in ['Indie', 'Shooter']):
            logging.info(f"GenreFilter has indie or shooter!")
            sentiment_message = ReviewInfoSimplified.from_dict(joined_data)
            self.output_queues[1].send_message(json.dumps(sentiment_message.__dict__))


class YearFilter(Filter):
    def _process_data(self, serialized_data):
        data = json.loads(serialized_data)
        game_info = GameInfoSimplified.from_dict(data)
        logging.info(f"Processing data in YearFilter: {data}")
        if self._is_from_10s_decade(game_info.release_date):
            self.output_queues[0].send_message(serialized_data)

    def _is_from_10s_decade(self, release_data):
        year = int(release_data.split(',')[-1])
        return 2010 <= year <= 2019


class SentimentFilter(Filter):
    def __init__(self, filter_name, input_type, input_source_name, output_queues_names):
        super().__init__(filter_name, input_type, input_source_name, output_queues_names)

    def _process_data(self, serialized_data):
        data = json.loads(serialized_data)
        review_info = ReviewInfoSimplified.from_dict(data)
        logging.info(f"Processing data in SentimentFilter: {data}")
    
        if self._is_positive(review_info) and self._is_indie(review_info):
            self.output_queues[0].send_message(serialized_data)
        elif not self._is_positive(review_info) and self._is_shooter(review_info):
            self.output_queues[1].send_message(serialized_data)
            self.output_queues[2].send_message(serialized_data)


    def _is_positive(self, data):
        return data.score > 0
    
    def _is_indie(self, data):
        return 'Indie' in data.genres
    
    def _is_shooter(self, data):
        return 'Shooter' in data.genres

class LanguageFilter(Filter):
    def __init__(self, filter_name, input_type, input_source_name, output_queues_names):
        super().__init__(filter_name, input_type, input_source_name, output_queues_names)

    def _process_data(self, serialized_data):
        data = json.loads(serialized_data)
        review_info = ReviewInfoSimplified.from_dict(data)
        logging.info(f"Processing data in LanguageFilter: {data}")
        if self._is_english_lang(review_info.review_text):
            self.output_queues[0].send_message(serialized_data)

    def _is_english_lang(self, text):
        language, _ = langid.classify(text)
        return language == "en"