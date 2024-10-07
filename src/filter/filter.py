import logging
import json
import langid
from multiprocessing import Process
from models import GameInfoSimplified, ReviewInfoSimplified
from mom.mom_queue import MOMQueue
from mom.mom_exchange import SuscriberExchange, PublisherExchange

class Filter(Process):
    def __init__(self, filter_name, input_type, input_source_name, output_type, output_queues_names, exchange_type=None, routing_keys=None):
        """
        Base class for filters.
        :param filter_name: Name of the filter (e.g., 'genre', 'year', etc.).
        :param input_type: Type of input (queue or exchange).
        :param input_source_name: Name of the input source (queue or exchange).
        :param output_type: Type of output (queue or exchange).
        :param output_queues_names: List of output queue names.
        :param exchange_type: Type of exchange (for publishers and subscribers).
        :param routing_keys: Optional list of routing keys for subscribers.
        """
        super().__init__()
        self.filter_name = filter_name
        self.input_type = input_type
        self.input_source_name = input_source_name
        self.output_type = output_type
        self.output_queues_names = output_queues_names
        self.exchange_type = exchange_type
        self.routing_keys = routing_keys
        self._run = True
        self._input_source = None
        self.output_queues = []

    def _process_data(self, serialized_data):
        raise NotImplementedError("This method should be implemented by subclasses")

    def _handle_end_message(self, data):
        pass
        # TODO: Change to NotImplementedError and handle in subclasses

    def terminate(self) -> None:
        self._run = False

    def close(self):
        if self._input_source:
            self._input_source.close()
        if self.output_queues:
            for queue in self.output_queues:
                queue.close()

    def _log(self, message, level=logging.INFO):
        logging.log(level, f"[{self.filter_name}] {message}")

    def run(self):
        """
        Main process loop for receiving and processing messages.
        """
        # Create input source (queue or exchange)
        self._input_source = self._create_input_source()
        
        # Create output sources (queues or exchanges)
        self.output_queues = [self._create_output_source(output_name) for output_name in self.output_queues_names]

        self._log(f"Starting filter...")
        while self._run:
            with self._input_source.next() as encoded_msg:
                if encoded_msg:
                    data = json.loads(encoded_msg)
                    if data.get('type') == 'END':
                        self._log("Received end message")
                        self._handle_end_message(data)
                    else:
                        self._process_data(data)
        self.close()

    def _create_input_source(self):
        """
        Create input source (either a MOMQueue or SuscriberExchange) based on the input type.
        """
        if self.input_type == "queue":
            return MOMQueue(self.input_source_name)
        elif self.input_type == "exchange":
            return SuscriberExchange(self.input_source_name, exchange_type=self.exchange_type, routing_keys=self.routing_keys)
        else:
            raise ValueError(f"Unknown input type: {self.input_type}")

    def _create_output_source(self, output_name):
        """
        Create output source (either a MOMQueue or PublisherExchange) based on the output type.
        """
        if self.output_type == "queue":
            return MOMQueue(output_name)
        elif self.output_type == "exchange":
            return PublisherExchange(output_name, exchange_type=self.exchange_type)
        else:
            raise ValueError(f"Unknown output type: {self.output_type}")

class GenreFilter(Filter):
    def _process_data(self, data):
        self._log(f"Processing data: {data}")
        self._log(f"has indie? {'Indie' in data['genres']}")
        self._send_year_message(data)
        self._send_sentiment_message(data)

    def _send_year_message(self, data):
        """Send a year message if the genre is indie."""
        if 'Indie' in data['genres']:
            self._log(f"Indie found, sending year message.")
            year_message = GameInfoSimplified.from_dict(data)
            self.output_queues[0].send_message(json.dumps(year_message.__dict__))

    def _send_sentiment_message(self, data):
        """Send a sentiment message for indie or shooter genres."""
        if any(genre in data['genres'] for genre in ['Indie', 'Shooter']):
            self._log(f"Indie or Shooter found, sending sentiment message.")
            sentiment_message = ReviewInfoSimplified.from_dict(data)
            self.output_queues[1].send_message(json.dumps(sentiment_message.__dict__))


class YearFilter(Filter):
    def _process_data(self, data):
        game_info = GameInfoSimplified.from_dict(data)
        self._log(f"Processing data: {data}")
        if self._is_from_10s_decade(game_info.release_date):
            self.output_queues[0].send_message(json.dumps(data))

    def _is_from_10s_decade(self, release_data):
        year = int(release_data.split(',')[-1])
        return 2010 <= year <= 2019


class SentimentFilter(Filter):
    def _process_data(self, data):
        review_info = ReviewInfoSimplified.from_dict(data)
        self._log(f"Processing data: {data}")
    
        serialized_data = json.dumps(data)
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
    def _process_data(self, data):
        review_info = ReviewInfoSimplified.from_dict(data)
        self._log(f"Processing data: {data}")
        if self._is_english_lang(review_info.review_text):
            self.output_queues[0].send_message(json.dumps(data))

    def _is_english_lang(self, text):
        language, _ = langid.classify(text)
        return language == "en"