import logging
import json
import langid
from multiprocessing import Process
from models import GameInfoSimplified, ReviewInfoSimplified
from mom.mom_exchange import SuscriberExchange
from mom.uniform_exchange import PublisherUniformExchange

class Filter(Process):

    def __init__(
        self,
        config,
    ):
        super().__init__()
        self.node_id = config.node_id
        self._run = True
        self.input_source = None
        self.output = None
        self._init_communication(config)

    def _init_communication(self, config):
        raise NotImplementedError("This method should be implemented by subclasses")

    def _process_data(self, serialized_data):
        raise NotImplementedError("This method should be implemented by subclasses")

    def _handle_end_message(self, data):
        pass
        # TODO: Change to NotImplementedError and handle in subclasses

    def terminate(self) -> None:
        self._run = False

    def close(self):
        if self.input_source:
            self.input_source.close()
        if self.output:
            self.output.close()

    def _log(self, message, level=logging.INFO):
        logging.log(level, f"[{self.filter_name}] {message}")

    def run(self):
        """
        Main process loop for receiving and processing messages.
        """

        self._log(f"Starting filter...")
        while self._run:
            with self.input_source.next() as encoded_msg:
                if encoded_msg:
                    self._log(f"Received message: {encoded_msg}")
                    data = json.loads(encoded_msg)
                    if data.get('type') == 'END':
                        self._log("Received end message")
                        self._handle_end_message(data)
                    else:
                        self._process_data(data)
        self._log("Filter terminated.")
        self.close()

class GenreFilter(Filter):
    filter_name = "GenreFilter"

    def _init_communication(self, config):
        self.input_source = SuscriberExchange(
            "output_joiner",
            routing_keys=[f"genre.{config.node_id}"],
            queue_name=f"{self.filter_name}_{config.node_id}",
        )
        self.output = PublisherUniformExchange(
            "output_genre",
            {"indie_shooter": config.indie_shooter_consumers, "indie": config.indie_consumers}
        )

    def _process_data(self, data):
        self._log(f"Processing data: {data}")
        self._log(f"has indie? {'Indie' in data['genres']}")
        self._send_indie_message(data)
        self._send_indie_shooter_message(data)

    def _send_indie_message(self, data):
        """Send a message if the genre is indie."""
        if 'Indie' in data['genres']:
            self._log(f"Indie found, sending year message.")
            msg = GameInfoSimplified.from_dict(data)
            self.output.send_message(json.dumps(msg.__dict__), 'indie')

    def _send_indie_shooter_message(self, data):
        """Send a message for indie or shooter genres."""
        if any(genre in data['genres'] for genre in ['Indie', 'Shooter']):
            self._log(f"Indie or Shooter found, sending sentiment message.")
            msg = ReviewInfoSimplified.from_dict(data)
            self.output.send_message(json.dumps(msg.__dict__), 'indie_shooter')


class YearFilter(Filter):
    filter_name = "YearFilter"

    def _init_communication(self, config):
        self.input_source = SuscriberExchange(
            "output_genre",
            routing_keys=[f"indie.{config.node_id}"],
            queue_name=f"{self.filter_name}_{config.node_id}",
        )
        self.output = PublisherUniformExchange(
            "output_year",
            {"year": config.year_consumers}
        )

    def _process_data(self, data):
        game_info = GameInfoSimplified.from_dict(data)
        self._log(f"Processing data: {data}")
        if self._is_from_10s_decade(game_info.release_date):
            self.output.send_message(json.dumps(data))

    def _is_from_10s_decade(self, release_data):
        year = int(release_data.split(',')[-1])
        return 2010 <= year <= 2019


class SentimentFilter(Filter):
    filter_name = "SentimentFilter"

    def _init_communication(self, config):
        self.input_source = SuscriberExchange(
            "output_genre",
            routing_keys=[f"indie_shooter.{config.node_id}"],
            queue_name=f"{self.filter_name}_{config.node_id}",
        )
        self.output = PublisherUniformExchange(
            "output_sentiment",
            {
                "indie_positive": config.indie_positive_consumers,
                "shooter_negative_for_query_5": config.shooter_negative_for_query_5_consumers,
                "shooter_negative_for_language": config.shooter_negative_for_language_consumers
            }
        )

    def _process_data(self, data):
        review_info = ReviewInfoSimplified.from_dict(data)
        self._log(f"Processing data: {data}")
    
        serialized_data = json.dumps(data)
        if self._is_positive(review_info) and self._is_indie(review_info):
            self.output.send_message(serialized_data, "indie_positive")
        elif not self._is_positive(review_info) and self._is_shooter(review_info):
            self.output.send_message(serialized_data, "shooter_negative_for_query_5")
            self.output.send_message(serialized_data, "shooter_negative_for_language")


    def _is_positive(self, data):
        return data.score > 0
    
    def _is_indie(self, data):
        return 'Indie' in data.genres
    
    def _is_shooter(self, data):
        return 'Shooter' in data.genres

class LanguageFilter(Filter):
    filter_name = "LanguageFilter"

    def _init_communication(self, config):
        self.input_source = SuscriberExchange(
            "output_sentiment",
            routing_keys=[f"shooter_negative_for_language.{config.node_id}"],
            queue_name=f"{self.filter_name}_{config.node_id}",
        )
        self.output = PublisherUniformExchange(
            "output_language", {"language": config.language_consumers}
        )

    def _process_data(self, data):
        review_info = ReviewInfoSimplified.from_dict(data)
        self._log(f"Processing data: {data}")
        if self._is_english_lang(review_info.review_text):
            self.output.send_message(json.dumps(data))

    def _is_english_lang(self, text):
        language, _ = langid.classify(text)
        return language == "en"