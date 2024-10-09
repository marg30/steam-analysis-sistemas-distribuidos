import base64
import csv
import logging
from collections import defaultdict
import json
import langid
import logging
import math
from multiprocessing import Process
from models import GameInfoSimplified, ReviewInfoSimplified
from mom.mom_exchange import SuscriberExchange
from mom.uniform_exchange import PublisherUniformExchange

class Filter(Process):

    def __init__(
        self,
        config,
        pre_amount: int,
    ):
        super().__init__()
        self.node_id = config.node_id
        self._run = True
        self.input_source = None
        self.output = None
        self._init_communication(config)

        # END handle related variables
        self._processed = defaultdict(int)
        self._previous_processes_amount = pre_amount
        self._to_process = defaultdict(lambda: math.inf)
        self._to_forward = defaultdict(int)
        self._ends_received = defaultdict(int)
        self._ends_sent = set()

    def _init_communication(self, config):
        raise NotImplementedError("This method should be implemented by subclasses")

    def _process_data(self, serialized_data):
        raise NotImplementedError("This method should be implemented by subclasses")

    def _handle_end_message(self, data):
        self._log(f"Received end message......")
        self._ends_received[data['petition_id']] += 1
        self._log(f"Ends received: {self._ends_received}")
        self._log(f"Previous processes amount: {self._previous_processes_amount}")
        self._log(f"Processed: {self._processed}")
        self._log(f"Data: {data}")
        if self._to_process[data['petition_id']] == math.inf:
            self._to_process[data['petition_id']] = 0
        self._to_process[data['petition_id']] += data["processed_records"]
        self._log(f"To process: {self._to_process}")
        self._log(f"To forward: {self._to_forward}")
        self._log(f"Ends sent: {self._ends_sent}")
        petition_id = data['petition_id']
        if (
            petition_id not in self._ends_sent
            and self._ends_received[petition_id] == self._previous_processes_amount
            and self._to_process[petition_id] == self._processed[petition_id]
        ):
            # TODO: This could fails with fewer messages than consumer processes
            msgs = {key: json.dumps({"petition_id": petition_id, "processed_records": self._to_forward[key], "type": "END"}) for key in self._to_forward}
            self.output.send_messages(msgs)
            self._ends_sent.add(petition_id)
            self._log("Total records: %s", self._processed[petition_id])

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
                        self._processed[data['petition_id']] += 1
                        self._process_data(data)
        self._log("Filter terminated.")
        self.close()

    def _output_message(self, data, topic):
        try:
            if isinstance(data, dict):
                output_data = json.dumps(data)
            else:
                output_data = json.dumps(data.__dict__)
            self._log(f"Sending message: {output_data}")
            key = self.output.send_message(output_data, topic)
        except Exception as e:
            self._log(f"Error sending message: {e}")
            raise e
        self._to_forward[key] += 1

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
            self._output_message(msg, 'indie')

    def _send_indie_shooter_message(self, data):
        """Send a message for indie or shooter genres."""
        if any(genre in data['genres'] for genre in ['Indie', 'Shooter']):
            self._log(f"Indie or Shooter found, sending sentiment message.")
            msg = ReviewInfoSimplified.from_dict(data)
            self._output_message(msg, 'indie_shooter')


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
            self._output_message(game_info, 'year')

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
        if self._is_positive(review_info) and self._is_indie(review_info):
            self._log(f"Positive indie review found, sending message.")
            self._output_message(data, "indie_positive")
        elif not self._is_positive(review_info) and self._is_shooter(review_info):
            self._log(f"Negative shooter review found, sending messages.")
            self._output_message(data, "shooter_negative_for_query_5")
            self._output_message(data, "shooter_negative_for_language")
        self._log(f"Data processed: {data}")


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
            self._output_message(data, 'language')

    def _is_english_lang(self, text):
        language, _ = langid.classify(text)
        return language == "en"

class PlatformFilter(Filter):
    filter_name = "PlatformFilter"

    def _init_communication(self, config):
        self.input_source = SuscriberExchange(
            "platform_filter",
            routing_keys=[f"games.{config.node_id}"],
            queue_name=f"{self.filter_name}_{config.node_id}",
        )
        self.output = PublisherUniformExchange(
            "output_platform", {"platform": config.platform_consumers}
        )
    
    def _process_game(self, petition_id, windows, mac, linux):
        data = {
            "petition_id": petition_id,
            "windows": windows,
            "mac": mac,
            "linux": linux,
        }
        logging.info(f"[DEBUG] {data}")
        self._output_message(data, 'language')

    def _process_data(self, data):
        petition_id = data["petition_id"]
        game_data = base64.b64decode(data["game"].encode("utf-8")).decode()
        print(game_data)
        parsed_data = next(csv.reader([game_data], delimiter=',', quotechar='"'))
        self._process_game(petition_id, *parsed_data[17:20])
