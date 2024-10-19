import logging
from collections import defaultdict
import json
import langid
import logging
import math
from multiprocessing import Process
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
        self._to_forward = defaultdict(dict)
        self._ends_received = defaultdict(int)
        self._ends_sent = set()

    def _init_communication(self, config):
        raise NotImplementedError("This method should be implemented by subclasses")

    def _process_data(self, serialized_data):
        raise NotImplementedError("This method should be implemented by subclasses")

    def end_handling_key(self, data):
        return data["petition_id"]

    def _to_forward_keys(self, data):
        return self.output._routing_keys()

    def _handle_end_message(self, data):
        end_handling_key = self.end_handling_key(data)
        self._ends_received[end_handling_key] += 1

        # Update to process amount
        if self._to_process[end_handling_key] == math.inf:
            self._to_process[end_handling_key] = 0
        self._to_process[end_handling_key] += data["processed_records"]

        previous_processes = 1 if "check_year" in data else self._previous_processes_amount
        self._log(f"END - {self._ends_sent} {end_handling_key} : {data} - {self._to_process[end_handling_key]} - {self._processed[end_handling_key]}")
        if (
            end_handling_key not in self._ends_sent
            and self._ends_received[end_handling_key] == previous_processes
            and self._to_process[end_handling_key] == self._processed[end_handling_key]
        ):
            # TODO: This could fails with fewer messages than consumer processes
            msgs = {key: json.dumps({
                "petition_id": data["petition_id"],
                "processed_records": self._to_forward[data["petition_id"]].get(key, 0),
                "type": "END"
            }) for key in self._to_forward_keys(data)}
            self._log(f"Sent ENDs to: {msgs.keys()}")
            self.output.send_messages(msgs)
            self._ends_sent.add(end_handling_key)
            self._log(f"Total records: {self._processed[end_handling_key]}.")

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
                    self._log(f"Received message: {encoded_msg}", level=logging.DEBUG)
                    data = json.loads(encoded_msg)
                    if data.get('type') == 'END':
                        self._log("Received end message")
                        self._handle_end_message(data)
                    else:
                        self._processed[self.end_handling_key(data)] += 1
                        self._process_data(data)
        self._log("Filter terminated.")
        self.close()

    def _output_message(self, data, topic):
        try:
            if isinstance(data, dict):
                output_data = json.dumps(data)
            else:
                output_data = json.dumps(data.__dict__)
            self._log(f"Sending message: {output_data}", level=logging.DEBUG)
            key = self.output.send_message(output_data, topic)
        except Exception as e:
            self._log(f"Error sending message: {e}")
            raise e
        petition_id = data["petition_id"]
        processed = self._to_forward[petition_id].get(key, 0) + 1
        self._to_forward[petition_id][key] = processed

class GenreFilter(Filter):
    filter_name = "GenreFilter"

    def end_handling_key(self, data):
        return (
            str(data["petition_id"])+"_year"
            if data.get("type") == 'genre_games' or 'check_year' in data
            else data["petition_id"]
        )

    def _init_communication(self, config):
        self.input_source = SuscriberExchange(
            "genre_filter",
            routing_keys=[f"genre.{config.node_id}"],
            queue_name=f"{self.filter_name}_{config.node_id}",
        )
        self.output = PublisherUniformExchange(
            "output_genre",
            {"indie_shooter": config.indie_shooter_consumers, "indie": config.indie_consumers}
        )

    def _to_forward_keys(self, data):
        if data.get("type") == 'genre_games' or 'check_year' in data:
            return list(filter(lambda k: "shooter" not in  k, self.output._routing_keys()))
        return list(filter(lambda k: "shooter" in  k, self.output._routing_keys()))

    def _process_data(self, data):
        if data["type"] == "genre_games" or 'check_year' in data:
            self._send_indie_game_message(data)
        else:
            self._send_indie_shooter_message(data)

    def _send_indie_game_message(self, data):
        """Send a message if the game genre is indie."""
        data["games"] = list(filter(lambda x: "Indie" in x["genres"], data["games"]))
        if len(data["games"]):
            data["type"] = "indie_games"
            self._output_message(data, 'indie')

    def _send_indie_shooter_message(self, data):
        """Send a message for indie or shooter genres."""
        data["reviews"] = list(filter(lambda x: any(genre in x["genres"] for genre in ["Indie", "Action"]), data["reviews"]))
        if len(data["reviews"]):
            data["type"] = "inde_shooter_games"
            self._output_message(data, 'indie_shooter')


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
        data["games"] = list(filter(lambda x: self._is_from_10s_decade(x["release_date"]), data["games"]))
        if len(data["games"]):
            data["type"] = "10s_decade_games"
            self._output_message(data, 'year')

    def _is_from_10s_decade(self, release_data):
        try:
            aux = release_data.split(',')
            if len(aux) == 2:
                year = int(aux[-1])
            else:
                year = int(aux[0].split(' ')[-1])
            return 2010 <= year <= 2019
        except Exception as e:
            self._log(f"Error parsing release date: {e}, {release_data}")
            return False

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
        positive_indie_data = data.copy()
        positive_indie_data["reviews"] = list(filter(lambda x: self._is_positive(x) and self._is_indie(x), data["reviews"]))
        if len(positive_indie_data["reviews"]):
            self._log(f"Positive indie review found, sending message.")
            self._output_message(data, "indie_positive")

        negative_shooter_data = data.copy()
        negative_shooter_data["reviews"] = list(filter(lambda x: not self._is_positive(x) and self._is_shooter(x), data["reviews"]))
        if len(negative_shooter_data["reviews"]):
            self._log(f"Negative shooter review found, sending messages.")
            self._output_message(data, "shooter_negative_for_query_5")
            self._output_message(data, "shooter_negative_for_language")

    def _is_positive(self, data):
        return data["score"] > 0
    
    def _is_indie(self, data):
        return 'Indie' in data["genres"]
    
    def _is_shooter(self, data):
        return 'Action' in data["genres"]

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
        data["reviews"] = list(filter(lambda x: self._is_english_lang(x["review_text"]), data["reviews"]))
        if len(data["reviews"]):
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

    def _process_data(self, data):
        # TODO: this may accumulate in local storage
        # and then maybe send only one message?
        result = defaultdict(int)
        for platforms in data["games"]:
            for key, value in platforms.items():
                result[key] += 1 if value == "True" else 0
        result["petition_id"] = data["petition_id"]
        self._output_message(result, 'language')
