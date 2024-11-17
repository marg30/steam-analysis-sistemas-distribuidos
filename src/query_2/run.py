from collections import defaultdict
import json
import signal
import logging
from pathlib import Path
from config import Query2Config
from mom.mom_exchange import SuscriberExchange, PublisherExchange
from storage.games import GameStorage
from common.storage.meta_data_storage import MetaDataStorage

TOP_NUMBER = 10
QUERY_NAME = "Query2 - Top 10 Playtime"

class Top10PlaytimeQuery:

    def __init__(self, config: Query2Config):
        self.input_source = SuscriberExchange(
            "query_2_input",
            routing_keys=[f"{config.node_id}"],
            queue_name=f"Query2_{config.node_id}",
        )
        self.output_queue = PublisherExchange(
            "results",
            sharding_fn=lambda x: str(json.loads(x)["petition_id"]),
        )
        self._run = True
        self._pre_amount = config.pre_amount
        self._storage = GameStorage(Path("/data"))
        signal.signal(signal.SIGTERM, self.__handle_sigterm)
        self._expected_ends = config.pre_amount
        self._meta_data_storage = MetaDataStorage(Path("/meta_data"))


    def __handle_sigterm(self, signum, frame):
        """Handle the SIGTERM signal to gracefully shutdown."""
        self.input_source.close()
        self.output_queue.close()
        self._run = False

    def __check_finished(self, petition_id):
        logging.info("Checking if petition %s is finished", petition_id)
        meta_data = self._meta_data_storage.get_meta_data_for_petition(petition_id)
        if meta_data.ends_received < self._pre_amount:
            return False
        return meta_data.processed >= meta_data.to_process


    def __handle_finish(self, petition_id):
        finished = self.__check_finished(petition_id)
        if not finished:
            logging.info("Petition %s is not finished yet", petition_id)
            return
        results = self._storage.get_highest_playtime_games(petition_id, TOP_NUMBER)
        data = {
            "query": QUERY_NAME,
            "petition_id": petition_id,
            "end": True,
            "results": [game.app_name for game in results],
        }
        self.output_queue.send_message(json.dumps(data))
        logging.info("Finished processing petition %s", petition_id)
        self._storage.clear(petition_id)
        self._meta_data_storage.clear_petition(petition_id)


    def _handle_end_message(self, data):
        logging.info("Handling end message: %s", data)
        petition_id = data["petition_id"]
        self._meta_data_storage.increase_to_process(petition_id, data["processed_records"])
        self._meta_data_storage.increase_ends_received(petition_id)
        self.__handle_finish(petition_id)

    def _process_data(self, data):
        logging.info("Processing data: %s", data)
        petition_id = str(data.pop("petition_id"))
        for game in data["data"]:
            self._storage.save_game_data(petition_id, {
                "app_id":game["app_id"],
                "app_name":game["name"],
                "metric":game["average_playtime"]
            })
        self.__handle_finish(petition_id)

    def __call__(self):
        """Start processing messages from the input queue."""
        logging.info("Starting Top 10 Playtime Accumulator...")
        while self._run:
            try:
                with self.input_source.next() as msg:
                    if msg is None:
                        continue
                    try:
                        data = json.loads(msg)
                        if data.get('type') == 'END':
                            self._handle_end_message(data)
                        else:
                            self._meta_data_storage.increase_processed(data['petition_id'])
                            self._process_data(data)
                    except Exception as e:
                        logging.error("Error parsing input message: %s, %s", e, msg, exc_info=True)
            except OSError as e:
                break
            except Exception as e:
                logging.error(f"[Error] {e}")
                continue
        logging.info("Top 10 Playtime Accumulator stopped.")
