from enum import Enum
import json
import signal
import logging
from collections import defaultdict
from pathlib import Path
from mom.mom_queue import MOMQueue
from storage.games import GameStorage
from common.storage.meta_data_storage import MetaDataStorage


QUERY_NAME = "Query5 - Negative Shooters 90 Percentile"

class MDKeys(str, Enum):
    PROCESSED = "processed"
    TO_PROCESS = "to_process"
    ENDS_RECEIVED = "ends_received"
    UNIQUE_ENDS_RECEIVED = "unique_ends_received"
    TO_FORWARD = "to_forward"

class PercentileReviewsAccumulator:

    def __init__(
        self,
        input_queue: MOMQueue,
        output_queue: MOMQueue,
        target_percentile: float,
        pre_amount: int,
    ):
        self.input_queue = input_queue
        self.output_queue = output_queue
        self.target_percentile = target_percentile
        self._pre_amount = pre_amount
        self._run = True
        self._storage = GameStorage(Path("/data"))
        self._meta_data_storage = MetaDataStorage(Path("/meta_data"))
        signal.signal(signal.SIGTERM, self.__handle_sigterm)

    def stop(self):
        self.__handle_sigterm(None, None)

    def __handle_sigterm(self, signum, frame):
        """Handle the SIGTERM signal to gracefully shutdown."""
        self._run = False
        self.input_queue.close()
        self.output_queue.close()

    def __check_finished(self, meta_data):
        logging.info("Checking if petition is finished")
        logging.info(meta_data)
        if meta_data.get("ends_received", 0) < self._pre_amount:
            return False
        logging.info(f"------------Ends received: {meta_data.get('unique_ends_received', [])}")
        return len(set(meta_data.get("unique_ends_received", []))) == self._pre_amount
        return meta_data["processed"] >= meta_data["to_process"]


    def __handle_finish(self, petition_id):
        with self._meta_data_storage.get(petition_id) as meta_data:
            if not self.__check_finished(meta_data):
                return
            results = self._storage.get_games_in_percentile(petition_id, self.target_percentile)
            data = {
                "query": QUERY_NAME,
                "petition_id": petition_id,
                "end": True,
                "results": [game.app_name for game in results],
            }
            self.output_queue.send_message(json.dumps(data))
            logging.info("Finished processing petition %s", petition_id)
            self._storage.clear(petition_id)


    def __handle(self, msg_dict):
        """Process a game playtime message and update storage."""
        petition_id = str(msg_dict.pop("petition_id"))
        sequence = str(msg_dict.pop("sequence"))
        if "type" in msg_dict and msg_dict["type"] == "END":
            with self._meta_data_storage.get(petition_id) as meta_data:
                meta_data[MDKeys.ENDS_RECEIVED.value] = meta_data.get(MDKeys.ENDS_RECEIVED.value, 0) + 1
                meta_data[MDKeys.TO_PROCESS.value] = meta_data.get(MDKeys.TO_PROCESS.value, 0) + msg_dict["processed_records"]
                meta_data[MDKeys.UNIQUE_ENDS_RECEIVED.value] = meta_data.get(MDKeys.UNIQUE_ENDS_RECEIVED.value, []) + [sequence]
        else:
            self._storage.save_game_data(petition_id, msg_dict["data"])
            with self._meta_data_storage.get(petition_id) as meta_data:
                meta_data[MDKeys.PROCESSED.value] = meta_data.get(MDKeys.PROCESSED.value, 0) + 1

        self.__handle_finish(petition_id)


    def run(self):
        """Start processing messages from the input queue."""
        logging.info("Starting Negative Shooters 90 Percentile Accumulator...")
        while self._run:
            try:
                with self.input_queue.next() as msg:
                    if msg is None:
                        break
                    try:
                        msg_dict = json.loads(msg)
                        self.__handle(msg_dict)
                    except Exception as e:
                        logging.error("Error parsing input message: %s, %s", e, msg, exc_info=True)
            except OSError as e:
                break
            except Exception as e:
                logging.error(f"[Error] {e}")
                continue
        logging.info("Negative Shooters 90 Percentile Accumulator stopped.")
