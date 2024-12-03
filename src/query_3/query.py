from enum import Enum
import json
import signal
import logging
from pathlib import Path
from mom.mom_queue import MOMQueue
from mom.mom_exchange import MOMExchange
from storage.games import GameStorage
from common.storage.meta_data_storage import MetaDataStorage

QUERY_NAME = "Query3 - Top 5 Positive Indie Games"

class MDKeys(str, Enum):
    PROCESSED = "processed"
    TO_PROCESS = "to_process"
    ENDS_RECEIVED = "ends_received"
    UNIQUE_ENDS_RECEIVED = "unique_ends_received"
    TO_FORWARD = "to_forward"

class TopReviewsAccumulator:

    def __init__(
            self, 
            input_source: MOMExchange, 
            output_queue: MOMQueue,
            top_number: int,
            pre_amount: int
    ):
        self.input_source = input_source
        self.output_queue = output_queue
        self.top_number = top_number
        self._run = True
        self._pre_amount = pre_amount
        self._storage = GameStorage(Path("/data"))
        self._meta_data_storage = MetaDataStorage(Path("/meta_data"))
        signal.signal(signal.SIGTERM, self.__handle_sigterm)

    def stop(self):
        self.__handle_sigterm(None, None)

    def __handle_sigterm(self, signum, frame):
        """Handle the SIGTERM signal to gracefully shutdown."""
        self.input_source.close()
        self.output_queue.close()
        self._run = False

    def __check_finished(self, metadata):
        if metadata.get("ends_received", 0) < self._pre_amount:
            return False
        logging.info(f"------------Ends received: {metadata.get('unique_ends_received', [])}")
        return len(set(metadata.get("unique_ends_received", []))) == self._pre_amount
        return metadata["processed"] >= metadata["to_process"]

    def __handle_finish(self, petition_id):
        with self._meta_data_storage.get(petition_id) as meta_data:
            if not self.__check_finished(meta_data):
                return
            results = self._storage.get_most_reviews_games(petition_id, self.top_number)
            data = {
                "query": QUERY_NAME,
                "petition_id": petition_id,
                "end": True,
                "results": [game.app_name for game in results],
            }
            self.output_queue.send_message(json.dumps(data))
            logging.info("Finished processing petition %s", petition_id)
            self._storage.clear(petition_id)

    def __handle_end(self, petition_id, sequence, n):
        with self._meta_data_storage.get(petition_id) as meta_data:
            meta_data[MDKeys.ENDS_RECEIVED.value] = meta_data.get(MDKeys.ENDS_RECEIVED.value, 0) + 1
            meta_data[MDKeys.TO_PROCESS.value] = meta_data.get(MDKeys.TO_PROCESS.value, 0) + n
            meta_data[MDKeys.UNIQUE_ENDS_RECEIVED.value] = meta_data.get(MDKeys.UNIQUE_ENDS_RECEIVED.value, []) + [sequence]
        self.__handle_finish(petition_id)

    def __handle(self, msg_dict):
        """Process a game message and update storage."""
        petition_id = str(msg_dict.pop("petition_id"))
        sequence = str(msg_dict.pop("sequence"))
        if "type" in msg_dict and msg_dict["type"] == "END":
            self.__handle_end(petition_id, sequence, msg_dict["processed_records"])
        else:
            # Update the game reviews in storage
            self._storage.save_game_data(petition_id, msg_dict["data"])
            with self._meta_data_storage.get(petition_id) as meta_data:
                meta_data[MDKeys.PROCESSED.value] = meta_data.get(MDKeys.PROCESSED.value, 0) + 1

    def run(self):
        """Start processing messages from the input queue."""
        logging.info("Starting Top Reviews Accumulator...")
        while self._run:
            try:
                with self.input_source.next() as msg:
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
        logging.info("Top Reviews Accumulator stopped.")
