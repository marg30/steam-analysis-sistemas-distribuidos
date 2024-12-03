from enum import Enum
import json
import signal
import logging
from pathlib import Path
from config import Query2Config
from mom.mom_exchange import SuscriberExchange, PublisherExchange
from storage.games import GameStorage
from common.storage.meta_data_storage import MetaDataStorage
from common.state import ProcessState

TOP_NUMBER = 10
QUERY_NAME = "Query2 - Top 10 Playtime"

class MDKeys(str, Enum):
    PROCESSED = "processed"
    TO_PROCESS = "to_process"
    ENDS_RECEIVED = "ends_received"
    UNIQUE_ENDS_RECEIVED = "unique_ends_received"
    TO_FORWARD = "to_forward"
    MSG_STATUS = "msg_status"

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
        self._meta_data_storage = MetaDataStorage()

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


    def __handle_finish(self, petition_id, sequence):
        with self._meta_data_storage.get(petition_id) as meta_data:
            if not self.__check_finished(meta_data):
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
            meta_data["msg_status"][sequence] = ProcessState.FINISHED

    def _process_data(self, data):
        petition_id = str(data.pop("petition_id"))
        for game in data["data"]:
            self._storage.save_game_data(petition_id, {
                "app_id":game["app_id"],
                "app_name":game["app_name"],
                "metric":game["metric"]
            })

    def _handle(self, data):
        petition_id = str(data["petition_id"])
        sequence = str(data["sequence"])
        is_end = data.get("type") == "END"
        msg_status = self._meta_data_storage.get(petition_id).state.get(MDKeys.MSG_STATUS.value, {}).get(sequence, ProcessState.NOT_STARTED)
        if msg_status == ProcessState.FINISHED:
            logging.info(f"Message {sequence} for petition {petition_id} already processed")
            return
        if msg_status == ProcessState.RESULTS_STORED:
            logging.info(f"Message {sequence} for petition {petition_id} with results already stored")
            self.__handle_finish(petition_id, sequence)
            return

        with self._meta_data_storage.get(petition_id) as meta_data:
            if msg_status == ProcessState.METADATA_STORED:
                logging.info(f"Message {sequence} for petition {petition_id} with metadata already stored")
                self._rollback_repeated(petition_id, meta_data, sequence, data, is_end)
            if is_end:
                meta_data[MDKeys.ENDS_RECEIVED.value] = meta_data.get(MDKeys.ENDS_RECEIVED.value, 0) + 1
                meta_data[MDKeys.TO_PROCESS.value] = meta_data.get(MDKeys.TO_PROCESS.value, 0) + data["processed_records"]
                meta_data[MDKeys.UNIQUE_ENDS_RECEIVED.value] = meta_data.get(MDKeys.UNIQUE_ENDS_RECEIVED.value, []) + [sequence]
            else:
                meta_data[MDKeys.PROCESSED.value] = meta_data.get(MDKeys.PROCESSED.value, 0) + 1
            meta_data[MDKeys.MSG_STATUS.value] = meta_data.get(MDKeys.MSG_STATUS.value, {})
            meta_data[MDKeys.MSG_STATUS.value][sequence] = ProcessState.METADATA_STORED

        if not is_end:
            self._process_data(data)
            with self._meta_data_storage.get(petition_id) as meta_data:
                meta_data[MDKeys.MSG_STATUS.value][sequence] = ProcessState.RESULTS_STORED

        self.__handle_finish(petition_id, sequence)

    def _rollback_repeated(self, _petition_id, metadata, sequence, msg_dict, is_end):
        if is_end:
            metadata[MDKeys.ENDS_RECEIVED.value] = max(metadata.get(MDKeys.ENDS_RECEIVED.value, 0) - 1, 0)
            metadata[MDKeys.TO_PROCESS.value] = max(metadata.get(MDKeys.TO_PROCESS.value, 0) - msg_dict["processed_records"], 0)
            current_ends = metadata.get(MDKeys.UNIQUE_ENDS_RECEIVED.value, [])
            if sequence in current_ends:
                current_ends.remove(sequence)
            metadata[MDKeys.UNIQUE_ENDS_RECEIVED.value] = current_ends
        else:
            metadata[MDKeys.PROCESSED.value] = max(metadata.get(MDKeys.PROCESSED.value, 0) - 1, 0)

    def run(self):
        """Start processing messages from the input queue."""
        logging.info("Starting Top 10 Playtime Accumulator...")
        while self._run:
            try:
                with self.input_source.next() as msg:
                    if msg is None:
                        continue
                    try:
                        data = json.loads(msg)
                        self._handle(data)
                    except Exception as e:
                        logging.error("Error parsing input message: %s, %s", e, msg, exc_info=True)
            except OSError as e:
                break
            except Exception as e:
                logging.error(f"[Error] {e}")
                continue
        logging.info("Top 10 Playtime Accumulator stopped.")
