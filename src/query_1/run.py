from collections import defaultdict
from enum import Enum
import json
import signal
import logging
import random
import sys

from mom.mom_exchange import SuscriberExchange, PublisherExchange
from config import Query1Config
from storage.platforms import PlatformsStorage
from common.storage.meta_data_storage import MetaDataStorage
from pathlib import Path

QUERY_NAME = "Query1 - Platforms"

class ProcessState(int, Enum):
    """Enum to represent the state of a petition."""
    NOT_STARTED = 0
    METADATA_STORED = 1
    RESULTS_STORED = 2
    FINISHED = 3

    def __eq__(self, other):
        if isinstance(other, int):
            return self.value == other
        if not isinstance(other, ProcessState):
            return False
        return self.value == other.value

class Run:

    def __init__(self, config: Query1Config):
        self.input_source = SuscriberExchange(
            "output_platform",
            routing_keys=[f"platform.1"],
            queue_name=f"Query1_1",
        )
        self.output_queue = PublisherExchange(
            "results",
            sharding_fn=lambda x: str(json.loads(x)["petition_id"]),
        )
        self._run = True
        self._pre_amount = config.pre_amount
        signal.signal(signal.SIGTERM, self.__handle_sigterm)
        self._storage = PlatformsStorage(Path("/"))
        self._expected_ends = config.pre_amount
        self._meta_data_storage = MetaDataStorage(Path("/meta_data"))


    def __handle_sigterm(self, signum, frame):
        self.input_source.close()
        self.output_queue.close()
        self._run = False

    def __check_finished(self, petition_id):
        meta_data = self._meta_data_storage.get_meta_data_for_petition(petition_id)
        if meta_data.ends_received < self._pre_amount:
            return False
        return meta_data.processed >= meta_data.to_process


    def __handle_finish(self, petition_id):
        finished = self.__check_finished(petition_id)
        if finished:
            print(f"{self._storage.get_platforms(petition_id)}")
            data = {
                "query": QUERY_NAME,
                "petition_id": petition_id,
                "end": True,
                "results": self._storage.get_platforms(petition_id).dict()
            }
            self.output_queue.send_message(json.dumps(data))
            logging.info("Finished processing petition %s", petition_id)
            self._storage.clear(petition_id)
            self._meta_data_storage.clear_petition(petition_id)


    def _handle_end_message(self, data):
        petition_id = data["petition_id"]
        self._meta_data_storage.update_with_end_information(petition_id, data["processed_records"])
        self.__handle_finish(petition_id)

    def _rollback_metadata(self, petition_id, sequence, data, is_end):
        if is_end:
            self._meta_data_storage.update_with_end_information(petition_id, (-data["processed_records"]))
        else:
            self._meta_data_storage.decrease_processed(petition_id)
            platforms = self._storage.get_platforms(petition_id)
            if platforms.last_modified_by == sequence:
                self._storage.decrease_platforms(petition_id, data)


    def _process_data(self, data):
        petition_id = str(data.pop("petition_id"))
        sequence = str(data.pop("sequence"))
        is_end = data.get("type") == "END"
        msg_status = self._meta_data_storage.get_status(petition_id, sequence)
        if msg_status == ProcessState.FINISHED:
            logging.info(f"Message {sequence} for petition {petition_id} already processed")
            return
        elif msg_status == ProcessState.METADATA_STORED:
            logging.info(f"Message {sequence} for petition {petition_id} with metadata already stored")
            self._rollback_metadata(petition_id, sequence, data, is_end)
        elif msg_status == ProcessState.RESULTS_STORED:
            logging.info(f"Message {sequence} for petition {petition_id} with results already stored")
            self.__handle_finish(petition_id)
            self._meta_data_storage.update_status(petition_id, sequence, ProcessState.FINISHED)
            self._meta_data_storage.store()
            return

        # Step 1: Update metadata
        if is_end:
            self._meta_data_storage.update_with_end_information(petition_id, data["processed_records"])
        else:
            self._meta_data_storage.increase_processed(petition_id)
        self._meta_data_storage.update_status(petition_id, sequence, ProcessState.METADATA_STORED)
        self._meta_data_storage.store()

        # Step 2: Update platforms
        if not is_end:
            self._storage.bump_platforms(petition_id, data, last_modified_by=sequence)
            self._meta_data_storage.update_status(petition_id, sequence, ProcessState.RESULTS_STORED)
            self._meta_data_storage.store()

        # Step 3: Check if petition is finished
        self.__handle_finish(petition_id)
        self._meta_data_storage.update_status(petition_id, sequence, ProcessState.FINISHED)
        self._meta_data_storage.store()

    def __call__(self):
        while self._run:
            try:
                with self.input_source.next() as msg:
                    if msg is None:
                        continue
                    try:
                        data = json.loads(msg)
                        logging.info(f"[Petition {data['petition_id']}] Sequence {data.get('sequence', 'N/A')}")
                        self._process_data(data)
                    except Exception as e:
                        logging.error("Error parsing input message: %s, %s", e, msg, exc_info=True)
            except OSError as e:
                break
            except Exception as e:
                logging.error(f"[Error] {e}")
                continue
