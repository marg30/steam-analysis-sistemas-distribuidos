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
from common.state import ProcessState
from pathlib import Path

QUERY_NAME = "Query1 - Platforms"

class MDKeys(str, Enum):
    PROCESSED = "processed"
    TO_PROCESS = "to_process"
    ENDS_RECEIVED = "ends_received"
    UNIQUE_ENDS_RECEIVED = "unique_ends_received"
    TO_FORWARD = "to_forward"
    MSG_STATUS = "msg_status"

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

    def stop(self):
        self.__handle_sigterm(None, None)

    def __handle_sigterm(self, signum, frame):
        self.input_source.close()
        self.output_queue.close()
        self._run = False

    def __check_finished(self, meta_data):
        if meta_data.get("ends_received", 0) < self._pre_amount:
            return False
        return len(set(meta_data.get("unique_ends_received", []))) == self._pre_amount
        return True
        return meta_data["processed"] >= meta_data["to_process"]


    def __handle_finish(self, petition_id, sequence):
        with self._meta_data_storage.get(petition_id) as meta_data:
            if not self.__check_finished(meta_data):
                return
            results = self._storage.get_platforms(petition_id)
            data = {
                "query": QUERY_NAME,
                "petition_id": petition_id,
                "end": True,
                "results": {
                    "windows": results.windows,
                    "mac": results.mac,
                    "linux": results.linux,
                }
            }
            self.output_queue.send_message(json.dumps(data))
            logging.info("Finished processing petition %s", petition_id)
            self._storage.clear(petition_id)
            meta_data[MDKeys.MSG_STATUS.value][sequence] = ProcessState.FINISHED


    def _rollback_metadata(self, petition_id, metadata, sequence, data, is_end):
        if is_end:
            metadata[MDKeys.ENDS_RECEIVED.value] = max(metadata.get(MDKeys.ENDS_RECEIVED.value, 0) - 1, 0)
            metadata[MDKeys.TO_PROCESS.value] = max(metadata.get(MDKeys.TO_PROCESS.value, 0) - data["processed_records"], 0)
            current_ends = metadata.get(MDKeys.UNIQUE_ENDS_RECEIVED.value, [])
            if sequence in current_ends:
                current_ends.remove(sequence)
            metadata[MDKeys.UNIQUE_ENDS_RECEIVED.value] = current_ends
        else:
            metadata[MDKeys.PROCESSED.value] = max(metadata.get(MDKeys.PROCESSED.value, 0) - 1, 0)
            platforms = self._storage.get_platforms(petition_id)
            if platforms.last_modified_by == sequence:
                self._storage.decrease_platforms(petition_id, data)


    def _process_data(self, data):
        logging.info(f"Processing data: {data}")
        petition_id = str(data.pop("petition_id"))
        sequence = str(data.pop("sequence"))
        is_end = data.get("type") == "END"
        msg_status = self._meta_data_storage.get(petition_id).state.get(MDKeys.MSG_STATUS.value, {}).get(sequence, ProcessState.NOT_STARTED)
        logging.info(f"With status {msg_status}")
        if msg_status == ProcessState.FINISHED:
            logging.info(f"Message {sequence} for petition {petition_id} already processed")
            return
        if msg_status == ProcessState.RESULTS_STORED:
            logging.info(f"Message {sequence} for petition {petition_id} with results already stored")
            self.__handle_finish(petition_id, sequence)
            return


        # Step 1: Update metadata
        with self._meta_data_storage.get(petition_id) as meta_data:
            if msg_status == ProcessState.METADATA_STORED:
                logging.info(f"Message {sequence} for petition {petition_id} with metadata already stored")
                self._rollback_metadata(petition_id, meta_data, sequence, data, is_end)
            if is_end:
                meta_data[MDKeys.ENDS_RECEIVED.value] = meta_data.get(MDKeys.ENDS_RECEIVED.value, 0) + 1
                meta_data[MDKeys.TO_PROCESS.value] = meta_data.get(MDKeys.TO_PROCESS.value, 0) + data["processed_records"]
                meta_data[MDKeys.UNIQUE_ENDS_RECEIVED.value] = meta_data.get(MDKeys.UNIQUE_ENDS_RECEIVED.value, []) + [sequence]
            else:
                meta_data[MDKeys.PROCESSED.value] = meta_data.get(MDKeys.PROCESSED.value, 0) + 1
            meta_data[MDKeys.MSG_STATUS.value] = meta_data.get(MDKeys.MSG_STATUS.value, {})
            meta_data[MDKeys.MSG_STATUS.value][sequence] = ProcessState.METADATA_STORED

        # Step 2: Update platforms
        if not is_end:
            self._storage.bump_platforms(petition_id, data, last_modified_by=sequence)
            with self._meta_data_storage.get(petition_id) as meta_data:
                meta_data[MDKeys.MSG_STATUS.value][sequence] = ProcessState.RESULTS_STORED

        # Step 3: Check if petition is finished
        self.__handle_finish(petition_id, sequence)

    def run(self):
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
