from collections import defaultdict
import json
import signal
import logging

from mom.mom_exchange import SuscriberExchange, PublisherExchange
from config import Query1Config
from storage.platforms import PlatformsStorage
from common.storage.meta_data_storage import MetaDataStorage
from pathlib import Path

QUERY_NAME = "Query1 - Platforms"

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

    def _process_data(self, data):
        petition_id = str(data.pop("petition_id"))
        sequence = data.pop("sequence")
        self._storage.bump_platforms(petition_id, data)
        self.__handle_finish(petition_id)

    def __call__(self):
        while self._run:
            try:
                with self.input_source.next() as msg:
                    if msg is None:
                        continue
                    try:
                        data = json.loads(msg)
                        logging.info(f"[Petition {data['petition_id']}] Sequence {data.get('sequence', 'N/A')}")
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
