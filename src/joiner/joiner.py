"""Module that contains the joiner process"""
import logging
import json
import traceback
from enum import Enum

from common.state import ProcessState
from common.storage.meta_data_storage import MetaDataStorage
from models import JoinedData, End
from mom.uniform_exchange import PublisherUniformExchange
from mom.mom_exchange import SuscriberExchange
from storage.game_storage import GameStorage, GameStorageKeys


class MDKeys(Enum):
    msg_status="msg_status"
    processed="processed"
    to_process="to_process"
    ends_received="ends_received"
    to_forward="to_forward"
    ends_sent="ends_sent"


class Joiner():
    """Class that represents the process that joins games and reviews"""
    def __init__(
        self,
        node_id: int,
        routing_key: str,
        output_name: str,
        data_dir: str,
        pre_amount: int,
        post_amount: int,
    ):
        self._run = True
        self._input_queue = SuscriberExchange(
            "joiner_exchange", # TODO: pls stop hardcoding this
            routing_keys=["games", routing_key],
            queue_name=f"joiner_{node_id}",
        )
        self._output_queue = PublisherUniformExchange(
            output_name,
            {"genre": post_amount},
        )
        self._storage = GameStorage(data_dir)

        self.storage = MetaDataStorage()
        self._previous_processes_amount = pre_amount
        self._handlers = {
            "GAMES": self._handle_game,
            "REVIEWS": self._handle_review,
            "END": self._handle_end
        }

    def stop(self):
        self._run = False  # Stop the main loop
        self._input_queue.stop()

    def cleanup(self):
        """Cleanup resources and connections."""
        self._input_queue.close()
        self._output_queue.close()

    def run(self):
        """Main loop of the joiner"""
        try:
            while self._run:
                with self._input_queue.next() as encoded_msg:
                    if encoded_msg is None:
                        break
                    data = json.loads(encoded_msg)
                    self._handle(data)
                self.storage.clear()
        except Exception as e:
            logging.error(f"Error in joiner run loop: {e}, traceback: {traceback.format_exc()}")
        finally:
            self.cleanup()  # Ensure cleanup on exit
            logging.debug("Joiner run loop exited.")
    
    def _handle(self, msg):
        msg_type = msg["type"].upper()
        if msg_type not in self._handlers:
            raise ValueError(f"Unknown entity type: {msg_type}")
        self._handlers[msg_type](msg)

    def _handle_game(self, games_msg: dict):
        petition_id = str(games_msg["petition_id"])
        sequence = str(games_msg["sequence"])
        with self.storage.get(petition_id) as metadata:
            metadata[MDKeys.msg_status.value] = metadata.get(MDKeys.msg_status.value, {})
            status = metadata[MDKeys.msg_status.value].get(sequence, ProcessState.NOT_STARTED)
            if status == ProcessState.FINISHED:
                logging.info(f"Message {games_msg['sequence']} for petition {petition_id} already processed")
                return
            elif status != ProcessState.METADATA_STORED:
                metadata[MDKeys.processed.value] = metadata.get(MDKeys.processed.value, 0) + 1
            metadata[MDKeys.msg_status.value][sequence] = ProcessState.METADATA_STORED

        with self.storage.get(petition_id) as metadata:
            for game in games_msg["games"]:
                self._storage.save_game(petition_id, game)
            metadata[MDKeys.msg_status.value] = metadata.get(MDKeys.msg_status.value, {})
            metadata[MDKeys.msg_status.value][sequence] = ProcessState.FINISHED

    def _handle_end(self, end: End):
        logging.info(f"Received end message: {end}")
        petition_id = str(end["petition_id"])
        sequence = str(end["sequence"])

        if self.storage.get(petition_id).state.get(MDKeys.msg_status.value, {}).get(sequence, ProcessState.NOT_STARTED) == ProcessState.FINISHED:
            logging.info(f"Message {end['sequence']} for petition {end['petition_id']} already processed")
            return

        with self.storage.get(petition_id) as metadata:
            metadata[MDKeys.msg_status.value] = metadata.get(MDKeys.msg_status.value, {})
            status = metadata[MDKeys.msg_status.value].get(sequence, ProcessState.NOT_STARTED)
            if status == ProcessState.NOT_STARTED:
                metadata[MDKeys.to_process.value] = metadata.get(MDKeys.to_process.value, 0) + end["processed_records"]
                metadata[MDKeys.ends_received.value] = metadata.get(MDKeys.ends_received.value, 0) + 1
                metadata[MDKeys.msg_status.value][sequence] = ProcessState.METADATA_STORED

        with self.storage.get(petition_id) as metadata:
            self._check_and_handle_petition_finish(petition_id, sequence)
            metadata[MDKeys.msg_status.value][sequence] = ProcessState.FINISHED

    def _handle_review(self, reviews_msg: dict):
        petition_id = str(reviews_msg["petition_id"])
        sequence = str(reviews_msg["sequence"])

        if self.storage.get(petition_id).state.get(MDKeys.msg_status.value, {}).get(sequence, ProcessState.NOT_STARTED) == ProcessState.FINISHED:
            logging.info(f"Message {reviews_msg['sequence']} for petition {petition_id} already processed")
            return

        joined_reviews = []
        game_ids = set(map(lambda x: x["app_id"], reviews_msg["reviews"]))
        games_info = {
            app_id: self._storage.get(GameStorageKeys.from_fields(petition_id, app_id))
            for app_id in game_ids
        }
        for review in reviews_msg["reviews"]:
            review_app_id = review["app_id"]
            if review_app_id not in games_info or games_info[review_app_id] is None:
                continue
            joined_reviews.append(JoinedData.dict(petition_id, games_info[review_app_id], review))
        key = self._output_queue.send_message(json.dumps(
            {
                "petition_id": petition_id,
                "type": "joiner_reviews",
                "reviews": joined_reviews,
                "sequence": sequence,
            }
        ))

        with self.storage.get(petition_id) as metadata:
            metadata[MDKeys.processed.value] = metadata.get(MDKeys.processed.value, 0) + 1
            metadata[MDKeys.to_forward.value] = metadata.get(MDKeys.to_forward.value, {})
            metadata[MDKeys.to_forward.value][key] = metadata[MDKeys.to_forward.value].get(key, 0) + 1
            self._check_and_handle_petition_finish(petition_id, sequence)
            metadata[MDKeys.msg_status.value][sequence] = ProcessState.FINISHED

    def _check_and_handle_petition_finish(self, petition_id: int, sequence: int):
        if self._ready_to_send_end(petition_id, self._previous_processes_amount):
            # TODO: This could fails with fewer messages than consumer processes
            with self.storage.get(petition_id) as metadata:
                to_forward = metadata.get(MDKeys.to_forward.value, {})
                msgs = {
                    key: json.dumps(
                        {
                            "type": "END",
                            "petition_id": petition_id,
                            "processed_records": to_forward.get(key, 0),
                            "sequence": f"{sequence}-{key}",
                        }
                    )
                    for key in self._output_queue._routing_keys()
                }
                self._output_queue.send_messages(msgs)
                ends_sent = set(metadata.get(MDKeys.ends_sent.value, []))
                ends_sent.add(petition_id)
                metadata[MDKeys.ends_sent.value] = list(ends_sent)
                logging.info(f"[{petition_id}] Total records: {metadata[MDKeys.processed.value]} - ends sent: {ends_sent}")
                #self._ends_sent.remove(petition_id) # TODO: this is strange he

    def _ready_to_send_end(self, petition_id, previous_processes):
        metadata = self.storage.get(petition_id).state
        logging.info(f"Checking if petition {petition_id} is ready to send end message")
        logging.info(f"Ends received: {metadata.get(MDKeys.ends_received.value, 0)} - Previous processes: {previous_processes}")
        logging.info(f"Processed: {metadata.get(MDKeys.processed.value, 0)} - To process: {metadata.get(MDKeys.to_process.value, 0)}")
        return (
            metadata.get(MDKeys.ends_received.value) == previous_processes
            and metadata.get(MDKeys.processed.value) == metadata.get(MDKeys.to_process.value) # TODO : maybe >=
        )
