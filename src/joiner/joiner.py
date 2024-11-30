"""Module that contains the joiner process"""
import logging
from pathlib import Path
import json

from mom.uniform_exchange import PublisherUniformExchange
from mom.mom_exchange import SuscriberExchange
from models import JoinedData, End
from storage.game_storage import GameStorage, GameStorageKeys
from common.storage.meta_data_storage import MetaDataStorage
from common.state import ProcessState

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

        self._meta_data_storage = MetaDataStorage(Path("/meta_data"))
        self._previous_processes_amount = pre_amount
        self._ends_sent = set()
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

    def _clear_finished_petitions(self):
        petitions_to_clear = self._meta_data_storage.get_petitions_to_clear()
        for petition_id in petitions_to_clear:
            self._storage.clear(petition_id)
            self._meta_data_storage.rm_from_clear(petition_id)
            self._meta_data_storage.clear_petition(petition_id)
        self._meta_data_storage.store()

    def run(self):
        """Main loop of the joiner"""
        try:
            while self._run:
                with self._input_queue.next() as encoded_msg:
                    if encoded_msg is None:
                        break
                    data = json.loads(encoded_msg)
                    self._handle(data)
                self._clear_finished_petitions()
        except Exception as e:
            logging.error(f"Error in joiner run loop: {e}")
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
        status = self._meta_data_storage.get_status(petition_id, sequence)
        if status == ProcessState.FINISHED:
            logging.info(f"Message {games_msg['sequence']} for petition {petition_id} already processed")
            return
        elif status != ProcessState.METADATA_STORED:
            self._meta_data_storage.increase_processed(petition_id)
        self._meta_data_storage.update_status(petition_id, sequence, ProcessState.METADATA_STORED)
        self._meta_data_storage.store()
        for game in games_msg["games"]:
            self._storage.save_game(petition_id, game)
        self._meta_data_storage.update_status(petition_id, sequence, ProcessState.FINISHED)
        self._meta_data_storage.store()

    def _handle_end(self, end: End):
        logging.info(f"Received end message: {end}")
        petition_id = str(end["petition_id"])
        sequence = str(end["sequence"])
        status = self._meta_data_storage.get_status(petition_id, sequence)
        if status == ProcessState.FINISHED:
            logging.info(f"Message {end['sequence']} for petition {end['petition_id']} already processed")
            return
        elif status == ProcessState.NOT_STARTED:
            self._meta_data_storage.update_with_end_information(petition_id, end["processed_records"])
            self._meta_data_storage.update_status(petition_id, sequence, ProcessState.METADATA_STORED)
            self._meta_data_storage.store()

        self._check_and_handle_petition_finish(petition_id, sequence)
        self._meta_data_storage.update_status(petition_id, sequence, ProcessState.FINISHED)
        self._meta_data_storage.store()

    def _handle_review(self, reviews_msg: dict):
        petition_id = str(reviews_msg["petition_id"])
        sequence = str(reviews_msg["sequence"])
        status = self._meta_data_storage.get_status(petition_id, sequence)
        if status == ProcessState.FINISHED:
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
        self._meta_data_storage.increase_processed(petition_id)
        self._meta_data_storage.increase_to_forward(petition_id, key)
        self._check_and_handle_petition_finish(petition_id, sequence)
        self._meta_data_storage.update_status(petition_id, sequence, ProcessState.FINISHED)
        self._meta_data_storage.store()

    def _check_and_handle_petition_finish(self, petition_id: int, sequence: int):
        meta_data = self._meta_data_storage.get_meta_data_for_petition(petition_id)
        if self._ready_to_send_end(meta_data, self._previous_processes_amount):
            # TODO: This could fails with fewer messages than consumer processes
            msgs = {
                key: json.dumps(
                    {
                        "type": "END",
                        "petition_id": petition_id,
                        "processed_records": meta_data.to_forward.get(key, 0),
                        "sequence": f"{sequence}-{key}",
                    }
                )
                for key in self._output_queue._routing_keys()
            }
            self._output_queue.send_messages(msgs)
            self._ends_sent.add(petition_id)
            logging.info(f"[{petition_id}] Total records: {meta_data.processed} - ends sent: {self._ends_sent}")
            #self._storage.clear(petition_id)
            self._meta_data_storage.add_to_clear(petition_id)
            #self._meta_data_storage.clear_petition(petition_id)
            #self._ends_sent.remove(petition_id) # TODO: this is strange he

    def _ready_to_send_end(self, meta_data, previous_processes):
        return (
            meta_data.ends_received == previous_processes
            and meta_data.to_process == meta_data.processed
        )
