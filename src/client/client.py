from functools import partial
import json
import logging
import signal
import socket
import time

from collections import defaultdict
from config import ClientConfig
from protocol import Protocol
from protocol.serialization.csv_line_chunk import GamesChunkMessage, ReviewsChunkMessage, EndMessage
from protocol.serialization.types import MessageTypes
from protocol.serialization.new_request import NewRequestMessage
from protocol.serialization.thank_you import ThankYouMessage
from protocol.serialization.announcement import AnnounceMessage
from client_retry import MaxRetriesReached, RetryDecorator
from user_input import csv_chunk_generator

RESULTS = [
    "Query1 - Platforms",
    "Query2 - Top 10 Playtime",
    "Query3 - Top 5 Positive Indie Games",
    "Query4 - Negative Shooters in English",
    "Query5 - Negative Shooters 90 Percentile",
]

class Client:
    def __init__(self, config: ClientConfig):
        self._runs = 0
        self._config = config
        self._sock = None
        self._shutdown_flag = False
        self._results = defaultdict(list)
        self._expected_results = RESULTS.copy()
        self._petition_id = None
        self._sequence_number = 1
        signal.signal(
            signalnum=signal.SIGTERM,
            handler=self.__handle_sigterm
        )

    def _start_connection(self):
        self._sock = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
        self._sock.connect((self._config.server_ip, self._config.server_port))

    def _announce(self):
        logging.info(f"Attempting to announce to server.")
        self._sock.settimeout(2.0)
        retries = 0
        while not self._shutdown_flag and retries < 3:
            try:
                if self._petition_id is None:
                    logging.info(f"Announced and waiting for response")
                    Protocol.send(self._sock, AnnounceMessage.encode())
                else:
                    logging.info(f"Announcing with petition_id:{self._petition_id} and waiting for response")
                    Protocol.send(self._sock, AnnounceMessage.encode(petition_id=self._petition_id))
                try:
                    msg = Protocol.recv(self._sock)
                    code = Protocol.code(msg)
                    if code != MessageTypes.AnnounceAck.value:
                        continue
                    self._petition_id = msg[2]
                    break
                except socket.timeout:
                    continue
            except ConnectionError as e:
                self._start_connection()
                sleep_time = 10 * (2 ** (retries - 1))
                retries += 1
                print(f"Retry {retries}/3 after {sleep_time:.2f}s due to {e}")
                time.sleep(sleep_time)
            except Exception as e:
                logging.error(e, exc_info=True)
                raise e

    def send_batch_to_server(self, encoder, sequence_number, batch):
        Protocol.send(self._sock, encoder.encode(sequence_number, batch))
        logging.info(f"[{self._petition_id}] Sent: {encoder.__name__}-{sequence_number}")
        start_time = time.time()
        while not self._shutdown_flag:
            if time.time() - start_time > 60:
                raise RuntimeError("Exceeded ACK wait time.")
            try:
                msg = Protocol.recv(self._sock)
                if Protocol.code(msg) == MessageTypes.Ack.value:
                    if msg[2] == sequence_number:
                        logging.info(f"[{self._petition_id}] Server ack for: {encoder.__name__}-{sequence_number}")
                        break
                raise RuntimeError(f"Expected ACK for {sequence_number} received: {msg}.")
            except socket.timeout:
                continue

    def _send_games(self):
        do_send_games = RetryDecorator(max_retries=3, backoff_factor=10, on_retry_fn=self._announce)(self.send_batch_to_server)
        games_batches = csv_chunk_generator(
            self._config.games_path,
            self._config.games_batch_size,
            skip_header=True
        )
        for sequence_number, batch in enumerate(games_batches, self._sequence_number):
            do_send_games(GamesChunkMessage, sequence_number, batch)
        self._sequence_number = sequence_number + 1

    def _send_reviews(self):
        do_send_reviews = RetryDecorator(max_retries=3, backoff_factor=10, on_retry_fn=self._announce)(self.send_batch_to_server)
        reviews_batches = csv_chunk_generator(
            self._config.reviews_path,
            self._config.reviews_batch_size,
            skip_header=True
        )
        for sequence_number, batch in enumerate(reviews_batches, self._sequence_number):
            do_send_reviews(ReviewsChunkMessage, sequence_number, batch)
        self._sequence_number = sequence_number + 1

    def _send_end(self):
        @RetryDecorator(max_retries=3, backoff_factor=10, on_retry_fn=self._announce)
        def do_send_end():
            logging.info("Sending end message")
            Protocol.send(self._sock, EndMessage.encode())
        do_send_end()

    def _handle_result(self, msg):
        code = Protocol.code(msg)
        if code != MessageTypes.Result.value:
            logging.info(f"Received unexpected message with code: {code}")
            return
        result = msg[2]
        logging.info(f"Received result: {result}")
        if result["query"] == RESULTS[3]:
            if result["results"]:
                self._results[result["query"]] += [result["results"]]
            elif result["query"] not in self._results:
                self._results[result["query"]] = []
        else:
            self._results[result["query"]] = result["results"]
        if result["end"]:
            if result["query"] in self._expected_results:
                self._expected_results.remove(result["query"])
            else:
                logging.debug(f"[DEBUG] attempted to remove {result['query']}.")

    def _show_results(self):
        @RetryDecorator(max_retries=3, backoff_factor=10, on_retry_fn=self._announce)
        def do_show_results():
            logging.info(f"Waiting for results")
            self._sock.settimeout(2.0)
            while not self._shutdown_flag and self._expected_results:
                try:
                    msg = Protocol.recv(self._sock)
                    self._handle_result(msg)
                except socket.timeout:
                    continue
        do_show_results()

    def _end_run(self, start_time):
        self._results["execution_time"] = time.time() - start_time
        with open(f"data/client-{self._config.id}_{self._runs:02}.json", "w") as f:
            json.dump(self._results, f)
        logging.info(f"Final Results: {json.dumps(self._results)}")
        self._runs += 1

    def send_files_and_wait_result(self):
        start_time = time.time()
        self._announce()
        self._send_games()
        self._send_reviews()
        self._send_end()
        self._show_results()
        self._end_run(start_time)

    def send_new_request(self):
        # TODO : retry
        self._results = defaultdict(list)
        self._expected_results = RESULTS.copy()
        logging.info("Sending new request message")
        Protocol.send(self._sock, NewRequestMessage.encode())

    def send_close(self):
        logging.info("Sending close message")
        Protocol.send(self._sock, ThankYouMessage.encode())

    def run(self):
        try:
            self._start_connection()
            logging.info(f"Connecting to {self._config.server_ip}:{self._config.server_port}")
            logging.info("Connected to the server.")
            self.send_files_and_wait_result()
            self.send_close()
        except ConnectionError as e:
            logging.error(f"Failed to connect to server: {e}")
        except OSError as e:
            logging.info(f'Queue closed: {e}', exc_info=True)
        except RuntimeError as e:
            # Socket was closed
            logging.error(f"UNEX server: {e} - {type(e)}", exc_info=True)
        except MaxRetriesReached as e:
            logging.info(f"Max retries reached.")
        finally:
            self._sock.close()

    def __handle_sigterm(self, signum, frame):
        self._shutdown_flag = True
        if self._sock:
            self._sock.close()
