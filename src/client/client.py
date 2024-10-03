import logging
import signal
import socket

from config import ClientConfig
from protocol import Protocol, MessageTypes
from protocol.serialization.games_batch import GamesBatchMessage
from protocol.serialization.reviews_batch import ReviewsBatchMessage
from user_input import csv_batch_generator

class Client:
    def __init__(self, config: ClientConfig):
        self._config = config
        self._sock = None
        signal.signal(
            signalnum=signal.SIGTERM,
            handler=self.__handle_sigterm
        )

    def _send_games(self, sock):
        games_batches = csv_batch_generator(
            self._config.games_path,
            self._config.games_batch_size
        )
        for batch in games_batches:
            Protocol.send(sock, GamesBatchMessage.encode(batch))
            break

    def _send_review(self, sock):
        reviews_batches = csv_batch_generator(
            self._config.reviews_path,
            self._config.reviews_batch_size
        )
        for batch in reviews_batches:
            Protocol.send(sock, ReviewsBatchMessage.encode(batch))

    def _show_results(self, sock):
        logging.info(f"[RESULTS] TODO")

    def run(self):
        try:
            with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as sock:
                self._sock = sock
                self._sock.connect((self._config.server_ip, self._config.server_port))
                logging.info(f"Connecting to {self._config.server_ip}:{self._config.server_port}")
                logging.info("Connected to the server.")
                self._send_games(self._sock)
                self._send_review(self._sock)
                self._show_results(self._sock)
        except ConnectionError as e:
            logging.error(f"Failed to connect to server: {e}")

    def __handle_sigterm(self, signum, frame):
        if self._sock:
            self._sock.close()
