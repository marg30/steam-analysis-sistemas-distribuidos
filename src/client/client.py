import logging
import signal
import socket
import time
from config import ClientConfig
from protocol import Protocol
from protocol.serialization.csv_line_chunk import GamesChunkMessage, ReviewsChunkMessage, EndMessage
from user_input import csv_chunk_generator

class Client:
    def __init__(self, config: ClientConfig):
        self._config = config
        self._sock = None
        signal.signal(
            signalnum=signal.SIGTERM,
            handler=self.__handle_sigterm
        )

    def _send_games(self, sock):
        games_chunk = csv_chunk_generator(
            self._config.games_path,
            self._config.games_batch_size,
            skip_header=True
        )
        qty = 0
        for batch in games_chunk:
            Protocol.send(sock, GamesChunkMessage.encode(batch))

    def _send_review(self, sock):
        reviews_batches = csv_chunk_generator(
            self._config.reviews_path,
            self._config.reviews_batch_size,
            skip_header=True
        )
        qty = 0
        for batch in reviews_batches:
            Protocol.send(sock, ReviewsChunkMessage.encode(batch))

    def _send_end(self, sock):
        logging.info("Sending end message")
        Protocol.send(sock, EndMessage.encode())

    def _show_results(self, sock):
        logging.info(f"[RESULTS] Waiting for results")
        while True:
            try:
                msg = Protocol.recv(sock)
            except Exception as e:
                logging.error(f"Error receiving results: {e}")
                continue

    def run(self):
        try:
            with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as sock:
                self._sock = sock
                self._sock.connect((self._config.server_ip, self._config.server_port))
                logging.info(f"Connecting to {self._config.server_ip}:{self._config.server_port}")
                logging.info("Connected to the server.")
                self._send_games(self._sock)
                self._send_review(self._sock)
                self._send_end(self._sock)
                self._show_results(self._sock)
        except ConnectionError as e:
            logging.error(f"Failed to connect to server: {e}")

    def __handle_sigterm(self, signum, frame):
        if self._sock:
            self._sock.close()
