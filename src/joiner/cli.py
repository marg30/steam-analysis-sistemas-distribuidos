"""Module containing CLI utilities for the Joiner"""
from argparse import ArgumentParser
from pathlib import Path

class JoinerArgumentParser(ArgumentParser):
    """Argument parser for the Joiner CLI"""
    def __init__(self):
        super().__init__(description='Joiner CLI')
        self.add_argument(
            '--data-dir',
            help='Directory where the data is stored',
            type=Path,
            default=Path('data')
        )
        self.add_argument(
            '-i',
            '--input-queue',
            help='Input queue name',
            type=str,
            required=True
        )
        self.add_argument(
            '-o',
            '--output-queue',
            help='Output queue name',
            type=str,
            required=True
        )
