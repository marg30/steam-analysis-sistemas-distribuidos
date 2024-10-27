"""Module containing CLI utilities for the Joiner"""
import os
from typing import Optional
from argparse import ArgumentParser, ArgumentError
from pathlib import Path


class JoinerArgumentParser(ArgumentParser):
    """Argument parser for the Joiner CLI"""
    def __init__(self):
        super().__init__(description='Joiner CLI')
        self.add_argument(
            '--data-dir',
            help='Directory where the data is stored',
            type=Path,
            default=Path('/data')
        )
        self.add_argument(
            '-i',
            '--routing-key',
            help='Input queue key',
            type=str,
        )
        self.add_argument(
            '-o',
            '--output-queue',
            help='Output queue name',
            type=str,
        )
        self.add_argument(
            '-p',
            '--pre-amount',
            help='Amount of previous processes',
            type=int,
        )
        self.add_argument(
            '-P',
            '--post-amount',
            help='Amount of post processes',
            type=int,
        )

    def parse_args(self, *args, **kwargs):
        args = super().parse_args(*args, **kwargs)
        try:
            args.routing_key = self._check_env(args.routing_key, 'ROUTING_KEY', 'routing-key')
            args.output_queue = self._check_env(args.output_queue, 'OUTPUT_QUEUE', 'output-queue')
            args.pre_amount = self._check_env(args.pre_amount, 'PRE_AMOUNT', 'pre-amount')
            args.post_amount = self._check_env(args.post_amount, 'POST_AMOUNT', 'post-amount')
        except ArgumentError as err:
            self.error(str(err))
        return args

    def _check_env(self, argument: Optional[str], env_var: str, arg_name: str) -> str:
        if argument is None:
            argument = os.getenv(env_var)
        if argument is None:
            raise ArgumentError(None, f'Either {arg_name} or {env_var} must be set')
        return argument
