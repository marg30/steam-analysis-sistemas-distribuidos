"""Module containing CLI utilities for the Filter"""
import os
from typing import Optional
from argparse import ArgumentParser, ArgumentError
from pathlib import Path


class FilterArgumentParser(ArgumentParser):
    """Argument parser for the Filter CLI"""
    def __init__(self):
        super().__init__(description='Filter CLI')
        self.add_argument(
            '-gt',
            '--genre-input-type',
            help='Input type (Queue or Exchange) for Genre filter',
            type=str,
            default=os.getenv('GENRE_FILTER_INPUT_TYPE', 'queue')
        )
        self.add_argument(
            '-gi',
            '--genre-input-queue',
            help='Input queue name for Genre filter',
            type=str,
            default=os.getenv('GENRE_FILTER_INPUT_NAME')
        )
        self.add_argument(
            '-go',
            '--genre-output-queues',
            help='Comma-separated output queue names for Genre filter',
            type=str,
            default=os.getenv('GENRE_FILTER_OUTPUT_QUEUES')
        )
        
        # Year Filter arguments
        self.add_argument(
            '-yt',
            '--year-input-type',
            help='Input type (Queue or Exchange) for Year filter',
            type=str,
            default=os.getenv('YEAR_FILTER_INPUT_TYPE', 'queue')
        )
        self.add_argument(
            '-yi',
            '--year-input-queue',
            help='Input queue name for Year filter',
            type=str,
            default=os.getenv('YEAR_FILTER_INPUT_NAME')
        )
        self.add_argument(
            '-yo',
            '--year-output-queues',
            help='Comma-separated output queue names for Year filter',
            type=str,
            default=os.getenv('YEAR_FILTER_OUTPUT_QUEUES')
        )
        
        self.add_argument(
            '-st',
            '--sentiment-input-type',
            help='Input type (Queue or Exchange) for Sentiment filter',
            type=str,
            default=os.getenv('SENTIMENT_FILTER_INPUT_TYPE', 'queue')
        )
        self.add_argument(
            '-si',
            '--sentiment-input-queue',
            help='Input queue name for Sentiment filter',
            type=str,
            default=os.getenv('SENTIMENT_FILTER_INPUT_NAME')
        )
        self.add_argument(
            '-so',
            '--sentiment-output-queues',
            help='Comma-separated output queue names for Sentiment filter',
            type=str,
            default=os.getenv('SENTIMENT_FILTER_OUTPUT_QUEUES')
        )

        self.add_argument(
            '-lt',
            '--language-input-type',
            help='Input type (Queue or Exchange) for Language filter',
            type=str,
            default=os.getenv('LANGUAGE_FILTER_INPUT_TYPE', 'queue')
        )
        self.add_argument(
            '-li',
            '--language-input-queue',
            help='Input queue name for Language filter',
            type=str,
            default=os.getenv('LANGUAGE_FILTER_INPUT_NAME')
        )
        self.add_argument(
            '-lo',
            '--language-output-queues',
            help='Comma-separated output queue names for Language filter',
            type=str,
            default=os.getenv('LANGUAGE_FILTER_OUTPUT_QUEUES')
        )

    def parse_args(self, *args, **kwargs):
        args = super().parse_args(*args, **kwargs)
        try:
            args.genre_input_type = self._check_env(args.genre_input_type, 'GENRE_FILTER_INPUT_TYPE', 'genre-input-type')
            args.genre_input_queue = self._check_env(args.genre_input_queue, 'GENRE_FILTER_INPUT_NAME', 'genre-input-queue')
            args.genre_output_queues = self._check_env(args.genre_output_queues, 'GENRE_FILTER_OUTPUT_QUEUES', 'genre-output-queues')
            
            args.year_input_type = self._check_env(args.year_input_type, 'YEAR_FILTER_INPUT_TYPE', 'year-input-type')
            args.year_input_queue = self._check_env(args.year_input_queue, 'YEAR_FILTER_INPUT_NAME', 'year-input-queue')
            args.year_output_queues = self._check_env(args.year_output_queues, 'YEAR_FILTER_OUTPUT_QUEUES', 'year-output-queues')

            args.sentiment_input_type = self._check_env(args.sentiment_input_type, 'SENTIMENT_FILTER_INPUT_TYPE', 'sentiment-input-type')
            args.sentiment_input_queue = self._check_env(args.sentiment_input_queue, 'SENTIMENT_INPUT_NAME', 'sentiment-input-queue')
            args.sentiment_output_queues = self._check_env(args.sentiment_output_queues, 'SENTIMENT_OUTPUT_QUEUES', 'sentiment-output-queues')

            args.language_input_type = self._check_env(args.language_input_type, 'LANGUAGE_FILTER_INPUT_TYPE', 'language-input-type')
            args.language_input_queue = self._check_env(args.language_input_queue, 'LANGUAGE_INPUT_NAME', 'language-input-queue')
            args.language_output_queues = self._check_env(args.language_output_queues, 'LANGUAGE_OUTPUT_QUEUES', 'language-output-queues')


        except ArgumentError as err:
            self.error(str(err))
        
        return args

    def _check_env(self, argument: Optional[str], env_var: str, arg_name: str) -> str:
        """Helper to check if an argument or environment variable is set"""
        if argument is None:
            argument = os.getenv(env_var)
        if argument is None:
            raise ArgumentError(None, f'Either {arg_name} or {env_var} must be set')
        return argument
