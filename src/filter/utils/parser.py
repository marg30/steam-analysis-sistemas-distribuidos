"""Module containing CLI utilities for the Filter"""
import os
from typing import Optional
from argparse import ArgumentParser, ArgumentError
from pathlib import Path


class FilterArgumentParser(ArgumentParser):
    """Argument parser for the Filter CLI"""
    def __init__(self):
        super().__init__(description='Filter CLI')
        filters = [
            "genre", 
            "year", 
            "sentiment", 
            "language",
            "platform"
        ]

        # Iterate over the filters and add their arguments dynamically
        for filter_name in filters:
            # Uppercase filter name for environment variables
            upper_filter_name = filter_name.upper()

            # Add input type argument
            self.add_argument(
                f'-{filter_name[0]}t', 
                f'--{filter_name}-input-type',
                help=f'Input type (Queue or Exchange) for {filter_name.capitalize()} filter',
                type=str,
                default=os.getenv(f'{upper_filter_name}_FILTER_INPUT_TYPE', 'queue')
            )

            # Add input queue argument
            self.add_argument(
                f'-{filter_name[0]}i', 
                f'--{filter_name}-input-queue',
                help=f'Input queue name for {filter_name.capitalize()} filter',
                type=str,
                default=os.getenv(f'{upper_filter_name}_FILTER_INPUT_NAME')
            )

            # Add routing key argument
            self.add_argument(
                f'-{filter_name[0]}r', 
                f'--{filter_name}-routing-key',
                help=f'Routing key for {filter_name.capitalize()} filter',
                type=str,
                default=os.getenv(f'{upper_filter_name}_FILTER_ROUTING_KEY', '')
            )

            # Add exchange type argument
            self.add_argument(
                f'-{filter_name[0]}e', 
                f'--{filter_name}-exchange-type',
                help=f'Exchange type for {filter_name.capitalize()} filter',
                type=str,
                default=os.getenv(f'{upper_filter_name}_FILTER_EXCHANGE_TYPE', '')
            )

            # Add output type argument
            self.add_argument(
                f'-{filter_name[0]}ot', 
                f'--{filter_name}-output-type',
                help=f'Output type (Queue or Exchange) for {filter_name.capitalize()} filter',
                type=str,
                default=os.getenv(f'{upper_filter_name}_FILTER_OUTPUT_TYPE', 'queue')
            )

            # Add output queues argument
            self.add_argument(
                f'-{filter_name[0]}o', 
                f'--{filter_name}-output-queues',
                help=f'Comma-separated output queue names for {filter_name.capitalize()} filter',
                type=str,
                default=os.getenv(f'{upper_filter_name}_FILTER_OUTPUT_QUEUES')
            )

    def parse_args(self, *args, **kwargs):
        args = super().parse_args(*args, **kwargs)
        
        # List of filters to iterate over
        filters = ["genre", "year", "sentiment", "language", "platform"]

        # Loop over filters and apply _check_env dynamically
        for filter_name in filters:
            upper_filter_name = filter_name.upper()  # Uppercase for environment variable names
            
            # Dynamically check environment variables for input type, input queue, output type, and output queues
            setattr(args, f"{filter_name}_input_type", 
                    self._check_env(getattr(args, f"{filter_name}_input_type"), 
                                    f"{upper_filter_name}_FILTER_INPUT_TYPE", 
                                    f"{filter_name}-input-type"))

            setattr(args, f"{filter_name}_input_queue", 
                    self._check_env(getattr(args, f"{filter_name}_input_queue"), 
                                    f"{upper_filter_name}_FILTER_INPUT_NAME", 
                                    f"{filter_name}-input-queue"))

            setattr(args, f"{filter_name}_routing_key", 
                    self._check_env(getattr(args, f"{filter_name}_routing_key"), 
                                    f"{upper_filter_name}_FILTER_ROUTING-KEY", 
                                    f"{filter_name}-routing-key"))
            
            setattr(args, f"{filter_name}_exchange_type", 
                    self._check_env(getattr(args, f"{filter_name}_exchange_type"), 
                                    f"{upper_filter_name}_FILTER_EXCHANGE_TYPE", 
                                    f"{filter_name}-exchange-type"))
            
            setattr(args, f"{filter_name}_output_type", 
                    self._check_env(getattr(args, f"{filter_name}_output_type"), 
                                    f"{upper_filter_name}_FILTER_OUTPUT_TYPE", 
                                    f"{filter_name}-output-type"))

            setattr(args, f"{filter_name}_output_queues", 
                    self._check_env(getattr(args, f"{filter_name}_output_queues"), 
                                    f"{upper_filter_name}_FILTER_OUTPUT_QUEUES", 
                                    f"{filter_name}-output-queues"))

        return args

    def _check_env(self, argument: Optional[str], env_var: str, arg_name: str) -> str:
        """Helper to check if an argument or environment variable is set"""
        if argument is None:
            argument = os.getenv(env_var)
        if argument is None:
            raise ArgumentError(None, f'Either {arg_name} or {env_var} must be set')
        return argument
