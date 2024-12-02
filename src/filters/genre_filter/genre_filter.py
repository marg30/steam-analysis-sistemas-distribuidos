from mom.mom_exchange import SuscriberExchange
from mom.uniform_exchange import PublisherUniformExchange
from common.filter import Filter


class GenreFilter(Filter):
    filter_name = "GenreFilter"

    def end_handling_key(self, data):
        return (
            str(data["petition_id"]) + "_year"
            if data.get("type") == "genre_games" or "check_year" in data
            else str(data["petition_id"])
        )
    
    def _previous_processes(self, data):
        return (
            1 if "check_year" in data else self._previous_processes_amount
        )

    def _init_communication(self, config):
        self.input_source = SuscriberExchange(
            "genre_filter",
            routing_keys=[f"genre.{config.node_id}"],
            queue_name=f"{self.filter_name}_{config.node_id}",
        )
        self.output = PublisherUniformExchange(
            "output_genre",
            {
                "indie_shooter": config.indie_shooter_consumers,
                "indie": config.indie_consumers,
            },
        )

    def _to_forward_keys(self, data):
        if data.get("type") == "genre_games" or "check_year" in data:
            return list(
                filter(
                    lambda k: "shooter" not in k, self.output._routing_keys()
                )
            )
        return list(
            filter(lambda k: "shooter" in k, self.output._routing_keys())
        )

    def _process_data(self, data):
        if data["type"] == "genre_games" or "check_year" in data:
            self._send_indie_game_message(data)
        else:
            self._send_indie_shooter_message(data)

    def _send_indie_game_message(self, data):
        """Send a message if the game genre is indie."""
        data["games"] = list(
            filter(lambda x: "Indie" in x["genres"], data["games"])
        )
        if len(data["games"]):
            data["type"] = "indie_games"
            data["check_year"] = True
            self._output_message(data, "indie")

    def _send_indie_shooter_message(self, data):
        """Send a message for indie or shooter genres."""
        indie_data = data.copy()
        indie_data["reviews"] = list(
            filter(
                lambda x: "Indie" in x["genres"],
                indie_data["reviews"],
            )
        )
        if len(indie_data["reviews"]):
            indie_data["type"] = "indie_games"
            indie_data["sequence"] = f"{indie_data['sequence']}-indie"
            self._output_message(indie_data, "indie_shooter")

        data["reviews"] = list(
            filter(
                lambda x: "Action" in x["genres"],
                data["reviews"],
            )
        )
        if len(data["reviews"]):
            data["type"] = "action_games"
            data["sequence"] = f"{data['sequence']}-shooter"
            self._output_message(data, "indie_shooter")
