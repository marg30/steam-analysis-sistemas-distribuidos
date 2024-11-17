class MsgBuilder:

    ELECTION = "ELECTION"
    ELECTION_OK = "ELECTION_OK"
    COORDINATOR = "COORDINATOR"

    @classmethod
    def election(cls, node_id):
        return {
            "msg_type": cls.ELECTION,
            "node_id": node_id
        }

    @classmethod
    def election_ok(cls, node_id):
        return {
            "msg_type": cls.ELECTION_OK,
            "node_id": node_id
        }

    @classmethod
    def coordinator(cls, node_id):
        return {
            "msg_type": cls.COORDINATOR,
            "node_id": node_id
        }
