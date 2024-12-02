class MsgBuilder:

    ELECTION = "ELECTION"
    ELECTION_OK = "ELECTION_OK"
    COORDINATOR = "COORDINATOR"
    RECOVER_NODE = "RECOVER_NODE"
    RECOVERY_OK = "RECOVERY_OK"
    RECOVERY_DENY = "RECOVERY_DENY"
    ANNOUNCE = "ANNOUNCE"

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
    
    @classmethod
    def recover_node(cls, node_id, node_name, timestamp):
        return {
            "msg_type": cls.RECOVER_NODE,
            "node_id": node_id,
            "node_to_recover": node_name,
            "timestamp": timestamp
        }
    
    @classmethod
    def recovery_ok(cls, node_id, node_name):
        return {
            "msg_type": cls.RECOVERY_OK,
            "node_id": node_id,
            "node_to_recover": node_name
        }

    @classmethod
    def recovery_deny(cls, node_id, node_name):
        return {
            "msg_type": cls.RECOVERY_DENY,
            "node_id": node_id,
            "node_to_recover": node_name
        }

    @classmethod
    def announce(cls, node_id):
        return {
            "msg_type": cls.ANNOUNCE,
            "node_id": node_id
        }