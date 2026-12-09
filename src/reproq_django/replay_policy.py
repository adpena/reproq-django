"""Reserved queue metadata for the detached replay boundary."""

REPLAY_POLICY_KEY = "reproq_replay_policy"
DENY_REPLAY = "deny"


def allow_replay(options) -> bool:
    value = options.get("ALLOW_REPLAY", True)
    if type(value) is not bool:
        raise ValueError("ALLOW_REPLAY must be a boolean.")
    return value


def replay_blocked(metadata) -> bool:
    return not isinstance(metadata, dict) or REPLAY_POLICY_KEY in metadata
