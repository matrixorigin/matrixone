"""Capability health check used by the container orchestrator."""

import json
from contextlib import closing

import pyarrow.flight as flight


PROTOCOL_VERSION = 1
CAPABILITY_ACTION = "GetPythonCapabilities"


def check_capabilities(
    address="grpc://127.0.0.1:50051", client_factory=flight.FlightClient
):
    with closing(client_factory(address)) as client:
        results = iter(client.do_action(
            flight.Action(CAPABILITY_ACTION, b'{"protocol_version":1}'),
            options=flight.FlightCallOptions(timeout=2),
        ))
        result = next(results, None)
        if result is None:
            raise RuntimeError("empty capability response")
        # The final Flight status can report an error after a valid first result.
        if next(results, None) is not None:
            raise RuntimeError("multiple capability responses")
        capabilities = json.loads(bytes(result.body))
    version = capabilities.get("protocol_version") if isinstance(capabilities, dict) else None
    if type(version) is not int or version != PROTOCOL_VERSION:
        raise RuntimeError("unsupported capability protocol version")
    return capabilities


def main():
    check_capabilities()


if __name__ == "__main__":
    main()
