import unittest

import healthcheck


class _Result:
    def __init__(self, body):
        self.body = body


class _Reader:
    def __init__(self, results):
        self.results = iter(results)

    def __iter__(self):
        return self

    def __next__(self):
        return next(self.results)


class _Client:
    def __init__(self, address, results):
        self.address = address
        self.results = results
        self.action = None
        self.options = None
        self.closed = False

    def close(self):
        self.closed = True

    def do_action(self, action, options=None):
        self.options = options
        self.action = action
        return _Reader(self.results)


class HealthcheckTest(unittest.TestCase):
    def test_accepts_current_capability_protocol(self):
        clients = []

        def factory(address):
            client = _Client(
                address, [_Result(b'{"protocol_version":1}')]
            )
            clients.append(client)
            return client

        capabilities = healthcheck.check_capabilities(
            "grpc://worker:50051", client_factory=factory
        )

        self.assertEqual(capabilities["protocol_version"], 1)
        self.assertEqual(clients[0].address, "grpc://worker:50051")
        self.assertEqual(clients[0].action.type, "GetPythonCapabilities")
        self.assertEqual(clients[0].action.body, b'{"protocol_version":1}')

    def test_bounds_the_flight_call(self):
        client = _Client("worker", [_Result(b'{"protocol_version":1}')])
        healthcheck.check_capabilities(client_factory=lambda _: client)
        self.assertIsNotNone(client.options)
        self.assertEqual(client.options.timeout, 2)
        self.assertTrue(client.closed)

    def test_rejects_multiple_capability_results(self):
        result = _Result(b'{"protocol_version":1}')
        client = _Client("worker", [result, result])
        with self.assertRaisesRegex(RuntimeError, "multiple capability"):
            healthcheck.check_capabilities(client_factory=lambda _: client)
        self.assertTrue(client.closed)

    def test_propagates_error_after_first_result(self):
        def interrupted():
            yield _Result(b'{"protocol_version":1}')
            raise RuntimeError("worker disconnected")

        client = _Client("worker", interrupted())
        with self.assertRaisesRegex(RuntimeError, "worker disconnected"):
            healthcheck.check_capabilities(client_factory=lambda _: client)
        self.assertTrue(client.closed)

    def test_rejects_empty_or_unknown_protocol(self):
        for response in (
            None,
            b'{"protocol_version":2}',
            b'{"protocol_version":true}',
            b'{"protocol_version":1.0}',
        ):
            def factory(address, response=response):
                results = [] if response is None else [_Result(response)]
                return _Client(address, results)

            with self.assertRaises(RuntimeError):
                healthcheck.check_capabilities(client_factory=factory)


class FlightLoopbackTest(unittest.TestCase):
    def _run(self, behavior):
        import pyarrow.flight as flight

        class TestWorker(flight.FlightServerBase):
            def do_action(self, context, action):
                yield flight.Result(b'{"protocol_version":1}')
                if behavior == "duplicate":
                    yield flight.Result(b'{"protocol_version":1}')
                elif behavior == "terminal-error":
                    raise flight.FlightInternalError("test worker failed before completing handshake")
                elif behavior == "slow-completion":
                    import time

                    time.sleep(3)

        server = TestWorker("grpc://127.0.0.1:0")
        try:
            return healthcheck.check_capabilities(f"grpc://127.0.0.1:{server.port}")
        finally:
            server.shutdown()

    def test_accepts_completed_loopback_handshake(self):
        self.assertEqual(self._run("complete"), {"protocol_version": 1})

    def test_rejects_loopback_terminal_error(self):
        import pyarrow.flight as flight

        with self.assertRaises(flight.FlightInternalError):
            self._run("terminal-error")

    def test_bounds_loopback_completion(self):
        import pyarrow.flight as flight

        with self.assertRaises(flight.FlightTimedOutError):
            self._run("slow-completion")

    def test_rejects_loopback_multiple_results(self):
        with self.assertRaisesRegex(RuntimeError, "multiple capability"):
            self._run("duplicate")


if __name__ == "__main__":
    unittest.main()
