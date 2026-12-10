"""Unit and local end-to-end checks for scripts/matrix_push_proxy.py (stdlib only).

Covers the allowlist gates, the legacy direct-connect path and the new
``--upstream-proxy`` CONNECT tunnel mode against mock local servers. No network
egress, no production port and no scheduled task is touched.
"""
import importlib.util
from pathlib import Path
import socket
import sys
import threading
import unittest
from unittest import mock


MODULE_PATH = Path(__file__).parents[1] / "scripts" / "matrix_push_proxy.py"
SPEC = importlib.util.spec_from_file_location("csbot_matrix_push_proxy", MODULE_PATH)
assert SPEC and SPEC.loader
PROXY = importlib.util.module_from_spec(SPEC)
# dataclass resolution of `from __future__ import annotations` needs the module
# registered under its own name before execution.
sys.modules[SPEC.name] = PROXY
SPEC.loader.exec_module(PROXY)


def recv_until(sock, marker, limit=65536):
    data = b""
    while marker not in data and len(data) < limit:
        chunk = sock.recv(4096)
        if not chunk:
            break
        data += chunk
    return data


class TcpTestServer:
    """Tiny accept loop; ``handler(conn, state)`` runs in its own thread."""

    def __init__(self, handler):
        self._socket = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
        self._socket.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
        self._socket.bind(("127.0.0.1", 0))
        self._socket.listen(8)
        self._socket.settimeout(0.2)
        self.port = self._socket.getsockname()[1]
        self._handler = handler
        self.connections = 0
        self.state = {}
        self._lock = threading.Lock()
        self._stop = threading.Event()
        self._thread = threading.Thread(target=self._accept_loop, daemon=True)
        self._thread.start()

    def _accept_loop(self):
        while not self._stop.is_set():
            try:
                connection, _ = self._socket.accept()
            except socket.timeout:
                continue
            except OSError:
                return
            with self._lock:
                self.connections += 1
            threading.Thread(target=self._serve, args=(connection,), daemon=True).start()

    def _serve(self, connection):
        try:
            connection.settimeout(5.0)
            self._handler(connection, self.state)
        except OSError:
            pass
        finally:
            try:
                connection.close()
            except OSError:
                pass

    def close(self):
        self._stop.set()
        try:
            self._socket.close()
        except OSError:
            pass
        self._thread.join(timeout=2.0)


class ProxyTestCase(unittest.TestCase):
    """Shared helpers: mock servers, a started proxy and a client socket."""

    def setUp(self):
        self._cleanups = []
        # Target hosts are resolved onto loopback mock servers; the address gate
        # itself is exercised separately, so bypass it here.
        patcher = mock.patch.object(PROXY, "is_forbidden_ip", return_value=False)
        patcher.start()
        self.addCleanup(patcher.stop)

    def start_server(self, handler):
        server = TcpTestServer(handler)
        self.addCleanup(server.close)
        return server

    def start_proxy(self, **kwargs):
        kwargs.setdefault("allow_domains", ("example.org", "*.example.org"))
        kwargs.setdefault("allow_ports", (443,))
        kwargs.setdefault("allow_client_cidrs", ("127.0.0.0/8",))
        kwargs.setdefault(
            "resolver",
            lambda host, port, type=None: [
                (socket.AF_INET, socket.SOCK_STREAM, 6, "", ("127.0.0.1", port))
            ],
        )
        kwargs.setdefault("connect_timeout", 2.0)
        kwargs.setdefault("relay_timeout", 2.0)
        server = PROXY.ProxyServer(("127.0.0.1", 0), **kwargs)
        thread = threading.Thread(
            target=server.serve_forever, kwargs={"poll_interval": 0.05}, daemon=True
        )
        thread.start()
        self.addCleanup(server.server_close)
        self.addCleanup(server.shutdown)
        return server

    def connect_client(self, server):
        client = socket.create_connection(server.server_address, timeout=5.0)
        client.settimeout(5.0)
        self.addCleanup(client.close)
        return client


class AllowlistTest(unittest.TestCase):
    def test_exact_and_wildcard_domain_allowed(self):
        patterns = ("matrix.org", "*.matrix.org")
        self.assertTrue(PROXY.domain_allowed("matrix.org", patterns))
        self.assertTrue(PROXY.domain_allowed("MATRIX.ORG.", patterns))
        self.assertTrue(PROXY.domain_allowed("push.matrix.org", patterns))
        self.assertTrue(PROXY.domain_allowed("a.b.matrix.org", patterns))

    def test_wildcard_does_not_match_bare_suffix_or_foreign_domain(self):
        patterns = ("*.matrix.org",)
        self.assertFalse(PROXY.domain_allowed("matrix.org", patterns))
        self.assertFalse(PROXY.domain_allowed("matrix.org.evil.example", patterns))
        self.assertFalse(PROXY.domain_allowed("notmatrix.org", patterns))
        self.assertFalse(PROXY.domain_allowed("", patterns))

    def test_non_443_port_rejected_before_dns(self):
        def exploding_resolver(*args, **kwargs):
            raise AssertionError("resolver must not run for a rejected port")

        decision = PROXY.evaluate_target(
            "matrix.org", 8443, allow_ports=(443,), resolver=exploding_resolver
        )
        self.assertEqual(decision.status, 403)
        self.assertEqual(decision.reason, "port not allowed")

    def test_non_allowlisted_domain_rejected_before_dns(self):
        def exploding_resolver(*args, **kwargs):
            raise AssertionError("resolver must not run for a rejected domain")

        decision = PROXY.evaluate_target(
            "example.com", 443, allow_domains=("matrix.org",), resolver=exploding_resolver
        )
        self.assertEqual(decision.status, 403)

    def test_client_cidr_gate(self):
        self.assertTrue(PROXY.client_allowed("127.0.0.1", ("127.0.0.0/8",)))
        self.assertTrue(PROXY.client_allowed("100.64.1.5", ("100.64.0.0/10",)))
        self.assertTrue(PROXY.client_allowed("::1", ("::1",)))
        self.assertFalse(PROXY.client_allowed("8.8.8.8", ("127.0.0.0/8",)))
        self.assertFalse(PROXY.client_allowed("not-an-ip", ("127.0.0.0/8",)))

    def test_loopback_target_is_forbidden_by_default(self):
        self.assertTrue(PROXY.is_forbidden_ip("127.0.0.1"))
        self.assertTrue(PROXY.is_forbidden_ip("10.1.2.3"))
        self.assertTrue(PROXY.is_forbidden_ip("100.64.0.9"))
        self.assertTrue(PROXY.is_forbidden_ip("fd00::1"))
        self.assertFalse(PROXY.is_forbidden_ip("149.154.167.151"))

    def test_upstream_mode_can_skip_local_address_gate(self):
        """Clash fake-IP answers (198.18.0.0/15) must not block the upstream hop."""

        def fake_resolver(host, port, type=None):
            return [(socket.AF_INET, socket.SOCK_STREAM, 6, "", ("198.18.0.139", port))]

        direct = PROXY.evaluate_target("matrix.org", 443, resolver=fake_resolver)
        self.assertEqual(direct.status, 403)
        upstream = PROXY.evaluate_target(
            "matrix.org", 443, resolver=fake_resolver, check_addresses=False
        )
        self.assertEqual(upstream.status, 200)


class UpstreamProxyConfigTest(unittest.TestCase):
    def test_parse_http_url(self):
        parsed = PROXY.parse_upstream_proxy("http://127.0.0.1:7897")
        self.assertEqual((parsed.host, parsed.port), ("127.0.0.1", 7897))
        self.assertEqual(parsed.endpoint(), "127.0.0.1:7897")

    def test_parse_scheme_less_and_trailing_slash(self):
        self.assertEqual(PROXY.parse_upstream_proxy("127.0.0.1:7897").port, 7897)
        self.assertEqual(PROXY.parse_upstream_proxy("http://localhost:7897/").host, "localhost")

    def test_empty_means_direct(self):
        self.assertIsNone(PROXY.parse_upstream_proxy(""))
        self.assertIsNone(PROXY.parse_upstream_proxy("   "))
        self.assertIsNone(PROXY.parse_upstream_proxy(None))

    def test_invalid_values_rejected(self):
        for value in ("https://127.0.0.1:7897", "http://user:secret@127.0.0.1:7897",
                      "http://127.0.0.1:7897/extra", "http://"):
            with self.subTest(value=value):
                with self.assertRaises(ValueError):
                    PROXY.parse_upstream_proxy(value)

    def test_env_fallback_and_cli_precedence(self):
        environ = {"CS_MATRIX_PUSH_UPSTREAM_PROXY": "http://127.0.0.1:7897"}
        from_env = PROXY.resolve_upstream_proxy(None, environ)
        self.assertEqual(from_env.port, 7897)
        from_cli = PROXY.resolve_upstream_proxy("http://10.0.0.5:3128", environ)
        self.assertEqual(from_cli.host, "10.0.0.5")
        self.assertIsNone(PROXY.resolve_upstream_proxy(None, {}))

    def test_ipv6_authority_is_bracketed(self):
        self.assertEqual(PROXY.format_authority("fd00::1", 443), "[fd00::1]:443")
        proxy = PROXY.parse_upstream_proxy("http://[::1]:7897")
        self.assertEqual(proxy.endpoint(), "[::1]:7897")


class DirectModeTest(ProxyTestCase):
    def test_connect_tunnel_relays_both_ways(self):
        def target_handler(connection, state):
            state["payload"] = recv_until(connection, b"hello", 5)
            connection.sendall(b"world")

        target = self.start_server(target_handler)
        server = self.start_proxy(allow_ports=(target.port,))
        client = self.connect_client(server)

        client.sendall(
            ("CONNECT example.org:%d HTTP/1.1\r\nHost: example.org:%d\r\n\r\n"
             % (target.port, target.port)).encode("latin-1")
        )
        response = recv_until(client, b"\r\n\r\n")
        self.assertIn(b"200 Connection Established", response)

        client.sendall(b"hello")
        self.assertEqual(recv_until(client, b"world"), b"world")
        self.assertEqual(target.state.get("payload"), b"hello")

    def test_non_allowlisted_domain_is_refused(self):
        server = self.start_proxy()
        client = self.connect_client(server)
        client.sendall(b"CONNECT example.com:443 HTTP/1.1\r\nHost: example.com:443\r\n\r\n")
        response = recv_until(client, b"\r\n\r\n")
        self.assertIn(b"403 Forbidden", response)

    def test_client_outside_cidr_is_refused(self):
        server = self.start_proxy(allow_client_cidrs=("10.0.0.0/8",))
        client = self.connect_client(server)
        client.sendall(b"CONNECT example.org:443 HTTP/1.1\r\n\r\n")
        response = recv_until(client, b"\r\n\r\n")
        self.assertIn(b"403 Forbidden", response)

    def test_non_443_connect_is_refused(self):
        server = self.start_proxy()
        client = self.connect_client(server)
        client.sendall(b"CONNECT example.org:8443 HTTP/1.1\r\n\r\n")
        response = recv_until(client, b"\r\n\r\n")
        self.assertIn(b"403 Forbidden", response)


class UpstreamModeTest(ProxyTestCase):
    def _upstream_handler(self, extra=b"", reply=b"HTTP/1.1 200 Connection Established\r\n\r\n"):
        def handler(connection, state):
            request = recv_until(connection, b"\r\n\r\n")
            state["request"] = request
            connection.sendall(reply + extra)
            if reply.startswith(b"HTTP/1.1 200"):
                data = connection.recv(4096)
                if data:
                    connection.sendall(b"ECHO:" + data)

        return handler

    def test_connect_handshake_and_bidirectional_relay(self):
        upstream = self.start_server(self._upstream_handler())
        server = self.start_proxy(
            upstream_proxy=PROXY.UpstreamProxy("127.0.0.1", upstream.port)
        )
        client = self.connect_client(server)

        client.sendall(b"CONNECT example.org:443 HTTP/1.1\r\nHost: example.org:443\r\n\r\n")
        response = recv_until(client, b"\r\n\r\n")
        self.assertTrue(response.startswith(b"HTTP/1.1 200 Connection Established"))

        client.sendall(b"ping")
        self.assertEqual(recv_until(client, b"ECHO:ping"), b"ECHO:ping")
        self.assertEqual(
            upstream.state.get("request"),
            b"CONNECT example.org:443 HTTP/1.1\r\nHost: example.org:443\r\n\r\n",
        )

    def test_leftover_tunnel_bytes_are_not_dropped(self):
        upstream = self.start_server(self._upstream_handler(extra=b"EARLY"))
        server = self.start_proxy(
            upstream_proxy=PROXY.UpstreamProxy("127.0.0.1", upstream.port)
        )
        client = self.connect_client(server)

        client.sendall(b"CONNECT example.org:443 HTTP/1.1\r\n\r\n")
        received = recv_until(client, b"EARLY")
        self.assertIn(b"200 Connection Established", received)
        self.assertIn(b"EARLY", received)

    def test_upstream_non_200_becomes_502(self):
        upstream = self.start_server(
            self._upstream_handler(reply=b"HTTP/1.1 403 Forbidden\r\n\r\n")
        )
        server = self.start_proxy(
            upstream_proxy=PROXY.UpstreamProxy("127.0.0.1", upstream.port)
        )
        client = self.connect_client(server)
        client.sendall(b"CONNECT example.org:443 HTTP/1.1\r\n\r\n")
        self.assertIn(b"502 Bad Gateway", recv_until(client, b"\r\n\r\n"))

    def test_upstream_refused_domain_is_not_dialed(self):
        upstream = self.start_server(self._upstream_handler())
        server = self.start_proxy(
            upstream_proxy=PROXY.UpstreamProxy("127.0.0.1", upstream.port)
        )
        client = self.connect_client(server)
        client.sendall(b"CONNECT evil.example:443 HTTP/1.1\r\n\r\n")
        self.assertIn(b"403 Forbidden", recv_until(client, b"\r\n\r\n"))
        self.assertEqual(upstream.connections, 0)

    def test_upstream_unreachable_becomes_502(self):
        closed = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
        closed.bind(("127.0.0.1", 0))
        closed_port = closed.getsockname()[1]
        closed.close()
        server = self.start_proxy(upstream_proxy=PROXY.UpstreamProxy("127.0.0.1", closed_port))
        client = self.connect_client(server)
        client.sendall(b"CONNECT example.org:443 HTTP/1.1\r\n\r\n")
        self.assertIn(b"502 Bad Gateway", recv_until(client, b"\r\n\r\n"))

    def test_upstream_timeout_becomes_504(self):
        def silent(connection, state):
            recv_until(connection, b"\r\n\r\n")
            threading.Event().wait(1.5)

        upstream = self.start_server(silent)
        server = self.start_proxy(
            upstream_proxy=PROXY.UpstreamProxy("127.0.0.1", upstream.port),
            connect_timeout=0.3,
        )
        client = self.connect_client(server)
        client.sendall(b"CONNECT example.org:443 HTTP/1.1\r\n\r\n")
        self.assertIn(b"504 Gateway Timeout", recv_until(client, b"\r\n\r\n"))

    def test_bad_upstream_status_line_becomes_502(self):
        upstream = self.start_server(self._upstream_handler(reply=b"garbage\r\n\r\n"))
        server = self.start_proxy(
            upstream_proxy=PROXY.UpstreamProxy("127.0.0.1", upstream.port)
        )
        client = self.connect_client(server)
        client.sendall(b"CONNECT example.org:443 HTTP/1.1\r\n\r\n")
        self.assertIn(b"502 Bad Gateway", recv_until(client, b"\r\n\r\n"))

    def test_upstream_mode_never_resolves_locally(self):
        def exploding_resolver(*args, **kwargs):
            raise AssertionError("upstream mode must not resolve the target locally")

        upstream = self.start_server(self._upstream_handler())
        server = self.start_proxy(
            upstream_proxy=PROXY.UpstreamProxy("127.0.0.1", upstream.port),
            resolver=exploding_resolver,
        )
        client = self.connect_client(server)
        client.sendall(b"CONNECT example.org:443 HTTP/1.1\r\n\r\n")
        response = recv_until(client, b"\r\n\r\n")
        self.assertIn(b"200 Connection Established", response)

    def test_plain_http_request_uses_absolute_form(self):
        def handler(connection, state):
            state["request"] = recv_until(connection, b"\r\n\r\n")
            connection.sendall(b"HTTP/1.1 200 OK\r\nContent-Length: 2\r\n\r\nok")

        upstream = self.start_server(handler)
        server = self.start_proxy(
            upstream_proxy=PROXY.UpstreamProxy("127.0.0.1", upstream.port),
            # Plain HTTP to an explicit port still has to pass the port gate.
            allow_ports=(443,),
        )
        client = self.connect_client(server)
        client.sendall(
            b"GET http://example.org:443/probe HTTP/1.1\r\nHost: example.org\r\n\r\n"
        )
        response = recv_until(client, b"ok")
        self.assertIn(b"200 OK", response)
        self.assertIn(b"ok", response)
        self.assertIn(b"GET http://example.org:443/probe HTTP/1.1", upstream.state["request"])


class CliTest(unittest.TestCase):
    def test_upstream_flag_is_accepted(self):
        import io
        import contextlib

        with mock.patch.object(PROXY, "ProxyServer") as server_class:
            with mock.patch.object(PROXY.LOG, "info"):
                with contextlib.redirect_stderr(io.StringIO()):
                    sink = mock.Mock()
                    server_class.return_value.serve_forever.side_effect = KeyboardInterrupt
                    server_class.return_value.server_close = sink
                    PROXY.main(["--host", "127.0.0.1", "--port", "18089",
                                "--upstream-proxy", "http://127.0.0.1:7897"])
        kwargs = server_class.call_args.kwargs
        self.assertEqual(kwargs["upstream_proxy"].port, 7897)
        self.assertEqual(kwargs["upstream_proxy"].host, "127.0.0.1")

    def test_invalid_upstream_flag_exits(self):
        import contextlib
        import io

        with contextlib.redirect_stderr(io.StringIO()):
            with self.assertRaises(SystemExit):
                PROXY.main(["--host", "127.0.0.1", "--upstream-proxy",
                            "http://user:pass@127.0.0.1:7897"])


if __name__ == "__main__":
    unittest.main(verbosity=2)
