"""Small mTLS fixture for integration tests without Python package dependencies."""
from contextlib import contextmanager
from pathlib import Path
import socket
import ssl

DATA = Path(__file__).resolve().parents[1] / "data"


# Short CBOR strings and fixed parameters keep this test independent of the Dashboard packages.
def tls_context(identity):
    context = ssl.create_default_context(cafile=str(DATA / "tls_channel_test_ca.pem"))
    prefix = DATA / ("tls_channel_test_" + identity)
    context.load_cert_chain(prefix.with_suffix(".pem"), prefix.with_suffix(".key"))
    return context


@contextmanager
def control_socket(control, identity):
    with socket.create_connection(control, timeout=3) as raw:
        with tls_context(identity).wrap_socket(raw, server_hostname=control[0]) as sock:
            yield sock


def send(sock, command, params):
    query = b"\xa2\x67command" + bytes([0x60 + len(command)]) + command.encode() + b"\x66params" + params
    sock.sendall(len(query).to_bytes(4, "big") + query)


def exchange(sock, command, params=b"\xa0"):
    send(sock, command, params)
    with sock.makefile("rb") as stream:
        return stream.read(int.from_bytes(stream.read(4), "big"))


def update(control, version, action, value, error=False):
    def text(value):
        data = value.encode()
        size = len(data)
        return (bytes([0x60 + size]) if size < 24 else bytes([0x78, size])) + data

    assert 0 < version < 24
    params = (b"\xa4\x6arequest_id\x01\x67version" + bytes([version]) +
              b"\x66action" + text(action) + b"\x65value" + text(value))
    with control_socket(control, "dashboard") as sock:
        identified = exchange(sock, "server.identify")
        assert b"server.identified" in identified and b"revocations" not in identified
        result = exchange(sock, "revocation.update", params)
        assert b"revocation.result" in result and (b"\x65error" in result) == error, result
        if not error:
            assert b"\x67version" + bytes([version + 1]) in result, result
