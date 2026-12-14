"""Run inside the disposable lab. No published ports or external servers."""
import os
import socket
import sqlite3
import ssl
import sys
import time
import uuid
from pathlib import Path

from google.protobuf import descriptor_pb2, descriptor_pool, message_factory
from websockets.sync.client import connect
from websockets.exceptions import ConnectionClosed

pool = descriptor_pool.DescriptorPool()
pool.Add(descriptor_pb2.FileDescriptorSet.FromString(Path("r.pb").read_bytes()).file[0])
Message = message_factory.GetMessageClass(pool.FindMessageTypeByName("hbb.RendezvousMessage"))
key = Path("/data/id_ed25519.pub").read_text().strip()
tls = ssl.create_default_context(cafile="test.crt")
# Keep the synchronous probe deterministic across OpenSSL session ticket timing.
tls.maximum_version = ssl.TLSVersion.TLSv1_2


def packet(kind, **fields):
    return Message(**{kind: fields}).SerializeToString()


def ws(endpoint="id"):
    return connect("wss://rd.test/ws/" + endpoint, ssl=tls, proxy=None,
                   ping_interval=None, close_timeout=2, open_timeout=5)


def parse(data, kind):
    msg = Message.FromString(data)
    assert msg.WhichOneof("union") == kind, (kind, msg.WhichOneof("union"))
    return getattr(msg, kind)


def register(conn, device, result=0, pk=b"K"*32, uid=b"U"*16):
    conn.send(packet("register_pk", id=device, uuid=uid, pk=pk))
    response = parse(conn.recv(timeout=5), "register_pk_response")
    assert response.result == result, (response.result, result)
    return response.keep_alive


def online(*ids):
    with ws() as conn:
        conn.send(packet("online_request", peers=ids))
        return parse(conn.recv(timeout=5), "online_response").states


def idle(seconds):
    with ws() as conn:
        interval = register(conn, "10000001")
        start = time.monotonic()
        count = 0
        while time.monotonic() - start < seconds:
            assert conn.recv(timeout=interval * 1.5) == b""
            conn.send(b"")
            count += 1
            if count % 10 == 0:
                print("idle", round(time.monotonic() - start, 1), count, flush=True)
        assert online("10000001") == b"\x80"
        print("idle PASS", count)


if __name__ == "__main__" and len(sys.argv) > 1:
    idle(int(sys.argv[1]))
    sys.exit()


class Wire:
    def __init__(self, mode, relay=False, port=21116):
        self.mode = mode
        if mode == "ws":
            self.conn = ws("relay" if relay else "id")
        elif mode == "udp":
            self.conn = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
            self.conn.settimeout(5)
            self.conn.connect(("hbbs", 21116))
        else:
            self.conn = socket.create_connection(("hbbr", 21117) if relay else ("hbbs", port), 8)

    def send(self, data):
        if self.mode == "ws":
            self.conn.send(data)
        elif self.mode == "udp":
            self.conn.sendall(data)
        else:
            n = len(data)
            width = max(1, (n.bit_length() + 9) // 8)
            self.conn.sendall(((n << 2) + width - 1).to_bytes(width, "little") + data)

    def exact(self, n):
        data = bytearray()
        while len(data) < n:
            chunk = self.conn.recv(n - len(data))
            assert chunk, "unexpected EOF"
            data.extend(chunk)
        return bytes(data)

    def recv(self, timeout=8):
        if self.mode == "ws":
            while True:
                data = self.conn.recv(timeout=timeout)
                if data:
                    return data
                self.send(b"")
        if self.mode == "udp":
            return self.conn.recv(65536)
        first = self.exact(1)
        header = first + self.exact(first[0] & 3)
        return self.exact(int.from_bytes(header, "little") >> 2)

    def close(self):
        self.conn.close()


def matrix(left, right, device):
    target = Wire("udp" if right == "tcp" else "ws")
    register(target, device)
    target.send(packet("register_peer", id=device))
    assert not parse(target.recv(), "register_peer_response").request_pk
    assert online(device, "00000000") == b"\x80"

    ctl = Wire(left)
    ctl.send(packet("punch_hole_request", id=device, licence_key=key, nat_type=2))
    local = left == right == "tcp"
    push = parse(target.recv(), "fetch_local_addr" if local else "punch_hole")
    if not local:
        assert push.nat_type == 2
    reply = Wire(right)
    if local:
        reply.send(packet("local_addr", id=device, socket_addr=push.socket_addr,
                          local_addr=push.socket_addr, version="1.5.5"))
        assert parse(ctl.recv(), "punch_hole_response").is_local
    else:
        nonce = str(uuid.uuid4())
        reply.send(packet("relay_response", id=device, socket_addr=push.socket_addr,
                          uuid=nonce, version="1.5.5", relay_server="rd.test"))
        response = parse(ctl.recv(), "relay_response")
        assert response.uuid == nonce and response.pk
    reply.close()
    ctl.close()

    ctl = Wire(left)
    nonce = str(uuid.uuid4())
    ctl.send(packet("request_relay", id=device, uuid=nonce, licence_key=key,
                    relay_server="rd.test", token="discard"))
    push = parse(target.recv(), "request_relay")
    assert push.uuid == nonce and not push.token
    reply = Wire(right)
    reply.send(packet("relay_response", socket_addr=push.socket_addr))
    parse(ctl.recv(), "relay_response")
    reply.close()
    ctl.close()
    target.close()
    exchange(left, right, nonce, 16)
    print(left, right, "PASS", flush=True)


def exchange(left, right, nonce, blocks):
    local = left == right == "tcp"
    a, b = Wire(left, True), Wire(right, True)
    for leg in (a, b):
        leg.send(packet("request_relay", uuid=nonce, licence_key=key))
    time.sleep(.15)
    for sender, receiver in ((a, b), (b, a)):
        for _ in range(blocks):
            payload = os.urandom(262144)
            if local:
                sender.conn.sendall(payload)
                assert receiver.exact(len(payload)) == payload
            else:
                sender.send(payload)
                assert receiver.recv() == payload
    a.close()
    b.close()


def soak(mib):
    assert mib > 0
    exchange("ws", "ws", str(uuid.uuid4()), 4 * mib)
    print("relay load PASS", mib, "MiB each direction", flush=True)
    with ws("relay") as a, ws("relay") as b, ws() as unregistered:
        request = packet("request_relay", uuid=str(uuid.uuid4()), licence_key=key)
        a.send(request)
        b.send(request)
        a.send(b"paired")
        assert b.recv(5) == b"paired"
        start = time.monotonic()
        for conn in (unregistered, a, b):
            try:
                conn.recv(40)
                raise AssertionError("silent socket remained open")
            except ConnectionClosed:
                assert 27 < time.monotonic() - start < 42
    print("unregistered and fully silent relay deadlines PASS")


def negative():
    device = "12345678"
    with ws() as first, ws() as second:
        first.send(packet("register_peer", id=device))
        assert parse(first.recv(5), "register_peer_response").request_pk
        assert online(device) == b"\0"
        register(first, device)
        with ws() as bad:
            register(bad, device, 2, pk=b"X"*32)
        with ws() as bad:
            register(bad, device, 2, uid=b"Y"*16)
        register(second, device)
        first.close()
        assert online(device) == b"\x80"
        second.send(packet("register_peer", id=device))
        assert not parse(second.recv(5), "register_peer_response").request_pk
        assert second.recv(20) == b""
        second.send(b"")
    time.sleep(.2)
    assert online(device) == b"\0"
    with ws("relay") as bad:
        bad.send(packet("request_relay", uuid=str(uuid.uuid4()), licence_key="wrong"))
        try:
            bad.recv(4)
            raise AssertionError("bad relay key accepted")
        except ConnectionClosed:
            pass
    with ws() as ctl:
        ctl.send(packet("punch_hole_request", id=device, licence_key="wrong"))
        assert parse(ctl.recv(5), "punch_hole_response").failure == 3
    with ws() as conn:
        register(conn, "12345679")
        conn.socket.shutdown(socket.SHUT_RDWR)
    time.sleep(.3)
    with ws() as conn:
        register(conn, "12345679")
        assert online("12345679") == b"\x80"
    print("identity, replacement, heartbeat, relay key, reset PASS", flush=True)


def bounds():
    with connect("ws://baseline:21118", proxy=None) as legacy:
        register(legacy, "31000001", 6)
    with ws() as oversized:
        oversized.send(bytes(65537))
        try:
            oversized.recv(4)
            raise AssertionError("oversized frame accepted")
        except ConnectionClosed:
            pass
    with ws() as silent:
        silent.send(b"")
        try:
            silent.recv(4)
            raise AssertionError("heartbeat before registration")
        except ConnectionClosed:
            pass
    print("default-off, oversized frame and unauthenticated heartbeat PASS")


def extra():
    with ws() as a, ws() as b:
        register(a, "21000001")
        register(b, "21000002")
        assert online("21000001", "missing", "21000002") == b"\xa0"
        tcp = Wire("tcp", port=21115)
        tcp.send(packet("online_request", peers=["21000001", "missing", "21000002"]))
        assert parse(tcp.recv(), "online_response").states == b"\xa0"
        tcp.close()
        for i in range(2):
            ctl = Wire("ws")
            ctl.send(packet("punch_hole_request", id="21000002", licence_key=key))
            push = parse(b.recv(4), "punch_hole")
            assert push.nat_type == 2
            ctl.close()
        a.send(packet("register_peer", id="21000002"))
        try:
            a.recv(3)
            raise AssertionError("accepted another device id")
        except ConnectionClosed:
            pass
        assert online("21000001", "21000002") == b"\x40"
    with connect("ws://hbbs:21118", additional_headers={"X-Real-IP": "203.0.113.8"},
                 proxy=None, ping_interval=None) as direct:
        register(direct, "21000003")
        db = sqlite3.connect("file:/data/db_v2.sqlite3?mode=ro", uri=True)
        rows = db.execute("SELECT info FROM peer WHERE id IN ('21000001','21000003')").fetchall()
        assert len(rows) == 2 and rows[0] == rows[1] and direct.local_address[0] in rows[0][0]
        db.close()
    with ws() as silent:
        period = register(silent, "21000004")
        assert silent.recv(period + 2) == b""
        silent.pong(b"")
        time.sleep(int(os.environ.get("TIMEOUT", "6")))
        assert online("21000004") == b"\0"
    print("shared IP, TCP presence, proxy trust and silent session expiry PASS")


def wait_for_shutdown():
    with ws() as conn:
        register(conn, "21000005")
        Path("/tmp/session-ready").touch()
        try:
            while True:
                assert conn.recv(20) == b""
                conn.send(b"")
        except ConnectionClosed as closed:
            assert closed.rcvd is not None, "hbbs reset the connection without Close"
            print("registered WebSocket shutdown frame PASS")


def after_restart():
    assert online("21000005") == b"\0"
    assert online("21000001") == b"\0"
    with ws() as bad:
        register(bad, "21000001", 2, pk=b"X"*32)
    with ws() as fresh:
        register(fresh, "21000001")
        assert online("21000001") == b"\x80"
    print("persisted identity and registration after restart PASS")


if __name__ == "__main__":
    for i, pair in enumerate([("tcp", "tcp"), ("ws", "tcp"), ("tcp", "ws"), ("ws", "ws")]):
        matrix(*pair, str(32100000 + i))
    negative()
    extra()
    bounds()
