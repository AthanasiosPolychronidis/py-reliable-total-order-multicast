import json
import os
import queue
import socket
import threading
from dotenv import load_dotenv

load_dotenv()

DIR_HOST = os.getenv("DIR_HOST", "127.0.0.1")
DIR_PORT = int(os.getenv("DIR_PORT", "3000"))


class GroupComm:
    def __init__(self):
        self._next_gd = 1
        self._groups = {}
        self._lock = threading.Lock()

    def join(self, group_name, udp_port=0):
        # 1. Create and bind the UDP socket for group DATA messages
        udp_sock = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
        udp_sock.bind(("0.0.0.0", udp_port))
        actual_udp_port = udp_sock.getsockname()[1]


        tcp_sock = socket.create_connection((DIR_HOST, DIR_PORT))

        self._send_json(tcp_sock, {
            "type": "JOIN",
            "payload": {
                "group": group_name,
                "udp_port": actual_udp_port,
            },
        })

        ack = self._recv_one_json(tcp_sock)
        payload = ack["payload"]

        with self._lock:
            gd = self._next_gd
            self._next_gd += 1

        group_info = {
            "name": payload["group"],
            "node_id": payload["node_id"],
            "members": payload["members"],
            "members_lock": threading.Lock(),
            "tcp_sock": tcp_sock,
            "udp_sock": udp_sock,
            "queue": queue.Queue(),
            "leave_ack": threading.Event(),
            "active": True,
        }

        with self._lock:
            self._groups[gd] = group_info


        initial_view = {
            "event": "JOIN_SELF",
            "changed_node": group_info["node_id"],
            "members": list(group_info["members"]),
        }
        group_info["queue"].put(("VIEW_CHANGE", initial_view))


        threading.Thread(target=self._listen_tcp, args=(group_info,), daemon=True).start()
        threading.Thread(target=self._listen_udp, args=(group_info,), daemon=True).start()

        return gd

    def send(self, gd, message):
        with self._lock:
            group_info = self._groups[gd]

        packet = {
            "type": "DATA",
            "from": group_info["node_id"],
            "payload": message,
        }
        raw = json.dumps(packet).encode("utf-8")

        # Snapshot members under lock before sending
        with group_info["members_lock"]:
            targets = list(group_info["members"])

        for member in targets:
            addr = (member["ip"], member["udp_port"])
            group_info["udp_sock"].sendto(raw, addr)

    def rcv(self, gd, timeout=None):
        with self._lock:
            group_info = self._groups[gd]
        return group_info["queue"].get(timeout=timeout)

    def leave(self, gd):
        with self._lock:
            group_info = self._groups.pop(gd)

        group_info["active"] = False
        self._send_json(group_info["tcp_sock"], {"type": "LEAVE"})
        group_info["leave_ack"].wait(timeout=3.0)

        group_info["tcp_sock"].close()
        group_info["udp_sock"].close()

    def _listen_tcp(self, group_info):
        buffer = ""
        while group_info["active"]:
            try:
                data = group_info["tcp_sock"].recv(4096)
                if not data:
                    break
                buffer += data.decode("utf-8")

                while "\n" in buffer:
                    line, buffer = buffer.split("\n", 1)
                    msg = json.loads(line)

                    if msg["type"] == "VIEW_UPDATE":
                        with group_info["members_lock"]:
                            group_info["members"] = msg["payload"]["members"]
                        group_info["queue"].put(("VIEW_CHANGE", msg["payload"]))

                    elif msg["type"] == "LEAVE_ACK":
                        group_info["leave_ack"].set()
                        return
            except OSError:
                break

    def _listen_udp(self, group_info):
        while group_info["active"]:
            try:
                raw, _ = group_info["udp_sock"].recvfrom(65535)
                msg = json.loads(raw.decode("utf-8"))

                if msg.get("type") == "DATA":
                    group_info["queue"].put(("DATA", {
                        "from": msg["from"],
                        "message": msg["payload"],
                    }))
            except OSError:
                break
            except (json.JSONDecodeError, KeyError):
                continue

    def _send_json(self, sock, msg):
        text = json.dumps(msg) + "\n"
        sock.sendall(text.encode("utf-8"))

    def _recv_one_json(self, sock):
        buffer = ""
        while "\n" not in buffer:
            chunk = sock.recv(4096)
            if not chunk:
                raise ConnectionError("Directory service closed the connection")
            buffer += chunk.decode("utf-8")
        line, _ = buffer.split("\n", 1)
        return json.loads(line)
