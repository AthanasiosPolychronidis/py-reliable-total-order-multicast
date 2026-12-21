import json
import queue
import socket
import threading
import os
from dotenv import load_dotenv

load_dotenv()

DIR_HOST = os.getenv("DIR_HOST", "127.0.0.1")
DIR_PORT = int(os.getenv("DIR_PORT", "3000"))


class GroupComm:
    def __init__(self):
        self._next_gd = 1
        self._groups = {}

    def join(self, group_name, udp_port=5000):
        sock = socket.create_connection((DIR_HOST, DIR_PORT))

        self._send_json(sock, {
            "type": "JOIN",
            "payload": {
                "group": group_name,
                "udp_port": udp_port,
            },
        })

        ack = self._recv_one_json(sock)
        payload = ack["payload"]

        gd = self._next_gd
        self._next_gd += 1

        group_info = {
            "name": payload["group"],
            "node_id": payload["node_id"],
            "members": payload["members"],
            "sock": sock,
            "queue": queue.Queue(),
            "leave_ack": threading.Event(),
        }
        self._groups[gd] = group_info

        # Tell the app about its own initial membership view
        initial_view = {
            "event": "JOIN_SELF",
            "changed_node": group_info["node_id"],
            "members": group_info["members"],
        }
        group_info["queue"].put(("VIEW_CHANGE", initial_view))

        # Start listening for VIEW_UPDATE and LEAVE_ACK in the background
        thread = threading.Thread(target=self._listen_tcp, args=(group_info,), daemon=True)
        thread.start()

        return gd

    def leave(self, gd):
        state = self._groups.pop(gd)
        self._send_json(state["sock"], {"type": "LEAVE"})
        state["leave_ack"].wait()
        state["sock"].close()

    def rcv(self, gd):
        state = self._groups[gd]
        return state["queue"].get()

    def _listen_tcp(self, state):
        buffer = ""

        while True:
            data = state["sock"].recv(4096)
            if not data:
                break

            buffer += data.decode("utf-8")

            while "\n" in buffer:
                line, buffer = buffer.split("\n", 1)
                msg = json.loads(line)

                if msg["type"] == "VIEW_UPDATE":
                    state["members"] = msg["payload"]["members"]
                    state["queue"].put(("VIEW_CHANGE", msg["payload"]))

                elif msg["type"] == "LEAVE_ACK":
                    state["leave_ack"].set()
                    return

    def _send_json(self, sock, msg):
        text = json.dumps(msg) + "\n"
        sock.sendall(text.encode("utf-8"))

    def _recv_one_json(self, sock):
        buffer = ""
        while "\n" not in buffer:
            buffer += sock.recv(4096).decode("utf-8")

        line, _ = buffer.split("\n", 1)
        return json.loads(line)
