import json
import os
import queue
import socket
import struct
import threading
import time
from dotenv import load_dotenv

load_dotenv()

DIR_HOST = os.getenv("DIR_HOST", "127.0.0.1")
DIR_PORT = int(os.getenv("DIR_PORT", "3000"))

MCAST_GRP = os.getenv("MCAST_GRP", "239.1.1.1")
MCAST_PORT = int(os.getenv("MCAST_PORT", "5007"))


class GroupComm:
    def __init__(self):
        self._next_gd = 1
        self._groups = {}
        self._lock = threading.Lock()

    def join(self, group_name):
        # 1. Create UDP socket for real IP Multicast
        udp_sock = socket.socket(socket.AF_INET, socket.SOCK_DGRAM, socket.IPPROTO_UDP)
        udp_sock.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
        if hasattr(socket, "SO_REUSEPORT"):
            udp_sock.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEPORT, 1)

        udp_sock.bind(("", MCAST_PORT))

        mreq = struct.pack("4sl", socket.inet_aton(MCAST_GRP), socket.INADDR_ANY)
        udp_sock.setsockopt(socket.IPPROTO_IP, socket.IP_ADD_MEMBERSHIP, mreq)
        udp_sock.setsockopt(socket.IPPROTO_IP, socket.IP_MULTICAST_TTL, 4)
        udp_sock.setsockopt(socket.IPPROTO_IP, socket.IP_MULTICAST_LOOP, 1)

        # 2. Connect to Directory Service via TCP
        tcp_sock = socket.create_connection((DIR_HOST, DIR_PORT))
        self._send_json(tcp_sock, {
            "type": "JOIN",
            "payload": {
                "group": group_name,
                "udp_port": MCAST_PORT,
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
            "mcast_addr": (MCAST_GRP, MCAST_PORT),
            "queue": queue.Queue(),
            "leave_ack": threading.Event(),
            "active": True,
            # Total order & reliability state
            "order_lock": threading.Lock(),
            "local_seq": 0,
            "next_global_seq": 0,     # used only by sequencer
            "next_deliver_seq": 0,    # used by every node
            "sent_data": {},          # msg_id -> DATA packet (for NACK_DATA resends)
            "pending_data": {},       # msg_id -> DATA packet
            "seq_map": {},            # global_seq -> msg_id
            "assigned_seqs": {},      # msg_id -> global_seq (prevents duplicate SEQ)
            "delivered": set(),       # global_seq already delivered
            "last_nack_time": 0.0,
        }

        with self._lock:
            self._groups[gd] = group_info

        # Deliver initial membership view
        initial_view = {
            "event": "JOIN_SELF",
            "changed_node": group_info["node_id"],
            "members": list(group_info["members"]),
        }
        group_info["queue"].put(("VIEW_CHANGE", initial_view))

        # Start listeners
        threading.Thread(target=self._listen_tcp, args=(group_info,), daemon=True).start()
        threading.Thread(target=self._listen_udp, args=(group_info,), daemon=True).start()

        return gd

    def send(self, gd, message):
        with self._lock:
            group_info = self._groups[gd]

        with group_info["order_lock"]:
            local_seq = group_info["local_seq"]
            group_info["local_seq"] += 1
            msg_id = f"{group_info['node_id']}:{local_seq}"

            packet = {
                "type": "DATA",
                "msg_id": msg_id,
                "from": group_info["node_id"],
                "payload": message,
            }
            group_info["sent_data"][msg_id] = packet

        self._send_mcast(group_info, packet)

    def rcv(self, gd, timeout=None):
        with self._lock:
            group_info = self._groups[gd]
        return group_info["queue"].get(timeout=timeout)

    def overlay(self, gd):
        with self._lock:
            group_info = self._groups[gd]
        with group_info["members_lock"]:
            return [dict(member) for member in group_info["members"]]

    def leave(self, gd):
        with self._lock:
            group_info = self._groups.pop(gd)

        group_info["active"] = False
        self._send_json(group_info["tcp_sock"], {"type": "LEAVE"})
        group_info["leave_ack"].wait(timeout=3.0)

        group_info["tcp_sock"].close()
        group_info["udp_sock"].close()

    def _is_sequencer(self, group_info):
        """Member with the smallest node_id (e.g. 'node-1') is the fixed sequencer."""
        with group_info["members_lock"]:
            if not group_info["members"]:
                return False
            ids = [m["id"] for m in group_info["members"]]
        smallest = min(ids, key=lambda x: int(x.split("-")[1]))
        return group_info["node_id"] == smallest

    def _send_mcast(self, group_info, packet):
        packet = {**packet, "group": group_info["name"]}
        raw = json.dumps(packet).encode("utf-8")
        group_info["udp_sock"].sendto(raw, group_info["mcast_addr"])

    def _try_deliver(self, group_info):
        """Caller must hold group_info['order_lock']."""
        while True:
            seq = group_info["next_deliver_seq"]
            if seq not in group_info["seq_map"]:
                break

            msg_id = group_info["seq_map"][seq]
            if msg_id not in group_info["pending_data"]:
                # We know seq exists, but missed its DATA packet -> ask sender to resend
                now = time.monotonic()
                if now - group_info["last_nack_time"] > 0.05:
                    group_info["last_nack_time"] = now
                    self._send_mcast(group_info, {
                        "type": "NACK_DATA",
                        "msg_id": msg_id,
                    })
                break

            data_pkt = group_info["pending_data"].pop(msg_id)
            group_info["delivered"].add(seq)
            group_info["next_deliver_seq"] += 1

            group_info["queue"].put(("DATA", {
                "seq": seq,
                "from": data_pkt["from"],
                "message": data_pkt["payload"],
            }))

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
                if msg.get("group") != group_info["name"]:
                    continue

                msg_type = msg.get("type")

                if msg_type == "DATA":
                    msg_id = msg["msg_id"]
                    with group_info["order_lock"]:
                        if msg_id not in group_info["pending_data"] and msg_id not in group_info["assigned_seqs"]:
                            group_info["pending_data"][msg_id] = msg

                        # If I am the sequencer, assign a global sequence number
                        if self._is_sequencer(group_info) and msg_id not in group_info["assigned_seqs"]:
                            seq = group_info["next_global_seq"]
                            group_info["next_global_seq"] += 1
                            group_info["assigned_seqs"][msg_id] = seq
                            group_info["seq_map"][seq] = msg_id
                            self._send_mcast(group_info, {
                                "type": "SEQ",
                                "msg_id": msg_id,
                                "seq": seq,
                            })

                        self._try_deliver(group_info)

                elif msg_type == "SEQ":
                    seq = msg["seq"]
                    msg_id = msg["msg_id"]
                    with group_info["order_lock"]:
                        if seq not in group_info["seq_map"] and seq not in group_info["delivered"]:
                            group_info["seq_map"][seq] = msg_id

                        # Gap detected: ask sequencer to resend missing SEQ
                        if seq > group_info["next_deliver_seq"]:
                            now = time.monotonic()
                            if now - group_info["last_nack_time"] > 0.05:
                                group_info["last_nack_time"] = now
                                self._send_mcast(group_info, {
                                    "type": "NACK_SEQ",
                                    "seq": group_info["next_deliver_seq"],
                                })

                        self._try_deliver(group_info)

                elif msg_type == "NACK_SEQ":
                    if self._is_sequencer(group_info):
                        missing_seq = msg["seq"]
                        with group_info["order_lock"]:
                            if missing_seq in group_info["seq_map"]:
                                self._send_mcast(group_info, {
                                    "type": "SEQ",
                                    "msg_id": group_info["seq_map"][missing_seq],
                                    "seq": missing_seq,
                                })

                elif msg_type == "NACK_DATA":
                    missing_id = msg["msg_id"]
                    with group_info["order_lock"]:
                        if missing_id in group_info["sent_data"]:
                            self._send_mcast(group_info, group_info["sent_data"][missing_id])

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
