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
RETRY_INTERVAL = 0.25
JOIN_SYNC_TIMEOUT = 10.0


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
        udp_sock.settimeout(0.1)

        mreq = struct.pack("4sl", socket.inet_aton(MCAST_GRP), socket.INADDR_ANY)
        udp_sock.setsockopt(socket.IPPROTO_IP, socket.IP_ADD_MEMBERSHIP, mreq)
        udp_sock.setsockopt(socket.IPPROTO_IP, socket.IP_MULTICAST_TTL, 4)
        udp_sock.setsockopt(socket.IPPROTO_IP, socket.IP_MULTICAST_LOOP, 1)

        # 2. Connect to Directory Service via TCP
        tcp_sock = None
        try:
            tcp_sock = socket.create_connection((DIR_HOST, DIR_PORT))
            self._send_json(tcp_sock, {
                "type": "JOIN",
                "payload": {
                    "group": group_name,
                    "udp_port": MCAST_PORT,
                },
            })
            ack = self._recv_one_json(tcp_sock)
        except Exception:
            if tcp_sock is not None:
                tcp_sock.close()
            udp_sock.close()
            raise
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
            "sync_ready": threading.Event(),
            "active": True,
            # Total order & reliability state
            "order_lock": threading.Lock(),
            "local_seq": 0,
            "next_global_seq": 0,
            "next_deliver_seq": 0,
            "sent_data": {},          # msg_id -> DATA packet (for NACK_DATA resends)
            "pending_acks": {},       # msg_id -> members that have not delivered it
            "delivery_events": {},    # msg_id -> event set when all members deliver
            "last_data_send": {},     # msg_id -> last DATA multicast time
            "pending_data": {},       # msg_id -> DATA packet
            "seq_map": {},            # global_seq -> msg_id
            "assigned_seqs": {},      # msg_id -> global_seq (prevents duplicate SEQ)
            "delivered": set(),       # global_seq already delivered
            "last_retry_time": 0.0,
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

        if self._is_sequencer(group_info):
            group_info["sync_ready"].set()

        # Start listeners
        threading.Thread(target=self._listen_tcp, args=(group_info,), daemon=True).start()
        threading.Thread(target=self._listen_udp, args=(group_info,), daemon=True).start()

        deadline = time.monotonic() + JOIN_SYNC_TIMEOUT
        while not group_info["sync_ready"].is_set():
            if time.monotonic() >= deadline:
                self.leave(gd)
                raise TimeoutError(
                    f"Could not synchronize ordering state for group {group_name!r}"
                )
            self._send_mcast(group_info, {
                "type": "JOIN_SYNC_REQUEST",
                "target": group_info["node_id"],
            })
            group_info["sync_ready"].wait(RETRY_INTERVAL)

        return gd

    def send(self, gd, message):
        with self._lock:
            group_info = self._groups[gd]

        with group_info["members_lock"]:
            members = {member["id"] for member in group_info["members"]}

        delivery_event = threading.Event()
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
            group_info["pending_acks"][msg_id] = members
            group_info["delivery_events"][msg_id] = delivery_event
            group_info["last_data_send"][msg_id] = time.monotonic()

        self._send_mcast(group_info, packet)
        return delivery_event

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
        """Deliver all currently contiguous messages."""
        while True:
            seq = group_info["next_deliver_seq"]
            if seq not in group_info["seq_map"]:
                break

            msg_id = group_info["seq_map"][seq]
            if msg_id not in group_info["pending_data"]:
                break

            data_pkt = group_info["pending_data"].pop(msg_id)
            group_info["delivered"].add(seq)
            group_info["next_deliver_seq"] += 1

            group_info["queue"].put(("DATA", {
                "seq": seq,
                "from": data_pkt["from"],
                "message": data_pkt["payload"],
            }))
            self._send_mcast(group_info, {
                "type": "DELIVERY_ACK",
                "msg_id": msg_id,
                "node_id": group_info["node_id"],
            })

    def _retry_pending(self, group_info):
        now = time.monotonic()
        data_packets = []
        requests = []

        with group_info["order_lock"]:
            if not group_info["sync_ready"].is_set():
                return
            if now - group_info["last_retry_time"] < RETRY_INTERVAL:
                return

            group_info["last_retry_time"] = now
            for msg_id, pending in list(group_info["pending_acks"].items()):
                last_sent = group_info["last_data_send"].get(msg_id, now)
                if pending and now - last_sent >= RETRY_INTERVAL:
                    group_info["last_data_send"][msg_id] = now
                    data_packets.append(group_info["sent_data"][msg_id])

            expected_seq = group_info["next_deliver_seq"]
            if expected_seq in group_info["seq_map"]:
                msg_id = group_info["seq_map"][expected_seq]
                if msg_id not in group_info["pending_data"]:
                    requests.append({"type": "NACK_DATA", "msg_id": msg_id})
            elif any(seq > expected_seq for seq in group_info["seq_map"]):
                requests.append({"type": "NACK_SEQ", "seq": expected_seq})
            else:
                missing_seq_msg = next(
                    (
                        msg_id for msg_id in group_info["pending_data"]
                        if msg_id not in group_info["assigned_seqs"]
                    ),
                    None,
                )
                if missing_seq_msg is not None:
                    requests.append({
                        "type": "NACK_SEQ",
                        "msg_id": missing_seq_msg,
                    })

        for packet in data_packets + requests:
            self._send_mcast(group_info, packet)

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
                        if msg["payload"]["event"] == "LEAVE":
                            departed_id = msg["payload"]["changed_node"]
                            with group_info["order_lock"]:
                                for msg_id, pending in list(group_info["pending_acks"].items()):
                                    pending.discard(departed_id)
                                    if not pending:
                                        group_info["pending_acks"].pop(msg_id, None)
                                        group_info["sent_data"].pop(msg_id, None)
                                        group_info["last_data_send"].pop(msg_id, None)
                                        delivery_event = group_info["delivery_events"].pop(
                                            msg_id, None
                                        )
                                        if delivery_event is not None:
                                            delivery_event.set()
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
            except socket.timeout:
                self._retry_pending(group_info)
                continue
            except OSError:
                break

            try:
                msg = json.loads(raw.decode("utf-8"))
                if msg.get("group") != group_info["name"]:
                    continue

                msg_type = msg.get("type")
                if msg_type == "JOIN_SYNC_REQUEST":
                    if self._is_sequencer(group_info):
                        with group_info["order_lock"]:
                            next_seq = group_info["next_global_seq"]
                        self._send_mcast(group_info, {
                            "type": "JOIN_SYNC",
                            "target": msg["target"],
                            "next_seq": next_seq,
                        })
                    continue

                if msg_type == "JOIN_SYNC":
                    if msg.get("target") == group_info["node_id"]:
                        with group_info["order_lock"]:
                            next_seq = msg["next_seq"]
                            group_info["next_deliver_seq"] = next_seq
                            group_info["next_global_seq"] = max(
                                group_info["next_global_seq"], next_seq
                            )
                        group_info["sync_ready"].set()
                    continue

                if not group_info["sync_ready"].is_set():
                    continue

                if msg_type == "DATA":
                    msg_id = msg["msg_id"]
                    with group_info["order_lock"]:
                        assigned_seq = group_info["assigned_seqs"].get(msg_id)
                        if assigned_seq in group_info["delivered"]:
                            self._send_mcast(group_info, {
                                "type": "DELIVERY_ACK",
                                "msg_id": msg_id,
                                "node_id": group_info["node_id"],
                            })
                        else:
                            group_info["pending_data"].setdefault(msg_id, msg)

                        if self._is_sequencer(group_info):
                            if assigned_seq is None:
                                assigned_seq = group_info["next_global_seq"]
                                group_info["next_global_seq"] += 1
                                group_info["assigned_seqs"][msg_id] = assigned_seq
                                group_info["seq_map"][assigned_seq] = msg_id

                            self._send_mcast(group_info, {
                                "type": "SEQ",
                                "msg_id": msg_id,
                                "seq": assigned_seq,
                            })

                        self._try_deliver(group_info)

                elif msg_type == "SEQ":
                    seq = msg["seq"]
                    msg_id = msg["msg_id"]
                    with group_info["order_lock"]:
                        existing_id = group_info["seq_map"].get(seq)
                        if existing_id is None or existing_id == msg_id:
                            group_info["seq_map"][seq] = msg_id
                            group_info["assigned_seqs"][msg_id] = seq
                            group_info["next_global_seq"] = max(
                                group_info["next_global_seq"], seq + 1
                            )

                        self._try_deliver(group_info)

                elif msg_type == "NACK_SEQ" and self._is_sequencer(group_info):
                    with group_info["order_lock"]:
                        if "msg_id" in msg:
                            seq = group_info["assigned_seqs"].get(msg["msg_id"])
                        else:
                            seq = msg["seq"]

                        if seq is not None and seq in group_info["seq_map"]:
                            response = {
                                "type": "SEQ",
                                "msg_id": group_info["seq_map"][seq],
                                "seq": seq,
                            }
                        else:
                            response = None

                    if response is not None:
                        self._send_mcast(group_info, response)

                elif msg_type == "DELIVERY_ACK":
                    msg_id = msg["msg_id"]
                    node_id = msg["node_id"]
                    with group_info["order_lock"]:
                        pending = group_info["pending_acks"].get(msg_id)
                        if pending is not None:
                            pending.discard(node_id)
                            if not pending:
                                group_info["pending_acks"].pop(msg_id, None)
                                group_info["sent_data"].pop(msg_id, None)
                                group_info["last_data_send"].pop(msg_id, None)
                                delivery_event = group_info["delivery_events"].pop(
                                    msg_id, None
                                )
                                if delivery_event is not None:
                                    delivery_event.set()

                elif msg_type == "NACK_DATA":
                    with group_info["order_lock"]:
                        packet = group_info["sent_data"].get(msg["msg_id"])
                    if packet is not None:
                        self._send_mcast(group_info, packet)

            except (json.JSONDecodeError, KeyError):
                continue

            self._retry_pending(group_info)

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
