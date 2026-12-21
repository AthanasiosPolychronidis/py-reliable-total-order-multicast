import json
import socket
import threading

HOST = "0.0.0.0"
PORT = 3000

# groups["room1"]["node-1"] = {"conn": socket, "ip": "127.0.0.1", "udp_port": 5000}
groups = {}
lock = threading.Lock()
next_id = 1


def send_json(conn, msg):
    text = json.dumps(msg) + "\n"
    conn.sendall(text.encode("utf-8"))


def get_members(group_name):
    members = []
    with lock:
        group = groups.get(group_name, {})
        for node_id, info in group.items():
            members.append({
                "id": node_id,
                "ip": info["ip"],
                "udp_port": info["udp_port"],
            })
    return members


def notify_others(group_name, exclude_id, event, changed_id, members):
    msg = {
        "type": "VIEW_UPDATE",
        "payload": {
            "event": event,
            "changed_node": changed_id,
            "members": members,
        },
    }

    # Grab everyone's socket except the node that joined or left
    targets = []
    with lock:
        group = groups.get(group_name, {})
        for node_id, info in group.items():
            if node_id != exclude_id:
                targets.append(info["conn"])

    for conn in targets:
        send_json(conn, msg)


def handle_join(conn, addr, payload):
    global next_id
    group_name = payload["group"]
    udp_port = payload["udp_port"]

    with lock:
        node_id = f"node-{next_id}"
        next_id += 1

        if group_name not in groups:
            groups[group_name] = {}

        groups[group_name][node_id] = {
            "conn": conn,
            "ip": addr[0],
            "udp_port": udp_port,
        }

    members = get_members(group_name)

    # 1. Tell existing members FIRST
    notify_others(group_name, node_id, "JOIN", node_id, members)

    # 2. THEN confirm to the new member
    send_json(conn, {
        "type": "JOIN_ACK",
        "payload": {
            "node_id": node_id,
            "group": group_name,
            "members": members,
        },
    })
    print(f"[+] {node_id} joined '{group_name}'")
    return group_name, node_id


def handle_leave(conn, group_name, node_id):
    with lock:
        if group_name in groups:
            groups[group_name].pop(node_id, None)

    members = get_members(group_name)

    # 1. Tell remaining members FIRST
    notify_others(group_name, node_id, "LEAVE", node_id, members)

    # 2. THEN confirm to the leaving member
    send_json(conn, {"type": "LEAVE_ACK"})
    print(f"[-] {node_id} left '{group_name}'")


def handle_client(conn, addr):
    group_name = None
    node_id = None
    buffer = ""

    try:
        while True:
            data = conn.recv(4096)
            if not data:
                break

            buffer += data.decode("utf-8")

            while "\n" in buffer:
                line, buffer = buffer.split("\n", 1)
                msg = json.loads(line)

                if msg["type"] == "JOIN":
                    group_name, node_id = handle_join(conn, addr, msg["payload"])

                elif msg["type"] == "LEAVE":
                    handle_leave(conn, group_name, node_id)
                    return
    finally:
        if group_name and node_id:
            with lock:
                still_in = node_id in groups.get(group_name, {})
            if still_in:
                handle_leave(conn, group_name, node_id)
        conn.close()



def create_directory_service():
    server = socket.socket()
    server.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
    server.bind((HOST, PORT))
    server.listen(8)
    print(f"Directory Service listening on {HOST}:{PORT}...")

    while True:
        conn, addr = server.accept()
        thread = threading.Thread(target=handle_client, args=(conn, addr), daemon=True)
        thread.start()


if __name__ == "__main__":
    create_directory_service()
