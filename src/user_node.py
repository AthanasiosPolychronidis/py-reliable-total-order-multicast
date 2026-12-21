import queue
import threading
from src.group_comm import GroupComm


def receive_loop(comm, gd):
    while True:
        try:
            msg_type, payload = comm.rcv(gd, timeout=1.0)
            if msg_type == "VIEW_CHANGE":
                ids = [m["id"] for m in payload["members"]]
                print(f"\n[VIEW_CHANGE] {payload['event']} ({payload['changed_node']}) -> active: {ids}")
            elif msg_type == "DATA":
                print(f"\n[DATA from {payload['from']}] {payload['message']}")
        except queue.Empty:
            continue
        except (KeyError, OSError):
            break


def create_user_node():
    comm = GroupComm()
    group_name = input("Enter your group name: ").strip()
    gd = comm.join(group_name)

    t = threading.Thread(target=receive_loop, args=(comm, gd), daemon=True)
    t.start()

    print("Type a message and press Enter to send (or /quit to leave):")
    while True:
        text = input()
        if text.strip() == "/quit":
            break
        if text.strip():
            comm.send(gd, text)

    comm.leave(gd)
    print("Left group cleanly.")


if __name__ == "__main__":
    create_user_node()
