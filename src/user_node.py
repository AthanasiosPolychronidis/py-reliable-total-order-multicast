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
                print(f"\n[DATA] {payload}")
        except Exception:
            break

def create_user_node():
    comm = GroupComm()
    group_name = input("Enter your group name: ")
    gd = comm.join(group_name)
    t = threading.Thread(target=receive_loop, args=(comm, gd), daemon=True)
    t.start()
    input("Press Enter to leave...\n")
    comm.leave(gd)
    print("Left group cleanly.")

if __name__ == "__main__":
    create_user_node()