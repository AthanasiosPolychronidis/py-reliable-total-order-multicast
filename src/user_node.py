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


def print_help():
    print(
        "Commands:\n"
        "  insert [message]  Send a message to the group\n"
        "  overlay           Show current group members\n"
        "  help              Show this help\n"
        "  depart            Leave the group"
    )


def create_user_node():
    comm = GroupComm()
    group_name = input("Enter your group name: ").strip()
    gd = comm.join(group_name)

    t = threading.Thread(target=receive_loop, args=(comm, gd), daemon=True)
    t.start()

    print_help()
    while True:
        line = input("> ")
        command, _, argument = line.strip().partition(" ")
        command = command.lower()

        if command in ("depart", "/quit"):
            break
        if command == "help":
            print_help()
        elif command == "overlay":
            members = comm.overlay(gd)
            print("Current overlay:")
            if members:
                for member in members:
                    print(f"  {member['id']} - {member['ip']}:{member['udp_port']}")
            else:
                print("  (no members)")
        elif command == "insert":
            message = argument.strip() or input("Message: ").strip()
            if message:
                comm.send(gd, message)
        elif line.strip():
            comm.send(gd, line.strip())

    comm.leave(gd)
    print("Left group cleanly.")


if __name__ == "__main__":
    create_user_node()
