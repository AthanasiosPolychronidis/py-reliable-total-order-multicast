import argparse
import queue
import time
from src.group_comm import GroupComm


def run_benchmark(role, group_name, num_nodes, num_msgs):
    comm = GroupComm()
    gd = comm.join(group_name)

    my_id = None
    active_members = []

    print(f"[BENCH] Joined '{group_name}' as {role}. Waiting for N={num_nodes} members...")

    # 1. Wait until all N members are in the group (view stabilizes)
    while len(active_members) < num_nodes:
        msg_type, payload = comm.rcv(gd)
        if msg_type == "VIEW_CHANGE":
            active_members = payload["members"]
            if my_id is None and payload["event"] == "JOIN_SELF":
                my_id = payload["changed_node"]
            ids = [m["id"] for m in active_members]
            print(f"[VIEW] {len(active_members)}/{num_nodes} active: {ids}")

    # Small grace period so every node's UDP listener is ready
    time.sleep(0.5)

    if role == "sender":
        print(f"[SENDER {my_id}] Sending K={num_msgs} messages ({num_msgs - 1} -> 0)...")
        acks_received = set()
        expected_acks = num_nodes - 1

        t_start = time.perf_counter()

        for seq in range(num_msgs - 1, -1, -1):
            comm.send(gd, {"bench_seq": seq})

        # Wait for all N - 1 ACKs on message 0
        while len(acks_received) < expected_acks:
            try:
                msg_type, payload = comm.rcv(gd, timeout=1.0)
            except queue.Empty:
                continue

            if msg_type == "DATA":
                body = payload["message"]
                if isinstance(body, dict) and body.get("bench_ack"):
                    sender_id = body.get("from", payload["from"])
                    if sender_id != my_id:
                        acks_received.add(sender_id)
                        print(f"[ACK] {len(acks_received)}/{expected_acks} from {sender_id}")

        elapsed_ms = (time.perf_counter() - t_start) * 1000
        print("\n=== BENCHMARK RESULT ===")
        print(f"N = {num_nodes} members")
        print(f"K = {num_msgs} messages")
        print(f"Total latency = {elapsed_ms:.2f} ms")
        print("========================\n")

    else:
        print(f"[RECEIVER {my_id}] Waiting for K={num_msgs} messages...")
        received_count = 0

        while True:
            try:
                msg_type, payload = comm.rcv(gd, timeout=1.0)
            except queue.Empty:
                continue

            if msg_type == "DATA":
                body = payload["message"]
                if isinstance(body, dict) and "bench_seq" in body:
                    received_count += 1
                    if body["bench_seq"] == 0:
                        print(
                            f"[RECEIVER {my_id}] Got seq=0 "
                            f"({received_count}/{num_msgs} total). Sending ACK..."
                        )
                        comm.send(gd, {"bench_ack": True, "from": my_id})
                        break

        # Brief wait so the ACK finishes going out before leaving
        time.sleep(0.5)

    comm.leave(gd)
    print(f"[{role.upper()} {my_id}] Left group cleanly.")


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description="Reliable Total Order Multicast Benchmark")
    parser.add_argument("--role", choices=["sender", "receiver"], required=True)
    parser.add_argument("--group", default="bench-room")
    parser.add_argument("--n", type=int, required=True, help="Total number of nodes N (e.g. 2, 3, 4)")
    parser.add_argument("--k", type=int, required=True, help="Number of messages K to send (e.g. 100, 500, 1000)")
    args = parser.parse_args()

    run_benchmark(args.role, args.group, args.n, args.k)
