import argparse
import queue
import time

from src.group_comm import GroupComm


def run_benchmark(role, group_name, num_nodes, num_msgs, timeout=60.0):
    if role not in ("sender", "receiver"):
        raise ValueError("Role must be 'sender' or 'receiver'")
    if num_nodes < 2:
        raise ValueError("The benchmark requires at least two nodes")
    if num_msgs < 1:
        raise ValueError("The benchmark requires at least one message")
    if timeout <= 0:
        raise ValueError("Timeout must be positive")

    comm = GroupComm()
    gd = comm.join(group_name)

    try:
        my_id = None
        active_members = []
        deadline = time.monotonic() + timeout

        print(f"[BENCH] Joined '{group_name}' as {role}. Waiting for N={num_nodes} members...")

        while len(active_members) < num_nodes:
            remaining = deadline - time.monotonic()
            if remaining <= 0:
                raise TimeoutError(f"Timed out waiting for {num_nodes} group members")
            try:
                msg_type, payload = comm.rcv(gd, timeout=remaining)
            except queue.Empty:
                raise TimeoutError(f"Timed out waiting for {num_nodes} group members")

            if msg_type == "VIEW_CHANGE":
                active_members = payload["members"]
                if len(active_members) > num_nodes:
                    raise RuntimeError(
                        f"Expected exactly {num_nodes} nodes, found {len(active_members)}"
                    )
                if my_id is None and payload["event"] == "JOIN_SELF":
                    my_id = payload["changed_node"]
                ids = [member["id"] for member in active_members]
                print(f"[VIEW] {len(active_members)}/{num_nodes} active: {ids}")

        if my_id is None:
            raise RuntimeError("Directory service did not identify this benchmark node")

        time.sleep(0.5)

        if role == "sender":
            print(f"[SENDER {my_id}] Sending K={num_msgs} messages ({num_msgs - 1} -> 0)...")
            acks_received = set()
            expected_ack_ids = {
                member["id"] for member in active_members if member["id"] != my_id
            }
            t_start = time.perf_counter()
            for seq in range(num_msgs - 1, -1, -1):
                comm.send(gd, {"bench_seq": seq})

            deadline = time.monotonic() + timeout
            while not expected_ack_ids.issubset(acks_received):
                remaining = deadline - time.monotonic()
                if remaining <= 0:
                    missing = expected_ack_ids - acks_received
                    raise TimeoutError(f"Timed out waiting for ACKs from {sorted(missing)}")
                try:
                    msg_type, payload = comm.rcv(gd, timeout=remaining)
                except queue.Empty:
                    raise TimeoutError("Timed out waiting for benchmark ACKs")

                if msg_type == "DATA":
                    body = payload["message"]
                    if isinstance(body, dict) and body.get("bench_ack"):
                        sender_id = body.get("from", payload["from"])
                        if sender_id in expected_ack_ids:
                            acks_received.add(sender_id)

            elapsed_ms = (time.perf_counter() - t_start) * 1000
            print("\n=== BENCHMARK RESULT ===")
            print(f"N = {num_nodes} members")
            print(f"K = {num_msgs} messages")
            print(f"Total latency = {elapsed_ms:.2f} ms")
            print("========================\n")
        else:
            print(f"[RECEIVER {my_id}] Waiting for K={num_msgs} messages...")
            expected = range(num_msgs - 1, -1, -1)
            received = []
            seen = set()
            benchmark_sender = None
            deadline = time.monotonic() + timeout

            while True:
                remaining = deadline - time.monotonic()
                if remaining <= 0:
                    raise TimeoutError(
                        f"Timed out after receiving {len(received)}/{num_msgs} messages"
                    )
                try:
                    msg_type, payload = comm.rcv(gd, timeout=remaining)
                except queue.Empty:
                    raise TimeoutError(
                        f"Timed out after receiving {len(received)}/{num_msgs} messages"
                    )

                if msg_type != "DATA":
                    continue

                body = payload["message"]
                if not isinstance(body, dict) or "bench_seq" not in body:
                    continue

                seq = body["bench_seq"]
                if type(seq) is not int or seq < 0 or seq >= num_msgs:
                    raise RuntimeError(f"Unexpected benchmark sequence number: {seq!r}")
                if seq in seen:
                    raise RuntimeError(f"Duplicate benchmark sequence number: {seq}")

                if benchmark_sender is None:
                    benchmark_sender = payload["from"]
                elif payload["from"] != benchmark_sender:
                    raise RuntimeError("Benchmark messages came from multiple senders")

                received.append(seq)
                seen.add(seq)

                if seq == 0:
                    if received != list(expected):
                        raise RuntimeError(
                            "Sequence 0 arrived before the complete descending sequence: "
                            f"received {received!r}"
                        )

                    print(f"[RECEIVER {my_id}] Verified all K={num_msgs} messages. Sending ACK...")
                    ack_delivery = comm.send(
                        gd, {"bench_ack": True, "from": my_id}
                    )
                    if not ack_delivery.wait(timeout):
                        raise TimeoutError("Timed out waiting for all members to receive the ACK")
                    time.sleep(0.1)
                    break

        print(f"[{role.upper()} {my_id}] Left group cleanly.")
    finally:
        comm.leave(gd)


def positive_int(value):
    parsed = int(value)
    if parsed < 1:
        raise argparse.ArgumentTypeError("must be at least 1")
    return parsed


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description="Reliable Total Order Multicast Benchmark")
    parser.add_argument("--role", choices=["sender", "receiver"], required=True)
    parser.add_argument("--group", default="bench-room")
    parser.add_argument(
        "--n", type=positive_int, required=True,
        help="Total number of nodes N (e.g. 2, 3, 4)",
    )
    parser.add_argument(
        "--k", type=positive_int, required=True,
        help="Number of messages K to send (e.g. 100, 500, 1000)",
    )
    parser.add_argument(
        "--timeout", type=positive_int, default=60,
        help="Timeout in seconds for each benchmark phase (default: 60)",
    )
    args = parser.parse_args()

    run_benchmark(args.role, args.group, args.n, args.k, args.timeout)
