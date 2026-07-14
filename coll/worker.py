import sys
import os
import socket
import json
import time

sys.path.append(os.path.abspath(os.path.join(os.path.dirname(__file__), "..")))
sys.path.append(os.path.abspath(os.path.dirname(__file__)))

from util.collectives import Collectives, Test
from util.network import get_ip, set_drop_prob, recv, send

class MyCollectives(Collectives):
    def __init__(self, rank, world):
        self.rank = rank
        self.world = world
        self.port = 9999
        
        self.next_rank = (self.rank + 1) % self.world
        self.prev_rank = (self.rank - 1) % self.world
        
        self.next_ip = f"10.0.0.{self.next_rank + 1}"
        self.prev_ip = f"10.0.0.{self.prev_rank + 1}"

    def AllReduce(self, input: list[int], output: list[int], op: str = "sum"):
        assert len(input), "input cannot be empty"
        assert len(input) == len(output), "input and output must have the same size"
        
        n = len(input)
        w = self.world
        
        for idx in range(n):
            output[idx] = input[idx]
            
        chunk_size = (n + w - 1) // w
        chunks = []
        for idx in range(w):
            start = idx * chunk_size
            end = min(n, (idx + 1) * chunk_size)
            chunks.append((start, end))

        soc = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
        soc.bind(("", self.port))
        soc.settimeout(2.0)

        try:
            for step in range(w - 1):
                send_chunk_id = (self.rank - step) % w
                s_start, s_end = chunks[send_chunk_id]
                send_data = output[s_start:s_end]
                
                payload_send = json.dumps({"chunk_id": send_chunk_id, "data": send_data}).encode()
                send(soc, payload_send, (self.next_ip, self.port))
                
                raw_data, _ = recv(soc, 65535)
                received_msg = json.loads(raw_data.decode())
                recv_chunk_id = received_msg["chunk_id"]
                recv_data = received_msg["data"]
                
                r_start, r_end = chunks[recv_chunk_id]
                for idx in range(r_end - r_start):
                    if op == "sum":
                        output[r_start + idx] += recv_data[idx]
                    elif op == "min":
                        output[r_start + idx] = min(output[r_start + idx], recv_data[idx])
                    elif op == "max":
                        output[r_start + idx] = max(output[r_start + idx], recv_data[idx])

            for step in range(w - 1):
                send_chunk_id = (self.rank + 1 - step) % w
                s_start, s_end = chunks[send_chunk_id]
                send_data = output[s_start:s_end]
                
                payload_send = json.dumps({"chunk_id": send_chunk_id, "data": send_data}).encode()
                send(soc, payload_send, (self.next_ip, self.port))
                
                raw_data, _ = recv(soc, 65535)
                received_msg = json.loads(raw_data.decode())
                recv_chunk_id = received_msg["chunk_id"]
                recv_data = received_msg["data"]
                
                r_start, r_end = chunks[recv_chunk_id]
                for idx in range(r_end - r_start):
                    output[r_start + idx] = recv_data[idx]

        finally:
            soc.close()


if __name__ == "__main__":
    import argparse
    p = argparse.ArgumentParser()
    p.add_argument("rank", type=int)
    p.add_argument("world", type=int)
    args = p.parse_args()

    coll = MyCollectives(args.rank, args.world)

    Test.test_allreduce(coll, args.rank, args.world, 66)