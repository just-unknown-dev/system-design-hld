"""How big are the real answers? One free-rooms read and one booking, through the load balancer, counted in bytes
on the wire (request line + headers + body, both ways)."""
import json
import socket


def exchange(request: bytes) -> dict:
    with socket.create_connection(("lb", 80)) as s:
        s.sendall(request)
        data = b""
        while b"\r\n\r\n" not in data:
            data += s.recv(65536)
        head, _, body = data.partition(b"\r\n\r\n")
        length = int(next(l.split(b":")[1] for l in head.split(b"\r\n") if l.lower().startswith(b"content-length")))
        while len(body) < length:
            body += s.recv(65536)
    return {"requestBytes": len(request), "responseHeaderBytes": len(head) + 4, "responseBodyBytes": len(body),
            "responseBytes": len(head) + 4 + len(body), "status": head.split(b" ")[1].decode(), "body": body.decode()}


read = exchange(b"GET /rooms/free?start=2026-11-09T10:00&end=2026-11-09T11:00&people=4 HTTP/1.1\r\n"
                b"Host: lb\r\nConnection: close\r\n\r\n")
payload = json.dumps({"room": "4B", "person": "Ana", "start": "2026-11-09T10:00", "end": "2026-11-09T11:00"}).encode()
write = exchange(b"POST /bookings HTTP/1.1\r\nHost: lb\r\nContent-Type: application/json\r\n"
                 b"Content-Length: " + str(len(payload)).encode() + b"\r\nConnection: close\r\n\r\n" + payload)

for name, r in (("read  GET /rooms/free", read), ("write POST /bookings", write)):
    print(f"{name}: {r['status']}, request {r['requestBytes']} B, answer {r['responseBytes']} B "
          f"({r['responseHeaderBytes']} B headers + {r['responseBodyBytes']} B body: {r['body']})")
with open("/runs/responses.json", "w") as f:
    json.dump({"read": read, "write": write}, f, indent=1)
