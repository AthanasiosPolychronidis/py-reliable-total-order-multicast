import os
from dotenv import load_dotenv
import socket
import threading
import time
import json

load_dotenv()

DIR_HOST = os.getenv("DIR_HOST")
SSL_KEY = os.getenv("SSL_KEY")

def send_json(conn, msg):
    raw = (json.dumps(msg)).encode("utf-8")
    conn.sendall(raw)

def handle_client(clnt, addr):
    while True:
        data = clnt.recv(1024).decode("utf-8")
        break
    pass

def create_directory_service():
    server = socket.socket()
    server.bind(('0.0.0.0', 3000))
    server.listen(8)
    print("Waiting for connection")
    while True:
        clnt, addr = server.accept()
        thred = threading.Thread(target=handle_client, args=(clnt, addr))
        thred.start()

if __name__ == "__main__":
    create_directory_service()