import threading
from src.group_comm import GroupComm

def receive_loop():
    pass

def create_user_node():
    clnt = socket.socket()
    clnt.connect((DIR_HOST, int(DIR_PORT)))
    print("Connected to server")
    print(clnt.recv(1024).decode())

if __name__ == "__main__":
    create_user_node()