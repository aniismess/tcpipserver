
#!/usr/bin/env python3
"""
Threading-based multi-client TCP chat server
Usage: python3 server_threading.py [HOST] [PORT]
Example: python3 server_threading.py 0.0.0.0 9999
Protocol:
 - On connect client must send its username as the first line.
 - Commands:
    /msg <username> <message>  -> private message
    /list                     -> get list of users
    /quit                     -> disconnect
 - Otherwise message is broadcast to all.
"""
import socket
import threading

HOST = "0.0.0.0"
PORT = 9999

clients_lock = threading.Lock()
clients = {}  # username -> (conn, addr)

def broadcast(sender, msg):
    data = f"[{sender}] {msg}\n".encode()
    with clients_lock:
        for user, (conn, _) in list(clients.items()):
            try:
                if user != sender:
                    conn.sendall(data)
            except Exception:
                # ignore send errors; cleanup will handle if needed
                pass

def send_private(sender, target, msg):
    with clients_lock:
        entry = clients.get(target)
        if not entry:
            sender_conn = clients[sender][0]
            sender_conn.sendall(f"Server: user '{target}' not found.\n".encode())
            return
        conn, _ = entry
    try:
        conn.sendall(f"[PM {sender} -> you] {msg}\n".encode())
    except Exception:
        pass

def handle_client(conn, addr):
    try:
        conn.sendall(b"Welcome! Send your username:\n")
        username = conn.recv(1024).decode().strip()
        if not username:
            conn.close(); return
        with clients_lock:
            if username in clients:
                conn.sendall(b"Username already taken. Disconnecting.\n")
                conn.close(); return
            clients[username] = (conn, addr)

        conn.sendall(f"Hello {username}! Type /list, /msg <user> <msg>, /quit\n".encode())
        broadcast("Server", f"{username} has joined the chat.")

        while True:
            data = conn.recv(4096)
            if not data:
                break
            text = data.decode().strip()
            if not text:
                continue
            # commands
            if text.startswith("/quit"):
                break
            elif text.startswith("/list"):
                with clients_lock:
                    users = ", ".join(clients.keys())
                conn.sendall(f"Server: users online: {users}\n".encode())
            elif text.startswith("/msg "):
                parts = text.split(" ", 2)
                if len(parts) < 3:
                    conn.sendall(b"Usage: /msg <username> <message>\n")
                else:
                    target, message = parts[1], parts[2]
                    send_private(username, target, message)
            else:
                broadcast(username, text)
    except ConnectionResetError:
        pass
    finally:
        # cleanup
        with clients_lock:
            # find and remove if present
            removed = None
            if username in clients and clients[username][0] is conn:
                del clients[username]
                removed = username
        conn.close()
        if removed:
            broadcast("Server", f"{removed} has left the chat.")

if __name__ == "__main__":
    import sys
    if len(sys.argv) >= 3:
        HOST, PORT = sys.argv[1], int(sys.argv[2])
    sock = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
    sock.bind((HOST, PORT))
    sock.listen(100)
    print(f"Chat server listening on {HOST}:{PORT}")
    try:
        while True:
            conn, addr = sock.accept()
            t = threading.Thread(target=handle_client, args=(conn, addr), daemon=True)
            t.start()
    except KeyboardInterrupt:
        print("Shutting down server.")
    finally:
        sock.close()
