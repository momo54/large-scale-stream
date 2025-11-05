import socket
import threading
import argparse


def handle_client(conn, addr):
    print(f"Connected by {addr}")
    try:
        with conn:
            while True:
                data = input('> ')
                if data is None:
                    break
                if data.strip().lower() in ('exit', 'quit'):
                    print('Closing connection')
                    break
                conn.sendall((data + '\n').encode('utf-8'))
    except Exception as e:
        print('Client handler error:', e)


def start_server(host, port):
    srv = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
    srv.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
    srv.bind((host, port))
    srv.listen(1)
    print(f"TCP server listening on {host}:{port}. Type lines to send to connected Spark socket.")
    conn, addr = srv.accept()
    handle_client(conn, addr)
    srv.close()


if __name__ == '__main__':
    parser = argparse.ArgumentParser(description='Simple TCP server to feed Spark socket source')
    parser.add_argument('--host', type=str, default='localhost')
    parser.add_argument('--port', type=int, default=9999)
    args = parser.parse_args()
    start_server(args.host, args.port)
