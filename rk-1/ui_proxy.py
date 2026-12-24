import select
import socket
from socketserver import BaseRequestHandler, ThreadingTCPServer


class UIHandler(BaseRequestHandler):
    def handle(self):
        try:
            with socket.create_connection(("127.0.0.1", 4040), timeout=10) as upstream:
                sockets = [self.request, upstream]

                while True:
                    readable, _, _ = select.select(sockets, [], [], 30)

                    if not readable:
                        return

                    for source in readable:
                        data = source.recv(65536)

                        if not data:
                            return

                        target = upstream if source is self.request else self.request
                        target.sendall(data)
        except OSError:
            return


class StudyUI(ThreadingTCPServer):
    allow_reuse_address = True
    daemon_threads = True

    def __init__(self):
        address = socket.gethostbyname(socket.gethostname())
        super().__init__((address, 4040), UIHandler)


if __name__ == "__main__":
    with StudyUI() as server:
        server.serve_forever()
