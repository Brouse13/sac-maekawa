import select
from threading import Thread
import utils
from message import Message
import json

class NodeServer(Thread):
    def __init__(self, node):
        Thread.__init__(self)
        self.node = node
        self.daemon = True
    
    def run(self):
        self.update()

    def update(self):
        self.connection_list = []
        self.server_socket = utils.create_server_socket(self.node.port)
        self.connection_list.append(self.server_socket)

        while self.node.daemon:
            (read_sockets, write_sockets, error_sockets) = select.select(
                self.connection_list, [], [], 5)
            if not (read_sockets or write_sockets or error_sockets):
                print(f'Timed out{self.node.id}')
            else:
                for read_socket in read_sockets:
                    if read_socket == self.server_socket:
                        (conn, addr) = read_socket.accept()
                        self.connection_list.append(conn)
                    else:
                        try:
                            data = read_socket.recv(4096)
                            if not data:
                                read_socket.close()
                                self.connection_list.remove(read_socket)
                                continue
                            try:
                                ms = json.loads(data.decode('utf-8'))
                                self.process_message(ms)
                            except Exception:
                                # ignore malformed messages
                                pass
                        except Exception:
                            read_socket.close()
                            if read_socket in self.connection_list:
                                self.connection_list.remove(read_socket)
                            continue
        
        self.server_socket.close()
        
    def parse_messages(self, raw_data):
        messages = []
        current = ""
        found = False

        for char in raw_data:
            current += char

            if char == "{": found = True

            elif (char == "}" and found):
                messages.append(current.strip())
                current = ""

        return messages

    def process_message(self, msg):
        # msg is expected to be a dict-like object with keys 'msg_type','ts','src'
        try:
            mtype = msg.get('msg_type') if isinstance(msg, dict) else getattr(msg, 'msg_type', None)
            ts = msg.get('ts') if isinstance(msg, dict) else getattr(msg, 'ts', None)
            src = msg.get('src') if isinstance(msg, dict) else getattr(msg, 'src', None)
            if mtype == 'REQUEST':
                self.node.process_request(ts, src)
            elif mtype == 'RELEASE':
                self.node.process_release(ts, src)
            elif mtype == 'REPLY':
                self.node.process_reply(ts, src)
        except Exception:
            pass

 