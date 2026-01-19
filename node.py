from threading import Thread, Condition
import time
from nodeServer import NodeServer
from nodeSend import NodeSend
from message import Message
import config


class Node(Thread):
    _FINISHED_NODES = 0
    _HAVE_ALL_FINISHED = Condition()

    def __init__(self, id):
        Thread.__init__(self)
        self.id = id
        self.daemon = True

        self.port = config.port + id
        self.lamport_ts = 0
        self.colleagues = list(range(config.numNodes))

        self.reply_wait_condition = Condition()
        self.replies = set()
        self.pending = set()
        self.request = []
        self.granting = None
        self.inside_CS = False

        self.server = None
        self.client = None

    def do_connections(self):
        self.server = NodeServer(self)
        self.server.start()
        self.client = NodeSend(self)

    def build_client_connections(self):
        if self.client:
            self.client.build_connection()

    def run(self):
       time.sleep(config.exec_time)
        self._finished()

    def _finished(self):
        with Node._HAVE_ALL_FINISHED:
            Node._FINISHED_NODES += 1
            print(f"Finished [{Node._FINISHED_NODES}/{config.numNodes}]")

            if Node._FINISHED_NODES == config.numNodes:
                Node._HAVE_ALL_FINISHED.notify_all()

            while Node._FINISHED_NODES < config.numNodes:
                Node._HAVE_ALL_FINISHED.wait()

    def request_access(self):
        self.pending = set(self.colleagues)
        self.replies = set()

        for colleague in self.colleagues:
            if colleague == self.id:
                self.replies.add(self.id)
            else:
                msg = Message('REQUEST', self.id, colleague, self.lamport_ts)
                self.client.send_message(msg, colleague)

        with self.reply_wait_condition:
            while len(self.replies) < len(self.colleagues):
                self.reply_wait_condition.wait()

        self.inside_CS = True

    def release_access(self):
        self.inside_CS = False

        for colleague in self.colleagues:
            if colleague != self.id:
                msg = Message('RELEASE', self.id, colleague, self.lamport_ts)
                self.client.send_message(msg, colleague)

        self.pending = set()
        self.replies = set()

    def process_request(self, ts, src):
        try: ts = int(ts)
        except Exception: ts = self.lamport_ts

        self.lamport_ts = max(self.lamport_ts, ts) + 1

        if self.granting is not None:
            self.request.append({"ts": ts, "id": src})
            self.request.sort(key=lambda x: (x['ts'], x['id']))
        else:
            msg = Message('REPLY', self.id, src, self.lamport_ts)
            if self.client:
                self.client.send_message(msg, src, multicast=True)
            self.granting = src

    def process_reply(self, ts, src):
        try:
            ts = int(ts)
        except Exception:
            ts = self.lamport_ts
        self.lamport_ts = max(self.lamport_ts, ts) + 1

        self.replies.add(src)

        with self.reply_wait_condition:
            if len(self.replies) >= len(self.colleagues):
                self.reply_wait_condition.notify_all()

    def process_release(self, ts, src):
        try:
            ts = int(ts)
        except Exception:
            ts = self.lamport_ts
        self.lamport_ts = max(self.lamport_ts, ts) + 1

        if self.granting == src:
            self.granting = None
        if not self.request:
            return

        next_req = self.request.pop(0)
        self.granting = next_req["id"]

        msg = Message('REPLY', self.id, next_req["id"], self.lamport_ts)
        if self.client:
            self.client.send_message(msg, next_req["id"])