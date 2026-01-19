import json

REQUEST = "REQUEST"
RELEASE = "RELEASE"
REPLY   = "REPLY"

class Message(object):
    def __init__(self, msg_type=None, src=None, dest=None, ts=None):
        self.msg_type = msg_type
        self.src = src
        self.dest = dest
        self.ts = ts

    def __json__(self):
        return dict(
            msg_type=self.msg_type, 
            src=self.src,
            dest=self.dest, 
            ts=self.ts
        )

    def set_type(self, msg_type):
        self.msg_type = msg_type

    def set_src(self, src):
        self.src = src

    def set_dest(self, dest):
        self.dest = dest

    def set_ts(self, ts):
        self.ts = ts

    def to_json(self):
        obj_dict = dict()
        obj_dict['msg_type'] = self.msg_type
        obj_dict['src'] = self.src
        obj_dict['dest'] = self.dest
        obj_dict['ts'] = self.ts
        return json.dumps(obj_dict)

    @staticmethod
    def from_json(obj):
        if isinstance(obj, str):
            obj = json.loads(obj)
        return Message(obj.get('msg_type'), obj.get('src'), obj.get('dest'), obj.get('ts'))

