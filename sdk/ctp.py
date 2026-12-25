"""CTP market data binding only. No trader objects or access to simulation settings."""
from vnpy_ctp.api import MdApi


class MarketData(MdApi):
    def __init__(self):
        super().__init__()
        self.subscriptions = set()
        self.logged_in = False
        self.request_id = 0
        self.lock = threading.Lock()

    def onFrontConnected(self):
        self.request_id += 1
        code = self.reqUserLogin(config["login"], self.request_id)
        if code:
            send(event="status", connected=False, code=code, phase="login_request")

    def onFrontDisconnected(self, reason):
        with self.lock:
            self.logged_in = False
        send(event="status", connected=False, code=reason, phase="disconnect")

    def onRspUserLogin(self, data, error, reqid, last):
        code = (error or {}).get("ErrorID", 0)
        with self.lock:
            self.logged_in = not code
            instruments = list(self.subscriptions)
        send(event="status", connected=not code, code=code, phase="login")
        if not code:
            self.subscribe(instruments)

    def subscribe(self, instruments):
        for instrument in instruments:
            try:
                failed = bool(self.subscribeMarketData(instrument))
            except Exception:
                failed = True
            if failed:
                send(event="subscription", instrument=instrument, ok=False)

    def add(self, instruments):
        with self.lock:
            # Rust owns pending, confirmed and retry state. This set only
            # remembers desired instruments for an SDK reconnect.
            self.subscriptions.update(instruments)
            online = self.logged_in
        if online:
            self.subscribe(instruments)

    def onRspSubMarketData(self, data, error, reqid, last):
        send(event="subscription", instrument=(data or {}).get("InstrumentID", ""),
             ok=not (error or {}).get("ErrorID"))

    def onRspError(self, error, reqid, last):
        send(event="error", code=(error or {}).get("ErrorID", -1))

    def onRtnDepthMarketData(self, data):
        try:
            send(event="tick", data=data)
        except (ValueError, TypeError):
            pass


api = MarketData()
os.makedirs(config["flow"], exist_ok=True)
flow = (os.path.abspath(config["flow"]) + os.sep).encode("gbk" if os.name == "nt" else "utf-8")
api.createFtdcMdApi(flow, config["production"])
for front in config["fronts"]:
    api.registerFront(front)
api.add(config["instruments"])
api.init()
try:
    for line in sys.stdin:
        command = json.loads(line)
        api.add(command["instruments"])
        reply(command)
finally:
    api.exit()
