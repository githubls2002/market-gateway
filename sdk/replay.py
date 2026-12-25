"""OpenCTP TTS 7x24 market data only. No account credentials or real feeds."""
import threading
from tempfile import TemporaryDirectory
from time import monotonic
from openctp_tts import mdapi as md

FRONT = "tcp://trading.openctp.cn:30011"
FIELDS = ("InstrumentID ExchangeID TradingDay ActionDay UpdateTime UpdateMillisec LastPrice "
          "PreSettlementPrice PreClosePrice UpperLimitPrice LowerLimitPrice Volume OpenInterest "
          "OpenPrice HighestPrice LowestPrice").split()
FIELDS += [f"{side}{name}{i}" for side in ("Ask", "Bid") for name in ("Price", "Volume") for i in range(1, 6)]


class Events(md.CThostFtdcMdSpi):
    def __init__(self, api):
        super().__init__()
        self.api = api
        self.lock = threading.Lock()
        self.online = False
        self.symbols = set()
        self.confirmed = set()
        self.pending = {}

    def subscribe(self, symbols):
        with self.lock:
            self.symbols.update(symbols)
            ready = self.online
        if ready:
            self.submit(symbols)

    def submit(self, items):
        with self.lock:
            if not self.online:
                return
            now = monotonic()
            ready = []
            for symbol in items:
                if symbol in self.confirmed:
                    continue
                attempts, due = self.pending.get(symbol, (0, now))
                if due <= now:
                    self.pending[symbol] = (attempts + 1, now + 10)
                    ready.append(symbol)
        if ready:
            try:
                code = self.api.SubscribeMarketData([s.encode("ascii") for s in ready], len(ready))
            except Exception:
                code = -1
            if code:
                with self.lock:
                    for symbol in ready:
                        self.reject(symbol)
                send(event="error", code=code)

    def reject(self, symbol):
        if symbol in self.pending:
            attempts, _ = self.pending[symbol]
            self.pending[symbol] = (attempts, monotonic() + min(2 ** min(attempts, 6), 60))

    def confirm(self, symbol):
        if symbol in self.symbols:
            self.confirmed.add(symbol)
            self.pending.pop(symbol, None)

    def OnFrontConnected(self):
        login = md.CThostFtdcReqUserLoginField()
        login.BrokerID = "9999"
        code = self.api.ReqUserLogin(login, 1)
        if code:
            send(event="status", connected=False, code=code)

    def OnRspUserLogin(self, data, err, req, last):
        code = err.ErrorID if err else 0
        with self.lock:
            self.online = not code
            self.confirmed.clear()
            self.pending.clear()
            items = list(self.symbols)
        send(event="status", connected=not code, code=code)
        if not code:
            self.submit(items)

    def OnFrontDisconnected(self, reason):
        with self.lock:
            self.online = False
            self.confirmed.clear()
            self.pending.clear()
        send(event="status", connected=False, code=reason)

    def OnRspSubMarketData(self, row, err, req, last):
        code = err.ErrorID if err else 0
        with self.lock:
            if self.online and row:
                if code:
                    self.reject(row.InstrumentID)
                else:
                    self.confirm(row.InstrumentID)
        if code:
            send(event="error", code=code)

    def OnRspError(self, err, req, last):
        send(event="error", code=err.ErrorID if err else -1)

    def OnRtnDepthMarketData(self, row):
        try:
            with self.lock:
                if self.online:
                    self.confirm(row.InstrumentID)
            send(event="tick", data={name: getattr(row, name) for name in FIELDS})
        except (TypeError, ValueError, AttributeError):
            send(event="error", code=-2)


def run():
    with TemporaryDirectory(prefix="lianghua-replay-") as flow:
        api = md.CThostFtdcMdApi.CreateFtdcMdApi(flow + os.sep)
        spi = Events(api)
        try:
            spi.subscribe(config["instruments"])
            api.RegisterSpi(spi)
            api.RegisterFront(FRONT)
            api.Init()
            for line in sys.stdin:
                cmd = json.loads(line)
                try:
                    spi.subscribe(cmd["instruments"])
                    reply(cmd)
                except Exception:
                    reply(cmd, error="sdk_error")
        finally:
            api.RegisterSpi(None)
            api.Release()


if __name__ == "__main__":
    run()
