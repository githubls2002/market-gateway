"""TqApi calls and DataFrame transport. All SDK work stays on its owner thread."""
import asyncio
import math
import queue
import time
from collections import deque
from datetime import date, datetime, timedelta, timezone

if config.get("noProxy"):
    os.environ["NO_PROXY"] = config["noProxy"]

from tqsdk import TqApi, TqAuth

ZONE = timezone(timedelta(hours=8))
BARS = "datetime id open high low close volume".split()
TICKS = "datetime id volume last_price open_interest bid_price1 ask_price1".split()
META = ("instrument_id instrument_name delivery_year delivery_month expire_datetime product_id "
        "price_tick price_decs volume_multiple trading_time_day trading_time_night upper_limit lower_limit").split()
OPTION_META = META + ("ins_class expired underlying_symbol option_class strike_price exercise_year exercise_month "
                      "last_exercise_datetime").split()
OPTION_EXCHANGES = ["CFFEX", "SHFE", "DCE", "CZCE", "INE", "GFEX"]
FIELDS = ("datetime last_price open_interest pre_open_interest pre_settlement pre_close open "
          "highest lowest volume price_decs upper_limit lower_limit").split()
FIELDS += [f"{side}_{key}{i}" for side in ("bid", "ask") for key in ("price", "volume") for i in range(1, 6)]
inbox = queue.Queue(maxsize=64)


def reader():
    try:
        for line in sys.stdin:
            inbox.put(json.loads(line))
    finally:
        inbox.put(None)


def scalar(value):
    if hasattr(value, "tolist"):
        value = value.tolist()
    if isinstance(value, list):
        return [scalar(v) for v in value]
    if isinstance(value, (str, int)) or isinstance(value, float) and math.isfinite(value):
        return value
    return None


def error_kind(exc):
    if any(word in str(exc) for word in ("密码", "认证失败", "账号错误", "账户不能为空", "invalid_grant")):
        return "authentication"
    if "专业版" in str(exc) or "tq_dl" in str(exc):
        return "history_permission"
    if "权限" in str(exc) or "不支持查看" in str(exc):
        return "market_permission"
    if "Timeout" in type(exc).__name__:
        return "timeout"
    return "provider"


def prepare(frame):
    if frame.columns.dtype != object:
        frame.columns = frame.columns.astype(object)
    return frame


class Session:
    def __init__(self, api):
        self.api = api
        self.years = set()
        self.calendar_retry = {}
        self.next_calendar = 0
        self.quotes = {}
        self.serials = {}
        self.ticks = {}
        self.watched = {}
        self.waiting = deque()
        self.checking = deque()
        self.signatures = {}
        self.frames = {}
        self.loading = {}
        self.next_scan = self.next_catalog = 0
        self.next_options = 0
        self.options_task = None

    def catalog(self):
        symbols = []
        try:
            symbols = list(self.api.query_quotes(ins_class="FUTURE", expired=False))
            data = self.api.query_symbol_info(symbols).to_dict(orient="records")
            details = [{key: scalar(row.get(key)) for key in META} for row in data]
        except Exception:
            details = []
        if symbols:
            send(event="catalog", symbols=symbols, details=details)
        self.next_catalog = time.monotonic() + (3600 if details else 60)
        return set(symbols)

    async def option_catalog(self):
        try:
            symbols = sorted(set(await asyncio.wait_for(self.api.query_quotes(
                ins_class="OPTION", exchange_id=OPTION_EXCHANGES, expired=False), timeout=30)))
            details = []
            for offset in range(0, len(symbols), 500):
                frame = await asyncio.wait_for(self.api.query_symbol_info(symbols[offset:offset + 500]), timeout=30)
                details.extend({key: scalar(row.get(key)) for key in OPTION_META}
                               for row in frame.to_dict(orient="records"))
            send(event="options_catalog", symbols=symbols, details=details)
        except Exception:
            self.next_options = time.monotonic() + 60
        else:
            self.next_options = time.monotonic() + 3600

    def publish_quotes(self, force=False):
        changed = {}
        for symbol, quote in self.quotes.items():
            if force or self.api.is_changing(quote):
                changed[symbol] = {key: scalar(getattr(quote, key, None)) for key in FIELDS}
        if changed:
            send(event="quotes", data=changed)

    def subscribe(self, symbols):
        missing = [s for s in symbols if s not in self.quotes]
        if missing:
            items = self.api.get_quote_list(missing)
            self.quotes.update(zip(missing, items))
        self.publish_quotes(True)

    def calendar(self, first, last):
        first_year = datetime.fromtimestamp(first / 1e9, ZONE).year
        last_year = datetime.fromtimestamp(last / 1e9, ZONE).year
        for year in range(first_year, last_year + 2):
            if year in self.years or time.monotonic() < self.calendar_retry.get(year, 0):
                continue
            try:
                frame = self.api.get_trading_calendar(date(year, 1, 1), date(year, 12, 31))
                dates = [d.date().isoformat() for d in frame.loc[frame.trading, "date"]]
                if dates:
                    send(event="calendar", dates=dates)
                    self.years.add(year)
            except Exception:
                self.calendar_retry[year] = time.monotonic() + 60

    def rows(self, frame, columns):
        if frame.empty:
            return []
        times = frame["datetime"]
        positive = times[times > 0]
        if not positive.empty:
            self.calendar(int(positive.iat[0]), int(positive.iat[-1]))
        data = frame.reindex(columns=columns)
        return json.loads(data.to_json(orient="values", double_precision=15))

    def handle(self, command):
        op = command["op"]
        if op == "quotes":
            return self.subscribe(command["symbols"])
        if op == "watch":
            self.watched = {(s, length): offset for s, length, offset in command["keys"]}
            self.signatures.clear()
            self.loading.clear()
            self.waiting = deque(k for k in self.watched if k not in self.frames)
            self.checking = deque(k for k in self.watched if k in self.frames)
            return
        symbol = command["symbol"]
        if op == "ticks":
            if symbol not in self.ticks:
                self.ticks[symbol] = prepare(self.api.get_tick_serial(symbol, data_length=200))
                self.publish_quotes(True)
            frame = self.ticks[symbol]
            if not self.api.is_serial_ready(frame):
                reply(command, error="ticks_loading")
                return _REPLIED
            return self.rows(frame, TICKS)
        seconds = command["seconds"]
        if op == "range":
            start = datetime.fromtimestamp(command["start"] / 1000, ZONE)
            end = datetime.fromtimestamp(command["end"] / 1000, ZONE)
            data = self.api.get_kline_data_series(symbol, seconds, start, end)
            return self.rows(data, BARS)
        if op != "recent":
            raise ValueError("invalid operation")
        key = symbol, seconds
        if key not in self.serials:
            self.serials[key] = prepare(self.api.get_kline_serial(symbol, seconds, data_length=10000))
            self.publish_quotes(True)
        frame = self.serials[key]
        if command.get("since"):
            frame = frame[frame.datetime >= command["since"] * 1000000]
        return self.rows(frame, BARS)

    async def open_frames(self, keys):
        for key in keys:
            try:
                symbol, seconds = key
                frame = self.serials.get(key)
                if frame is None:
                    # Run the SDK's permission check before asynchronous subscriptions.
                    check = getattr(getattr(self.api, "_auth", None), "_has_md_grants", None)
                    if check:
                        check(symbol)
                    frame = prepare(self.api.get_kline_serial(symbol, seconds, data_length=48))
                self.frames[key] = frame
                if key in self.watched:
                    self.checking.append(key)
            except Exception:
                self.loading.pop(key, None)

    def scan(self):
        tick = time.monotonic()
        if tick < self.next_scan or not self.watched:
            return
        self.next_scan = tick + .10
        for _ in range(min(128, len(self.checking))):
            key = self.checking.popleft()
            self.checking.append(key)
            try:
                frame = self.frames[key]
                if not self.api.is_serial_ready(frame):
                    continue
                self.loading.pop(key, None)
                stamp = int(frame["datetime"].iat[-1])
                offset = self.watched[key]
                # A new bar often starts before the previous close + 5s.
                # The previous deadline must independently trigger another window.
                previous = int(frame["datetime"].iat[-2]) if len(frame) > 1 else 0
                now_ms = time.time_ns() // 1000000
                def confirmed(t):
                    return offset is not None and now_ms >= t // 1000000 + offset
                signature = stamp, confirmed(stamp), previous, confirmed(previous)
                if signature == self.signatures.get(key):
                    continue
                send(event="window", symbol=key[0], seconds=key[1], rows=self.rows(frame.tail(48), BARS))
                self.signatures[key] = signature
            except Exception:
                self.signatures.pop(key, None)
        if not self.waiting or not inbox.empty():
            return
        self.loading = {key: t for key, t in self.loading.items() if tick - t < 15}
        keys = [self.waiting.popleft() for _ in range(min(8, 32-len(self.loading), len(self.waiting)))]
        if keys:
            self.loading.update(dict.fromkeys(keys, tick))
            self.api.create_task(self.open_frames(keys))

    def run(self):
        catalog = self.catalog()
        defaults = [s for s in config["defaults"] if not catalog or s in catalog]
        if defaults:
            try:
                self.subscribe(defaults)
            except Exception:
                pass
        send(event="status", connected=True)
        while True:
            if self.api.wait_update(deadline=time.time() + (.12 if inbox.empty() else .001)):
                self.publish_quotes()
            if not inbox.empty():
                command = inbox.get()
                if command is None:
                    return
                try:
                    result = self.handle(command)
                    if result is not _REPLIED:
                        reply(command, result)
                except Exception as exc:
                    reply(command, error=error_kind(exc))
            elif time.monotonic() >= self.next_catalog:
                self.catalog()
            if (time.monotonic() >= self.next_options and
                    (self.options_task is None or self.options_task.done())):
                self.options_task = self.api.create_task(self.option_catalog())
            if time.monotonic() >= self.next_calendar:
                self.next_calendar = time.monotonic() + 60
                current = time.time_ns()
                self.calendar(current, current)
            self.scan()


_REPLIED = object()
threading.Thread(target=reader, daemon=True).start()
try:
    api = TqApi(auth=TqAuth(config.pop("user"), config.pop("password")), web_gui=False, disable_print=True)
    try:
        Session(api).run()
    finally:
        api.close()
except Exception as exc:
    send(event="status", connected=False, reason=error_kind(exc))
