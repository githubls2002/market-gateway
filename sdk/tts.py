"""Isolated OpenCTP-TTS binding. Do not load the standard CTP DLL here."""
from tempfile import TemporaryDirectory
from openctp_tts import tdapi as td

FRONT = {
    "openctp-sim": "tcp://trading.openctp.cn:30002",
    "openctp-724": "tcp://trading.openctp.cn:30001",
}[config["environment"]]
BROKER = "9999"
FIELDS = {
    "Login": "TradingDay FrontID SessionID MaxOrderRef",
    "Instrument": ("ExchangeID InstrumentID ProductClass PriceTick VolumeMultiple IsTrading "
                   "ExpireDate MinLimitOrderVolume MaxLimitOrderVolume LongMarginRatio ShortMarginRatio"),
    "InstrumentMarginRate": ("ExchangeID InstrumentID LongMarginRatioByMoney ShortMarginRatioByMoney "
                             "LongMarginRatioByVolume ShortMarginRatioByVolume IsRelative"),
    "TradingAccount": "TradingDay CurrencyID Balance Available CurrMargin PositionProfit CloseProfit Commission",
    "InvestorPosition": ("InstrumentID ExchangeID PosiDirection Position TodayPosition "
                         "ShortFrozen LongFrozen PositionProfit UseMargin HedgeFlag"),
    "Order": ("InstrumentID ExchangeID FrontID SessionID OrderRef OrderSysID OrderStatus OrderSubmitStatus "
              "LimitPrice VolumeTraded VolumeTotalOriginal InsertTime CombOffsetFlag Direction StatusMsg"),
    "Trade": ("InstrumentID ExchangeID TradeID OrderSysID OrderRef Price Volume TradeTime TradeDate "
              "TradingDay OffsetFlag Direction"),
    "InsertError": "OrderRef",
    "CancelError": "OrderRef FrontID SessionID OrderActionRef",
}


class Events(td.CThostFtdcTraderSpi):
    def emit(self, kind, data=None, error=None, req=0, last=True):
        # Copy only the scalars used by the terminal before returning to native code.
        try:
            names = FIELDS.get(kind.removeprefix("Query"), "").split()
            row = {key: getattr(data, key) for key in names} if data else {}
            if row.get("StatusMsg"):
                row["StatusMsg"] = row["StatusMsg"].replace(config["password"], "***").replace(config["user"], "***")
            code = error.ErrorID if error else 0
            send(event=kind, row=row, code=code, req=req, last=last)
        except Exception:
            send(event="Invalid")

    def OnFrontConnected(self):
        self.emit("Connected")

    def OnFrontDisconnected(self, reason):
        self.emit("Disconnected")

    def OnRspUserLogin(self, row, err, req, last):
        self.emit("Login", row, err, req, last)

    def OnRspSettlementInfoConfirm(self, row, err, req, last):
        self.emit("Confirm", row, err, req, last)

    def OnRspQryInstrument(self, row, err, req, last):
        # Preserve the final marker even when the last row is a non-future.
        if row and row.ProductClass != td.THOST_FTDC_PC_Futures:
            if not last and not (err and err.ErrorID):
                return
            row = None
        self.emit("QueryInstrument", row, err, req, last)

    def OnRspQryInstrumentMarginRate(self, row, err, req, last):
        self.emit("QueryInstrumentMarginRate", row, err, req, last)

    def OnRspQryTradingAccount(self, row, err, req, last):
        self.emit("QueryTradingAccount", row, err, req, last)

    def OnRspQryInvestorPosition(self, row, err, req, last):
        self.emit("QueryInvestorPosition", row, err, req, last)

    def OnRspQryOrder(self, row, err, req, last):
        self.emit("QueryOrder", row, err, req, last)

    def OnRspQryTrade(self, row, err, req, last):
        self.emit("QueryTrade", row, err, req, last)

    def OnRtnOrder(self, row):
        self.emit("Order", row)

    def OnRtnTrade(self, row):
        self.emit("Trade", row)

    def OnRspOrderInsert(self, row, err, req, last):
        self.emit("InsertError", row, err, req, last)

    def OnErrRtnOrderInsert(self, row, err):
        self.emit("InsertError", row, err)

    def OnRspOrderAction(self, row, err, req, last):
        self.emit("CancelError", row, err, req, last)

    def OnErrRtnOrderAction(self, row, err):
        self.emit("CancelError", row, err, row.OrderActionRef if row else 0)

    def OnRspError(self, err, req, last):
        self.emit("Error", None, err, req, last)


def request(api, command):
    name = command["op"]
    user = config["user"]
    fields = {"BrokerID": BROKER, "InvestorID": user}
    if name == "UserLogin":
        fields = {"BrokerID": BROKER, "UserID": user, "Password": config["password"]}
        kind = "ReqUserLogin"
    elif name == "QryInstrument":
        kind, fields = name, {}
    elif name == "QryInstrumentMarginRate":
        kind = name
        fields.update(command["values"], HedgeFlag=td.THOST_FTDC_HF_Speculation)
    elif name in ("SettlementInfoConfirm", "QryTradingAccount", "QryInvestorPosition", "QryOrder", "QryTrade"):
        kind = name
    elif name in ("OrderInsert", "OrderAction"):
        fields.update(command["values"], UserID=user)
        if name == "OrderInsert":
            kind = "InputOrder"
            fields.update(OrderPriceType=td.THOST_FTDC_OPT_LimitPrice, CombHedgeFlag=td.THOST_FTDC_HF_Speculation,
                          TimeCondition=td.THOST_FTDC_TC_GFD, ContingentCondition=td.THOST_FTDC_CC_Immediately,
                          IsAutoSuspend=0, ForceCloseReason=td.THOST_FTDC_FCC_NotForceClose,
                          VolumeCondition=td.THOST_FTDC_VC_AV, MinVolume=1)
        else:
            kind = "InputOrderAction"
            fields.update(ActionFlag=td.THOST_FTDC_AF_Delete, OrderActionRef=command["req"])
    else:
        raise ValueError("unsupported operation")
    obj = getattr(td, "CThostFtdc" + kind + "Field")()
    for key, value in fields.items():
        setattr(obj, key, value)
    return getattr(api, "Req" + name)(obj, command["req"])



def run(flow):
    api = td.CThostFtdcTraderApi.CreateFtdcTraderApi(flow + os.sep)
    spi = Events()
    try:
        api.RegisterSpi(spi)
        api.SubscribePrivateTopic(td.THOST_TERT_QUICK)
        api.SubscribePublicTopic(td.THOST_TERT_QUICK)
        api.RegisterFront(FRONT)
        api.Init()
        send(event="Started")
        for line in sys.stdin:
            cmd = json.loads(line)
            try:
                reply(cmd, request(api, cmd))
            except Exception:
                reply(cmd, error="sdk_error")
    finally:
        api.RegisterSpi(None)
        api.Release()


if __name__ == "__main__":
    with TemporaryDirectory(prefix="lianghua-tts-") as directory:
        run(directory)
