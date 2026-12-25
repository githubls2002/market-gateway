"""Check the installed TTS binding without creating or connecting a trader."""
import gc
from pathlib import Path
import runpy
import unittest
from types import SimpleNamespace
from unittest.mock import patch

from openctp_tts import tdapi as td

ADAPTER = Path(__file__).resolve().parents[1] / "sdk" / "tts.py"


class BindingTest(unittest.TestCase):
    def test_replay_retries_failed_or_unanswered_subscriptions(self):
        attempts = []
        messages = []
        now = 0
        symbol = "fu2703"

        def subscribe(ids, count):
            self.assertEqual((ids, count), ([b"fu2703"], 1))
            attempts.append(now)
            return -2 if len(attempts) == 1 else 0

        scope = runpy.run_path(str(ADAPTER.with_name("replay.py")), init_globals={
            "send": lambda **event: messages.append(event),
        })
        spi = scope["Events"](SimpleNamespace(SubscribeMarketData=subscribe))
        with patch.dict(spi.submit.__globals__, monotonic=lambda: now):
            spi.subscribe([symbol])
            self.assertEqual(attempts, [])
            spi.OnRspUserLogin(None, None, 1, True)
            self.assertEqual(attempts, [0])
            self.assertEqual(messages[-1]["code"], -2)
            now = 1
            spi.subscribe([symbol])
            self.assertEqual(attempts, [0])
            now = 2
            spi.subscribe([symbol])
            spi.OnRspSubMarketData(SimpleNamespace(InstrumentID=symbol), SimpleNamespace(ErrorID=7), 1, True)
            self.assertEqual(attempts, [0, 2])
            now = 5
            spi.subscribe([symbol])
            self.assertEqual(attempts, [0, 2])
            now = 6
            spi.subscribe([symbol])
            self.assertEqual(attempts, [0, 2, 6])
            now = 16
            spi.subscribe([symbol])
            self.assertEqual(attempts, [0, 2, 6, 16])
            spi.OnRspSubMarketData(SimpleNamespace(InstrumentID=symbol), None, 1, True)
            now = 30
            spi.subscribe([symbol])
            self.assertEqual(attempts, [0, 2, 6, 16])
            spi.OnFrontDisconnected(1)
            spi.OnRspUserLogin(None, None, 1, True)
            self.assertEqual(attempts, [0, 2, 6, 16, 30])

    def test_both_fronts_and_account_fields(self):
        for environment, port in [("openctp-sim", 30002), ("openctp-724", 30001)]:
            messages = []
            user = str(100000 + port)
            scope = runpy.run_path(str(ADAPTER), init_globals={
                "config": dict(user=user, password="fixture", environment=environment),
                "send": lambda **e: messages.append(e),
            })
            self.assertEqual(scope["FRONT"], f"tcp://trading.openctp.cn:{port}")
            api = SimpleNamespace()
            names = ["UserLogin", "SettlementInfoConfirm", "QryInstrument", "QryInstrumentMarginRate",
                     "QryTradingAccount", "QryInvestorPosition", "QryOrder", "QryTrade", "OrderInsert", "OrderAction"]
            for i, name in enumerate(names, 1):
                method = "Req" + name
                self.assertTrue(hasattr(td.CThostFtdcTraderApi, method))

                def capture(row, req):
                    self.assertEqual(req, i)
                    if name == "QryInstrument":
                        self.assertEqual(row.InstrumentID, "")
                        return 0
                    self.assertEqual(row.BrokerID, "9999")
                    if name == "UserLogin":
                        self.assertEqual((row.UserID, row.Password), (user, "fixture"))
                    else:
                        self.assertEqual(row.InvestorID, user)
                    if name == "QryInstrumentMarginRate":
                        self.assertEqual((row.ExchangeID, row.InstrumentID, row.HedgeFlag), ("SHFE", "fu2703", "1"))
                    if name in ("OrderInsert", "OrderAction"):
                        self.assertEqual((row.UserID, row.OrderRef), (user, "17"))
                    if name == "OrderInsert":
                        self.assertEqual((row.LimitPrice, row.Direction, row.CombOffsetFlag), (3501, "1", "3"))
                    if name == "OrderAction":
                        self.assertEqual((row.OrderSysID, row.OrderActionRef), ("  1024", i))
                    return 0

                setattr(api, method, capture)
                fields = dict(ExchangeID="SHFE", InstrumentID="fu2703")
                if name == "OrderInsert":
                    fields.update(OrderRef="17", Direction="1", CombOffsetFlag="3",
                                  VolumeTotalOriginal=1, LimitPrice=3501.)
                if name == "OrderAction":
                    fields.update(OrderRef="17", FrontID=3, SessionID=7, OrderSysID="  1024")
                self.assertEqual(scope["request"](api, dict(op=name, values=fields, req=i)), 0)

            spi = scope["Events"]()
            spi.OnRspUserLogin(td.CThostFtdcRspUserLoginField(), None, 1, True)
            spi.OnRspSettlementInfoConfirm(td.CThostFtdcSettlementInfoConfirmField(), None, 2, True)
            instrument = td.CThostFtdcInstrumentField()
            instrument.InstrumentID = "fu2703"
            instrument.ProductClass = td.THOST_FTDC_PC_Futures
            instrument.PriceTick = 1.0
            instrument.VolumeMultiple = 10
            instrument.IsTrading = 1
            spi.OnRspQryInstrument(instrument, None, 3, False)
            self.assertEqual(messages[-1]["row"]["ProductClass"], "1")
            self.assertEqual(messages[-1]["row"]["IsTrading"], 1)
            instrument.ProductClass = td.THOST_FTDC_PC_Options
            spi.OnRspQryInstrument(instrument, None, 3, True)
            self.assertTrue(messages[-1]["last"])
            self.assertEqual(messages[-1]["row"], {})
            for i, kind in enumerate(["InstrumentMarginRate", "TradingAccount", "InvestorPosition", "Order", "Trade"], 4):
                field = getattr(td, "CThostFtdc" + kind + "Field")()
                getattr(spi, "OnRspQry" + kind)(field, None, i, True)
                self.assertEqual(messages[-1]["event"], "Query" + kind)
                del field
            spi.OnRtnOrder(td.CThostFtdcOrderField())
            spi.OnRtnTrade(td.CThostFtdcTradeField())
            action = td.CThostFtdcOrderActionField()
            action.OrderActionRef = 10
            spi.OnErrRtnOrderAction(action, SimpleNamespace(ErrorID=12))
            self.assertEqual(messages[-1]["req"], 10)
            self.assertNotIn("Invalid", [evt["event"] for evt in messages])
            del spi, api, scope
            gc.collect()


if __name__ == "__main__":
    unittest.main()
