from collections.abc import Callable, Iterator
from datetime import datetime
from typing import Any

import pytest

pytest.importorskip("vnpy_ctp.api", reason="缺少原生扩展")

from vnpy.event import EventEngine  # noqa: E402
from vnpy.trader.constant import (  # noqa: E402
    Direction,
    Exchange,
    Offset,
    OrderType,
    Product,
    Status,
)
from vnpy.trader.object import (  # noqa: E402
    ContractData,
    OrderData,
    OrderRequest,
    PositionData,
    TickData,
)

from vnpy_ctp.api import (  # noqa: E402
    THOST_FTDC_D_Buy,
    THOST_FTDC_OF_Open,
    THOST_FTDC_OPT_LimitPrice,
    THOST_FTDC_OSS_InsertRejected,
    THOST_FTDC_OST_AllTraded,
    THOST_FTDC_OST_Canceled,
    THOST_FTDC_OST_NoTradeQueueing,
    THOST_FTDC_OST_PartTradedQueueing,
    THOST_FTDC_OST_Unknown,
    THOST_FTDC_PD_Long,
    THOST_FTDC_TC_GFD,
    THOST_FTDC_VC_AV,
)
from vnpy_ctp.gateway import ctp_gateway  # noqa: E402
from vnpy_ctp.gateway.ctp_gateway import (  # noqa: E402
    CHINA_TZ,
    MAX_FLOAT,
    CtpGateway,
    CtpMdApi,
    CtpTdApi,
)


class Sink:
    def __init__(self) -> None:
        self.logs: list[str] = []
        self.ticks: list[TickData] = []
        self.orders: list[OrderData] = []
        self.positions: list[PositionData] = []

    def attach(self, gateway: CtpGateway) -> None:
        gateway.write_log = self.logs.append
        gateway.on_tick = self.ticks.append
        gateway.on_order = self.orders.append
        gateway.on_position = self.positions.append


class CallRecorder:
    def __init__(self) -> None:
        self.calls: list[tuple[str, Any]] = []

    def patch(self, monkeypatch: pytest.MonkeyPatch, api: object, names: list[str]) -> None:
        for name in names:
            monkeypatch.setattr(api, name, self.make_stub(name))

    def make_stub(self, name: str) -> Callable[..., int]:
        def stub(*args: Any) -> int:
            self.calls.append((name, args[0] if args else None))
            return 0
        return stub

    def names(self) -> list[str]:
        return [name for name, _ in self.calls]


TD_METHODS: list[str] = [
    "createFtdcTraderApi",
    "subscribePrivateTopic",
    "subscribePublicTopic",
    "registerFront",
    "init",
    "exit",
    "reqAuthenticate",
    "reqUserLogin",
    "reqQryInstrument",
    "reqOrderInsert",
    "reqOrderAction",
    "reqQryTradingAccount",
    "reqQryInvestorPosition",
]

MD_METHODS: list[str] = [
    "createFtdcMdApi",
    "registerFront",
    "init",
    "exit",
    "reqUserLogin",
    "subscribeMarketData",
]


@pytest.fixture(autouse=True)
def clear_contracts() -> Iterator[None]:
    ctp_gateway.symbol_contract_map.clear()
    yield
    ctp_gateway.symbol_contract_map.clear()


@pytest.fixture
def sink() -> Sink:
    return Sink()


@pytest.fixture
def recorder() -> CallRecorder:
    return CallRecorder()


@pytest.fixture
def gateway(sink: Sink, recorder: CallRecorder, monkeypatch: pytest.MonkeyPatch) -> CtpGateway:
    engine: EventEngine = EventEngine()
    gateway: CtpGateway = CtpGateway(engine, "CTP")
    sink.attach(gateway)
    recorder.patch(monkeypatch, gateway.td_api, TD_METHODS)
    recorder.patch(monkeypatch, gateway.md_api, MD_METHODS)
    return gateway


@pytest.fixture
def td_api(gateway: CtpGateway) -> CtpTdApi:
    return gateway.td_api


@pytest.fixture
def md_api(gateway: CtpGateway) -> CtpMdApi:
    return gateway.md_api


def add_contract(
    symbol: str = "rb2510",
    exchange: Exchange = Exchange.SHFE,
    size: int = 10,
) -> None:
    contract: ContractData = ContractData(
        symbol=symbol,
        exchange=exchange,
        name=symbol,
        product=Product.FUTURES,
        size=size,
        pricetick=1,
        gateway_name="CTP",
    )
    ctp_gateway.symbol_contract_map[symbol] = contract


def order_request() -> OrderRequest:
    return OrderRequest(
        symbol="rb2510",
        exchange=Exchange.SHFE,
        direction=Direction.LONG,
        type=OrderType.LIMIT,
        volume=2,
        price=3000,
        offset=Offset.OPEN,
    )


def depth_data(**overrides: Any) -> dict[str, Any]:
    data: dict[str, Any] = {
        "InstrumentID": "rb2510",
        "UpdateTime": "09:30:00",
        "UpdateMillisec": 500,
        "ActionDay": "20200101",
        "Volume": 10,
        "Turnover": 30000,
        "OpenInterest": 100,
        "LastPrice": 3000,
        "UpperLimitPrice": 3300,
        "LowerLimitPrice": 2700,
        "OpenPrice": 2990,
        "HighestPrice": 3010,
        "LowestPrice": 2980,
        "PreClosePrice": 2985,
        "BidPrice1": 2999,
        "AskPrice1": 3001,
        "BidVolume1": 5,
        "AskVolume1": 6,
        "BidPrice2": 2998,
        "BidPrice3": 2997,
        "BidPrice4": 2996,
        "BidPrice5": 2995,
        "AskPrice2": 3002,
        "AskPrice3": 3003,
        "AskPrice4": 3004,
        "AskPrice5": 3005,
        "BidVolume2": 0,
        "BidVolume3": 0,
        "BidVolume4": 0,
        "BidVolume5": 0,
        "AskVolume2": 0,
        "AskVolume3": 0,
        "AskVolume4": 0,
        "AskVolume5": 0,
    }
    data.update(overrides)
    return data


def rtn_order(**overrides: Any) -> dict[str, Any]:
    data: dict[str, Any] = {
        "InstrumentID": "rb2510",
        "InsertDate": "20250926",
        "InsertTime": "09:30:00",
        "OrderStatus": THOST_FTDC_OST_NoTradeQueueing,
        "OrderSubmitStatus": "",
        "StatusMsg": "已撤单",
        "FrontID": 1,
        "SessionID": 2,
        "OrderRef": "7",
        "OrderPriceType": THOST_FTDC_OPT_LimitPrice,
        "TimeCondition": THOST_FTDC_TC_GFD,
        "VolumeCondition": THOST_FTDC_VC_AV,
        "Direction": THOST_FTDC_D_Buy,
        "CombOffsetFlag": THOST_FTDC_OF_Open,
        "LimitPrice": 3000,
        "VolumeTotalOriginal": 2,
        "VolumeTraded": 0,
        "OrderSysID": "SYS1",
    }
    data.update(overrides)
    return data


def position_data(**overrides: Any) -> dict[str, Any]:
    data: dict[str, Any] = {
        "InstrumentID": "rb2510",
        "PosiDirection": THOST_FTDC_PD_Long,
        "YdPosition": 1,
        "TodayPosition": 0,
        "Position": 2,
        "PositionProfit": 12.5,
        "PositionCost": 60000,
        "ShortFrozen": 1,
        "LongFrozen": 4,
    }
    data.update(overrides)
    return data


def test_connect_prefixes_bare_address(gateway: CtpGateway, monkeypatch: pytest.MonkeyPatch) -> None:
    seen: dict[str, str] = {}
    monkeypatch.setattr(gateway.td_api, "connect", lambda *args: seen.__setitem__("td", args[0]))
    monkeypatch.setattr(gateway.md_api, "connect", lambda *args: seen.__setitem__("md", args[0]))

    setting: dict[str, Any] = dict(CtpGateway.default_setting)
    setting["交易服务器"] = "127.0.0.1:41205"
    setting["行情服务器"] = "ssl://127.0.0.1:41213"
    gateway.connect(setting)

    assert seen["td"] == "tcp://127.0.0.1:41205"
    assert seen["md"] == "ssl://127.0.0.1:41213"


def test_connect_keeps_socks_prefix(gateway: CtpGateway, monkeypatch: pytest.MonkeyPatch) -> None:
    seen: dict[str, str] = {}
    monkeypatch.setattr(gateway.td_api, "connect", lambda *args: seen.__setitem__("td", args[0]))
    monkeypatch.setattr(gateway.md_api, "connect", lambda *args: seen.__setitem__("md", args[0]))

    setting: dict[str, Any] = dict(CtpGateway.default_setting)
    setting["交易服务器"] = "socks://127.0.0.1:1080"
    setting["行情服务器"] = "socks://127.0.0.1:1080"
    gateway.connect(setting)

    assert seen["td"] == "socks://127.0.0.1:1080"
    assert seen["md"] == "socks://127.0.0.1:1080"


def test_send_order_returns_local_id(td_api: CtpTdApi, sink: Sink, recorder: CallRecorder) -> None:
    td_api.frontid = 1
    td_api.sessionid = 2

    vt_orderid: str = td_api.send_order(order_request())

    assert vt_orderid == "CTP.1_2_1"
    request: dict[str, Any] = recorder.calls[0][1]
    assert recorder.names() == ["reqOrderInsert"]
    assert request["OrderRef"] == "1"
    assert sink.orders[0].orderid == "1_2_1"
    assert sink.orders[0].status == Status.SUBMITTING


@pytest.mark.parametrize(
    ("ctp_status", "vt_status"),
    [
        (THOST_FTDC_OST_NoTradeQueueing, Status.NOTTRADED),
        (THOST_FTDC_OST_PartTradedQueueing, Status.PARTTRADED),
        (THOST_FTDC_OST_AllTraded, Status.ALLTRADED),
        (THOST_FTDC_OST_Canceled, Status.CANCELLED),
        (THOST_FTDC_OST_Unknown, Status.SUBMITTING),
    ],
)
def test_order_status_mapping(td_api: CtpTdApi, sink: Sink, ctp_status: str, vt_status: Status) -> None:
    add_contract()
    td_api.contract_inited = True
    td_api.onRtnOrder(rtn_order(OrderStatus=ctp_status))

    order: OrderData = sink.orders[0]
    assert order.orderid == "1_2_7"
    assert order.status == vt_status
    assert order.direction == Direction.LONG
    assert order.offset == Offset.OPEN
    assert order.type == OrderType.LIMIT
    assert order.datetime == datetime(2025, 9, 26, 9, 30, tzinfo=CHINA_TZ)


def test_insert_rejected_cancel_maps_to_rejected(td_api: CtpTdApi, sink: Sink) -> None:
    add_contract()
    td_api.contract_inited = True
    td_api.onRtnOrder(rtn_order(
        OrderStatus=THOST_FTDC_OST_Canceled,
        OrderSubmitStatus=THOST_FTDC_OSS_InsertRejected,
    ))

    assert sink.orders[0].status == Status.REJECTED


def test_unsupported_order_status_is_logged(td_api: CtpTdApi, sink: Sink) -> None:
    add_contract()
    td_api.contract_inited = True
    td_api.onRtnOrder(rtn_order(OrderStatus="Z"))

    assert sink.orders == []
    assert "不支持的委托状态" in sink.logs[0]


def test_shfe_yd_position_uses_position_when_only_yesterday(td_api: CtpTdApi, sink: Sink) -> None:
    add_contract(exchange=Exchange.SHFE, size=10)
    td_api.onRspQryInvestorPosition(position_data(), {}, 1, True)

    position: PositionData = sink.positions[0]
    assert position.exchange == Exchange.SHFE
    assert position.direction == Direction.LONG
    assert position.yd_volume == 2
    assert position.volume == 2
    assert position.price == 3000
    assert position.frozen == 1
    assert position.pnl == 12.5
    assert td_api.positions == {}


def test_ine_yd_position_matches_shfe(td_api: CtpTdApi, sink: Sink) -> None:
    add_contract(symbol="sc2510", exchange=Exchange.INE, size=10)
    td_api.onRspQryInvestorPosition(
        position_data(InstrumentID="sc2510", TodayPosition=0, YdPosition=1, Position=4, PositionCost=120000),
        {},
        1,
        True,
    )

    assert sink.positions[0].yd_volume == 4
    assert sink.positions[0].volume == 4


def test_dce_yd_position_subtracts_today(td_api: CtpTdApi, sink: Sink) -> None:
    add_contract(symbol="m2501", exchange=Exchange.DCE, size=10)
    td_api.onRspQryInvestorPosition(
        position_data(InstrumentID="m2501", Position=5, TodayPosition=2, YdPosition=9),
        {},
        1,
        True,
    )

    assert sink.positions[0].yd_volume == 3
    assert sink.positions[0].volume == 5


def test_shfe_today_position_does_not_set_yd(td_api: CtpTdApi, sink: Sink) -> None:
    add_contract()
    td_api.onRspQryInvestorPosition(position_data(TodayPosition=2, YdPosition=1), {}, 1, True)

    assert sink.positions[0].yd_volume == 0
    assert sink.positions[0].volume == 2


def test_empty_position_tail_flushes_cached_positions(td_api: CtpTdApi, sink: Sink) -> None:
    add_contract()
    td_api.onRspQryInvestorPosition(position_data(), {}, 1, False)
    assert sink.positions == []

    td_api.onRspQryInvestorPosition({}, {}, 1, True)

    assert len(sink.positions) == 1
    assert sink.positions[0].volume == 2
    assert td_api.positions == {}


def test_empty_position_alone_pushes_nothing(td_api: CtpTdApi, sink: Sink) -> None:
    td_api.onRspQryInvestorPosition({}, {}, 1, True)

    assert sink.positions == []
    assert td_api.positions == {}


def test_position_rows_survive_interleaved_account_query(td_api: CtpTdApi, sink: Sink) -> None:
    add_contract()
    td_api.query_position()
    reqid: int = td_api.reqid
    td_api.onRspQryInvestorPosition(position_data(), {}, reqid, False)
    td_api.query_account()
    td_api.onRspQryInvestorPosition({}, {}, reqid, False)
    assert sink.positions == []

    td_api.onRspQryInvestorPosition(position_data(TodayPosition=2), {"ErrorID": 0}, reqid, True)

    assert len(sink.positions) == 1
    assert sink.positions[0].volume == 4
    assert sink.positions[0].yd_volume == 2
    assert sink.positions[0].pnl == 25
    assert sink.positions[0].frozen == 2


@pytest.mark.parametrize("last", [False, True])
def test_position_error_discards_entire_query(td_api: CtpTdApi, sink: Sink, last: bool) -> None:
    add_contract()
    td_api.onRspQryInvestorPosition(position_data(), {}, 1, False)
    error: dict[str, int | str] = {"ErrorID": 99, "ErrorMsg": "failed"}
    td_api.onRspQryInvestorPosition({}, error, 1, last)

    assert sink.positions == []
    assert td_api.positions == {}
    assert "99" in sink.logs[0]

    td_api.onRspQryInvestorPosition(position_data(), {}, 1, True)
    td_api.onRspQryInvestorPosition(position_data(Position=3), {}, 2, True)
    assert [position.volume for position in sink.positions] == [3]


def test_new_position_query_supersedes_incomplete_query(td_api: CtpTdApi, sink: Sink) -> None:
    add_contract()
    td_api.onRspQryInvestorPosition(position_data(), {}, 1, False)
    td_api.onRspQryInvestorPosition(position_data(Position=5), {}, 3, False)
    td_api.onRspQryInvestorPosition({}, {}, 1, True)
    assert sink.positions == []

    td_api.onRspQryInvestorPosition({}, {}, 3, True)
    td_api.onRspQryInvestorPosition(position_data(), {}, 1, True)
    td_api.onRspQryInvestorPosition(position_data(), {}, 3, True)
    assert [position.volume for position in sink.positions] == [5]
    assert td_api.positions == {}


def test_disconnect_discards_outstanding_position_queries(td_api: CtpTdApi, sink: Sink) -> None:
    add_contract()
    td_api.query_position()
    td_api.onRspQryInvestorPosition(position_data(), {}, td_api.reqid, False)
    td_api.query_position()
    previous_reqid: int = td_api.reqid
    td_api.onFrontDisconnected(1)
    assert td_api.positions == {}

    td_api.onRspQryInvestorPosition(position_data(), {}, previous_reqid, True)
    td_api.query_position()
    td_api.onRspQryInvestorPosition(position_data(Position=3), {}, td_api.reqid, True)
    assert [position.volume for position in sink.positions] == [3]


def test_depth_without_time_is_ignored(md_api: CtpMdApi, sink: Sink) -> None:
    add_contract()
    md_api.onRtnDepthMarketData(depth_data(UpdateTime=""))

    assert sink.ticks == []


def test_depth_without_contract_is_ignored(md_api: CtpMdApi, sink: Sink) -> None:
    md_api.onRtnDepthMarketData(depth_data())

    assert sink.ticks == []


def test_dce_depth_uses_local_date(md_api: CtpMdApi, sink: Sink) -> None:
    add_contract(symbol="m2501", exchange=Exchange.DCE)
    md_api.current_date = "20250926"
    md_api.onRtnDepthMarketData(depth_data(InstrumentID="m2501", ActionDay="19990101"))

    tick: TickData = sink.ticks[0]
    assert tick.exchange == Exchange.DCE
    assert tick.datetime == datetime(2025, 9, 26, 9, 30, 0, 500000, tzinfo=CHINA_TZ)


def test_shfe_depth_uses_action_day(md_api: CtpMdApi, sink: Sink) -> None:
    add_contract()
    md_api.current_date = "20250926"
    md_api.onRtnDepthMarketData(depth_data(LastPrice=MAX_FLOAT))

    tick: TickData = sink.ticks[0]
    assert tick.datetime == datetime(2020, 1, 1, 9, 30, 0, 500000, tzinfo=CHINA_TZ)
    assert tick.last_price == 0


@pytest.mark.parametrize(
    ("date_str", "time_str", "millisec"),
    [
        ("20250926", "09:30:00", 500),
        ("20250926", "21:00:00", 0),
        ("20251231", "23:59:59", 999),
        ("20260101", "00:00:01", 5),
    ],
)
def test_generate_datetime_matches_strptime(date_str: str, time_str: str, millisec: int) -> None:
    expected: datetime = datetime.strptime(
        f"{date_str} {time_str}.{millisec:03d}", "%Y%m%d %H:%M:%S.%f"
    ).replace(tzinfo=CHINA_TZ)

    dt: datetime = ctp_gateway.generate_datetime(date_str, time_str, millisec)

    assert dt == expected
    assert dt.tzinfo is CHINA_TZ


def test_close_without_connection_does_not_exit(
    td_api: CtpTdApi,
    md_api: CtpMdApi,
    recorder: CallRecorder,
) -> None:
    td_api.close()
    md_api.close()

    assert recorder.calls == []


def test_ctp_transient_auth_errors_retry_and_stop_after_success_disconnect_or_limit(gateway, monkeypatch):
    now = 0
    monkeypatch.setattr(ctp_gateway, "monotonic", lambda: now)
    timer_handlers = set()
    requests = []
    state = {}
    gateway.observe_state = state.update
    gateway.enable_sync()
    api = gateway.td_api
    api.auth_code = "test"
    monkeypatch.setattr(gateway.event_engine, "register", lambda name, handler: timer_handlers.add(handler))
    monkeypatch.setattr(gateway.event_engine, "unregister", lambda name, handler: timer_handlers.remove(handler))
    gateway.init_query()
    timer, = timer_handlers
    monkeypatch.setattr(api, "reqAuthenticate", lambda *args: requests.append(now) if api.attempts else 0)

    api.onFrontConnected()
    api.onRspAuthenticate({}, {"ErrorID": 7}, 1, True)
    assert state["error_code"] == "CTP_AUTH_FRONT_NOT_READY"
    assert state["ctp_auth_error_id"] == 7
    now = 14
    timer(None)
    assert not requests
    now = 15
    timer(None)
    api.onRspAuthenticate({}, {"ErrorID": 8}, 2, True)
    now = 75
    timer(None)
    api.onRspAuthenticate({}, {"ErrorID": 7}, 3, True)
    now = 200
    timer(None)
    assert requests == [15, 75]
    assert state["state"] == "AUTHENTICATION_FAILED"

    api.onFrontConnected()
    api.onRspAuthenticate({}, {"ErrorID": 7}, 4, True)
    api.onFrontDisconnected(4097)
    now = 300
    timer(None)
    api.onFrontConnected()
    api.onRspAuthenticate({}, {"ErrorID": 63}, 5, True)
    now = 400
    timer(None)
    assert requests == [15, 75]
    assert state["ctp_auth_error_id"] == 63

    api.auth_failed = False  # new credentials
    api.onFrontConnected()
    api.onRspAuthenticate({}, {"ErrorID": 8}, 6, True)
    now = 415
    timer(None)
    api.onRspAuthenticate({}, {"ErrorID": 0}, 7, True)
    now = 500
    timer(None)
    assert requests == [15, 75, 415]
    assert state["error_code"] is None
    gateway.close()
    assert not timer_handlers


def test_managed_login_flow_control_and_disconnect(gateway, monkeypatch):
    gateway.enable_sync()
    api = gateway.td_api
    monkeypatch.setattr(api, "reqSettlementInfoConfirm", lambda *args: 0)
    results = iter([-3, -2, 0])
    monkeypatch.setattr(api, "reqQryInstrument", lambda *args: next(results))
    api.userid = "a"
    api.onFrontConnected()
    login = dict(FrontID=1, SessionID=2, TradingDay="20261225")
    api.onRspUserLogin(login, {"ErrorID": 0}, 1, True)
    assert gateway.trading_day == "20261225" and gateway.account == "a"
    api.onRspSettlementInfoConfirm({}, {}, 2, True)
    api.retry()
    assert api.retry_instruments
    api.retry()
    assert not api.retry_instruments and api.instrument_reqid == 5
    api.onFrontDisconnected(4097)
    api.onRspUserLogin(login, {"ErrorID": 0}, 1, True)
    api.onRspQryInstrument({}, {}, 5, True)
    assert not gateway.account and gateway.trading_day is None and not api.contract_inited


def test_managed_batches(gateway, sink, monkeypatch):
    gateway.enable_sync()
    add_contract()
    gateway.contracts.update(ctp_gateway.symbol_contract_map)
    api = gateway.td_api
    api.login_status = api.contract_inited = True
    state = {}
    gateway.observe_state = state.update
    accounts = []
    gateway.on_account = accounts.append
    row = dict(AccountID="A", CurrencyID="CNY", Balance=10, FrozenMargin=0,
               FrozenCash=0, FrozenCommission=0, Available=0)
    api.query_account()
    api.onRspQryTradingAccount(row, {}, 1, False)
    assert not accounts
    api.query_account()
    api.onRspQryTradingAccount(row, {}, 1, True)
    api.onRspQryTradingAccount({}, {}, 2, True)
    assert not accounts and state["error_code"] == "CTP_QUERY_REJECTED"
    api.query_account()
    api.onRspQryTradingAccount(row, {}, 3, False)
    api.onRspQryTradingAccount({}, {}, 3, True)
    assert len(accounts) == 1 and accounts[0].available == 0 and accounts[0].source_currency == "CNY"
    api.query_position()
    api.onRspQryInvestorPosition(position_data(), {}, 4, False)
    api.onRspQryInvestorPosition(position_data(InstrumentID="unknown"), {}, 4, True)
    api.onRspQryInvestorPosition({}, {}, 4, True)
    assert not sink.positions and "positions_initialized" not in state
    api.query_position()
    api.onRspQryInvestorPosition(position_data(), {}, 5, False)
    api.onRspQryInvestorPosition({}, {}, 5, True)
    assert sink.positions[0].yd_volume == 2 and state["positions_initialized"]
    monkeypatch.setattr(api, "reqQryInvestorPosition", lambda *args: -2)
    api.query_position()
    api.onRspQryInvestorPosition(position_data(), {}, 6, True)
    assert len(sink.positions) == 1


def test_order_trade_cancel_and_close_offsets(gateway, recorder, monkeypatch):
    add_contract()
    api = gateway.td_api
    api.contract_inited = True
    trades = []
    monkeypatch.setattr(gateway, "on_trade", trades.append)
    api.onRtnOrder(rtn_order())
    api.onRtnTrade(rtn_order(TradeDate="20250926", TradeTime="09:31:00", TradeID="T1",
                             Volume=1, Price=3000, OffsetFlag=THOST_FTDC_OF_Open))
    assert trades[0].orderid == "1_2_7" and trades[0].tradeid == "T1"
    monkeypatch.setattr(api, "reqOrderAction", recorder.make_stub("cancel"))
    from vnpy.trader.object import CancelRequest
    api.cancel_order(CancelRequest("1_2_7", "rb2510", Exchange.SHFE))
    payload = recorder.calls[-1][1]
    assert (payload["SessionID"], payload["FrontID"], payload["OrderRef"]) == (2, 1, "7")
    req = order_request()
    contract = gateway.contracts[req.symbol]
    contract.pricetick = 0.5
    for exchange in (Exchange.SHFE, Exchange.INE):
        req.exchange = exchange
        req.offset = Offset.CLOSE
        with pytest.raises(ValueError, match="EXPLICIT_CLOSE"):
            gateway.validate_order(req, contract)
        for req.offset in (Offset.CLOSETODAY, Offset.CLOSEYESTERDAY):
            gateway.validate_order(req, contract)
    req.price = 100.1
    with pytest.raises(ValueError, match="PRICE_TICK"):
        gateway.validate_order(req, contract)


def test_managed_query_error_stale_md_and_release(gateway, recorder, sink):
    gateway.enable_sync()
    add_contract()
    gateway.contracts.update(ctp_gateway.symbol_contract_map)
    gateway.init_query()
    api, md = gateway.td_api, gateway.md_api
    api.connect_status = md.connect_status = True
    api.login_status = api.contract_inited = True
    api.query_position()
    api.onRspQryInvestorPosition(position_data(), {}, 1, False)
    api.onRspError({"ErrorID": 9}, 1, True)
    api.onRspQryInvestorPosition({}, {}, 1, True)
    assert not sink.positions
    md.onFrontConnected()
    md.onFrontDisconnected(4097)
    md.onRspUserLogin({}, {"ErrorID": 0}, 1, True)
    assert not md.login_status
    md.onFrontConnected()
    md.onRspUserLogin({}, {"ErrorID": 0}, 2, True)
    assert md.login_status
    gateway.close()
    gateway.close()
    assert recorder.names().count("exit") == 2
