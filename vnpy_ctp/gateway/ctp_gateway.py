"""实现 CTP 期货交易接口。"""

from collections.abc import Callable
import sys
from datetime import datetime
from functools import lru_cache
from threading import Lock, RLock
from time import monotonic
from decimal import Decimal
from math import isfinite

from pathlib import Path

from .commission import CommissionQuery

from vnpy.event import EventEngine, Event
from vnpy.trader.constant import (
    Direction,
    Offset,
    Exchange,
    OrderType,
    Product,
    Status,
    OptionType
)
from vnpy.trader.gateway import BaseGateway
from vnpy.trader.object import (
    TickData,
    OrderData,
    TradeData,
    PositionData,
    AccountData,
    ContractData,
    OrderRequest,
    CancelRequest,
    SubscribeRequest,
)
from vnpy.trader.utility import get_folder_path, ZoneInfo
from vnpy.trader.event import EVENT_TIMER

from ..api import (
    MdApi,
    TdApi,
    THOST_FTDC_OST_NoTradeQueueing,
    THOST_FTDC_OST_PartTradedQueueing,
    THOST_FTDC_OST_AllTraded,
    THOST_FTDC_OST_Canceled,
    THOST_FTDC_OST_Unknown,
    THOST_FTDC_D_Buy,
    THOST_FTDC_D_Sell,
    THOST_FTDC_PD_Long,
    THOST_FTDC_PD_Short,
    THOST_FTDC_OPT_LimitPrice,
    THOST_FTDC_OPT_AnyPrice,
    THOST_FTDC_OF_Open,
    THOST_FTDC_OFEN_Close,
    THOST_FTDC_OFEN_CloseYesterday,
    THOST_FTDC_OFEN_CloseToday,
    THOST_FTDC_PC_Futures,
    THOST_FTDC_PC_Options,
    THOST_FTDC_PC_SpotOption,
    THOST_FTDC_PC_Combination,
    THOST_FTDC_CP_CallOptions,
    THOST_FTDC_CP_PutOptions,
    THOST_FTDC_HF_Speculation,
    THOST_FTDC_CC_Immediately,
    THOST_FTDC_FCC_NotForceClose,
    THOST_FTDC_TC_GFD,
    THOST_FTDC_VC_AV,
    THOST_FTDC_TC_IOC,
    THOST_FTDC_VC_CV,
    THOST_FTDC_AF_Delete,
    THOST_FTDC_OSS_InsertRejected
)


# 委托状态映射
STATUS_CTP2VT: dict[str, Status] = {
    THOST_FTDC_OST_NoTradeQueueing: Status.NOTTRADED,
    THOST_FTDC_OST_PartTradedQueueing: Status.PARTTRADED,
    THOST_FTDC_OST_AllTraded: Status.ALLTRADED,
    THOST_FTDC_OST_Canceled: Status.CANCELLED,
    THOST_FTDC_OST_Unknown: Status.SUBMITTING
}

# 多空方向映射
DIRECTION_VT2CTP: dict[Direction, str] = {
    Direction.LONG: THOST_FTDC_D_Buy,
    Direction.SHORT: THOST_FTDC_D_Sell
}
DIRECTION_CTP2VT: dict[str, Direction] = {v: k for k, v in DIRECTION_VT2CTP.items()}
DIRECTION_CTP2VT[THOST_FTDC_PD_Long] = Direction.LONG
DIRECTION_CTP2VT[THOST_FTDC_PD_Short] = Direction.SHORT

# 委托类型映射
ORDERTYPE_VT2CTP: dict[OrderType, tuple] = {
    OrderType.LIMIT: (THOST_FTDC_OPT_LimitPrice, THOST_FTDC_TC_GFD, THOST_FTDC_VC_AV),
    OrderType.MARKET: (THOST_FTDC_OPT_AnyPrice, THOST_FTDC_TC_GFD, THOST_FTDC_VC_AV),
    OrderType.FAK: (THOST_FTDC_OPT_LimitPrice, THOST_FTDC_TC_IOC, THOST_FTDC_VC_AV),
    OrderType.FOK: (THOST_FTDC_OPT_LimitPrice, THOST_FTDC_TC_IOC, THOST_FTDC_VC_CV),
}
ORDERTYPE_CTP2VT: dict[tuple, OrderType] = {v: k for k, v in ORDERTYPE_VT2CTP.items()}

# 开平方向映射
OFFSET_VT2CTP: dict[Offset, str] = {
    Offset.OPEN: THOST_FTDC_OF_Open,
    Offset.CLOSE: THOST_FTDC_OFEN_Close,
    Offset.CLOSETODAY: THOST_FTDC_OFEN_CloseToday,
    Offset.CLOSEYESTERDAY: THOST_FTDC_OFEN_CloseYesterday,
}
OFFSET_CTP2VT: dict[str, Offset] = {v: k for k, v in OFFSET_VT2CTP.items()}

# 交易所映射
EXCHANGE_CTP2VT: dict[str, Exchange] = {
    "CFFEX": Exchange.CFFEX,
    "SHFE": Exchange.SHFE,
    "CZCE": Exchange.CZCE,
    "DCE": Exchange.DCE,
    "INE": Exchange.INE,
    "GFEX": Exchange.GFEX
}

# 产品类型映射
PRODUCT_CTP2VT: dict[str, Product] = {
    THOST_FTDC_PC_Futures: Product.FUTURES,
    THOST_FTDC_PC_Options: Product.OPTION,
    THOST_FTDC_PC_SpotOption: Product.OPTION,
    THOST_FTDC_PC_Combination: Product.SPREAD
}

# 期权类型映射
OPTIONTYPE_CTP2VT: dict[str, OptionType] = {
    THOST_FTDC_CP_CallOptions: OptionType.CALL,
    THOST_FTDC_CP_PutOptions: OptionType.PUT
}

# 其他常量
MAX_FLOAT: float = sys.float_info.max                  # 浮点数极限值
CHINA_TZ: ZoneInfo = ZoneInfo("Asia/Shanghai")       # 中国时区

# 合约数据全局缓存字典
symbol_contract_map: dict[str, ContractData] = {}


class CtpGateway(BaseGateway):
    """
    VeighNa用于对接期货CTP柜台的交易接口。
    """

    default_name: str = "CTP"

    default_setting: dict[str, str | list[str]] = {  # type: ignore[assignment]
        "用户名": "",
        "密码": "",
        "经纪商代码": "",
        "交易服务器": "",
        "行情服务器": "",
        "产品名称": "",
        "授权编码": "",
        "柜台环境": ["实盘", "测试"],
        "产品信息": ""
    }

    exchanges: list[Exchange] = list(EXCHANGE_CTP2VT.values())

    def __init__(self, event_engine: EventEngine, gateway_name: str) -> None:
        """构造函数"""
        super().__init__(event_engine, gateway_name)

        self.td_api: CtpTdApi = CtpTdApi(self)
        self.md_api: CtpMdApi = CtpMdApi(self)

        self.count: int = 0
        self.contracts = symbol_contract_map
        self.commission = CommissionQuery(self.td_api)
        self.managed = False
        self.trading_day: str | None = None
        self.observe_state: Callable = lambda **values: None
        self.on_connection_lost: Callable = lambda: None
        self.begin_snapshot: Callable = lambda table: lambda emit: bool(emit and not emit())

    @property
    def account(self) -> str:
        return self.td_api.userid if self.td_api.login_status else ""

    def enable_sync(self) -> None:
        self.managed = True
        self.contracts = {}

    @staticmethod
    def validate_order(req: OrderRequest, contract: ContractData) -> None:
        step = Decimal(str(contract.pricetick))
        price = Decimal(str(req.price))
        if not step.is_finite() or step <= 0 or not price.is_finite() or price % step or Decimal(str(float(price))) != price:
            raise ValueError("INVALID_PRICE_TICK")
        if (req.volume % 1 or req.volume < contract.min_volume or req.volume > 2147483647
                or (contract.max_volume and req.volume > contract.max_volume)):
            raise ValueError("INVALID_VOLUME")
        split = req.exchange in (Exchange.SHFE, Exchange.INE)
        allowed = (Offset.CLOSETODAY, Offset.CLOSEYESTERDAY) if split else (Offset.CLOSE,)
        if req.offset != Offset.OPEN and req.offset not in allowed:
            raise ValueError("EXPLICIT_CLOSE_OFFSET_REQUIRED")

    def connect(self, setting: dict) -> None:
        """连接交易接口"""
        userid: str = setting["用户名"]
        password: str = setting["密码"]
        brokerid: str = setting["经纪商代码"]
        td_address: str = setting["交易服务器"]
        md_address: str = setting["行情服务器"]
        appid: str = setting["产品名称"]
        auth_code: str = setting["授权编码"]
        product_info: str = setting.get("产品信息", "")

        envrionment: str = setting.get("柜台环境", "实盘")
        production_mode: bool = envrionment == "实盘"

        if (
            (not td_address.startswith("tcp://"))
            and (not td_address.startswith("ssl://"))
            and (not td_address.startswith("socks"))
        ):
            td_address = "tcp://" + td_address

        if (
            (not md_address.startswith("tcp://"))
            and (not md_address.startswith("ssl://"))
            and (not md_address.startswith("socks"))
        ):
            md_address = "tcp://" + md_address

        self.td_api.connect(td_address, userid, password, brokerid, auth_code, appid, production_mode, product_info)
        self.md_api.connect(md_address, userid, password, brokerid, production_mode)

        self.init_query()

    def subscribe(self, req: SubscribeRequest) -> None:
        """订阅行情"""
        self.md_api.subscribe(req)

    def send_order(self, req: OrderRequest) -> str:
        """委托下单"""
        return self.td_api.send_order(req)

    def cancel_order(self, req: CancelRequest) -> None:
        """委托撤单"""
        self.td_api.cancel_order(req)

    def query_account(self) -> None:
        """查询资金"""
        self.td_api.query_account()

    def query_position(self) -> None:
        """查询持仓"""
        self.td_api.query_position()

    def close(self) -> None:
        """关闭接口"""
        self.event_engine.unregister(EVENT_TIMER, self.process_timer_event)
        self.td_api.invalidate()
        self.td_api.close()
        self.md_api.close()

    def write_error(self, msg: str, error: dict) -> None:
        """输出错误信息日志"""
        error_id: int = error["ErrorID"]
        error_msg: str = error.get("ErrorMsg", "")

        log_msg: str = f"{msg}，代码：{error_id}，信息：{error_msg}"
        self.write_log(log_msg)

    def process_timer_event(self, event: Event) -> None:
        """定时事件处理"""
        self.td_api.retry()
        if self.managed and (not self.account or monotonic() < self.commission.next_query):
            return
        self.count += 1
        if self.count < 2:
            return
        self.count = 0

        func: Callable[[], None] = self.query_functions.pop(0)
        func()
        self.query_functions.append(func)

        self.md_api.update_date()

    def init_query(self) -> None:
        """初始化查询任务"""
        self.query_functions: list = [self.query_account, self.query_position]
        self.event_engine.register(EVENT_TIMER, self.process_timer_event)


class CtpMdApi(MdApi):
    """对接期货 CTP 柜台的行情接口。"""

    def __init__(self, gateway: CtpGateway) -> None:
        """构造函数"""
        super().__init__()

        self.gateway: CtpGateway = gateway
        self.gateway_name: str = gateway.gateway_name

        self.reqid: int = 0

        self.connect_status: bool = False
        self.login_status: bool = False
        self.login_reqid = 0
        self.subscribed: set = set()

        self.userid: str = ""
        self.password: str = ""
        self.brokerid: str = ""

        self.current_date: str = datetime.now().strftime("%Y%m%d")

    def onFrontConnected(self) -> None:
        """服务器连接成功回报"""
        self.gateway.write_log("行情服务器连接成功")
        self.gateway.observe_state(network=True)
        self.login()

    def onFrontDisconnected(self, reason: int) -> None:
        """服务器连接断开回报"""
        self.login_status = False
        self.login_reqid = 0
        self.gateway.on_connection_lost()
        self.gateway.write_log(f"行情服务器连接断开，原因{reason}")

    def onRspUserLogin(self, data: dict, error: dict, reqid: int, last: bool) -> None:
        """用户登录请求回报"""
        if self.gateway.managed and (not last or not self.login_reqid or reqid != self.login_reqid):
            return
        self.login_reqid = 0
        if not error["ErrorID"]:
            self.login_status = True
            self.gateway.observe_state(market_data_connected=True, network=True, authenticated=self.gateway.td_api.login_status)
            self.gateway.write_log("行情服务器登录成功")

            symbol: str
            for symbol in self.subscribed:
                self.subscribeMarketData(symbol)
        else:
            self.gateway.observe_state(state="AUTHENTICATION_FAILED", error_code="CTP_LOGIN_REJECTED")
            self.gateway.write_error("行情服务器登录失败", error)

    def onRspError(self, error: dict, reqid: int, last: bool) -> None:
        """请求报错回报"""
        self.gateway.write_error("行情接口报错", error)

    def onRspSubMarketData(self, data: dict, error: dict, reqid: int, last: bool) -> None:
        """订阅行情回报"""
        if not error or not error["ErrorID"]:
            return

        self.gateway.write_error("行情订阅失败", error)

    def onRtnDepthMarketData(self, data: dict) -> None:
        """行情数据推送"""
        # 过滤没有时间戳的异常行情数据
        if not data["UpdateTime"]:
            return

        # 过滤还没有收到合约数据前的行情推送
        symbol: str = data["InstrumentID"]
        contract: ContractData | None = self.gateway.contracts.get(symbol, None)
        if not contract:
            return

        # 对大商所的交易日字段取本地日期
        if not data["ActionDay"] or contract.exchange == Exchange.DCE:
            date_str: str = self.current_date
        else:
            date_str = data["ActionDay"]

        # 直接拆分日期和时间字段生成时间戳，避免strptime的解析开销
        dt: datetime = generate_datetime(date_str, data["UpdateTime"], data["UpdateMillisec"])

        tick: TickData = TickData(
            symbol=symbol,
            exchange=contract.exchange,
            datetime=dt,
            name=contract.name,
            volume=data["Volume"],
            turnover=data["Turnover"],
            open_interest=data["OpenInterest"],
            last_price=adjust_price(data["LastPrice"]),
            limit_up=data["UpperLimitPrice"],
            limit_down=data["LowerLimitPrice"],
            open_price=adjust_price(data["OpenPrice"]),
            high_price=adjust_price(data["HighestPrice"]),
            low_price=adjust_price(data["LowestPrice"]),
            pre_close=adjust_price(data["PreClosePrice"]),
            bid_price_1=adjust_price(data["BidPrice1"]),
            ask_price_1=adjust_price(data["AskPrice1"]),
            bid_volume_1=data["BidVolume1"],
            ask_volume_1=data["AskVolume1"],
            gateway_name=self.gateway_name
        )

        if data["BidVolume2"] or data["AskVolume2"]:
            tick.bid_price_2 = adjust_price(data["BidPrice2"])
            tick.bid_price_3 = adjust_price(data["BidPrice3"])
            tick.bid_price_4 = adjust_price(data["BidPrice4"])
            tick.bid_price_5 = adjust_price(data["BidPrice5"])

            tick.ask_price_2 = adjust_price(data["AskPrice2"])
            tick.ask_price_3 = adjust_price(data["AskPrice3"])
            tick.ask_price_4 = adjust_price(data["AskPrice4"])
            tick.ask_price_5 = adjust_price(data["AskPrice5"])

            tick.bid_volume_2 = data["BidVolume2"]
            tick.bid_volume_3 = data["BidVolume3"]
            tick.bid_volume_4 = data["BidVolume4"]
            tick.bid_volume_5 = data["BidVolume5"]

            tick.ask_volume_2 = data["AskVolume2"]
            tick.ask_volume_3 = data["AskVolume3"]
            tick.ask_volume_4 = data["AskVolume4"]
            tick.ask_volume_5 = data["AskVolume5"]

        self.gateway.on_tick(tick)

    def connect(
        self,
        address: str,
        userid: str,
        password: str,
        brokerid: str,
        production_mode: bool
    ) -> None:
        """连接服务器"""
        self.userid = userid
        self.password = password
        self.brokerid = brokerid

        # 禁止重复发起连接，会导致异常崩溃
        if not self.connect_status:
            path: Path = get_folder_path(self.gateway_name.lower())
            self.createFtdcMdApi((str(path) + "\\Md").encode("GBK"), production_mode)

            self.registerFront(address)
            self.init()

            self.connect_status = True

    def login(self) -> None:
        """用户登录"""
        ctp_req: dict = {
            "UserID": self.userid,
            "Password": self.password,
            "BrokerID": self.brokerid
        }

        self.reqid += 1
        self.login_reqid = self.reqid
        self.reqUserLogin(ctp_req, self.reqid)

    def subscribe(self, req: SubscribeRequest) -> None:
        """订阅行情"""
        if self.login_status:
            self.subscribeMarketData(req.symbol)
        self.subscribed.add(req.symbol)

    def close(self) -> None:
        """关闭连接"""
        if self.connect_status:
            self.connect_status = False
            self.exit()

    def update_date(self) -> None:
        """更新当前日期"""
        self.current_date = datetime.now().strftime("%Y%m%d")


class CtpTdApi(TdApi):
    """对接期货 CTP 柜台的交易接口。"""

    def __init__(self, gateway: CtpGateway) -> None:
        """构造函数"""
        super().__init__()

        self.gateway: CtpGateway = gateway
        self.gateway_name: str = gateway.gateway_name

        self.reqid: int = 0
        self.order_ref: int = 0

        self.connect_status: bool = False
        self.login_status: bool = False
        self.auth_status: bool = False
        self.login_failed: bool = False
        self.auth_failed: bool = False
        self.contract_inited: bool = False

        self.userid: str = ""
        self.password: str = ""
        self.brokerid: str = ""
        self.auth_code: str = ""
        self.appid: str = ""
        self.product_info: str = ""

        self.frontid: int = 0
        self.sessionid: int = 0
        self.order_data: list[dict] = []
        self.trade_data: list[dict] = []
        self.position_reqid: int = 0
        self.position_query_finished: bool = False
        self.positions: dict[str, PositionData] = {}
        self.sysid_orderid_map: dict[str, str] = {}

        # 保证本地 SUBMITTING 先于该笔柜台回报入队；锁内不要再发单
        self.order_lock: Lock = Lock()
        self.lock = RLock()
        self.online = False
        self.attempts = 0
        self.retry_at: float | None = None
        self.auth_reqid = self.login_reqid = self.settlement_reqid = self.instrument_reqid = 0
        self.retry_instruments = False
        self.account_reqid = 0
        self.accounts: list[AccountData] = []
        self.pending: dict[str, Callable] = {}

    def next_request_id(self) -> int:
        with self.lock:
            self.reqid += 1
            return self.reqid

    def invalidate(self) -> None:
        with self.lock:
            self.online = self.login_status = self.auth_status = False
            self.retry_at = None
            self.retry_instruments = False
            self.auth_reqid = self.login_reqid = self.settlement_reqid = self.instrument_reqid = 0
            self.position_reqid = max(self.position_reqid, self.reqid)
            self.position_query_finished = True
            self.positions.clear()
            self.accounts.clear()
            self.pending.clear()
            self.order_data.clear()
            self.trade_data.clear()
            self.gateway.commission.disconnect()
            self.gateway.trading_day = None
            if self.gateway.managed:
                self.contract_inited = False

    def retry(self) -> None:
        with self.lock:
            if not self.online:
                return
            if self.retry_at is not None and monotonic() >= self.retry_at:
                self.retry_at = None
                self.attempts += 1
                self.authenticate()
            if self.retry_instruments:
                self.query_instruments()


    def onFrontConnected(self) -> None:
        """服务器连接成功回报"""
        self.gateway.write_log("交易服务器连接成功")

        self.online = True
        self.attempts = 0
        self.retry_at = None
        self.gateway.observe_state(network=True)
        if self.auth_code:
            self.authenticate()
        else:
            self.login()

    def onFrontDisconnected(self, reason: int) -> None:
        """服务器连接断开回报"""
        self.invalidate()
        self.gateway.on_connection_lost()
        self.gateway.write_log(f"交易服务器连接断开，原因{reason}")

    def onRspAuthenticate(self, data: dict, error: dict, reqid: int, last: bool) -> None:
        """用户授权验证回报"""
        if self.gateway.managed:
            with self.lock:
                if not self.online or not last or reqid != self.auth_reqid or not self.auth_reqid:
                    return
                self.auth_reqid = 0
                self.retry_at = None
                code = error["ErrorID"]
                if not code:
                    self.gateway.observe_state(ctp_auth_error_id=None, error_code=None)
                elif code in (7, 8) and self.attempts < 2:
                    self.retry_at = monotonic() + (15, 60)[self.attempts]
                    self.gateway.observe_state(state="NETWORK_CONNECTED", authenticated=False,
                                               error_code="CTP_AUTH_FRONT_NOT_READY", ctp_auth_error_id=code)
                else:
                    self.gateway.observe_state(state="AUTHENTICATION_FAILED", authenticated=False,
                                               error_code="CTP_AUTH_REJECTED", ctp_auth_error_id=code)
        if not error['ErrorID']:
            self.auth_status = True
            self.gateway.write_log("交易服务器授权验证成功")
            self.login()
        else:
            # 如果是授权码错误，则禁止再次发起认证
            if error['ErrorID'] == 63:
                self.auth_failed = True

            self.gateway.write_error("交易服务器授权验证失败", error)

    def onRspUserLogin(self, data: dict, error: dict, reqid: int, last: bool) -> None:
        """用户登录请求回报"""
        if self.gateway.managed and (not self.online or not last or not self.login_reqid or reqid != self.login_reqid):
            return
        self.login_reqid = 0
        if not error["ErrorID"]:
            day = data.get("TradingDay")
            self.gateway.trading_day = day if isinstance(day, str) and len(day) == 8 and day.isascii() and day.isdecimal() else None
            self.gateway.observe_state(network=True, authenticated=True, error_code=None)
            self.frontid = data["FrontID"]
            self.sessionid = data["SessionID"]
            self.login_status = True
            self.gateway.write_log("交易服务器登录成功")

            # 自动确认结算单
            ctp_req: dict = {
                "BrokerID": self.brokerid,
                "InvestorID": self.userid
            }
            self.settlement_reqid = self.next_request_id()
            self.reqSettlementInfoConfirm(ctp_req, self.settlement_reqid)
        else:
            self.login_failed = True
            self.gateway.observe_state(state="AUTHENTICATION_FAILED", authenticated=False, error_code="CTP_LOGIN_REJECTED")

            self.gateway.write_error("交易服务器登录失败", error)

    def onRspOrderInsert(self, data: dict, error: dict, reqid: int, last: bool) -> None:
        """委托下单失败回报"""
        order_ref: str = data["OrderRef"]
        orderid: str = f"{self.frontid}_{self.sessionid}_{order_ref}"

        symbol: str = data["InstrumentID"]
        contract: ContractData = self.gateway.contracts[symbol]

        order: OrderData = OrderData(
            symbol=symbol,
            exchange=contract.exchange,
            orderid=orderid,
            direction=DIRECTION_CTP2VT[data["Direction"]],
            offset=OFFSET_CTP2VT.get(data["CombOffsetFlag"], Offset.NONE),
            price=data["LimitPrice"],
            volume=data["VolumeTotalOriginal"],
            status=Status.REJECTED,
            gateway_name=self.gateway_name
        )
        with self.order_lock:
            self.gateway.on_order(order)

        self.gateway.write_error("交易委托失败", error)

    def onRspOrderAction(self, data: dict, error: dict, reqid: int, last: bool) -> None:
        """委托撤单失败回报"""
        self.gateway.write_error("交易撤单失败", error)

    def onRspSettlementInfoConfirm(self, data: dict, error: dict, reqid: int, last: bool) -> None:
        """确认结算单回报"""
        if self.gateway.managed and (not self.login_status or not self.settlement_reqid or reqid != self.settlement_reqid or not last):
            return
        self.settlement_reqid = 0
        if error.get("ErrorID"):
            self.gateway.write_error("Settlement confirmation failed", error)
            return
        self.query_instruments()

    def query_instruments(self) -> None:
        self.instrument_reqid = self.next_request_id()
        result = self.reqQryInstrument({}, self.instrument_reqid)
        self.retry_instruments = result in (-2, -3)
        if result:
            self.instrument_reqid = 0
            if not self.retry_instruments:
                self.gateway.observe_state(error_code="CTP_QUERY_REJECTED")

    def onRspError(self, error: dict, reqid: int, last: bool) -> None:
        with self.lock:
            if error.get("ErrorID"):
                if reqid == self.position_reqid:
                    self.fail_query("positions")
                elif reqid == self.account_reqid:
                    self.fail_query("accounts")
                elif reqid == self.instrument_reqid:
                    self.instrument_reqid = 0
                self.gateway.commission.receive({}, error, reqid, last)
                self.gateway.write_error("CTP request failed", error)

    def onRspQryInstrumentCommissionRate(self, data: dict, error: dict, reqid: int, last: bool) -> None:
        self.gateway.commission.receive(data, error, reqid, last)

    def fail_query(self, table: str) -> None:
        if table == "positions":
            self.positions.clear()
            self.position_query_finished = True
        else:
            self.accounts.clear()
        publish = self.pending.pop(table, None)
        if publish:
            publish(None)
            self.gateway.observe_state(error_code="CTP_QUERY_REJECTED")

    def onRspQryInvestorPosition(self, data: dict, error: dict, reqid: int, last: bool) -> None:
        with self.lock:
            if self.gateway.managed and (reqid != self.position_reqid or "positions" not in self.pending):
                return
            self.receive_positions(data, error, reqid, last)

    def receive_positions(self, data: dict, error: dict, reqid: int, last: bool) -> None:
        # 请求编号由各类交易请求共用，只按持仓回报切换批次
        if reqid < self.position_reqid or (reqid == self.position_reqid and self.position_query_finished):
            return

        if reqid > self.position_reqid:
            self.positions.clear()
            self.position_reqid = reqid

        if error.get("ErrorID"):
            self.fail_query("positions")
            self.gateway.write_error("持仓查询失败", error)
            return

        self.position_query_finished = last
        if data and self.gateway.managed:
            numeric = ("Position", "YdPosition", "TodayPosition", "PositionCost", "PositionProfit", "LongFrozen", "ShortFrozen")
            if (not valid_numbers(data, numeric) or data["Position"] < 0
                    or data.get("PosiDirection") not in DIRECTION_CTP2VT
                    or (data["Position"] and data.get("InstrumentID") not in self.gateway.contracts)
                    or data.get("InvestorID", self.userid) != self.userid):
                self.fail_query("positions")
                return
        if data:
            # 必须已经收到了合约信息后才能处理
            symbol: str = data.get("InstrumentID", "")
            contract: ContractData | None = self.gateway.contracts.get(symbol, None)

            if contract:
                # 获取之前缓存的持仓数据缓存
                key: str = f"{data['InstrumentID'], data['PosiDirection']}"
                position: PositionData | None = self.positions.get(key, None)
                if not position:
                    position = PositionData(
                        symbol=data["InstrumentID"],
                        exchange=contract.exchange,
                        direction=DIRECTION_CTP2VT[data["PosiDirection"]],
                        gateway_name=self.gateway_name
                    )
                    self.positions[key] = position

                # 对于上期所昨仓需要特殊处理
                if position.exchange in {Exchange.SHFE, Exchange.INE}:
                    if data["YdPosition"] and not data["TodayPosition"]:
                        position.yd_volume += data["Position"]
                # 对于其他交易所昨仓的计算
                else:
                    position.yd_volume += data["Position"] - data["TodayPosition"]

                # 获取合约的乘数信息
                size: float = contract.size

                # 计算之前已有仓位的持仓总成本
                cost: float = position.price * position.volume * size

                # 累加更新持仓数量和盈亏
                position.volume += data["Position"]
                position.pnl += data["PositionProfit"]

                # 计算更新后的持仓总成本和均价
                if position.volume and size:
                    cost += data["PositionCost"]
                    position.price = cost / (position.volume * size)

                # 更新仓位冻结数量
                if position.direction == Direction.LONG:
                    position.frozen += data["ShortFrozen"]
                else:
                    position.frozen += data["LongFrozen"]

        if last:
            rows = list(self.positions.values())
            self.positions.clear()

            def emit() -> None:
                for item in rows:
                    self.gateway.on_position(item)

            publish = self.pending.pop("positions", None)
            if not publish:
                emit()
            elif publish(emit):
                self.gateway.observe_state(positions_initialized=True)

    def onRspQryTradingAccount(self, data: dict, error: dict, reqid: int, last: bool) -> None:
        with self.lock:
            if self.gateway.managed and (reqid != self.account_reqid or "accounts" not in self.pending):
                return
            if error.get("ErrorID"):
                self.fail_query("accounts")
                return
            if data:
                numeric = ("Balance", "FrozenMargin", "FrozenCash", "FrozenCommission", "Available")
                if not data.get("AccountID") or not valid_numbers(data, numeric):
                    self.fail_query("accounts")
                    return
                account: AccountData = AccountData(
                    accountid=data["AccountID"],
                    balance=data["Balance"],
                    frozen=data["FrozenMargin"] + data["FrozenCash"] + data["FrozenCommission"],
                    gateway_name=self.gateway_name
                )
                account.available = data["Available"]

                account.__dict__["source_currency"] = data.get("CurrencyID")
                if not self.gateway.managed:
                    self.gateway.on_account(account)
                    return
                self.accounts.append(account)
            if last and self.gateway.managed:
                if not self.accounts:
                    self.fail_query("accounts")
                    return
                rows, self.accounts = self.accounts, []

                def emit() -> None:
                    for item in rows:
                        self.gateway.on_account(item)

                if self.pending.pop("accounts")(emit):
                    self.gateway.observe_state(account_initialized=True)

    def onRspQryInstrument(self, data: dict, error: dict, reqid: int, last: bool) -> None:
        """合约查询回报"""
        if self.gateway.managed and (not self.instrument_reqid or reqid != self.instrument_reqid):
            return
        if error.get("ErrorID"):
            self.instrument_reqid = 0
            self.gateway.observe_state(error_code="CTP_QUERY_REJECTED")
            return
        product: Product | None = PRODUCT_CTP2VT.get(data.get("ProductClass", ""))
        if product:
            contract: ContractData = ContractData(
                symbol=data["InstrumentID"],
                exchange=EXCHANGE_CTP2VT[data["ExchangeID"]],
                name=data["InstrumentName"],
                product=product,
                size=data["VolumeMultiple"],
                pricetick=data["PriceTick"],
                min_volume=data["MinLimitOrderVolume"],
                max_volume=data["MaxLimitOrderVolume"],
                gateway_name=self.gateway_name
            )

            # 期权相关
            if contract.product == Product.OPTION:
                # 移除郑商所期权产品名称带有的C/P后缀
                if contract.exchange == Exchange.CZCE:
                    contract.option_portfolio = data["ProductID"][:-1]
                else:
                    contract.option_portfolio = data["ProductID"]

                contract.option_underlying = data["UnderlyingInstrID"]
                contract.option_type = OPTIONTYPE_CTP2VT.get(data["OptionsType"], None)
                contract.option_strike = data["StrikePrice"]
                contract.option_index = str(data["StrikePrice"])
                contract.option_listed = datetime.strptime(data["OpenDate"], "%Y%m%d")
                contract.option_expiry = datetime.strptime(data["ExpireDate"], "%Y%m%d")

            self.gateway.on_contract(contract)

            self.gateway.contracts[contract.symbol] = contract

        if last:
            self.instrument_reqid = 0
            self.contract_inited = bool(self.gateway.contracts)
            self.gateway.write_log("合约信息查询成功")

            for data in self.order_data:
                self.onRtnOrder(data)
            self.order_data.clear()

            for data in self.trade_data:
                self.onRtnTrade(data)
            self.trade_data.clear()

    def onRtnOrder(self, data: dict) -> None:
        """委托更新推送"""
        if not self.contract_inited:
            self.order_data.append(data)
            return

        symbol: str = data["InstrumentID"]
        contract: ContractData = self.gateway.contracts[symbol]

        frontid: int = data["FrontID"]
        sessionid: int = data["SessionID"]
        order_ref: str = data["OrderRef"]
        orderid: str = f"{frontid}_{sessionid}_{order_ref}"

        status: Status | None = STATUS_CTP2VT.get(data["OrderStatus"], None)
        if not status:
            self.gateway.write_log(f"收到不支持的委托状态，委托号：{orderid}")
            return

        # 因为报单提交被拒绝导致的撤单状态，需要调整映射为拒单状态
        if (
            data["OrderStatus"] == THOST_FTDC_OST_Canceled
            and data["OrderSubmitStatus"] == THOST_FTDC_OSS_InsertRejected
        ):
            status = Status.REJECTED

        timestamp: str = f"{data['InsertDate']} {data['InsertTime']}"
        dt: datetime = datetime.strptime(timestamp, "%Y%m%d %H:%M:%S")
        dt = dt.replace(tzinfo=CHINA_TZ)

        tp: tuple = (data["OrderPriceType"], data["TimeCondition"], data["VolumeCondition"])
        order_type: OrderType | None = ORDERTYPE_CTP2VT.get(tp, None)
        if not order_type:
            self.gateway.write_log(f"收到不支持的委托类型，委托号：{orderid}")
            return

        order: OrderData = OrderData(
            symbol=symbol,
            exchange=contract.exchange,
            orderid=orderid,
            type=order_type,
            direction=DIRECTION_CTP2VT[data["Direction"]],
            offset=OFFSET_CTP2VT[data["CombOffsetFlag"]],
            price=data["LimitPrice"],
            volume=data["VolumeTotalOriginal"],
            traded=data["VolumeTraded"],
            status=status,
            datetime=dt,
            gateway_name=self.gateway_name
        )
        with self.order_lock:
            self.gateway.on_order(order)

        self.sysid_orderid_map[data["OrderSysID"]] = orderid

        # 特殊情况撤单（非交易时段、资金不足等）的日志输出
        status_msg: str = data["StatusMsg"]
        if (
            data["OrderStatus"] == THOST_FTDC_OST_Canceled
            and status_msg != "已撤单"       # 正常撤单
        ):
            self.gateway.write_log(f"委托 {orderid} 状态更新，{status_msg}")

    def onRtnTrade(self, data: dict) -> None:
        """成交数据推送"""
        if not self.contract_inited:
            self.trade_data.append(data)
            return

        symbol: str = data["InstrumentID"]
        contract: ContractData = self.gateway.contracts[symbol]

        orderid: str = self.sysid_orderid_map[data["OrderSysID"]]

        timestamp: str = f"{data['TradeDate']} {data['TradeTime']}"
        dt: datetime = datetime.strptime(timestamp, "%Y%m%d %H:%M:%S")
        dt = dt.replace(tzinfo=CHINA_TZ)

        trade: TradeData = TradeData(
            symbol=symbol,
            exchange=contract.exchange,
            orderid=orderid,
            tradeid=data["TradeID"],
            direction=DIRECTION_CTP2VT[data["Direction"]],
            offset=OFFSET_CTP2VT[data["OffsetFlag"]],
            price=data["Price"],
            volume=data["Volume"],
            datetime=dt,
            gateway_name=self.gateway_name
        )
        self.gateway.on_trade(trade)

    def connect(
        self,
        address: str,
        userid: str,
        password: str,
        brokerid: str,
        auth_code: str,
        appid: str,
        production_mode: bool,
        product_info: str
    ) -> None:
        """连接服务器"""
        self.userid = userid
        self.password = password
        self.brokerid = brokerid
        self.auth_code = auth_code
        self.appid = appid
        self.product_info = product_info

        if not self.connect_status:
            path: Path = get_folder_path(self.gateway_name.lower())
            self.createFtdcTraderApi((str(path) + "\\Td").encode("GBK"), production_mode)

            self.subscribePrivateTopic(0)
            self.subscribePublicTopic(0)

            self.registerFront(address)
            self.init()

            self.connect_status = True
        else:
            self.authenticate()

    def authenticate(self) -> None:
        """发起授权验证"""
        if self.auth_failed:
            return

        ctp_req: dict = {
            "UserID": self.userid,
            "BrokerID": self.brokerid,
            "AuthCode": self.auth_code,
            "AppID": self.appid,
            "UserProductInfo": self.product_info
        }

        self.auth_reqid = self.next_request_id()
        self.reqAuthenticate(ctp_req, self.auth_reqid)

    def login(self) -> None:
        """用户登录"""
        if self.login_failed:
            return

        ctp_req: dict = {
            "UserID": self.userid,
            "Password": self.password,
            "BrokerID": self.brokerid
        }

        self.login_reqid = self.next_request_id()
        self.reqUserLogin(ctp_req, self.login_reqid)

    def send_order(self, req: OrderRequest) -> str:
        """委托下单"""
        if req.offset not in OFFSET_VT2CTP:
            self.gateway.write_log("请选择开平方向")
            return ""

        if req.type not in ORDERTYPE_VT2CTP:
            self.gateway.write_log(f"当前接口不支持该类型的委托{req.type.value}")
            return ""

        self.order_ref += 1

        tp: tuple = ORDERTYPE_VT2CTP[req.type]
        price_type: str
        time_condition: str
        volume_condition: str
        price_type, time_condition, volume_condition = tp

        ctp_req: dict = {
            "InstrumentID": req.symbol,
            "ExchangeID": req.exchange.value,
            "LimitPrice": req.price,
            "VolumeTotalOriginal": int(req.volume),
            "OrderPriceType": price_type,
            "Direction": DIRECTION_VT2CTP.get(req.direction, ""),
            "CombOffsetFlag": OFFSET_VT2CTP.get(req.offset, ""),
            "OrderRef": str(self.order_ref),
            "InvestorID": self.userid,
            "UserID": self.userid,
            "BrokerID": self.brokerid,
            "CombHedgeFlag": THOST_FTDC_HF_Speculation,
            "ContingentCondition": THOST_FTDC_CC_Immediately,
            "ForceCloseReason": THOST_FTDC_FCC_NotForceClose,
            "IsAutoSuspend": 0,
            "TimeCondition": time_condition,
            "VolumeCondition": volume_condition,
            "MinVolume": 1
        }

        with self.order_lock:
            n: int = self.reqOrderInsert(ctp_req, self.next_request_id())
            if n:
                self.gateway.write_log(f"委托请求发送失败，错误代码：{n}")
                return ""

            orderid: str = f"{self.frontid}_{self.sessionid}_{self.order_ref}"
            order: OrderData = req.create_order_data(orderid, self.gateway_name)
            self.gateway.on_order(order)

        return order.vt_orderid

    def cancel_order(self, req: CancelRequest) -> None:
        """委托撤单"""
        frontid: str
        sessionid: str
        order_ref: str
        frontid, sessionid, order_ref = req.orderid.split("_")

        ctp_req: dict = {
            "InstrumentID": req.symbol,
            "ExchangeID": req.exchange.value,
            "OrderRef": order_ref,
            "FrontID": int(frontid),
            "SessionID": int(sessionid),
            "ActionFlag": THOST_FTDC_AF_Delete,
            "BrokerID": self.brokerid,
            "InvestorID": self.userid
        }

        self.reqOrderAction(ctp_req, self.next_request_id())

    def query_account(self) -> None:
        self.issue_query("accounts", self.reqQryTradingAccount, {})

    def query_position(self) -> None:
        if self.gateway.contracts:
            self.issue_query("positions", self.reqQryInvestorPosition,
                             {"BrokerID": self.brokerid, "InvestorID": self.userid})

    def issue_query(self, table: str, request: Callable, payload: dict) -> None:
        with self.lock:
            if self.gateway.managed and (not self.login_status or (table == "positions" and not self.contract_inited)):
                return
            reqid = self.next_request_id()
            if self.gateway.managed:
                self.pending[table] = self.gateway.begin_snapshot(table)
                if table == "positions":
                    self.positions.clear()
                    self.position_reqid = reqid
                    self.position_query_finished = False
                else:
                    self.accounts.clear()
                    self.account_reqid = reqid
            try:
                result = request(payload, reqid)
            except Exception:
                self.fail_query(table)
                raise
            if result:
                self.fail_query(table)

    def close(self) -> None:
        """关闭连接"""
        if self.connect_status:
            self.connect_status = False
            self.exit()


def valid_numbers(data: dict, keys: tuple[str, ...]) -> bool:
    return all(type(data.get(k)) in (int, float) and isfinite(data[k]) and abs(data[k]) < MAX_FLOAT for k in keys)


def adjust_price(price: float) -> float:
    """将异常的浮点数最大值（MAX_FLOAT）数据调整为0"""
    if price == MAX_FLOAT:
        price = 0
    return price


@lru_cache(maxsize=16)
def parse_date(date_str: str) -> tuple[int, int, int]:
    """解析YYYYMMDD格式的日期字符串，行情推送中同一日期会反复出现，结果缓存"""
    return int(date_str[:4]), int(date_str[4:6]), int(date_str[6:8])


def generate_datetime(date_str: str, time_str: str, millisec: int) -> datetime:
    """基于日期（YYYYMMDD）、时间（HH:MM:SS）和毫秒生成带时区的时间戳"""
    year, month, day = parse_date(date_str)
    return datetime(
        year,
        month,
        day,
        int(time_str[:2]),
        int(time_str[3:5]),
        int(time_str[6:8]),
        millisec * 1000,
        tzinfo=CHINA_TZ
    )
