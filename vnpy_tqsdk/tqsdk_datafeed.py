"""天勤Tqsdk历史数据服务实现。"""

from datetime import datetime, time, timedelta
from typing import Any, cast
from collections.abc import Callable
import traceback

from pandas import DataFrame
from tqsdk import TqApi, TqAuth

from vnpy.trader.datafeed import BaseDatafeed
from vnpy.trader.setting import SETTINGS
from vnpy.trader.constant import Interval
from vnpy.trader.object import BarData, HistoryRequest
from vnpy.trader.utility import ZoneInfo


INTERVAL_VT2TQ: dict[Interval, int] = {
    Interval.MINUTE: 60,
    Interval.HOUR: 60 * 60,
    Interval.DAILY: 60 * 60 * 24
}

CHINA_TZ: ZoneInfo = ZoneInfo("Asia/Shanghai")

# 免费版 get_kline_serial 单次最多返回的K线数量
FREE_DATA_LENGTH: int = 10000


def _as_float(value: object) -> float:
    """
    把 pandas 单元格视为 float。

    itertuples 的字段在类型上是巨大联合，运行时天勤 K 线字段是数值。
    """
    return cast(float, value)


class TqsdkDatafeed(BaseDatafeed):
    """天勤TQsdk数据服务接口"""

    def __init__(self) -> None:
        """读取数据服务账号。"""
        self.username: str = SETTINGS["datafeed.username"]
        self.password: str = SETTINGS["datafeed.password"]

    def query_bar_history(self, req: HistoryRequest, output: Callable = print) -> list[BarData]:
        """查询k线数据"""
        vt_interval: Interval | None = req.interval
        if vt_interval is None or vt_interval not in INTERVAL_VT2TQ:
            output(f"Tqsdk查询K线数据失败：不支持的时间周期{vt_interval.value if vt_interval else None}")
            return []

        interval: int = INTERVAL_VT2TQ[vt_interval]
        tq_symbol: str = f"{req.exchange.value}.{req.symbol}"
        start: datetime = _to_china_time(req.start)
        now: datetime = datetime.now(CHINA_TZ)
        end: datetime = _to_china_time(req.end) if req.end else now

        # 兼容按日期下载的请求，北京时间零点表示包含截止日全天。
        if req.end and end.time() == time.min:
            end += timedelta(days=1)
        if start >= end:
            return []

        # 初始化API
        try:
            api: TqApi = TqApi(auth=TqAuth(self.username, self.password))
        except Exception:
            output(traceback.format_exc())
            return []

        try:
            # 专业版（tq_dl权限）按时间段下载，免费版只能获取最近的K线
            pro: bool = api._auth._has_feature("tq_dl")
            if pro:
                df: DataFrame = api.get_kline_data_series(
                    symbol=tq_symbol,
                    duration_seconds=interval,
                    start_dt=start,
                    end_dt=end
                )
            else:
                df = api.get_kline_serial(tq_symbol, interval, data_length=FREE_DATA_LENGTH)
        finally:
            api.close()

        if df is None or df.empty:
            return []

        if not pro:
            # 去掉填充行。休市时末根可能已经走完一个周期。
            df = df[df["datetime"] > 0]
            if df.empty:
                return []

            first: datetime = datetime.fromtimestamp(_as_float(df["datetime"].iloc[0]) / 1_000_000_000, tz=CHINA_TZ)
            if start < first:
                output(f"Tqsdk免费版只能获取最近{FREE_DATA_LENGTH}根K线，本次数据从{first:%Y-%m-%d %H:%M:%S}开始")

            last_start: float = _as_float(df["datetime"].iloc[-1]) / 1_000_000_000
            if last_start + interval > now.timestamp():
                df = df.iloc[:-1]

        # 两种接口统一按K线起点筛选，避免返回截止时间以后的行情。
        start_ns: int = int(start.timestamp() * 1_000_000_000)
        end_ns: int = int(end.timestamp() * 1_000_000_000)
        df = df[(df["datetime"] >= start_ns) & (df["datetime"] < end_ns)]

        # 解析数据
        bars: list[BarData] = []
        # itertuples 静态类型是 tuple，列字段无法命名
        tp: Any
        for tp in df.itertuples():
            bar: BarData = BarData(
                symbol=req.symbol,
                exchange=req.exchange,
                interval=req.interval,
                datetime=datetime.fromtimestamp(_as_float(tp.datetime) / 1_000_000_000, tz=CHINA_TZ),
                open_price=_as_float(tp.open),
                high_price=_as_float(tp.high),
                low_price=_as_float(tp.low),
                close_price=_as_float(tp.close),
                volume=_as_float(tp.volume),
                open_interest=_as_float(tp.open_oi),
                gateway_name="TQ",
            )
            bars.append(bar)

        return bars


def _to_china_time(dt: datetime) -> datetime:
    """无时区的时间按北京时间处理（与tqsdk一致）"""
    return dt.astimezone(CHINA_TZ) if dt.tzinfo else dt.replace(tzinfo=CHINA_TZ)
