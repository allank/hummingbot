import asyncio
from decimal import Decimal
from typing import TYPE_CHECKING, Any, Dict, List, Optional, Tuple

from bidict import bidict

from hummingbot.connector.constants import s_decimal_NaN
from hummingbot.connector.exchange.luno import luno_constants as CONSTANTS, luno_web_utils as web_utils
from hummingbot.connector.exchange.luno.luno_api_order_book_data_source import LunoAPIOrderBookDataSource
from hummingbot.connector.exchange.luno.luno_auth import LunoAuth
from hummingbot.connector.exchange_py_base import ExchangePyBase
from hummingbot.connector.trading_rule import TradingRule
from hummingbot.connector.utils import combine_to_hb_trading_pair
from hummingbot.core.data_type.common import OrderType, TradeType
from hummingbot.core.data_type.in_flight_order import InFlightOrder, OrderState, OrderUpdate, TradeUpdate
from hummingbot.core.data_type.order_book_tracker_data_source import OrderBookTrackerDataSource
from hummingbot.core.data_type.trade_fee import AddedToCostTradeFee, TokenAmount, TradeFeeBase
from hummingbot.core.data_type.user_stream_tracker_data_source import UserStreamTrackerDataSource
from hummingbot.core.web_assistant.connections.data_types import RESTMethod
from hummingbot.core.web_assistant.web_assistants_factory import WebAssistantsFactory
from hummingbot.core.web_assistant.ws_assistant import WSAssistant

if TYPE_CHECKING:
    from hummingbot.client.config.config_helpers import ClientConfigAdapter


class LunoDummyUserStreamDataSource(UserStreamTrackerDataSource):
    async def _connected_websocket_assistant(self) -> WSAssistant:
        pass

    async def _subscribe_channels(self, websocket_assistant: WSAssistant):
        pass

    async def _process_event_message(self, event_message: Dict[str, Any], queue: asyncio.Queue):
        pass


class LunoExchange(ExchangePyBase):
    DEFAULT_DOMAIN = ""

    web_utils = web_utils

    def __init__(self,
                 client_config_map: "ClientConfigAdapter",
                 luno_api_key: str,
                 luno_secret_key: str,
                 trading_pairs: Optional[List[str]] = None,
                 trading_required: bool = True,
                 domain: str = DEFAULT_DOMAIN):
        self._luno_api_key = luno_api_key
        self._luno_secret_key = luno_secret_key
        self._domain = domain
        self._trading_required = trading_required
        self._trading_pairs = trading_pairs
        self._account_id_to_asset: Dict[str, str] = {}

        super().__init__(client_config_map)

    @property
    def authenticator(self):
        return LunoAuth(
            api_key=self._luno_api_key,
            secret_key=self._luno_secret_key)

    @property
    def name(self) -> str:
        return "luno"

    @property
    def rate_limits_rules(self):
        return CONSTANTS.RATE_LIMITS

    @property
    def domain(self):
        return self._domain

    @property
    def client_order_id_max_length(self):
        return 255

    @property
    def client_order_id_prefix(self):
        return CONSTANTS.HBOT_ORDER_ID

    @property
    def trading_rules_request_path(self):
        return CONSTANTS.MARKETS_URL

    @property
    def trading_pairs_request_path(self):
        return CONSTANTS.MARKETS_URL

    @property
    def check_network_request_path(self):
        return CONSTANTS.TICKER_URL

    @property
    def trading_pairs(self):
        return self._trading_pairs

    @property
    def is_cancel_request_in_exchange_synchronous(self) -> bool:
        return True

    @property
    def is_trading_required(self) -> bool:
        return self._trading_required

    def supported_order_types(self):
        return [OrderType.LIMIT, OrderType.MARKET, OrderType.LIMIT_MAKER]

    def _is_request_exception_related_to_time_synchronizer(self, request_exception: Exception):
        return False

    def _is_order_not_found_during_status_update_error(self, status_update_exception: Exception) -> bool:
        return "ErrOrderNotFound" in str(status_update_exception)

    def _is_order_not_found_during_cancelation_error(self, cancelation_exception: Exception) -> bool:
        return "ErrCannotStopUnknownOrNonPendingOrder" in str(cancelation_exception)

    def _create_web_assistants_factory(self) -> WebAssistantsFactory:
        return web_utils.build_api_factory(
            throttler=self._throttler,
            time_synchronizer=self._time_synchronizer,
            auth=self._auth)

    def _create_order_book_data_source(self) -> OrderBookTrackerDataSource:
        return LunoAPIOrderBookDataSource(
            trading_pairs=self._trading_pairs,
            connector=self,
            api_factory=self._web_assistants_factory,
            domain=self.domain,
        )

    def _create_user_stream_data_source(self) -> UserStreamTrackerDataSource:
        return LunoDummyUserStreamDataSource()

    def _initialize_trading_pair_symbols_from_exchange_info(self, exchange_info: Dict[str, Any]):
        mapping = bidict()
        for market in exchange_info["markets"]:
            if web_utils.is_exchange_information_valid(market):
                mapping[market["market_id"]] = combine_to_hb_trading_pair(
                    base=market["base_currency"],
                    quote=market["counter_currency"]
                )
        self._set_trading_pair_symbol_map(mapping)

    async def _make_trading_rules_request(self) -> Dict[str, Any]:
        url = web_utils.exchange_rest_url(self.trading_rules_request_path)
        return await self._api_request(
            method=RESTMethod.GET,
            path_url=self.trading_rules_request_path,
            overwrite_url=url,
            throttler_limit_id=self.trading_rules_request_path)

    async def _format_trading_rules(self, raw_trading_pair_info: Dict[str, Any]) -> List[TradingRule]:
        result = []
        for rule in raw_trading_pair_info["markets"]:
            try:
                if not web_utils.is_exchange_information_valid(rule):
                    continue

                trading_pair = await self.trading_pair_associated_to_exchange_symbol(symbol=rule["market_id"])

                min_price_inc = Decimal(f"1e-{rule['price_scale']}")
                min_amount_inc = Decimal(f"1e-{rule['volume_scale']}")
                min_amount = Decimal(str(rule["min_volume"]))
                min_notional = Decimal(str(rule["min_price"])) * min_amount

                result.append(
                    TradingRule(
                        trading_pair,
                        min_order_size=min_amount,
                        min_price_increment=min_price_inc,
                        min_base_amount_increment=min_amount_inc,
                        min_notional_size=min_notional,
                    )
                )
            except Exception:
                self.logger().error(
                    f"Error parsing the trading pair rule {rule}. Skipping.", exc_info=True)
        return result

    async def _get_last_traded_price(self, trading_pair: str) -> float:
        params = {
            "pair": await self.exchange_symbol_associated_to_pair(trading_pair=trading_pair)
        }

        resp_json = await self._api_request(
            method=RESTMethod.GET,
            path_url=CONSTANTS.TICKER_URL,
            params=params
        )

        return float(resp_json["last_trade"])

    def _get_fee(self,
                 base_currency: str,
                 quote_currency: str,
                 order_type: OrderType,
                 order_side: TradeType,
                 amount: Decimal,
                 price: Decimal = s_decimal_NaN,
                 is_maker: Optional[bool] = None) -> AddedToCostTradeFee:
        is_maker = order_type is OrderType.LIMIT_MAKER
        return AddedToCostTradeFee(percent=self.estimate_fee_pct(is_maker))

    async def _place_order(self,
                           order_id: str,
                           trading_pair: str,
                           amount: Decimal,
                           trade_type: TradeType,
                           order_type: OrderType,
                           price: Decimal,
                           **kwargs) -> Tuple[str, float]:
        symbol = await self.exchange_symbol_associated_to_pair(trading_pair=trading_pair)
        data = {
            "pair": symbol,
            "client_order_id": order_id,
        }
        endpoint = ""

        if order_type.is_limit_type():
            endpoint = CONSTANTS.POST_ORDER_URL
            data.update({
                "type": "BID" if trade_type == TradeType.BUY else "ASK",
                "volume": f"{amount:f}",
                "price": f"{price:f}",
            })
            if order_type is OrderType.LIMIT_MAKER:
                data["post_only"] = True
        elif order_type is OrderType.MARKET:
            endpoint = CONSTANTS.MARKET_ORDER_URL
            data["type"] = trade_type.name.upper()
            if trade_type == TradeType.BUY:
                if price.is_nan():
                    last_price = await self._get_last_traded_price(trading_pair)
                    price = Decimal(str(last_price))
                data["counter_volume"] = f"{amount * price:f}"
            else:
                data["base_volume"] = f"{amount:f}"

        order_result = await self._api_request(
            method=RESTMethod.POST,
            path_url=endpoint,
            data=data,
            is_auth_required=True,
        )

        exchange_order_id = str(order_result["order_id"])
        return exchange_order_id, self.current_timestamp

    async def _place_cancel(self, order_id: str, tracked_order: InFlightOrder):
        exchange_order_id = await tracked_order.get_exchange_order_id()
        data = {"order_id": exchange_order_id}
        resp = await self._api_request(
            method=RESTMethod.POST,
            path_url=CONSTANTS.CANCEL_ORDER_URL,
            data=data,
            is_auth_required=True,
        )
        return resp.get("success", False)

    async def _update_trading_fees(self):
        """
        Update fees information from the exchange
        """
        self._trading_fees = {}
        for pair in self._trading_pairs:
            symbol = await self.exchange_symbol_associated_to_pair(trading_pair=pair)
            params = {"pair": symbol}
            fee_info = await self._api_get(path_url="/fee_info", params=params, is_auth_required=True)
            maker_fee = Decimal(fee_info["maker_fee"]) / Decimal("100")
            taker_fee = Decimal(fee_info["taker_fee"]) / Decimal("100")
            self._trading_fees[pair] = TradeFeeSchema(
                maker_percent_fee_decimal=maker_fee,
                taker_percent_fee_decimal=taker_fee,
            )

    async def _update_balances(self):
        """
        Calls REST API to update total and available balances.
        """
        account_info = await self._api_get(
            path_url=CONSTANTS.BALANCE_URL,
            is_auth_required=True,
        )
        self._process_balance_message(account_info)

    def _process_balance_message(self, balance_update: Dict[str, Any]):
        self._account_id_to_asset.update({a["account_id"]: a["asset"] for a in balance_update["balance"]})
        local_asset_names = set(self._account_balances.keys())
        remote_asset_names = set()
        for account in balance_update["balance"]:
            asset_name = account["asset"]
            total_balance = Decimal(account["balance"])
            reserved_balance = Decimal(account["reserved"])
            available_balance = total_balance - reserved_balance
            self._account_balances[asset_name] = total_balance
            self._account_available_balances[asset_name] = available_balance
            remote_asset_names.add(asset_name)

        asset_names_to_remove = local_asset_names.difference(remote_asset_names)
        for asset_name in asset_names_to_remove:
            del self._account_available_balances[asset_name]
            del self._account_balances[asset_name]

    async def _request_order_status(self, tracked_order: InFlightOrder) -> OrderUpdate:
        try:
            exchange_order_id = await tracked_order.get_exchange_order_id()
            params = {"id": exchange_order_id}
            updated_order_data = await self._api_get(
                path_url=CONSTANTS.GET_ORDER_URL,
                params=params,
                is_auth_required=True,
            )

            order_update = self._create_order_update_with_order_status_data(
                order_status=updated_order_data,
                order=tracked_order)
        except asyncio.TimeoutError:
            raise IOError(f"Skipped order status update for {tracked_order.client_order_id}"
                          f" - waiting for exchange order id.")

        return order_update

    def _normalise_order_message_state(self, order_msg: Dict[str, Any]) -> OrderState:
        status = order_msg.get("status")
        limit_volume = Decimal(order_msg.get("limit_volume", "0"))
        base_filled = Decimal(order_msg.get("base", "0"))

        if status in ["AWAITING", "PENDING"]:
            if base_filled > 0:
                return OrderState.PARTIALLY_FILLED
            else:
                return OrderState.OPEN
        elif status == "COMPLETE":
            if base_filled == limit_volume:
                return OrderState.FILLED
            else:
                return OrderState.CANCELED
        else:
            return OrderState.FAILED

    def _create_order_update_with_order_status_data(self, order_status: Dict[str, Any], order: InFlightOrder) -> OrderUpdate:
        state = self._normalise_order_message_state(order_status)
        order_update = OrderUpdate(
            trading_pair=order.trading_pair,
            update_timestamp=int(order_status.get("completed_timestamp") or order_status.get("creation_timestamp")),
            new_state=state,
            client_order_id=order.client_order_id,
            exchange_order_id=str(order_status["order_id"]),
        )
        return order_update

    async def _all_trade_updates_for_order(self, order: InFlightOrder) -> List[TradeUpdate]:
        # Luno does not provide a way to get all trades for a specific order via REST.
        # We will rely on the user stream for trade updates.
        return []

    async def _user_stream_event_listener(self):
        """
        Listens to messages from _user_stream_tracker.user_stream queue.
        """
        async for event_message in self._iter_user_event_queue():
            try:
                message_type = event_message.get("type")
                if not message_type:
                    continue
                if "order_status_update" in event_message:
                    self._process_order_message(event_message["order_status_update"])
                elif "order_fill_update" in event_message:
                    self._process_trade_message(event_message["order_fill_update"])
                elif "balance_update" in event_message:
                    self._process_balance_message_ws(event_message)
            except asyncio.CancelledError:
                raise
            except Exception:
                self.logger().error(
                    "Unexpected error in user stream listener loop.", exc_info=True)
                await self._sleep(5.0)

    def _process_order_message(self, order_msg: Dict[str, Any]):
        client_order_id = order_msg.get("client_order_id")
        if not client_order_id:
            return

        tracked_order = self._order_tracker.all_updatable_orders.get(client_order_id)
        if not tracked_order:
            return

        state = OrderState.OPEN
        if order_msg["status"] == "COMPLETE":
            state = OrderState.CANCELED

        order_update = OrderUpdate(
            trading_pair=tracked_order.trading_pair,
            update_timestamp=self.current_timestamp,
            new_state=state,
            client_order_id=client_order_id,
            exchange_order_id=order_msg["order_id"],
        )
        self._order_tracker.process_order_update(order_update)

    def _process_trade_message(self, trade: Dict[str, Any]):
        client_order_id = trade.get("client_order_id")
        if not client_order_id:
            return

        tracked_order = self._order_tracker.all_fillable_orders.get(client_order_id)
        if not tracked_order:
            return

        fee = AddedToCostTradeFee(
            flat_fees=[
                TokenAmount(amount=Decimal(trade["base_fee_delta"]), token=tracked_order.base_asset),
                TokenAmount(amount=Decimal(trade["counter_fee_delta"]), token=tracked_order.quote_asset),
            ]
        )

        trade_update = TradeUpdate(
            trade_id=str(self.current_timestamp),
            client_order_id=client_order_id,
            exchange_order_id=trade["order_id"],
            trading_pair=tracked_order.trading_pair,
            fee=fee,
            fill_base_amount=Decimal(trade["base_delta"]),
            fill_quote_amount=Decimal(trade["counter_delta"]),
            fill_price=Decimal(trade["counter_delta"]) / Decimal(trade["base_delta"]),
            fill_timestamp=self.current_timestamp,
        )
        self._order_tracker.process_trade_update(trade_update)

    def _process_balance_message_ws(self, balance_update: Dict[str, Any]):
        if not self._account_id_to_asset:
            return

        account_id = balance_update["account_id"]
        asset_name = self._account_id_to_asset.get(account_id)
        if not asset_name:
            return

        self._account_balances[asset_name] = Decimal(balance_update["balance"])
        self._account_available_balances[asset_name] = Decimal(balance_update["available"])
