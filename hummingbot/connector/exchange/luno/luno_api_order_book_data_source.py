import asyncio
from collections import defaultdict
from decimal import Decimal
from typing import TYPE_CHECKING, Any, Dict, List, Optional

from hummingbot.connector.exchange.luno import luno_constants as CONSTANTS
from hummingbot.core.data_type.common import TradeType
from hummingbot.core.data_type.order_book_message import OrderBookMessage, OrderBookMessageType
from hummingbot.core.data_type.order_book_tracker_data_source import OrderBookTrackerDataSource
from hummingbot.core.data_type.user_stream_tracker import UserStreamTracker
from hummingbot.core.web_assistant.connections.data_types import WSJSONRequest
from hummingbot.core.web_assistant.web_assistants_factory import WebAssistantsFactory
from hummingbot.core.web_assistant.ws_assistant import WSAssistant
from hummingbot.logger import HummingbotLogger

if TYPE_CHECKING:
    from hummingbot.connector.exchange.luno.luno_exchange import LunoExchange


class LunoAPIOrderBookDataSource(OrderBookTrackerDataSource):

    _logger: Optional[HummingbotLogger] = None

    def __init__(self,
                 trading_pairs: List[str],
                 connector: 'LunoExchange',
                 api_factory: WebAssistantsFactory,
                 domain: str = CONSTANTS.DEFAULT_DOMAIN):
        super().__init__(trading_pairs)
        self._connector = connector
        self._api_factory = api_factory
        self._trading_pairs: List[str] = trading_pairs

        self._message_queue: Dict[str, asyncio.Queue] = defaultdict(asyncio.Queue)
        self._snapshot_events: Dict[str, asyncio.Event] = defaultdict(asyncio.Event)
        self._snapshots: Dict[str, Dict[str, Any]] = {}
        self._bids: Dict[str, Dict[str, Any]] = defaultdict(dict)
        self._asks: Dict[str, Dict[str, Any]] = defaultdict(dict)

    async def get_last_traded_prices(self,
                                     trading_pairs: List[str],
                                     domain: Optional[str] = None) -> Dict[str, float]:
        return await self._connector.get_last_traded_prices(trading_pairs=trading_pairs)

    async def _order_book_snapshot(self, trading_pair: str) -> OrderBookMessage:
        await self._snapshot_events[trading_pair].wait()
        snapshot = self._snapshots[trading_pair]
        self._snapshot_events[trading_pair].clear()

        bids = defaultdict(float)
        for order in snapshot["bids"]:
            bids[order["price"]] += float(order["volume"])
        asks = defaultdict(float)
        for order in snapshot["asks"]:
            asks[order["price"]] += float(order["volume"])

        return OrderBookMessage(
            OrderBookMessageType.SNAPSHOT,
            {
                "trading_pair": trading_pair,
                "update_id": snapshot["sequence"],
                "bids": [[price, volume] for price, volume in bids.items()],
                "asks": [[price, volume] for price, volume in asks.items()],
            },
            timestamp=snapshot["timestamp"] * 1e-3
        )

    async def listen_for_subscriptions(self):
        tasks = []
        for trading_pair in self._trading_pairs:
            task = asyncio.create_task(self._listen_for_pair_subscriptions(trading_pair))
            tasks.append(task)
        await asyncio.gather(*tasks)

    async def _listen_for_pair_subscriptions(self, trading_pair: str):
        ws = None
        while True:
            try:
                ws = await self._connected_websocket_assistant(trading_pair)
                await self._subscribe_channels(ws, [trading_pair])
                await self._process_websocket_messages(websocket_assistant=ws)
            except asyncio.CancelledError:
                raise
            except Exception:
                self.logger().error(
                    f"Unexpected error with WebSocket connection for {trading_pair}. Retrying in 30 seconds... "
                )
                await self._sleep(30.0)
            finally:
                if ws is not None:
                    await ws.disconnect()

    async def _connected_websocket_assistant(self, trading_pair: str) -> WSAssistant:
        symbol = await self._connector.exchange_symbol_associated_to_pair(trading_pair=trading_pair)
        ws_url = f"{CONSTANTS.WS_URL}/{symbol}"

        ws: WSAssistant = await self._api_factory.get_ws_assistant()
        await ws.connect(ws_url=ws_url, ping_timeout=CONSTANTS.PING_TIMEOUT)
        return ws

    async def _subscribe_channels(self, ws: WSAssistant, trading_pairs: List[str]):
        try:
            for trading_pair in trading_pairs:
                auth_payload = {
                    "api_key_id": self._connector.authenticator.api_key,
                    "api_key_secret": self._connector.authenticator.secret_key.get_secret_value(),
                }
                auth_request: WSJSONRequest = WSJSONRequest(payload=auth_payload)
                await ws.send(auth_request)

                self.logger().info(f"Subscribed to public order book and trade channels for {trading_pair}...")
        except asyncio.CancelledError:
            raise
        except Exception:
            self.logger().error("Unexpected error occurred subscribing to order book data streams.")
            raise

    def _channel_originating_message(self, event_message: Dict[str, Any]) -> str:
        if "sequence" in event_message and "bids" in event_message and "asks" in event_message:
            return "snapshot"
        elif "trade_updates" in event_message or "create_update" in event_message or "delete_update" in event_message:
            return self._diff_messages_queue_key
        return ""

    async def _process_websocket_messages(self, websocket_assistant: WSAssistant):
        url = websocket_assistant.ws_url
        symbol = url.split("/")[-1]
        trading_pair = await self._connector.trading_pair_associated_to_exchange_symbol(symbol)

        async for ws_response in websocket_assistant.iter_messages():
            data = ws_response.data
            if not data:  # Keep alive message
                continue

            if "type" in data and data["type"] in ["order_status", "order_fill", "balance_update"]:
                if self._connector._user_stream_tracker:
                    self._connector._user_stream_tracker.user_stream.put_nowait(data)
                continue

            channel: str = self._channel_originating_message(data)
            if channel == "snapshot":
                self._bids[trading_pair] = {o["id"]: {"price": o["price"], "volume": o["volume"]} for o in data["bids"]}
                self._asks[trading_pair] = {o["id"]: {"price": o["price"], "volume": o["volume"]} for o in data["asks"]}
                self._snapshots[trading_pair] = data
                self._snapshot_events[trading_pair].set()
            elif channel == self._diff_messages_queue_key:
                data["trading_pair"] = trading_pair
                diff_message = await self._create_diff_message(data)
                if diff_message:
                    self.order_book_diff_stream.put_nowait(diff_message)
                trade_messages = await self._create_trade_messages(data)
                for trade_message in trade_messages:
                    self.trade_stream.put_nowait(trade_message)

    async def _create_diff_message(self, raw_message: Dict[str, Any]) -> Optional[OrderBookMessage]:
        trading_pair = raw_message["trading_pair"]
        bids = []
        asks = []

        if raw_message.get("create_update"):
            update = raw_message["create_update"]
            price = update["price"]
            volume = update["volume"]
            order_id = update["order_id"]
            if update["type"] == "BID":
                self._bids[trading_pair][order_id] = {"price": price, "volume": volume}
                bids.append([price, volume])
            else:
                self._asks[trading_pair][order_id] = {"price": price, "volume": volume}
                asks.append([price, volume])

        if raw_message.get("delete_update"):
            update = raw_message["delete_update"]
            order_id = update["order_id"]
            if order_id in self._bids[trading_pair]:
                order = self._bids[trading_pair].pop(order_id)
                bids.append([order["price"], "0"])
            elif order_id in self._asks[trading_pair]:
                order = self._asks[trading_pair].pop(order_id)
                asks.append([order["price"], "0"])

        if raw_message.get("trade_updates"):
            for update in raw_message["trade_updates"]:
                maker_order_id = update["maker_order_id"]
                trade_volume = Decimal(update["base"])
                if maker_order_id in self._bids[trading_pair]:
                    order = self._bids[trading_pair][maker_order_id]
                    new_volume = Decimal(order["volume"]) - trade_volume
                    order["volume"] = str(new_volume)
                    bids.append([order["price"], str(new_volume)])
                    if new_volume <= 0:
                        self._bids[trading_pair].pop(maker_order_id)
                elif maker_order_id in self._asks[trading_pair]:
                    order = self._asks[trading_pair][maker_order_id]
                    new_volume = Decimal(order["volume"]) - trade_volume
                    order["volume"] = str(new_volume)
                    asks.append([order["price"], str(new_volume)])
                    if new_volume <= 0:
                        self._asks[trading_pair].pop(maker_order_id)

        if not bids and not asks:
            return None

        return OrderBookMessage(
            OrderBookMessageType.DIFF,
            {
                "trading_pair": trading_pair,
                "update_id": raw_message["sequence"],
                "bids": bids,
                "asks": asks,
            },
            timestamp=raw_message["timestamp"] * 1e-3,
        )

    async def _create_trade_messages(self, raw_message: Dict[str, Any]) -> List[OrderBookMessage]:
        messages = []
        if raw_message.get("trade_updates"):
            trading_pair = raw_message["trading_pair"]
            for update in raw_message["trade_updates"]:
                maker_order_id = update["maker_order_id"]
                if maker_order_id in self._bids[trading_pair]:
                    trade_type = float(TradeType.SELL.value)
                elif maker_order_id in self._asks[trading_pair]:
                    trade_type = float(TradeType.BUY.value)
                else:
                    self.logger().warning(f"Maker order {maker_order_id} not found in order book for {trading_pair}. Skipping trade.")
                    continue

                price = Decimal(update["counter"]) / Decimal(update["base"])

                message_content = {
                    "trading_pair": trading_pair,
                    "trade_type": trade_type,
                    "trade_id": update["taker_order_id"],
                    "update_id": raw_message["timestamp"],
                    "price": str(price),
                    "amount": update["base"],
                }
                trade_message = OrderBookMessage(
                    message_type=OrderBookMessageType.TRADE,
                    content=message_content,
                    timestamp=raw_message["timestamp"] * 1e-3,
                )
                messages.append(trade_message)
        return messages
