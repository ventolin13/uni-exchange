# uni-exchange

## Предыстория: зачем нужен единый доступ к биржам

У каждой биржи свой API: отличаются названия инструментов и полей, форматы идентификаторов, допустимые типы заявок, шаг цены и количества. Если стратегия формирует запросы к каждой бирже напрямую, при подключении новой площадки приходится заново писать отправку заявок и обработку ответов.

В `uni-exchange` стратегия формирует заявку в унифицированном формате и указывает биржу. Система выбирает адаптер этой площадки, а адаптер переводит заявку в формат её API и отправляет запрос. Тот же принцип применяется к отмене и обработке входящих событий. Для новой CEX или DEX с книгой заявок подключается свой адаптер; общий формат команд, обработка исполнений и сверка состояния остаются прежними.

Унификация касается формата данных. Направление, инструмент, тип заявки и условия исполнения сохраняют свой торговый смысл. Адаптер проверяет, поддерживает ли площадка заданные параметры. Если нет, он отклоняет заявку, не подменяя её тип или условия.

### Что передаёт стратегия

| Поле | Выставление | Отмена |
|---|---|---|
| Название биржи — `exchange` | Да | Да |
| Клиентский ID заявки — `client_order_id` | Задаёт инициатор до отправки | ID отменяемой заявки; если он неизвестен, используется `venue_order_id` |
| Действие — `action` | `place` | `cancel` |
| Направление — `side` | `buy` или `sell` | Не требуется |
| Лимитная цена — `price` | В USD для `limit`; для `market` в запросе не задаётся | Не требуется |
| Количество — `quantity` | В единицах инструмента | Не передаётся: отмена запрашивается для оставшегося объёма заявки |
| Тип — `order_type` | `limit` или `market` | Не требуется |
| Срок действия — `time_in_force` | `gtc`, `ioc` или `fok`, если поддерживается | Не требуется |

`client_id` выбирает торговый аккаунт, `symbol` — инструмент. В отличие от `client_order_id`, идентификатор `cancel_id` относится к самой команде отмены и позволяет распознать её повтор.

### Как узнаём, что произошло

1. **Через REST/RPC** адаптер отправляет команды и получает ответ площадки. Подтверждение приёма заявки ещё не означает, что она исполнилась.
2. **Через приватный WebSocket** адаптер получает обновления заявок, отдельные сделки и изменения позиции, затем преобразует их в общие типы событий.
3. **REST страхует поток**: даёт начальный снимок, сверяет спорные состояния и восстанавливает пропущенные исполнения после переподключения. Если потока нет, работает периодический опрос.

В Telebot этот подход уже разделён между `IExchangeRestPrivate` и `IExchangeWssPrivate`. Ниже — контракты для реализации на Python. Публичный стакан, рыночные котировки и расчёт цены заявки не входят в этот интерфейс.

## 1. Что нужно реализовать

| Интерфейс | Кто реализует | Ответственность |
|---|---|---|
| `ExchangeRequestClient` | REST-клиент CEX или REST/RPC-клиент DEX | Выставление, отмена, инструменты, чтение заявок, истории исполнений и позиций |
| `AccountStream` | Приватный WebSocket-клиент или подписка на события DEX | Подключение, чтение нормализованных событий аккаунта и закрытие подписки |
| `TradingService` | Общий слой | Вход для стратегии: отправка, отмена и чтение сохранённого состояния |
| `AccountSync` | Общий слой | Начальный снимок, события, сверка после сбоя, периодический опрос |
| `TradingStore` | Общий слой хранения | Идемпотентность команд, дедупликация исполнений, заявки и позиции |

- **На каждую площадку:** `ExchangeRequestClient` и, при наличии приватной подписки, `AccountStream`. Эти клиенты выполняют роль адаптера; оба привязаны к одному `(exchange, client_id)`.
- **Один раз на проект:** `TradingService`, `AccountSync` и `TradingStore`.
- Интерфейсы описаны через `Protocol`: существующий клиент можно передать напрямую, если его методы соответствуют контракту. Вызовы синхронные; сетевые операции и чтение потока имеют конечные таймауты.

## 2. Общие типы

```python
from dataclasses import dataclass
from datetime import datetime
from decimal import Decimal
from typing import Literal, Protocol
from uuid import UUID

Side = Literal["buy", "sell"]
OrderType = Literal["limit", "market"]
TimeInForce = Literal["gtc", "ioc", "fok"]
PositionLeg = Literal["net", "long", "short"]
ExposureKind = Literal["positions", "balances"]
OrderStatus = Literal[
    "open", "partially_filled", "filled", "canceled", "rejected", "expired"
]
CommandOutcome = Literal["accepted", "rejected", "unknown"]
DataStatus = Literal["unavailable", "stale", "fresh"]


@dataclass(frozen=True, slots=True)
class Account:
    exchange: str
    client_id: str  # Selects the trading account, not an order.


@dataclass(frozen=True, slots=True)
class Capabilities:
    market_orders: bool
    time_in_force: frozenset[TimeInForce]
    post_only: bool
    reduce_only: bool
    hedge_mode: bool
    lookup_by_client_order_id: bool
    idempotent_place: bool
    exposure_kind: ExposureKind


@dataclass(frozen=True, slots=True)
class Instrument:
    symbol: str
    venue_symbol: str
    quantity_unit: Literal["base_asset", "contracts"]
    price_tick: Decimal  # USD per unit of the base asset.
    quantity_step: Decimal
    min_quantity: Decimal
    min_notional_usd: Decimal | None


@dataclass(frozen=True, slots=True)
class NewOrder:
    account: Account
    symbol: str
    side: Side
    quantity: Decimal
    client_order_id: UUID  # The caller assigns this ID before sending.
    created_at: datetime
    price: Decimal | None
    order_type: OrderType = "limit"
    time_in_force: TimeInForce | None = None
    position_leg: PositionLeg = "net"
    post_only: bool = False
    reduce_only: bool = False
    action: Literal["place"] = "place"


@dataclass(frozen=True, slots=True)
class OrderRef:
    account: Account
    symbol: str
    # At least one order identifier must be known.
    client_order_id: UUID | None
    venue_order_id: str | None


@dataclass(frozen=True, slots=True)
class CancelOrder:
    order: OrderRef
    cancel_id: UUID  # Deduplicates the cancel command, not the order.
    created_at: datetime
    action: Literal["cancel"] = "cancel"


OrderCommand = NewOrder | CancelOrder


@dataclass(frozen=True, slots=True)
class CommandResult:
    order: OrderRef
    outcome: CommandOutcome
    reason: str | None


@dataclass(frozen=True, slots=True)
class Order:
    ref: OrderRef
    side: Side
    order_type: OrderType
    price: Decimal | None
    quantity: Decimal
    filled_quantity: Decimal  # Cumulative quantity filled on this order.
    status: OrderStatus
    observed_at: datetime
    source_version: int | None = None


@dataclass(frozen=True, slots=True)
class Fill:
    order: OrderRef
    execution_id: str  # Stable across the private stream and fill history.
    side: Side
    price: Decimal
    quantity: Decimal
    executed_at: datetime
    fee: Decimal | None
    fee_asset: str | None


@dataclass(frozen=True, slots=True)
class Position:
    symbol: str
    leg: PositionLeg
    signed_quantity: Decimal
    average_entry_price: Decimal | None


@dataclass(frozen=True, slots=True)
class AssetBalance:
    asset: str
    total: Decimal
    available: Decimal | None


@dataclass(frozen=True, slots=True)
class PositionSnapshot:
    account: Account
    observed_at: datetime
    positions: tuple[Position, ...]
    source_version: int | None = None


@dataclass(frozen=True, slots=True)
class BalanceSnapshot:
    account: Account
    observed_at: datetime
    balances: tuple[AssetBalance, ...]
    source_version: int | None = None


ExposureSnapshot = PositionSnapshot | BalanceSnapshot


@dataclass(frozen=True, slots=True)
class ExposureView:
    status: DataStatus
    snapshot: ExposureSnapshot | None


@dataclass(frozen=True, slots=True)
class FillPage:
    fills: tuple[Fill, ...]
    next_cursor: str | None


@dataclass(frozen=True, slots=True)
class OrderChanged:
    order: OrderRef
    snapshot: Order | None = None  # None if the event only signals a change.


@dataclass(frozen=True, slots=True)
class ExposureChanged:
    account: Account
    snapshot: ExposureSnapshot | None = None  # Only full account snapshots.


AccountEvent = OrderChanged | ExposureChanged | Fill
ErrorCode = Literal[
    "unsupported", "not_found", "conflict", "auth", "rate_limited",
    "unavailable", "stream_gap", "history_gap",
]


class TradingError(Exception):
    code: ErrorCode
    retry_after_s: float | None
```

### Идентификаторы

- `client_order_id` известен до отправки. `venue_order_id` появляется, когда биржа вернула действительный ID. Храним соответствие между ними, включая ID, фактически переданный площадке, если его пришлось преобразовать.
- `OrderRef` требует хотя бы один из этих ID. Если переданы оба, они должны указывать на одну заявку. У заявок, выставленных вне системы, внутреннего ID может не быть.
- `execution_id` относится к отдельной сделке. У одной заявки может быть несколько исполнений.

### Единицы и проверка заявки

- `symbol` — единое имя инструмента, `venue_symbol` — имя в API площадки. `price`, `price_tick` и `average_entry_price` считаются в USD на единицу базового актива; отдельное поле валюты цены не передаётся.
- `quantity`, `filled_quantity` и `signed_quantity` выражены в `quantity_unit`: единицах базового актива или контрактах. Для контрактов проверка `min_notional_usd` учитывает спецификацию инструмента; `price × quantity` не всегда равно номиналу. `min_notional_usd=None` означает, что минимум неизвестен, а не что его нет.
- Цена и количество — положительные конечные `Decimal`; `filled_quantity` может быть нулём. Клиент проверяет шаги и минимумы до отправки и явно отклоняет неподдерживаемые значения, вместо того чтобы молча округлять их.
- Для `limit` обязательна цена; при отсутствии `time_in_force` по умолчанию используется `gtc`, если площадка его поддерживает. `ioc` исполняет доступную часть сразу и отменяет остаток, `fok` требует немедленного исполнения всего объёма. Для `market` цена и `time_in_force` должны быть `None`. `post_only` допустим только для лимитной заявки.
- `signed_quantity > 0` означает лонг, `< 0` — шорт. Ключ позиции — `(account, symbol, leg)`; в режиме хеджирования длинная и короткая ноги учитываются отдельно. Для спота возвращаются остатки по `asset`, из которых нельзя вывести среднюю цену входа по паре. `fee` и `fee_asset` передаются вместе или оба отсутствуют.

### Время и версии

- `observed_at` — время наблюдения состояния, `executed_at` — время исполнения на площадке. Даты в UTC; при передаче по сети даты сериализуются в RFC 3339, `Decimal` — строками.
- `source_version` заполняется только при наличии версии от площадки, сопоставимой для той же заявки или снимка аккаунта. Локальное время получения не используется для определения порядка биржевых обновлений.
- Версия формата — `1`; обратно совместимые изменения добавляют только необязательные поля.

## 3. REST/RPC и WebSocket: отдельные контракты

### Приватные подписки

Подписываемся на события **своего торгового аккаунта**. Названия ниже описывают смысл потоков: на площадке они могут называться иначе или приходить по одному общему каналу.

| Поток | Что получаем | Во что преобразуем |
|---|---|---|
| **Заявки** | Принятие заявки, обновление её статуса, частичное или полное исполнение, отмена, истечение, отказ. Нужны ID заявки, инструмент, статус, исходное и накопленное исполненное количество. | `OrderChanged`: полный `Order`, если данных достаточно, или уведомление для сверки через REST. |
| **Исполнения (сделки аккаунта)** | Каждая отдельная сделка: ID исполнения, ID заявки, инструмент, направление, цена, объём, время и комиссия, если она доступна. | `Fill`: одна запись на исполнение. Накопленный объём из потока заявок не заменяет историю сделок. |
| **Позиции** | Для деривативов: открытие, изменение или закрытие позиции. Нужны инструмент, сторона позиции при хеджировании, размер и средняя цена входа, если она доступна. | `ExposureChanged`: полный снимок позиций или уведомление для запроса полного снимка. |
| **Балансы** | Для спота, а также для деривативов, если отслеживаются средства аккаунта: актив, общий и доступный остаток. | `ExposureChanged`: полный снимок балансов или уведомление для сверки. |

После подключения восстанавливаем все поддерживаемые приватные подписки. Если площадка не даёт один из потоков, соответствующие данные опрашиваем через REST. Публичные сделки и стакан в этот набор не входят: они не показывают, что исполнилась наша заявка.

### Интерфейсы на Python

```python
class AccountStream(Protocol):
    @property
    def account(self) -> Account: ...

    # Return only after the private subscription is ready.
    def connect(self, *, timeout_s: float) -> None: ...

    # Return None on an idle timeout; raise on disconnect or a detected gap.
    def read(self, *, timeout_s: float) -> AccountEvent | None: ...

    # Close only the stream. The same instance can reconnect.
    def close(self) -> None: ...


class ExchangeRequestClient(Protocol):
    # Bind this client to a single trading account.
    @property
    def account(self) -> Account: ...

    def capabilities(self, symbol: str) -> Capabilities: ...
    def get_instrument(self, symbol: str) -> Instrument: ...

    # Return the command outcome, not the final order status.
    def place_order(self, request: NewOrder) -> CommandResult: ...
    def cancel_order(self, request: CancelOrder) -> CommandResult: ...

    # get_order can read closed orders; list_open_orders returns live orders only.
    def get_order(self, ref: OrderRef) -> Order | None: ...
    def list_open_orders(self) -> tuple[Order, ...]: ...

    # Paginate fill history for recovery after a stream gap.
    def list_fills(
        self, *, since: datetime, until: datetime, cursor: str | None = None
    ) -> FillPage: ...

    # Return a complete snapshot of positions or asset balances.
    def get_exposure(self) -> ExposureSnapshot: ...

    def close(self) -> None: ...
```

| Метод | Обязательное поведение |
|---|---|
| `capabilities`, `get_instrument` | Указать поддерживаемые типы и флаги, сопоставить инструмент, вернуть шаги и минимумы. `idempotent_place=True` только при гарантии площадки для повторной отправки с тем же ключом в её области действия и сроке хранения. |
| `place_order` | Преобразовать запрос в формат площадки и вернуть исход команды: `accepted`, `rejected` или `unknown`. Передать все известные ID в `CommandResult.order`. |
| `cancel_order` | Отменить заявку по `OrderRef`. Статус `canceled` устанавливается по состоянию заявки: до подтверждения отмены могут прийти исполнения. |
| `get_order` | Читать в том числе закрытые заявки. `None` означает, что биржа не нашла заявку по поддерживаемому ID. Неподдерживаемый поиск и сбой связи — ошибки. |
| `list_open_orders` | Вернуть полный список активных заявок аккаунта, включая частично исполненные. Если заявка исчезла из списка, её итог проверяется через `get_order`. |
| `list_fills` | Вернуть страницу исполнений за `[since, until)` в UTC. Границы окна неизменны между страницами. `next_cursor=None` означает конец выборки. |
| `get_exposure` | Вернуть полный снимок открытых позиций или остатков. Пустой успешный снимок означает их отсутствие; таймаут или неполный ответ — ошибка. |
| `AccountStream.connect` | Открыть соединение и приватную подписку. После переподключения догрузку истории выполняет `AccountSync` через REST/RPC. |
| `AccountStream.read` | Возвращать нормализованные обновления `OrderChanged`, `ExposureChanged` и отдельные исполнения `Fill`. `None` означает, что за `timeout_s` событий не было. |
| `close` | Повторный вызов безопасен. Каждый клиент закрывает только свои ресурсы; закрытие WebSocket не закрывает REST/RPC-клиент. |

- **Изоляция.** Несовпадение аккаунтов REST/RPC-клиента и потока — ошибка конфигурации. Учётные данные не входят в торговый запрос. Если приватной подписке нужен токен, полученный отдельным запросом, за это отвечает её клиент.
- **Ошибки чтения.** `TradingError.code` отличает, среди прочего, потерю связи, пропуск в потоке и недоступную историю. Для `rate_limited` `retry_after_s` содержит время ожидания в секундах, если площадка его сообщила. Пустой результат допустим только при успешном чтении.
- **Неоднозначная отправка.** `accepted` означает подтверждённый приём команды, `rejected` — явный отказ. Если запрос мог дойти, но ответ потерялся, возвращается `unknown`. Клиент не отправляет команду повторно сам.

## 4. Что реализуется один раз для всех площадок

```python
class TradingService(Protocol):
    # Submit either a place or a cancel command using its idempotency key.
    def submit(self, command: OrderCommand) -> CommandResult: ...

    # Read the last confirmed state saved by the account processor.
    def get_order(self, ref: OrderRef) -> Order | None: ...
    def list_open_orders(self, account: Account) -> tuple[Order, ...]: ...
    def list_fills(
        self, account: Account, *, since: datetime, until: datetime
    ) -> tuple[Fill, ...]: ...
    # Return the account snapshot together with its freshness status.
    def get_exposure(self, account: Account, *, max_age_s: float) -> ExposureView: ...


class AccountSync(Protocol):
    # Reconcile on startup, periodically, and after reconnecting.
    def reconcile(self, account: Account) -> None: ...

    # Apply a normalized event from the private stream.
    def handle_event(self, account: Account, event: AccountEvent) -> None: ...


@dataclass(frozen=True, slots=True)
class CommandClaim:
    acquired: bool
    result: CommandResult | None


class TradingStore(Protocol):
    # Claim the key atomically so only one caller owns the send.
    def claim_command(self, command: OrderCommand) -> CommandClaim: ...
    def save_command_result(
        self, command: OrderCommand, result: CommandResult
    ) -> None: ...
    def list_unresolved_commands(
        self, account: Account
    ) -> tuple[OrderCommand, ...]: ...
    def save_order(self, order: Order) -> None: ...
    def get_order(self, ref: OrderRef) -> Order | None: ...
    def list_open_orders(self, account: Account) -> tuple[Order, ...]: ...
    # Mark exposure stale atomically only when a new fill is inserted.
    def save_fill(self, fill: Fill) -> bool: ...
    def list_fills(
        self, account: Account, *, since: datetime, until: datetime
    ) -> tuple[Fill, ...]: ...
    # Advance only after every page in the time window has been persisted.
    def get_fill_checkpoint(self, account: Account) -> datetime | None: ...
    def advance_fill_checkpoint(self, account: Account, until: datetime) -> None: ...
    # Replace the entire account snapshot atomically.
    def save_exposure(self, snapshot: ExposureSnapshot) -> None: ...
    def mark_exposure_stale(self, account: Account) -> None: ...
    def get_exposure(self, account: Account) -> ExposureView: ...
```

### Пример: выставить лимитную заявку

Инициатор создаёт `client_order_id` и `created_at` до первого вызова и сохраняет их для сверки.

```python
result = trading.submit(
    NewOrder(
        account=Account(exchange="grvt", client_id="account-42"),
        symbol="ETH-PERP",
        action="place",
        side="buy",
        price=Decimal("1558.92"),
        quantity=Decimal("0.019"),
        order_type="limit",
        time_in_force="gtc",
        client_order_id=client_order_id,
        created_at=created_at,
    )
)
```

Для отмены тот же `submit` принимает `CancelOrder(action="cancel", order=result.order, cancel_id=cancel_id, created_at=cancel_created_at)`.

### Команды и статусы заявок

1. **До отправки.** `TradingService` проверяет доступ к аккаунту и атомарно резервирует команду в `TradingStore`. Ключ выставления — `(account, client_order_id)`, ключ отмены — `(account, cancel_id)`. Повтор той же команды сохраняет ключ и все исходные поля; другой запрос под тем же ключом — конфликт.
2. **При повторе или сбое.** `claim_command` даёт право отправки одному обработчику. Остальные получают сохранённый результат или признак, что ответ ещё неизвестен. Если процесс остановился между отправкой и записью результата, резерв остаётся. Сначала ищем заявку на площадке; повторяем отправку только при гарантии идемпотентности. Иначе оставляем `unknown` до сверки.
3. **После отправки.** `CommandResult` описывает исход команды, `Order.status` — состояние самой заявки. Даже после приёма отмены заявка может успеть исполниться.

| Наблюдаемый статус | Возможный переход |
|---|---|
| `open` | `partially_filled`, `filled`, `canceled`, `expired` |
| `partially_filled` | Новое исполнение с тем же статусом либо `filled`, `canceled`, `expired` |
| `filled`, `canceled`, `expired`, `rejected` | Терминальный статус. `rejected` — явный отказ до открытия. |

Первое полученное обновление может уже быть терминальным. Запоздалое событие не возвращает заявку в более ранний статус; противоречие проверяется через REST. `filled_quantity` не уменьшается и может быть ненулевым даже у отменённой заявки. Обновление `Order` не создаёт синтетические сделки: `Fill` приходят из потока или истории исполнений.

### Обработка WebSocket и сверка через REST

1. **Старт.** Открываем приватную подписку и временно буферизуем события. Через REST/RPC получаем открытые заявки, исполнения и снимок аккаунта. Затем обрабатываем буфер. Состояние одного аккаунта записывает один обработчик, чтобы снимок и события не перезаписывали друг друга параллельно.
2. **Рабочий поток.** `Fill` записывается сразу. `OrderChanged` и `ExposureChanged` могут содержать полный снимок либо только уведомление. Полный снимок применяется напрямую, если его версия сопоставима и новее сохранённой. При отсутствии снимка или сопоставимой версии перечитываем затронутую заявку либо позицию через REST/RPC. Совпадающие уведомления можно объединять в один запрос.
3. **Обрыв.** Помечаем снимок аккаунта как `stale`; REST/RPC продолжает обслуживать команды и опрос. После восстановления подписки сверяем открытые и неопределённые заявки, дочитываем историю с последней сохранённой границы с перекрытием и обновляем снимок. При `history_gap` не продвигаем границу за пропуск и явно сообщаем о неполной истории.
4. **Площадки без потока.** Выполняем ту же сверку периодически через REST/RPC.

### Как считаем исполнения и отслеживаем позицию

- `save_fill` вставляет сделку по ключу `(account, symbol, execution_id)`. Только новая сделка возвращает `True` и помечает предыдущий снимок аккаунта устаревшим. Если под тем же ключом площадка прислала другую цену, сторону или количество, нужна сверка.
- Позиция и остатки берутся из полного снимка площадки, включая операции вне стратегии. После `Fill` освежаем снимок из подтверждённого обновления потока или через `get_exposure`. Объём сделки повторно к снимку не прибавляем. Если известно, что снимок старше уже принятого исполнения, сохраняем `stale` до сверки.
- `get_exposure` с `max_age_s` возвращает `fresh` для достаточно свежего подтверждённого снимка, `stale` при обрыве, сбое обновления или превышении возраста, `unavailable` до первого снимка. Устаревший снимок сохраняет последние известные числа.

**Пример.** Покупка `0.019 ETH` исполнена частями `0.010` и `0.009 ETH`. В истории две записи `Fill`, у заявки `filled_quantity=0.019`, статус — `filled`. Если после переподключения REST вернёт эти же сделки, повторных записей и двойного изменения позиции не будет.

## 5. DEX и Hyperledger

- **DEX с книгой заявок** использует те же контракты запросов и событий, что и CEX. Отправка транзакции сама по себе не означает, что заявка открылась или исполнилась. События об исполнении публикуются после принятого для сети подтверждения; при потере подтверждённой истории общий слой помечает состояние устаревшим и запускает сверку. `venue_order_id`, `execution_id` и идентификатор транзакции — разные сущности.
- **DEX со свопами** требует отдельного торгового контракта: входной и выходной актив, входной объём, минимальный выход и срок действия. Своп без книги заявок нельзя подключить через `place_order` с вымышленными состояниями заявки.
- **Если Hyperledger означает Fabric**, сначала определяем его роль: исполнение, расчёты или аудит. Fabric Gateway предоставляет статус записи транзакции и события chaincode. Только бизнес-событие об исполнении с идентификатором заявки, ценой и количеством может стать `Fill`. Если Fabric используется для расчётов или аудита, его подтверждение хранится отдельно и не меняет биржевые `Order` и `Position`.

## 6. Приёмка нового биржевого клиента

1. Один и тот же вызов `TradingService.submit` выставляет и отменяет заявки на новой площадке без изменений в стратегии. Неподдерживаемые типы и неверный шаг отклоняются до отправки.
2. Частичные исполнения, полное исполнение и отмена остатка дают одинаковые статусы и количества при повторе событий и после переподключения.
3. Таймаут после принятия заявки и повтор с тем же `client_order_id` не создают второй ордер.
4. При обрыве WebSocket REST/RPC продолжает обслуживать команды и опрос. После переподключения поднимаем снимок и пропущенные исполнения; недоступная позиция не превращается в нулевую. Аккаунты и ноги hedge-позиции не смешиваются.
