# uni-exchange

Стратегия выставляет лимитную заявку одним вызовом: биржа, аккаунт, инструмент, направление, цена и количество. Она получает состояние заявки, отдельные исполнения и актуальную позицию через тот же интерфейс. Для новой CEX или DEX с книгой заявок достаточно подключить биржевой клиент к общему слою обработки заявок, сверки и хранения.

Подход основан на Telebot: `IExchangeRestPrivate` отвечает за запросы, `IExchangeWssPrivate` — за приватные подписки. Сессии изолированы по аккаунтам. Этот README содержит описание и полную спецификацию на Python. Публичные котировки и стратегия ценообразования за пределами документа.

## 1. Полный список интерфейсов

| Интерфейс | Кто реализует | Ответственность |
|---|---|---|
| `ExchangeRequestClient` | REST-клиент CEX или REST/RPC-клиент DEX | Выставление, отмена, инструменты, чтение заявок, истории исполнений и позиций |
| `AccountStream` | Приватный WebSocket-клиент или подписка на события DEX | Подключение, чтение нормализованных событий аккаунта и закрытие подписки |
| `TradingService` | Общий слой | Вход для стратегии: отправка, отмена и чтение сохранённого состояния |
| `AccountSync` | Общий слой | Начальный снимок, события, сверка после сбоя, периодический опрос |
| `TradingStore` | Общий слой хранения | Идемпотентность команд, дедупликация исполнений, заявки и позиции |

Контракты объявлены через `Protocol`: существующие клиенты можно передавать напрямую, если их методы совпадают. На каждый `(exchange, client_id)` настраиваются обязательный `ExchangeRequestClient` и, если площадка даёт приватные события, отдельный `AccountStream`. Общий слой связывает их по аккаунту. Без потока работает периодический опрос. Все вызовы синхронные; у сетевых операций и чтения потока есть конечные таймауты.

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
    client_id: str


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
    quote_asset: str
    price_tick: Decimal
    quantity_step: Decimal
    min_quantity: Decimal
    min_notional: Decimal | None


@dataclass(frozen=True, slots=True)
class NewOrder:
    account: Account
    symbol: str
    side: Side
    quantity: Decimal
    client_order_id: UUID  # Ключ выставления задаёт инициатор.
    created_at: datetime
    price: Decimal | None
    order_type: OrderType = "limit"
    time_in_force: TimeInForce | None = None
    position_leg: PositionLeg = "net"
    post_only: bool = False
    reduce_only: bool = False


@dataclass(frozen=True, slots=True)
class OrderRef:
    account: Account
    symbol: str
    # Должен быть известен хотя бы один идентификатор.
    client_order_id: UUID | None
    venue_order_id: str | None


@dataclass(frozen=True, slots=True)
class CancelOrder:
    order: OrderRef
    cancel_id: UUID
    created_at: datetime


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
    filled_quantity: Decimal  # Суммарное исполнение по заявке.
    status: OrderStatus
    observed_at: datetime


@dataclass(frozen=True, slots=True)
class Fill:
    order: OrderRef
    execution_id: str  # Один и тот же ID в потоке и истории.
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


@dataclass(frozen=True, slots=True)
class BalanceSnapshot:
    account: Account
    observed_at: datetime
    balances: tuple[AssetBalance, ...]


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


@dataclass(frozen=True, slots=True)
class ExposureChanged:
    account: Account


AccountEvent = OrderChanged | ExposureChanged | Fill
ErrorCode = Literal[
    "unsupported", "not_found", "conflict", "auth", "rate_limited",
    "unavailable", "stream_gap", "history_gap",
]


class TradingError(Exception):
    code: ErrorCode
    retry_after_s: float | None
```

- `client_id` — торговый аккаунт, `client_order_id` — ID одной заявки, `execution_id` — ID одного исполнения. В `OrderRef` требуется хотя бы один ID заявки; при наличии обоих они должны указывать на одну заявку. У внешних заявок внутренний ID может отсутствовать.
- `symbol` — единое имя инструмента, `venue_symbol` — его имя у площадки. `price` и `average_entry_price` выражены в валюте котирования на единицу базового актива; `quantity`, `filled_quantity` и `signed_quantity` — в `quantity_unit` инструмента. Для контрактов проверка `min_notional` использует спецификацию площадки: `price × quantity` не всегда равно номиналу. Для spot `total` и `available` выражены в единицах `asset`. `min_notional` — в `quote_asset`; `None` означает, что правило не опубликовано, и не отменяет проверку площадки.
- Цена и количество заявки/сделки — положительные конечные `Decimal`. `filled_quantity` может быть нулём. Биржевой клиент отклоняет несовместимую цену или объём до отправки, ничего молча не округляет. Для `limit` обязательна цена; при `time_in_force=None` используется `gtc`, если поддерживается. Для `market` цена и `time_in_force` должны быть `None`; `post_only` допустим только для лимитной заявки. Неподдерживаемые параметры дают явный отказ. Возможности конкретного аккаунта/инструмента проверяются до отправки.
- Позиция уникальна по `(account, symbol, leg)`: положительное значение — лонг, отрицательное — шорт. В hedge-режиме ноги хранятся отдельно. Для spot возвращаем остатки активов: из них нельзя вывести позицию по конкретной торговой паре или её среднюю цену. `average_entry_price`, `available` и комиссия могут отсутствовать; `fee` и `fee_asset` передаются вместе или оба равны `None`.
- Все даты — UTC со смещением; `observed_at` — момент наблюдения состояния, `executed_at` — время исполнения площадки. При передаче по сети время сериализуется в RFC 3339, `Decimal` — строкой. Версия формата — `1`; совместимые изменения добавляют только необязательные поля.

## 3. REST/RPC и WebSocket: отдельные контракты

```python
class AccountStream(Protocol):
    @property
    def account(self) -> Account: ...

    # Подключается и возвращается после готовности приватной подписки.
    def connect(self, *, timeout_s: float) -> None: ...

    # None — за время ожидания не пришло событий; обрыв — ошибка.
    def read(self, *, timeout_s: float) -> AccountEvent | None: ...

    # Закрывает только поток; после этого можно снова вызвать connect.
    def close(self) -> None: ...


class ExchangeRequestClient(Protocol):
    # Экземпляр обслуживает ровно один аккаунт.
    @property
    def account(self) -> Account: ...

    def capabilities(self, symbol: str) -> Capabilities: ...
    def get_instrument(self, symbol: str) -> Instrument: ...

    # Результат отправки команды, а не итоговый статус заявки.
    def place_order(self, request: NewOrder) -> CommandResult: ...
    def cancel_order(self, request: CancelOrder) -> CommandResult: ...

    # get_order читает и закрытые заявки, list_open_orders — только открытые.
    def get_order(self, ref: OrderRef) -> Order | None: ...
    def list_open_orders(self) -> tuple[Order, ...]: ...

    # История пригодна для восстановления после разрыва потока.
    def list_fills(
        self, *, since: datetime, until: datetime, cursor: str | None = None
    ) -> FillPage: ...

    # Полный снимок позиций или остатков аккаунта.
    def get_exposure(self) -> ExposureSnapshot: ...

    def close(self) -> None: ...
```

| Метод | Обязательное поведение |
|---|---|
| `capabilities`, `get_instrument` | Указать поддерживаемые типы и флаги, сопоставить инструмент, вернуть шаги и минимумы. `idempotent_place=True` только при гарантии площадки для повторной отправки с тем же ключом в её области действия и сроке хранения. |
| `place_order` | Сопоставить тип, направление, флаги, количество и ID; вернуть `accepted` при подтверждённом приёме, `rejected` при явном отказе или `unknown`, если запрос мог дойти, но результат неизвестен. Сохранить доступную связь внутреннего и биржевого ID. |
| `cancel_order` | Передать отмену адресно по `OrderRef`. Принятие отмены ещё не означает `canceled`; заявка может исполниться до подтверждения отмены. Повторять отправку отмены только при гарантии площадки. |
| `get_order` | Читать в том числе закрытые заявки. `None` означает, что площадка не нашла заявку по поддерживаемому ID; это не доказывает её отсутствие после таймаута отправки. Неподдерживаемый поиск и ошибки связи возвращаются ошибкой. |
| `list_open_orders` | Вернуть полный наблюдаемый список открытых заявок аккаунта, включая частично исполненные. При неполном ответе вернуть ошибку; исчезновение из списка требует отдельного `get_order`. |
| `list_fills` | Полуинтервал `[since, until)` в UTC, непрозрачный курсор, те же границы при переходе между страницами; `next_cursor=None` означает конец выборки. Нельзя молча пропускать недоступную историю. ID исполнения должен быть стабилен между потоком и историей в рамках аккаунта и инструмента. |
| `get_exposure` | Вернуть полный авторитетный снимок открытых позиций либо остатков аккаунта. Пустой успешный снимок означает отсутствие позиций/остатков; таймаут или неполный снимок — ошибка. |
| `AccountStream.connect` | Открыть соединение и приватную подписку. При переподключении восстановить подписку; догрузку истории выполняет `AccountSync` через REST/RPC. |
| `AccountStream.read` | `None` означает отсутствие события за `timeout_s`. Обрыв или обнаруженный пропуск сообщается ошибкой. `OrderChanged` и `ExposureChanged` сигнализируют о необходимости перечитать состояние; `Fill` передаёт факт исполнения. |
| `close` | Повторный вызов безопасен. Каждый клиент закрывает только свои ресурсы; закрытие WebSocket не закрывает REST/RPC-клиент. |

Оба клиента привязаны к одному аккаунту; несовпадение аккаунтов — ошибка конфигурации. Учётные данные не входят в торговый запрос. Поток не выставляет и не отменяет заявки. Если подписке нужен токен, получаемый запросом, это внутренняя зависимость реализации потока.

Ошибки чтения и потока поднимаются как `TradingError` с `code`; при `rate_limited` `retry_after_s` — доступное время ожидания в секундах или `None`. Отказ мутирующей команды возвращается в `CommandResult.reason`; таймаут после возможной отправки — `unknown`. Клиент не превращает ошибки связи в пустой список и не повторяет неоднозначную отправку сам.

## 4. Что реализуется один раз для всех площадок

```python
class TradingService(Protocol):
    # Проверяет запрос и сохраняет идемпотентный результат команды.
    def place_order(self, request: NewOrder) -> CommandResult: ...
    def cancel_order(self, request: CancelOrder) -> CommandResult: ...

    # Возвращает последнее подтверждённое и сохранённое состояние.
    def get_order(self, ref: OrderRef) -> Order | None: ...
    def list_open_orders(self, account: Account) -> tuple[Order, ...]: ...
    def list_fills(
        self, account: Account, *, since: datetime, until: datetime
    ) -> tuple[Fill, ...]: ...
    # Возвращает снимок вместе с признаком его актуальности.
    def get_exposure(self, account: Account, *, max_age_s: float) -> ExposureView: ...


class AccountSync(Protocol):
    # Сверка при старте, по расписанию и после переподключения.
    def reconcile(self, account: Account) -> None: ...

    # Обрабатывает нормализованное событие приватного потока.
    def handle_event(self, account: Account, event: AccountEvent) -> None: ...


@dataclass(frozen=True, slots=True)
class CommandClaim:
    acquired: bool
    result: CommandResult | None


class TradingStore(Protocol):
    # Атомарно резервирует ключ: команду получает один обработчик.
    def claim_command(self, command: NewOrder | CancelOrder) -> CommandClaim: ...
    def save_command_result(
        self, command: NewOrder | CancelOrder, result: CommandResult
    ) -> None: ...
    def list_unresolved_commands(
        self, account: Account
    ) -> tuple[NewOrder | CancelOrder, ...]: ...
    def save_order(self, order: Order) -> None: ...
    def get_order(self, ref: OrderRef) -> Order | None: ...
    def list_open_orders(self, account: Account) -> tuple[Order, ...]: ...
    # True только для нового исполнения; снимок при этом становится stale.
    def save_fill(self, fill: Fill) -> bool: ...
    def list_fills(
        self, account: Account, *, since: datetime, until: datetime
    ) -> tuple[Fill, ...]: ...
    # Граница продвигается только после сохранения всех страниц окна.
    def get_fill_checkpoint(self, account: Account) -> datetime | None: ...
    def advance_fill_checkpoint(self, account: Account, until: datetime) -> None: ...
    # Атомарно заменяет авторитетный снимок аккаунта целиком.
    def save_exposure(self, snapshot: ExposureSnapshot) -> None: ...
    def mark_exposure_stale(self, account: Account) -> None: ...
    def get_exposure(self, account: Account) -> ExposureView: ...
```

### Заявка: от вызова до статуса

Пример вызова из стратегии (`client_order_id` и `created_at` созданы инициатором):

```python
result = trading.place_order(
    NewOrder(
        account=Account(exchange="grvt", client_id="account-42"),
        symbol="ETH-PERP",
        side="buy",
        price=Decimal("1558.92"),
        quantity=Decimal("0.019"),
        client_order_id=client_order_id,
        created_at=created_at,
    )
)
```

1. `TradingService` проверяет доступ вызывающего к аккаунту, получает инструмент через биржевой клиент и атомарно резервирует команду в `TradingStore`. Ключ выставления — `(account, client_order_id)`, ключ отмены — `(account, cancel_id)`. Инициатор создаёт ключ и при повторе сохраняет исходные поля, включая `created_at`. Тот же ключ с другими данными — конфликт.
2. `claim_command` только одному обработчику возвращает `acquired=True`. Остальным возвращает сохранённый результат либо `acquired=False, result=None`, если исход ещё не известен. После сбоя между отправкой и сохранением результата резерв остаётся; восстановление сначала ищет заявку/статус на площадке. Если подтверждённого способа поиска или безопасного повтора нет, возвращаем `unknown` до сверки. Новый ключ автоматически не создаём.
3. `CommandResult` сообщает исход команды, `Order.status` — состояние заявки. Связь между внутренним и биржевым ID хранится после рестарта, включая соответствие переданному площадке ID, если его формат был преобразован. Первый наблюдаемый статус может быть уже терминальным. `open` переходит в `partially_filled`, `filled`, `canceled` или `expired`; `partially_filled` может обновляться и завершаться `filled`, `canceled` или `expired`. `rejected` — явный отказ до открытия. Терминальный статус не откатывается запоздавшим событием; расхождение подтверждается отдельной сверкой. `filled_quantity` не убывает; у отменённой или истёкшей заявки могут быть исполнения. Данные заявки не заменяют реестр сделок и не создают синтетические `Fill`.

### События, восстановление и позиции

1. **Один обработчик состояния на аккаунт.** После готовности подписки входящие события буферизуются на время сверки через REST/RPC. Затем обработчик применяет события: `OrderChanged` запускает `get_order`, `ExposureChanged` — обновление снимка. Повторные уведомления можно объединять по заявке или аккаунту. При обрыве WebSocket данные помечаются устаревшими, запросы и отмена по REST/RPC остаются доступны. После переподключения повторяем сверку; без потока используем периодический опрос. Команды могут исполняться параллельно, но записи состояния заявки проходят через того же обработчика.
2. **Исполнения сохраняются поштучно.** `save_fill` атомарно добавляет исполнение по `(account, symbol, execution_id)`, возвращает `True` только для новой записи и в той же операции помечает снимок аккаунта устаревшим. Повтор события ничего не прибавляет. Если для того же ключа меняются цена, сторона или количество, это расхождение, требующее сверки.
3. **Восстановление.** Сверяем локально открытые и неподтверждённые заявки с площадкой, читаем историю страницами от сохранённой границы с настраиваемым перекрытием, сохраняем исполнения и только после полного окна продвигаем границу. `None` у границы означает первый запуск: старт истории задаётся конфигурацией. При `history_gap` границу не передвигаем и явно сообщаем о неполной истории.
4. **Позиция берётся из снимка площадки.** После нового `Fill` перечитываем `get_exposure`; на уже полученный снимок объём сделки повторно не накладываем. `save_exposure` атомарно заменяет снимок аккаунта. События, полученные во время чтения, обрабатываются следом и при необходимости вызывают повторное чтение. Если источник сообщает, что снимок предшествует уже известному исполнению, сохраняем `stale` до сверки. При разрыве связи или недоступности чтения старый снимок остаётся `stale`; до первого успешного снимка возвращается `unavailable`. `TradingService` также возвращает `stale`, если истёк `max_age_s`. `fresh` означает свежий успешно полученный снимок, а не гарантию наблюдения всех сделок вплоть до текущей миллисекунды.

Пример: исполнение покупки разбито на `0.010` и `0.009 ETH`. В истории остаются два `Fill`, у заявки `filled_quantity=0.019`, статус — `filled`. Если второе событие пришло повторно после переподключения, оно не меняет ни историю, ни позицию. Позиция отражает снимок аккаунта, включая сделки, сделанные вне этой стратегии.

## 5. DEX и Hyperledger

- **DEX с книгой заявок** использует те же контракты запросов и событий, что и CEX. Отправка транзакции сама по себе не означает, что заявка открылась или исполнилась. События об исполнении публикуются после принятого для сети подтверждения; при потере подтверждённой истории общий слой помечает состояние устаревшим и запускает сверку. `venue_order_id`, `execution_id` и идентификатор транзакции — разные сущности.
- **DEX со свопами** требует отдельного торгового контракта: входной и выходной актив, входной объём, минимальный выход и срок действия. Своп без книги заявок нельзя подключить через `place_order` с вымышленными состояниями заявки.
- **Если Hyperledger означает Fabric**, сначала определяем его роль: исполнение, расчёты или аудит. Fabric Gateway предоставляет статус записи транзакции и события chaincode. Только бизнес-событие об исполнении с идентификатором заявки, ценой и количеством может стать `Fill`. Если Fabric используется для расчётов или аудита, его подтверждение хранится отдельно и не меняет биржевые `Order` и `Position`.

## 6. Приёмка нового биржевого клиента

1. Один и тот же вызов `TradingService.place_order` работает на новой площадке без изменений в стратегии; неподдерживаемые типы и неверный шаг отклоняются до отправки.
2. Частичные исполнения, полное исполнение и отмена остатка дают одинаковые статусы и количества при повторе событий и после переподключения.
3. Таймаут после принятия заявки и повтор с тем же `client_order_id` не создают второй ордер.
4. При обрыве WebSocket REST/RPC продолжает обслуживать команды и опрос. После переподключения поднимаем снимок и пропущенные исполнения; недоступная позиция не превращается в нулевую. Аккаунты и ноги hedge-позиции не смешиваются.
