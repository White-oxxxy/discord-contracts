# Контракты Discord

## Внутренний API gRPC

[AccessService.CheckGuildAccess v1](src/rpc/discord_rpc/access/v1/access.proto) проверяет право пользователя читать данные сервера. Проверка выполняется для каждой страницы. При отказе или ошибке данные не выдаются.

`just build-rpc` собирает `dist/discord_rpc-1.0.0-py3-none-any.whl`. Пакет содержит сообщения Protobuf, клиент, базовый класс сервера и типы для синхронного и асинхронного вызова. Версия [пакета](src/rpc/package.toml) независима от версии каталога Kafka.

## События Kafka

[Схемы Protobuf](src/protobuf/v1/) задают формат интеграционных событий Kafka. [Каталог](src/events.toml) связывает имя сообщения с отправителем `source_context`, типом события `event_type` и типом агрегата `aggregate_type`. Сервисы могут использовать разные версии сборки.

| Схема | Отправитель | Назначение |
| --- | --- | --- |
| [message](src/protobuf/v1/message.proto), [reaction](src/protobuf/v1/reaction.proto), [voice](src/protobuf/v1/voice.proto), [stage](src/protobuf/v1/stage.proto) | Analytics | Уведомления для проекций после записи событий в EventStore |
| [observation](src/protobuf/v1/observation.proto) | Collector | Создание сообщения, импорт истории, правка и удаление одного или нескольких сообщений |
| [reaction_observation](src/protobuf/v1/reaction_observation.proto) | Collector | Добавление, снятие, очистка и сверка реакций одного сообщения |
| [voice_observation](src/protobuf/v1/voice_observation.proto) | Collector | Голосовое состояние участника и прерывание наблюдения |
| [stage_observation](src/protobuf/v1/stage_observation.proto) | Collector | Запуск, обнаружение, обновление и завершение эфира |
| [directory_observation](src/protobuf/v1/directory_observation.proto) | Collector | Наблюдения участников, ролей, аудита и границ сверки для Guild Directory |
| [guild_history](src/protobuf/v1/guild_history.proto) | Guild Directory | Журнал членства и назначений по ролям с исправлениями |
| [history_coverage](src/protobuf/v1/history_coverage.proto) | Collector и Guild Directory | Контрольные позиции, пробелы сбора и восстановления журнала |
| [guild_channel](src/protobuf/v1/guild_channel.proto) | Guild Directory | Снимки и удаление каналов и веток для локального каталога Analytics |
| [discord_profile](src/protobuf/v1/discord_profile.proto) | Guild Directory | Глобальная карточка пользователя |
| [guild_member](src/protobuf/v1/guild_member.proto) | Guild Directory | Серверная карточка, назначения ролей и периоды членства |
| [guild_member_sync](src/protobuf/v1/guild_member_sync.proto) | Guild Directory | Начало, завершение или сбой полной сверки участников |
| [guild_role](src/protobuf/v1/guild_role.proto) | Guild Directory | Название, позиция и удаление роли |
| [media](src/protobuf/v1/media.proto) | Collector | `media.staged` сообщает о доступности файла |
| [media](src/protobuf/v1/media.proto) | Analytics | `media.stored` подтверждает проверенную копию файла |
| [core](src/protobuf/v1/core.proto) | Core | `core.event_deleted` публикует Analytics от имени Core |

[Каталог 1.9.0](src/events.toml) задаёт 13 топиков для 56 типов событий v1. Состав ключей и маршруты сохранены относительно 1.8.0.

## Каталог участников Guild Directory

Сборка 1.9.0 добавляет в [наблюдение участника](src/protobuf/v1/directory_observation.proto) два независимых блока. В `discord_profile` передаются поля пользователя, в `member_profile` — поля его карточки на сервере. В [глобальном снимке](src/protobuf/v1/discord_profile.proto) появился необязательный `banner_hash`.

Для изменяемого ника, глобального имени и хэшей изображений отсутствие поля сохраняет прежнее значение. Присутствующий `ObservedProfileText` без `value` очищает поле. Сообщение с `value` задаёт новое значение. В итоговых снимках передаётся уже собранное состояние.

Глобальный профиль передаётся по ключу `user_id`, роль — по `guild_id:role_id`. В топике `discord.guilddirectory.members.v1` у членства и синхронизации один ключ `guild_id`. Издатель сохраняет порядок изменений и завершения сверки. При получении `guild.member_sync.completed` потребитель сначала применяет предшествующие изменения этого сервера и сверяет число активных участников. При сбое полнота остаётся неизвестной.

Идентификатор `membership_id` сохраняется при изменении карточки и меняется при повторном вступлении. Каждый выход относится к конкретному периоду. Отсутствие `roles` означает неизвестный набор ролей, явное пустое множество — отсутствие назначений.

## Журнал членства и ролей

Сборка 1.8.0 добавляет восемь типов событий v1. До включения новых типов в `discord.guilddirectory.members.v1` обновите получателей. Снимки и завершения членства описывают состояние. Для подсчёта переходов используйте журнал. Уточнение сохраняет `fact_id` и получает следующую `revision`. Повтор отправки сохраняет `event_id`.

В журнале `observed_at` хранит момент первого приёма в Collector. Время действия `occurred_at` заполняется только по подтверждённым данным. Для отображения используйте `occurred_at or observed_at`. При восстановлении учитывайте `source` и `delivery`, чтобы время импорта не стало датой всех изменений.

Контрольные позиции Collector и Guild Directory независимы. Возобновление сбора отмечается в `resumed_at`. Оставшиеся интервалы `remaining` могут сохраняться после подключения.

## Наблюдения Collector

### Голос и Stage

Сборка 1.4.0 добавляет пять входящих в Analytics контрактов версии 1. В них `observed_at` и `accurate_at` равны времени наблюдения Collector. Для прерывания используется граница начала пропуска. У событий Gateway нет точного времени действия.

| Событие | Источник и полезная нагрузка |
| --- | --- |
| `voice.state_observed` | `gateway` для обновления, `reconciliation` для сверки. Один `user_id` на сервере. Обязателен явный признак `connected` |
| `voice.observation_interrupted` | `gateway`. Затронутый участник и начало разрыва без утверждения о выходе |
| `stage.instance_observed` | `gateway` при запуске или `reconciliation` при обнаружении. Обязательна тема эфира |
| `stage.updated` | `gateway`. Текущая тема после обновления экземпляра |
| `stage.deleted` | `gateway`. Завершение экземпляра без темы |

При `connected=true` обязательны `channel_id` и все пять флагов, включая явные значения `false`. При `connected=false` канал и флаги отсутствуют. Отсутствие самого признака `connected` считается ошибкой. Во всех событиях Stage передаются `guild_id`, `channel_id` и `stage_instance_id`. Два эфира в одном канале различаются по ID экземпляра.

### Реакции

Сборка 1.3.0 добавляет пять событий версии 1. Общие поля идентифицируют наблюдение и сообщение в канале сервера. Для [событий Gateway](https://docs.discord.com/developers/events/gateway-events#message-reaction-add) источник равен `gateway`. Collector передаёт время наблюдения в `observed_at` и `accurate_at`. Время действия пользователя неизвестно.

| Событие | Данные |
| --- | --- |
| `reaction.added` | Ключ реакции и необязательный `message_author_id` |
| `reaction.removed` | Ключ реакции |
| `reaction.cleared` | Все реакции сообщения |
| `reaction.emoji_cleared` | Все реакции сообщения с заданным `emoji_key` |
| `reaction.snapshot` | Полный список ключей для сообщения, `complete=true` и `source=reconciliation` |

Ключ состоит из `user_id`, `emoji_key` и `reaction_type` (`normal` или `burst`). Для `custom` передаётся строковый ID эмодзи, для `unicode` сохраняется исходная последовательность символов. Снимок с повторяющимися ключами или без явного подтверждения полноты отклоняется. Пустой подтверждённый снимок означает отсутствие активных реакций.

### Правка и удаление сообщений

Сборка 1.2.0 добавляет три входных события версии 1 из [Discord Gateway](https://docs.discord.com/developers/events/gateway-events#message-update). Для всех трёх `source` равен `gateway`. Они используют те же поля идентификации наблюдения, сервера и канала, что и `message.observed`.

| Событие | Данные Discord |
| --- | --- |
| `message.updated` | `message_id`, необязательные `edited_at`, `author_id` и `content`. Для правки нужна отметка времени или доступная часть содержимого. Присутствие текста и медиа определяется независимо |
| `message.deleted` | `message_id`. Время удаления и исполнитель неизвестны |
| `messages.bulk_deleted` | Непустой список строковых `message_ids`. Одно наблюдение и один `event_id` на всю пачку |

### Создание и импорт

В сборке 1.1.0 добавлен `discord.events.v1.MessageObservedIntegrationEvent`. Ключ каталога — `Collector / message.observed / 1`. В отличие от уведомлений Analytics, наблюдение описывает данные, полученные от Discord до записи в EventStore.

| Поля | Семантика версии 1 |
| --- | --- |
| `event_id`, `observation_id` | Отдельные UUID публикации и исходного наблюдения. При повторной доставке сохраняются оба |
| `aggregate_type`, `aggregate_id` | `DiscordObservation` и строка `observation_id`. Версия агрегата отсутствует |
| `source`, `observed_at`, `accurate_at` | `gateway` либо `history`. Оба времени равны времени приёма Collector |
| `guild_id`, `channel_id`, `message_id` | Обязательные строковые Discord ID. Для ветки передаётся её собственный ID |
| `sent_at`, `edited_at` | Время отправки по Discord и необязательная отметка последней правки |
| `message_type` | Обязательное числовое значение Discord, включая 0 и неизвестные типы |
| `author_id`, `author_is_bot`, `webhook_id` | Для вебхука используется только его ID. Для пользователя и бота передаются ID автора и признак бота |
| `content.text`, `content.media` | Отсутствие означает, что часть не наблюдалась. Пустая строка и присутствующая обёртка с пустым списком означают подтверждённую пустоту. Если обе части недоступны, отсутствует весь `content` |

`ObservedMedia` хранит ID вложения или стикера, источник, вид и необязательные имя файла и MIME-тип. Копирование подтверждается отдельно через `media.staged`. Временные URL вложений в схему не входят.

В уведомлениях Analytics о создании и обнаружении в истории добавлены необязательные `message_type` и `author_is_bot`. Для старых событий оба признака могут быть неизвестны.

## Сборка

Нужны [uv](https://docs.astral.sh/uv/) и [just](https://github.com/casey/just). Команды запускаются из корня репозитория. Для прямого запуска сборщика используйте `uv run --locked python -m src.build`. uv подготавливает Python 3.15.1, protoc 30.2 и библиотеку protobuf.

| Команда | Результат |
| --- | --- |
| `just build` | Компилирует схемы в `dist/events.pb` и записывает версию сборки, SHA-256 дескриптора и каталог в `dist/events.lock` в формате TOML |
| `just build-rpc` | Собирает пакет `discord-rpc` из `src/rpc/` во временном каталоге и сохраняет wheel в `dist/` |
| `just check` | Собирает артефакты Kafka и gRPC, проверяет каталог и запускает тесты |
| `just check /path/to/previous` | Дополнительно сравнивает сборку с парой `events.pb` и `events.lock` из указанного каталога предыдущей версии |
| `just unit` | Запускает модульные тесты совместимости схем |
| `just contract` | Проверяет схемы, каталог и версионирование, запускает клиент и тестовый сервер gRPC из временной сборки |
| `just test` | Запускает все тесты с отчётом о покрытии |
| `buf lint` | Проверяет схемы по [конфигурации Buf](buf.yaml). Требуется Buf CLI |

Buf проверяет два модуля. В `src/rpc/` путь повторяет имя пакета. В дескрипторах событий версии 1 закреплены пути `v1/*.proto`. Чтобы сохранить их при сборке, для `src/protobuf/v1` сделано исключение из правила `PACKAGE_DIRECTORY_MATCH`. [ContractBuilder](src/build.py) проверяет соответствие пакета `discord.events.v1` версии каталога и собирает оба артефакта Kafka. Типы данных каталога и манифеста описаны в [types.py](src/types.py).

`events.pb` содержит FileDescriptorSet. При загрузке в отдельный DescriptorPool сначала зарегистрируйте `google/protobuf/timestamp.proto`. Исходные пути считаются от `src/protobuf/`. Пакет `discord.events.v1` соответствует `event_version = 1`. В Confluent Schema Registry subject имеет вид `<топик>-discord.events.v1.<имя сообщения>`. ID схемы назначает реестр.

## Изменение и выпуск событий Kafka

1. Для нового события добавьте сообщение в конец файла и строку в [каталог](src/events.toml). Назначьте событию один маршрут в разделе `topics`. Сохраняйте пути, пакеты и порядок объявлений. В формате Confluent позиция сообщения в файле входит в заголовок.
2. Добавляйте поля со свободными номерами. При удалении резервируйте номер и имя. Для несовместимого изменения смысла создайте новую версию события в пакете `discord.events.vN` и оставьте старую для чтения.
3. Поднимите `version` в каталоге. Версия сборки в формате `X.Y.Z` независима от версии события. Запустите `just check` с каталогом предыдущей сборки. Проверка охватывает текущие сообщения верхнего уровня, их поля, резервирования, идентификаторы событий, топики и состав ключей с учётом порядка полей. Изменения смысла и поведение потребителей проверяйте отдельно.
4. Зафиксируйте схемы и каталог одной ревизией. Для выпуска используйте тег `vX.Y.Z`. Сервисы выбирают ревизию и обновляют оба файла сборки вместе. В [Analytics](https://github.com/White-oxxxy/discord-analytics) для этого есть `just update-contracts`.

Для проверки схем клонировать сервисы и запускать Kafka не требуется.
