# RPC из одного Protobuf-контракта для NestJS и Rust

25.12.2026 · Исследование #11 · Цель #1 · Сценарий #10

## Рекомендация для первой версии

Для двух коротких вызовов предлагаю **gRPC через ts-proto + grpc-js в NestJS и tonic + prost в Rust**. Это покрывает оба обязательных направления, включая Rust → Rust, и обратное без собственного протокола ошибок или генератора. Цена — адрес Operations Service, HTTP/2 и отдельная настройка соединений, доступности и наблюдаемости. Если JetStream будет выбран для команд и событий, BFF может вообще не подключаться к NATS.

Если важнее использовать уже развёрнутый NATS для всех вызовов и не адресовать сервисы напрямую, практичный запасной вариант — **Core NATS + стандартный клиент ts-proto + ручная привязка методов Rust**. BFF не дублирует обработчики Rust и не нуждается в JetStream. Основные затраты возникают в Rust и в проверке общего формата ошибок. Для двух методов свой плагин пока не оправдан.

Это предложение для обсуждения. Роли сервисов, брокер для операций и стек взяты из #10. Транспорт RPC и конкретный брокер ещё не утверждены.

**Сила доказательств.** Изучены исходники генераторов и библиотек, опубликованные примеры и документация. Ниже приведены ожидаемые имена и фрагменты по шаблонам. Генерацию на этом файле, компиляцию и обмен между процессами не запускали. Для gRPC совместимость следует из общего протокола, для NATS она зависит от перечисленных соглашений. Готовой пары генераторов Protobuf поверх NATS с проверяемой поддержкой обеих ролей Rust и клиента TS среди изученных проектов не найдено. Это ограниченный обзор, а не утверждение об отсутствии других решений.

## Один пример для всех вариантов

Один запуск охватывает реестр целиком. Create возвращает идентификатор после сохранения операции, Get читает состояние из Operations Service. Длительность выгрузки не определяет таймаут RPC. Поля примера, включая ключ повтора, предложены для проверки.

```proto
syntax = "proto3";
package jobs.v1;

service OperationsService {
  rpc Create(CreateRequest) returns (CreateResponse);
  rpc Get(GetRequest) returns (GetResponse);
}
message CreateRequest { string request_id = 1; }
message CreateResponse { string operation_id = 1; }
message GetRequest { string operation_id = 1; }
message GetResponse {
  string operation_id = 1;
  string state = 2;
  uint32 planned_channels = 3;
  uint32 processed_channels = 4;
  uint32 channels_with_data = 5;
  uint64 saved_messages = 6;
}
```

Для TS выбрать, например, `forceLong=string` в ts-proto и передавать счётчик в HTTP JSON строкой. В Rust это u64. У другого TS-кодека проверить собственный режим 64-битных чисел. Пустой request_id отклонять явно. Состояние FAILED в Get — успешное чтение результата неудачной выгрузки.

## Матрица генерации

В таблице указано, что выдаёт генератор. Реализация бизнес-методов, конфигурация и запуск процесса везде остаются разработчику. Для сравнения имён ts-proto используется с `lowerCaseServiceMethods=true`, без пресета nestJs. Имена RPC на проводе сохраняют регистр из proto.

| Подход | TS-клиент | Rust-сервер | Rust-клиент | TS-сервер |
|---|---|---|---|---|
| nats-rpc/nrpc | Нет в Go-плагине | Нет | Нет | Нет |
| Toyz/protoc-gen-nats-micro | OperationsServiceNatsClient.create/get | Нет, вручную через async-nats | Нет, вручную | IOperationsServiceNats и registerOperationsServiceHandlers |
| Только модели и Core NATS | Два метода вручную | Два обработчика и привязки вручную | Два метода вручную | Две привязки вручную |
| Core NATS с обычным ts-proto | OperationsServiceClientImpl.create/get | Как для моделей | Как для моделей | Интерфейс OperationsService, диспетчер и подписки вручную |
| gRPC | OperationsServiceClient и описание сервиса | trait OperationsService, OperationsServiceServer и маршрутизация | OperationsServiceClient с create/get | OperationsServiceServer и описание OperationsServiceService для addService |

**Модели.** Для ручного NATS и gRPC четыре сообщения кодируют ts-proto и prost. Toyz требует отдельной генерации TS-моделей с toBinary/fromBinary, например protobuf-ts. Go-плагин nRPC не создаёт модели TS/Rust. Независимая генерация моделей не добавляет недостающие RPC-методы.

## Что именно совместимо в NATS

| Вариант | Маршрут Create и Get | Запрос и успешный ответ | Ошибка |
|---|---|---|---|
| Toyz, если задать subject_prefix = jobs.v1.operations | jobs.v1.operations.create и jobs.v1.operations.get | Бинарные сообщения без дополнительной обёртки | Заголовки Nats-Service-Error-Code и Nats-Service-Error |
| Предлагаемый ручной адаптер | jobs.v1.OperationsService.Create и jobs.v1.OperationsService.Get | Те же байты Protobuf | Те же заголовки, коды согласовать числовыми |
| nRPC в режиме protobuf | Имена составляются из пакета, сервиса и метода с настраиваемыми правилами | Protobuf для обычного unary | Байт 0x00 перед сериализованной ошибкой nRPC |

**Toyz.** Вариант требует NATS-опций в исходном контракте либо согласованной настройки префикса. Шаблон TS переводит метод в snake_case, вызывает nc.request и проверяет заголовки до декодирования. На Rust можно зарегистрировать ровно такие subjects и отвечать через async-nats service. Его Error.code имеет тип usize, а клиент Toyz читает строку. Например, согласовать «404» для отсутствующей операции и проверить преобразование в обе стороны. Произвольные символьные коды этим Rust API не выразить. Для обратного направления проверить реальные ответы TS-обработчика. В руководстве TS показано registerProductService, в шаблоне есть суффикс Handlers. При расхождении проверять сгенерированный экспорт. Сборку зависимостей примера с выбранной версией клиента NATS проверять отдельно.

**nRPC.** Даже при совпадении subject и схем успешного ответа его ошибка не будет распознана клиентом, который проверяет только заголовки. Потребуется порт протокола. Для #10 это лишняя работа. Официальные NATS Services упрощают регистрацию endpoint, но сами не генерируют методы из proto.

## Минимальный Core NATS

Если генерировать только модели, на каждой клиентской стороне нужны обёртки Create и Get с парой кодеков. В TS эту работу уже делает стандартный режим ts-proto. В [готовом примере](https://github.com/stephenh/ts-proto/blob/94eacede10a97b83dda7c8c0cf52c03a4110ece2/integration/simple/simple.ts#L3456-L3473) клиент принимает объект с методом request. Схема адаптера для NestJS выглядит так.

```ts
const rpc = {
  async request(service: string, method: string, data: Uint8Array) {
    const msg = await nc.request(`${service}.${method}`, data, { timeout: 2000 })
    const code = msg.headers?.get("Nats-Service-Error-Code")
    if (code) throw mapError(code, msg.headers?.get("Nats-Service-Error"))
    return msg.data
  }
}
const client = new OperationsServiceClientImpl(rpc)
const { operationId } = await client.create({ requestId })
const status = await client.get({ operationId })
```

Здесь nc — одно соединение в провайдере NestJS, mapError — общий перевод кодов. 2 секунды взяты для примера. Обработать отдельно таймаут, отсутствие ответчика и повреждённые байты. При остановке приложения завершить работу соединения. Штатный ClientNats NestJS добавляет идентификатор пакета и использует свои сериализаторы. Для данного формата проще внедрить нативный клиент. Общий интерфейс request не даёт непосредственно параметр deadline каждого вызова, бюджет можно выбирать по методу.

В Rust один общий вызов кодирует Req через prost, вызывает send_request, проверяет заголовки и декодирует Resp. На сервере общий обработчик читает запрос, вызывает функцию и отправляет ответ в reply inbox. Для нескольких реплик использовать одну queue group на сервис. Пример ручной таблицы маршрутов ниже дан в псевдокоде, bind и call — предлагаемые функции приложения.

```rust
bind::<CreateRequest, CreateResponse>("jobs.v1.OperationsService.Create", create)
bind::<GetRequest, GetResponse>("jobs.v1.OperationsService.Get", get)
// В Rust-клиенте используются те же две константы subjects.
call::<CreateRequest, CreateResponse>(CREATE, req)
call::<GetRequest, GetResponse>(GET, req)
```

При обратном вызове Rust → TS клиент использует тот же call, а TS-серверу нужны две подписки с decode → handler → encode и единый перевод ошибок. В обоих направлениях NATS timeout ограничивает ожидание клиента. Для ограничения работы сервера потребуется своё соглашение о бюджете времени. При поддержке no responders возможен быстрый отказ без ожидания таймаута.

## gRPC и отдельная доставка команд

Для Node задать ts-proto `outputServices=grpc-js,lowerCaseServiceMethods=true,forceLong=string`. Зарегистрировать клиент в NestJS как провайдер, настроить адрес, credentials и закрытие канала. Unary-методы grpc-js используют callback. Для async/await достаточно общей обёртки с сохранением this и deadline. Для TS-сервера передать реализацию OperationsServiceServer в `server.addService(OperationsServiceService, handlers)`. Двойное Service следует из имени сервиса и суффикса генератора. Отдельный вариант с ClientGrpc NestJS загружает схему во время исполнения, его не нужно совмещать с этим клиентом.

Для Rust вызвать tonic_prost_build::compile_protos в build.rs, включить jobs.v1 через tonic::include_proto!, реализовать trait и зарегистрировать сервис. Схематично с опущенными импортами и настройкой канала это выглядит так.

```rust
Server::builder().add_service(OperationsServiceServer::new(ops)).serve(addr).await?;
```

В другом процессе работает сгенерированный Rust-клиент.

```rust
let mut client = OperationsServiceClient::connect(uri).await?;
let mut request = tonic::Request::new(CreateRequest { request_id });
request.set_timeout(budget);
let operation_id = client.create(request).await?.into_inner().operation_id;
let mut query = tonic::Request::new(GetRequest { operation_id });
query.set_timeout(budget);
let status = client.get(query).await?.into_inner();
```

Пути `/jobs.v1.OperationsService/Create` и `/jobs.v1.OperationsService/Get` генерируются. В NATS нет необходимости заводить для них subjects при выборе gRPC. Общие статусы INVALID_ARGUMENT, NOT_FOUND, UNAVAILABLE и DEADLINE_EXCEEDED нужно сопоставить с ошибками приложения. В grpc-js явно задавать deadline. На сервере учитывать отмену. Прямая отправка gRPC-кадра через nc.request не обеспечит маршрутизацию HTTP/2 и передачу gRPC-статусов.

**Связь с #10.** BFF вызывает Create, затем Get. Operations Service передаёт команду запуска через брокер, Telegram Service возвращает события прогресса и результата. Для JetStream нужны отдельные правила подтверждений и повторной доставки. Повтор команды с тем же operation_id не должен запускать второй обход. Для любого RPC потеря ответа Create оставляет исход неизвестным. Предлагается хранить соответствие request_id → operation_id и возвращать тот же ID при повторе с тем же содержимым. Отдельный риск — сбой между записью операции и публикацией команды. Перед внедрением выбрать способ восстановления, например transactional outbox. Решения по этому механизму в #11 нет.

## Стоимость сопровождения

Оценка в точках интеграции, без бизнес-логики и без предположений о числе строк. Считаются два метода и оба обязательных направления.

| Вариант | Вручную в NestJS | Вручную в Rust | Добавление Cancel |
|---|---|---|---|
| nRPC | Реализовать клиентский протокол | Реализовать обе роли протокола | Поддерживать собственные привязки и совместимость с Go |
| Toyz | Провайдер и перевод ошибок, 0 ручных методов клиента | Общие вызов и обработчик, 2 привязки и 2 клиентских метода с правилами Toyz | Перегенерировать TS, добавить маршрут и вызов Rust, проверить snake_case |
| Core NATS, модели | Провайдер, общий request и 2 метода | То же число привязок и методов, собственные правила | Ещё по методу на каждом клиенте и 1 маршрут |
| Core NATS, ts-proto default | Провайдер, 1 адаптер request, 0 ручных методов | Как для моделей | Перегенерировать TS, добавить 1 маршрут и 1 вызов Rust |
| gRPC | Провайдер, политика deadline и ошибок, 0 ручных маршрутов | Канал, 1 регистрация сервиса и реализация 2 методов trait, 0 ручных клиентских методов | Перегенерировать обе стороны и реализовать новый метод trait |

Для всех вариантов нужны новые сообщения Cancel и прикладная семантика отмены. Пример служит оценкой изменений. При gRPC старый сервер может вернуть UNIMPLEMENTED, при NATS без соответствующей подписки будет no responders либо таймаут. Выкатывать сервер первым. Новый обязательный метод trait может сломать сборку реализаций даже при совместимом формате данных.

**Когда пересмотреть выбор.** Если прямое соединение недоступно, а NATS уже обязателен, проверить вариант ts-proto default. При повторении одинаковых привязок во многих Rust-сервисах рассмотреть prost_build::ServiceGenerator. Он получает описание сервиса и может выдать константы subjects, типизированные методы клиента, trait и функцию регистрации поверх одного runtime. Для отдельного protoc-плагина потребуются чтение CodeGeneratorRequest, разрешение типов и импортов, правила имён, отказ на неподдерживаемом streaming, формирование CodeGeneratorResponse и тесты эталонного вывода. Buf может запускать тот же плагин и фиксировать параметры генерации. Код соединений, таймаутов, преобразования ошибок и тесты между версиями останутся у команды. TS-генератор потребуется только при дополнительных требованиях, например автоматической регистрации серверов.

**Эволюция.** Добавлять поля с безопасным значением по умолчанию, резервировать удалённые номера и имена, не менять смысл поля. Проверять buf breaking с категорией FILE и сборку обоих потребителей. Отдельно проверять NATS subjects, заголовки и коды ошибок, которые могут измениться вне proto. Переименование пакета, сервиса или метода меняет сгенерированный путь gRPC и предлагаемый subject. Для несовместимой версии поддерживать v1 и v2 параллельно на период миграции.

## Минимальная проверка перед внедрением

1. Зафиксировать версии генераторов и runtime в lock-файлах. Из приведённого proto собрать оба клиента и Rust-сервер с фиктивным состоянием. Для сравнения повторить сценарий по gRPC и через локальный Core NATS без JetStream. Telegram не нужен.
2. Вызвать Create из Node, прочитать тот же ID из Rust. Затем создать из Rust и прочитать из Node. Проверить план 324, прогресс, русскую строку и saved_messages = 9007199254740993 без округления. Для обратного направления подключить TS-сервер и повторить оба вызова из Rust.
3. Проверить неизвестный ID, пустой ключ, недоступный сервер, задержку ответа сверх бюджета и потерю ответа после записи. Для NATS зафиксировать точный subject, байты и заголовки. Для gRPC — путь и статус. При двух репликах NATS один запрос должен обработать один участник группы.
4. Повторить Create с тем же ключом после потери ответа. Проверить один ID и одну логическую операцию. Добавить поле в GetResponse и проверить старый клиент с новым сервером и наоборот.

Критерий допуска — оба обязательных направления проходят все применимые случаи, ошибки однозначно различимы, ожидание ограничено, повтор не создаёт второй запуск. Обратное направление фиксируется отдельно. При выборе Toyz заменить TS-клиент в NATS-прогоне и согласовать префикс, регистр и числовые коды. До прогона совместимость этой комбинации остаётся гипотезой.

## Источники и версии

Версии соответствуют просмотренным манифестам или ревизиям. Это не проверенный совместной сборкой набор. Лицензии указаны для основных проектов, транзитивные зависимости отдельно не проверялись.

- Toyz, MIT, ревизия d3cbceed — [поддержка языков](https://github.com/Toyz/protoc-gen-nats-micro/blob/d3cbceed5d7e51fb52beef550c98b50f10fc7186/README.md), [руководство](https://github.com/Toyz/protoc-gen-nats-micro/blob/d3cbceed5d7e51fb52beef550c98b50f10fc7186/TYPESCRIPT.md), [клиент](https://github.com/Toyz/protoc-gen-nats-micro/blob/d3cbceed5d7e51fb52beef550c98b50f10fc7186/tools/protoc-gen-nats-micro/generator/templates/ts/client.ts.tmpl#L100-L154), [сервер](https://github.com/Toyz/protoc-gen-nats-micro/blob/d3cbceed5d7e51fb52beef550c98b50f10fc7186/tools/protoc-gen-nats-micro/generator/templates/ts/service.ts.tmpl#L117-L208).
- nRPC, Apache-2.0, ревизия a75b8453 — [генератор Go](https://github.com/nats-rpc/nrpc/blob/a75b8453a7fe72feb622372b98367c112ce69bab/protoc-gen-nrpc/main.go#L290-L355), [кодирование ошибок](https://github.com/nats-rpc/nrpc/blob/a75b8453a7fe72feb622372b98367c112ce69bab/nrpc.go#L65-L120).
- ts-proto 2.25.7, Apache-2.0 — [режимы](https://github.com/stephenh/ts-proto/blob/94eacede10a97b83dda7c8c0cf52c03a4110ece2/src/options.ts), [обычный клиент](https://github.com/stephenh/ts-proto/blob/94eacede10a97b83dda7c8c0cf52c03a4110ece2/src/generate-services.ts), [grpc-js](https://github.com/stephenh/ts-proto/blob/94eacede10a97b83dda7c8c0cf52c03a4110ece2/src/generate-grpc-js.ts). [grpc-js 1.13.4](https://github.com/grpc/grpc-node/blob/d66661e26325df4044386529a167559601692ec0/packages/grpc-js/package.json), Apache-2.0. NestJS 12.0.0, MIT — [ClientNats](https://github.com/nestjs/nest/blob/ae947f4d266fce1cc198a70fb145b73a69748d55/packages/microservices/client/client-nats.ts), [ClientGrpc](https://github.com/nestjs/nest/blob/ae947f4d266fce1cc198a70fb145b73a69748d55/packages/microservices/client/client-grpc.ts).
- NATS, Apache-2.0 — [nats-core 3.5.0](https://github.com/nats-io/nats.js/blob/343dfe5fa81fd5bd44fd236747f94b8eb6370a86/core/src/nats.ts#L350-L430), [async-nats 0.53.0](https://github.com/nats-io/nats.rs/blob/cb32876970b63e55710cc3871e37e48df8eb1f06/async-nats/src/client.rs), [ответы service](https://github.com/nats-io/nats.rs/blob/cb32876970b63e55710cc3871e37e48df8eb1f06/async-nats/src/service/mod.rs#L793-L835), [тип кода](https://github.com/nats-io/nats.rs/blob/cb32876970b63e55710cc3871e37e48df8eb1f06/async-nats/src/service/error.rs#L23), [JetStream](https://docs.nats.io/nats-concepts/jetstream).
- tonic и tonic-prost-build 0.14.11, MIT — [сборка](https://github.com/grpc/grpc-rust/blob/ab9cc708ddfc447296b7b563f19df389bc8ee88d/tonic-prost-build/src/lib.rs), [сервер](https://github.com/grpc/grpc-rust/blob/ab9cc708ddfc447296b7b563f19df389bc8ee88d/examples/src/helloworld/server.rs), [клиент](https://github.com/grpc/grpc-rust/blob/ab9cc708ddfc447296b7b563f19df389bc8ee88d/examples/src/helloworld/client.rs). [prost 0.14.6](https://github.com/tokio-rs/prost), Apache-2.0, [ServiceGenerator](https://docs.rs/prost-build/latest/prost_build/trait.ServiceGenerator.html).
- [Статусы gRPC](https://grpc.io/docs/guides/status-codes/), [дедлайны](https://grpc.io/docs/guides/deadlines/), [совместимость Protobuf](https://protobuf.dev/programming-guides/proto3/), [API плагинов](https://protobuf.dev/reference/cpp/api-docs/google.protobuf.compiler.plugin.pb/), [генерация Buf](https://buf.build/docs/generate/), [правила проверки](https://buf.build/docs/breaking/rules/).
