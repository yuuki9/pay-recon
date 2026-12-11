-- order-api 소유 스키마. 정산 쪽 테이블은 settlement-worker의 마이그레이션이 만든다.
-- 두 앱이 같은 DB를 쓰지만 flyway 이력 테이블은 각자 따로 가진다(flyway_order_api, flyway_settlement_worker).

create table orders
(
    id             bigserial primary key,
    order_no       varchar(40)  not null,
    seller_id      bigint       not null,
    customer_id    bigint       not null,
    currency       varchar(3)   not null,
    total_amount   bigint       not null,
    item_count     integer      not null,
    items_snapshot text         not null,
    status         varchar(20)  not null,
    placed_at      timestamptz  not null,
    created_at     timestamptz  not null,
    version        bigint       not null default 0
);

alter table orders
    add constraint uk_orders_order_no unique (order_no);

create index ix_orders_seller_placed_at on orders (seller_id, placed_at);

create table outbox_event
(
    id             bigserial primary key,
    event_id       uuid         not null,
    aggregate_type varchar(40)  not null,
    aggregate_id   varchar(64)  not null,
    event_type     varchar(60)  not null,
    payload        text         not null,
    status         varchar(20)  not null,
    attempt_count  integer      not null default 0,
    last_error     text,
    occurred_at    timestamptz  not null,
    published_at   timestamptz
);

alter table outbox_event
    add constraint uk_outbox_event_event_id unique (event_id);

-- 폴러가 "PENDING을 id 오름차순으로" 읽는다. 그 순서를 그대로 인덱스에 둔다.
create index ix_outbox_event_status_id on outbox_event (status, id);
