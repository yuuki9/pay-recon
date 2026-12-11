-- settlement-worker 소유 스키마. order-api의 orders/outbox_event는 건드리지 않는다.
-- flyway 이력 테이블은 앱마다 따로 쓴다(flyway_settlement_worker).

create table processed_event
(
    id             bigserial primary key,
    consumer_group varchar(80) not null,
    event_id       uuid        not null,
    order_no       varchar(40) not null,
    processed_at   timestamptz not null,
    expires_at     timestamptz not null
);

-- 중복 소비를 막는 실제 제약. 서비스 코드의 exists() 확인은 빠른 경로일 뿐이다.
alter table processed_event
    add constraint uk_processed_event_group_event unique (consumer_group, event_id);

create index ix_processed_event_expires_at on processed_event (expires_at);

create table settlement
(
    id              bigserial primary key,
    seller_id       bigint      not null,
    settlement_date date        not null,
    currency        varchar(3)  not null,
    gross_amount    bigint      not null default 0,
    fee_amount      bigint      not null default 0,
    net_amount      bigint      not null default 0,
    order_count     integer     not null default 0,
    status          varchar(20) not null,
    version         bigint      not null default 0
);

alter table settlement
    add constraint uk_settlement_seller_date unique (seller_id, settlement_date, currency);

create table ledger_entry
(
    id              bigserial primary key,
    order_no        varchar(40) not null,
    seller_id       bigint      not null,
    entry_type      varchar(20) not null,
    amount          bigint      not null,
    currency        varchar(3)  not null,
    settlement_date date        not null,
    source_event_id uuid        not null,
    occurred_at     timestamptz not null,
    created_at      timestamptz not null
);

-- 같은 이벤트가 같은 종류의 원장 행을 두 번 만들지 못하게 한다.
alter table ledger_entry
    add constraint uk_ledger_entry_source unique (source_event_id, entry_type);

create index ix_ledger_entry_date on ledger_entry (settlement_date);
create index ix_ledger_entry_order_no on ledger_entry (order_no);

create table recon_report
(
    id                   bigserial primary key,
    recon_date           date         not null,
    pg_file_name         varchar(200) not null,
    status               varchar(20)  not null,
    matched_count        integer      not null default 0,
    mismatch_count       integer      not null default 0,
    auto_corrected_count integer      not null default 0,
    manual_review_count  integer      not null default 0,
    started_at           timestamptz  not null,
    finished_at          timestamptz
);

alter table recon_report
    add constraint uk_recon_report_date unique (recon_date);

create table recon_discrepancy
(
    id               bigserial primary key,
    report_id        bigint      not null,
    order_no         varchar(40) not null,
    discrepancy_type varchar(30) not null,
    ledger_amount    bigint,
    pg_amount        bigint,
    resolution       varchar(20) not null,
    detail           varchar(500),
    created_at       timestamptz not null
);

alter table recon_discrepancy
    add constraint fk_recon_discrepancy_report foreign key (report_id) references recon_report (id);

create index ix_recon_discrepancy_report on recon_discrepancy (report_id);
