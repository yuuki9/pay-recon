-- ============================================================================
-- 정합성 불변식 검증
--
-- 대상: order-api 와 settlement-worker 가 함께 쓰는 단일 Postgres
--       (docker-compose.yml 의 postgres 서비스 하나, DB 이름·사용자는 컨테이너 환경변수)
--
-- 실행:
--   docker compose --profile app exec -T postgres psql -X -v ON_ERROR_STOP=1 \
--     -U <DB_USER> -d <DB_NAME> \
--     -v fee_rate=0.033 -v http_201=<k6 가 받은 201 건수> \
--     [-v neg_date=<대조군 날짜> -v neg_order=<대조군 주문번호>] \
--     -f - < scripts/verify-consistency.sql
--   (scripts/spike-run.sh 가 이 호출을 대신한다. 아래 변수는 모두 생략 가능하다.)
--
-- 출력: 검사별 PASS/FAIL/SKIP 표, 마지막 줄에 "SUMMARY failures=N checks=M skipped=K".
--       FAIL 이 하나라도 있으면 DO 블록이 예외를 던져 psql 종료 코드가 0이 아니게 된다.
--
-- 근거 코드(금액식·정산일·이벤트 계약):
--   settlement-worker/.../application/SettlementService.kt  (apply, settlementDateOf)
--   settlement-worker/.../domain/FeePolicy.kt               (HALF_UP 반올림)
--   settlement-worker/.../domain/Settlement.kt              (gross/fee/net/order_count 누적)
--   settlement-worker/.../domain/LedgerEntry.kt             (SALE +, FEE -)
--   order-api/.../application/OrderService.kt               (주문 + 아웃박스 한 트랜잭션)
-- ============================================================================

\set ON_ERROR_STOP on
\pset pager off
set client_min_messages = warning;

\if :{?fee_rate}
\else
  \set fee_rate 0.033
\endif
\if :{?http_201}
\else
  \set http_201 -1
\endif
\if :{?neg_date}
\else
  \set neg_date 0001-01-01
\endif

-- 결과를 모으는 임시 테이블과 헬퍼 함수. 세션 안에서만 산다.
drop table if exists _verify_check;

create temp table _verify_check
(
    no       int,
    name     text,
    expected text,
    actual   text,
    verdict  text,
    note     text
);

create or replace function pg_temp.vr(
    p_no int, p_name text, p_ok boolean, p_expected text, p_actual text, p_note text default null
) returns void
    language sql
as
$$
insert into pg_temp._verify_check (no, name, expected, actual, verdict, note)
values (p_no, p_name, p_expected, p_actual, case when p_ok then 'PASS' else 'FAIL' end, p_note);
$$;

-- ---------------------------------------------------------------------------
-- 기준 수치를 한 번에 모은다. 각 검사는 이 표만 읽어 판정한다.
-- ---------------------------------------------------------------------------
drop table if exists _m;

create temp table _m as
select (select count(*) from orders)                                                              as orders_cnt,
       (select count(*) from outbox_event)                                                        as outbox_cnt,
       (select count(*) from outbox_event where status = 'PENDING')                                as outbox_pending,
       (select count(*) from outbox_event where status = 'PUBLISHED')                              as outbox_published,
       (select count(*) from outbox_event where status = 'DEAD')                                   as outbox_dead,
       (select count(*) from outbox_event where attempt_count > 0)                                 as outbox_retried,
       (select count(distinct aggregate_id) from outbox_event)                                     as outbox_distinct_agg,
       (select count(*)
        from outbox_event e
        where not exists (select 1 from orders o where o.order_no = e.aggregate_id))               as outbox_orphan_cnt,
       (select count(*)
        from orders o
        where not exists (select 1 from outbox_event e where e.aggregate_id = o.order_no))          as orders_without_outbox,
       (select count(*) from processed_event)                                                      as processed_cnt,
       (select count(*) from (select distinct consumer_group, event_id from processed_event) d)    as processed_distinct,
       (select count(*) from ledger_entry where entry_type = 'SALE')                               as sale_cnt,
       (select count(*) from ledger_entry where entry_type = 'FEE')                                as fee_cnt,
       (select count(*) from ledger_entry where entry_type = 'ADJUSTMENT')                         as adjust_cnt,
       (select count(*)
        from (select source_event_id
              from ledger_entry
              where entry_type in ('SALE', 'FEE')
              group by source_event_id
              having count(*) filter (where entry_type = 'SALE') <> 1
                  or count(*) filter (where entry_type = 'FEE') <> 1) bad)                         as ledger_bad_event_cnt,
       (select count(*)
        from ledger_entry l
        where l.entry_type in ('SALE', 'FEE')
          and not exists (select 1 from processed_event p where p.event_id = l.source_event_id))   as ledger_orphan_event_cnt,
       (select count(*)
        from orders o
        where not exists (select 1 from ledger_entry l
                          where l.order_no = o.order_no and l.entry_type = 'SALE'))                  as orders_without_sale,
       (select count(*)
        from orders o
        where not exists (select 1 from ledger_entry l
                          where l.order_no = o.order_no and l.entry_type = 'FEE'))                   as orders_without_fee,
       (select count(*)
        from ledger_entry l
        where l.entry_type = 'SALE'
          and not exists (select 1 from orders o where o.order_no = l.order_no))                   as sale_orphan_cnt,
       (select count(*)
        from ledger_entry l
        where l.entry_type = 'FEE'
          and not exists (select 1 from orders o where o.order_no = l.order_no))                   as fee_orphan_cnt,
       -- 주문과 원장 SALE 행의 필드 일치: 금액·셀러·통화·정산일(KST 날짜)
       (select count(*)
        from orders o
                 join ledger_entry l on l.order_no = o.order_no and l.entry_type = 'SALE'
        where l.amount <> o.total_amount
           or l.seller_id <> o.seller_id
           or l.currency <> o.currency
           or l.settlement_date <> (o.placed_at at time zone 'Asia/Seoul')::date)                  as sale_field_mismatch_cnt,
       -- 수수료: FeePolicy 는 BigDecimal(total) * fee_rate 를 원 단위 HALF_UP 으로 반올림한다.
       -- Postgres 의 round(numeric) 도 0에서 먼 쪽으로 반올림하므로 양수 금액에서 같은 값이다.
       (select count(*)
        from orders o
                 join ledger_entry l on l.order_no = o.order_no and l.entry_type = 'FEE'
        where l.amount <> -round(o.total_amount * :fee_rate))                                     as fee_amount_mismatch_cnt,
       -- settlement 집계가 원장 합계와 같은가 (gross = SALE 합, fee = -FEE 합, net = gross - fee)
       (select count(*)
        from (select seller_id,
                     settlement_date,
                     currency,
                     sum(case when entry_type = 'SALE' then amount else 0 end)  as gross,
                     sum(case when entry_type = 'FEE' then -amount else 0 end)  as fee,
                     sum(case when entry_type = 'SALE' then 1 else 0 end)       as order_count
              from ledger_entry
              where entry_type in ('SALE', 'FEE')
              group by seller_id, settlement_date, currency) a
                 full join settlement s
                           on s.seller_id = a.seller_id
                               and s.settlement_date = a.settlement_date
                               and s.currency = a.currency
        where a.seller_id is null
           or s.id is null
           or s.gross_amount <> a.gross
           or s.fee_amount <> a.fee
           or s.net_amount <> a.gross - a.fee
           or s.order_count <> a.order_count)                                                     as settlement_mismatch_cnt,
       (select coalesce(sum(order_count), 0)::bigint from settlement)                             as settlement_order_count,
       (select count(*) from settlement)                                                          as settlement_cnt;

-- vr() 호출은 빈 행만 돌려주므로 결과 행 출력을 끈다(마지막 표에서 다시 켠다).
\pset tuples_only on

-- ---------------------------------------------------------------------------
-- 0. 데이터가 있는가 (0 = 0 으로 통과하는 것을 막기 위해 먼저 본다)
-- ---------------------------------------------------------------------------
select pg_temp.vr(10, '주문 데이터가 있다(빈 DB 가 아니다)',
                  (select orders_cnt > 0 from _m), 'orders >= 1',
                  (select 'orders=' || orders_cnt from _m),
                  '0건이면 부하가 전혀 성공하지 못한 것이다. 이 경우 아래 검사는 의미가 없다.');

-- ---------------------------------------------------------------------------
-- 1. 주문 수 = OrderPlaced 아웃박스 수 (주문당 정확히 1건)
-- ---------------------------------------------------------------------------
select pg_temp.vr(11, '주문 수 = 아웃박스 수',
                  (select orders_cnt = outbox_cnt from _m), 'orders = outbox_event',
                  (select format('orders=%s, outbox=%s', orders_cnt, outbox_cnt) from _m));

select pg_temp.vr(12, '주문 1건당 아웃박스 정확히 1건(고아·누락 0)',
                  (select outbox_orphan_cnt = 0 and orders_without_outbox = 0
                          and outbox_distinct_agg = outbox_cnt from _m),
                  '고아 outbox=0, outbox 없는 주문=0, distinct aggregate_id=전체',
                  (select format('고아=%s, 누락=%s, distinct=%s, 전체=%s',
                                 outbox_orphan_cnt, orders_without_outbox, outbox_distinct_agg, outbox_cnt) from _m));

-- ---------------------------------------------------------------------------
-- 2. 아웃박스 전량 발행 (드레인 후 기준)
-- ---------------------------------------------------------------------------
select pg_temp.vr(20, '아웃박스 PENDING = 0 (전부 발행됨)',
                  (select outbox_pending = 0 from _m), 'PENDING=0',
                  (select format('PENDING=%s, PUBLISHED=%s', outbox_pending, outbox_published) from _m),
                  '0이 아니면 폴러가 밀렸거나 브로커 발행이 막힌 것이다.');

select pg_temp.vr(21, '아웃박스 DEAD = 0 (재시도 한도 초과 없음)',
                  (select outbox_dead = 0 from _m), 'DEAD=0',
                  (select format('DEAD=%s, 재시도 발생=%s', outbox_dead, outbox_retried) from _m),
                  'DEAD 는 영영 발행되지 않는 이벤트다. 남아 있으면 정산에서 빠진 주문이 생긴다.');

select pg_temp.vr(22, '발행 완료 수 = 전체 아웃박스 수',
                  (select outbox_published = outbox_cnt from _m), 'PUBLISHED = 전체',
                  (select format('PUBLISHED=%s, 전체=%s', outbox_published, outbox_cnt) from _m));

-- ---------------------------------------------------------------------------
-- 3. 멱등 소비: 처리 기록 중복 없음, 이벤트당 원장 2행(SALE 1 + FEE 1)
-- ---------------------------------------------------------------------------
select pg_temp.vr(30, 'processed_event 중복 없음(consumer_group, event_id)',
                  (select processed_cnt = processed_distinct from _m),
                  '전체 = distinct',
                  (select format('전체=%s, distinct=%s', processed_cnt, processed_distinct) from _m),
                  '유니크 제약 uk_processed_event_group_event 가 막는 값이다. 여기서 FAIL 이면 제약이 없는 DB 이다.');

select pg_temp.vr(31, '처리된 이벤트 수 = 주문 수 (유실·중복 반영 없음)',
                  (select processed_cnt = orders_cnt from _m), 'processed = orders',
                  (select format('processed=%s, orders=%s', processed_cnt, orders_cnt) from _m),
                  '소비자 장애 주입 후 이 값이 맞아야 "한 번도 빠지지도, 두 번 잡히지도 않았다"고 말할 수 있다.');

select pg_temp.vr(32, '이벤트 1건당 원장은 SALE 1행 + FEE 1행',
                  (select ledger_bad_event_cnt = 0 and sale_cnt = processed_cnt and fee_cnt = processed_cnt from _m),
                  '이벤트당 SALE=1, FEE=1',
                  (select format('SALE=%s, FEE=%s, processed=%s, 2행이 아닌 이벤트=%s',
                                 sale_cnt, fee_cnt, processed_cnt, ledger_bad_event_cnt) from _m));

select pg_temp.vr(33, '원장 이벤트가 모두 처리 기록과 연결됨(고아 원장 0)',
                  (select ledger_orphan_event_cnt = 0 from _m), '고아 원장=0',
                  (select format('고아 원장=%s, ADJUSTMENT(대사 보정)=%s',
                                 ledger_orphan_event_cnt, adjust_cnt) from _m),
                  'ADJUSTMENT 는 대사가 만든 보정 행이라 processed_event 에 없는 것이 정상이다(검사에서 제외).');

-- ---------------------------------------------------------------------------
-- 4. 금액 정합
--     주문 total_amount → 원장 SALE(+total), FEE(-round(total*fee_rate))
--     → settlement.gross = Σ SALE, fee = Σ(-FEE), net = gross - fee, order_count = 주문 수
-- ---------------------------------------------------------------------------
select pg_temp.vr(40, '모든 주문에 원장 SALE 1행, 고아 SALE 0',
                  (select orders_without_sale = 0 and sale_orphan_cnt = 0 from _m), '누락=0, 고아=0',
                  (select format('SALE 없는 주문=%s, 주문 없는 SALE=%s', orders_without_sale, sale_orphan_cnt) from _m));

select pg_temp.vr(41, 'SALE 금액·셀러·통화·정산일이 주문과 일치',
                  (select sale_field_mismatch_cnt = 0 from _m), '불일치=0',
                  (select format('불일치 행=%s', sale_field_mismatch_cnt) from _m),
                  '정산일은 주문 시각의 Asia/Seoul 날짜다(SettlementService.settlementDateOf).');

select pg_temp.vr(42, 'FEE = -round(total_amount × ' || :'fee_rate' || ') (HALF_UP)',
                  (select fee_amount_mismatch_cnt = 0 and orders_without_fee = 0 and fee_orphan_cnt = 0 from _m),
                  '금액 불일치=0, FEE 누락=0',
                  (select format('금액 불일치=%s, FEE 없는 주문=%s, 주문 없는 FEE=%s',
                                 fee_amount_mismatch_cnt, orders_without_fee, fee_orphan_cnt) from _m),
                  'FeePolicy: BigDecimal(total).multiply(fee_rate).setScale(0, HALF_UP). 양수 금액에서 Postgres round(numeric) 와 같다.');

select pg_temp.vr(43, 'settlement 집계 = 원장 합계(gross/fee/net/order_count)',
                  (select settlement_mismatch_cnt = 0 from _m), '불일치 셀러·날짜=0',
                  (select format('불일치 그룹=%s, settlement 행=%s', settlement_mismatch_cnt, settlement_cnt) from _m),
                  'Settlement.addSale 이 gross/fee/net/orderCount 를 증분 누적한 결과와 같아야 한다.');

select pg_temp.vr(44, 'settlement.order_count 합 = 주문 수',
                  (select settlement_order_count = orders_cnt from _m), '합계 = orders',
                  (select format('합계=%s, orders=%s', settlement_order_count, orders_cnt) from _m));

-- ---------------------------------------------------------------------------
-- 5. 대사(원장 ↔ PG CSV)
--    5-1 정상: 날짜별 COMPLETED 리포트, mismatch 0, discrepancy 0, matched = 원장 주문 수
--    5-2 대조군: 일부러 어긋나게 한 1건을 실제로 잡았는가 (가짜 통과 방지)
-- ---------------------------------------------------------------------------
drop table if exists _recon;

create temp table _recon as
with d as (select distinct settlement_date as dt from ledger_entry where entry_type = 'SALE'),
     q as (select d.dt,
                  r.id                                                   as report_id,
                  r.status                                               as status,
                  r.matched_count                                        as matched_count,
                  r.mismatch_count                                       as mismatch_count,
                  r.auto_corrected_count                                 as auto_corrected_count,
                  r.manual_review_count                                  as manual_review_count,
                  (select count(*) from recon_discrepancy x where x.report_id = r.id) as disc_cnt,
                  (select count(distinct l.order_no)
                   from ledger_entry l
                   where l.entry_type = 'SALE'
                     and l.settlement_date = d.dt)                       as ledger_orders
           from d
                    left join recon_report r on r.recon_date = d.dt)
select *
from q;

select pg_temp.vr(50, '원장 날짜마다 대사 리포트가 COMPLETED',
                  (select count(*) = count(report_id) filter (where status = 'COMPLETED') from _recon
                   where dt <> :'neg_date'::date),
                  '날짜 수 = COMPLETED 수',
                  (select format('날짜=%s, COMPLETED=%s', count(*),
                                 count(report_id) filter (where status = 'COMPLETED'))
                   from _recon where dt <> :'neg_date'::date),
                  'scripts/spike-run.sh 가 원장의 날짜별로 force 재대사를 돌린다.');

select pg_temp.vr(51, '정상 대사: mismatch 0, discrepancy 0, matched = 원장 주문 수',
                  (select coalesce(sum(mismatch_count), 0) = 0
                          and coalesce(sum(disc_cnt), 0) = 0
                          and count(*) filter (where matched_count <> ledger_orders) = 0
                          from _recon where dt <> :'neg_date'::date),
                  'mismatch=0, discrepancy=0, matched=주문 수',
                  (select format('mismatch 합=%s, discrepancy=%s, matched 불일치 날짜=%s',
                                 coalesce(sum(mismatch_count), 0), coalesce(sum(disc_cnt), 0),
                                 count(*) filter (where matched_count <> ledger_orders))
                   from _recon where dt <> :'neg_date'::date),
                  'PG CSV 는 하네스가 원장 SALE 에서 만들었다. 여기서 0이 아니면 대사 경로 자체가 깨진 것이다.');

\if :{?neg_order}
select pg_temp.vr(52, '대조군: 어긋난 1건을 실제로 잡아냈다',
                  (select disc_cnt = 1 from _recon where dt = :'neg_date'::date),
                  'discrepancy = 1',
                  (select format('discrepancy=%s, 별칭 order_no=%s', disc_cnt, :'neg_order') from _recon
                   where dt = :'neg_date'::date),
                  'PG CSV 한 줄의 금액을 +1 해서 대사를 돌린 결과다. 0건이면 대사가 "항상 0건"이라고 답하는 가짜 통과다.');

select pg_temp.vr(53, '대조군: 불일치 상세가 AMOUNT_MISMATCH 이고 차액이 +1',
                  (exists (select 1
                           from recon_discrepancy x
                                    join recon_report r on r.id = x.report_id
                           where r.recon_date = :'neg_date'::date
                             and x.discrepancy_type = 'AMOUNT_MISMATCH'
                             and x.order_no = :'neg_order'
                             and x.pg_amount - x.ledger_amount = 1)),
                  'AMOUNT_MISMATCH, 주문번호 일치, pg - 원장 = 1',
                  (select format('type=%s, order_no=%s, 차액=%s',
                                 x.discrepancy_type, x.order_no, x.pg_amount - x.ledger_amount)
                   from recon_discrepancy x
                            join recon_report r on r.id = x.report_id
                   where r.recon_date = :'neg_date'::date
                   limit 1),
                  '금액 불일치는 CorrectionPolicy 가 자동 보정하지 않고 MANUAL_REVIEW 로 남긴다.');

select pg_temp.vr(54, '대조군: matched = 원장 주문 수 - 1, manual_review = 1',
                  (select matched_count = ledger_orders - 1
                          and manual_review_count = 1
                          and auto_corrected_count = 0
                          from _recon where dt = :'neg_date'::date),
                  'matched=주문-1, manual=1, auto=0',
                  (select format('matched=%s(원장 %s), manual=%s, auto=%s',
                                 matched_count, ledger_orders, manual_review_count, auto_corrected_count)
                   from _recon where dt = :'neg_date'::date));
\else
\o /dev/null
insert into pg_temp._verify_check (no, name, expected, actual, verdict, note)
values (52, '대조군: 어긋난 1건을 실제로 잡아냈다', '검증함', '건너뜀', 'SKIP',
        'neg_date/neg_order 를 넘기지 않았다. scripts/spike-run.sh 는 넘긴다.');
\o
\endif

-- ---------------------------------------------------------------------------
-- 6. 클라이언트가 201 을 받은 건수 = DB 주문 수
--    (k6 201 은 "커밋됐다"는 응답이다. 커밋된 주문이 DB 에 없으면 그게 유실이다.)
-- ---------------------------------------------------------------------------
\o /dev/null
insert into pg_temp._verify_check (no, name, expected, actual, verdict, note)
select 60, 'HTTP 201 건수 = DB 주문 수', 'http_201 = orders',
       format('http_201=%s, orders=%s', :http_201, orders_cnt),
       case
           when :http_201 < 0 then 'SKIP'
           when :http_201 = orders_cnt then 'PASS'
           else 'FAIL'
           end,
       case
           when :http_201 < 0 then 'http_201 을 넘기지 않아 건너뜀(--keep-data 이거나 k6 요약이 없다).'
           else '다른 클라이언트가 같은 DB 에 주문을 넣었다면 이 검사는 성립하지 않는다.'
           end
from _m;
\o

-- ---------------------------------------------------------------------------
-- 결과 표
-- ---------------------------------------------------------------------------
\pset tuples_only off
\echo ''
\echo '── 정합성 검사 결과 ─────────────────────────────────────────────────────────'
select no          as "#",
       verdict     as "판정",
       name        as "검사",
       actual      as "실제 값",
       case when verdict in ('FAIL', 'SKIP') then expected end as "기대",
       case when verdict = 'FAIL' then note end              as "힌트"
from _verify_check
order by no;

\pset tuples_only on
select count(*) filter (where verdict = 'FAIL') as failures,
       count(*) filter (where verdict = 'SKIP') as skipped,
       count(*)                                 as checks
from _verify_check \gset
\pset tuples_only off

\echo 'SUMMARY failures=' :failures ' checks=' :checks ' skipped=' :skipped

do
$$
    declare
        n int;
    begin
        select count(*) into n from pg_temp._verify_check where verdict = 'FAIL';
        if n > 0 then
            raise exception '정합성 위반 %건 — 위 표의 FAIL 행과 consistency.txt 를 확인하라.', n;
        end if;
    end
$$;

\echo 'OK: 모든 정합성 불변식 통과'
