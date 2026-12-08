package com.cardshop.trade.engine.infrastructure.persistence;

import com.cardshop.trade.engine.domain.order.LegacyOrderStatusCode;
import com.cardshop.trade.engine.domain.order.VoucherUseState;
import com.cardshop.trade.engine.infrastructure.persistence.mapper.MinisoCouponGuardMapper;
import com.cardshop.trade.engine.infrastructure.persistence.mapper.MinisoReceiptMapper;
import com.cardshop.trade.engine.infrastructure.persistence.mapper.MinisoWriteOffEventMapper;
import java.time.Clock;
import java.time.LocalDateTime;
import java.time.ZoneOffset;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.transaction.PlatformTransactionManager;
import org.springframework.transaction.TransactionDefinition;
import org.springframework.transaction.support.TransactionTemplate;

/** 名创引擎归属的门店退款事务，不调用主动失效或资金路径。见《交行直充业务系统详细设计》9.8。 */
public class MinisoStoreRefundTransactions {
    private static final ZoneOffset BEIJING = ZoneOffset.ofHours(8);
    private static final int TIMEOUT_SECONDS = 3;
    private static final int AVAILABLE = 1, REDEEMED = 2, VOID = 3;
    private static final int RECEIPT_UNUSED = 0, RECEIPT_USED = 1;
    private final JdbcTemplate jdbc;
    private final MinisoWriteOffOrderLocks locks;
    private final MinisoWriteOffEventMapper events;
    private final MinisoReceiptMapper receipts;
    private final TransactionTemplate tx;
    private final Clock clock;

    public MinisoStoreRefundTransactions(JdbcTemplate jdbc, MinisoWriteOffEventMapper events,
            MinisoReceiptMapper receipts, MinisoCouponGuardMapper guards, PlatformTransactionManager tm, Clock clock) {
        this.jdbc = jdbc;
        this.events = events;
        this.receipts = receipts;
        this.locks = new MinisoWriteOffOrderLocks(events, receipts, guards);
        this.clock = clock;
        tx = new TransactionTemplate(tm);
        tx.setPropagationBehavior(TransactionDefinition.PROPAGATION_REQUIRES_NEW);
        tx.setIsolationLevel(TransactionDefinition.ISOLATION_READ_COMMITTED);
        tx.setTimeout(TIMEOUT_SECONDS);
    }

    /** 返回 true 时事务已提交。较晚核销证据只能确认历史，不能改写券态。存储异常回滚并脱敏上抛。 */
    public boolean commit(long eventId, String order, String org, int batch, Long laterUseMs, String laterUseOrder) {
        try {
            return Boolean.TRUE.equals(tx.execute(status -> apply(eventId, order, org, batch, laterUseMs, laterUseOrder)));
        } catch (RuntimeException error) {
            throw MinisoWriteOffFailures.storage(error);
        }
    }

    private boolean apply(long eventId, String order, String org, int batch, Long laterUseMs, String laterUseOrder) {
        // 普通读仅定位券码，不能先锁退款流水再反向锁主单。guard 之后按 RC 复核是否存在旧凭据。
        var coupons = jdbc.queryForList("select coupon_code from mc_miniso_refund_event where id=?"
                + " and tenant_code='MINISO' and channel_code='MINISO'", String.class, eventId);
        if (coupons.isEmpty()) return false;
        String coupon = coupons.getFirst();
        var now = LocalDateTime.ofInstant(clock.instant(), BEIJING);
        var owned = locks.lock(order, coupon, now);
        if (owned == null || !order.equals(owned.order().orderId()) || !org.equals(owned.order().orgCode())
                || batch != owned.receipt().batchId()) return false;
        if (jdbc.queryForObject("select count(*) from mc_order where order_Id=? and trade_engine_owned=1"
                + " and (data_status is null or data_status<>'SUPPLY_COUPON_V1')", Integer.class, order) != 1
                || Boolean.TRUE.equals(jdbc.queryForObject("select exists(select 1 from mc_batch_record"
                + " where coupon_code=? or order_no=?)", Boolean.class, coupon, order))) return false;

        var facts = jdbc.query("select coupon_code,refund_time,target_state,status,completed_at,route_target,order_id,org_code"
                        + " from mc_miniso_refund_event where id=? and tenant_code='MINISO' and channel_code='MINISO' for update",
                (row, n) -> new Refund(row.getString(1), row.getObject(2, LocalDateTime.class), row.getInt(3),
                        row.getString(4), row.getObject(5, LocalDateTime.class), row.getString(6), row.getString(7), row.getString(8)), eventId);
        if (facts.isEmpty() || !coupon.equals(facts.getFirst().coupon())) return false;
        var fact = facts.getFirst();
        if (fact.completed() != null) {
            return ("APPLIED".equals(fact.status()) || "VERIFIED_HISTORY".equals(fact.status()))
                    && "NEW_ENGINE".equals(fact.route()) && order.equals(fact.order()) && org.equals(fact.org());
        }
        if (fact.target() != AVAILABLE && fact.target() != VOID) return false;
        if (Boolean.TRUE.equals(jdbc.queryForObject("select exists(select 1 from mc_miniso_refund_event"
                        + " where coupon_code=? and refund_time=? and target_state<>? and completed_at is not null)",
                Boolean.class, coupon, fact.time(), fact.target()))) return false;

        var watermarks = jdbc.query("select business_time,time_precision,voucher_state,route_target,order_id,org_code"
                        + " from mc_miniso_coupon_watermark where coupon_code=? for update",
                (row, n) -> new Watermark(row.getObject(1, LocalDateTime.class), "SECOND".equals(row.getString(2)),
                        row.getInt(3), row.getString(4), row.getString(5), row.getString(6)), coupon);
        var watermark = watermarks.isEmpty() ? null : watermarks.getFirst();
        boolean historical = laterUseMs != null;
        if (historical && (laterUseOrder == null || laterUseOrder.isBlank()
                || laterUseMs <= fact.time().toInstant(BEIJING).toEpochMilli())) return false;
        boolean overlaps = false;
        if (watermark != null) {
            if (!"NEW_ENGINE".equals(watermark.route()) || !order.equals(watermark.order()) || !org.equals(watermark.org())) return false;
            if (!watermark.seconds() && watermark.time().equals(fact.time())) {
                if (watermark.state() != fact.target()) return false;
                historical = true;
            } else {
                historical |= watermark.time().isAfter(fact.time());
                overlaps = watermark.seconds() && sameSecond(watermark.time(), fact.time());
            }
        }
        // 凭据上的首次核销为秒级历史证据；只清除扩展的“当前核销时间”，保留旧保护使用的凭据时间。
        var used = receipts.useTime(order);
        if (used != null) {
            historical |= used.isAfter(fact.time());
            overlaps |= sameSecond(used, fact.time());
        }
        if (!historical) {
            if (overlaps || owned.order().orderStatus() != LegacyOrderStatusCode.SUCCESS.code()
                    || Boolean.TRUE.equals(events.terminalDecisionPresent(order))) return false;
            var projection = jdbc.queryForObject("select voucher_use_state,voucher_invalid_time,dispatch_status"
                            + " from recharge_order_ext where order_id=?",
                    (row, n) -> new Projection(row.getString(1), row.getObject(2) != null, row.getString(3)), order);
            int current = switch (owned.receipt().couponStatus()) {
                case RECEIPT_UNUSED -> AVAILABLE;
                case RECEIPT_USED -> REDEEMED;
                case VOID -> VOID;
                default -> 0;
            };
            String state = projection.state();
            if (projection.invalidated() || !"SUCCESS".equals(projection.dispatch()) || current == 0
                    || !(Integer.toString(current).equals(state) || (current == AVAILABLE && (state == null || state.isEmpty())))
                    || (watermark == null ? current == VOID || (current == REDEEMED && used == null) : watermark.state() != current)) return false;

            if (current != fact.target()) one(receipts.updateStatus(order, fact.target() == AVAILABLE ? RECEIPT_UNUSED : VOID));
            one(jdbc.update("update recharge_order_ext set voucher_use_state=?,voucher_use_time=null,updated_at=?"
                            + " where order_id=? and org_code=? and voucher_invalid_time is null",
                    fact.target() == AVAILABLE ? VoucherUseState.UNUSED.code() : VoucherUseState.CANCELLED.code(), now, order, org));
            String ref = Long.toString(eventId);
            if (watermark == null) {
                one(jdbc.update("insert into mc_miniso_coupon_watermark(coupon_code,event_source,event_ref,business_time,"
                                + "time_precision,voucher_state,route_target,order_id,org_code) values(?,'REFUND',?,?,'MILLISECOND',?,'NEW_ENGINE',?,?)",
                        coupon, ref, fact.time(), fact.target(), order, org));
            } else {
                one(jdbc.update("update mc_miniso_coupon_watermark set event_source='REFUND',event_ref=?,business_time=?,"
                                + "time_precision='MILLISECOND',voucher_state=?,version=version+1 where coupon_code=?",
                        ref, fact.time(), fact.target(), coupon));
            }
        }
        one(jdbc.update("update mc_miniso_refund_event set status=?,route_target='NEW_ENGINE',order_id=?,org_code=?,"
                        + "verified_at=?,completed_at=?,failure_code=null where id=? and completed_at is null",
                historical ? "VERIFIED_HISTORY" : "APPLIED", order, org, now, now, eventId));
        return true;
    }

    private static boolean sameSecond(LocalDateTime second, LocalDateTime time) {
        return !time.isBefore(second) && time.isBefore(second.plusSeconds(1));
    }

    private static void one(int rows) {
        if (rows != 1) throw new IllegalStateException("MINISO refund expected one owned row");
    }

    private record Refund(String coupon, LocalDateTime time, int target, String status, LocalDateTime completed,
                          String route, String order, String org) {}
    private record Watermark(LocalDateTime time, boolean seconds, int state, String route, String order, String org) {}
    private record Projection(String state, boolean invalidated, String dispatch) {}
}
