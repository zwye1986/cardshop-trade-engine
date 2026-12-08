package com.cardshop.trade.engine.infrastructure.persistence;

import static org.assertj.core.api.Assertions.*;
import static org.mockito.Mockito.*;

import com.cardshop.trade.engine.application.recharge.*;
import com.cardshop.trade.engine.application.v1.crypto.*;
import com.cardshop.trade.engine.infrastructure.persistence.mapper.*;
import com.fasterxml.jackson.databind.ObjectMapper;

import org.apache.ibatis.session.Configuration;
import org.h2.jdbcx.JdbcDataSource;
import org.junit.jupiter.api.*;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import org.junit.jupiter.params.provider.ValueSource;
import org.mybatis.spring.*;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.jdbc.datasource.DataSourceTransactionManager;
import org.springframework.transaction.support.TransactionTemplate;

import java.time.*;
import java.util.*;
import java.util.concurrent.*;
import java.util.zip.CRC32;

/** 真实H2/MyBatis事务验证接收、幂等、恢复及退款防护；参见详细设计9.5。 */
public class MinisoWriteOffPersistenceTest {
    JdbcTemplate jdbc;
    MybatisMinisoWriteOffStore store;
    MinisoReceiptStore receipts;
    MinisoWriteOffProtection protection;
    MinisoWriteOffEventMapper events;
    MinisoReceiptMapper receiptMapper;
    MinisoCouponGuardMapper guards;
    TransactionTemplate tx;
    MutableClock clock;
    V12SigningCredentialStorePort credentials;
    static final LocalDateTime USED = LocalDateTime.of(2026, 10, 17, 9, 29);
    static final String KEY = "AAECAwQFBgcICQoLDA0ODxAREhMUFRYXGBkaGxwdHh8";

    @BeforeEach
    void setup() throws Exception {
        var ds = new JdbcDataSource();
        ds.setURL(
                "jdbc:h2:mem:"
                        + UUID.randomUUID()
                        + ";MODE=MySQL;DATABASE_TO_LOWER=TRUE;DB_CLOSE_DELAY=-1;LOCK_TIMEOUT=1000");
        jdbc = new JdbcTemplate(ds);
        jdbc.execute(
                "CREATE ALIAS CRC32 FOR"
                    + " 'com.cardshop.trade.engine.infrastructure.persistence.MinisoWriteOffPersistenceTest.crc32'");
        jdbc.execute(
                "create table mc_order(order_Id varchar(100) primary key,org_code"
                        + " varchar(64),out_orderId varchar(100),account varchar(64),num"
                        + " int,supplier_channel varchar(32),order_status int,callback_url"
                        + " varchar(500),data_status varchar(32),remark varchar(100),edit_time"
                        + " timestamp,data clob)");
        jdbc.execute(
                "create table recharge_order_ext(order_id varchar(100) primary key,org_code"
                        + " varchar(64),out_order_sn varchar(100),supplier_batch_id"
                        + " varchar(64),persist_status varchar(32),dispatch_status"
                        + " varchar(32),last_error varchar(128),updated_at timestamp,"
                        + "voucher_use_state varchar(1) default '',voucher_use_time timestamp,"
                        + "voucher_invalid_time timestamp,balance_reserved boolean default true,"
                        + "balance_release_authorized_at timestamp,"
                        + "balance_release_event_id varchar(100),balance_release_amount bigint,"
                        + "balance_no_release_decided_at timestamp,balance_no_release_event_id varchar(100))");
        jdbc.execute(
                "create table recharge_miniso_receipt(order_id varchar(100) primary key,org_code"
                        + " varchar(64),batch_id int,coupon_code varchar(128) unique,phone"
                        + " varchar(64),begin_time varchar(19),end_time varchar(19),coupon_status"
                        + " int,use_time timestamp,created_at timestamp default"
                        + " current_timestamp,updated_at timestamp default current_timestamp)");
        jdbc.execute("create table mc_miniso_coupon_guard(coupon_code varchar(128) primary key,"
                + "created_at timestamp not null)");
        jdbc.execute("create table mc_miniso_coupon_watermark(coupon_code varchar(128) primary key,event_source varchar(24),"
                + "event_ref varchar(96),business_time timestamp(3),time_precision varchar(11),voucher_state int,"
                + "route_target varchar(16),order_id varchar(100),org_code varchar(64),version bigint default 1)");
        jdbc.execute("create table mc_miniso_refund_event(id bigint primary key,tenant_code varchar(64),channel_code varchar(64),"
                + "coupon_code varchar(128),refund_time timestamp(3),target_state int,status varchar(24),"
                + "route_target varchar(16),order_id varchar(100),org_code varchar(64),verified_at timestamp(3),"
                + "completed_at timestamp(3),failure_code varchar(64),check(id<>1 or completed_at is null))");
        jdbc.execute("create table mc_miniso_callback_inbox(event_id varchar(96) primary key,"
                + "coupon_code varchar(128) unique not null,use_time timestamp not null,"
                + "status varchar(32) not null,retry_count int not null,next_retry_time timestamp not null,"
                + "version bigint not null,received_at timestamp not null,updated_at timestamp not null)");
        jdbc.execute(
                "create table recharge_miniso_writeoff_event(event_id varchar(80) primary"
                    + " key,coupon_code varchar(128) unique,use_time timestamp,order_id"
                    + " varchar(100),org_code varchar(64),status varchar(24),retry_count"
                    + " int,next_retry_time timestamp,last_error varchar(128),version"
                    + " bigint,received_at timestamp,processed_at timestamp,updated_at timestamp)");
        jdbc.execute(
                "create table recharge_notify_task(task_id varchar(100) primary key,notify_type"
                    + " varchar(32),org_code varchar(64),order_id varchar(100),out_order_sn"
                    + " varchar(100),notify_url varchar(500),biz_status varchar(32),payload"
                    + " clob,status varchar(32),retry_count int,max_retry_count int,next_retry_time"
                    + " timestamp,locked_by varchar(100),locked_until timestamp,last_error"
                    + " varchar(128),created_at timestamp,updated_at timestamp,delivery_channel varchar(32) default 'DIRECT_JSON',route_snapshot clob,encoded_payload clob,claim_version bigint default 0)");
        jdbc.execute(
                "create table recharge_dispatch_outbox(event_id varchar(100) primary key,status"
                        + " varchar(32),locked_until timestamp,last_error varchar(128),updated_at"
                        + " timestamp)");
        var cfg = new Configuration();
        cfg.addMapper(MinisoReceiptMapper.class);
        cfg.addMapper(MinisoWriteOffEventMapper.class);
        cfg.addMapper(MinisoCouponGuardMapper.class);
        cfg.addMapper(MinisoSharedCallbackInboxMapper.class);
        cfg.addMapper(RechargeNotifyTaskMapper.class);
        var factory = new SqlSessionFactoryBean();
        factory.setDataSource(ds);
        factory.setConfiguration(cfg);
        var session = new SqlSessionTemplate(factory.getObject());
        events = session.getMapper(MinisoWriteOffEventMapper.class);
        receiptMapper = session.getMapper(MinisoReceiptMapper.class);
        guards = session.getMapper(MinisoCouponGuardMapper.class);
        clock = new MutableClock();
        var tm = new DataSourceTransactionManager(ds);
        tx = new TransactionTemplate(tm);
        credentials = mock(V12SigningCredentialStorePort.class);
        when(credentials.findCurrent("A39"))
                .thenReturn(Optional.of(new V12SigningCredential("K1", "A39", KEY)));
        var tasks =
                new MybatisRechargeNotifyTaskAdapter(
                        session.getMapper(RechargeNotifyTaskMapper.class),
                        new ObjectMapper(),
                        clock);
        store =
                new MybatisMinisoWriteOffStore(
                        events,
                        receiptMapper,
                        guards,
                        tasks,
                        new V12RedemptionNotifyPayloadSigner(credentials),
                        tm,
                        clock,
                        2,
                        Duration.ofSeconds(60),
                        5);
        protection = new MybatisMinisoWriteOffProtection(events, receiptMapper, guards,
                session.getMapper(MinisoSharedCallbackInboxMapper.class), tm, clock, 5);
        receipts = new MinisoReceiptStore(receiptMapper, guards, clock, () -> protection);
    }

    @Test
    void reliableReceptionDuplicatesAndConflicts() {
        store.accept(notice());
        store.accept(notice());
        assertThat(count("recharge_miniso_writeoff_event")).isEqualTo(1);
        assertThatThrownBy(
                        () ->
                                store.accept(
                                        new MinisoWriteOffNotification("C1", USED.plusSeconds(1))))
                .hasMessage("CONFLICT");
        assertThat(eventStatus()).isEqualTo("INIT");
    }

    @Test
    void firstWriteoffAlreadyQueuedCannotRestoreCouponAfterRefund() {
        seed(0, "https://merchant.invalid/notify");
        store.accept(notice());
        jdbc.update("insert into mc_miniso_coupon_watermark values('C1','REFUND','1',?,'MILLISECOND',1,'NEW_ENGINE','O1','A39',1)",
                USED.plusSeconds(1));
        assertThat(store.processBatch(1, 0, 100, "worker").processed()).isEqualTo(1);
        assertThat(receiptMapper.selectReceipt("O1").couponStatus()).isZero();
        assertThat(count("recharge_notify_task")).isZero();
    }

    @Test
    void storeRefundPreservesOriginalWriteoffAndRollsBackIfCompletionFails() {
        seed(0, "");
        store.accept(notice());
        assertThat(store.processBatch(1, 0, 100, "worker").processed()).isEqualTo(1);
        jdbc.execute("alter table mc_order add trade_engine_owned int default 1 not null");
        jdbc.execute("create table mc_batch_record(order_no varchar(100),coupon_code varchar(128))");
        var worker = new MinisoStoreRefundTransactions(jdbc, events, receiptMapper, guards, tx.getTransactionManager(), clock);
        LocalDateTime refund = USED.plusSeconds(1).plusNanos(321_000_000);
        for (int id = 1; id <= 6; id++) {
            jdbc.update("insert into mc_miniso_refund_event(id,tenant_code,channel_code,coupon_code,refund_time,target_state,status)"
                    + " values(?,'MINISO','MINISO','C1',?,?,'RECEIVED')", id,
                    id == 2 ? USED.plusNanos(500_000_000) : id == 6 ? refund.plusNanos(100_000_000) : refund,
                    id < 4 ? 1 : 3);
        }
        assertThatThrownBy(() -> worker.commit(1, "O1", "A39", 100023, null, null)).isInstanceOf(RuntimeException.class);
        assertThat(receiptMapper.selectReceipt("O1").couponStatus()).isEqualTo(1);
        assertThat(jdbc.queryForObject("select voucher_use_state from recharge_order_ext", String.class)).isEqualTo("2");
        assertThat(count("mc_miniso_coupon_watermark")).isZero();
        assertThat(worker.commit(2, "O1", "A39", 100023, null, null)).isFalse();
        assertThat(worker.commit(2, "O1", "A39", 100023, USED.plusNanos(600_000_000).toInstant(ZoneOffset.ofHours(8)).toEpochMilli(), "B")).isTrue();
        assertThat(count("mc_miniso_coupon_watermark")).isZero();
        assertThat(worker.commit(3, "O1", "wrong-org", 100023, null, null)).isFalse();
        assertThat(worker.commit(3, "O1", "A39", 100024, null, null)).isFalse();
        jdbc.update("update mc_order set trade_engine_owned=0");
        assertThat(worker.commit(3, "O1", "A39", 100023, null, null)).isFalse();
        jdbc.update("update mc_order set trade_engine_owned=1");
        assertThat(worker.commit(3, "O1", "A39", 100023, null, null)).isTrue();
        assertThat(worker.commit(3, "O1", "A39", 100023, null, null)).isTrue();
        assertThat(receiptMapper.selectReceipt("O1").couponStatus()).isZero();
        assertThat(receiptMapper.useTime("O1")).isEqualTo(USED);
        assertThat(jdbc.queryForMap("select voucher_use_state,voucher_use_time,voucher_invalid_time,dispatch_status from recharge_order_ext"))
                .containsEntry("voucher_use_state", "1").containsEntry("voucher_use_time", null)
                .containsEntry("voucher_invalid_time", null).containsEntry("dispatch_status", "SUCCESS");
        assertThat(worker.commit(4, "O1", "A39", 100023, null, null)).isFalse();
        jdbc.update("update mc_miniso_refund_event set refund_time=? where id=5", refund.plusSeconds(1));
        assertThat(worker.commit(5, "O1", "A39", 100023, null, null)).isTrue();
        assertThat(receiptMapper.selectReceipt("O1").couponStatus()).isEqualTo(3);
        assertThat(jdbc.queryForObject("select version from mc_miniso_coupon_watermark", Long.class)).isEqualTo(2L);
        assertThat(jdbc.queryForList("select status from mc_miniso_refund_event order by id", String.class))
                .containsExactly("RECEIVED", "VERIFIED_HISTORY", "APPLIED", "RECEIVED", "APPLIED", "RECEIVED");
        // 模拟锁外查券期间已提交的更新核销水位；T07 才接真实逐轮写入。
        jdbc.update("update mc_miniso_coupon_watermark set event_source='WRITEOFF_ROUND',event_ref='fixture-b',voucher_state=2");
        jdbc.update("update recharge_miniso_receipt set coupon_status=1");
        jdbc.update("update recharge_order_ext set voucher_use_state='2',voucher_use_time=?", refund.plusSeconds(1));
        assertThat(worker.commit(6, "O1", "A39", 100023, null, null)).isTrue();
        assertThat(jdbc.queryForObject("select status from mc_miniso_refund_event where id=6", String.class)).isEqualTo("VERIFIED_HISTORY");
        assertThat(jdbc.queryForObject("select voucher_use_state from recharge_order_ext", String.class)).isEqualTo("2");
        assertThat(jdbc.queryForObject("select event_ref from mc_miniso_coupon_watermark", String.class)).isEqualTo("fixture-b");
        assertThat(eventStatus()).isEqualTo("PROCESSED");
        assertThat(count("recharge_notify_task")).isZero();
    }

    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    void receptionCannotCommitWithoutGuardEvenWhenReceiptIsUnknown(boolean knownReceipt) {
        if (knownReceipt) seed(0, "");
        jdbc.execute("drop table mc_miniso_coupon_guard");
        assertThatThrownBy(() -> store.accept(notice()))
                .isInstanceOf(MinisoWriteOffException.class).hasMessageStartingWith("DB_UNAVAILABLE");
        assertThat(count("recharge_miniso_writeoff_event")).isZero();
    }

    @Test
    void processingCannotRedeemWithoutGuard() {
        seed(0, "");
        store.accept(notice());
        jdbc.execute("drop table mc_miniso_coupon_guard");
        assertThat(store.processBatch(1, 0, 100, "worker").retried()).isEqualTo(1);
        assertThat(status()).isZero();
        assertThat(eventStatus()).isEqualTo("RETRY");
    }

    @Test void bankRedemptionWithBlankUrlCommitsWithoutMerchantSigningKey() throws Exception {
        seed(0, "");
        reset(credentials);
        var route=new MerchantNotifyRoute(NotifyDeliveryChannel.BOCOM_OPENAPI,"A39","r1",
                "https://bank.invalid/api/trade/J_IEP_001_2104/v1","p","app","RSA","key","bank");
        var tasks=new MybatisRechargeNotifyTaskAdapter(
                new SqlSessionTemplate(sqlSessionFactory()).getMapper(RechargeNotifyTaskMapper.class),new ObjectMapper(),clock);
        var preparation=new MerchantNotifyPreparationService((org,url)->Optional.of(route),
                new V1MerchantNotifyPayloadSigner(credentials),new V12RedemptionNotifyPayloadSigner(credentials),clock);
        var bankStore=new MybatisMinisoWriteOffStore(events,receiptMapper,guards,tasks,new V12RedemptionNotifyPayloadSigner(credentials),
                new DataSourceTransactionManager(jdbc.getDataSource()),clock,2,Duration.ofSeconds(60),5,
                MinisoWriteOffObserver.NOOP,preparation);
        bankStore.accept(notice());
        bankStore.processBatch(1,0,10,"worker");
        assertThat(eventStatus()).isEqualTo("PROCESSED");
        assertThat(count("recharge_notify_task")).isEqualTo(1);
        var encoded = new ObjectMapper().readTree(jdbc.queryForObject("select encoded_payload from recharge_notify_task",String.class));
        assertThat(encoded.path("operate_type").asText()).isEqualTo("2");
        assertThat(encoded.path("state_type").asText()).isEqualTo("3");
        assertThat(encoded.path("use_state").asText()).isEqualTo("2");
        verifyNoInteractions(credentials);
    }

    private org.apache.ibatis.session.SqlSessionFactory sqlSessionFactory() throws Exception {
        var cfg=new Configuration(); cfg.addMapper(RechargeNotifyTaskMapper.class);
        var factory=new SqlSessionFactoryBean();factory.setDataSource(jdbc.getDataSource());factory.setConfiguration(cfg);
        return factory.getObject();
    }
    @Test void missingBankRouteRollsBackRedemptionAndRecoversOriginalEventAfterConfigurationReturns() throws Exception {
        seed(0, "");reset(credentials);
        var available=new java.util.concurrent.atomic.AtomicBoolean(false);
        var route=new MerchantNotifyRoute(NotifyDeliveryChannel.BOCOM_OPENAPI,"A39","r1",
                "https://bank.invalid/api/trade/J_IEP_001_2104/v1","p","app","RSA","key","bank");
        var preparation=new MerchantNotifyPreparationService((org,url)->{
            if(!available.get())throw new IllegalStateException("missing bank protocol");return Optional.of(route);
        },new V1MerchantNotifyPayloadSigner(credentials),new V12RedemptionNotifyPayloadSigner(credentials),clock);
        var bankStore=new MybatisMinisoWriteOffStore(events,receiptMapper,guards,
                new MybatisRechargeNotifyTaskAdapter(new SqlSessionTemplate(sqlSessionFactory()).getMapper(RechargeNotifyTaskMapper.class),new ObjectMapper(),clock),
                new V12RedemptionNotifyPayloadSigner(credentials),new DataSourceTransactionManager(jdbc.getDataSource()),clock,3,
                Duration.ofSeconds(60),5,MinisoWriteOffObserver.NOOP,preparation);
        bankStore.accept(notice());bankStore.processBatch(1,0,10,"worker");
        assertThat(count("recharge_miniso_writeoff_event")).isEqualTo(1);
        assertThat(status()).isZero();assertThat(count("recharge_notify_task")).isZero();
        assertThat(eventStatus()).isEqualTo("RETRY");
        available.set(true);clock.advance();bankStore.processBatch(1,0,10,"worker");
        assertThat(eventStatus()).isEqualTo("PROCESSED");assertThat(count("recharge_notify_task")).isEqualTo(1);
        verifyNoInteractions(credentials);
    }

    @Test
    void earlyCallbackRetriesThenAtomicallyGeneratesVerifiableNotification() throws Exception {
        store.accept(notice());
        var firstReceived = jdbc.queryForMap("select * from recharge_miniso_writeoff_event");
        assertThat(firstReceived).containsEntry("version", 0L)
                .containsEntry("order_id", null).containsEntry("org_code", null);
        // 共享桥接与直接入口独立计算时也必须得到该固定ID；参见详细设计9.8。
        assertThat(firstReceived.get("event_id")).isEqualTo(
                "miniso-redeemed-b0aaeb682680689b42205af57a37c3bebabfff008e058402504aa6bd04c23fde");
        assertThat(store.processBatch(1, 0, 100, "worker").retried()).isEqualTo(1);
        assertThat(eventStatus()).isEqualTo("RETRY");
        seed(0, "https://merchant.example/notify");
        clock.advance();
        var retrying = jdbc.queryForMap("select * from recharge_miniso_writeoff_event");
        store.accept(notice());
        assertThat(jdbc.queryForMap("select * from recharge_miniso_writeoff_event")).isEqualTo(retrying);
        assertThat(store.processBatch(1, 0, 100, "worker").processed()).isEqualTo(1);
        assertThat(eventStatus()).isEqualTo("PROCESSED");
        assertThat(jdbc.queryForObject("select received_at from recharge_miniso_writeoff_event", LocalDateTime.class))
                .isEqualTo(((java.sql.Timestamp) firstReceived.get("received_at")).toLocalDateTime());
        assertThat(status()).isEqualTo(1);
        assertThat(jdbc.queryForObject("select voucher_use_state from recharge_order_ext", String.class))
                .isEqualTo("2");
        assertThat(jdbc.queryForObject("select voucher_use_time from recharge_order_ext", java.sql.Timestamp.class)
                .toLocalDateTime()).isEqualTo(LocalDateTime.parse("2026-10-17T09:29:00"));
        assertThat(count("recharge_notify_task")).isEqualTo(1);
        var payload =
                new ObjectMapper()
                        .readValue(
                                jdbc.queryForObject(
                                        "select payload from recharge_notify_task", String.class),
                                new com.fasterxml.jackson.core.type.TypeReference<
                                        Map<String, Object>>() {});
        assertThat(payload)
                .containsEntry("use_time", "2026-10-17 09:29:00")
                .containsEntry("invalid_time", "")
                .containsEntry("state_type", "3")
                .containsEntry("use_state", "2")
                .containsEntry("keyId", "K1");
        assertThat(
                        V12MessageSignatures.verifyCallback(
                                V12MessageSignatures.Operation.WRITEOFF_CALLBACK,
                                payload,
                                "K1",
                                KEY))
                .isTrue();
        var original =
                jdbc.queryForObject("select payload from recharge_notify_task", String.class);
        when(credentials.findCurrent("A39")).thenReturn(Optional.empty());
        store.accept(notice());
        clock.advance();
        store.processBatch(1, 0, 100, "worker");
        assertThat(jdbc.queryForObject("select payload from recharge_notify_task", String.class))
                .isEqualTo(original);
    }

    @ParameterizedTest
    @CsvSource({"true,true", "true,false", "false,false"})
    void authorizedDirectReceptionOnlyRetainsManualEvidence(boolean moneyAuthorization, boolean balanceReserved) {
        seed(3, "https://merchant.example/notify");
        authorizedRelease(balanceReserved);
        if (!moneyAuthorization) noReleaseDecision();
        var original = fundedOrderFacts();

        store.accept(notice());

        assertThat(eventStatus()).isEqualTo("MANUAL_REQUIRED");
        assertThat(jdbc.queryForMap("select order_id,org_code,version,retry_count,last_error "
                + "from recharge_miniso_writeoff_event"))
                .containsEntry("order_id", "O1").containsEntry("org_code", "A39")
                .containsEntry("version", 0L).containsEntry("retry_count", 0)
                .containsEntry("last_error", "REDEEM_VOID_CONFLICT");
        var received = jdbc.queryForMap("select * from recharge_miniso_writeoff_event");
        clock.advance();
        store.accept(notice());
        assertThat(jdbc.queryForMap("select * from recharge_miniso_writeoff_event")).isEqualTo(received);
        assertThat(store.processBatch(1, 0, 100, "worker").scanned()).isZero();
        assertThatThrownBy(() -> store.accept(new MinisoWriteOffNotification("C1", USED.plusSeconds(1))))
                .isInstanceOf(MinisoWriteOffException.class).hasMessage("CONFLICT");
        assertThat(fundedOrderFacts()).isEqualTo(original);
        assertThat(count("recharge_notify_task")).isZero();
    }

    @ParameterizedTest
    @CsvSource({"3,true,true", "3,false,true", "0,true,true", "3,false,false", "0,false,false"})
    void authorizedSharedEventCannotRedeemOrInterruptFunding(int receiptStatus, boolean balanceReserved,
            boolean moneyAuthorization) {
        seed(3, "https://merchant.example/notify");
        authorizedRelease(balanceReserved);
        if (!moneyAuthorization) noReleaseDecision();
        // 0模拟授权后凭据状态被其它写入者损坏；授权仍优先，不能重新核销或取消原资金任务。
        jdbc.update("update recharge_miniso_receipt set coupon_status=?", receiptStatus);
        var original = fundedOrderFacts();
        var receivedAt = USED.minusHours(1);
        var transferredAt = LocalDateTime.ofInstant(clock.instant(), ZoneId.of("Asia/Shanghai"));
        // 旧桥接尚未实现；按共享投递的公开表合同构造输入，不冒称已跑旧Job。参见详细设计9.8。
        jdbc.update("insert into recharge_miniso_writeoff_event "
                + "(event_id,coupon_code,use_time,order_id,org_code,status,retry_count,next_retry_time,"
                + "last_error,version,received_at,updated_at) values(?,?,?,'O1','A39','INIT',0,?,'',0,?,?)",
                "miniso-redeemed-b0aaeb682680689b42205af57a37c3bebabfff008e058402504aa6bd04c23fde",
                "C1", USED, transferredAt, receivedAt, transferredAt);
        var transferred = jdbc.queryForMap("select * from recharge_miniso_writeoff_event");
        store.accept(notice());
        assertThat(jdbc.queryForMap("select * from recharge_miniso_writeoff_event")).isEqualTo(transferred);

        assertThat(store.processBatch(1, 0, 100, "worker").manual()).isEqualTo(1);

        assertThat(eventStatus()).isEqualTo("MANUAL_REQUIRED");
        assertThat(jdbc.queryForObject("select received_at from recharge_miniso_writeoff_event", LocalDateTime.class))
                .isEqualTo(receivedAt);
        assertThat(fundedOrderFacts()).isEqualTo(original);
        assertThat(count("recharge_notify_task")).isZero();
    }

    @ParameterizedTest
    @ValueSource(strings = {"PROCESSED", "MANUAL_REQUIRED"})
    void authorizedRepostNeverResetsExistingFinalEvent(String eventState) {
        seed(3, "https://merchant.example/notify");
        authorizedRelease(true);
        store.accept(notice());
        jdbc.update("update recharge_miniso_writeoff_event set status=?,retry_count=7,version=11,"
                + "last_error='HISTORICAL',received_at=?,updated_at=?,next_retry_time=?",
                eventState, USED.minusHours(1), USED.minusMinutes(30), USED.plusHours(1));
        var previous = jdbc.queryForMap("select * from recharge_miniso_writeoff_event");
        var original = fundedOrderFacts();

        clock.advance();
        store.accept(notice());

        assertThat(jdbc.queryForMap("select * from recharge_miniso_writeoff_event")).isEqualTo(previous);
        assertThat(store.processBatch(1, 0, 100, "worker").scanned()).isZero();
        assertThat(fundedOrderFacts()).isEqualTo(original);
        assertThat(count("recharge_notify_task")).isZero();
    }

    @Test
    void changedCandidateIsReceivedWithoutBindingOrLockingTheOtherCoupon() throws Exception {
        seed(0, "");
        jdbc.execute("set default_lock_timeout 5000");
        try (var executor = Executors.newSingleThreadExecutor()) {
            var accepted = tx.execute(s -> {
                jdbc.queryForMap("select * from mc_order where order_Id='O1' for update");
                var future = executor.submit(() -> store.accept(notice()));
                // 等到接收已读候选并阻塞在主单锁，再提交券码变化；不用sleep猜测是否走过候选读。
                long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(2);
                while (jdbc.queryForObject("select count(*) from information_schema.sessions "
                        + "where blocker_id is not null", Integer.class) == 0) {
                    assertThat(System.nanoTime()).isLessThan(deadline);
                    try {
                        Thread.sleep(10);
                    } catch (InterruptedException ex) {
                        Thread.currentThread().interrupt();
                        throw new IllegalStateException(ex);
                    }
                }
                jdbc.update("update recharge_miniso_receipt set coupon_code='C2' where order_id='O1'");
                return future;
            });
            accepted.get(5, TimeUnit.SECONDS);
        }
        assertThat(jdbc.queryForMap("select order_id,org_code,status from recharge_miniso_writeoff_event"))
                .containsEntry("order_id", null).containsEntry("org_code", null).containsEntry("status", "INIT");
        assertThat(jdbc.queryForObject("select count(*) from mc_miniso_coupon_guard where coupon_code='C2'",
                Integer.class)).isZero();
    }

    @Test
    void partialAuthorizationFailsClosedInsteadOfRedeeming() {
        seed(0, "https://merchant.example/notify");
        jdbc.update("update recharge_order_ext set balance_release_event_id='INV'");
        var original = jdbc.queryForMap("select * from recharge_order_ext");

        store.accept(notice());
        store.processBatch(1, 0, 100, "worker");

        assertThat(eventStatus()).isEqualTo("MANUAL_REQUIRED");
        assertThat(status()).isZero();
        assertThat(jdbc.queryForMap("select * from recharge_order_ext")).isEqualTo(original);
        assertThat(count("recharge_notify_task")).isZero();
    }

    @Test
    void blankUrlDoesNotReadSigningKey() {
        seed(0, "");
        store.accept(notice());
        store.processBatch(1, 0, 100, "w");
        assertThat(status()).isEqualTo(1);
        assertThat(eventStatus()).isEqualTo("PROCESSED");
        assertThat(count("recharge_notify_task")).isZero();
        verify(credentials, never()).findCurrent(anyString());
    }

    @Test
    void unavailableKeyRollsBackFactButPendingEventStopsVoidAndRelease() {
        seed(0, "https://merchant.example");
        when(credentials.findCurrent("A39")).thenReturn(Optional.empty());
        store.accept(notice());
        store.processBatch(1, 0, 100, "w");
        assertThat(status()).isZero();
        assertThat(eventStatus()).isEqualTo("RETRY");
        jdbc.update(
                "insert into recharge_dispatch_outbox(event_id,status) values('INV','PROCESSING')");
        jdbc.update("update mc_order set order_status=13");
        jdbc.update("update recharge_order_ext set dispatch_status='CANCEL_REQUESTED'");
        assertThat(protection.blockInvalidation("INV", "O1")).isTrue();
        assertThat(jdbc.queryForObject("select order_status from mc_order", Integer.class))
                .isEqualTo(12);
        assertThat(jdbc.queryForObject("select status from recharge_dispatch_outbox", String.class))
                .isEqualTo("MANUAL_REQUIRED");
        assertThatThrownBy(() -> tx.executeWithoutResult(s -> receipts.save(receipt(3))))
                .isInstanceOf(MinisoWriteOffException.class)
                .hasMessage("REDEEM_VOID_CONFLICT");
        assertThat(status()).isZero();
    }

    @ParameterizedTest
    @ValueSource(strings = {"INIT", "PROCESSING", "RETRY", "TRANSFERRED_NEW", "LEGACY_APPLIED", "MANUAL_REQUIRED"})
    void sharedEvidenceInAnyStateRollsBackVoidAndOrderChanges(String inboxStatus) {
        seed(0, "");
        inbox("C1", inboxStatus);
        assertThatThrownBy(() -> tx.executeWithoutResult(s -> {
            jdbc.update("update mc_order set order_status=13");
            jdbc.update("update recharge_order_ext set dispatch_status='CANCEL_REQUESTED'");
            receipts.save(receipt(3));
        })).isInstanceOf(MinisoWriteOffException.class).hasMessage("REDEEM_VOID_CONFLICT");
        assertThat(status()).isZero();
        assertThat(jdbc.queryForObject("select order_status from mc_order", Integer.class)).isEqualTo(12);
        assertThat(jdbc.queryForObject("select dispatch_status from recharge_order_ext", String.class))
                .isEqualTo("SUCCESS");
        assertThat(count("recharge_miniso_writeoff_event")).isZero();
        assertThat(jdbc.queryForObject("select status from mc_miniso_callback_inbox", String.class))
                .isEqualTo(inboxStatus);
    }

    @Test
    void guardAloneAndDifferentCouponEvidenceDoNotBlockVoid() {
        seed(0, "");
        jdbc.update("insert into mc_miniso_coupon_guard(coupon_code,created_at) values('C1',?) "
                + "on duplicate key update coupon_code=coupon_code", USED);
        inbox("C2", "MANUAL_REQUIRED");
        assertThat(protection.blockInvalidation("INV", "O1")).isFalse();
        tx.executeWithoutResult(s -> receipts.save(receipt(3)));
        assertThat(status()).isEqualTo(3);
        assertThat(count("recharge_miniso_writeoff_event")).isZero();
    }

    @Test
    void sharedEvidenceArrivingAfterPrecheckStillBlocksFinalVoid() {
        seed(0, "");
        assertThat(protection.blockInvalidation("INV", "O1")).isFalse();
        inbox("C1", "TRANSFERRED_NEW");
        assertThatThrownBy(() -> tx.executeWithoutResult(s -> receipts.save(receipt(3))))
                .isInstanceOf(MinisoWriteOffException.class).hasMessage("REDEEM_VOID_CONFLICT");
        assertThat(status()).isZero();
        assertThat(protection.blockInvalidation("INV", "O1")).isTrue();
    }

    @Test
    void unreadableSharedEvidenceFailsClosedAndRollsBackOrder() {
        seed(0, "");
        jdbc.execute("drop table mc_miniso_callback_inbox");
        assertThatThrownBy(() -> tx.executeWithoutResult(s -> {
            jdbc.update("update mc_order set order_status=13");
            receipts.save(receipt(3));
        })).isInstanceOf(RuntimeException.class);
        assertThat(status()).isZero();
        assertThat(jdbc.queryForObject("select order_status from mc_order", Integer.class)).isEqualTo(12);
    }

    @Test
    void voidOrForeignOwnershipOrImpossibleUseTimeGoesToManual() {
        seed(3, "");
        store.accept(notice());
        assertThat(store.processBatch(1, 0, 100, "w").manual()).isEqualTo(1);
        assertThat(status()).isEqualTo(3);
        assertThat(eventStatus()).isEqualTo("MANUAL_REQUIRED");
    }

    @Test
    void foreignMerchantDoesNotUpdateReceipt() {
        seed(0, "");
        jdbc.update("update recharge_order_ext set org_code='OTHER'");
        store.accept(notice());
        store.processBatch(1, 0, 100, "w");
        assertThat(status()).isZero();
        assertThat(eventStatus()).isEqualTo("MANUAL_REQUIRED");
    }

    @Test
    void expiredAndAlreadyUsedReceiptsAcceptHistoricalUseTime() {
        seed(2, "");
        store.accept(notice());
        store.processBatch(1, 0, 100, "w");
        assertThat(status()).isEqualTo(1);
        assertThat(
                        jdbc.queryForObject(
                                "select use_time from recharge_miniso_receipt",
                                LocalDateTime.class))
                .isEqualTo(USED);
    }

    @Test
    void taskInsertFailureRollsBackEverythingExceptRetryRecord() {
        seed(0, "https://merchant.example");
        store.accept(notice());
        jdbc.execute("drop table recharge_notify_task");
        assertThat(store.processBatch(1, 0, 100, "w").retried()).isEqualTo(1);
        assertThat(status()).isZero();
        assertThat(
                        jdbc.queryForObject(
                                "select use_time from recharge_miniso_receipt",
                                LocalDateTime.class))
                .isNull();
        assertThat(eventStatus()).isEqualTo("RETRY");
    }

    @Test
    void retryLimitAndStaleFailureCannotOverwriteCompletion() {
        store.accept(notice());
        store.processBatch(1, 0, 100, "w");
        clock.advance();
        store.processBatch(1, 0, 100, "w");
        assertThat(eventStatus()).isEqualTo("MANUAL_REQUIRED");
        jdbc.update("update recharge_miniso_writeoff_event set status='PROCESSED',version=10");
        assertThat(
                        events.reschedule(
                                notice().eventId(), 0, 1, "RETRY", USED, "DB_UNAVAILABLE", USED))
                .isZero();
        assertThat(eventStatus()).isEqualTo("PROCESSED");
    }

    @Test
    void concurrentReceiversAndProcessorsCreateOneEventAndOneTask() throws Exception {
        seed(0, "https://merchant.example");
        try (var executor = Executors.newFixedThreadPool(4)) {
            var sends = new ArrayList<Callable<Void>>();
            for (int i = 0; i < 12; i++)
                sends.add(
                        () -> {
                            store.accept(notice());
                            return null;
                        });
            for (var result : executor.invokeAll(sends)) result.get();
            var jobs = new ArrayList<Callable<Void>>();
            for (int i = 0; i < 4; i++)
                jobs.add(
                        () -> {
                            store.processBatch(1, 0, 100, "w");
                            return null;
                        });
            for (var result : executor.invokeAll(jobs)) result.get();
        }
        assertThat(count("recharge_miniso_writeoff_event")).isEqualTo(1);
        assertThat(count("recharge_notify_task")).isEqualTo(1);
        assertThat(eventStatus()).isEqualTo("PROCESSED");
    }

    @Test
    void commitFailureIsSanitizedAndCannotBeAcknowledged() {
        var failingCommit =
                new org.springframework.transaction.PlatformTransactionManager() {
                    public org.springframework.transaction.TransactionStatus getTransaction(
                            org.springframework.transaction.TransactionDefinition definition) {
                        return tx.getTransactionManager().getTransaction(definition);
                    }

                    public void commit(org.springframework.transaction.TransactionStatus status) {
                        tx.getTransactionManager().rollback(status);
                        throw new org.springframework.transaction.TransactionSystemException(
                                "SQL contains sensitive C1");
                    }

                    public void rollback(org.springframework.transaction.TransactionStatus status) {
                        tx.getTransactionManager().rollback(status);
                    }
                };
        var receiver =
                new MybatisMinisoWriteOffStore(
                        events,
                        receiptMapper,
                        guards,
                        mock(RechargeNotifyTaskPort.class),
                        new V12RedemptionNotifyPayloadSigner(credentials),
                        failingCommit,
                        clock,
                        2,
                        Duration.ofSeconds(60),
                        5);
        assertThatThrownBy(() -> receiver.accept(notice()))
                .isInstanceOf(MinisoWriteOffException.class)
                .hasNoCause()
                .hasMessageNotContaining("C1");
        assertThat(count("recharge_miniso_writeoff_event")).isZero();
    }

    @Test
    void restartedEventReusesExistingTaskWithoutCurrentKeyOrResigning() {
        seed(1, "https://merchant.example");
        store.accept(notice());
        store.processBatch(1, 0, 100, "worker");
        var original =
                jdbc.queryForObject("select payload from recharge_notify_task", String.class);
        jdbc.update("update recharge_miniso_writeoff_event set status='RETRY',version=version+1");
        when(credentials.findCurrent("A39")).thenReturn(Optional.empty());
        clearInvocations(credentials);
        assertThat(store.processBatch(1, 0, 100, "worker").processed()).isEqualTo(1);
        assertThat(jdbc.queryForObject("select payload from recharge_notify_task", String.class))
                .isEqualTo(original);
        verify(credentials, never()).findCurrent(anyString());
    }

    @Test
    void outOfRangeUsageCannotCommitRedemptionFact() {
        seed(0, "https://merchant.example");
        store.accept(new MinisoWriteOffNotification("C1", USED.plusYears(1)));
        assertThat(store.processBatch(1, 0, 100, "worker").manual()).isEqualTo(1);
        assertThat(status()).isZero();
        assertThat(count("recharge_notify_task")).isZero();
    }

    @Test
    void conflictingExistingTaskLeavesFactUnchangedAndRequiresManualReview() {
        seed(0, "https://merchant.example");
        store.accept(notice());
        store.processBatch(1, 0, 100, "worker");
        jdbc.update("update recharge_miniso_receipt set coupon_status=0,use_time=null");
        jdbc.update("update recharge_miniso_writeoff_event set status='RETRY',version=version+1");
        jdbc.update("update recharge_notify_task set org_code='OTHER'");
        assertThat(store.processBatch(1, 0, 100, "worker").manual()).isEqualTo(1);
        assertThat(status()).isZero();
        assertThat(count("recharge_notify_task")).isEqualTo(1);
    }

    @Test
    void refundedOrderRemainsRefundedAfterLateRedemption() {
        seed(0, "");
        jdbc.update("update mc_order set order_status=11");
        store.accept(notice());
        assertThat(store.processBatch(1, 0, 100, "worker").manual()).isEqualTo(1);
        assertThat(status()).isZero();
        assertThat(jdbc.queryForObject("select order_status from mc_order", Integer.class))
                .isEqualTo(11);
    }

    @Test
    void pendingMetricsExcludeCompletedHistoryAndKeepManualEvidence() {
        seed(0, ""); store.accept(notice());
        assertThat(events.pendingStats().pending()).isEqualTo(1);
        store.processBatch(1, 0, 100, "worker");
        assertThat(events.pendingStats().pending()).isZero();
        assertThat(events.pendingStats().oldest()).isNull();
        jdbc.update("update recharge_miniso_writeoff_event set status='MANUAL_REQUIRED'");
        assertThat(events.pendingStats().manual()).isEqualTo(1);
        assertThat(events.pendingNotifications()).isZero();
    }

    @Test
    void shardFilterDoesNotProcessAnotherShardEvent() {
        seed(0, "");
        store.accept(notice());
        int shard = (int) (crc32(notice().eventId()) % 2);
        assertThat(store.processBatch(2, 1 - shard, 100, "worker").scanned()).isZero();
        assertThat(store.processBatch(2, shard, 100, "worker").processed()).isEqualTo(1);
    }

    void seed(int status, String url) {
        jdbc.update(
                "insert into"
                    + " mc_order(order_Id,org_code,out_orderId,account,num,supplier_channel,order_status,callback_url)"
                    + " values('O1','A39','OUT1','13800138000',1,'MINISO',12,?)",
                url);
        jdbc.update(
                "insert into"
                    + " recharge_order_ext(order_id,org_code,out_order_sn,supplier_batch_id,persist_status,dispatch_status)"
                    + " values('O1','A39','OUT1','00100023','DB_PERSISTED','SUCCESS')");
        tx.executeWithoutResult(s -> receipts.save(receipt(status)));
    }

    /** 构造已提交授权，资金执行前后均不允许迟到核销改写；不模拟Redis已经实际运行。见详细设计9.8。 */
    void authorizedRelease(boolean balanceReserved) {
        jdbc.update("update recharge_order_ext set dispatch_status='CANCELLED',voucher_use_state='3',"
                + "voucher_invalid_time=?,balance_release_authorized_at=?,balance_release_event_id='INV',"
                + "balance_release_amount=137,balance_reserved=?", USED.minusMinutes(2), USED.minusMinutes(1),
                balanceReserved);
        jdbc.update("insert into recharge_dispatch_outbox(event_id,status,locked_until,last_error,updated_at) "
                + "values('INV','RETRY',?,'REDIS_UNAVAILABLE',?)", USED.plusMinutes(3), USED.minusMinutes(1));
    }

    /** 独立无需释放事实，绝不使用零额资金授权代替；见详细设计9.8。 */
    void noReleaseDecision() {
        jdbc.update("update recharge_order_ext set balance_release_authorized_at=null,balance_release_event_id=null,"
                + "balance_release_amount=null,balance_no_release_decided_at=?,balance_no_release_event_id='INV'",
                USED.minusMinutes(1));
    }

    List<Map<String, Object>> fundedOrderFacts() {
        return List.of(jdbc.queryForMap("select * from mc_order"),
                jdbc.queryForMap("select * from recharge_order_ext"),
                jdbc.queryForMap("select * from recharge_miniso_receipt"),
                jdbc.queryForMap("select * from recharge_dispatch_outbox"));
    }

    void inbox(String coupon, String state) {
        jdbc.update("insert into mc_miniso_callback_inbox "
                + "(event_id,coupon_code,use_time,status,retry_count,next_retry_time,version,received_at,updated_at) "
                + "values(?,?,?,?,0,?,1,?,?)",
                new MinisoWriteOffNotification(coupon, USED).eventId(), coupon, USED, state, USED, USED, USED);
    }

    MinisoFulfillmentReceipt receipt(int status) {
        return new MinisoFulfillmentReceipt(
                "O1",
                "A39",
                100023,
                "C1",
                "13800138000",
                "2026-10-01 00:00:00",
                "2026-12-01 00:00:00",
                status);
    }

    MinisoWriteOffNotification notice() {
        return new MinisoWriteOffNotification("C1", USED);
    }

    int status() {
        return jdbc.queryForObject(
                "select coupon_status from recharge_miniso_receipt", Integer.class);
    }

    int count(String table) {
        return jdbc.queryForObject("select count(*) from " + table, Integer.class);
    }

    String eventStatus() {
        return jdbc.queryForObject(
                "select status from recharge_miniso_writeoff_event", String.class);
    }

    public static long crc32(String s) {
        var crc = new CRC32();
        crc.update(s.getBytes(java.nio.charset.StandardCharsets.UTF_8));
        return crc.getValue();
    }

    static final class MutableClock extends Clock {
        Instant now = Instant.parse("2026-10-17T01:30:00Z");

        void advance() {
            now = now.plusSeconds(61);
        }

        public ZoneId getZone() {
            return ZoneOffset.UTC;
        }

        public Clock withZone(ZoneId zone) {
            return this;
        }

        public Instant instant() {
            return now;
        }
    }
}
