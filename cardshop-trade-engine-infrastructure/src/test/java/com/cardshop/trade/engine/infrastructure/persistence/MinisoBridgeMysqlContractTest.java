package com.cardshop.trade.engine.infrastructure.persistence;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import com.cardshop.trade.engine.application.recharge.MinisoWriteOffNotification;
import com.cardshop.trade.engine.application.recharge.MinisoWriteOffObserver;
import com.cardshop.trade.engine.application.recharge.V12RedemptionNotifyPayloadSigner;
import com.cardshop.trade.engine.application.v1.crypto.V12SigningCredential;
import com.cardshop.trade.engine.application.v1.crypto.V12SigningCredentialStorePort;
import com.cardshop.trade.engine.infrastructure.persistence.mapper.RechargeNotifyTaskMapper;
import com.fasterxml.jackson.databind.ObjectMapper;
import java.sql.Connection;
import java.time.Duration;
import java.util.List;
import java.util.Map;
import liquibase.Contexts;
import liquibase.LabelExpression;
import liquibase.Liquibase;
import liquibase.database.DatabaseFactory;
import liquibase.database.jvm.JdbcConnection;
import liquibase.resource.ClassLoaderResourceAccessor;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.condition.EnabledIfSystemProperty;
import org.springframework.core.io.ClassPathResource;
import org.springframework.dao.DuplicateKeyException;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.jdbc.datasource.DriverManagerDataSource;
import org.springframework.jdbc.datasource.init.ResourceDatabasePopulator;

/**
 * 可丢弃MySQL结构合同；普通单测不联网，显式开启后缺配置或连接失败必须报错。
 * 只通过脚本创建的回环端口、随机schema及所有权标记访问本次容器，不接受外部JDBC URL。
 * 参见 docs/交行直充业务系统详细设计.md「9.8 名创单入口、共库核销分流」。
 * 本阶段只验证真实发布DDL，后续并发测试必须调用生产mapper/adapter和Spring事务代理。
 */
@EnabledIfSystemProperty(named = "miniso.mysqlTests", matches = "true")
class MinisoBridgeMysqlContractTest {
    private static final String MASTER = "db/changelog/db.changelog-master.yaml";
    private static final String BRIDGE_CHANGE = "0023-miniso-shared-callback-bridge";
    private static final String REFUND_FIXTURE_ORDER = "fixture-t06", REFUND_FIXTURE_COUPON = "000000000061";
    private static final List<String> BRIDGE_TABLES = List.of(
            "mc_miniso_callback_inbox", "mc_miniso_coupon_guard", "mc_miniso_legacy_notify_task");

    @Test
    void actualMasterMigratesHistoricalOrdersWithoutAuthorizationAndSecondRunPreservesEvidence()
            throws Exception {
        String runId = requiredEnv("MINISO_MYSQL_RUN_ID");
        String schema = requiredEnv("MINISO_MYSQL_SCHEMA");
        String port = requiredEnv("MINISO_MYSQL_PORT");
        String isolation = requiredEnv("MINISO_MYSQL_ISOLATION");
        assertThat(runId).matches("[a-f0-9]{16}");
        assertThat(schema).isEqualTo("miniso_bridge_it_" + runId);
        assertThat(port).matches("[0-9]{1,5}");
        assertThat(Integer.parseInt(port)).isBetween(1, 65535);
        assertThat(isolation).isIn("READ-COMMITTED", "REPEATABLE-READ");
        var dataSource = MinisoMysqlArbitrationFixture.dataSource();
        var jdbc = new JdbcTemplate(dataSource);
        // 任何DDL/业务写入前先核验标记；禁止把任意本地转发的共享数据库当作夹具。
        assertThat(jdbc.queryForObject("SELECT run_id FROM miniso_bridge_fixture", String.class))
                .isEqualTo(runId);
        Map<String, Object> metadata = jdbc.queryForMap(
                "SELECT VERSION() AS version, DATABASE() AS db,"
                        + " @@GLOBAL.transaction_isolation AS global_isolation,"
                        + " @@SESSION.transaction_isolation AS session_isolation");
        assertThat(metadata).containsEntry("version", "8.0.28").containsEntry("db", schema)
                .containsEntry("global_isolation", isolation).containsEntry("session_isolation", isolation);
        System.out.println("MINISO fixture metadata: " + metadata);
        assertSchemaOnlyPrivileges(jdbc, schema);

        new ResourceDatabasePopulator(new ClassPathResource("miniso-bridge/legacy-baseline.sql"))
                .execute(dataSource);
        // 0026 正式兼容迁移要求 MySQL 8.0.36+ 和 RC；8.0.28 的 RC/RR 回调夹具只补它所需的列。
        // 不改共用旧基线，避免兼容迁移测试失去从缺列开始的覆盖。参见详细设计 8.2.1、9.8。
        jdbc.execute("ALTER TABLE mc_order ADD COLUMN trade_engine_owned TINYINT NOT NULL DEFAULT 0");
        // 旧端退款在锁券之前当前读价格决策；用真实表锁验证，无需载入完整价格子系统。
        jdbc.execute("""
                CREATE TABLE mc_recharge_price_decision (
                    order_id VARCHAR(100) NOT NULL PRIMARY KEY,
                    blocked BOOLEAN NOT NULL
                ) ENGINE=InnoDB
                """);
        try (Connection connection = dataSource.getConnection();
                var resources = new ClassLoaderResourceAccessor();
                var liquibase = new Liquibase(MASTER, resources,
                        DatabaseFactory.getInstance().findCorrectDatabaseImplementation(
                                new JdbcConnection(connection)))) {
            var pending = liquibase.listUnrunChangeSets(new Contexts(), new LabelExpression());
            int beforeBridge = -1;
            for (int i = 0; i < pending.size(); i++) {
                if (BRIDGE_CHANGE.equals(pending.get(i).getId())) {
                    beforeBridge = i;
                    break;
                }
            }
            assertThat(beforeBridge).as("master必须包含独立桥接变更").isPositive();
            // 不复制或改写发布DDL：按真实master顺序先升级到0022，再植入两个历史终态。
            liquibase.update(beforeBridge, new Contexts(), new LabelExpression());
            for (String status : List.of("SUCCESS", "CANCELLED")) {
                jdbc.update("""
                        INSERT INTO mc_order (order_Id, org_code, out_orderId, product_type)
                        VALUES (?, 'FIXTURE', ?, 1)
                        """, "historical-" + status, "out-" + status);
                jdbc.update("""
                        INSERT INTO recharge_order_ext
                        (order_id, org_code, out_order_sn, request_hash, request_hash_version,
                         request_hash_alg, persist_status, persist_source, validation_status,
                         balance_reserved, dispatch_status)
                        VALUES (?, 'FIXTURE', ?, 'fixture-hash', 'V1', 'SHA-256',
                                'DB_PERSISTED', 'FIXTURE', 'VALID', ?, ?)
                        """, "historical-" + status, "out-" + status, status.equals("SUCCESS"), status);
            }
            liquibase.update(new Contexts(), new LabelExpression());
            assertBridgeStructure(jdbc);
            assertHistoricalAuthorizationAbsent(jdbc);
            seedBridgeEvidence(jdbc);
            var checksums = checksums(jdbc);
            assertThat(checksums).hasSize(pending.size());
            assertThat(checksums).allSatisfy(row -> {
                assertThat(row.get("EXECTYPE")).isEqualTo("EXECUTED");
                assertThat(row.get("MD5SUM")).isNotNull();
            });
            var evidence = evidence(jdbc);
            System.out.println("MINISO migration checksums: " + checksums);

            liquibase.update(new Contexts(), new LabelExpression());
            assertThat(liquibase.listUnrunChangeSets(new Contexts(), new LabelExpression())).isEmpty();
            assertThat(checksums(jdbc)).isEqualTo(checksums);
            assertThat(evidence(jdbc)).isEqualTo(evidence);
            assertHistoricalAuthorizationAbsent(jdbc);
            assertInitialOwnershipPublicationAtomic(dataSource, jdbc);
            assertEngineRefundCommitOnMigratedSchema(false);
        }
    }

    private void assertEngineRefundCommitOnMigratedSchema(boolean retainForRestart) throws Exception {
        var f = new MinisoMysqlArbitrationFixture();
        String order = REFUND_FIXTURE_ORDER, coupon = REFUND_FIXTURE_COUPON;
        f.seed(order);
        f.jdbc.update("update recharge_dispatch_outbox set next_retry_time='2099-01-01' where order_id=?", order);
        f.jdbc.update("update mc_order set trade_engine_owned=1,callback_url='https://fixture.invalid/notify' where order_Id=?", order);
        f.tx.executeWithoutResult(status -> f.receipts.save(f.receipt(order, coupon, 0)));
        var events = f.mapper(com.cardshop.trade.engine.infrastructure.persistence.mapper.MinisoWriteOffEventMapper.class);
        var receipts = f.mapper(com.cardshop.trade.engine.infrastructure.persistence.mapper.MinisoReceiptMapper.class);
        var guards = f.mapper(com.cardshop.trade.engine.infrastructure.persistence.mapper.MinisoCouponGuardMapper.class);
        var used = java.time.LocalDateTime.parse("2026-10-22T09:00:00");
        var writeoffA = new MinisoWriteOffNotification(coupon, used);
        var writeoffB = new MinisoWriteOffNotification(coupon, used.plusSeconds(10));
        var refundTime = used.plusSeconds(11).plusNanos(100_000_000);
        var exactB = used.plusSeconds(12).plusNanos(200_000_000);
        var observed = new java.util.concurrent.atomic.AtomicReference<>(refundTime);
        var useOrder = new java.util.concurrent.atomic.AtomicReference<>("supplier-b");
        var tm = f.tx.getTransactionManager();
        var credentials = org.mockito.Mockito.mock(V12SigningCredentialStorePort.class);
        org.mockito.Mockito.when(credentials.findCurrent("TASK17")).thenReturn(java.util.Optional.of(
                new V12SigningCredential("fixture", "TASK17", MinisoWriteOffPersistenceTest.KEY)));
        var tasks = new MybatisRechargeNotifyTaskAdapter(f.mapper(RechargeNotifyTaskMapper.class), new ObjectMapper(),
                MinisoMysqlArbitrationFixture.CLOCK);
        var roundStore = new MybatisMinisoWriteOffStore(events, receipts, guards, tasks,
                new V12RedemptionNotifyPayloadSigner(credentials), tm, MinisoMysqlArbitrationFixture.CLOCK, 10,
                Duration.ofSeconds(30), 10, MinisoWriteOffObserver.NOOP, null,
                (code, batch) -> new MybatisMinisoWriteOffStore.RoundEvidence(observed.get(), useOrder.get()));
        roundStore.accept(writeoffA);
        assertThat(roundStore.processBatch(1, 0, 100, "fixture-t07").processed()).isEqualTo(1);
        f.jdbc.update("insert into mc_miniso_refund_event(tenant_code,channel_code,notify_no,coupon_code,refund_time,target_state,request_hash)"
                + " values('MINISO','MINISO','t06',?,?,1,?)", coupon, refundTime, new byte[32]);
        long id = f.jdbc.queryForObject("select id from mc_miniso_refund_event where notify_no='t06'", Long.class);
        var failCompletion = new JdbcTemplate(f.source) {
            @Override public int update(String sql, Object... args) {
                if (sql.startsWith("update mc_miniso_refund_event set status=")) {
                    return super.update("update mc_miniso_refund_event set target_state=2 where id=?", id);
                }
                return super.update(sql, args);
            }
        };
        var failing = new MinisoStoreRefundTransactions(failCompletion, events, receipts, guards, tm, MinisoMysqlArbitrationFixture.CLOCK);
        assertThatThrownBy(() -> failing.commit(id, order, "TASK17", 100023, null, null)).hasMessageContaining("DB_UNAVAILABLE");
        assertThat(receipts.selectReceipt(order).couponStatus()).isEqualTo(1);
        assertThat(f.jdbc.queryForObject("select voucher_use_state from recharge_order_ext where order_id=?", String.class, order)).isEqualTo("2");
        assertThat(f.jdbc.queryForObject("select count(*) from mc_miniso_coupon_watermark where coupon_code=?", Integer.class, coupon)).isZero();

        var worker = new MinisoStoreRefundTransactions(f.jdbc, events, receipts, guards, tm, MinisoMysqlArbitrationFixture.CLOCK);
        assertThat(worker.commit(id, order, "TASK17", 100023, null, null)).isTrue();
        assertThat(worker.commit(id, order, "TASK17", 100023, null, null)).isTrue();
        assertThat(receipts.selectReceipt(order).couponStatus()).isZero();
        assertThat(receipts.useTime(order)).isEqualTo(used);
        assertThat(f.jdbc.queryForMap("select voucher_use_state,voucher_use_time,voucher_invalid_time,balance_reserved from recharge_order_ext where order_id=?", order))
                .containsEntry("voucher_use_state", "1").containsEntry("voucher_use_time", null)
                .containsEntry("voucher_invalid_time", null).containsEntry("balance_reserved", true);
        assertThat(f.jdbc.queryForMap("select status,route_target,order_id,org_code from mc_miniso_refund_event where id=?", id))
                .containsEntry("status", "APPLIED").containsEntry("route_target", "NEW_ENGINE")
                .containsEntry("order_id", order).containsEntry("org_code", "TASK17");
        assertThat(f.jdbc.queryForObject("select business_time from mc_miniso_coupon_watermark where coupon_code=?",
                java.time.LocalDateTime.class, coupon)).isEqualTo(refundTime);
        assertThat(f.jdbc.queryForObject("select version from mc_miniso_coupon_watermark where coupon_code=?", Long.class, coupon)).isEqualTo(1L);
        for (var invalid : List.of(refundTime, refundTime.minusNanos(1_000_000), used.plusSeconds(15).plusNanos(1_000_000))) {
            observed.set(invalid);
            assertThatThrownBy(() -> roundStore.accept(writeoffB)).hasMessageContaining("DB_UNAVAILABLE");
            assertThat(receipts.selectReceipt(order).couponStatus()).isZero();
            assertThat(events.watermark(coupon).version()).isEqualTo(1L);
        }
        observed.set(exactB);
        f.jdbc.update("update recharge_order_ext set voucher_invalid_time=? where order_id=?", refundTime, order);
        assertThatThrownBy(() -> roundStore.acceptProtected(writeoffB)).hasMessageContaining("DB_UNAVAILABLE");
        assertThat(receipts.selectReceipt(order).couponStatus()).isZero();
        f.jdbc.update("update recharge_order_ext set voucher_invalid_time=null where order_id=?", order);
        roundStore.acceptProtected(writeoffB);
        var replay = new MinisoWriteOffNotification(coupon, used.plusSeconds(13));
        roundStore.accept(replay);
        roundStore.accept(writeoffB);
        useOrder.set("different-use-order");
        var sameSecond = new MinisoWriteOffNotification(coupon, used.plusSeconds(12));
        assertThatThrownBy(() -> roundStore.accept(sameSecond)).hasMessageContaining("DB_UNAVAILABLE");
        useOrder.set("supplier-b");
        roundStore.accept(writeoffA);
        assertThat(receipts.useTime(order)).isEqualTo(used);
        assertThat(receipts.selectReceipt(order).couponStatus()).isEqualTo(1);
        assertThat(f.jdbc.queryForMap("select round_no,use_time,supplier_use_order_no from mc_miniso_writeoff_round where coupon_code=?", coupon))
                .containsEntry("round_no", 2L).containsEntry("use_time", exactB).containsEntry("supplier_use_order_no", "supplier-b");
        assertThat(f.jdbc.queryForObject("select voucher_use_time from recharge_order_ext where order_id=?", java.time.LocalDateTime.class, order))
                .isEqualTo(used.plusSeconds(12));
        assertThat(f.jdbc.queryForList("select task_id from recharge_notify_task where order_id=?", String.class, order))
                .containsExactlyInAnyOrder("notify-miniso-redeemed-" + MinisoWriteOffNotification.digest(order + ":" + writeoffA.eventId()),
                        "notify-miniso-redeemed-" + MinisoWriteOffNotification.digest(order + ":" + writeoffB.roundId(exactB, "supplier-b")));
        assertThat(f.jdbc.queryForList("select json_unquote(json_extract(payload,'$.use_time')) from recharge_notify_task where order_id=?",
                String.class, order)).containsExactlyInAnyOrder("2026-10-22 09:00:00", "2026-10-22 09:00:12");
        f.jdbc.update("insert into mc_miniso_refund_event(tenant_code,channel_code,notify_no,coupon_code,refund_time,target_state,request_hash)"
                + " values('MINISO','MINISO','t07-b-available',?,?,1,?),('MINISO','MINISO','t07-b-void',?,?,3,?)",
                coupon, exactB.plusNanos(100_000_000), new byte[32], coupon, exactB.plusNanos(200_000_000), new byte[32]);
        long refundAvailable = f.jdbc.queryForObject("select id from mc_miniso_refund_event where notify_no='t07-b-available'", Long.class);
        assertThat(worker.commit(refundAvailable, order, "TASK17", 100023, null, null)).isTrue();
        observed.set(exactB.plusSeconds(1));
        assertThatThrownBy(() -> roundStore.accept(replay)).hasMessageContaining("DB_UNAVAILABLE");
        assertThat(receipts.selectReceipt(order).couponStatus()).isZero();
        assertThat(events.watermark(coupon).source()).isEqualTo("REFUND");
        long refundB = f.jdbc.queryForObject("select id from mc_miniso_refund_event where notify_no='t07-b-void'", Long.class);
        assertThat(worker.commit(refundB, order, "TASK17", 100023, null, null)).isTrue();
        assertThatThrownBy(() -> roundStore.accept(writeoffB)).hasMessageContaining("DB_UNAVAILABLE");
        assertThat(receipts.selectReceipt(order).couponStatus()).isEqualTo(3);
        assertThat(f.jdbc.queryForObject("select voucher_use_time is null from recharge_order_ext where order_id=?", Boolean.class, order)).isTrue();

        // 退款首次到达时查到 B：只记史，不能先回写可用；随后 B 可直接建立逐轮水位。
        f.jdbc.update("delete from mc_miniso_coupon_watermark where coupon_code=?", coupon);
        f.jdbc.update("delete from mc_miniso_writeoff_round where coupon_code=?", coupon);
        f.jdbc.update("delete from recharge_notify_task where order_id=? and json_unquote(json_extract(payload,'$.use_time'))=?",
                order, "2026-10-22 09:00:12");
        receipts.updateStatus(order, 1);
        f.jdbc.update("update recharge_order_ext set voucher_use_state='2',voucher_use_time=? where order_id=?", used, order);
        f.jdbc.update("insert into mc_miniso_refund_event(tenant_code,channel_code,notify_no,coupon_code,refund_time,target_state,request_hash)"
                + " values('MINISO','MINISO','t07-late-a',?,?,1,?)", coupon, refundTime.plusNanos(100_000_000), new byte[32]);
        long late = f.jdbc.queryForObject("select id from mc_miniso_refund_event where notify_no='t07-late-a'", Long.class);
        var boundaryUse = used.plusSeconds(13);
        assertThat(worker.commit(late, order, "TASK17", 100023, boundaryUse.toInstant(java.time.ZoneOffset.ofHours(8)).toEpochMilli(), "supplier-b")).isTrue();
        assertThat(f.jdbc.queryForObject("select status from mc_miniso_refund_event where id=?", String.class, late)).isEqualTo("VERIFIED_HISTORY");
        assertThat(events.watermark(coupon)).isNull();
        var latestNotice = new MinisoWriteOffNotification(coupon, used.plusSeconds(18));
        observed.set(boundaryUse.minusNanos(1_000_000));
        assertThatThrownBy(() -> roundStore.accept(latestNotice)).hasMessageContaining("DB_UNAVAILABLE");
        assertThat(events.watermark(coupon)).isNull();
        observed.set(boundaryUse);
        roundStore.accept(latestNotice);
        roundStore.accept(new MinisoWriteOffNotification(coupon, used.plusSeconds(8)));
        assertThat(events.watermark(coupon).time()).isEqualTo(boundaryUse);
        assertThat(events.watermark(coupon).version()).isEqualTo(1L);
        assertThat(f.jdbc.queryForObject("select count(*) from recharge_notify_task where order_id=?", Integer.class, order)).isEqualTo(2);
        if (retainForRestart) return;
        // 共享脚本下一步仍会对同一夹具做旧端基线断言。
        f.jdbc.update("delete from mc_miniso_coupon_watermark where coupon_code=?", coupon);
        f.jdbc.update("delete from mc_miniso_writeoff_round where coupon_code=?", coupon);
        f.jdbc.update("delete from mc_miniso_refund_event where coupon_code=?", coupon);
        f.jdbc.update("delete from recharge_notify_task where order_id=?", order);
        f.jdbc.update("delete from recharge_miniso_writeoff_event where coupon_code=?", coupon);
        f.jdbc.update("delete from recharge_miniso_receipt where order_id=?", order);
        f.jdbc.update("delete from mc_miniso_coupon_guard where coupon_code=?", coupon);
        f.jdbc.update("delete from recharge_dispatch_outbox where order_id=?", order);
        f.jdbc.update("delete from mc_depart_record where order_id=?", order);
        f.jdbc.update("delete from recharge_order_ext where order_id=?", order);
        f.jdbc.update("delete from mc_order where order_Id=?", order);
    }

    /**
     * Task11：实际单笔落库适配器的@Transactional代理与真实Mapper同连接提交主单/扩展。
     * 暂停于两次真实SQL之间，从第二连接确认没有可供旧退款扫描的半单；扩展失败必须回滚主单。
     * 参见详细设计9.8；本用例不把无事务直接new适配器当成生产事务边界。
     */
    private void assertInitialOwnershipPublicationAtomic(javax.sql.DataSource source, JdbcTemplate jdbc) throws Exception {
        var config = new org.apache.ibatis.session.Configuration();
        config.setMapUnderscoreToCamelCase(true); // 与生产一致，身份校验依赖主单和扩展查询的列映射。
        config.addMapper(com.cardshop.trade.engine.infrastructure.persistence.mapper.McOrderMapper.class);
        config.addMapper(com.cardshop.trade.engine.infrastructure.persistence.mapper.RechargeOrderExtMapper.class);
        var factory = new org.mybatis.spring.SqlSessionFactoryBean();
        factory.setDataSource(source); factory.setConfiguration(config);
        var session = new org.mybatis.spring.SqlSessionTemplate(factory.getObject());
        var orders = session.getMapper(com.cardshop.trade.engine.infrastructure.persistence.mapper.McOrderMapper.class);
        var extensions = session.getMapper(com.cardshop.trade.engine.infrastructure.persistence.mapper.RechargeOrderExtMapper.class);
        var paused = new java.util.concurrent.CountDownLatch(1);
        var resume = new java.util.concurrent.CountDownLatch(1);
        var fail = new java.util.concurrent.atomic.AtomicBoolean();
        var orderConnection = new java.util.concurrent.atomic.AtomicReference<Connection>();
        var target = new MybatisRechargeOrderPersistenceAdapter(row -> {
            orderConnection.set(org.springframework.jdbc.datasource.DataSourceUtils.getConnection(source));
            int count = orders.insertIfAbsent(row);
            if (!fail.get()) {
                paused.countDown();
                try { assertThat(resume.await(5, java.util.concurrent.TimeUnit.SECONDS)).isTrue(); }
                catch (InterruptedException ex) { Thread.currentThread().interrupt(); throw new IllegalStateException(ex); }
            }
            return count;
        }, row -> {
            assertThat(org.springframework.jdbc.datasource.DataSourceUtils.getConnection(source)).isSameAs(orderConnection.get());
            int count = extensions.insertOrUpdatePersistState(row);
            if (fail.get()) throw new IllegalStateException("fixture failure after extension write");
            return count;
        }, row -> { throw new AssertionError("failed validation must not dispatch"); },
        row -> { throw new AssertionError("unreserved order must not flush balance"); },
        row -> { throw new AssertionError("unreserved order must not write debit"); },
        new RechargeOrderIdentityVerifier(orders, extensions), new com.fasterxml.jackson.databind.ObjectMapper());
        var proxy = new org.springframework.aop.framework.ProxyFactory(target);
        proxy.addAdvice(new org.springframework.transaction.interceptor.TransactionInterceptor(
                new org.springframework.jdbc.datasource.DataSourceTransactionManager(source),
                new org.springframework.transaction.annotation.AnnotationTransactionAttributeSource()));
        var port = (com.cardshop.trade.engine.application.recharge.RechargeOrderPersistencePort) proxy.getProxy();
        var pool = java.util.concurrent.Executors.newSingleThreadExecutor();
        String order = "task11-initial-order";
        try {
            var snapshot = new com.cardshop.trade.engine.application.recharge.PersistOrderSnapshot(
                    "TASK11", "fixture-app", order, "task11-initial-out", "parent", "sku", "10000000000",
                    "https://fixture.invalid/callback", 1, 70L, "fixture", 100L, 1, "codekey", "OTHER",
                    "fixture-hash", "V1", "SHA-256", "VALIDATION_FAILED", "FAILED", "fixture-fail", "fixture",
                    false, false, "PERSIST_QUEUED", 1L, 0L, 1);
            var aggregate = new com.cardshop.trade.engine.application.recharge.OrderPersistAggregate(
                    "task11-initial-message", snapshot, com.cardshop.trade.engine.application.recharge.PersistSource.MQ_SNAPSHOT_FALLBACK,
                    java.time.Instant.parse("2026-10-21T01:00:00Z"));
            var publishing = pool.submit(() -> port.persist(aggregate));
            assertThat(paused.await(5, java.util.concurrent.TimeUnit.SECONDS)).isTrue();
            assertThat(jdbc.queryForObject("select count(*) from mc_order where order_Id=?", Integer.class, order)).isZero();
            assertThat(jdbc.queryForObject("select count(*) from recharge_order_ext where order_id=?", Integer.class, order)).isZero();
            resume.countDown(); publishing.get(5, java.util.concurrent.TimeUnit.SECONDS);
            assertThat(jdbc.queryForObject("select count(*) from mc_order o join recharge_order_ext e on e.order_id=o.order_Id where o.order_Id=?", Integer.class, order)).isEqualTo(1);
            jdbc.update("delete from recharge_order_ext where order_id=?", order);
            jdbc.update("delete from mc_order where order_Id=?", order);
            fail.set(true);
            assertThatThrownBy(() -> port.persist(aggregate)).isInstanceOf(IllegalStateException.class);
            assertThat(jdbc.queryForObject("select count(*) from mc_order where order_Id=?", Integer.class, order)).isZero();
            assertThat(jdbc.queryForObject("select count(*) from recharge_order_ext where order_id=?", Integer.class, order)).isZero();
            System.out.println("MINISO Task11 engine initial ownership publication: real Mapper/proxy, invisible half-order, same connection, rollback verified");
        } finally {
            resume.countDown(); pool.shutdownNow(); assertThat(pool.awaitTermination(5, java.util.concurrent.TimeUnit.SECONDS)).isTrue();
            jdbc.update("delete from recharge_order_ext where order_id=?", order);
            jdbc.update("delete from mc_order where order_Id=?", order);
        }
    }

    /** Task17：旧Java8接收暂停在无凭据候选后，新Java21提交凭据，再分别裁决；参见详细设计9.8。 */
    @Test
    @EnabledIfSystemProperty(named="miniso.crossJvmTests", matches="true")
    void crossJvmEngineArbitratesAgainstUnknownLegacyReceiver() throws Exception {
        var f = new MinisoMysqlArbitrationFixture();
        // 前序结构/旧端合同留下的样本不参与本次到期扫描。
        f.jdbc.update("update mc_miniso_callback_inbox set next_retry_time='2099-01-01'");
        f.jdbc.update("update recharge_miniso_writeoff_event set next_retry_time='2099-01-01'");
        try (var redis = new MinisoMysqlReleaseRecovery()) {
            for (String round : List.of("receive-first","authorize-first")) {
                String id = "task17-" + round, coupon = "Task17-" + round;
                f.seed(id); redis.seed(id);
                f.signal(round+":ready"); f.await(round+":candidate-empty");
                f.tx.executeWithoutResult(s -> f.receipts.save(f.receipt(id,coupon,0)));
                f.signal(round+":published");
                if (round.equals("receive-first")) {
                    f.await(round+":accepted");
                    assertThatThrownBy(() -> f.orders.authorizeMinisoTerminalRelease(f.terminal(id,coupon),"source-"+id))
                            .isInstanceOf(com.cardshop.trade.engine.application.recharge.MinisoWriteOffException.class);
                    assertThat(f.orders.findMinisoReleaseAuthorization(id)).isEmpty();
                    redis.balance(1000,137);
                    assertThat(f.jdbc.queryForObject("select count(*) from recharge_balance_delta_outbox where order_id=?",Integer.class,id)).isZero();
                    f.await(round+":routed");
                    assertThat(f.writeOff.processBatch(1,0,100,"task17").processed()).isEqualTo(1);
                    assertThat(redis.worker(f,redis.release,false).processDue(1,0,1,"task17-no-auth",List.of(com.cardshop.trade.engine.domain.order.OutboxEventType.INVALID_ORDER),1)
                            .succeeded()).isZero();
                    redis.balance(1000,137);
                    assertThat(f.orders.findMinisoReleaseAuthorization(id)).isEmpty();
                    assertThat(f.jdbc.queryForObject("select status from recharge_dispatch_outbox where order_id=?",String.class,id)).isEqualTo("MANUAL_REQUIRED");
                    System.out.println("Task17 receive-first: inbox commit before first authorization; auth=absent available=1000 frozen=137 delta=0 redeemed=1");
                } else {
                    var authorization = f.orders.authorizeMinisoTerminalRelease(f.terminal(id,coupon),"source-"+id).orElseThrow();
                    assertThat(authorization).isEqualTo(new com.cardshop.trade.engine.application.recharge.MinisoBalanceReleaseAuthorization(
                            id,"TASK17","out-"+id,"source-"+id,137,f.CLOCK.instant()));
                    f.signal(round+":authorized"); f.await(round+":accepted"); f.await(round+":routed");
                    assertThat(f.writeOff.processBatch(1,0,100,"task17").manual()).isEqualTo(1);
                    assertThat(f.orders.findMinisoReleaseAuthorization(id)).contains(authorization);
                    assertThat(redis.worker(f,redis.release,false).processDue(1,0,1,"task17",List.of(com.cardshop.trade.engine.domain.order.OutboxEventType.INVALID_ORDER),1).succeeded()).isEqualTo(1);
                    redis.balance(1137,0);
                    assertThat(f.jdbc.queryForObject("select delta_amount from recharge_balance_delta_outbox where order_id=?",Long.class,id)).isEqualTo(137);
                    assertThat(f.orders.findMinisoReleaseAuthorization(id)).contains(authorization);
                    assertThat(f.jdbc.queryForObject("select balance_reserved from recharge_order_ext where order_id=?",Boolean.class,id)).isFalse();
                    assertThat(f.jdbc.queryForObject("select status from recharge_dispatch_outbox where order_id=?",String.class,id)).isEqualTo("SUCCESS");
                    assertThat(f.jdbc.queryForObject("select status from recharge_miniso_writeoff_event where coupon_code=?",String.class,coupon)).isEqualTo("MANUAL_REQUIRED");
                    assertThat(f.jdbc.queryForList("select event_id,org_code,order_id,out_order_sn,delta_type,delta_amount from recharge_balance_delta_outbox where order_id=?",id))
                            .containsExactly(Map.of("event_id","balance-flush-release-"+id,"org_code","TASK17","order_id",id,
                                    "out_order_sn","out-"+id,"delta_type","RELEASE","delta_amount",137L));
                    System.out.println("Task17 authorize-first: frozen source="+authorization.sourceEventId()+" late=MANUAL_REQUIRED available=1137 frozen=0 delta=137 original=SUCCESS");
                }
                f.signal(round+":done");
            }
        }
    }

    /** Task17：同一真实MySQL schema内逐断点恢复，Redis为本方法独占的临时进程。 */
    @Test
    @EnabledIfSystemProperty(named="miniso.recoveryTests", matches="true")
    void recoversCommittedAuthorizationAcrossRealMysqlAndRedisCrashWindows() throws Exception {
        MinisoMysqlReleaseRecovery.assertFailedStartupCleansScratch();
        var f = new MinisoMysqlArbitrationFixture();
        if (Boolean.getBoolean("miniso.noReleaseResume")) {
            // 脚本单独启动第二个Surefire JVM，禁止依赖第一JVM的内存裁决/通知状态。参见详细设计9.8。
            try (var redis = new MinisoMysqlReleaseRecovery()) { redis.resumeNoReleaseWindows(f); }
            assertApplicationRollbackPreservesEvidence(f);
            return;
        }
        f.jdbc.update("update recharge_dispatch_outbox set next_retry_time='2099-01-01'");
        f.jdbc.update("update recharge_miniso_writeoff_event set next_retry_time='2099-01-01'");
        assertEngineRefundCommitOnMigratedSchema(true);
        try (var redis = new MinisoMysqlReleaseRecovery()) {
            redis.recoverEveryWindow(f);
            redis.prepareNoReleaseWindows(f);
        }
        // 模拟重启前仍在旧队列待处理的 A；注入发生在夹具，保留原始业务时间和 B 的全部证据。
        assertThat(f.jdbc.update("update recharge_miniso_writeoff_event set status='RETRY',next_retry_time='2000-01-01'"
                + " where coupon_code=? and status='PROCESSED'", REFUND_FIXTURE_COUPON)).isEqualTo(1);
    }

    /** 应用回退保留迁移账本；重启后的回放仍须通过带水位的写入路径。参见详细设计9.8及名创客诉 A21。 */
    private void assertApplicationRollbackPreservesEvidence(MinisoMysqlArbitrationFixture f) {
        var decisions = f.jdbc.queryForList("select * from recharge_order_ext order by order_id");
        var notifications = f.jdbc.queryForList("select * from recharge_notify_task order by task_id");
        var history = checksums(f.jdbc);
        assertThat(history).extracting(r -> r.get("ID")).containsSubsequence("0025-miniso-no-release-decision",
                "0027-admin-order-route", "0028-miniso-refund-event", "0028-miniso-writeoff-round", "0028-miniso-coupon-watermark");
        assertThat(f.jdbc.queryForMap("select voucher_use_state,voucher_use_time from recharge_order_ext where order_id=?",
                REFUND_FIXTURE_ORDER)).containsEntry("voucher_use_state", "2")
                .containsEntry("voucher_use_time", java.time.LocalDateTime.parse("2026-10-22T09:00:13"));
        assertThat(f.jdbc.queryForMap("select event_source,business_time from mc_miniso_coupon_watermark where coupon_code=?",
                REFUND_FIXTURE_COUPON)).containsEntry("event_source", "WRITEOFF_ROUND")
                .containsEntry("business_time", java.time.LocalDateTime.parse("2026-10-22T09:00:13"));
        var first = new MinisoWriteOffNotification(REFUND_FIXTURE_COUPON, java.time.LocalDateTime.parse("2026-10-22T09:00:00"));
        f.writeOff.accept(first);
        assertThat(f.jdbc.queryForObject("select status from recharge_miniso_writeoff_event where event_id=?", String.class,
                first.eventId())).isEqualTo("RETRY");
        assertThat(f.writeOff.processBatch(1, 0, 100, "a21-resume").processed()).isEqualTo(1);
        assertThat(f.jdbc.queryForMap("select status,use_time from recharge_miniso_writeoff_event where event_id=?", first.eventId()))
                .containsEntry("status", "PROCESSED").containsEntry("use_time", first.useTime());
        assertThat(f.jdbc.queryForMap("select coupon_status,use_time from recharge_miniso_receipt where order_id=?", REFUND_FIXTURE_ORDER))
                .containsEntry("coupon_status", 1).containsEntry("use_time", first.useTime());
        assertBridgeStructure(f.jdbc);
        assertHistoricalAuthorizationAbsent(f.jdbc);
        assertThat(f.jdbc.queryForList("select * from recharge_order_ext order by order_id")).isEqualTo(decisions);
        assertThat(f.jdbc.queryForList("select * from recharge_notify_task order by task_id")).isEqualTo(notifications);
        assertThat(checksums(f.jdbc)).isEqualTo(history);
        System.out.println("A21 engine replay: old queued write-off settled without changing round B, decisions or notifications");
    }

    private void assertSchemaOnlyPrivileges(JdbcTemplate jdbc, String schema) {
        // MySQL数据库授权中的下划线必须转义，不能把一次性schema前缀当作通配模式。
        assertThat(jdbc.queryForList("""
                SELECT DISTINCT TABLE_SCHEMA FROM information_schema.SCHEMA_PRIVILEGES
                """, String.class)).containsExactly(schema.replace("_", "\\_"));
        assertThat(jdbc.queryForList("""
                SELECT PRIVILEGE_TYPE FROM information_schema.USER_PRIVILEGES
                WHERE PRIVILEGE_TYPE <> 'USAGE'
                """, String.class)).isEmpty();
    }

    private void assertBridgeStructure(JdbcTemplate jdbc) {
        var indexes = Map.of(
                "mc_miniso_callback_inbox", List.of(
                        "PRIMARY:0:event_id", "uk_miniso_inbox_coupon:0:coupon_code",
                        "idx_miniso_inbox_due:1:status,next_retry_time",
                        "idx_miniso_inbox_lease:1:status,locked_until",
                        "idx_miniso_inbox_order:1:order_id", "idx_miniso_inbox_org:1:org_code"),
                "mc_miniso_coupon_guard", List.of("PRIMARY:0:coupon_code"),
                "mc_miniso_legacy_notify_task", List.of(
                        "PRIMARY:0:task_id", "uk_miniso_legacy_notify_event:0:event_id",
                        "idx_miniso_legacy_notify_due:1:status,next_retry_time",
                        "idx_miniso_legacy_notify_lease:1:status,locked_until"));
        for (String table : BRIDGE_TABLES) {
            assertThat(jdbc.queryForObject("""
                    SELECT ENGINE FROM information_schema.TABLES
                    WHERE TABLE_SCHEMA = DATABASE() AND TABLE_NAME = ?
                    """, String.class, table)).isEqualTo("InnoDB");
            assertThat(jdbc.queryForList("""
                    SELECT CONCAT(INDEX_NAME, ':', NON_UNIQUE, ':',
                                  GROUP_CONCAT(COLUMN_NAME ORDER BY SEQ_IN_INDEX))
                    FROM information_schema.STATISTICS
                    WHERE TABLE_SCHEMA = DATABASE() AND TABLE_NAME = ?
                    GROUP BY INDEX_NAME, NON_UNIQUE
                    """, String.class, table)).containsExactlyInAnyOrderElementsOf(indexes.get(table));
        }
        assertThat(jdbc.queryForList("""
                SELECT COLUMN_NAME, IS_NULLABLE, COLUMN_DEFAULT FROM information_schema.COLUMNS
                WHERE TABLE_SCHEMA = DATABASE() AND TABLE_NAME = 'recharge_order_ext'
                  AND COLUMN_NAME IN ('balance_release_authorized_at', 'balance_release_event_id',
                                      'balance_release_amount', 'balance_no_release_decided_at',
                                      'balance_no_release_event_id')
                """)).hasSize(5).allSatisfy(column -> {
                    assertThat(column.get("IS_NULLABLE")).isEqualTo("YES");
                    assertThat(column.get("COLUMN_DEFAULT")).isNull();
                });
        assertThat(jdbc.queryForList("""
                SELECT COLLATION_NAME FROM information_schema.COLUMNS
                WHERE TABLE_SCHEMA = DATABASE() AND COLUMN_NAME = 'coupon_code'
                  AND TABLE_NAME IN ('mc_miniso_callback_inbox', 'mc_miniso_coupon_guard')
                """, String.class)).containsExactlyInAnyOrder("utf8mb4_bin", "utf8mb4_bin");
    }

    private void assertHistoricalAuthorizationAbsent(JdbcTemplate jdbc) {
        var historical = jdbc.queryForList("""
                SELECT dispatch_status, balance_reserved, balance_release_authorized_at,
                       balance_release_event_id, balance_release_amount,
                       balance_no_release_decided_at, balance_no_release_event_id
                FROM recharge_order_ext WHERE org_code = 'FIXTURE' ORDER BY dispatch_status
                """);
        assertThat(historical).extracting(row -> row.get("dispatch_status"))
                .containsExactly("CANCELLED", "SUCCESS");
        assertThat(historical).allSatisfy(row -> {
                    assertThat(row.get("balance_reserved")).isEqualTo("SUCCESS".equals(row.get("dispatch_status")));
                    assertThat(row.get("balance_release_authorized_at")).isNull();
                    assertThat(row.get("balance_release_event_id")).isNull();
                    assertThat(row.get("balance_release_amount")).isNull();
                    assertThat(row.get("balance_no_release_decided_at")).isNull();
                    assertThat(row.get("balance_no_release_event_id")).isNull();
                });
    }

    private void seedBridgeEvidence(JdbcTemplate jdbc) {
        var coupons = List.of("Fixture-Coupon", "fixture-coupon");
        for (int i = 0; i < coupons.size(); i++) {
            String coupon = coupons.get(i);
            jdbc.update("INSERT INTO mc_miniso_coupon_guard VALUES (?, CURRENT_TIMESTAMP(3))", coupon);
            jdbc.update("""
                    INSERT INTO mc_miniso_callback_inbox
                    (event_id, coupon_code, use_time, next_retry_time, received_at, updated_at)
                    VALUES (?, ?, '2026-10-21 01:02:03', CURRENT_TIMESTAMP(3),
                            CURRENT_TIMESTAMP(3), CURRENT_TIMESTAMP(3))
                    """, "fixture-event-" + i, coupon);
        }
        assertThatThrownBy(() -> jdbc.update("""
                INSERT INTO mc_miniso_callback_inbox
                (event_id, coupon_code, use_time, next_retry_time, received_at, updated_at)
                VALUES ('different-event', 'Fixture-Coupon', '2026-10-21 01:02:04',
                        CURRENT_TIMESTAMP(3), CURRENT_TIMESTAMP(3), CURRENT_TIMESTAMP(3))
                """)).isInstanceOf(DuplicateKeyException.class);
        jdbc.update("""
                INSERT INTO mc_miniso_legacy_notify_task
                (task_id, event_id, order_id, org_code, notify_url, payload,
                 next_retry_time, created_at, updated_at)
                VALUES ('fixture-task', 'fixture-event-0', 'fixture-old-order', 'FIXTURE',
                        'https://fixture.invalid/notify', '{"frozen":"fixture"}',
                        CURRENT_TIMESTAMP(3), CURRENT_TIMESTAMP(3), CURRENT_TIMESTAMP(3))
                """);
        assertThatThrownBy(() -> jdbc.update("""
                INSERT INTO mc_miniso_legacy_notify_task
                SELECT 'different-task', event_id, order_id, org_code, notify_url, payload,
                       status, retry_count, max_retry_count, next_retry_time, lock_owner,
                       locked_until, version, last_error, created_at, updated_at
                FROM mc_miniso_legacy_notify_task WHERE task_id = 'fixture-task'
                """)).isInstanceOf(DuplicateKeyException.class);
    }

    private List<Map<String, Object>> checksums(JdbcTemplate jdbc) {
        return jdbc.queryForList("""
                SELECT ID, AUTHOR, FILENAME, MD5SUM, EXECTYPE, DATEEXECUTED, ORDEREXECUTED
                FROM DATABASECHANGELOG ORDER BY ORDEREXECUTED
                """);
    }

    private List<List<Map<String, Object>>> evidence(JdbcTemplate jdbc) {
        return BRIDGE_TABLES.stream()
                .map(table -> jdbc.queryForList("SELECT * FROM " + table + " ORDER BY 1"))
                .toList();
    }

    private String requiredEnv(String name) {
        String value = System.getenv(name);
        assertThat(value).as("显式开启MySQL测试必须通过可丢弃环境脚本提供%s", name).isNotBlank();
        return value;
    }
}
