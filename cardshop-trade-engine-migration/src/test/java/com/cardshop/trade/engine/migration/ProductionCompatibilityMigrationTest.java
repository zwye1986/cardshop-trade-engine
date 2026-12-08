package com.cardshop.trade.engine.migration;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import java.sql.Connection;
import java.sql.DriverManager;
import java.util.ArrayList;
import java.util.List;
import java.util.UUID;
import liquibase.Contexts;
import liquibase.LabelExpression;
import liquibase.Liquibase;
import liquibase.database.DatabaseFactory;
import liquibase.database.jvm.JdbcConnection;
import liquibase.resource.ClassLoaderResourceAccessor;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.condition.EnabledIfSystemProperty;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

/** 仅本机一次性MySQL的迁移回归，不读取应用配置；参见详细设计8.2.1。 */
@EnabledIfSystemProperty(named = "production.compatibility.mysqlTests", matches = "true")
class ProductionCompatibilityMigrationTest {
    private static final String ENTRY = "db/changelog/db.changelog-production-compatible.yaml";
    private String schema;
    private String password;
    private String port;

    @BeforeEach
    void createSchema() throws Exception {
        password = System.getenv("LEGACY_SCHEMA_TEST_PASSWORD");
        assertThat(password).isNotBlank();
        port = System.getenv("LEGACY_SCHEMA_TEST_PORT");
        assertThat(port).matches("[0-9]{1,5}");
        assertThat(Integer.parseInt(port)).isBetween(1024, 65535).isNotEqualTo(3306);
        schema = "compat_migration_" + UUID.randomUUID().toString().replace("-", "");
        try (var connection = connect("mysql")) {
            assertThat(query(connection, "SELECT VERSION()")).startsWith("8.0.36");
            assertThat(query(connection, "SELECT @@lower_case_table_names")).isEqualTo("1");
            assertThat(query(connection, "SELECT @@transaction_isolation")).isEqualTo("READ-COMMITTED");
            execute(connection, "CREATE DATABASE " + schema + " CHARACTER SET utf8mb3 COLLATE utf8mb3_general_ci");
        }
    }

    @AfterEach
    void dropSchema() throws Exception {
        if (schema != null) try (var connection = connect("mysql")) {
            execute(connection, "DROP DATABASE " + schema);
        }
    }

    @Test
    void originalMasterActuallyRejectsHistoricalDuplicates() throws Exception {
        oldTables();
        duplicates();
        assertThatThrownBy(() -> migrate("db/changelog/db.changelog-master.yaml"))
                .hasStackTraceContaining("0003-d2-check-direct-recharge-out-order-duplicates");
    }

    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    void preservesHistoricalFactsWithMissingOrProductionVariantGeneratedColumn(boolean generated) throws Exception {
        oldTables();
        duplicates();
        if (generated) sql("ALTER TABLE mc_order ADD direct_recharge_out_order_key varchar(191) GENERATED ALWAYS AS "
                + "(CASE WHEN product_type=1 AND org_code IS NOT NULL AND out_orderId IS NOT NULL AND out_orderId<>'' "
                + "THEN concat(org_code,':',out_orderId) ELSE NULL END) STORED COMMENT '生产旧注释'");
        var before = facts();
        migrate(ENTRY);
        assertThat(facts()).isEqualTo(before);
        assertThat(scalar("SELECT COUNT(*) FROM mc_order WHERE trade_engine_owned=0 AND direct_recharge_out_order_key IS NULL")).isEqualTo("6");
        // 旧仓McOrderMapper.xml#insertBachMcOrder原列清单/SQL结构，填合成参数，不加载旧端线上JAR。
        sql("INSERT INTO mc_order(org_code,create_time,order_Id,produt_code,parent_id,product_name,product_price,product_value,product_type,num,"
                + "supplier_channel,out_orderid,order_price,order_status,callback_url,account) VALUES"
                + "('OLD',NOW(),'old-again','sku','parent','fixture',101,97,1,2,'channel','split',137,'12','http://127.0.0.1/fixture','synthetic'),"
                + "('OLD',NOW(),'old-again-2','sku2','parent','fixture2',103,89,1,3,'channel','split',139,'13','http://127.0.0.1/fixture','synthetic2')");
        assertThat(scalar("SELECT trade_engine_owned FROM mc_order WHERE order_Id='old-again'")).isEqualTo("0");
        // 旧mapper#updateStatusByOrderId条件与增量退款语义，确认新增列不影响旧端按平台号写回。
        sql("UPDATE mc_order SET order_status='13',refund_order_price=refund_order_price+17 WHERE org_code='OLD' AND order_Id='old-again'");
        assertThat(scalar("SELECT CONCAT(order_status,':',refund_order_price,':',trade_engine_owned) FROM mc_order WHERE order_Id='old-again'"))
                .isEqualTo("13:17:0");
        assertThat(scalar("SELECT COUNT(*) FROM mc_order WHERE org_code='OLD' AND out_orderId='split'")).isEqualTo("4");
        var ledger = ledger();
        var ddl = scalar("SHOW CREATE TABLE mc_order", 2);
        migrate(ENTRY);
        assertThat(ledger()).isEqualTo(ledger);
        assertThat(scalar("SHOW CREATE TABLE mc_order", 2)).isEqualTo(ddl);
    }

    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    void upgradesPreparedSixTablesOrFullOldMasterAndKeepsOriginalLedger(boolean full) throws Exception {
        oldTables();
        if (full) migrate("db/changelog/db.changelog-master.yaml");
        else try (var connection = connect(schema); var resources = new ClassLoaderResourceAccessor()) {
            var database = DatabaseFactory.getInstance().findCorrectDatabaseImplementation(new JdbcConnection(connection));
            try (var migration = new Liquibase(LegacySchemaPreparation.changelog(resources), resources, database)) {
                migration.update(new Contexts(), new LabelExpression());
            }
        }
        // 合成的其他旧端账本必须原样保留；不把现场总数或旧端checksum当作可写入的固定夹具。
        sql("INSERT INTO databasechangelog(ID,AUTHOR,FILENAME,DATEEXECUTED,ORDEREXECUTED,EXECTYPE,MD5SUM) "
                + "VALUES('legacy-other','legacy-fixture','legacy/other.xml','2020-01-01',100,'EXECUTED','9:synthetic-checksum')");
        if (!full) {
            // 组合覆盖实际部分升级分支：六表+其他旧账本+旧生成列无唯一索引+合法历史重复。
            duplicates();
            sql("ALTER TABLE mc_order ADD direct_recharge_out_order_key varchar(191) GENERATED ALWAYS AS "
                    + "(CASE WHEN product_type=1 AND org_code IS NOT NULL AND out_orderId IS NOT NULL AND out_orderId<>'' "
                    + "THEN concat(org_code,':',out_orderId) ELSE NULL END) STORED COMMENT '生产旧注释'");
        }
        sql("INSERT INTO mc_order(order_Id,org_code,out_orderId,product_type,update_time) VALUES('new-A','NEW','one',1,'2020-01-02 03:04:05')");
        sql("INSERT INTO recharge_order_ext(order_id,org_code,out_order_sn,request_hash,request_hash_version,request_hash_alg,"
                + "persist_status,persist_source,validation_status) VALUES('new-A','NEW','one','hash','v1','SHA256','PERSISTED','MQ','INVALID')");
        var before = facts();
        var ledger = ledger();
        migrate(ENTRY);
        assertThat(facts()).isEqualTo(before);
        assertThat(ledger()).containsAll(ledger);
        assertThat(scalar("SELECT trade_engine_owned FROM mc_order WHERE order_Id='new-A'")).isEqualTo("1");
        assertThatThrownBy(() -> sql("INSERT INTO mc_order(order_Id,org_code,out_orderId,product_type,trade_engine_owned) VALUES('conflict','NEW','one',1,1)"))
                .hasMessageContaining("Duplicate entry");
    }

    @Test
    void upgradesMinisoHistoryAndKeepsUncommittedRefundAndWatermarkInvisible() throws Exception {
        oldTables();
        duplicates();
        try (var connection = connect(schema); var resources = new ClassLoaderResourceAccessor()) {
            var database = DatabaseFactory.getInstance().findCorrectDatabaseImplementation(new JdbcConnection(connection));
            try (var migration = new Liquibase(ENTRY, resources, database)) {
                // 先只执行到首个退款结构 changeset 之前，再以真实旧表写入历史夹具。
                int baseline = (int) migration.getDatabaseChangeLog().getChangeSets().stream()
                        .takeWhile(change -> !change.getId().startsWith("0028-miniso-")).count();
                migration.update(baseline, new Contexts(), new LabelExpression());
            }
        }
        sql("INSERT INTO mc_miniso_callback_inbox(event_id,coupon_code,use_time,next_retry_time,received_at,updated_at) "
                + "VALUES('old-inbox','0007','2026-12-01 10:11:12',NOW(),NOW(),NOW())");
        sql("INSERT INTO recharge_miniso_writeoff_event(event_id,coupon_code,use_time,next_retry_time) "
                + "VALUES('old-event','0007','2026-12-01 10:11:12',NOW())");
        var orders = facts();
        var oldLedger = ledger();
        migrate(ENTRY);
        var migratedLedger = ledger();
        assertThat(migratedLedger).containsAll(oldLedger);
        migrate(ENTRY);
        assertThat(ledger()).isEqualTo(migratedLedger);
        assertThat(facts()).isEqualTo(orders);
        assertThat(scalar("SELECT CONCAT_WS('|',event_id,coupon_code,use_time) FROM mc_miniso_callback_inbox"))
                .isEqualTo("old-inbox|0007|2026-12-01 10:11:12");
        assertThat(scalar("SELECT CONCAT_WS('|',event_id,coupon_code,use_time) FROM recharge_miniso_writeoff_event"))
                .isEqualTo("old-event|0007|2026-12-01 10:11:12");
        assertThatThrownBy(() -> sql("INSERT INTO mc_miniso_callback_inbox(event_id,coupon_code,use_time,next_retry_time,received_at,updated_at) "
                + "VALUES('new-inbox','0007',NOW(),NOW(),NOW(),NOW())")).hasMessageContaining("uk_miniso_inbox_coupon");
        assertThatThrownBy(() -> sql("INSERT INTO recharge_miniso_writeoff_event(event_id,coupon_code,use_time,next_retry_time) "
                + "VALUES('new-event','0007',NOW(),NOW())")).hasMessageContaining("uk_miniso_writeoff_coupon");
        assertThat(scalar("SELECT COUNT(*) FROM mc_miniso_coupon_watermark")).isEqualTo("0");

        String refund = "INSERT INTO mc_miniso_refund_event(tenant_code,channel_code,notify_no,coupon_code,refund_time,target_state,request_hash) "
                + "VALUES('MINISO','CHANNEL_A','R1','0007','2026-12-01 10:11:12.789',1,UNHEX(SHA2('fixture',256)))";
        sql(refund);
        assertThat(scalar("SELECT CONCAT_WS('|',status,refund_time,LENGTH(request_hash)) FROM mc_miniso_refund_event "
                + "WHERE supplier_order_no IS NULL AND verified_at IS NULL")).isEqualTo("RECEIVED|2026-12-01 10:11:12.789|32");
        assertThatThrownBy(() -> sql("UPDATE mc_miniso_refund_event SET status='APPLIED'"))
                .hasMessageContaining("chk_miniso_refund_confirmation");
        sql(refund.replace("'CHANNEL_A'", "'CHANNEL_B'"));
        sql(refund.replace("'R1'", "'r1'"));
        sql(refund.replace("'R1'", "'R1 '"));
        String nextRefund = refund.replace("'R1'", "'R2'");
        var executor = java.util.concurrent.Executors.newSingleThreadExecutor();
        try (var owner = connect(schema)) {
            owner.setAutoCommit(false);
            execute(owner, nextRefund);
            execute(owner, "UPDATE mc_miniso_refund_event SET status='APPLIED',route_target='LEGACY',"
                    + "order_id='split-A',org_code='OLD',verified_at=NOW(3),completed_at=NOW(3) WHERE notify_no='R2'");
            execute(owner, "INSERT INTO mc_miniso_coupon_watermark(coupon_code,event_source,event_ref,business_time,"
                    + "time_precision,voucher_state,route_target,order_id,org_code) "
                    + "VALUES('0007','REFUND',LAST_INSERT_ID(),'2026-12-01 10:11:12.789','MILLISECOND',1,'LEGACY','split-A','OLD')");
            assertThat(scalar("SELECT COUNT(*) FROM mc_miniso_refund_event WHERE notify_no='R2'")).isEqualTo("0");
            assertThat(scalar("SELECT COUNT(*) FROM mc_miniso_coupon_watermark")).isEqualTo("0");
            var contender = executor.submit(() -> { sql(nextRefund); return null; });
            org.awaitility.Awaitility.await().atMost(java.time.Duration.ofSeconds(10)).until(() ->
                    !scalar("SELECT COUNT(*) FROM performance_schema.data_lock_waits w JOIN performance_schema.data_locks l "
                            + "ON l.ENGINE_LOCK_ID=w.REQUESTING_ENGINE_LOCK_ID WHERE l.OBJECT_SCHEMA=DATABASE() "
                            + "AND l.OBJECT_NAME='mc_miniso_refund_event'").equals("0"));
            owner.commit();
            assertThatThrownBy(() -> contender.get(10, java.util.concurrent.TimeUnit.SECONDS))
                    .hasRootCauseInstanceOf(java.sql.SQLIntegrityConstraintViolationException.class)
                    .hasStackTraceContaining("uk_miniso_refund_notify");
        } finally {
            executor.shutdownNow();
        }
        try (var owner = connect(schema)) {
            owner.setAutoCommit(false);
            execute(owner, refund.replace("'R1'", "'R3'"));
            execute(owner, "UPDATE mc_miniso_coupon_watermark SET business_time='2026-12-01 10:11:14.107', "
                    + "event_ref=LAST_INSERT_ID(),version=version+1 WHERE coupon_code='0007' AND version=1");
            owner.rollback();
        }
        assertThat(scalar("SELECT COUNT(*) FROM mc_miniso_refund_event WHERE notify_no IN ('R2','R3')")).isEqualTo("1");
        assertThat(scalar("SELECT CONCAT_WS('|',r.status,w.business_time,w.voucher_state,w.version) FROM mc_miniso_coupon_watermark w "
                + "JOIN mc_miniso_refund_event r ON CAST(r.id AS CHAR)=w.event_ref WHERE r.notify_no='R2'"))
                .isEqualTo("APPLIED|2026-12-01 10:11:12.789|1|1");
        assertThatThrownBy(() -> sql("UPDATE mc_miniso_coupon_watermark SET voucher_state=2 WHERE coupon_code='0007'"))
                .hasMessageContaining("chk_miniso_watermark_source");

        String writeoff = "INSERT INTO mc_miniso_writeoff_round(event_id,coupon_code,round_no,use_time,time_precision,status,"
                + "route_target,order_id,org_code,verified_at) VALUES('round-A','0007',1,'2026-12-01 10:11:12.000',"
                + "'SECOND','VERIFIED_HISTORY','LEGACY','split-A','OLD',NOW(3))";
        sql(writeoff);
        sql(writeoff.replace("'round-A','0007',1", "'round-B','0007',2")
                .replace("12.000", "12.913").replace("'SECOND','VERIFIED_HISTORY'", "'MILLISECOND','APPLIED'"));
        assertThat(rows("SELECT CONCAT_WS('|',use_time,time_precision,status) FROM mc_miniso_writeoff_round "
                + "WHERE coupon_code='0007' ORDER BY round_no")).containsExactly(
                        "2026-12-01 10:11:12.000|SECOND|VERIFIED_HISTORY", "2026-12-01 10:11:12.913|MILLISECOND|APPLIED");
        assertThatThrownBy(() -> sql(writeoff.replace("'round-A'", "'wrong-id'")))
                .hasMessageContaining("uk_miniso_writeoff_round");
    }

    @Test
    void refusesEmptySchema() {
        assertThatThrownBy(() -> migrate(ENTRY)).hasStackTraceContaining("mc_order");
    }

    @ParameterizedTest
    @ValueSource(strings = {
            "ALTER TABLE mc_order ADD trade_engine_owned int NOT NULL DEFAULT 0",
            "ALTER TABLE mc_order ADD direct_recharge_out_order_key varchar(191)",
            "ALTER TABLE mc_order ADD INDEX uk_direct_recharge_out_order_key(org_code)",
            "ALTER TABLE mc_order ADD trade_engine_owned tinyint NOT NULL DEFAULT 0 COMMENT '新引擎订单归属标记：0旧系统，1新引擎'; UPDATE mc_order SET trade_engine_owned=2",
            "UPDATE recharge_order_ext SET order_id='orphan'",
            "UPDATE recharge_order_ext SET org_code='WRONG'",
            "UPDATE recharge_order_ext SET org_code='new'",
            "INSERT INTO mc_depart_record(id,order_id,type) VALUES(1,'a','1'),(2,'a','1')"})
    void refusesUnknownShapesOrIdentityAndFundConflicts(String mutation) throws Exception {
        oldTables();
        try (var connection = connect(schema); var resources = new ClassLoaderResourceAccessor()) {
            var database = DatabaseFactory.getInstance().findCorrectDatabaseImplementation(new JdbcConnection(connection));
            try (var migration = new Liquibase(LegacySchemaPreparation.changelog(resources), resources, database)) {
                migration.update(new Contexts(), new LabelExpression());
            }
        }
        sql("INSERT INTO mc_order(order_Id,org_code,out_orderId,product_type) VALUES('new-A','NEW','one',1)");
        sql("INSERT INTO recharge_order_ext(order_id,org_code,out_order_sn,request_hash,request_hash_version,request_hash_alg,persist_status,persist_source,validation_status) "
                + "VALUES('new-A','NEW','one','hash','v1','SHA256','PERSISTED','MQ','VALID')");
        sql(mutation);
        String violation;
        if (mutation.contains("mc_depart_record")) violation = "0011-d7-check-mc-depart-record-trade-engine-key-duplicates";
        else if (mutation.contains("trade_engine_owned=2")) violation = "Invalid trade_engine_owned value";
        else if (mutation.contains("trade_engine_owned")) violation = "Unknown trade_engine_owned definition";
        else if (mutation.contains("ADD INDEX")) violation = "Unknown direct key index definition";
        else if (mutation.contains("direct_recharge_out_order_key")) violation = "Unknown generated direct key definition";
        else violation = "Orphan or mismatched recharge_order_ext identity";
        assertThatThrownBy(() -> migrate(ENTRY)).isInstanceOf(liquibase.exception.LiquibaseException.class)
                .hasStackTraceContaining(violation);
    }

    @Test
    void rejectsPreparedTableWhoseCouponUniqueConstraintWasLost() throws Exception {
        oldTables();
        try (var connection = connect(schema); var resources = new ClassLoaderResourceAccessor()) {
            var database = DatabaseFactory.getInstance().findCorrectDatabaseImplementation(new JdbcConnection(connection));
            try (var migration = new Liquibase(LegacySchemaPreparation.changelog(resources), resources, database)) {
                migration.update(new Contexts(), new LabelExpression());
            }
        }
        sql("ALTER TABLE mc_miniso_callback_inbox DROP INDEX uk_miniso_inbox_coupon");
        assertThatThrownBy(() -> migrate(ENTRY)).hasStackTraceContaining("Unique key missing: mc_miniso_callback_inbox");
    }

    @ParameterizedTest
    @ValueSource(strings = {
            "ALTER TABLE mc_order MODIFY trade_engine_owned tinyint NOT NULL DEFAULT 1 COMMENT '新引擎订单归属标记：0旧系统，1新引擎'",
            "ALTER TABLE mc_order DROP INDEX uk_direct_recharge_out_order_key",
            "ALTER TABLE mc_miniso_callback_inbox DROP INDEX uk_miniso_inbox_coupon",
            "ALTER TABLE recharge_order_ext DROP COLUMN balance_no_release_event_id",
            "ALTER TABLE recharge_order_ext DROP COLUMN persisted_version",
            "ALTER TABLE mc_order MODIFY direct_recharge_out_order_key varchar(191) GENERATED ALWAYS AS "
                    + "(CASE WHEN trade_engine_owned=1 AND product_type=1 AND org_code IS NOT NULL AND org_code<>'' "
                    + "AND out_orderId IS NOT NULL AND out_orderId<>'' THEN concat(org_code,': ',out_orderId) ELSE NULL END) "
                    + "STORED COMMENT '新引擎直充订单幂等唯一键'",
            "ALTER TABLE mc_order MODIFY direct_recharge_out_order_key varchar(191) GENERATED ALWAYS AS "
                    + "(CASE WHEN trade_engine_owned=1 AND product_type=1 AND org_code IS NOT NULL AND org_code<>'' "
                    + "AND out_orderId IS NOT NULL AND out_orderId<>'' THEN concat(org_code,'(:)',out_orderId) ELSE NULL END) "
                    + "STORED COMMENT '新引擎直充订单幂等唯一键'",
            "INSERT INTO mc_order(order_Id,org_code,out_orderId,product_type,trade_engine_owned) VALUES('orphan','NEW','one',1,1)"})
    void rechecksFullyRecordedTargetAndRejectsSubsequentDrift(String mutation) throws Exception {
        oldTables();
        migrate(ENTRY);
        var ledger = ledger();
        sql(mutation);
        assertThatThrownBy(() -> migrate(ENTRY)).hasStackTraceContaining("Preconditions Failed");
        assertThat(ledger()).isEqualTo(ledger);
    }

    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    void reentersWhenSuccessfulCompatibilityDdlWasNotRecorded(boolean noPad) throws Exception {
        if (noPad) noPadTables(); else oldTables();
        duplicates();
        migrate(ENTRY);
        var before = facts();
        sql("DELETE FROM databasechangelog WHERE ID LIKE '0026-compat-%'");
        migrate(ENTRY);
        assertThat(facts()).isEqualTo(before);
    }

    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    void sqlPreviewRefusesDynamicMigrationWithoutMutatingExistingOwnership(boolean noPad) throws Exception {
        if (noPad) noPadTables(); else oldTables();
        try (var connection = connect(schema); var resources = new ClassLoaderResourceAccessor()) {
            var database = DatabaseFactory.getInstance().findCorrectDatabaseImplementation(new JdbcConnection(connection));
            try (var migration = new Liquibase(LegacySchemaPreparation.changelog(resources), resources, database)) {
                migration.update(new Contexts(), new LabelExpression());
            }
        }
        sql("ALTER TABLE mc_order ADD trade_engine_owned tinyint NOT NULL DEFAULT 0 COMMENT '新引擎订单归属标记：0旧系统，1新引擎'");
        sql("INSERT INTO mc_order(order_Id,org_code,out_orderId,product_type) VALUES('existing','NEW','one',1)");
        sql("INSERT INTO recharge_order_ext(order_id,org_code,out_order_sn,request_hash,request_hash_version,request_hash_alg,persist_status,persist_source,validation_status) "
                + "VALUES('existing','NEW','one','hash','v1','SHA256','PERSISTED','MQ','VALID')");
        var before = scalar("SHOW CREATE TABLE mc_order", 2);
        assertThatThrownBy(() -> {
            try (var connection = connect(schema); var resources = new ClassLoaderResourceAccessor()) {
                var database = DatabaseFactory.getInstance().findCorrectDatabaseImplementation(new JdbcConnection(connection));
                try (var migration = new Liquibase(ENTRY, resources, database)) {
                    migration.update(new Contexts(), new LabelExpression(), new java.io.StringWriter());
                }
            }
        }).hasStackTraceContaining("SQL preview is not supported");
        assertThat(scalar("SELECT trade_engine_owned FROM mc_order WHERE order_Id='existing'")).isEqualTo("0");
        assertThat(scalar("SHOW CREATE TABLE mc_order", 2)).isEqualTo(before);
    }

    @ParameterizedTest
    @org.junit.jupiter.params.provider.CsvSource({"1,false", "2,false", "3,false", "4,false", "5,false", "6,false",
            "1,true", "2,true", "3,true", "4,true", "5,true", "6,true"})
    void resumesAfterEachSuccessfulPreludeStep(int steps, boolean noPad) throws Exception {
        if (noPad) noPadTables(); else oldTables();
        duplicates();
        var before = facts();
        try (var connection = connect(schema); var resources = new ClassLoaderResourceAccessor()) {
            var database = DatabaseFactory.getInstance().findCorrectDatabaseImplementation(new JdbcConnection(connection));
            try (var migration = new Liquibase(ENTRY, resources, database)) {
                migration.update(steps, new Contexts(), new LabelExpression());
            }
        }
        migrate(ENTRY);
        assertThat(facts()).isEqualTo(before);
    }

    @Test
    void rejectsOwnedWithoutExtBeforeChangingGeneratedColumn() throws Exception {
        oldTables();
        sql("ALTER TABLE mc_order ADD trade_engine_owned tinyint NOT NULL DEFAULT 0 COMMENT '新引擎订单归属标记：0旧系统，1新引擎'");
        sql("INSERT INTO mc_order(order_Id,org_code,out_orderId,product_type,trade_engine_owned) VALUES('a','NEW','one',1,1),('b','NEW','one',1,1)");
        assertThatThrownBy(() -> migrate(ENTRY)).hasStackTraceContaining("Owned order has no recharge_order_ext");
        assertThat(scalar("SELECT COUNT(*) FROM information_schema.COLUMNS WHERE TABLE_SCHEMA=DATABASE() AND TABLE_NAME='mc_order' "
                + "AND COLUMN_NAME='direct_recharge_out_order_key'")).isEqualTo("0");
    }

    @Test
    void refusesOwnedDuplicatesUnderTargetCollationEvenWhenExtBinaryKeysDiffer() throws Exception {
        oldTables();
        try (var connection = connect(schema); var resources = new ClassLoaderResourceAccessor()) {
            var database = DatabaseFactory.getInstance().findCorrectDatabaseImplementation(new JdbcConnection(connection));
            try (var migration = new Liquibase(LegacySchemaPreparation.changelog(resources), resources, database)) {
                migration.update(new Contexts(), new LabelExpression());
            }
        }
        sql("ALTER TABLE recharge_order_ext MODIFY out_order_sn varchar(100) COLLATE utf8mb4_bin NOT NULL");
        sql("INSERT INTO mc_order(order_Id,org_code,out_orderId,product_type) VALUES('a','NEW','one',1),('b','NEW','ONE',1)");
        sql("INSERT INTO recharge_order_ext(order_id,org_code,out_order_sn,request_hash,request_hash_version,request_hash_alg,persist_status,persist_source,validation_status) "
                + "VALUES('a','NEW','one','h','v1','SHA256','PERSISTED','MQ','VALID'),('b','NEW','ONE','h','v1','SHA256','PERSISTED','MQ','VALID')");
        var before = facts();
        assertThatThrownBy(() -> migrate(ENTRY)).hasStackTraceContaining("Duplicate owned direct identity");
        // 回填分批提交，后续重复守卫HALT不意味着回滚已提交的归属；业务时间和订单事实仍须不变。
        assertThat(scalar("SELECT COUNT(*) FROM mc_order WHERE trade_engine_owned=1")).isEqualTo("2");
        assertThat(facts()).isEqualTo(before);
        assertThat(scalar("SELECT COUNT(*) FROM information_schema.COLUMNS WHERE TABLE_SCHEMA=DATABASE() AND TABLE_NAME='mc_order' "
                + "AND COLUMN_NAME='direct_recharge_out_order_key'")).isEqualTo("0");
    }

    @ParameterizedTest
    @org.junit.jupiter.params.provider.CsvSource({"false,false", "true,false", "false,true", "true,true"})
    void permitsExistingColonProtocolButRefusesActualTupleCollision(boolean collision, boolean noPad) throws Exception {
        if (noPad) noPadTables(); else oldTables();
        try (var connection = connect(schema); var resources = new ClassLoaderResourceAccessor()) {
            var database = DatabaseFactory.getInstance().findCorrectDatabaseImplementation(new JdbcConnection(connection));
            try (var migration = new Liquibase(LegacySchemaPreparation.changelog(resources), resources, database)) {
                migration.update(new Contexts(), new LabelExpression());
            }
        }
        sql("INSERT INTO mc_order(order_Id,org_code,out_orderId,product_type) VALUES('a','A','B:C',1)");
        if (collision) sql("INSERT INTO mc_order(order_Id,org_code,out_orderId,product_type) VALUES('b','A:B','C',1)");
        sql("INSERT INTO recharge_order_ext(order_id,org_code,out_order_sn,request_hash,request_hash_version,request_hash_alg,persist_status,persist_source,validation_status) "
                + "SELECT order_Id,org_code,out_orderId,'hash','v1','SHA256','PERSISTED','MQ','VALID' FROM mc_order");
        if (collision) {
            assertThatThrownBy(() -> migrate(ENTRY)).hasStackTraceContaining("Duplicate owned direct identity");
        } else {
            migrate(ENTRY);
            assertThat(scalar("SELECT direct_recharge_out_order_key FROM mc_order")).isEqualTo("A:B:C");
            migrate(ENTRY);
        }
    }

    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    void backfillsAcrossPrimaryKeyBatchesAndPreservesAutomaticBusinessTimestamps(boolean noPad) throws Exception {
        if (noPad) noPadTables(); else oldTables();
        try (var connection = connect(schema); var resources = new ClassLoaderResourceAccessor()) {
            var database = DatabaseFactory.getInstance().findCorrectDatabaseImplementation(new JdbcConnection(connection));
            try (var migration = new Liquibase(LegacySchemaPreparation.changelog(resources), resources, database)) {
                migration.update(new Contexts(), new LabelExpression());
            }
        }
        sql("INSERT INTO mc_order(order_Id,org_code,out_orderId,product_type,update_time,edit_time,end_time,success_time) "
                + "SELECT CONCAT('n',n),'NEW',CONCAT('out',n),1,'2020-01-02 03:04:05','2020-01-03','2020-01-04','2020-01-05' "
                + "FROM (SELECT a.n+10*b.n+100*c.n+1000*d.n AS n FROM "
                + "(SELECT 0 n UNION ALL SELECT 1 UNION ALL SELECT 2 UNION ALL SELECT 3 UNION ALL SELECT 4 UNION ALL SELECT 5 UNION ALL SELECT 6 UNION ALL SELECT 7 UNION ALL SELECT 8 UNION ALL SELECT 9) a "
                + "CROSS JOIN (SELECT 0 n UNION ALL SELECT 1 UNION ALL SELECT 2 UNION ALL SELECT 3 UNION ALL SELECT 4 UNION ALL SELECT 5 UNION ALL SELECT 6 UNION ALL SELECT 7 UNION ALL SELECT 8 UNION ALL SELECT 9) b "
                + "CROSS JOIN (SELECT 0 n UNION ALL SELECT 1 UNION ALL SELECT 2 UNION ALL SELECT 3 UNION ALL SELECT 4 UNION ALL SELECT 5 UNION ALL SELECT 6 UNION ALL SELECT 7 UNION ALL SELECT 8 UNION ALL SELECT 9) c "
                + "CROSS JOIN (SELECT 0 n UNION ALL SELECT 1) d) numbers WHERE n<1003");
        sql("INSERT INTO recharge_order_ext(order_id,org_code,out_order_sn,request_hash,request_hash_version,request_hash_alg,persist_status,persist_source,validation_status) "
                + "SELECT order_Id,org_code,out_orderId,'hash','v1','SHA256','PERSISTED','MQ','VALID' FROM mc_order");
        var before = facts();
        migrate(ENTRY);
        assertThat(facts()).isEqualTo(before);
        assertThat(scalar("SELECT COUNT(*) FROM mc_order WHERE trade_engine_owned=1 AND direct_recharge_out_order_key IS NOT NULL")).isEqualTo("1003");
    }

    @Test
    void observesMetadataLockAndReportsSmallFixtureDdlTimingAndSpace() throws Exception {
        oldTables();
        duplicates();
        try (var connection = connect(schema); var resources = new ClassLoaderResourceAccessor()) {
            var database = DatabaseFactory.getInstance().findCorrectDatabaseImplementation(new JdbcConnection(connection));
            try (var migration = new Liquibase(ENTRY, resources, database)) {
                migration.update(4, new Contexts(), new LabelExpression());
            }
        }
        long beforeBytes = Long.parseLong(scalar("SELECT DATA_LENGTH+INDEX_LENGTH FROM information_schema.TABLES WHERE TABLE_SCHEMA=DATABASE() AND TABLE_NAME='mc_order'"));
        var executor = java.util.concurrent.Executors.newSingleThreadExecutor();
        try (var reader = connect(schema)) {
            reader.setAutoCommit(false);
            query(reader, "SELECT COUNT(*) FROM mc_order");
            long startNanos = System.nanoTime();
            var migration = executor.submit(() -> { migrate(ENTRY); return null; });
            try {
                org.awaitility.Awaitility.await().atMost(java.time.Duration.ofSeconds(10)).until(() ->
                        !scalar("SELECT COUNT(*) FROM performance_schema.metadata_locks WHERE OBJECT_SCHEMA=DATABASE() "
                                + "AND OBJECT_NAME='mc_order' AND LOCK_STATUS='PENDING'").equals("0"));
                assertThat(migration.isDone()).isFalse();
            } finally {
                reader.rollback();
            }
            migration.get(10, java.util.concurrent.TimeUnit.SECONDS);
            long elapsedMs = java.time.Duration.ofNanos(System.nanoTime() - startNanos).toMillis();
            String afterBytes = scalar("SELECT DATA_LENGTH+INDEX_LENGTH FROM information_schema.TABLES WHERE TABLE_SCHEMA=DATABASE() AND TABLE_NAME='mc_order'");
            System.out.println("COMPAT_DDL_OBSERVATION rows=6 mdlPending=true elapsedMs=" + elapsedMs
                    + " allocatedBytesBefore=" + beforeBytes + " allocatedBytesAfter=" + afterBytes);
        } finally {
            executor.shutdownNow();
        }
    }

    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    void upgradesNoPadSchemaWithoutChangingIdentitySemantics(boolean oldMasterApplied) throws Exception {
        noPadTables();
        if (oldMasterApplied) {
            migrate("db/changelog/db.changelog-master.yaml");
            // 对齐现场旧生成列变体：缺org_code空串条件且保留原唯一索引，不能只覆盖master标准表达式。
            sql("ALTER TABLE mc_order MODIFY direct_recharge_out_order_key varchar(191) COLLATE utf8mb4_0900_ai_ci "
                    + "GENERATED ALWAYS AS (CASE WHEN product_type=1 AND org_code IS NOT NULL "
                    + "AND out_orderId IS NOT NULL AND out_orderId<>'' THEN concat(org_code,':',out_orderId) ELSE NULL END) "
                    + "STORED COMMENT '直充订单唯一幂等键(org_code:out_orderId)'");
        } else try (var connection = connect(schema); var resources = new ClassLoaderResourceAccessor()) {
            var database = DatabaseFactory.getInstance().findCorrectDatabaseImplementation(new JdbcConnection(connection));
            try (var migration = new Liquibase(LegacySchemaPreparation.changelog(resources), resources, database)) {
                migration.update(new Contexts(), new LabelExpression());
            }
        }
        sql("INSERT INTO databasechangelog(ID,AUTHOR,FILENAME,DATEEXECUTED,ORDEREXECUTED,EXECTYPE,MD5SUM) "
                + "VALUES('other-history','fixture','legacy/history.xml','2020-01-01',100,'EXECUTED','9:unchanged')");
        sql("INSERT INTO mc_order(order_Id,org_code,out_orderId,product_type,order_price,update_time) VALUES"
                + "('p-plain','A35','out',1,137,'2020-01-02'),('p-space','A35','out ',1,211,'2020-01-03'),"
                + "('p-unicode','A35','café😀',1,307,'2020-01-04'),('old-only','OLD','untouched',1,419,'2020-01-05')");
        sql("INSERT INTO recharge_order_ext(order_id,org_code,out_order_sn,request_hash,request_hash_version,request_hash_alg,"
                + "persist_status,persist_source,validation_status) SELECT order_Id,org_code,out_orderId,'h','v1','SHA256',"
                + "'PERSISTED','MQ','VALID' FROM mc_order WHERE org_code='A35'");
        var before = facts();
        var priorLedger = ledger();
        migrate(ENTRY);
        assertThat(facts()).isEqualTo(before);
        assertThat(ledger()).containsAll(priorLedger);
        assertThat(scalar("SELECT COUNT(*) FROM mc_order WHERE trade_engine_owned=1")).isEqualTo("3");
        assertThat(scalar("SELECT trade_engine_owned FROM mc_order WHERE order_Id='old-only'")).isEqualTo("0");
        assertThat(scalar("SELECT direct_recharge_out_order_key IS NULL FROM mc_order WHERE order_Id='old-only'")).isEqualTo("1");
        assertThat(scalar("SELECT HEX(direct_recharge_out_order_key) FROM mc_order WHERE order_Id='p-space'"))
                .isEqualTo("4133353A6F757420");
        assertThat(scalar("SELECT direct_recharge_out_order_key FROM mc_order WHERE order_Id='p-unicode'"))
                .isEqualTo("A35:café😀");
        assertThat(scalar("SELECT COLLATION_NAME FROM information_schema.COLUMNS WHERE TABLE_SCHEMA=DATABASE() "
                + "AND TABLE_NAME='mc_order' AND COLUMN_NAME='direct_recharge_out_order_key'"))
                .isEqualTo("utf8mb4_0900_ai_ci");
        var ledger = ledger();
        var ddl = scalar("SHOW CREATE TABLE mc_order", 2);
        migrate(ENTRY);
        assertThat(ledger()).isEqualTo(ledger);
        assertThat(scalar("SHOW CREATE TABLE mc_order", 2)).isEqualTo(ddl);
        // 保留NO PAD尾随空格区分，同时不能把大小写/重音不敏感规则错误改成二进制。
        assertThatThrownBy(() -> sql("INSERT INTO mc_order(order_Id,org_code,out_orderId,product_type,trade_engine_owned) "
                + "VALUES('case-conflict','a35','OUT',1,1)")).hasMessageContaining("Duplicate entry");
        assertThatThrownBy(() -> sql("INSERT INTO mc_order(order_Id,org_code,out_orderId,product_type,trade_engine_owned) "
                + "VALUES('accent-conflict','A35','cafe😀',1,1)")).hasMessageContaining("Duplicate entry");
        sql("INSERT INTO mc_order(order_Id,org_code,out_orderId,product_type,trade_engine_owned) "
                + "VALUES('two-spaces','A35','out  ',1,1)");
        assertThat(scalar("SELECT COUNT(*) FROM mc_order WHERE trade_engine_owned=1")).isEqualTo("4");
    }

    @ParameterizedTest
    @ValueSource(strings = {
            "ALTER DATABASE %s CHARACTER SET utf8mb4 COLLATE utf8mb4_general_ci",
            "ALTER TABLE mc_order DEFAULT CHARACTER SET utf8mb4 COLLATE utf8mb4_general_ci",
            "ALTER TABLE mc_depart_record DEFAULT CHARACTER SET utf8mb4 COLLATE utf8mb4_general_ci",
            "ALTER TABLE mc_order MODIFY org_code varchar(64) COLLATE utf8mb4_general_ci",
            "ALTER TABLE recharge_order_ext MODIFY order_id varchar(100) COLLATE utf8mb4_bin NOT NULL",
            "ALTER TABLE mc_depart_record MODIFY type varchar(8) COLLATE utf8mb4_general_ci",
            "ALTER TABLE mc_order MODIFY direct_recharge_out_order_key varchar(191) COLLATE utf8mb4_general_ci "
                    + "GENERATED ALWAYS AS (CASE WHEN product_type=1 AND org_code IS NOT NULL AND org_code<>'' "
                    + "AND out_orderId IS NOT NULL AND out_orderId<>'' THEN concat(org_code,':',out_orderId) ELSE NULL END) STORED"})
    void refusesUnknownOrMixedNoPadCollationsBeforeWriting(String mutation) throws Exception {
        noPadTables();
        migrate("db/changelog/db.changelog-master.yaml");
        sql(mutation.contains("%s") ? mutation.formatted(schema) : mutation);
        var ddl = scalar("SHOW CREATE TABLE mc_order", 2);
        var ledger = ledger();
        assertThatThrownBy(() -> migrate(ENTRY)).hasStackTraceContaining(
                mutation.startsWith("ALTER DATABASE") ? "Unsupported database collation" : "NO PAD");
        assertThat(scalar("SHOW CREATE TABLE mc_order", 2)).isEqualTo(ddl);
        assertThat(ledger()).isEqualTo(ledger);
        assertThat(scalar("SELECT COUNT(*) FROM information_schema.COLUMNS WHERE TABLE_SCHEMA=DATABASE() "
                + "AND TABLE_NAME='mc_order' AND COLUMN_NAME='trade_engine_owned'")).isEqualTo("0");
    }

    @ParameterizedTest
    @ValueSource(ints = {126, 127})
    void enforcesNoPadGeneratedKeyLengthAtBoundary(int externalLength) throws Exception {
        noPadTables();
        try (var connection = connect(schema); var resources = new ClassLoaderResourceAccessor()) {
            var database = DatabaseFactory.getInstance().findCorrectDatabaseImplementation(new JdbcConnection(connection));
            try (var migration = new Liquibase(LegacySchemaPreparation.changelog(resources), resources, database)) {
                migration.update(new Contexts(), new LabelExpression());
            }
        }
        // 合成宽列只为越过191边界；不能由当前较窄的DTO长度限制掩盖迁移的长度守卫。
        sql("ALTER TABLE mc_order MODIFY out_orderId varchar(191)");
        sql("ALTER TABLE recharge_order_ext MODIFY out_order_sn varchar(191) NOT NULL");
        sql("INSERT INTO mc_order(order_Id,org_code,out_orderId,product_type) VALUES('boundary',REPEAT('a',64),REPEAT('b',"
                + externalLength + "),1)");
        sql("INSERT INTO recharge_order_ext(order_id,org_code,out_order_sn,request_hash,request_hash_version,request_hash_alg,"
                + "persist_status,persist_source,validation_status) SELECT order_Id,org_code,out_orderId,'h','v1','SHA256',"
                + "'PERSISTED','MQ','VALID' FROM mc_order");
        var before = facts();
        if (externalLength == 126) {
            migrate(ENTRY);
            assertThat(scalar("SELECT CHAR_LENGTH(direct_recharge_out_order_key) FROM mc_order")).isEqualTo("191");
        } else {
            assertThatThrownBy(() -> migrate(ENTRY)).hasStackTraceContaining("Owned identity incompatible with concatenated key");
        }
        assertThat(facts()).isEqualTo(before);
    }

    /** 仅转换本机随机schema的合成夹具，不读取远端配置或复制真实业务数据。 */
    private void noPadTables() throws Exception {
        sql("ALTER DATABASE " + schema + " CHARACTER SET utf8mb4 COLLATE utf8mb4_0900_ai_ci");
        oldTables();
        sql("ALTER TABLE mc_order CONVERT TO CHARACTER SET utf8mb4 COLLATE utf8mb4_0900_ai_ci");
        sql("ALTER TABLE mc_depart_record CONVERT TO CHARACTER SET utf8mb4 COLLATE utf8mb4_0900_ai_ci");
    }

    private void oldTables() throws Exception {
        try (var resource = getClass().getResourceAsStream("/db/fixture/production-compatibility-legacy.sql")) {
            assertThat(resource).isNotNull();
            sql(new String(resource.readAllBytes(), java.nio.charset.StandardCharsets.UTF_8));
        }
    }

    private void duplicates() throws Exception {
        sql("INSERT INTO mc_order(order_Id,org_code,out_orderId,product_type,order_status) VALUES"
                + "('split-A','OLD','split',1,'12'),('split-B','OLD','split',1,'13'),"
                + "('retry-A','OLD','retry',1,'12'),('retry-B','OLD','retry',1,'13'),"
                + "('unknown-A','OLD','unknown',1,'12'),('unknown-B','OLD','unknown',1,'13')");
        // 非对称金额/退款/数量及履约内容，避免全NULL/相同值掩盖误更新或串行。
        sql("UPDATE mc_order SET order_price=id*137,refund_order_price=id*11,num=id+1,product_price=id*101,"
                + "product_value=id*97,produt_code=CONCAT('sku-',id),parent_id=CONCAT('parent-',id),"
                + "supplier_channel=CONCAT('channel-',id),flow_id=id*17,account=CONCAT('synthetic-',id),"
                + "data=CONCAT('payload-',id),data_status=CONCAT('state-',id),res_data=CONCAT('result-',id),"
                + "remark=CONCAT('remark-',id),out_order_no=CONCAT('supplier-',id),coupon_type='codekey',order_type='fixture',"
                + "callback_url='http://127.0.0.1/fixture',request_ip='127.0.0.1',product_name=CONCAT('product-',id),"
                + "edit_time='2020-01-03',end_time='2020-01-04',success_time='2020-01-05',update_time='2020-01-02 03:04:05'");
    }

    private void migrate(String path) throws Exception {
        try (var connection = connect(schema); var resources = new ClassLoaderResourceAccessor()) {
            var database = DatabaseFactory.getInstance().findCorrectDatabaseImplementation(new JdbcConnection(connection));
            try (var migration = new Liquibase(path, resources, database)) {
                migration.update(new Contexts(), new LabelExpression());
            }
        }
    }

    private List<String> facts() throws Exception {
        // JSON_ARRAY保留NULL与空串差异及字段边界，仅排除本次有意改变的归属和生成列。
        return rows("SELECT JSON_ARRAY(id,order_Id,org_code,out_orderId,product_type,order_status,num,produt_code,"
                + "supplier_channel,account,data,data_status,remark,flow_id,create_time,edit_time,end_time,success_time,update_time,"
                + "product_name,product_price,product_value,out_order_no,order_price,refund_order_price,callback_url,request_ip,"
                + "res_data,parent_id,coupon_type,order_type) FROM mc_order ORDER BY order_Id");
    }

    private List<String> ledger() throws Exception {
        return rows("SELECT CONCAT_WS('|',ID,AUTHOR,FILENAME,MD5SUM,EXECTYPE) FROM databasechangelog ORDER BY ORDEREXECUTED");
    }

    private List<String> rows(String sql) throws Exception {
        try (var connection = connect(schema); var statement = connection.createStatement(); var result = statement.executeQuery(sql)) {
            var values = new ArrayList<String>();
            while (result.next()) values.add(result.getString(1));
            return values;
        }
    }

    private String scalar(String sql) throws Exception { return scalar(sql, 1); }
    private String scalar(String sql, int column) throws Exception {
        try (var connection = connect(schema)) { return query(connection, sql, column); }
    }
    private static String query(Connection connection, String sql) throws Exception { return query(connection, sql, 1); }
    private static String query(Connection connection, String sql, int column) throws Exception {
        try (var statement = connection.createStatement(); var result = statement.executeQuery(sql)) {
            assertThat(result.next()).isTrue();
            return result.getString(column);
        }
    }
    private void sql(String sql) throws Exception { try (var connection = connect(schema)) { execute(connection, sql); } }
    private static void execute(Connection connection, String sql) throws Exception {
        try (var statement = connection.createStatement()) { statement.execute(sql); }
    }
    private Connection connect(String target) throws Exception {
        return DriverManager.getConnection("jdbc:mysql://127.0.0.1:" + port + "/" + target
                + "?allowPublicKeyRetrieval=true&useSSL=false&allowMultiQueries=true&serverTimezone=Asia/Shanghai", "root", password);
    }
}
