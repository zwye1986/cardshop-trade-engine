package com.cardshop.trade.engine.infrastructure.config;

import com.cardshop.trade.engine.application.recharge.*;
import com.cardshop.trade.engine.application.v1.crypto.V12SigningCredentialStorePort;
import com.cardshop.trade.engine.infrastructure.persistence.MinisoStoreRefundTransactions;
import com.cardshop.trade.engine.infrastructure.persistence.MybatisMinisoWriteOffStore;
import com.cardshop.trade.engine.infrastructure.persistence.mapper.*;
import com.cardshop.trade.engine.infrastructure.supplier.miniso.MinisoHttpClient;
import com.cardshop.trade.engine.infrastructure.supplier.miniso.MinisoWriteOffAuthenticatorAdapter;
import com.fasterxml.jackson.databind.ObjectMapper;

import org.springframework.boot.autoconfigure.AutoConfiguration;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.boot.context.properties.EnableConfigurationProperties;
import org.springframework.context.annotation.Bean;
import org.springframework.beans.factory.ObjectProvider;
import org.springframework.beans.factory.annotation.Qualifier;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.transaction.PlatformTransactionManager;

import javax.sql.DataSource;
import java.time.*;

/** 名创核销晚装配，显式启用后依赖全部必需，禁止条件缺失退化noop。 参见docs/交行直充业务系统详细设计.md「9.5」。 */
@AutoConfiguration(
        afterName =
                "com.cardshop.trade.engine.infrastructure.config.TradeEngineMybatisPersistenceAutoConfiguration")
@EnableConfigurationProperties(MinisoWriteOffProperties.class)
public class MinisoWriteOffAutoConfiguration {
    @Bean
    public MinisoWriteOffObserver minisoWriteOffObserver(
            org.springframework.beans.factory.ObjectProvider<
                            io.micrometer.core.instrument.MeterRegistry>
                    registry,
            org.springframework.beans.factory.ObjectProvider<MinisoWriteOffEventMapper> events,
            org.springframework.beans.factory.ObjectProvider<Clock> clock) {
        var meters = registry.getIfAvailable();
        return meters == null
                ? MinisoWriteOffObserver.NOOP
                : new com.cardshop.trade.engine.infrastructure.observability.MinisoWriteOffMetrics(
                        meters, events, clock.getIfAvailable(Clock::systemUTC));
    }

    /** 和退款内部入口同一开关；与核销 Job 独立，并绑定共享主库。见详细设计 9.8。 */
    @Bean
    @ConditionalOnProperty(name = "trade.engine.supplier.miniso.refund.internal-enabled", havingValue = "true")
    public MinisoStoreRefundTransactions minisoStoreRefundTransactions(@Qualifier("dataSource") DataSource dataSource,
            MinisoWriteOffEventMapper events, MinisoReceiptMapper receipts, MinisoCouponGuardMapper guards,
            PlatformTransactionManager transactionManager, Clock clock) {
        return new MinisoStoreRefundTransactions(new JdbcTemplate(dataSource), events, receipts, guards, transactionManager, clock);
    }

    /** Mapper扫描晚于普通配置条件判断，凭据Store须在SqlSessionFactory之后兜底装配。 */
    @Bean
    @org.springframework.boot.autoconfigure.condition.ConditionalOnBean(
            org.apache.ibatis.session.SqlSessionFactory.class)
    @org.springframework.boot.autoconfigure.condition.ConditionalOnMissingBean(
            com.cardshop.trade.engine.infrastructure.persistence.MinisoReceiptStore.class)
    public com.cardshop.trade.engine.infrastructure.persistence.MinisoReceiptStore
            minisoReceiptStore(
                    MinisoReceiptMapper receipts,
                    MinisoCouponGuardMapper guards,
                    Clock clock,
                    org.springframework.beans.factory.ObjectProvider<MinisoWriteOffProtection>
                            protection) {
        return new com.cardshop.trade.engine.infrastructure.persistence.MinisoReceiptStore(
                receipts, guards, clock, protection::getObject);
    }

    /** 作废保护随真实持久化装配，关闭恢复Job不能绕过既有事件；参见docs/交行直充业务系统详细设计.md「9.5」。 */
    @Bean
    @org.springframework.boot.autoconfigure.condition.ConditionalOnBean(
            org.apache.ibatis.session.SqlSessionFactory.class)
    public MinisoWriteOffProtection minisoWriteOffProtection(
            MinisoWriteOffEventMapper events,
            MinisoReceiptMapper receipts,
            MinisoCouponGuardMapper guards,
            MinisoSharedCallbackInboxMapper inbox,
            PlatformTransactionManager tm,
            Clock clock,
            MinisoWriteOffProperties settings) {
        return new com.cardshop.trade.engine.infrastructure.persistence
                .MybatisMinisoWriteOffProtection(
                events, receipts, guards, inbox, tm, clock, settings.getTransactionTimeoutSeconds());
    }

    @Bean
    @org.springframework.boot.autoconfigure.condition.ConditionalOnExpression(
            "${trade.engine.supplier.miniso.callback.enabled:false} || "
                    + "${trade.engine.supplier.miniso.callback.processing-enabled:false}")
    public MybatisMinisoWriteOffStore minisoWriteOffStore(
            MinisoWriteOffEventMapper events,
            MinisoReceiptMapper receipts,
            MinisoCouponGuardMapper guards,
            RechargeNotifyTaskPort tasks,
            org.springframework.beans.factory.ObjectProvider<V12SigningCredentialStorePort> credentialProvider,
            org.springframework.beans.factory.ObjectProvider<MerchantNotifyPreparationService> preparation,
            PlatformTransactionManager tm,
            Clock clock,
            MinisoWriteOffProperties settings,
            MinisoWriteOffObserver observer,
            ObjectProvider<TradeEngineProperties> properties,
            ObjectProvider<java.net.http.HttpClient> httpClient,
            ObjectProvider<ObjectMapper> objectMapper) {
        var credentials = credentialProvider.getIfAvailable(V12SigningCredentialStorePort::unavailable);
        var preparationService = preparation.getIfAvailable();
        // 详细设计9.8及2104通知：仅处理且无统一准备器时要求HMAC，接收独立运行。
        if (settings.isProcessingEnabled() && preparationService == null && !credentials.available())
            throw new IllegalStateException(
                    "MINISO processing requires persistent merchant signing-key store");
        var config = properties.getIfAvailable();
        var supplier = config == null ? null : config.getSupplier().getMiniso();
        var client = supplier != null && supplier.isEnabled()
                ? new MinisoHttpClient(supplier.settings(), httpClient.getObject(), objectMapper.getObject()) : null;
        return new MybatisMinisoWriteOffStore(
                events,
                receipts,
                guards,
                tasks,
                new V12RedemptionNotifyPayloadSigner(credentials),
                tm,
                clock,
                settings.getMaxRetryCount(),
                Duration.ofSeconds(settings.getRetryBackoffSeconds()),
                settings.getTransactionTimeoutSeconds(),
                observer, preparationService, (coupon, batch) -> client == null ? null : lookupRound(client, coupon, batch));
    }

    /** 同券同批次仅一条当前核销快照才可作为逐轮证据；签名和预算复用名创只读客户端。见详细设计9.8。 */
    private static MybatisMinisoWriteOffStore.RoundEvidence lookupRound(MinisoHttpClient client, String coupon, int batch) {
        try {
            var response = client.selectUserCouponList(java.util.List.of(coupon));
            var body = response.body();
            if (response.httpStatus() != 200 || body == null || !body.path("code").isIntegralNumber()
                    || body.path("code").longValue() != 200 || !body.path("data").isArray()) return null;
            com.fasterxml.jackson.databind.JsonNode found = null;
            for (var row : body.path("data")) {
                String code = row.path("couponCode").textValue();
                if (code == null || code.isEmpty()) return null;
                if (!coupon.equals(code)) continue;
                if (found != null) return null;
                found = row;
            }
            if (found == null) return null;
            var batchId = found.path("resourceBatchId");
            var state = found.path("state");
            var time = found.path("useTime");
            String useOrder = found.path("useOrderNo").textValue();
            return batchId.isIntegralNumber() && batchId.canConvertToInt() && batchId.intValue() == batch
                    && state.isIntegralNumber() && state.canConvertToInt() && state.intValue() == 2
                    && time.isIntegralNumber() && time.canConvertToLong() && time.longValue() > 0
                    && useOrder != null && !useOrder.isBlank() && useOrder.codePointCount(0, useOrder.length()) <= 128
                    ? new MybatisMinisoWriteOffStore.RoundEvidence(
                            LocalDateTime.ofInstant(Instant.ofEpochMilli(time.longValue()), ZoneOffset.ofHours(8)), useOrder)
                    : null;
        } catch (java.io.IOException | InterruptedException failure) {
            if (failure instanceof InterruptedException) Thread.currentThread().interrupt();
            // 边界按异常类别限频，不能携带响应正文、目标地址或签名。
            var safe = new MinisoWriteOffException(MinisoWriteOffException.Reason.DB_UNAVAILABLE);
            safe.setStackTrace(failure.getStackTrace());
            throw safe;
        }
    }

    /** 接收与处理独立启用时都检查持久结构；探针不标记Job已扫描，参见详细设计9.8。 */
    @Bean
    @org.springframework.boot.autoconfigure.condition.ConditionalOnExpression(
            "${trade.engine.supplier.miniso.callback.enabled:false} || "
                    + "${trade.engine.supplier.miniso.callback.processing-enabled:false}")
    public org.springframework.boot.ApplicationRunner minisoWriteOffSchemaProbe(
            MinisoWriteOffEventMapper events,
            MinisoReceiptMapper receipts,
            MinisoWriteOffObserver observer,
            Clock clock) {
        return args -> {
            try {
                events.due(
                        LocalDateTime.ofInstant(clock.instant(), ZoneId.of("Asia/Shanghai")),
                        1,
                        0,
                        1);
                receipts.useTime("__miniso_schema_probe__");
                events.terminalDecisionPresent("__miniso_schema_probe__");
            } catch (RuntimeException ex) {
                throw com.cardshop.trade.engine.infrastructure.persistence.MinisoWriteOffFailures
                        .storage(ex);
            }
            observer.started();
        };
    }

    @Bean
    @ConditionalOnProperty(
            prefix = "trade.engine.supplier.miniso.callback",
            name = "enabled",
            havingValue = "true")
    public ReceiveMinisoWriteOffService receiveMinisoWriteOffService(
            MinisoWriteOffStore store,
            MinisoWriteOffProperties settings,
            MinisoWriteOffObserver observer) {
        return new ReceiveMinisoWriteOffService(
                new MinisoWriteOffAuthenticatorAdapter(settings.getKey2()), store, observer);
    }
}
