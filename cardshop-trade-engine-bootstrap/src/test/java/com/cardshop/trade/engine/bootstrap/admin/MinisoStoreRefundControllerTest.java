package com.cardshop.trade.engine.bootstrap.admin;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.Mockito.*;

import com.cardshop.trade.engine.application.recharge.MinisoFulfillmentReceipt;
import com.cardshop.trade.engine.application.recharge.MinisoWriteOffNotification;
import com.cardshop.trade.engine.application.recharge.MinisoWriteOffObserver;
import com.cardshop.trade.engine.application.recharge.RechargeNotifyTaskPort;
import com.cardshop.trade.engine.application.recharge.V12RedemptionNotifyPayloadSigner;
import com.cardshop.trade.engine.application.v1.crypto.V12SigningCredentialStorePort;
import com.cardshop.trade.engine.infrastructure.persistence.MinisoStoreRefundTransactions;
import com.cardshop.trade.engine.infrastructure.persistence.MybatisMinisoWriteOffStore;
import com.cardshop.trade.engine.infrastructure.persistence.mapper.MinisoCouponGuardMapper;
import com.cardshop.trade.engine.infrastructure.persistence.mapper.MinisoReceiptMapper;
import com.cardshop.trade.engine.infrastructure.persistence.mapper.MinisoWriteOffEventMapper;
import java.time.Clock;
import java.time.Duration;
import java.time.LocalDateTime;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.support.StaticListableBeanFactory;
import org.springframework.boot.test.context.runner.ApplicationContextRunner;
import org.springframework.http.MediaType;
import org.springframework.test.web.reactive.server.WebTestClient;

class MinisoStoreRefundControllerTest {
    private static final String PATH = "/internal/miniso/refunds/commit";
    private static final String COMMAND = """
            {"eventId":71,"orderId":"O1","orgCode":"A39","batchId":100023}
            """;

    @Test
    void bothRoutesRequireExplicitOptIn() {
        var runner = new ApplicationContextRunner().withUserConfiguration(MinisoStoreRefundController.class)
                .withBean(MinisoStoreRefundTransactions.class, () -> mock(MinisoStoreRefundTransactions.class));
        runner.run(c -> assertThat(c).doesNotHaveBean(MinisoStoreRefundController.class));
        runner.withPropertyValues("trade.engine.supplier.miniso.refund.internal-enabled=false",
                        "trade.engine.supplier.miniso.refund.bearer-token=fixture-only")
                .run(c -> assertThat(c).doesNotHaveBean(MinisoStoreRefundController.class));
        runner.withPropertyValues("trade.engine.supplier.miniso.refund.internal-enabled=true")
                .run(c -> assertThat(c).hasSingleBean(MinisoStoreRefundController.class));
    }

    @Test
    void validRequestsWithoutBearerCanConfirmACompletedTransaction() {
        var worker = mock(MinisoStoreRefundTransactions.class);
        var client = WebTestClient.bindToController(new MinisoStoreRefundController(worker,
                new StaticListableBeanFactory().getBeanProvider(MybatisMinisoWriteOffStore.class))).build();
        post(client, COMMAND.replace("100023", "100023.5")).expectStatus().isBadRequest();
        post(client, COMMAND.replace("100023", "100023,\"laterUseTimeMs\":1234")).expectStatus().isBadRequest();
        verifyNoInteractions(worker);
        when(worker.commit(71, "O1", "A39", 100023, null, null))
                .thenReturn(false, true).thenThrow(new IllegalStateException("fixture"));
        post(client, COMMAND).expectStatus().isEqualTo(409);
        post(client, COMMAND).expectStatus().isNoContent().expectBody().isEmpty();
        post(client, COMMAND).expectStatus().isEqualTo(503);
    }

    @Test
    void protectedRoundEndpointChecksEvidenceWithoutBearer() {
        var events = mock(MinisoWriteOffEventMapper.class);
        var receipts = mock(MinisoReceiptMapper.class);
        var evidence = new MybatisMinisoWriteOffStore.RoundEvidence(
                LocalDateTime.of(2026, 12, 1, 10, 0, 7, 250_000_000), "supplier-round");
        var writeoffs = new MybatisMinisoWriteOffStore(events, receipts, mock(MinisoCouponGuardMapper.class),
                mock(RechargeNotifyTaskPort.class), new V12RedemptionNotifyPayloadSigner(mock(V12SigningCredentialStorePort.class)),
                mock(org.springframework.transaction.PlatformTransactionManager.class), Clock.systemUTC(), 2, Duration.ofSeconds(1),
                5, MinisoWriteOffObserver.NOOP, null, (coupon, batch) -> evidence);
        var beans = new org.springframework.beans.factory.support.DefaultListableBeanFactory();
        beans.registerSingleton("round", writeoffs);
        var client = WebTestClient.bindToController(new MinisoStoreRefundController(
                mock(MinisoStoreRefundTransactions.class), beans.getBeanProvider(MybatisMinisoWriteOffStore.class))).build();
        String path = "/internal/miniso/writeoffs/round";
        String body = "{\"couponCode\":\"00123\",\"useTime\":\"2026-12-01 10:00:05\"}";
        client.post().uri(path).contentType(MediaType.APPLICATION_JSON)
                .bodyValue(body).exchange().expectStatus().isEqualTo(503);
        var notice = new MinisoWriteOffNotification("00123", LocalDateTime.of(2026, 12, 1, 10, 0, 5));
        when(events.watermark("00123")).thenReturn(new MinisoWriteOffEventMapper.Watermark(
                "WRITEOFF_ROUND", notice.roundId(evidence.time(), evidence.useOrderNo()), evidence.time(),
                2, "NEW_ENGINE", "O1", "A39", 3));
        when(events.roundOwnerReady("O1", "00123", "2")).thenReturn(true);
        when(receipts.selectByCoupon("00123")).thenReturn(new MinisoFulfillmentReceipt(
                "O1", "A39", 71, "00123", "fixture", "2026-12-01 00:00:00", "2026-12-31 00:00:00", 1));
        client.post().uri(path).contentType(MediaType.APPLICATION_JSON)
                .bodyValue(body).exchange().expectStatus().isNoContent().expectBody().isEmpty();
    }

    private static WebTestClient.ResponseSpec post(WebTestClient client, String body) {
        return client.post().uri(PATH).contentType(MediaType.APPLICATION_JSON)
                .bodyValue(body).exchange();
    }
}
