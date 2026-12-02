package com.cardshop.trade.engine.bootstrap.admin;

import static org.mockito.Mockito.*;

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
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.support.StaticListableBeanFactory;
import org.springframework.http.MediaType;
import org.springframework.test.web.reactive.server.WebTestClient;

class MinisoStoreRefundControllerTest {
    private static final String PATH = "/internal/miniso/refunds/commit";
    private static final String COMMAND = """
            {"eventId":71,"orderId":"O1","orgCode":"A39","batchId":100023}
            """;

    @Test
    void onlyAuthorizedValidRequestsCanConfirmACompletedTransaction() {
        var worker = mock(MinisoStoreRefundTransactions.class);
        var client = WebTestClient.bindToController(new MinisoStoreRefundController("fixture-only", worker,
                new StaticListableBeanFactory().getBeanProvider(MybatisMinisoWriteOffStore.class))).build();
        post(client, COMMAND, "Bearer wrong-scope").expectStatus().isUnauthorized();
        post(client, COMMAND, "Bearer fixture-only", "Bearer fixture-only").expectStatus().isUnauthorized();
        post(client, COMMAND.replace("100023", "100023.5"), "Bearer fixture-only").expectStatus().isBadRequest();
        post(client, COMMAND.replace("100023", "100023,\"laterUseTimeMs\":1234"), "Bearer fixture-only").expectStatus().isBadRequest();
        verifyNoInteractions(worker);
        when(worker.commit(71, "O1", "A39", 100023, null, null))
                .thenReturn(false, true).thenThrow(new IllegalStateException("fixture"));
        post(client, COMMAND, "Bearer fixture-only").expectStatus().isEqualTo(409);
        post(client, COMMAND, "Bearer fixture-only").expectStatus().isNoContent().expectBody().isEmpty();
        post(client, COMMAND, "Bearer fixture-only").expectStatus().isEqualTo(503);
    }

    @Test
    void protectedRoundEndpointRequiresTheDedicatedIdentity() {
        var events = mock(MinisoWriteOffEventMapper.class);
        var writeoffs = new MybatisMinisoWriteOffStore(events, mock(MinisoReceiptMapper.class), mock(MinisoCouponGuardMapper.class),
                mock(RechargeNotifyTaskPort.class), new V12RedemptionNotifyPayloadSigner(mock(V12SigningCredentialStorePort.class)),
                mock(org.springframework.transaction.PlatformTransactionManager.class), Clock.systemUTC(), 2, Duration.ofSeconds(1), 5);
        var beans = new org.springframework.beans.factory.support.DefaultListableBeanFactory();
        beans.registerSingleton("round", writeoffs);
        var client = WebTestClient.bindToController(new MinisoStoreRefundController("fixture-only",
                mock(MinisoStoreRefundTransactions.class), beans.getBeanProvider(MybatisMinisoWriteOffStore.class))).build();
        String path = "/internal/miniso/writeoffs/round";
        String body = "{\"couponCode\":\"00123\",\"useTime\":\"2026-12-01 10:00:05\"}";
        client.post().uri(path).header("Authorization", "Bearer other").contentType(MediaType.APPLICATION_JSON)
                .bodyValue(body).exchange().expectStatus().isUnauthorized();
        verifyNoInteractions(events);
        client.post().uri(path).header("Authorization", "Bearer fixture-only").contentType(MediaType.APPLICATION_JSON)
                .bodyValue(body).exchange().expectStatus().isEqualTo(503);
        verify(events).watermark("00123");
    }

    private static WebTestClient.ResponseSpec post(WebTestClient client, String body, String... authorization) {
        return client.post().uri(PATH).header("Authorization", authorization).contentType(MediaType.APPLICATION_JSON)
                .bodyValue(body).exchange();
    }
}
