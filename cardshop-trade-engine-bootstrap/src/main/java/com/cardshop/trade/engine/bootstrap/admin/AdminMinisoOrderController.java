package com.cardshop.trade.engine.bootstrap.admin;

import com.cardshop.trade.engine.api.v1.usecase.AdminMinisoCreate;
import com.cardshop.trade.engine.api.v1.usecase.V1CreateRechargeOrderUseCaseService;
import com.cardshop.trade.engine.application.logging.LogStormGuard;
import com.cardshop.trade.engine.application.v1.CreateRechargeOrderUseCase;
import com.cardshop.trade.engine.application.v1.V1CardApiResult;
import com.cardshop.trade.engine.application.v1.V1CardApiResultStatus;
import com.fasterxml.jackson.databind.JsonNode;
import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
import java.util.List;
import javax.sql.DataSource;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.ObjectProvider;
import org.springframework.beans.factory.annotation.Qualifier;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.http.HttpHeaders;
import org.springframework.http.MediaType;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.web.bind.annotation.*;
import reactor.core.publisher.Mono;

/** 专用服务身份的人工录单入口，不走 V1 token 或灰度代理。见详细设计「管理端人工录入名创直充」。 */
@RestController
@ConditionalOnProperty(name = "trade.engine.admin-order.bearer-token")
public final class AdminMinisoOrderController {
    private static final Logger LOG = LoggerFactory.getLogger(AdminMinisoOrderController.class);
    private static final List<String> TEXT_FIELDS = List.of("orgCode", "appId", "outOrderSn", "orderId", "parentProductId", "account");
    private final LogStormGuard logGuard = LogStormGuard.defaultGuard();
    private final byte[] credential;
    private final CreateRechargeOrderUseCase orders;
    private final AdminMinisoOrderPolicy policy;

    public AdminMinisoOrderController(@Value("${trade.engine.admin-order.bearer-token}") String secret,
                                      CreateRechargeOrderUseCase orders, @Qualifier("dataSource") ObjectProvider<DataSource> db) {
        credential = secret.matches("[A-Za-z0-9._~+/=-]+") ? ("Bearer " + secret).getBytes(StandardCharsets.UTF_8) : null;
        this.orders = orders;
        var primary = db.getIfAvailable();
        this.policy = primary == null ? null : new AdminMinisoOrderPolicy(new JdbcTemplate(primary));
    }

    @PostMapping(value="/internal/admin/miniso/orders", consumes=MediaType.APPLICATION_JSON_VALUE)
    public Mono<V1CardApiResult> create(@RequestHeader HttpHeaders headers, @RequestBody Mono<JsonNode> payload) {
        var auth = headers.get(HttpHeaders.AUTHORIZATION);
        if (credential == null || auth == null || auth.size() != 1
                || !MessageDigest.isEqual(credential, auth.getFirst().getBytes(StandardCharsets.UTF_8)))
            return Mono.just(V1CardApiResultStatus.AUTH_FAILED.result());
        return payload.flatMap(body -> {
            if (!body.isObject() || body.size() != TEXT_FIELDS.size()+1 || !body.path("num").isIntegralNumber()
                    || !body.path("num").canConvertToInt() || TEXT_FIELDS.stream().anyMatch(k -> !body.path(k).isTextual()))
                return Mono.just(V1CardApiResultStatus.PARAM_ERROR.result());
            var command = new AdminMinisoCreate(body.get("orgCode").textValue(), body.get("appId").textValue(),
                    body.get("outOrderSn").textValue(), body.get("orderId").textValue(), body.get("parentProductId").textValue(),
                    body.get("account").textValue(), body.get("num").intValue());
            if (!(orders instanceof V1CreateRechargeOrderUseCaseService service) || policy == null)
                return Mono.just(V1CardApiResultStatus.SYSTEM_BUSY.result());
            return Mono.fromCompletionStage(service.createAdminMinisoOrder(command, policy));
        }).switchIfEmpty(Mono.just(V1CardApiResultStatus.PARAM_ERROR.result())).onErrorResume(ex -> {
            // 不记录正文或账户；超时不能当作未受理，更不能代理到旧系统。
            if (logGuard.shouldLog("admin.miniso.create.unknown").shouldLog()) LOG.error("人工录单结果未知", ex);
            return Mono.just(V1CardApiResultStatus.SYSTEM_BUSY.result());
        });
    }
}
