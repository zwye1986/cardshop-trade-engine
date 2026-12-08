package com.cardshop.trade.engine.bootstrap.admin;

import com.cardshop.trade.engine.application.logging.LogStormGuard;
import com.cardshop.trade.engine.application.recharge.MinisoWriteOffNotification;
import com.cardshop.trade.engine.infrastructure.persistence.MinisoStoreRefundTransactions;
import com.cardshop.trade.engine.infrastructure.persistence.MybatisMinisoWriteOffStore;
import com.fasterxml.jackson.databind.JsonNode;
import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
import java.time.LocalDateTime;
import java.time.format.DateTimeFormatter;
import java.time.format.DateTimeParseException;
import java.time.format.ResolverStyle;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.ObjectProvider;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.http.HttpHeaders;
import org.springframework.http.HttpStatus;
import org.springframework.http.MediaType;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestBody;
import org.springframework.web.bind.annotation.RequestHeader;
import org.springframework.web.bind.annotation.RestController;
import reactor.core.publisher.Mono;
import reactor.core.scheduler.Schedulers;

/** 只授权旧卡管的专用服务身份确认引擎退款。仅 204 表示事务提交，见《详细设计》9.8。 */
@RestController
@ConditionalOnProperty(name = "trade.engine.supplier.miniso.refund.bearer-token")
public final class MinisoStoreRefundController {
    private static final Logger LOG = LoggerFactory.getLogger(MinisoStoreRefundController.class);
    private static final DateTimeFormatter SECOND = DateTimeFormatter.ofPattern("uuuu-MM-dd HH:mm:ss")
            .withResolverStyle(ResolverStyle.STRICT);
    private final LogStormGuard logGuard = LogStormGuard.defaultGuard();
    private final byte[] credential;
    private final MinisoStoreRefundTransactions transactions;
    private final ObjectProvider<MybatisMinisoWriteOffStore> writeoffs;

    public MinisoStoreRefundController(@Value("${trade.engine.supplier.miniso.refund.bearer-token}") String token,
                                      MinisoStoreRefundTransactions transactions,
                                      ObjectProvider<MybatisMinisoWriteOffStore> writeoffs) {
        credential = token.matches("[A-Za-z0-9._~+/=-]+") ? ("Bearer " + token).getBytes(StandardCharsets.UTF_8) : null;
        this.transactions = transactions;
        this.writeoffs = writeoffs;
    }

    @PostMapping(value = "/internal/miniso/refunds/commit", consumes = MediaType.APPLICATION_JSON_VALUE)
    public Mono<ResponseEntity<Void>> commit(@RequestHeader HttpHeaders headers, @RequestBody Mono<JsonNode> body) {
        if (!authorized(headers)) {
            return Mono.just(ResponseEntity.status(HttpStatus.UNAUTHORIZED).build());
        }
        return body.flatMap(payload -> {
            var event = payload.path("eventId");
            var batch = payload.path("batchId");
            var later = payload.path("laterUseTimeMs");
            var useOrder = payload.path("laterUseOrderNo");
            String order = payload.path("orderId").textValue(), org = payload.path("orgCode").textValue();
            boolean hasLater = !later.isMissingNode() || !useOrder.isMissingNode();
            if (!payload.isObject() || payload.size() != (hasLater ? 6 : 4) || !text(order, 100) || !text(org, 64)
                    || !event.isIntegralNumber() || !event.canConvertToLong() || event.longValue() <= 0
                    || !batch.isIntegralNumber() || !batch.canConvertToInt() || batch.intValue() <= 0
                    || (hasLater && (!later.isIntegralNumber() || !later.canConvertToLong()
                    || later.longValue() <= 0 || !text(useOrder.textValue(), 128)))) {
                return Mono.just(ResponseEntity.badRequest().<Void>build());
            }
            return Mono.fromCallable(() -> transactions.commit(event.longValue(), order, org, batch.intValue(),
                            hasLater ? later.longValue() : null, useOrder.textValue()))
                    .subscribeOn(Schedulers.boundedElastic())
                    .map(committed -> ResponseEntity.status(committed ? HttpStatus.NO_CONTENT : HttpStatus.CONFLICT).<Void>build())
                    .onErrorResume(RuntimeException.class, error -> {
                        if (logGuard.shouldLog("miniso.refund.commit").shouldLog()) {
                            LOG.error("名创引擎退款提交结果未知, eventId={}", event.longValue(), error);
                        }
                        return Mono.just(ResponseEntity.status(HttpStatus.SERVICE_UNAVAILABLE).build());
                    });
        }).defaultIfEmpty(ResponseEntity.badRequest().build());
    }

    /** 旧卡管只转发已验签的核销提示；引擎拒绝使用该入口创建首次事件，见详细设计9.8。 */
    @PostMapping(value = "/internal/miniso/writeoffs/round", consumes = MediaType.APPLICATION_JSON_VALUE)
    public Mono<ResponseEntity<Void>> round(@RequestHeader HttpHeaders headers, @RequestBody Mono<JsonNode> body) {
        if (!authorized(headers)) return Mono.just(ResponseEntity.status(HttpStatus.UNAUTHORIZED).build());
        return body.flatMap(payload -> {
            String coupon = payload.path("couponCode").textValue(), time = payload.path("useTime").textValue();
            if (!payload.isObject() || payload.size() != 2 || !text(coupon, 128) || !coupon.matches("[0-9]+")
                    || time == null || time.length() != 19) return Mono.just(ResponseEntity.badRequest().<Void>build());
            final MinisoWriteOffNotification notice;
            try {
                notice = new MinisoWriteOffNotification(coupon, LocalDateTime.parse(time, SECOND));
            } catch (DateTimeParseException invalid) {
                return Mono.just(ResponseEntity.badRequest().<Void>build());
            }
            return Mono.fromCallable(() -> {
                writeoffs.getObject().acceptProtected(notice);
                return ResponseEntity.noContent().<Void>build();
            }).subscribeOn(Schedulers.boundedElastic()).onErrorResume(RuntimeException.class, error -> {
                if (logGuard.shouldLog("miniso.writeoff.round").shouldLog()) {
                    var safe = new IllegalStateException("MINISO writeoff round: " + error.getClass().getSimpleName());
                    safe.setStackTrace(error.getStackTrace());
                    LOG.warn("名创引擎再核销暂未确认, eventId={}", notice.eventId(), safe);
                }
                return Mono.just(ResponseEntity.status(HttpStatus.SERVICE_UNAVAILABLE).build());
            });
        }).defaultIfEmpty(ResponseEntity.badRequest().build());
    }

    private boolean authorized(HttpHeaders headers) {
        var auth = headers.get(HttpHeaders.AUTHORIZATION);
        return credential != null && auth != null && auth.size() == 1
                && MessageDigest.isEqual(credential, auth.getFirst().getBytes(StandardCharsets.UTF_8));
    }

    private static boolean text(String value, int max) {
        return value != null && !value.isBlank() && value.codePointCount(0, value.length()) <= max;
    }
}
