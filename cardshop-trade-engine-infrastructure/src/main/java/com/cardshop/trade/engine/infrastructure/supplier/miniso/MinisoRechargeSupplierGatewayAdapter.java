package com.cardshop.trade.engine.infrastructure.supplier.miniso;

import com.cardshop.trade.engine.application.logging.LogStormGuard;
import com.cardshop.trade.engine.application.recharge.MinisoFulfillmentReceipt;
import com.cardshop.trade.engine.application.recharge.RechargeSupplierGatewayPort;
import com.cardshop.trade.engine.application.recharge.SupplierDispatchGatewayRequest;
import com.cardshop.trade.engine.application.recharge.SupplierGatewayResponse;
import com.cardshop.trade.engine.application.recharge.SupplierInvalidGatewayRequest;
import com.cardshop.trade.engine.application.recharge.SupplierQueryGatewayRequest;
import com.fasterxml.jackson.databind.JsonNode;
import java.io.IOException;
import java.util.List;
import java.util.Objects;
import java.util.Optional;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * 名创专属发券、查单和作废协议适配，只接受可与冻结订单逐字段核对的完整履约凭据。
 *
 * <p>参见 {@code docs/交行直充业务系统详细设计.md}「名创 MINISO 专属协议实施约束（2026-10-17）」。
 * 供应商返回不完整、网络中断或未知码均不代表明确失败：始终交回现有异步恢复链路，不触发退款。
 * 本类不读取实时商品、旧表库存或 rawPayload 中的批次，不修改订单状态；凭据交由成功事务保存。
 */
public final class MinisoRechargeSupplierGatewayAdapter implements RechargeSupplierGatewayPort {
    private static final Logger LOGGER = LoggerFactory.getLogger(MinisoRechargeSupplierGatewayAdapter.class);
    private static final String CHANNEL = "MINISO";
    private static final int CODE_SUCCESS = 200;
    private static final int HTTP_SUCCESS_START = 200;
    private static final int HTTP_SUCCESS_END = 300;
    private static final int SINGLE_COUPON = 1;
    private static final int STATUS_UNUSED = 0;
    private static final int STATUS_VOID = 3;
    private static final String UNKNOWN_CODE = "MINISO_RESULT_UNKNOWN";
    private static final String UNKNOWN_MESSAGE = "名创结果不可确认，等待原订单查证";
    private static final String DATE_PATTERN = "[0-9]{4}-[0-9]{2}-[0-9]{2} [0-9]{2}:[0-9]{2}:[0-9]{2}";
    private static final LogStormGuard LOG_GUARD = LogStormGuard.defaultGuard();

    private final MinisoHttpClient client;
    private final MinisoOrderSnapshotReader snapshots;

    public MinisoRechargeSupplierGatewayAdapter(MinisoHttpClient client, MinisoOrderSnapshotReader snapshots) {
        this.client = Objects.requireNonNull(client, "MINISO client is required");
        this.snapshots = Objects.requireNonNull(snapshots, "MINISO order snapshot reader is required");
    }

    /** 用已落库平台订单号与批次发券；不从事件号派生新远端订单号。 */
    @Override
    public SupplierGatewayResponse dispatch(SupplierDispatchGatewayRequest request) {
        return execute(request.orderId(), "dispatch", () -> {
            Optional<TrustedOrder> order = trusted(request.supplierChannel(), request.orgCode(),
                    request.orderId(), request.account());
            if (order.isEmpty()) return unknown(request.orderId(), null);
            TrustedOrder frozen = order.get();
            MinisoApiResponse response = client.batchGrandCoupon(frozen.snapshot().account(), frozen.batchId(),
                    frozen.snapshot().num(), frozen.snapshot().orderId());
            return issuance(response, frozen, false);
        });
    }

    /** 已使用、过期或已作废均证明曾成功发券，不能映射为发券失败。 */
    @Override
    public SupplierGatewayResponse query(SupplierQueryGatewayRequest request) {
        return execute(request.orderId(), "query", () -> {
            Optional<TrustedOrder> order = trusted(request.supplierChannel(), request.orgCode(),
                    request.orderId(), request.account());
            if (order.isEmpty()) return unknown(request.orderId(), null);
            return issuance(client.queryGrand(request.orderId()), order.get(), true);
        });
    }

    /**
     * 可信本地单券直接作废；已尝试或本地非未使用状态只允许原单查证，绝不再次作废。
     * 参见详细设计「MINISO本地凭据作废与未知结果恢复（2026-10-26）」。
     */
    @Override
    public SupplierGatewayResponse invalid(SupplierInvalidGatewayRequest request) {
        return execute(request.orderId(), request.queryOnly() ? "invalid-query" : "invalid", () -> {
            Optional<TrustedOrder> order = trusted(request.supplierChannel(), request.orgCode(),
                    request.orderId(), request.account());
            if (order.isEmpty()) return unknown(request.orderId(), null);
            Optional<MinisoFulfillmentReceipt> local = snapshots.localReceipt(request.orgCode(), request.orderId());
            // 作废是不可逆的外部副作用：本地凭据缺失时禁止仅凭远端同手机号/同批次猜测券码。
            if (local.isEmpty() || !matchesFrozenOrder(local.get(), order.get())) return unknown(request.orderId(), null);
            MinisoFulfillmentReceipt confirmed = local.get();
            if (request.queryOnly() || confirmed.couponStatus() != STATUS_UNUSED) {
                MinisoApiResponse query = client.queryGrand(request.orderId());
                return receipt(query, order.get(), true, confirmed)
                        .filter(remote -> remote.couponCode().equals(confirmed.couponCode())
                                && remote.couponStatus() == STATUS_VOID)
                        .map(remote -> success(query, remote))
                        .orElseGet(() -> unknown(request.orderId(), query.rawBody()));
            }
            MinisoApiResponse result = client.abandonUserCoupon(List.of(confirmed.couponCode()));
            if (completeVoid(result, confirmed.couponCode(), false)) {
                return SupplierGatewayResponse.failed(request.orderId(), Integer.toString(CODE_SUCCESS),
                        "名创明确拒绝目标券作废", result.rawBody()).withHttpStatus(result.httpStatus());
            }
            if (!completeVoid(result, confirmed.couponCode(), true)) return unknownResponse(request.orderId(), result);
            return success(result, new MinisoFulfillmentReceipt(confirmed.orderId(), confirmed.orgCode(),
                    confirmed.batchId(), confirmed.couponCode(), confirmed.phone(), confirmed.beginTime(),
                    confirmed.endTime(), STATUS_VOID));
        });
    }

    // 核销由独立 MinisoWriteOffCallbackController 接收并持久恢复，不混入主动HTTP客户端；参见详细设计9.5。

    /** 请求定位字段与已落库订单必须完全一致，且当前协议只支持单张券。 */
    private Optional<TrustedOrder> trusted(String channel, String orgCode, String orderId, String account) {
        if (!CHANNEL.equals(channel) || blank(orgCode) || blank(orderId) || blank(account)) return Optional.empty();
        return snapshots.find(orgCode, orderId).filter(snapshot -> orgCode.equals(snapshot.orgCode())
                && orderId.equals(snapshot.orderId()) && account.equals(snapshot.account())
                && snapshot.num() == SINGLE_COUPON).flatMap(snapshot -> {
                    String batch = snapshot.batchId();
                    if (batch == null || !batch.matches("[0-9]+") || batch.length() > 10) return Optional.empty();
                    // 先以 long 解析并检查范围，避免异常信息包含冻结字段原文。
                    long value = Long.parseLong(batch);
                    return value > 0 && value <= Integer.MAX_VALUE
                            ? Optional.of(new TrustedOrder(snapshot, (int) value)) : Optional.empty();
                });
    }

    private SupplierGatewayResponse issuance(MinisoApiResponse response, TrustedOrder order, boolean query) {
        return receipt(response, order, query).map(confirmed -> success(response, confirmed))
                .orElseGet(() -> unknown(order.snapshot().orderId(), response.rawBody()));
    }

    /** 不采用 Jackson 的宽松数值/文本强转，避免把缺失字段或字符串数组当成完整发券证明。 */
    private static Optional<MinisoFulfillmentReceipt> receipt(MinisoApiResponse response, TrustedOrder order, boolean query) {
        return receipt(response, order, query, null);
    }

    /**
     * 普通原单查单仅兼容潜客回包的显式 JSON null，凭据仍使用冻结订单手机号；首发不适用此例外。
     * 作废恢复允许缺手机号且沿用本地有效期，仍需确认同券已作废。参见详细设计「名创潜客原单查单」与作废恢复修订。
     */
    private static Optional<MinisoFulfillmentReceipt> receipt(MinisoApiResponse response, TrustedOrder order,
            boolean query, MinisoFulfillmentReceipt persistedReceipt) {
        if (!successfulEnvelope(response)) return Optional.empty();
        JsonNode data = response.body().path("data");
        if (!data.isArray() || data.size() != order.snapshot().num()) return Optional.empty();
        JsonNode coupon = data.get(0);
        JsonNode batchId = coupon.path("batchId");
        if (!coupon.isObject() || !batchId.isIntegralNumber() || !batchId.canConvertToInt()
                || batchId.intValue() != order.batchId()) return Optional.empty();
        JsonNode phone = coupon.path("phone");
        boolean allowMissingPhone = persistedReceipt != null
                ? phone.isMissingNode() || phone.isNull() || (phone.isTextual() && phone.textValue().isBlank())
                : query && phone.isNull();
        if (!allowMissingPhone && !text(coupon, "phone").equals(order.snapshot().account())) return Optional.empty();
        String code = text(coupon, "couponCode");
        String begin = persistedReceipt == null ? text(coupon, "beginTime") : persistedReceipt.beginTime();
        String end = persistedReceipt == null ? text(coupon, "endTime") : persistedReceipt.endTime();
        if (blank(code) || code.indexOf(',') >= 0 || !begin.matches(DATE_PATTERN) || !end.matches(DATE_PATTERN)) {
            return Optional.empty();
        }
        JsonNode status = coupon.get("status");
        int couponStatus = STATUS_UNUSED;
        if (status != null || query) {
            if (status == null || !status.isIntegralNumber() || !status.canConvertToInt()
                    || status.intValue() < STATUS_UNUSED || status.intValue() > STATUS_VOID) return Optional.empty();
            couponStatus = status.intValue();
            // 发券响应未约定状态字段：只兼容显式未使用，不能用矛盾状态制造发券成功。
            if (!query && couponStatus != STATUS_UNUSED) return Optional.empty();
        }
        try {
            return Optional.of(new MinisoFulfillmentReceipt(order.snapshot().orderId(), order.snapshot().orgCode(),
                    order.batchId(), code, order.snapshot().account(), begin, end, couponStatus));
        } catch (IllegalArgumentException exception) {
            // 完整日期校验失败仍保留供应商原文供受控审计；日志只采样安全异常栈，不包含日期或券码原值。
            logFailure(order.snapshot().orderId(), query ? "query" : "dispatch", exception);
            return Optional.empty();
        }
    }

    /**
     * 无网络地复核已保存的原始发券响应，维护工具与在线发券共用同一严格合同。
     * 参见详细设计「名创原始成功流水受控恢复」；不适用于缺手机号的查单响应，也不推断券实时状态。
     */
    public static Optional<MinisoFulfillmentReceipt> confirmIssuedReceipt(
            MinisoOrderSnapshot snapshot, MinisoApiResponse response) {
        if (snapshot == null || response == null || snapshot.num() != SINGLE_COUPON
                || blank(snapshot.account()) || blank(snapshot.orgCode()) || blank(snapshot.orderId())) {
            return Optional.empty();
        }
        String batch = snapshot.batchId();
        if (batch == null || !batch.matches("[0-9]+") || batch.length() > 10) return Optional.empty();
        long value = Long.parseLong(batch);
        if (value <= 0 || value > Integer.MAX_VALUE) return Optional.empty();
        return receipt(response, new TrustedOrder(snapshot, (int) value), false);
    }

    /**
     * 外部副作用前将持久凭据与冻结订单逐项核对；券码只能取本地单券事实，不能从载荷猜测。
     * 参见详细设计「MINISO本地凭据作废与未知结果恢复（2026-10-26）」。
     */
    private static boolean matchesFrozenOrder(MinisoFulfillmentReceipt local, TrustedOrder order) {
        return local.orgCode().equals(order.snapshot().orgCode()) && local.orderId().equals(order.snapshot().orderId())
                && local.batchId() == order.batchId() && local.phone().equals(order.snapshot().account())
                && local.couponCode().indexOf(',') < 0;
    }

    /** 两个数组均为合同必返字段；成功对象必须精确对应请求券且带 msg，不接受外来券或重复券。 */
    private boolean completeVoid(MinisoApiResponse response, String requestedCode, boolean success) {
        if (!successfulEnvelope(response)) return false;
        JsonNode data = response.body().path("data");
        JsonNode succeed = data.path(success ? "succeed" : "failed");
        JsonNode failed = data.path(success ? "failed" : "succeed");
        if (!data.isObject() || !succeed.isArray() || succeed.size() != SINGLE_COUPON
                || !failed.isArray() || !failed.isEmpty()) return false;
        JsonNode item = succeed.get(0);
        return item.isObject() && requestedCode.equals(text(item, "couponCode"))
                && item.path("msg").isTextual() && !item.path("msg").textValue().isBlank();
    }

    private static boolean successfulEnvelope(MinisoApiResponse response) {
        if (response.httpStatus() < HTTP_SUCCESS_START || response.httpStatus() >= HTTP_SUCCESS_END
                || !response.body().isObject()) return false;
        JsonNode code = response.body().path("code");
        return (code.isIntegralNumber() && code.canConvertToInt() && code.intValue() == CODE_SUCCESS)
                || (code.isTextual() && Integer.toString(CODE_SUCCESS).equals(code.textValue()));
    }

    private SupplierGatewayResponse success(MinisoApiResponse response, MinisoFulfillmentReceipt receipt) {
        return SupplierGatewayResponse.success(receipt.orderId(), Integer.toString(CODE_SUCCESS),
                "名创完整凭据已确认", response.rawBody()).withMinisoReceipt(receipt).withHttpStatus(response.httpStatus());
    }

    private static SupplierGatewayResponse unknown(String orderId, String raw) {
        return SupplierGatewayResponse.retryableFailed(orderId, UNKNOWN_CODE, UNKNOWN_MESSAGE, raw);
    }

    private static SupplierGatewayResponse unknownResponse(String orderId, MinisoApiResponse response) {
        var code = response.body() == null ? null : response.body().path("code");
        String businessCode = code != null && (code.isTextual() || code.isIntegralNumber()) ? code.asText() : UNKNOWN_CODE;
        return SupplierGatewayResponse.retryableFailed(orderId, businessCode, UNKNOWN_MESSAGE, response.rawBody())
                .withHttpStatus(response.httpStatus());
    }

    /** 高频重试只采样记录安全异常栈；原始异常的 message/cause 可能包含手机号、券码或连接密钥。 */
    private SupplierGatewayResponse execute(String orderId, String operation, SupplierCall call) {
        try {
            return call.perform();
        } catch (InterruptedException exception) {
            Thread.currentThread().interrupt();
            logFailure(orderId, operation, exception);
            return SupplierGatewayResponse.retryableFailed(orderId, exception.getClass().getSimpleName(), UNKNOWN_MESSAGE, null);
        } catch (IOException | RuntimeException exception) {
            logFailure(orderId, operation, exception);
            // HTTP 已返回的不可解析正文仍是受控流水证据，不能因安全异常省略了正文就丢失原始响应。
            if (exception instanceof MinisoHttpClient.InvalidResponseException invalid) return unknownResponse(orderId, invalid.response());
            return SupplierGatewayResponse.retryableFailed(orderId, exception.getClass().getSimpleName(), UNKNOWN_MESSAGE, null);
        }
    }

    private static void logFailure(String orderId, String operation, Exception exception) {
        if (LOG_GUARD.shouldLog("miniso.gateway." + operation).shouldLog()) {
            Exception sanitized = new Exception("MINISO operation failed: " + exception.getClass().getSimpleName());
            sanitized.setStackTrace(exception.getStackTrace());
            LOGGER.error("MINISO supplier result unknown orderId={} operation={}", orderId, operation, sanitized);
        }
    }

    private static String text(JsonNode node, String field) {
        JsonNode value = node.path(field);
        return value.isTextual() ? value.textValue() : "";
    }

    private static boolean blank(String value) { return value == null || value.isBlank(); }
    private record TrustedOrder(MinisoOrderSnapshot snapshot, int batchId) { }
    @FunctionalInterface
    private interface SupplierCall {
        SupplierGatewayResponse perform() throws IOException, InterruptedException;
    }
}
