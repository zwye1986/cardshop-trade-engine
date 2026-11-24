package com.cardshop.trade.engine.api.v1.security;

import java.util.Set;

/**
 * V1 入口机构禁入策略。
 *
 * <p>A11 已确认不在 V1 试点范围内，必须在 token 签发和已有 token 解析两处同时拒绝。
 * 不能只删除签名密钥，因为 {@code /auth/getToken} 会按商户自动重建当前密钥。
 */
public final class V1OrgAccessPolicy {

    private static final String DENIED_ORG_A11 = "A11";
    private static final Set<String> DENIED_ORG_CODES = Set.of(DENIED_ORG_A11);

    private V1OrgAccessPolicy() {
    }

    public static boolean isDenied(String orgCode) {
        return orgCode != null && DENIED_ORG_CODES.contains(orgCode.trim());
    }
}
