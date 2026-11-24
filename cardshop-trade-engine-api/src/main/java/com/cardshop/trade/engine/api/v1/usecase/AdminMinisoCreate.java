package com.cardshop.trade.engine.api.v1.usecase;

import com.cardshop.trade.engine.application.v1.V1CardApiResult;
import com.cardshop.trade.engine.application.v1.V1ProductSelection;

/** 旧管理服务专用命令，不作为公开 V1 协议字段。见详细设计「管理端人工录入名创直充」。 */
public record AdminMinisoCreate(String orgCode, String appId, String outOrderSn, String orderId,
                               String parentProductId, String account, Integer num) {
    public boolean valid() {
        return orgCode != null && !orgCode.isBlank() && orgCode.length() <= 64
                && appId != null && !appId.isBlank()
                && outOrderSn != null && outOrderSn.startsWith("SG_") && outOrderSn.length() <= 100
                && !outOrderSn.substring(3).isBlank()
                // 独立号段；公开 V1 同秒随机号在尚未落库时不能靠 SELECT 排除碰撞。
                && orderId != null && orderId.matches("A[0-9]{24}")
                && parentProductId != null && !parentProductId.isBlank() && parentProductId.length() <= 100
                && account != null && account.matches("1[3-9][0-9]{9}") && Integer.valueOf(1).equals(num);
    }

    /** 在 DB 执行器中对主库归属、金额、商品及当日限额做只读裁决。null 表示规则通过。 */
    public interface Policy {
        boolean owns(AdminMinisoCreate command);
        V1CardApiResult check(AdminMinisoCreate command, V1ProductSelection product);
    }
}
