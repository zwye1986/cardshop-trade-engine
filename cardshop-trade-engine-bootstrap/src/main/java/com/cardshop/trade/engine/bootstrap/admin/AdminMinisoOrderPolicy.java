package com.cardshop.trade.engine.bootstrap.admin;

import com.cardshop.trade.engine.api.v1.usecase.AdminMinisoCreate;
import com.cardshop.trade.engine.application.v1.V1CardApiResult;
import com.cardshop.trade.engine.application.v1.V1CardApiResultStatus;
import com.cardshop.trade.engine.application.v1.V1ProductSelection;
import org.springframework.jdbc.core.JdbcTemplate;

/** 复用旧卡管限额统计口径；只读取主库，不调用旧库存、扣款或投递。见详细设计「管理端人工录入名创直充」。 */
record AdminMinisoOrderPolicy(JdbcTemplate db) implements AdminMinisoCreate.Policy {
    @Override public boolean owns(AdminMinisoCreate c) {
        // MySQL 字符串比较可能忽略大小写或尾部空格，取回后作精确比较，不仅依靠 SQL 谓词。
        var matches = db.query("""
                select org_code,out_order_sn,order_id,owner,parent_product_id,account,num
                from recharge_admin_order_route where org_code=? and out_order_sn=? and order_id=? and owner='ENGINE'
                """, (r, i) -> c.orgCode().equals(r.getString(1)) && c.outOrderSn().equals(r.getString(2))
                && c.orderId().equals(r.getString(3)) && "ENGINE".equals(r.getString(4))
                && c.parentProductId().equals(r.getString(5)) && c.account().equals(r.getString(6))
                && c.num().longValue() == r.getLong(7), c.orgCode(), c.outOrderSn(), c.orderId());
        return matches.size() == 1 && matches.getFirst();
    }

    @Override public V1CardApiResult check(AdminMinisoCreate c, V1ProductSelection p) {
        long price = p.salePriceCent();
        // Redis 仍负责原子资金预扣；旧后台规则额外要求非授信商户并在主库检查余额。
        var authorized = db.queryForObject("""
                select count(*) from mc_ext_depart where org_code=? and app_id=? and depart_status=0 and credit_status='0' and balance>=?
                """, Long.class, c.orgCode(), c.appId(), price);
        if (authorized != 1L) return V1CardApiResultStatus.BALANCE_OR_MERCHANT_FAILED.result("不支持的账户模式或余额不足");
        if (db.queryForObject("select count(*) from mc_order where order_Id=?", Long.class, c.orderId()) != 0L)
            return V1CardApiResultStatus.ORDER_DUPLICATE.result();

        var limits = db.query("""
                select p.limit_number from mc_depart_product dp join mc_product p on p.product_id=dp.product_id
                where dp.org_code=? and dp.parent_id=? and dp.product_id=? and dp.status='1' and p.status='1'
                and p.channel='MINISO' and p.type=1 and dp.price=? and dp.price>=p.base_price
                """, (r, i) -> r.getLong(1), c.orgCode(), c.parentProductId(), p.selectedProductId(), price);
        if (limits.size() != 1) return V1CardApiResultStatus.BUSINESS_FAILED.result("商品授权或售价不匹配");
        // 原后台按账号＋子商品跨机构统计 NEW/WAIT/SUCCESS/SUCCESS_HD，当日以数据库时区为准。
        if (limits.getFirst() > 0 && db.queryForObject("""
                select count(*) from mc_order where account=? and produt_code=? and order_status in ('0','2','12','13')
                and date(create_time)=current_date
                """, Long.class, c.account(), p.selectedProductId()) >= limits.getFirst())
            return V1CardApiResultStatus.BUSINESS_FAILED.result("该账号已达当日限量");

        // 优先公共限额；同级多条采用严格值，不因数据库返回顺序不同而放宽限额。
        var quotas = db.query("""
                select quota from mc_product_set where product_id=? and status=1
                and (org_code=? or (org_code is null and is_public=1)) order by is_public desc,quota asc limit 1
                """, (r, i) -> r.getBigDecimal(1), c.parentProductId(), c.orgCode());
        if (!quotas.isEmpty()) {
            var used = db.queryForObject("""
                    select coalesce(sum(order_price),0) from mc_order where org_code=? and parent_id=?
                    and order_status in ('2','12') and create_time>=current_date
                    """, java.math.BigDecimal.class, c.orgCode(), c.parentProductId());
            if (quotas.getFirst() == null || used.add(java.math.BigDecimal.valueOf(price)).compareTo(quotas.getFirst()) >= 0)
                return V1CardApiResultStatus.BUSINESS_FAILED.result("商品限额，请明日购买");
        }
        return null;
    }
}
