package com.cardshop.trade.engine.infrastructure.persistence.mapper;

import com.baomidou.mybatisplus.core.conditions.query.LambdaQueryWrapper;
import com.baomidou.mybatisplus.core.mapper.BaseMapper;
import com.cardshop.trade.engine.infrastructure.persistence.entity.McOrderDO;
import java.util.List;
import org.apache.ibatis.annotations.Insert;
import org.apache.ibatis.annotations.Mapper;
import org.apache.ibatis.annotations.Param;

/**
 * 旧系统订单事实表 `mc_order` Mapper。
 *
 * <p>参见 {@code docs/交行直充业务系统详细设计.md} 的「8. MySQL/Liquibase 持久化层」。
 * 查询优先使用 MyBatis-Plus LambdaWrapper；幂等插入因需要 `on duplicate key update` 使用单表注解 SQL。
 */
@Mapper
public interface McOrderMapper extends BaseMapper<McOrderDO> {

    /** 前缀只用于跳过普通订单的额外查询，不是归属证据。参见详细设计「管理端人工录入名创直充」。 */
    String MANUAL_EXTERNAL_PREFIX = "SG_";

    @org.apache.ibatis.annotations.Select("""
            select exists(select 1 from recharge_admin_order_route where order_id=#{orderId} and owner='ENGINE'
              and binary order_id=binary #{orderId} and binary org_code=binary #{org}
              and binary out_order_sn=binary #{external})
            """)
    boolean hasManualEngineClaim(@Param("orderId") String orderId, @Param("org") String org,
            @Param("external") String external);

    /** 同一落库事务仅补首次录入的账号姓名，不覆盖存量姓名或写普通商户订单。 */
    @org.apache.ibatis.annotations.Update("""
            <script>
            update mc_order o set account_name=(
              select r.account_name from recharge_admin_order_route r where r.order_id=o.order_Id and r.owner='ENGINE'
                and binary o.order_Id=binary r.order_id and binary o.org_code=binary r.org_code
                and binary o.out_orderId=binary r.out_order_sn)
            where o.order_Id in <foreach collection="ids" item="id" open="(" separator="," close=")">#{id}</foreach>
              and o.trade_engine_owned=1 and o.account_name is null
              and exists(select 1 from recharge_admin_order_route r where r.order_id=o.order_Id and r.owner='ENGINE'
                and r.account_name is not null and binary o.order_Id=binary r.order_id
                and binary o.org_code=binary r.org_code and binary o.out_orderId=binary r.out_order_sn)
            </script>
            """)
    int copyManualAccountNames(@Param("ids") List<String> ids);

    default void projectManualNames(List<McOrderDO> rows) {
        var ids = rows.stream().filter(row -> row.getOutOrderId().startsWith(MANUAL_EXTERNAL_PREFIX))
                .map(McOrderDO::getOrderId).toList();
        if (!ids.isEmpty()) copyManualAccountNames(ids);
    }

    /** 同商户直充受理/观察，锁定仅用于受理短事务；参见详细设计9.3.2。 */
    @org.apache.ibatis.annotations.Select("""
            <script>
            select order_Id,org_code,out_orderId,product_type,num,account,supplier_channel,
                   order_status,order_price,fail_code,fail_reason
            from mc_order where org_code=#{orgCode} and out_orderId=#{outOrderSn} and product_type=1
            <if test="lock">for update</if>
            </script>
            """)
    McOrderDO selectInvalidationOrder(@Param("orgCode") String orgCode,
            @Param("outOrderSn") String outOrderSn, @Param("lock") boolean lock);

    /**
     * 按直充幂等键写入订单事实，唯一冲突时保持原订单不变。
     */
    @Insert("""
            insert into mc_order (
              org_code,
              create_time,
              edit_time,
              produt_code,
              product_name,
              product_price,
              product_value,
              product_type,
              num,
              order_Id,
              out_orderId,
              out_order_no,
              order_price,
              refund_order_price,
              order_status,
              data_status,
              callback_url,
              request_ip,
              remark,
              supplier_channel,
              res_data,
              parent_id,
              account,
              coupon_type,
              order_type,
              trade_engine_owned,
              fail_code,
              fail_reason
            )
            values (
              #{orgCode},
              #{createTime},
              #{editTime},
              #{productCode},
              #{productName},
              #{productPrice},
              #{productValue},
              #{productType},
              #{num},
              #{orderId},
              #{outOrderId},
              #{outOrderNo},
              #{orderPrice},
              #{refundOrderPrice},
              #{orderStatus},
              #{dataStatus},
              #{callbackUrl},
              #{requestIp},
              #{remark},
              #{supplierChannel},
              #{resData},
              #{parentId},
              #{account},
              #{couponType},
              #{orderType},
              #{tradeEngineOwned},
              #{failCode},
              #{failReason}
            )
            on duplicate key update
              order_Id = order_Id
            """)
    int insertIfAbsent(McOrderDO order);

    /**
     * 批量写入订单事实。
     *
     * <p>参见 {@code docs/交行直充业务系统详细设计.md}「8.3 异步落库 Consumer」。批消费专用 adapter
     * 使用显式 multi-row SQL，避免批事务性能完全依赖 JDBC driver rewrite。
     */
    @Insert("""
            <script>
            insert into mc_order (
              org_code,
              create_time,
              edit_time,
              produt_code,
              product_name,
              product_price,
              product_value,
              product_type,
              num,
              order_Id,
              out_orderId,
              out_order_no,
              order_price,
              refund_order_price,
              order_status,
              data_status,
              callback_url,
              request_ip,
              remark,
              supplier_channel,
              res_data,
              parent_id,
              account,
              coupon_type,
              order_type,
              trade_engine_owned,
              fail_code,
              fail_reason
            )
            values
            <foreach collection="rows" item="row" separator=",">
            (
              #{row.orgCode},
              #{row.createTime},
              #{row.editTime},
              #{row.productCode},
              #{row.productName},
              #{row.productPrice},
              #{row.productValue},
              #{row.productType},
              #{row.num},
              #{row.orderId},
              #{row.outOrderId},
              #{row.outOrderNo},
              #{row.orderPrice},
              #{row.refundOrderPrice},
              #{row.orderStatus},
              #{row.dataStatus},
              #{row.callbackUrl},
              #{row.requestIp},
              #{row.remark},
              #{row.supplierChannel},
              #{row.resData},
              #{row.parentId},
              #{row.account},
              #{row.couponType},
              #{row.orderType},
              #{row.tradeEngineOwned},
              #{row.failCode},
              #{row.failReason}
            )
            </foreach>
            on duplicate key update
              order_Id = order_Id
            </script>
            """)
    int insertOrderBatchIfAbsent(@Param("rows") List<McOrderDO> rows);

    /** 批量读取不可变主单身份，保持事实写入和恢复路径同一合同；参见详细设计8.2.1。 */
    @org.apache.ibatis.annotations.Select("""
            <script>
            select order_Id,org_code,out_orderId,trade_engine_owned,product_type,order_price
            from mc_order where order_Id in
            <foreach collection="orderIds" item="orderId" open="(" separator="," close=")">
              #{orderId}
            </foreach>
            </script>
            """)
    List<McOrderDO> selectPersistIdentities(@Param("orderIds") List<String> orderIds);

    /**
     * 按平台订单号读取旧表订单事实。
     */
    default McOrderDO selectByOrderId(String orderId) {
        return selectOne(new LambdaQueryWrapper<McOrderDO>()
                .eq(McOrderDO::getOrderId, orderId)
                .last("limit 1"));
    }

    /** 履约写前先锁主单；显式只读裁决字段，不依赖锁外快照。参见详细设计9.8。 */
    default McOrderDO lockFulfillmentOrder(String orderId) {
        return selectOne(new LambdaQueryWrapper<McOrderDO>()
                .select(McOrderDO::getOrderId, McOrderDO::getOrgCode, McOrderDO::getOutOrderId,
                        McOrderDO::getSupplierChannel, McOrderDO::getOrderPrice, McOrderDO::getOrderStatus)
                .eq(McOrderDO::getOrderId, orderId).last("for update"));
    }

    /**
     * 按商户订单号读取直充订单事实。
     */
    default McOrderDO selectByOrgAndOutOrder(String orgCode, String outOrderSn) {
        return selectOne(new LambdaQueryWrapper<McOrderDO>()
                .eq(McOrderDO::getOrgCode, orgCode)
                .eq(McOrderDO::getOutOrderId, outOrderSn)
                .eq(McOrderDO::getProductType, 1)
                .last("limit 1"));
    }
}
