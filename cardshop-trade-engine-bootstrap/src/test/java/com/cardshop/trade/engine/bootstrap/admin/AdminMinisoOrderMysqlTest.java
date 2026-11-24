package com.cardshop.trade.engine.bootstrap.admin;

import com.cardshop.trade.engine.api.v1.protocol.V1ProtocolPrecheckService;
import com.cardshop.trade.engine.api.v1.usecase.V1CreateRechargeOrderUseCaseService;
import com.cardshop.trade.engine.api.v1.usecase.V1RechargeAcceptSettings;
import com.cardshop.trade.engine.application.recharge.*;
import com.cardshop.trade.engine.application.v1.*;
import com.cardshop.trade.engine.domain.service.RequestHashCanonicalizer;
import java.time.*;
import java.util.*;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.atomic.AtomicInteger;
import javax.sql.DataSource;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.condition.EnabledIfSystemProperty;
import org.springframework.beans.factory.support.DefaultListableBeanFactory;
import org.springframework.http.MediaType;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.jdbc.datasource.DriverManagerDataSource;
import org.springframework.test.web.reactive.server.WebTestClient;
import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.Mockito.mock;

/** WebFlux 到主库归属和计价准入的隔离合同，仅替代选品及 Redis/MQ 端口，不加载应用 profile。 */
@EnabledIfSystemProperty(named="production.compatibility.mysqlTests", matches="true")
class AdminMinisoOrderMysqlTest {
    @Test void trustedRequestUsesSelectedPriceAndNeverAcceptsUnauthorizedOrOverQuotaOrders() {
        int port = Integer.parseInt(System.getenv("LEGACY_SCHEMA_TEST_PORT"));
        assertThat(port).isBetween(1024,65535).isNotEqualTo(3306);
        String base="jdbc:mysql://127.0.0.1:"+port+"/", options="?allowPublicKeyRetrieval=true&useSSL=false";
        String schema="admin_policy_"+UUID.randomUUID().toString().replace("-", "");
        String password=System.getenv("LEGACY_SCHEMA_TEST_PASSWORD");
        var root=new JdbcTemplate(new DriverManagerDataSource(base+"mysql"+options,"root",password));
        root.execute("CREATE DATABASE "+schema);
        try {
            var ds=new DriverManagerDataSource(base+schema+options,"root",password);
            var db=new JdbcTemplate(ds);
            db.execute("create table recharge_admin_order_route(org_code varchar(64),out_order_sn varchar(100),order_id varchar(100),owner varchar(8),parent_product_id varchar(100),account varchar(32),num bigint)");
            db.execute("create table mc_ext_depart(org_code varchar(64),app_id varchar(64),credit_status int,balance bigint,depart_status int)");
            db.execute("create table mc_product(product_id varchar(64),limit_number int,status int,channel varchar(32),type int,base_price bigint)");
            db.execute("create table mc_depart_product(org_code varchar(64),parent_id varchar(64),product_id varchar(64),status int,price bigint)");
            db.execute("create table mc_product_set(product_id varchar(64),org_code varchar(64),status int,is_public int,quota bigint)");
            db.execute("create table mc_order(order_Id varchar(100),parent_id varchar(64),org_code varchar(64),account varchar(32),produt_code varchar(64),order_price bigint,create_time datetime,order_status varchar(8))");
            String id="A202611210101010000000001";
            db.update("insert into recharge_admin_order_route values('M','SG_x',?,'ENGINE','p','13800000000',1)",id);
            db.execute("insert into mc_ext_depart values('M','app',0,10000,0)");
            db.execute("insert into mc_product values('chosen',1,1,'MINISO',1,9600),('other',1,1,'MINISO',1,9600)");
            db.execute("insert into mc_depart_product values('M','p','chosen',1,9800),('M','p','other',1,10000)");
            db.execute("insert into mc_product_set values('p','M',1,0,9801)");
            var calls=new AtomicInteger();
            var service=new V1CreateRechargeOrderUseCaseService(mock(V1ProtocolPrecheckService.class),new RequestHashCanonicalizer(),
                    (a,o)->Optional.of(new V1MerchantProfile(a,o,"",true,1L)), (o,p,a)->V1ProductSelection.passed(
                    p,"chosen","MINISO","合成券","codekey",1,9800L,10000L,9600L,1L).withSupplierBatchId("batch"),
                    command->{assertThat(command.orderAmountCent()).isEqualTo(9800); calls.incrementAndGet();
                        return CompletableFuture.completedFuture(new AcceptRechargeOrderResult(AcceptRechargeOrderStatus.ACCEPTED,
                                command.orderId(),"PASSED","","",true,true,1));},
                    ()->{throw new AssertionError("不能重新分配人工单号");},Clock.systemUTC(),new V1RechargeAcceptSettings(Duration.ofSeconds(1)),Runnable::run,(o,s)->false);
            var beans=new DefaultListableBeanFactory();beans.registerSingleton("dataSource",ds);
            var web=WebTestClient.bindToController(new AdminMinisoOrderController("fixture",service,beans.getBeanProvider(DataSource.class))).build();
            var body=new HashMap<String,Object>(Map.of("orgCode","M","appId","app","outOrderSn","SG_x","orderId",id,"parentProductId","p","account","13800000000","num",1));
            var send=(java.util.function.Function<String,WebTestClient.BodyContentSpec>) token->web.post().uri("/internal/admin/miniso/orders")
                    .header("Authorization","Bearer "+token).contentType(MediaType.APPLICATION_JSON).bodyValue(body).exchange().expectStatus().isOk().expectBody();
            send.apply("wrong").jsonPath("$.code").isEqualTo("401");
            body.put("parentProductId","other");send.apply("fixture").jsonPath("$.code").isEqualTo("401");
            body.put("parentProductId","p");send.apply("fixture").jsonPath("$.data.order_sn").isEqualTo(id);
            db.execute("update mc_product_set set quota=9800 where org_code='M'");
            send.apply("fixture").jsonPath("$.code").isEqualTo("503");
            db.execute("delete from mc_product_set where org_code='M'");
            db.execute("insert into mc_order values('older','p','M','13800000000','chosen',9800,NOW(),'12')");
            send.apply("fixture").jsonPath("$.code").isEqualTo("503");
            db.execute("update mc_ext_depart set credit_status=1 where org_code='M'");
            send.apply("fixture").jsonPath("$.code").isEqualTo("504");
            assertThat(calls).hasValue(1);
        } finally { root.execute("DROP DATABASE "+schema); }
    }
}
