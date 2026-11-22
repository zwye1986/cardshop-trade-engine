# commapi 双节点接入最小配置方案

推荐在pro140新增一份独立Nginx虚拟主机文件，复用现有证书，仅将四个既有V1路径按1:1转发到pro143/pro106。先发布HTTPS维护态，再在生产应用具备接流条件且另行授权后放行；不改旧域名、测试入口、回调或共享主配置。

**状态：2026-11-19评审草案，未实施。** 用户本轮仅要求生成方案，不包含上传配置、创建线上日志目录、reload、应用启停、网络规则调整或业务请求授权。09:55—09:57现场证据见《集成测试.md》同日commapi核查；本轮补充仅通过SSH只读查看现有Nginx主配置和相关虚拟主机，没有执行探针或配置校验/reload。

**目标：**让`https://commapi.cheronix.com`成为生产双节点的四接口入口，避免返回无关HTML或进入测试/旧系统。

**架构：**保留现有pro140入口与证书，在其既有`http`级vhost include中增加独立server和独立生产upstream。生产应用端口仍为10080，不复用封闭启动草案31.14的回环19080。

**技术栈：**现场Nginx、既有cheronix通配证书、HTTP/1.1上游、现有prod交易引擎；不新增网关、容器、插件或依赖。

## 1. 推荐单文件隔离，不合并旧域名或提前引入SLB

| 方案 | 取舍 |
| --- | --- |
| 独立commapi虚拟主机＋独立生产upstream（推荐） | 只新增一个vhost文件，维护、放行和回退边界明确；不修改共享主配置或既有域名 |
| 在旧域名server追加commapi别名 | 会继承旧系统的其他location和回调，不能满足只公开四接口的边界，不采用 |
| 新建SLB/双Nginx入口 | 能处理入口单点，但涉及共享基础设施、网络和额外发布，不属于本次最小接入 |

目标upstream为`172.19.64.105:10080`（pro143）和`172.19.64.106:10080`（pro106），初始权重1:1。两节点须使用一致的正式数据源、Redis Token命名空间、签名密钥及解密配置；代码采用Redis Token共享存储及数据库商户密钥仓储，不新增会话粘滞。源码中的共享设计不代表现场数据配置已经验收。

## 2. 唯一新增线上配置文件

拟新增：pro140 `/usr/local/nginx/conf/vhost/commapi-cheronix.conf`。以下是**维护态完整候选**，不是已上传文件；执行前须确认现场仍将该目录的`.conf`作为`http`级配置包含，名称、upstream及log_format均无冲突。

`log_format`放在同一个vhost文件的server之外，由既有http级include加载，不改共享`trade_timing`。新日志目录拟为`/usr/local/nginx/logs/commapi/`，须在获批发布时按现场Nginx身份创建并核验权限。

```nginx
# 对应详细设计「2026-11-17生产环境隔离、日志与域名合同」。
# 访问日志不记录查询参数、请求/响应正文、Authorization或其他凭据头。
log_format commapi_timing '$remote_addr [$time_local] request_id=$request_id '
                         'method=$request_method path="$uri" status=$status '
                         'bytes=$body_bytes_sent request_time=$request_time '
                         'upstream_addr=$upstream_addr upstream_status=$upstream_status '
                         'upstream_connect_time=$upstream_connect_time '
                         'upstream_header_time=$upstream_header_time '
                         'upstream_response_time=$upstream_response_time';

upstream cardshop_trade_engine_production {
    server 172.19.64.105:10080 weight=1 max_fails=3 fail_timeout=30s;
    server 172.19.64.106:10080 weight=1 max_fails=3 fail_timeout=30s;
}

server {
    listen 80;
    server_name commapi.cheronix.com;

    access_log /usr/local/nginx/logs/commapi/access.log commapi_timing;
    error_log /usr/local/nginx/logs/commapi/error.log warn;

    # 不使用HTTP重定向承载携密POST；调用方必须从一开始使用HTTPS。
    return 403;
}

server {
    listen 443 ssl;
    server_name commapi.cheronix.com;

    ssl_certificate /usr/local/nginx/ssl/cheronix.com.pem;
    ssl_certificate_key /usr/local/nginx/ssl/cheronix.com.key;
    ssl_protocols TLSv1.2;
    ssl_ciphers HIGH:!aNULL:!MD5;
    ssl_prefer_server_ciphers on;

    access_log /usr/local/nginx/logs/commapi/access.log commapi_timing;
    error_log /usr/local/nginx/logs/commapi/error.log warn;
    add_header X-Request-ID $request_id always;

    # 大小写敏感、首尾锚定，只覆盖四个完整路径；不开放整个/v1/cardapi/前缀。
    location ~ ^/v1/cardapi/(auth/getToken|order/(createRechargeOrder|getRechargeOrder|invalid))$ {
        # 仅经独立接流授权后移除此行，不用业务开关或节点启动代替入口授权。
        return 503;

        proxy_pass http://cardshop_trade_engine_production;
        proxy_http_version 1.1;
        proxy_set_header Connection "";
        proxy_set_header Host $host;
        proxy_set_header X-Real-IP $remote_addr;
        proxy_set_header X-Forwarded-For $proxy_add_x_forwarded_for;
        proxy_set_header X-Forwarded-Proto $scheme;
        proxy_set_header X-Request-ID $request_id;

        # 不把同一请求自动改投另一节点或旧系统，避免未知结果重复执行。
        proxy_next_upstream off;
        proxy_connect_timeout 3s;
        proxy_send_timeout 30s;
        proxy_read_timeout 310s;
        client_max_body_size 20M;
    }

    # 不暴露管理、健康、指标、回调及未知路径，不回落到旧系统或静态首页。
    location / {
        return 404;
    }
}
```

### 关键取舍及边界

- **四路径使用一个首尾锚定的大小写敏感location。** 与复制四段代理参数相比减少重复；相比宽泛前缀，不放行新增或拼错路径。正则location内`proxy_pass`不带URI部分，保留原路径和参数。匹配基于Nginx规范化URI，查询参数不参与location匹配，不把本规则当原始URL字节过滤器。
- **方法仍由应用按既有契约处理。** 四接口均为POST，正式放行后的GET应由应用拒绝，通常为405；不在Nginx再复制一套方法校验。维护态所有命中四路径的请求均503。只读GET或空参数拒绝只能验路由，不能验收业务。
- **维护开关仅为一行`return 503;`。** 维护时不会尝试连接upstream，即使应用未启动也不会产生连接拒绝日志；正式放行只移除这一行，不改变目的节点、其他server或全局配置。维护响应是HTTP503而不是V1业务JSON，未知路径仍404；不能配置错误页将503改成200。
- **只配置已实测可用的TLS1.2。** 保持原站点TLS配置不变，不增加旧TLS1.0/1.1；不承诺现场支持TLS1.3，也不为本次升级Nginx/OpenSSL。TLS协商的部分选项可能受该监听地址默认虚拟主机影响，须用实际SNI握手确认本域名行为，不能只凭候选指令签收协议边界。
- **20M请求体、3秒连接、30秒发送超时沿用现有V1入口；310秒读取超时覆盖300秒同步作废预算并留10秒回程余量。** `proxy_read_timeout`是两次读取之间的超时，不是整笔请求硬性总预算。银行调用方及其他代理的等待预算也须覆盖应用300秒并留网络余量；本方案不擅改银行端超时。
- **禁止同一请求自动跨节点重试。** 某节点连接失败时，该次请求可能502/504，不会立即改投另一节点。`max_fails=3 fail_timeout=30s`沿用现有被动故障策略，仅影响后续请求对失败节点的选择；不是主动健康检查，不保证零失败或每12次请求恰好6:6。不回落旧系统、不配置`non_idempotent`、不在网关自动补发业务。
- **独立日志、保留既有脱敏边界。** `X-Request-ID`由入口生成，便于将响应与脱敏访问日志对应；不依赖客户端自报ID或记录敏感UA。error日志用于故障诊断，Nginx原生上下文可能包含请求URI，调用方不得在URL查询参数放Token/密钥；不能承诺原生日志具备自动脱敏。日志与目录须受限，沿用生产全量长期保留合同，不新增按天数/大小删除唯一副本的规则，不修改其他站点日志清理策略。
- **不新建日志存储系统。** 获批前核对该新目录是否被现有通配logrotate/cron覆盖、磁盘容量和既有归档落点；保留唯一副本、轮转使用rename/reopen而非copytruncate。归档容量未验收不能称永久保存已落地，不能以本配置替代日志留存验收。

## 3. 分两批授权，维护态不等于业务上线

### 批次A：仅发布域名维护态

此批**尚未获授权**，即使不启动应用，写生产Nginx配置并reload仍属于生产共享状态变更。

- [ ] 重读现场主进程可执行文件、启动参数和完整include关系，确认目标文件尚不存在、命名无冲突；复核当前vhost摘要，确认新文件不成为新的默认80/443虚拟主机，不以历史快照覆盖现场变化。
- [ ] 保存受限基线：配置路径/内容摘要、权限、Nginx `-T`结果及旧域名关键路由；不得下载证书私钥或秘密配置。完整配置输出只留受限目录，普通记录仅保存脱敏摘要。
- [ ] 核对证书覆盖、有效期、私钥可读取性和日志目录权限、留存策略；不打印或复制私钥。配置候选在获批的线上目录之外准备，避免提前进入通配include。
- [ ] 创建受限独立日志目录，将候选以现场约定属主/权限原子发布为唯一新增vhost文件，再执行原二进制及配置路径的`-t`。失败则撤回该新增文件，不reload、不修改既有站点来迎合校验。
- [ ] 仅在语法成功且本批授权包含reload时，通过原机制平滑reload；不restart共享Nginx，不reload Squid。
- [ ] 以严格证书/SNI分别从入口本机和真实外部调用网络验收：四路径503、未知路径404、HTTP403；新域名日志中`upstream_addr`未命中后端。对旧域名、apitest及唯一MINISO回调只核对配置/既有安全探针，不发送真实回调或借此解除apitest维护。
- [ ] 追加《集成测试.md》，记录实际文件SHA、权限、命令、reload结果、各状态及回退点；双应用保持原状态。

拟用校验命令如下，**只写入方案，本轮不执行**：

```bash
/usr/local/nginx/sbin/nginx -t -c /usr/local/nginx/conf/nginx.conf
/usr/local/nginx/sbin/nginx -s reload -c /usr/local/nginx/conf/nginx.conf
```

此命令路径来自最近现场，执行窗口仍须重新确认与运行master一致。`-T/-t`不能单独证明worker已加载；实际HTTPS状态及新日志才是维护态生效证据。

### 批次B：双节点具备生产条件后正式放行

此批**独立授权**。A批通过不附带启动应用、发布Nacos、执行DDL、初始化资金、真实外联或放行许可。

- [ ] 按根部署方案31章完成正式数据源、兼容迁移、共享Token/密钥配置、正式业务资料及所需业务门禁，两节点制品/profile/数据目标一致。已有封闭启动草案的`127.0.0.1:19080`不可作为正式上游，不在本次域名方案内顺手改端口或启动。
- [ ] 经另批应用启用授权后，核对pro143/pro106准确引擎PID、私网10080监听及各自本机liveness/readiness；从pro140对两目标做有限连通性核验。任一节点未就绪均保持维护态，不擅自改成单节点上线。
- [ ] 核对正式应用10080没有意外公网暴露；若需新增SG/防火墙规则，单独审批，不把网络写入合并到本配置发布。
- [ ] 明确日志归档容量、银行端超时及对接窗口，确认正式放行、后续探针的具体范围已授权。
- [ ] 再次备份本域名维护态文件，只移除四路径location中的`return 503;`，执行原`-t`成功后按原机制平滑reload；其他字节保持不变。
- [ ] 用获批的有限无凭据POST探针确认路由拒绝及JSON内容类型；建议只对`getRechargeOrder`发空JSON，发12次逐一保存响应的入口`X-Request-ID`，再在独立访问日志按这些ID对应检查。必须命中`.105:10080`和`.106:10080`、`upstream_status=200`且响应为应用鉴权拒绝；现有测试历史为业务401，但最终以当前制品合同为准，不把200当业务成功。
- [ ] 12次样本未覆盖双节点时停止验收并检查配置/被动摘除状态，不用无限探针或盲目加量制造通过。不领取真实Token、不创建/作废订单，也不把拒绝探针当跨节点业务凭据共享验证。
- [ ] 正式Token在一节点签发、另一节点验签查单等完整业务验证，需要另行批准具体商户/订单/请求范围；真实签发可能写Redis和密钥存储，不在“只读验证”中执行。
- [ ] 记录`nginx -t/reload`、两节点命中证据、HTTP/内容类型/业务码及未验证项。停节点故障切换、承载及恢复需要另批演练，不为接入验收停止共享生产实例。

## 4. 验收结果必须区分入口、分流和业务

| 状态/检查 | 预期 | 不能据此声称 |
| --- | --- | --- |
| 维护态HTTPS四路径 | HTTP503，无upstream | 应用已启动或业务可用 |
| HTTP请求 | HTTP403，无跳转/无上游 | 明文发送过的凭据得到保护；调用方仍必须只用HTTPS |
| 未知路径及`/actuator/health`、`/api/common/mcNotify` | HTTP404，无upstream | 原回调域名被停用；原唯一回调保持不动 |
| 放行态GET四路径 | 应用按POST契约拒绝，通常405 | POST鉴权和下单通过 |
| 放行态获批无凭据POST查单 | JSON鉴权拒绝；日志实际覆盖两个正式后端 | Token共享、下单/作废、供应商或银行通知验收通过 |
| 日志关联 | 返回ID对应入口生成request_id，目标仅`.105/.106:10080` | 严格6:6、故障切换零损失或主动健康检查 |
| 外部调用网络 | 交行侧DNS及严格TLS/SNI、路径状态符合当前阶段 | 仅入口机自测能替代交行网络验收 |

离线检查应至少覆盖：四个准确路径可匹配；`/v1/cardapi/order/invalid/`、`/v1/cardapi/order/invalidExtra`、`/v1/cardapi/auth/gettoken`、`/v1/cardapi/order/queryOrder`及未知管理路径不可匹配。查询串不改变路径准入，但敏感字段不得放URL。

## 5. 优先退回维护态，不恢复错误的默认HTML

1. **正式放行后出现异常：**只在本域名四路径location恢复`return 503;`，校验后平滑reload。保留独立server、证书与日志，不将请求送旧系统或测试节点。reload不会取消旧worker中已受理的业务或已发往上游的请求，必须对未知结果查证，不自动重放或回滚资金/券事实。
2. **A批新文件导致配置校验失败：**未reload时只撤新增文件，保持运行配置；不修改原站点或共享主配置来消除原有无关警告。
3. **必须完整撤销域名新配置：**仅在单独授权后撤回这一新增文件并校验/reload，不整份覆盖主配置或vhost目录。删除后可能重新落入默认站点返回无关HTML，所以它不是业务故障时的首选回退。
4. **保留现场后续变化和日志：**原文件不存在时保存“不存在”的基线，不伪造备份；执行前发生漂移先合并核对，不能整体覆盖。日志、受限证据及已产生业务事实不删除；应用、中间件、Nacos、数据库和Squid保持不动。

## 6. 本轮交付和验证范围

本轮仅生成本地Markdown方案和线程评审文档，未创建部署用`.conf`、未在生产创建目录或写配置、未运行`nginx -t/reload`、未启动应用、未发GET/POST或TLS探针。复用前一轮核查结果，本轮只读查看现有Nginx布局以及V1 Controller、Redis Token适配器、数据库签名密钥仓储。

方案依据为根部署方案11章、30.4与31章，两份主设计现有生产域名合同及当前源码。没有改变已约定路线，不新增Java/Nacos/数据库修改；若执行时需改变这些约定，先同步两份主设计再申请相应实施授权。

本机仅校核四路径正则的正反例及文档差异格式；没有现场候选语法、权限、SNI旧协议拒绝、reload或双节点运行验收。pro140仍为入口单点，当前双应用未提供10080服务；本方案不解决入口HA或自动替代应用上线。文档未提交、未推送。
