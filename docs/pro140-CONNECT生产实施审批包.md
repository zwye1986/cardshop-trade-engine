# pro140 CONNECT生产实施审批包

**2026-11-18最小实施完成：按用户后续授权发布四条Squid差异并reload、合并106四项代理属性、安装已核验的CFCA公共根；真实JDK/cardshop对交行.cn、备用.com和MINISO的CONNECT/严格TLS验证通过，旧供应商存量及新增隧道通过。应用仍停止，无业务HTTP。G01—G05部分材料按用户决定暂缓，不再阻断本批，也不标为已验收；第11节为当前回执，前文待批准表格为历史阶段计划。**

本次范围仅为现场受限备份、四条Squid差异的原生解析/原子发布/reload、106专属四项JVM参数合并及有界CONNECT/严格TLS握手；旧供应商规则及原参数保持。银行.cn如需补齐现有正式信任路径，只安装CA官方认证下载或独立可信指纹核验后的公共根证书，不取未经验证的握手链作锚，不修改系统信任库。140公网身份47.116.31.140不等于SNAT/对方登记已证实。其他云规则、容量和归档缺口标为用户暂缓而非通过；R5b/R6及共享环境其他写入仍不在授权中。

编制日期：2026-11-18。依据：[代理方案](file:///Users/mac/codespace/cardshop-trade-engine/docs/pro140-CONNECT代理方案.md)第15、17—19节、[生产部署方案](file:///Users/mac/codespace/cardshop-trade-engine/正式环境升级部署与配置方案.md)第31章及[集成测试记录](file:///Users/mac/codespace/cardshop-trade-engine/docs/集成测试.md)“同版Squid隔离验证”。既有Squid软件风险沿用用户接受决定，不重新评估或以升级作为前置条件；严格TLS、业务验签和既有生产门禁不豁免。

## 1. 审批对象及未授权范围

| 对象 | 本路线拟变更 | 当前状态与边界 |
| --- | --- | --- |
| pro140，172.19.64.45 | 既有Squid共享实例、`/etc/squid/squid.conf`，仍监听私网3128 | 只增两个ACL及两条http_access；不装包、不改unit/监听/旧规则，不restart或停止共享实例 |
| pro106，172.19.64.106 | 交易引擎专属`/data/.cardshop/apps/cardshop-trade-engine-0.1.0-SNAPSHOT/config/.prod.env`内JAVA_OPTS | 只合并四项属性及核准的内部HTTPS域名例外，不替换整份env；写参数不授权启动 |
| pro106银行信任材料 | 预留`config/bocom-production-trust.cer`及原有信任路径配置 | 历史证据为文件尚未安装；正式域名/可信锚/摘要/有效期/权限需核准后单独安装，不迁报文私钥至代理 |
| 云网络、日志、对方白名单 | 先读取已有规则和登记材料 | 无已批准的规则差异；发现必改项时另附确切对象、影响及回退再审批，不并入Squid四条差异 |
| pro143、pro197、pro120及其他应用 | 不变 | 不给143/197新增代理，不动120测试环境，不修改同主机其他进程或共享开关 |

本包不包含hosts/Nginx/路由/NAT变更、新端口3129、新代理、TLS解密、代码/JAR发布、数据库迁移/直接数据写入、资金初始化、Nacos发布、唯一MINISO入站回调修改或自动切域名/自动直连。R6a获准的业务调用所产生的任务/券/资金等正常持久化须明确纳入样本范围，不等于授权手工SQL改数据。R5/R6遇到其他必需的正式配置变更，另按相应审批实施，不以本包涵盖全部上线工作。

## 2. 证据冻结：功能通过，不是生产放行

| 证据 | 已知身份或结果 | 对审批的限制 |
| --- | --- | --- |
| 生产配置复核 | 原文件SHA-256 `acd34280f86036e9cb4068cc479f50dbb14b41927593207efc26ef076651f838`，R2-P于2026-11-18 20:50—21:04复核，与18:25一致；仍19条有效指令 | 不是受控完整备份；R1有效配置不能覆盖生产原文件，发布窗口仍须复核并备份当时原文 |
| 确切软件 | `7:3.5.20-17.el7_9.10.x86_64`；程序SHA-256 `982fb97806e796ea504d55322a4da9f92f6744a158a23a5ce450b91aa206f398` | 发布前复核程序、包、实际-f路径、unit及drop-in；有漂移先重审 |
| R1候选有效配置 | 23条有效指令，SHA-256 `558d6c9a53bc67bc2371bcf4df2dc11f9c3aaa38cd79f6c58160a9432b4bcf88` | 只冻结行为和四条差异；现场候选含原注释/空白，SHA应另记，不能要求等于此摘要 |
| R1评审diff | 正向SHA-256 `19f0dbf6590c490505645c05cd36cd6ca271d8fff20e9f97601b5f997f6414bf`；逆向`1e34e553a372b0480fa4d6e53a24cccb9e69df7e80366dfc6ecc018312403750` | 只供有效指令基线评审，禁止直接对生产执行patch或整体覆盖 |
| R2同版隔离验证 | 主实验和独立复现均91项ACL/解析检查、2项真实客户端基线控制、36项候选Java断言通过 | CentOS7 amd64仿真、合成DNS/TLS，依赖/内核及JDK补丁级并非生产全同；未证明无损reload、生产容量或真实供应商ACK |
| R2-P现场停点 | pro143/pro106引擎仍停止、10080/19999无监听；106已有JDK21.0.11，四项代理属性均不存在，正式信任文件仍缺失 | Nacos主配置相对历史已有漂移，A35已指.cn但enabled=false；本轮首尾MD5一致，未修改。不据此跳过启动/正式配置门禁 |

完整材料保存在仓库本地排除目录：

- R1：`.amp/in/artifacts/pro140-connect-r1-20261118/`，含原/候选有效配置、正逆diff、JVM说明、manifest及静态校验。
- R2：`.amp/in/artifacts/pro140-connect-r2-20261118/validation-summary.json`及同目录原始日志、摘要、`reproduce/`。
- 已实际跑通的独立复现：`.amp/in/artifacts/pro140-connect-r2-replay-20261118-195822/`。

R1 README的“未运行”是R1交付时的历史状态，后续结果以R2为准；不改写已冻结R1文件或冒称其17类验收矩阵全部逐项覆盖。R2-P只读证据位于`.amp/in/artifacts/pro140-connect-r2p-20261118/`，执行范围、首尾一致性和限制见第9节及`docs/集成测试.md`；没有新增供应商外联或业务验收。

## 3. 仅审批已验证的四条配置差异

以下为R1评审diff的原文，**不是待执行的生产补丁**。新增定义放在访问规则前，新deny/allow位于旧供应商allow之后、最终deny之前；不能把四条整体追加到文件末尾。

```diff
--- squid.baseline.effective.conf
+++ squid.candidate.effective.conf
@@ -5,7 +5,11 @@
 acl SSL_ports port 443
 acl CONNECT method CONNECT
 acl any_src src all
+acl te_targets dstdomain -n open.bankcomm.cn open.bankcomm.com member-center.miniso.com
+acl te_nonpublic dst 0.0.0.0/8 10.0.0.0/8 100.64.0.0/10 127.0.0.0/8 169.254.0.0/16 172.16.0.0/12 192.168.0.0/16 198.18.0.0/15 224.0.0.0/4 240.0.0.0/4 ::/128 ::1/128 fc00::/7 fe80::/10 ff00::/8
 http_access allow src_pro106 supplier_dom SSL_ports CONNECT
+http_access deny src_pro106 te_targets SSL_ports CONNECT te_nonpublic
+http_access allow src_pro106 te_targets SSL_ports CONNECT
 http_access deny any_src
 cache deny all
 cache_dir ufs /var/spool/squid 100 16 256
```

pro106后续参数批次的四项基础值如下；正式`http.nonProxyHosts`须合并已核准的内部HTTPS域名，保留其他原值/堆/GC/日志参数，避免同名属性重复。

```text
-Dhttps.proxyHost=172.19.64.45
-Dhttps.proxyPort=3128
-Dhttp.nonProxyHosts=localhost|127.*|[::1]|172.19.*
-Djava.net.useSystemProxies=false
```

### 已知共享影响必须写入签批

- 3128仍服务原`.yunhuishou.vip/.jshstkj.cn`，不改其历史PTR/地址权限。同一106来源的其他进程也能使用新增通道，源IP不等于JVM鉴权。
- 四项参数对该JVM遵循默认ProxySelector的其他HTTPS同样生效；未获该共享实例许可的目标将拒绝，不自动直连。内部HTTPS域名不因解析为172.19地址而自动绕过。
- pro140故障会同时影响106外联及共机入口；pro143原有直连能力不等于已验可承接全部负载。本包不增加第二代理或自动故障转移。
- DNS缓存、已有隧道及连接池不会因域名/ACL变更保证立即失效；撤ACL不等于已撤全部访问能力，见第7节。

## 4. 放行材料按批次核准，不能预填通过

下表“待核准”表示尚无本包所需的完整有效材料；复用历史证据时仍写明采集时间。已接受的软件漏洞/维护风险不再列为阻断项。

| 编号 | 必须补齐的证据及责任角色 | 首次阻断批次 | 当前状态 |
| --- | --- | --- | --- |
| G01 | 变更负责人、执行人、复核人、旧代理业务联系人；确切窗口/时区、受控备份目录、观测时长和人工中止/回退权限 | R3及后续变更/探针 | 待填写/批准；R2-P只读补材料不要求先完成变更窗口签批 |
| G02 | pro140全部原调用方及当前负载、包/程序/配置/权限、实际进程配置路径、unit/drop-in及真实reload入口；两应用仍停止、监听与日志基线 | R3发布 | 技术身份、真实reload入口、进程/监听及日志摘要已补；全部原调用方和业务责任人仍待核准，发布窗口须复核 |
| G03 | 有效SG/网络ACL、相关实例、DNAT/EIP/SNAT及公网映射；确认106可达、其他来源/公网边界与现有供应商无冲突 | R3发布 | BLOCKED：已有环境未取得可用云身份；CLI只读查询本地失败、未返回云清单。143曾TCP可达；140 IMDS EIP仅证明实例身份，不证明SNAT/白名单或公网边界 |
| G04 | 共享代理CPU/RSS/FD/连接/磁盘及旧业务基线；批准目标增量、观测时长/判停阈值；access/cache/service日志脱敏与长期完整归档接收/容量 | R3发布 | 资源短样本及现存28条访问日志已补；仍weekly/rotate5/compress，所查路径未取得长期完整归档证明；增量预算/观测与旧业务基线待核准，不宣称容量验收通过 |
| G05 | 两份主设计及根生产部署方案同步本路线、共享故障域、分批授权与回退；保留他人修改并完成文档复核 | R3发布 | 本地同步及交叉核对已完成；未提交/推送，仍待生产变更负责人复核，不等于其他门禁通过 |
| G06 | 合法来源、有效期及SHA明确的银行可信锚；正式主/备域名选择、单JVM单锚约束；MINISO信任模式，真实SNAT与对方来源登记证明 | R4正式TLS结论、R5启用准备 | 106正式信任文件不存在；Nacos A35当前指.cn但关闭。可信锚/最终域名核准、真实SNAT和对方登记仍缺，不自动改.com或安装材料 |
| G07 | R4的来源主机/运行身份、三个新目标及两旧供应商目标、确切数量/超时/结束时限、负例来源和无秘密探针制品摘要 | R4无业务探针 | 待冻结；探针可建真实连接并产生访问日志，不作为“只读核查”自动执行 |
| G08 | 106全部内部HTTPS域名、现有四属性值/是否存在、最终JAVA_OPTS展开、受限env备份、证书读取权限；只核对非秘密元信息 | R5a参数/证书准备 | 原四属性均不存在；env/JAR/四个预定DataId静态范围未发现额外内部HTTPS域名。动态/冻结路由未核、最终参数及受限备份待批，正式证书不存在，不能填权限验收通过 |
| G09 | 正式制品/配置、数据库兼容迁移及旧端共库桥接门禁、依赖认证、正式路由、日志归档；仅106的入口/消费者/Worker/XXL隔离及停止办法 | R5b封闭启动 | 待对应生产部署批次验收；若要动共享Nacos或先做DDL，另批审批，不能靠启动触发 |
| G10 | 商户/订单/金额/数量/接口清单、幂等键、结果未知查证方法及任务/券/资金验收人 | R6a有限业务 | 待独立批准；不默认使用测试订单或测试资金 |
| G11 | R6a业务证据、共享容量/积压及143承载确认、确切入口/调度/消费/自启范围和回退边界 | R6b正式接流 | 待独立批准，不随样本成功自动放开 |

G03/G04若发现网络、归档或资源策略必须修改，先形成该专项的对象级差异、共享影响、授权和回退。它们不是本包已批准的附带动作；不满足既有门禁时暂停，不新增未经核准的兜底机制。

## 5. 分批签批表

**R2-P已获本线程用户明确授权并执行，材料部分补齐；以下R3—R6仍全部“未批准/未执行”。勾选或填写文档只是记录，实施前仍须有可追溯的明确授权；批准一个批次不授权相邻批次。** 发生范围/对象/材料变化时重新评审，不沿用笼统“同意方案”跨批执行。

| 批次 | 可批准的动作与目标 | 前置条件及必须停止的位置 | 明确不包含 |
| --- | --- | --- | --- |
| R2-P 生产材料补齐 | 已执行指定主机/已有身份/四个预定Nacos DataId只读复核，并同步本地主文档 | 用户授权“先执行R2-P只读材料补齐，不改配置、不发外联探针”；云材料仍BLOCKED，不创建凭据/profile或借用应用密钥 | 未安装、未生产parse/reload、未写配置/证书、未发真实CONNECT/TLS、未启动应用 |
| R3 代理发布及差异回退 | pro140受控备份/候选文件，保持原metadata生成四条真实差异、候选解析、原子发布及核准reload；必要时按第7节撤本批差异并reload | G01—G05通过；实际reload入口先冻结。解析或语义不符不发布；reload结果未明先查状态，不盲重发。完成后停止，不发外部探针 | restart/停Squid、升级包、改网络/日志/限额、106参数/启动、真实外联探针 |
| R4 无业务验收 | 按G07从106/cardshop经3128建立三个新目标的CONNECT＋严格TLS并关闭，回归两旧供应商；仅对批准来源/目标做有界负例 | R3完成；G06/G07具备。证书问题按目标记BLOCKED/FAIL；不能因为.cn失败改.com或关闭校验。完成后保持引擎停止 | 任何供应商业务HTTP（包括HEAD/GET/POST）、凭据/正文、DNS投毒、故障注入、并发压测或扫描 |
| R5a 106参数/证书 | 仅合并核准四属性/精确例外、安装经批准的公共银行信任材料及权限，受限备份与argv/读取权限检查 | R4通过且G08及正式信任材料核准。无自动start/restart，原JVM其余属性不变 | 全局profile/系统truststore、报文密钥迁代理、Nacos修改、JAR替换、应用启动 |
| R5b 106封闭启动 | 对确切正式JAR/配置启动106；执行获准的无业务启动验收，保留节点级隔离；失败时按授权停该应用 | G09及前批全通过；不能证明仅106隔离时停在启动前。身份注册或日志写入等实际副作用纳入本批范围 | Liquibase自动迁移、共享配置开关修改、生产入口开放、消费/调度/真实发送、143操作 |
| R6a 有限业务 | 在批准样本范围放行必要操作/任务，核验银行ACK和MINISO实际券/资金/持久化事实 | G10具备；不明结果先查证而非重放。样本结束恢复批准的封闭态 | 任意订单/金额/历史任务重放、批量接流、自动启动、未经批准的退款/资金改写 |
| R6b 正式接流 | 仅按G11明确列出的入口/消费/调度/自启范围开放，持续按核准指标观测 | 有限样本及全部生产门禁通过；如入口涉及Nginx，另附该对象确切变更并取得批准 | 无界开关开启、143/120附带变更、绕过失败事实、代理自动故障转移 |

R4如需在106落地临时探针文件/运行小型JVM，必须在G07明确其路径、SHA、用途、日志及清理，不能借此安装正式信任材料或启动引擎。仅CONNECT允许性与严格TLS信任成功分开记载；旧供应商的验收至少确认原隧道仍能建立，不为回归发送业务请求。

## 6. R3实施与R4验收的现场检查单（待批准后使用）

### R3只发布四条差异

1. 记录变更号/窗口、审批与G01—G05证据；窗口内重取主机/包/程序/原文件SHA、权限及真实服务状态。有漂移/新include/同名ACL/宽泛allow等变化时停止，基于最新原文重审，不强制套R1。
2. 在已核准受控目录保留当时完整原文、owner/group/mode和摘要；不下载秘密配置，不把历史19条有效指令当完整备份。另存实施前服务/日志/负载及旧业务观测基线。
3. 保留现场全部注释/空白/其他指令生成候选，复核恰好四条新增及顺序。记录真实候选SHA和现场正逆差异，另注明R1有效配置SHA；不上传实验DNS、空hosts、附加access_log或合成证书。
4. 按已核准同版实际配置路径运行候选原生解析，保存退出码和脱敏日志；解析失败不发布/不reload。配置解析可能有本机日志等副作用，属于本批授权，不偷换成只读。
5. 复核原文件未被并行修改后，保留metadata原子发布；通过提前核准的真实reload入口生效。此包不臆造unit的ExecReload或提供一键执行命令，不以restart代替失败的reload。
6. 检查服务running、私网3128、程序/参数/原规则及无意外配置变更，核对cache/service日志及核准观测指标。仅reload返回0不算配置已加载；结合配置加载事件和R4行为确认，R4未批准则标“待功能验收”，不能重复发探针。
7. 留下事实与下一停点：R3完成不自动批准R4；R4需失败回退时使用本批明示批准的差异回退范围。影响超出该范围则暂停并申请扩展授权。

### R4结果按目标分别填写

G07冻结每目标/来源的最大次数、单次超时、总结束时限及观测时长；空值不执行，不在生产用循环无限重试。生产不重跑隔离DNS/映射地址/畸形报文测试。

| 目标/检查 | 预期 | 实际CONNECT / TLS | 证据与当前状态 |
| --- | --- | --- | --- |
| 106/cardshop→open.bankcomm.cn:443 | CONNECT允许；可信锚及域名严格验证通过 | 未执行 / 未执行 | 待批准；缺正式锚则BLOCKED，不能预填PASS |
| 106/cardshop→open.bankcomm.com:443 | CONNECT允许；使用对此域名获准的信任模式 | 未执行 / 未执行 | 待批准；不能推断.cn/.com同时可被同一生产单锚验证 |
| 106/cardshop→member-center.miniso.com:443 | CONNECT允许；严格链及域名通过 | 未执行 / 未执行 | 待批准 |
| 两旧供应商coupon-api域名:443 | 原隧道仍建立；按批准范围记录TLS | 未执行 / 未执行 | 待批准；不发送业务HTTP |
| G07指定的非106来源→许可目标 | 不获转发；网络已阻断时记录TCP结果 | 未执行 / 不适用 | 待批准；TCP超时不能冒充运行中ACL403证据 |
| 106→G07指定的未列目标或非443端口 | 代理拒绝且不建立上游连接 | 未执行 / 不适用 | 待批准；目标/端口必须事先列明，不作扫描 |
| 发布前后服务/原供应商/负载/日志 | 没有新增共享故障或超出G04批准预算 | 未执行 / 不适用 | 待观测；指标、时长、异常阈值由G04冻结，不凭空承诺零抖动 |

只留时间、来源、域名/端口、状态、耗时、上游地址、证书摘要/有效期及必要服务元信息。禁止完整env、认证头、错误页、握手原文、业务正文或密钥进入工单；代理200不是TLS成功或业务ACK，也不把隧道时长当单请求耗时。

## 7. 回退必须保留旧业务和业务事实

| 触发/阶段 | 批准范围内的处置 | 回退后必须验证 |
| --- | --- | --- |
| 候选解析失败，未发布 | 停止本批；清理本批候选，不改现有运行配置 | 旧服务、配置和原业务保持原状 |
| 已写磁盘但reload失败/结果未知 | 先查实际进程/监听/加载日志，不能假定成功或失败；只撤本批磁盘差异，解析后按实际运行状态及已批准范围reload | 原规则/metadata、运行状态及旧业务；不盲重发、不自动restart |
| R3/R4：新分支拒绝策略不符、原业务异常或G04预算越限 | 记录证据后暂停后续批次；从当前文件撤两条新http_access，再撤本批独用的两个ACL，解析并按批准入口reload | 原allow/最终deny及其他内容保留；原供应商恢复、新目标不再新建隧道。失败不扩大改动 |
| R5a：参数/证书尚未启动 | 逐项恢复原属性/精确例外及本批信任路径/文件状态；应用保持停止 | 不覆盖整份旧env，不删共用信任材料，不改变其他JVM参数 |
| R5b/R6：应用已运行或产生业务事实 | 先按已验证节点级办法阻止106新增工作，保存任务/attempt/券/资金/未知结果；按批准范围停106，再恢复参数/证书及代理差异 | 不动143、不停共享Squid，不回滚订单/资金事实、不盲重放或作废；需要额外数据库/供应商操作时另批批准 |

回退同样需要明确授权；第5节签批时写明允许的触发条件、执行人、撤差异/reload及必要的106停机范围。不得因“紧急回退”自动获得网络修改、停共享代理、覆盖后续配置、清缓存/日志/任务或数据库写入许可。

撤ACL/reload不保证既有CONNECT立即关闭。必须核对三个目标的存量连接和106同源其他使用方，协调其停止新建并关闭存量；如需强制中断，先审共享影响并另获授权。移除参数后106仍无公网直出，应保持其外部业务隔离；143承接能力及入口切换不在本包内自动批准。

## 8. 签批及收尾记录

每批复制本表填写；多个批次可在同一次审批中逐项明确范围和停点，不能仅凭一个笼统“同意”把R3—R6一起视为已批准。未填或证据缺失项保持未批准；签字/审批链接不得含凭据。

| 字段 | 待填写内容 |
| --- | --- |
| 批次、变更号及包版本 | 待填写；引用本包确切文件/产物revision及R1摘要 |
| 审批结论/时间/审批证据 | 未批准；待填写批准/拒绝/补材料及可追溯记录 |
| 负责人/执行人/复核人/原业务联系人 | 待填写，不能由Agent猜测姓名或代签 |
| 窗口、时区、结束时限、观测时长 | 待填写，不默认即时执行或长期有效 |
| 允许对象/动作与明确排除项 | 引用第5节单批范围，列出任何另附专项审批 |
| G01—G11对应材料 | 填证据位置、采集时间、责任人、PASS/BLOCKED/NOT_RUN及例外审批；仅列该批必需项 |
| 备份/候选/真实正逆差异 | 主机受控路径、owner/group/mode、实施前/候选/实施后SHA；不附秘密全文 |
| 中止条件及回退授权 | 触发条件、可执行回退动作、执行人及超范围升级联系人 |
| 执行结果与下一停点 | 未执行；后续记录实际时间、动作、退出码、状态/验收、回退与剩余事项 |

获准并实际执行后，统一追加`docs/集成测试.md`，记录主机、身份、profile、Nacos DataId是否涉及、配置SHA、命令、目标/请求范围、共享观测及证据。无业务探针不得伪记为真实ACK，样本通过不得伪记为全面上线；源码提交/推送仍另按用户授权。

## 9. R2-P执行回执（2026-11-18，只读材料部分补齐）

执行时间20:50—21:04（Asia/Shanghai）；仅经既有SSH读取pro140/pro106/pro143，106使用143既有跳板。生产应用profile为prod但未运行。Nacos使用已有受限连接材料仅认证及GET四个预定DataId，不发布、不存认证token或配置原文；IMDS仅读取固定身份字段及角色目录，不获取/创建云凭据。普通SSH/认证审计及可能atime变化不等于全盘零变化保证。

| 核查对象 | 新补齐事实 | 仍缺材料及边界 |
| --- | --- | --- |
| Squid身份/加载入口 | 原包/程序/配置摘要与历史相同；19条有效指令；主1101/子1103、11月13日09:36:55启动、active/running/enabled；原配置root:squid 0640。真实unit无drop-in，ExecReload为`/usr/sbin/squid $SQUID_OPTS -k reconfigure -f $SQUID_CONF`，sysconfig的SQUID_OPTS为空、SQUID_CONF为`/etc/squid/squid.conf` | 只读取入口，未执行parse/reload或管理请求；不证明磁盘规则与内存全部ACL一致，也不证明无损reload |
| 资源/连接 | 4核、MemAvailable5837MiB、根盘可用56231912KiB/使用44%；主/子RSS3540/15008KiB、FD9/14、FD限16384，无服务CPU/内存配额；3128采样无连接；vmstat后两秒idle97%/69% | 瞬时资源不代表峰值/增量容量验收；不采纳独立实例资源上限，不自行设定共享阈值 |
| 旧调用方/日志 | 现存access日志28条，均源106，20条TCP_TUNNEL/200、8条403，发生于11月13日09:37—10:37；两旧供应商目标合计24条并非全部成功，另4条为其他目标；当前access.log为空 | 不能把历史请求归属到全部业务/JVM。106九个运行容器无代理Env、所查7个应用配置文件无匹配，均不排除代码/动态配置调用方；责任人仍待确认 |
| 日志归档 | 现行weekly/rotate5/compress；所查标准采集agent目录、cron/unit未取得长期归档证明 | 不断言全机/云侧绝无归档；须责任人提供落点、保全和容量证据。未改轮转或采集策略 |
| 云侧边界 | 140实例`i-uf6fbg4e1o69ucqjzi72`，IMDS EIP47.116.31.140；与106同上海VPC/交换机。主机路由/iptables首尾一致 | 本机/140无CLI，106/143有CLI但未发现标准身份；106/140 RAM目录404，106只读DescribeInstances本地退出3、无资源响应。SG/ACL/NAT/DNAT和真实SNAT/登记仍BLOCKED；不借应用密钥、不创建profile |
| 106/143停点 | 精确bootstrap JAR SHA均`0c080eacbffc73c1d2b696ddaef3686e57b5a49c322132369a2c922d6dca2c15`；首尾均无该引擎进程、10080/19999无监听；106四代理属性未配置、4GiB heap保留，正式信任文件不存在 | 初次宽泛Java匹配将143模拟器误认引擎，已按确切JAR纠正；PID863798是a39-business-simulator，不操作它。未启动小型JVM或应用 |
| 静态内网例外 | 106 env、已部署JAR静态配置及四DataId内未发现额外内部HTTPS域名；Nacos及XXL为HTTP，MINISO env为正式HTTPS；common/risk GET404，已部署bootstrap均optional导入 | 不覆盖数据库动态/冻结路由。MINISO通用路由仍是回环18082且HTTP/处理关闭，不宣称正式配置就绪；不创建缺失DataId或自行切路由 |

**Nacos相对历史漂移必须单独保留：**主DataId当前MD5为`bb73465f0085977cc1de2204fd418546`，不是31.5—31.7记录的`1dbba9d29ef5559d248498027f406478`；A35已指`open.bankcomm.cn`，银行enabled仍false。supplier MD5仍`faef20b66027c10bdd9dd1c8bc17de0a`，其HTTP/MINISO/callback/processing均false；主Liquibase、Redis写、XXL、预热和timer等false，但merchant-profile-cache和request-sm4为true，不能笼统写“全部开关false”。本轮首尾摘要/开关/端点一致，不归因或回滚此前漂移。

证据目录`.amp/in/artifacts/pro140-connect-r2p-20261118/`包含初始/最终主机与Nacos脱敏摘要、日志汇总、云查询失败回执、正确应用身份及`consistency.json`。17项首尾比较均通过：140七文件摘要/metadata、服务身份/版本/路由/规则，两应用各六个指定路径（含不存在项）及停止态/端口/属性/路由，四DataId状态/摘要/开关/端点；iptables比较排除正常计数及生成时间。首次Nacos脚本遇预期404中断后改为显式记录缺失并重新读取，没有配置写入。采集脚本保留，临时工作副本清理；未保存秘密原文。

两份主设计已同步“2026-11-18 pro106经pro140共享CONNECT出站”，根部署方案新增31.9，保留31.8直出/NAT核查为历史备选。**R2-P执行已收尾，但G01—G05尚未全部通过，R3仍不可执行；G06/G08/G09等后续缺口不因文档同步自动消失。** 下一步先取得无秘密云规则导出和旧业务责任/容量/归档材料，再由变更负责人核准窗口与门槛，不能直接要求发布。

**本轮未安装、未执行生产parse/reload/restart、未修改生产配置/证书/网络/数据库/Nacos、未启动应用，未发送供应商TCP/CONNECT/TLS/业务HTTP探针；仅生产只读核查及本地文档更新，未提交、推送或部署。**

## 10. 云侧只读导出命令与剩余材料清单

**先由具备现有只读权限的云运维人员导出实例/网卡、安全组、路由/ACL和公网映射，再核准共享责任、容量、归档及窗口。本节仅列命令，未执行云API，不改变R3—R6的未批准状态。** 参数与分页依据2026-11-18读取的阿里云官方API文档核对，未用真实云身份执行验证；CLI版本不识别参数时停下，使用控制台/OpenAPI Explorer的同名只读接口，不为此升级CLI或新建profile。

### 10.1 执行位置、范围与安全边界

- 在已有授权的管理终端或Cloud Shell执行，不要求在pro106/pro140安装CLI或配置云密钥。已有多profile时，在每条aliyun命令加`--profile`及现有只读profile名；不运行`aliyun configure`，不读取/上传profile或AccessKey/STS令牌，不开启debug/签名请求跟踪。
- 以下只有Describe/Get云操作；`mkdir`、重定向和`date`只在执行端产生受限导出文件。认证审计/云API访问日志是正常副作用。任一查询失败即暂停该分支，保留退出码/脱敏错误/RequestId，不把失败当空清单或自动申请权限。
- 输出目录仅留运维受控位置，上传前核对描述、标签等自由文本无秘密；保留关联所需实例/网卡/安全组/规则/路由/NAT/EIP ID、网段、顺序、优先级、状态、分页及采集时间。云ID/拓扑不含密钥，但仍属于受控运维资料，不公开分享。
- **当前路线出口主体是pro140/172.19.64.45。** 106只需到140私网3128；需要核查的是140到三目标443和既有所用DNS的完整路径、回程与映射。不要把31.8的106直出SNAT候选照搬为本路线变更。

| 已核实对象 | 只读查询起点 |
| --- | --- |
| 地域、VPC、交换机 | cn-shanghai；vpc-uf6jguq6j13maj31z4ho7；vsw-uf6a2kjqchvfjbs8v5agq |
| pro140 | i-uf6fbg4e1o69ucqjzi72；私网172.19.64.45；IMDS公网身份47.116.31.140，绑定类型/实际出口待云侧确认 |
| pro106 | i-uf6b8w8auud7c4l4kl3d；私网172.19.64.106 |
| pro143对照 | i-uf62swfp3mcm1sj1jago；私网172.19.64.105；用于解释历史非106来源可达与共享范围，不新增代理权限 |

### 10.2 先取实例、全部网卡及交换机关联

以下Bash片段按顺序、逐条执行；失败即停。输出目录按时间创建且不覆盖旧目录。命令中的实例ID列表是已核实身份，其余未知ID必须从成功响应填写，禁止套用官方示例ID。

```bash
REGION='cn-shanghai'
VPC_ID='vpc-uf6jguq6j13maj31z4ho7'
VSWITCH_ID='vsw-uf6a2kjqchvfjbs8v5agq'
INSTANCE_IDS='["i-uf6fbg4e1o69ucqjzi72","i-uf6b8w8auud7c4l4kl3d","i-uf62swfp3mcm1sj1jago"]'
umask 077
OUT="./pro140-cloud-readonly-$(date +%Y%m%d-%H%M%S)"
mkdir "$OUT"
date -u '+%Y-%m-%dT%H:%M:%SZ' > "$OUT/collected-at-utc.txt"

aliyun ecs DescribeInstances --RegionId "$REGION" \
  --InstanceIds "$INSTANCE_IDS" --MaxResults 100 \
  > "$OUT/instances-p1.json"

aliyun ecs DescribeNetworkInterfaces --RegionId "$REGION" \
  --InstanceId i-uf6fbg4e1o69ucqjzi72 --MaxResults 100 \
  > "$OUT/pro140-enis-p1.json"
aliyun ecs DescribeNetworkInterfaces --RegionId "$REGION" \
  --InstanceId i-uf6b8w8auud7c4l4kl3d --MaxResults 100 \
  > "$OUT/pro106-enis-p1.json"
aliyun ecs DescribeNetworkInterfaces --RegionId "$REGION" \
  --InstanceId i-uf62swfp3mcm1sj1jago --MaxResults 100 \
  > "$OUT/pro143-enis-p1.json"

aliyun vpc DescribeVSwitchAttributes --RegionId "$REGION" \
  --VSwitchId "$VSWITCH_ID" > "$OUT/vswitch.json"
```

取三实例及其所有ENI绑定安全组的并集；不能只查主ENI或只查一个安全组。核对实例VpcAttributes、PublicIpAddress、EipAddress、ENI私网/IPv6/EIP关联及主辅身份；核对交换机RouteTable.RouteTableId、NetworkAclId、IPv6状态。若响应显示其他实际在用交换机，追加其同名查询，不把旧IMDS快照当永久绑定事实。

### 10.3 对每个关联安全组导出双向规则和共享成员

将`SG_ID`设为10.2实际返回的某个安全组ID后执行，逐组重复。成员查询是为核对共享影响，不用于批量改规则。DescribeInstances覆盖该组主网卡成员，DescribeNetworkInterfaces按SecurityGroupId过滤补充辅助网卡成员；两者均须读全页。

```bash
: "${SG_ID:?先填写实际返回的安全组ID}"
aliyun ecs DescribeSecurityGroups --RegionId "$REGION" \
  --SecurityGroupId "$SG_ID" --MaxResults 100 \
  > "$OUT/sg-${SG_ID}-metadata-p1.json"
aliyun ecs DescribeSecurityGroupAttribute --RegionId "$REGION" \
  --SecurityGroupId "$SG_ID" --NicType intranet --Direction all --MaxResults 1000 \
  > "$OUT/sg-${SG_ID}-rules-p1.json"
aliyun ecs DescribeInstances --RegionId "$REGION" \
  --SecurityGroupId "$SG_ID" --MaxResults 100 \
  > "$OUT/sg-${SG_ID}-instances-p1.json"
aliyun ecs DescribeNetworkInterfaces --RegionId "$REGION" \
  --VpcId "$VPC_ID" --SecurityGroupId "$SG_ID" --MaxResults 100 \
  > "$OUT/sg-${SG_ID}-secondary-enis-p1.json"
```

VPC安全组的NicType使用intranet，不因存在公网IP改查经典网络internet规则。保留组类型/组内互通策略、全部允许/拒绝、方向、协议、端口、CIDR、源/目标安全组、前缀列表、优先级与规则ID；不能只筛3128/443，否则会漏掉全端口规则及更高优先级拒绝。若引用其他安全组或前缀列表，追加该引用的只读成员/条目导出；不能把引用ID本身当其实际地址集合。账号可见性不足或跨账号引用无法解析时保持BLOCKED，由云管理员补材料，不申请写权限。

### 10.4 取路由表、有效全部路由及关联ACL

先查询VPC路由表列表，再从10.2交换机关联选择实际路由表，将`ROUTE_TABLE_ID`设为返回ID；不能假定默认表就是实际表。若路径经过网关/集中转发，还需核对相应网关路由表及后续下一跳。

```bash
aliyun vpc DescribeRouteTableList --RegionId "$REGION" \
  --VpcId "$VPC_ID" --PageNumber 1 --PageSize 50 \
  > "$OUT/route-tables-p1.json"

: "${ROUTE_TABLE_ID:?先填写交换机关联的实际路由表ID}"
aliyun vpc DescribeRouteEntryList --RegionId "$REGION" \
  --RouteTableId "$ROUTE_TABLE_ID" --MaxResult 100 \
  > "$OUT/routes-${ROUTE_TABLE_ID}-p1.json"
```

保留0.0.0.0/0、IPv6路由、更精确目标路由、系统/自定义/传播条目、状态、下一跳类型及全部下一跳；不只筛默认路由。云网关字段/下一跳显示IPv4网关、CEN、转发路由器、跨VPC或云防火墙时，由对应网络负责人补其实际关联、转发/防火墙策略只读导出。未出现的产品不预先拉全账号清单；缺后续路径资料不能认定网络门槛通过。

仅当交换机响应中的NetworkAclId非空且为有效关联时，将`NETWORK_ACL_ID`设为该ID；否则保存成功返回的空关联证据，不猜ID、不创建ACL。

```bash
: "${NETWORK_ACL_ID:?仅填写实际关联的网络ACL ID，无关联则跳过}"
aliyun vpc DescribeNetworkAclAttributes --RegionId "$REGION" \
  --NetworkAclId "$NETWORK_ACL_ID" > "$OUT/acl-${NETWORK_ACL_ID}.json"
```

保留ACL双向规则原顺序、协议、端口、网段、accept/drop、IPv4/IPv6及全部关联资源。按产品实际适用范围核对同交换机流量、跨交换机流量和外联往返；网络ACL无状态，不能只看出站443而漏查回程临时端口，也不能把安全组有状态规则机械套给ACL。

### 10.5 取NAT、完整SNAT/DNAT和公网绑定

本VPC的公网NAT和VPC NAT分两次显式查询，避免依赖NetworkType默认值，也不只按106精确源筛选。对两份成功响应中每个实际返回网关，将`NAT_GATEWAY_ID`设为其ID，逐个取完整SNAT/DNAT；响应保留SNAT/DNAT表ID、公网/VPC NAT类型、绑定IP、状态与相关交换机。后续路由若指向本VPC之外的网关，按已授权的实际链路补材料。

```bash
aliyun vpc DescribeNatGateways --RegionId "$REGION" \
  --VpcId "$VPC_ID" --NetworkType internet --PageNumber 1 --PageSize 50 \
  > "$OUT/nat-internet-p1.json"
aliyun vpc DescribeNatGateways --RegionId "$REGION" \
  --VpcId "$VPC_ID" --NetworkType intranet --PageNumber 1 --PageSize 50 \
  > "$OUT/nat-intranet-p1.json"

: "${NAT_GATEWAY_ID:?先填写实际返回的NAT网关ID，无网关则跳过本分支}"
aliyun vpc DescribeSnatTableEntries --RegionId "$REGION" \
  --NatGatewayId "$NAT_GATEWAY_ID" --PageNumber 1 --PageSize 50 \
  > "$OUT/snat-${NAT_GATEWAY_ID}-p1.json"
aliyun vpc DescribeForwardTableEntries --RegionId "$REGION" \
  --NatGatewayId "$NAT_GATEWAY_ID" --PageNumber 1 --PageSize 50 \
  > "$OUT/dnat-${NAT_GATEWAY_ID}-p1.json"

aliyun vpc DescribeEipAddresses --RegionId "$REGION" \
  --EipAddress 47.116.31.140 --PageNumber 1 --PageSize 100 \
  > "$OUT/pro140-known-public-ip-p1.json"
```

对SNAT必须核对覆盖172.19.64.45的/32、交换机网段、VPC网段、默认/重叠规则、ENI规则、多个SnatIp及亲和性；不能只查106/32或把多EIP池描述为单一固定出口。DNAT检查所有可能映射至140的IP/端口段/全协议条目，不能只筛ExternalPort=3128，因为不同外部端口也可能映射内部3128。EIP查询成功但无结果，不证明没有公网映射：需结合实例固定公网PublicIpAddress、ENI关联及NAT/其他转发路径。

对实例/ENI/NAT返回的其他实际EIP AllocationId逐个补以下查询；只查关联地址，不导出全地域无关EIP。

```bash
: "${EIP_ALLOCATION_ID:?先填写响应中的实际EIP AllocationId，无EIP则跳过}"
aliyun vpc DescribeEipAddresses --RegionId "$REGION" \
  --AllocationId "$EIP_ALLOCATION_ID" --PageNumber 1 --PageSize 100 \
  > "$OUT/eip-${EIP_ALLOCATION_ID}-p1.json"
```

这些配置材料只能证明配置所指向的出口/边界；不能替代真实端到端探针或对方白名单确认，本节禁止curl外网查IP、CONNECT、TLS和供应商业务请求。若在其他VPC/账号发现实际下一跳，只补获授权的相关路径导出，不自动扩大查询或修改范围。

### 10.6 全页导出要求与官方参数依据

**上述列表命令均只展示第一页，不是完整导出脚本。** 每次响应先检查成功与分页，再按同一对象/过滤条件顺序补页，文件名改为p2/p3，不能覆盖p1。NextToken是分页游标，不是认证token；可留受控原始导出，不能与STS凭据混淆。不使用DryRun充当资源导出，也不根据空文件/失败JSON得出“没有资源”。

| API与官方依据 | 本文分页参数 | 结束条件 |
| --- | --- | --- |
| [DescribeInstances](https://help.aliyun.com/zh/ecs/developer-reference/api-ecs-2014-05-26-describeinstances)、[DescribeNetworkInterfaces](https://help.aliyun.com/zh/ecs/developer-reference/api-ecs-2014-05-26-describenetworkinterfaces)、[DescribeSecurityGroups](https://help.aliyun.com/zh/ecs/developer-reference/api-ecs-2014-05-26-describesecuritygroups) | MaxResults=100，续页增加NextToken | 成功响应NextToken为空/不存在；token分页不靠TotalCount判断 |
| [DescribeSecurityGroupAttribute](https://help.aliyun.com/zh/ecs/developer-reference/api-ecs-2014-05-26-describesecuritygroupattribute) | Direction=all、MaxResults=1000，续页增加NextToken | NextToken为空/不存在，不能假定规则一次返回完整 |
| [DescribeRouteEntryList](https://help.aliyun.com/zh/vpc/developer-reference/api-vpc-2016-04-28-describerouteentrylist) | **MaxResult=100（单数）**，续页增加NextToken | NextToken为空/不存在 |
| [DescribeRouteTableList](https://help.aliyun.com/zh/vpc/developer-reference/api-vpc-2016-04-28-describeroutetablelist)、[DescribeNatGateways](https://help.aliyun.com/zh/nat-gateway/developer-reference/api-vpc-2016-04-28-describenatgateways-natgws)、[DescribeSnatTableEntries](https://help.aliyun.com/zh/nat-gateway/developer-reference/api-vpc-2016-04-28-describesnattableentries-natgws)、[DescribeForwardTableEntries](https://help.aliyun.com/zh/nat-gateway/developer-reference/api-vpc-2016-04-28-describeforwardtableentries-natgws) | PageSize=50、PageNumber从1递增 | 累计实际条目达到TotalCount；页间总数/资源变化或未到总数先空页，标不完整并复核，不伪填全量 |
| [DescribeEipAddresses](https://help.aliyun.com/zh/eip/developer-reference/api-vpc-2016-04-28-describeeipaddresses-eips) | PageSize=100、PageNumber从1递增 | 同上 |
| [DescribeVSwitchAttributes](https://help.aliyun.com/zh/vpc/developer-reference/api-vpc-2016-04-28-describevswitchattributes)、[DescribeNetworkAclAttributes](https://help.aliyun.com/zh/vpc/developer-reference/api-vpc-2016-04-28-describenetworkaclattributes) | 单对象，无本文分页参数 | 核对查询ID及关联资源完整返回 |

例如安全组下一页保留原参数，`NEXT_TOKEN`填上一页返回游标；对其他token分页API同样处理，但路由条目仍用MaxResult而不是MaxResults。

```bash
: "${NEXT_TOKEN:?先填写上一页的NextToken}"
aliyun ecs DescribeSecurityGroupAttribute --RegionId "$REGION" \
  --SecurityGroupId "$SG_ID" --NicType intranet --Direction all \
  --MaxResults 1000 --NextToken "$NEXT_TOKEN" \
  > "$OUT/sg-${SG_ID}-rules-p2.json"
```

每个对象附采集时间/时区、API及不含凭据的过滤参数、RequestId、页数/实际条数、最后一页结束依据、错误/空关联及账号权限可见范围说明。云管理员须确认是否有跨账号/资源组授权过滤；有限权限下“成功但为空”不是不存在的充分证据。原文件只读留存，可附SHA-256；无需把云配置文件或完整终端debug日志上传到线程。

### 10.7 剩余材料按实际阻断批次提交

| 首次阻断 | 编号 | 还需提交的最小材料 | 提供/核准角色 |
| --- | --- | --- | --- |
| R3 | G01 | 负责人、执行/复核人、旧业务联系人；窗口/时区、结束与观测时限、受控备份路径、人工中止/差异回退授权 | 变更负责人及审批人，不由Agent代签 |
| R3 | G02 | 旧代理全部调用应用/运行身份/业务联系人、同源106其他使用方及原供应商观测基线；发布窗口重读身份/配置/监听 | 旧代理业务负责人、主机运维；历史源IP不替代归属确认 |
| R3 | G03 | 本节全页云导出与可见范围声明；106到140:3128、非106/公网边界、140到目标443/DNS/回程及真实映射的规则解释，引用对象/规则ID | 云网络负责人；若需改规则，另附确切差异/共享影响/回退并单独批准 |
| R3 | G04 | 共享代理现有峰值/连接/带宽/CPU/RSS/FD/磁盘增长基线；目标增量及判停阈值/观测时长；access/cache/service日志长期完整归档落点、留存/保全策略、容量/检索恢复证据 | 旧业务负责人和日志/容量负责人；不以空日志或短采样代替 |
| R3 | G05 | 本地两主设计、根部署方案31.9及审批包本路线的负责人复核结论 | 设计/生产变更负责人；本地同步已完成但未签批 |
| R4、R5准备 | G06 | 银行正式域名选择及合法可信锚来源、有效期/SHA/单JVM单锚适用性；MINISO信任模式；真实出口集合及银行/MINISO来源登记确认 | 银行/MINISO对接人及安全/网络负责人；不是让代理保管业务密钥 |
| R4 | G07 | 三新目标/两旧目标、批准来源及负例清单、每目标次数/超时/总结束时限、无秘密探针制品/路径/SHA/日志与清理办法 | 验收执行/复核人及审批人；不在本轮执行探针 |
| R5a | G08 | 数据库动态/冻结路由在内的内部HTTPS精确例外确认；最终四属性/其他原JAVA_OPTS保留及展开结果、受限env备份、证书读取权限方案 | 应用/主机负责人；当前未配置属性、正式证书缺失 |
| R5b | G09 | 正式制品/路由/依赖认证、兼容迁移与旧写入者同schema/桥接证据、日志归档及仅106的入口/消费/Worker/XXL隔离和停止办法 | 应用/数据库/旧端/运维负责人；共享Nacos/DDL另批 |
| R6a | G10 | 明确商户/订单/金额/数量/接口、幂等键、未知结果查证方法、券/任务/资金验收人 | 业务及资金负责人；不默认使用测试资金或重放历史任务 |
| R6b | G11 | 有限样本结果、共享容量/积压及143承载确认、精确入口/调度/消费/自启范围和回退边界 | 上线审批及运行负责人；样本通过不自动接流 |

**本节为后续最小实施授权之前的历史材料清单。** 用户已暂缓完整云规则、责任及共享预算/归档材料；此次R3/R4/R5a执行事实以下述第11节为准，不再要求本批先补齐G01—G05，也不把未核实项当作通过。

## 11. 最小现场实施回执（2026-11-18，应用保持停止）

用户后续已要求按最小范围配置并测试，本节覆盖第4—10节中“R3不可执行/待批准”的历史停点，仅覆盖R3/R4/R5a；不扩大到完整应用启动、业务HTTP、Nacos/数据库/网络/入口写入。执行22:20—22:45（Asia/Shanghai），详细步骤、首次控制/准备脚本失败及最终证据见[集成测试记录](file:///Users/mac/codespace/cardshop-trade-engine/docs/集成测试.md#L5591)。

| 批次 | 本次实际结果 |
| --- | --- |
| R3 | 22:25:36四条新增指令原生parse/原子发布/reload成功；主1101/子1103和私网3128不变。仅四行新增，经剔除后与完整备份逐字一致；实际有效配置SHA与R1冻结候选相同 |
| R4 | 实际JDK21/cardshop最终25项检查通过：三目标CONNECT200和严格TLS1.2、内网DIRECT、错锚/错域名拒绝及三个代理负例403。非106源140本机到银行403；不代表所有云/公网边界验收。两旧供应商45秒存量隧道跨reload及后续新建均严格TLS1.3通过 |
| R5a | 106仅合并四代理属性，原env其他字节及GC路径表达式保留，Bash真实展开/语法通过。正式路径原缺失，已安装CFCA官网G2根，独立WebTrust指纹一致、cardshop0600；.cn单锚及MINISO默认根库通过，.com仅临时DigiCert诊断，不配置自动备用 |
| 保护及边界 | 首尾23项核对通过；Nacos四DataId、JAR、脚本、日志配置、所查其他140配置/包/网络未变，应用停止、10080/19999无监听。远端临时探针和候选已清理。没有业务请求、应用启动、迁移、切流、提交或推送 |

140正式配置SHA=`b31b8e777a1560a02e8f35217ae0cafa72a150da6f564a2b9d581ea180166e01`；106 env SHA=`7e0527d10a8d8959ece83f6479451e004033898b5e5f5231f26486ec5a598328`；正式根DER SHA=`6e6eb29f5eba910affd462fc921d724e526805efe908aec45bd409b624e14c09`。公开根来自[CFCA官网证书链包](https://www.cfca.com.cn/upload/file/CFCA%20%E5%85%A8%E7%90%83%E6%9C%8D%E5%8A%A1%E5%99%A8%E8%AF%81%E4%B9%A6%E9%93%BE.zip)；[独立审计指纹](https://www.cpacanada.ca/api/getPDFWebTrust?attachmentId=b5c574ee-9650-4896-81f5-5227d8e42246)一致，有效期至2048-09-15；不从未经验证握手链安装锚。

两主机各自的受限备份位于`/var/backups/cardshop-connect/20261118-2220/`，目录0700。140保留`squid.conf.before`、manifest和forward.diff；106保留含秘密但不外传的`prod.env.before`及manifest。回退未执行：只撤当前文件的本批四行/四属性，保留旧及后来配置；核对本批根SHA和专属用途后恢复原缺失态，Squid原生parse后reload，不restart共享服务、不回滚业务事实。更完整回退约束仍见第7节。

证据`.amp/in/artifacts/pro140-connect-live-20261118/`；执行事实同时同步两主设计、部署方案31.10及集成测试记录。真实SNAT/对方来源登记、动态/冻结路由和生产业务ACK未验证；完整应用启动、Worker和接流仍未实施。暂缓材料不要求本批继续补齐。
