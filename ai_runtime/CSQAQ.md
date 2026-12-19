# CSQAQ 数据开放 API 速查

> 用途：CS2 饰品行情、走势、大盘指数、涨跌榜、成交/存世量/租赁等外部数据。
> 本文只收录 2026-12-19 在 [CSQAQ 官方开放 API 文档](https://docs.csqaq.com/) 实查存在的接口；接口可能变动，未在本文列出的 `/api/...` 接口也**没有白名单限制**，核实后可自由调用。

## 调用方式

### DSH 原生工具

```json
{"method":"GET","path":"/api/v1/search/suggest","params":{"text":"M9 Doppler 多普勒"}}
```

- `method`：`GET` 或 `POST`，默认 `GET`。
- `path`：必填，只传以 `/api/` 开头的相对路径，例如 `/api/v1/info/good`；**不要传完整 URL**。
- `params`：可选，查询参数对象（JSON）。
- `body`：可选，POST 的 JSON 请求体对象。
- `ApiToken`、IP 白名单绑定/重绑、1 QPS 节流、429 退避和响应脱敏均由宿主机自动处理，**绝不要在参数里传 key 或请求头**。

### Python 沙盒（无需重建镜像）

```python
import csdata
res = csdata.call("csqaq_api", method="GET", path="/api/v1/info/good", params={"id": 7310})
print(res["data"]["goods_info"]["name"], res["data"]["goods_info"]["yyyp_sell_price"])

# 取走势后可用 matplotlib 画图，再用 csdata.artifact(path) 导出 PNG
chart = csdata.call(
    "csqaq_api", method="POST", path="/api/v1/info/chart",
    body={"good_id": 7310, "key": "sell_price", "platform": 1,
          "period": 30, "style": "all_style"},
)
```

### 返回与错误

- 业务成功一般满足 `code == 200`，正文在 `data`；`msg` 是业务信息。接口的 `code`/`msg` 原样返回，不伪装成功。
- 响应体上限 256 KiB；超限会截断并带 `truncated: true` 和 `hint`，此时缩小查询条件，或在 `execute_python` 中分批取数/过滤后再输出。
- 网络失败会返回 `ok: false`、`msg` 和 `error`（异常类型）；参数校验失败会直接报错。异常文案和返回值都不含 key。
- 宿主机已自动做 1 QPS 节流、一次 429 退避重试和“IP不符”自动重绑；模型侧仍应合并查询、避免连续刷接口。遇到 `429` 先等几秒并缩小请求；遇到 `401`/`400` 先检查 Token 绑定状态，不要反复重放。

## 通用 API 约定

- 基址：`https://api.csqaq.com`；文档中的路径均为 `/api/v1/...` 风格。
- 认证：HTTP Header `ApiToken`；本系统由宿主机注入，模型不接触明文。
- 限流：官方文档写明“请求次数不限，单 IP 1 次/秒”；本系统统一按 1.2s 间隔串行请求。
- 公共响应字段：`code`（整数）、`msg`（字符串）、`data`（对象/数组）。官方列出的常见状态码：`2xx` 成功、`400` 用户不存在或 Token 未通过、`401` Token 未通过、`404` 接口错误、`429` 请求过多、`500` 服务错误、`503` 网关异常或请求频繁。
- 价格字段：接口文档未对所有字段统一注明币种；除 `info/good` 的 `turnover_avg_price` 文档明确标“单位 $”外，**不要自行假设或换算其他价格的币种**，按字段原值引用并说明口径。
- 数据起点：官方数据说明称站点数据自 **2021-07-26** 起；饰品数据约 5–15 分钟全量更新，指数实时更新，在线人数约 5 分钟，排行榜约 10 分钟，存世量约 25 分钟，挂刀行情约 15 分钟。
- 常用口径：`出售价`=各平台寄售最低价；`求购价`=各平台求购最高价；`Steam日成交量`=国内时间 0–24 点的 Steam 成交量；`饰品总市值`=BUFF 出售底价 × BUFF 在售数量；短租年化收益率=`(192 × 短租价格 / 饰品价格) × 100`，长租年化=`(264 × 长租价格 / 饰品价格) × 100`（%）。

## 1. 搜索饰品 / 查 good_id

### `GET /api/v1/search/suggest`

饰品名联想搜索，返回后续接口需要的 `good_id`。

| 参数 | 位置 | 必填 | 说明 |
| --- | --- | --- | --- |
| `text` | query | 否 | 中文/英文/黑话关键词，如 `杀猪刀`、`AK-47 Redline` |

返回：`data: [{id, value}]`，`id` 是站内 good_id（字符串），`value` 是中文名。结果可能含同名的不同磨损，下一步用 `info/good` 确认。

```python
csdata.call("csqaq_api", method="GET", path="/api/v1/search/suggest", params={"text": "蝴蝶刀"})
```

### `POST /api/v1/info/get_good_id`

分页列出/模糊搜索饰品 ID 与英文名，适合不确定关键词或需要批量映射的场景。

Body：`page_index`（必填，>=1）、`page_size`（必填，1–500）、`search`（可选，中英文模糊搜索）。

返回：`data.data` 为按 ID 组织的映射（`id`、`name`、`market_hash_name`），另有 `page_index`、`page_size`、`total`。

```python
csdata.call("csqaq_api", method="POST", path="/api/v1/info/get_good_id",
            body={"page_index": 1, "page_size": 20, "search": "蝴蝶刀"})
```

## 2. 单件详情与多平台价格

### `GET /api/v1/info/good`

获取单件饰品详情。**这是查多平台实时价格、租赁、存世量、换手和所属武器箱的主接口。**

| 参数 | 位置 | 必填 | 说明 |
| --- | --- | --- | --- |
| `id` | query | 是 | 站内饰品 good_id，如 `7310` |

返回：`data.goods_info` 为核心对象，另有 `data.button_list`（同款不同磨损/StatTrak 切换）、`data.dpl`（多普勒相位）、`data.statistic_list`（同类存世量）、`data.container`（所属武器箱/收藏品）。

`data.goods_info` 常用字段（均为官方字段名）：

| 分组 | 字段 |
| --- | --- |
| 标识 | `id`、`name`、`market_hash_name`、`img`、`updated_at`、`statistic`、`rank_num`、`rank_num_change`、`type_localized_name`、`rarity_localized_name`、`exterior_localized_name` |
| BUFF | `buff_sell_price`(最低在售)、`buff_sell_num`、`buff_buy_price`(最高求购)、`buff_buy_num` |
| 悠悠有品 | `yyyp_sell_price`、`yyyp_sell_num`、`yyyp_buy_price`、`yyyp_buy_num`、`yyyp_lease_num`(在租)、`yyyp_lease_price`(短租)、`yyyp_long_lease_price`(长租)、`yyyp_lease_annual`、`yyyp_long_lease_annual`、`yyyp_transfer_price`(过户底价)、`yyyp_steam_price` |
| Steam | `steam_sell_price`、`steam_sell_num`、`steam_buy_price`、`steam_buy_num`、`turnover_number`(日成交量)、`turnover_avg_price`(成交均价，文档标单位 $)、`period_at` |
| C5GAME | `c5_sell_price`、`c5_buy_price`、`c5_sell_num`、`c5_buy_num`、`c5_lease_price`、`c5_long_lease_price` |
| IGXE | `igxe_sell_price`、`igxe_buy_price`、`igxe_sell_num`、`igxe_buy_num`、`igxe_lease_price`、`igxe_long_lease_price`、`igxe_lease_num` |
| ECOSteam | `eco_sell_price`、`eco_buy_price`、`eco_sell_num`、`eco_buy_num` |
| 涨跌与换算 | `sell_price_rate_1/_7/_30/_180`（%）、`sell_price_1/_7/_30/_180`，以及 `steam_buff_buy_conversion`、`steam_buff_sell_conversion`、`buff_steam_buy_conversion`、`buff_steam_sell_conversion` |
| 其他 | `buff_id`、`yyyp_id`、`c5_id`、`igxe_id`、`eco_id`、`eco_sku_id`、`def_index`、`paint_index`、`min_float`、`max_float` |

```python
csdata.call("csqaq_api", method="GET", path="/api/v1/info/good", params={"id": 7310})
```

### `POST /api/v1/goods/getPriceByMarketHashName`

按 Steam `marketHashName` 批量取多平台价格/在售数量；单次最多 50 个。

Body：`marketHashNameList: string[]`（必填，≤50）。

返回：`data.success` 为以 marketHashName 为 key 的对象，常见字段 `goodId`、`name`、`marketHashName`、`buffSellPrice`、`buffSellNum`、`yyypSellPrice`、`yyypSellNum`、`steamSellPrice`、`steamSellNum`；未匹配到的名称放入 `data.error` 数组。

```python
csdata.call("csqaq_api", method="POST",
            path="/api/v1/goods/getPriceByMarketHashName",
            body={"marketHashNameList": ["AK-47 | Redline (Field-Tested)"]})
```

> 需要租赁、涨跌幅、更多平台或存世量的用 `info/good`；只是批量看 BUFF/悠悠/Steam 价格用本接口。

## 3. 价格走势 / K 线 / 存世量

### `POST /api/v1/info/chart`

单件饰品多平台走势。适合画价格、在售、求购、租金、收益率、成交量的时间序列。

Body 全部必填：

| 字段 | 取值 |
| --- | --- |
| `good_id` | 站内 good_id（整数） |
| `key` | `sell_price`、`buy_price`、`sell_num`、`buy_num`、`short_lease_price`、`long_lease_price`、`lease_annual`、`long_lease_annual`、`lease_num`、`turnover_number`、`transfer_price` |
| `platform` | `1`=BUFF，`2`=悠悠有品，`3`=Steam，`4`=C5GAME |
| `period` | `7`、`15`、`30`、`90`、`180`、`365`、`1095`（天） |
| `style` | 默认 `all_style`；多普勒可选 `Phase1`～`Phase4`、`Sapphire`、`Ruby`、`Black Pearl`、`Emerald` |

`key` 的平台限制（官方文档）：`lease_num`、`short_lease_price`、`long_lease_price`、`lease_annual`、`long_lease_annual`、`transfer_price` 仅 `platform=2`；`turnover_number` 仅 `platform=3`；`short_lease_price`/`long_lease_price` 在 `platform=4` 也可用；其余 `sell_price`、`buy_price`、`sell_num`、`buy_num` 不限平台。

返回：`data.timestamp`（毫秒时间戳数组）、`data.main_data`（数值数组）、`data.num_data`（在售数量数组；文档说明主要随 `sell_price` 返回）。数组按下标对齐。

```python
csdata.call("csqaq_api", method="POST", path="/api/v1/info/chart",
            body={"good_id": 7310, "key": "sell_price", "platform": 1,
                  "period": 30, "style": "all_style"})
```

### `GET /api/v1/info/good/statistic`

单件饰品近 180 天存世量走势。

- query：`id`（必填，good_id）
- 返回：`data: [{statistic, created_at}]`

```python
csdata.call("csqaq_api", method="GET",
            path="/api/v1/info/good/statistic", params={"id": 7310})
```

### `POST /api/v1/info/simple/chartAll`（企业合作接口）

分段 K 线，官方标注“仅供企业用户调用”。无企业权限时可能失败，先用普通 `info/chart`。

Body：`good_id`（整数）、`plat`（`1`=BUFF，`2`=悠悠有品）、`periods`（`1hour`、`4hour`、`1day`、`7day`）、`max_time`（13 位毫秒时间戳）。

返回：`data: [{t, o, c, h, l, v}]`，为 `max_time` 之前的 150 条；要取更早数据，用最早一条的 `t` 继续请求。

### 指数 K 线

见下一节的 `/api/v1/sub/kline`。

## 4. 大盘指数

### `GET /api/v1/current_data`

CSQAQ 首页大盘数据、涨跌分布、在线人数、市场情绪、热门异动等。文档注明该接口不需要 `ApiToken` 验证，本工具仍会统一代签，不影响调用。

- query：`type`（必填）：`init`=日线数据、`hours`=时线数据、`kline`=K 线数据、`lease`=租赁数据。
- 返回 `data` 主要字段：`sub_index_data`（子指数列表：`id`、`name`、`name_key`、`market_index`、`chg_num`、`chg_rate`、开盘/收盘/高低、`updated_at`）、`chg_type_data`（按武器类型的总市值与近 1/7/15/30/90/180 日涨跌）、`chg_price_data`（按价格区间的涨跌）、`rate_data`（1/7/15/30/90/180 日上涨/下跌/持平数量）、`online_number`、`online_chart`、`greedy`/`greedy_status`（市场情绪）、`alteration`（异动）、`view_count`（大家都在看）、`card_price`（美金卡价格）。
- 子指数 `id` 从 `sub_index_data[].id` 取，不要猜。

```python
d = csdata.call("csqaq_api", method="GET", path="/api/v1/current_data",
                params={"type": "init"})
index_id = d["data"]["sub_index_data"][0]["id"]
```

### `GET /api/v1/sub_data`

单条子指数详情/日内走势。

- query：`id`（子指数 id，从 `current_data` 取）、`type`（`daily` 或 `hours`，文档可选）。
- 返回：`data.timestamp`、`data.count`（指数名称、当前值、今日变动/变动率、最高/最低、连涨跌天数）、`data.main_data`、`data.hourly_list`（今日 0 点至 24 点指数走势）。

### `GET /api/v1/sub/kline`

单条子指数 K 线。

- query：`id`（子指数 id）、`type`（`1hour`、`4hour`、`1day`、`7day`，默认 `1day`）。
- 返回：`data: [{t, o, c, h, l, v}]`。

```python
csdata.call("csqaq_api", method="GET", path="/api/v1/sub/kline",
            params={"id": index_id, "type": "1day"})
```

## 5. 涨跌榜 / 饰品列表

### `POST /api/v1/info/get_rank_list`

全站饰品按价格、涨跌、租赁、成交、存世量、总市值、热度、在售/求购/在租数量等指标排行。

Body：`page_index`（必填，≥1）、`page_size`（必填，1–500）、`filter`（必填对象）、`search`（可选模糊搜索）、`show_recently_price`（可选，是否带近 30 天走势）。

`filter` 必含 `排序: [排序字符串]`（数组长度 1），可另带 `类型`、`品质`、`类别`、`磨损` 数组，以及 `价格最低价`、`价格最高价`、`短租最低价`、`短租最高价`、`长租最低价`、`长租最高价`、`短租收益最低`、`短租收益最高`、`长租收益最低`、`长租收益最高`、`在售最少`、`在售最多`、`出租最少`、`出租最多`、`求购最少`、`求购最多`。

官方排序字符串示例（按需取用，大小写/括号/平台名都要匹配）：

- 价格：`价格_售价_升序`、`价格_售价_降序`、`价格_求购价_升序`、`价格_求购价_降序`、`价格_售价减求购价(百分比)_升序(BUFF)`、`价格_售价减求购价(金额)_降序(悠悠有品)`
- 涨跌：`价格_价格上升(百分比)_近7天`、`价格_价格下降(百分比)_近7天`、`价格_价格下降(金额)_近1个月`、`价格_价格上升(百分比)_近1年`
- 租赁：`租赁_短租租金`、`租赁_长租租金`、`租赁_短租收益率(年化)`、`租赁_长租收益率(年化)`
- 成交：`成交量_Steam日成交量`
- 存世量：`存世量_存世量_升序`、`存世量_存世量_降序`、`存世量_贴纸应用数_降序`、`存世量_挂件应用数_降序`
- 市值/热度：`饰品总市值_总市值降序`、`热门关注_降序`
- 数量：`在售数量_升序`、`在售数量_数量减少_近7天`、`求购数量_降序`、`在租数量_数量增多_近1个月`、`在售数量_数量减少_近1年`
- 挂刀：`挂刀套现_Steam求购挂刀`、`挂刀套现_Buff售价套现`、`挂刀套现_YYYP求购套现`
- 过户价：`价格_过户价减售价(百分比)_降序(BUFF)`

`filter` 可用值（摘录，完整值以官方《排行榜接口Body参数》为准）：`类型` 如 `不限_匕首`、`蝴蝶刀`、`不限_步枪`、`AK-47`、`AWP`、`不限_手套`、`不限_探员` 等；`品质` 如 `违禁`、`隐秘`、`保密`、`受限`、`军规级`、`工业级`、`消费级`、`普通级` 等；`类别` 可用中文或英文：`普通(normal)`、`纪念品(tournament)`、`StatTrak™(strange)`、`★(unusual)`、`★ StatTrak™(unusual_strange)`；`磨损` 为 `崭新出厂`、`略有磨损`、`久经沙场`、`破损不堪`、`战痕累累`、`无涂装`。

返回：`data.current_page`、`data.data`（`id`、`name`、`exterior_localized_name`、`rarity_localized_name`、`img`、BUFF/Steam/悠悠多平台 Price/Num、`buff_price_chg`、`sell_price_1/_7/_15/_30/_90/_180/_365` 与对应 `sell_price_rate_*`、`yyyp_lease_price`、`yyyp_long_lease_price`、`created_at`、`rank_num` 等）、`data.recently_data`（启用 `show_recently_price` 时的近 30 天走势）。

```python
csdata.call("csqaq_api", method="POST", path="/api/v1/info/get_rank_list",
            body={"page_index": 1, "page_size": 10,
                  "filter": {"排序": ["价格_价格下降(百分比)_近7天"]}})
```

### `POST /api/v1/info/get_page_list`

分页饰品列表（列表页数据）。

Body：`page_index`（必填，≥1）、`page_size`（必填，1–500）、`search`（可选）、`filter`（可选，支持 `类型`/`品质`/`类别`/`磨损`）。

返回：`data.current_page`、`data.data: [{id, name, exterior_localized_name, rarity_localized_name, img, yyyp_sell_price, yyyp_sell_num}]`。

## 6. 成交、挂刀与租赁

### `POST /api/v1/info/vol_data_info`（官方标注“实时成交数据，暂停更新”）

平台实时成交量列表。无需 Body 参数。

返回：`data` 为数组，字段 `id`（vol_id）、`good_id`、`name`、`img`、`group`、`statistic`（成交数量）、`updated_at`、`avg_price`、`sum_price`。官方文档示例停在 2024-06-26，**不要把它当作当前实时成交**；需要 Steam 日成交量优先看 `info/good` 的 `turnover_number` / `turnover_avg_price` 或 `info/chart` 的 `key=turnover_number, platform=3`。

### `POST /api/v1/info/exchange_detail`

挂刀行情（平台余额与 Steam 余额兑换）。

Body：必填 `page_index`（页码）、`res`（`0`=Steam 余额/挂刀，`1`=平台余额/反向挂刀）、`platforms`（`BUFF-YYYP`、`BUFF` 或 `YYYP`）、`sort_by`（`0`=在售价优先，`1`=求购价优先）；可选 `buy`（`0`=Steam 在售底价购买，`1`=Steam 求购购买）、`min_price`、`max_price`、`text`、`turnover`（Steam 日成交量下限）。

返回：`data` 数组，字段 `id`、`buff_id`、`buff_sell_price/num`、`buff_buy_price/num`、`steam_sell_price/num`、`steam_buy_price/num`、`market_hash_name`、`name`、`img`、`yyyp_id`、`yyyp_sell_price/num`、`yyyp_buy_price/num`、`max_price`、`turnover_number`。

### 租赁字段

- 当前租赁：`GET /api/v1/info/good` 的 `yyyp_*` 租赁字段（在租数量、短/长租价格、年化收益率、过户价）、`c5_lease_price`、`c5_long_lease_price`、`igxe_lease_price`、`igxe_long_lease_price`、`igxe_lease_num`。
- 租赁走势：`POST /api/v1/info/chart`，`platform=2` 配 `lease_num`/`short_lease_price`/`long_lease_price`/`lease_annual`/`long_lease_annual`/`transfer_price`。
- 租赁榜单：`POST /api/v1/info/get_rank_list`，`filter.排序` 用 `租赁_*` 字符串；大盘租赁数据用 `GET /api/v1/current_data?type=lease`。

## 7. 查询路线建议

| 问题 | 推荐顺序 |
| --- | --- |
| 某饰品现在多少钱 | `search/suggest` → `info/good`（多平台明细）；批量名称 → `goods/getPriceByMarketHashName` |
| 近 N 天涨跌/走势 | `info/chart`（`key=sell_price`，选平台和周期）；存世量 → `info/good/statistic` |
| 大盘今天怎么样 | `current_data?type=init` → 用 `sub_index_data[].id` 查 `sub_data` / `sub/kline` |
| 涨跌幅榜/最贵/最热 | `info/get_rank_list`，`filter.排序` 取对应字符串；需要 `filter` 合法值时核对本文件或官方文档 |
| 某饰品存世量 | `info/good/statistic`（180 天）；当前快照在 `info/good` 的 `statistic` |
| 挂刀/套现比例 | `info/exchange_detail`；`info/good` 的 `steam_buff_*`、`buff_steam_*` 换算字段 |
| 租赁价格/收益 | `info/good` 租赁字段、`info/chart` 租赁 key、`current_data?type=lease` |

## 8. 已核实的官方文档入口

- 快速开始：[项目引言](https://docs.csqaq.com/doc-4588851)、[接入指南](https://docs.csqaq.com/doc-4588854)、[数据说明](https://docs.csqaq.com/doc-4589773)
- 索引/全量目录：[llms.txt](https://docs.csqaq.com/llms.txt)
- 本文接口对应文档：`api-189290586`（搜索）、`api-187131777`（ID）、`api-187131780`（详情）、`api-283470032`（批量价格）、`api-187131781`（图表）、`api-366480669`（存世量）、`api-278065737`（企业 K 线）、`api-187131779`（首页）、`api-230764015`（指数详情）、`api-278085071`（指数 K 线）、`api-187131776` 与 `doc-4619235`（排行榜/筛选）、`api-187131775`（列表）、`api-187131821`（成交量，暂停更新）、`api-187131823`（挂刀）、`api-342090738`（绑定 IP）。
