# 双线协作机制（官方机器人 + 协议端）

本文只讲一件官方文档不会告诉你的事：**怎么把「官方机器人的 openid」和「协议端的 QQ 号」缝起来，让两条线跑同一套业务。**

前提：两条线跑在**同一个 AstrBot 实例**里（一个 `aiocqhttp` 平台 + 一个 `qq_official` 平台），插件是同一个进程，可以共用内存和 SQLite。

---

## 0. 为什么不能只靠官方线

| 维度 | 协议端（OneBot / aiocqhttp） | 官方机器人（qq_official） |
|---|---|---|
| 用户标识 | QQ 号（数字、稳定、跨群一致） | `openid`（每机器人独立、不可逆、换 appid 作废） |
| 群标识 | `group_id`（数字） | `group_openid`（字符串） |
| 群列表 | 有 | **没有接口**（`/users/@me/groups` 404） |
| 群成员事件 | 有 | 无（除入群申请） |
| 群昵称 | 有 | 无 |
| 私信 | 好友 / 群临时会话 | C2C，但被动窗口 60 分钟 / 4 次 |
| 消息时效 | 无 | 群 5 分钟 / 5 次，单聊 60 分钟 / 4 次 |
| 主动消息 | 无硬额度（有风控） | 有月额度 / 群级频控 |
| 交互 | 只能发消息，用户手打指令 | 按钮卡片，点击可回调 |
| 风险 | 协议实现，有封号/风控可能 | 官方，不封号 |

结论：**业务要 QQ 号（协议端），交互要按钮（官方线）**。两者都缺一半，所以必须缝。

---

## 1. 身份桥：消息指纹配对

### 观察

同一条群消息（用户在群里发「志愿者」），两条线都会投递给插件。实测协议端先到约 300ms，官方线后到；顺序不保证。

### 做法

把消息文本归一化成指纹：

```python
@staticmethod
def _msg_fingerprint(text: str) -> str:
    t = VolunteerSignup._strip_mentions(str(text or ""))   # 去掉 @昵称(12345) 前缀
    t = re.sub(r"\s+", "", t).strip().lower()              # 去所有空白，转小写
    return t[:80]
```

两条线各存一张「指纹 → 谁」的临时表，谁后到谁负责配对落库：

```python
def _bind_identity(self, openid, group_openid, fp):
    """官方线收到：先看协议端是不是已经记过同一条"""
    hit = self._recent_plain.pop(fp, None)
    if hit:
        qq, qq_gid, ts = hit
        if time.time() - ts <= 60:
            self._write_identity(openid, qq, group_openid, qq_gid)
            return
    self._recent_official[fp] = (openid, group_openid, time.time())

def _note_plain_msg(self, qq, qq_gid, fp):
    """协议端收到：先看官方线是不是已经记过同一条"""
    hit = self._recent_official.pop(fp, None)
    if hit:
        openid, group_openid, ts = hit
        if time.time() - ts <= 60:
            self._write_identity(openid, qq, group_openid, qq_gid)
            return
    self._recent_plain[fp] = (qq, qq_gid, time.time())
```

两张表各限 200 / 300 条，超出按时间淘汰，不会涨。

### 关键细节

- **必须在所有拦截之前记指纹。** 插件在 `on_group_message` 的第一行就调 `_note_plain_msg`，在 `on_official_group_message` 的第一行就调 `_bind_identity`。哪怕这条消息后面被"不是指令"「不是白名单群」拦掉，指纹也已经记下了。
- **剥 @ 前缀是必须的。** aiocqhttp 会把消息里的 @ 渲染成 `@昵称(12345) ` 前缀塞进 `message_str`，而官方线的 `message_str` 已经把 mention 占位符去掉了。不剥前缀两边永远对不上。
- **60 秒窗口**：够宽松（人不会 60 秒后才收到第二条投递），又不会把两条无关的相同文本误配。
- **歧义风险**：同一个人在同一分钟内发了两条一样的文本，配对可能错位——但错位后仍然是"同一批人的 openid↔QQ"，因为文本一样的人大概率就是同一个人。真正的风险是两个人同一分钟内发了完全一样的文本（例如都发「报名」），这时可能绑错。成本很低：绑错了点一次按钮就会看到别人的名字出现在卡片上，再发一句话就纠正了。要更严可以给指纹加上发送者 openid/QQ 的哈希，但那样就失去配对意义了。

### 用户视角

完全无感。用户什么都不用做，不用"/绑定"，不用点链接，只要在群里说过一句话，之后就认得。

第一次点按钮但还没说过话的情况：官方线给了 openid，但没有对应的 QQ 号 → 插件最多轮询 2 秒等协议端把同一条消息处理完，等不到就回一句：

> 还没认出你是哪位。在群里随便发一句话（例如「志愿者」），我就能把你的 QQ 号对上，之后点按钮就能用了。

---

## 2. 群映射：group_openid ↔ 群号

`identity` 表解决"人"，`group_map` 表解决"群"：

```sql
CREATE TABLE group_map (
    group_openid TEXT PRIMARY KEY,
    qq_gid TEXT DEFAULT '',
    updated_at TEXT DEFAULT ''
);
```

写入时机和身份桥完全一样（`_write_identity` 里顺手写），读的方向有两个：

- `_group_qq_of(group_openid)`：官方线点按钮后用，把报名记到真实群号上
- `_group_openid_of(qq_gid)`：建完志愿后给这个群主动推按钮卡片时用

官方线没有群列表接口，所以这张表只能"见过才记"。新群第一次要求有人在群里 @ 一次机器人——这是平台限制，不是实现偷懒。

---

## 3. 昵称补齐：协议端替官方线看

官方线拿不到群昵称，但名单里只显示 QQ 号很难看。协议端每条消息都能看到昵称，顺手存：

```python
def _cache_nick(self, qq, nick):
    # 只在昵称有效且不等于 QQ 号时存
    ...INSERT INTO nick_cache ... ON CONFLICT(qq) DO UPDATE SET nickname = excluded.nickname
```

按钮报名时 `_nick_of(qq)` 从缓存里取，取不到就退回 QQ 号。同样是无感积累。

---

## 4. 按钮：为什么选 type=1 而不是 type=2

官方按钮有两条路：

| | `type=1` 回调按钮 | `type=2` 指令按钮 |
|---|---|---|
| 点击后发生什么 | 服务端收到 `INTERACTION_CREATE` 事件 | 客户端替用户发一条 `@bot data` |
| 群里留痕 | 无，用户没发消息 | 有假消息"用户发了 /志愿加入" |
| 业务在哪跑 | 官方线自己处理 | 协议端处理 |
| 失败模式 | 需要 intent + 回执 | 受唤醒前缀/客户端版本影响，可能不触发 |

这个插件用 **type=1**：点按钮瞬间群里什么都不留，只有一张新卡片。业务由官方线回调处理，数据库操作是全插件共用的同一份代码，所以两条线行为一致。

### 卡片结构不能少一层

```python
keyboard = {
    "content": {                     # ← 少这层会被腾讯静默丢弃
        "rows": [{"buttons": [btn1, btn2, btn3]}]
    }
}
```

踩过的坑：写成 `{"rows": [...]}` 时接口返 200、`message id` 也拿到，客户端就是不显示按钮。上限 5 行 × 每行 5 个，本插件每行 3 个。

### 权限写 2

```python
action = {
    "type": 1,
    "permission": {"type": 2},   # 2 = 所有人；权限由插件自己判
    "data": "join",
    "unsupport_tips": "当前 QQ 版本不支持按钮，请手动发送 /志愿",
}
```

官方语义：`0` 指定用户（必须配 `specify_user_ids`）、`1` 仅管理者（频道角色）、`2` 所有人、`3` 指定身份组（仅频道）。**群聊里写 `1` 谁都点不动**，因为群场景没人持有"管理者"角色。所以全写 2，点错的人回 ack code 4（没有权限）。

---

## 5. 三个「AstrBot 没给你」的东西

### 5.1 INTERACTION intent

AstrBot 的 qq_official 适配器只开 `public_messages` / `public_guild_messages` / `direct_message`，**没有 `1<<26`（INTERACTION）** → 按钮点了事件根本不进来。插件运行时补上：

```python
required = intent_of(client.intents) | (1 << 26)
client.intents = required
for session in client._connection._session_list: session["intent"] = required
# 已连着的 WS 必须重连，服务端才按新 intent 推事件
for ws in client._active_websockets:
    ws._session["intent"] = required
    ws._session["session_id"] = ""
    ws._session["last_seq"] = 0
    ws.close()
```

- 注入时机：`on_platform_loaded` 钩子 + 每次收到消息时兜底（热重载后钩子可能丢），幂等。
- 日志锚点：`已给官方 botpy 补上 INTERACTION intent=<n>`。没有这行 = 没接上。

### 5.2 on_interaction_create 钩子

AstrBot 没暴露注册口，只能包一层，处理完决定要不要调原方法：

```python
old = getattr(client, "on_interaction_create", None)
async def handler(interaction):
    handled = await self._handle_interaction(interaction)
    if handled:
        return
    if old: await old(interaction)
setattr(client, "on_interaction_create", handler)
```

平台 reload 会换掉 client 实例（id 不变）→ 记 `_patched[platform_id]` 里的 client，变了就先还原旧的再重挂，否则重复包装、事件跑两遍。

### 5.3 回执

点按钮后不 ACK 的话，客户端会一直转圈直到超时。

```python
route = Route("PUT", "/interactions/{interaction_id}", interaction_id=iid)
await api_http.request(route, json={"code": code})
```

- `code`：0 成功、1 操作失败、2 频繁、3 重复、4 没权限、5 仅管理员。**这些码会直接显示给点击者**，所以校验失败要回对应码，不要一律回 0。
- 同一 `interaction_id` 只能回一次，且必须在 3 秒内（代码里 `asyncio.wait_for(..., 3)` 兜住）。
- **顺序：先 ACK，再做业务。** 业务慢了（比如查库、发通知）会影响体验，ACK 先发掉就没事。

---

## 6. 被动 vs 主动：额度账本

回消息的凭据决定算不算被动：

| 回消息时带什么 | 算 | 成本 |
|---|---|---|
| `msg_id`（回某条用户消息） | 被动 | 群 5 分钟 / 5 次，单聊 60 分钟 / 4 次 |
| `event_id`（回按钮事件） | 被动 | 同上 |
| 都不带 | 主动 | 吃月度额度 / 群级频控，群主还得开「机器人主动发言」 |

插件的用法：

- **按钮回调后的卡片带 `event_id`** → 不吃额度，用户能连续点。
- **建完志愿主动推的那张卡片不带** → 算主动消息，一个群一次用完就没了。旧策略每群每月 4 条，这是已知限制，写在 README 里。
- **日常通知（私信/群临时会话）全部走协议端** → 完全不碰官方额度。

还有一个坑：AstrBot 自己的发送逻辑在被动回复失败时会**去掉 msg_id 重试一次**（偷偷转成主动消息）。所以日志里看到"回复失败 → 主动发送成功" ≠ 没问题，那条吃了主动额度。插件的回调路径自己直接调 botpy，不用 AstrBot 的降级，避免这个静默消耗。

---

## 7. 降级：按钮不能是单点故障

按钮发不出去（账号没开按钮权限、客户端版本老、markdown 权限没申请）时，功能必须还在：

```python
attempts = [
    ("markdown", {"msg_type": 2, "markdown": {"content": f"**{title}**\n\n{body}"}}),
    ("text",     {"msg_type": 0, "content": f"{title}\n{body}"}),
]
for mode, extra in attempts:
    try:
        await api.post_group_message(**payload, **extra, keyboard=keyboard); return True
    except Exception:
        continue
```

三层：markdown+按钮 → 纯文本+按钮 → 连按钮都发不出去时，卡片正文里写清楚文字指令怎么用（`unsupport_tips` 和卡片正文都提示了 `/志愿xx`）。

文字通道是**一直存在**的，按钮只是入口之一。这是整个设计的地基：官方线挂了、权限没批、客户端不支持，用户退回去打指令，业务逻辑完全一样。

---

## 8. 私密提示：不要为了一个人刷全群

满员、重复报名、身份没绑上，这些只该给点击者看。官方线提供了 C2C：

```python
async def _official_dm(self, api, openid, group_openid, text):
    try:
        await api.post_c2c_message(openid=openid, msg_type=0, content=text)   # ① 单聊
        return True
    except Exception:
        pass
    try:
        if group_openid:
            await api.post_group_message(group_openid=group_openid, msg_type=0, content=text)  # ② 退群内单发
            return True
    except Exception:
        return False
```

用 `FULL_MARK`（`[[FULL]]` 前缀）标记"这条只发给本人"：`_handle_interaction` 里发现文案带这个前缀，就走 C2C 而不是回群卡片。

---

## 9. 通知批量发送：串行 + 间隔

协议端私信有三条通道，逐条试：

```
群临时会话（send_private_msg + group_id，没加好友也收得到）
  → 普通私信（好友）
    → AstrBot 会话通道（context.send_message）
```

- 每条结果落库 `notify_ok`：1 成功 / 0 失败 / -1 未尝试。
- `notify_skip_done=true` 时重发只补上次失败/没发的人。
- 全局 `asyncio.Lock` 串行，每条之间 `notify_interval`（默认 2s）——并发打接口最容易触发风控。
- 全部通道都失败时，按 `group_at_on_fail` 在他报名的群里 @ 他补一条。

---

## 10. 完整时序图

```
用户在群里 @官方机器人 说「志愿者」
├─ 协议端（~0ms）收到 → 记指纹 fp → _recent_plain[fp] = (qq, gid, ts)
└─ 官方线（~300ms）收到 → _bind_identity(openid, group_openid, fp)
        └─ 命中 _recent_plain → 写 identity(openid, qq, group_openid, gid) + group_map

官方线回卡片（带 msg_id → 被动，不烧额度）

用户点「加入志愿」
└─ INTERACTION_CREATE(type=11)
    ├─ ACK code=0（3s 内，先发）
    ├─ _await_binding(openid, group_openid)：identity 表查到 QQ
    │   └─ 查不到就轮询 2s 等协议端 → 还没有 → 回「先随便说一句话」
    ├─ 业务：查 activities / 判满员 / INSERT signups（协议端同一份代码）
    └─ 回新卡片（带 event_id → 被动）或 C2C 私密提示
```

---

## 11. 想照抄的最小清单

1. `identity(openid, qq, group_openid)` + `group_map(group_openid, qq_gid)` 两张表。
2. 两条线的**每个**入站消息都记指纹，位置放在所有业务拦截之前。
3. 指纹 = 剥 @ 前缀 + 去空白 + 小写 + 截断。
4. 配对窗口 60 秒，双向 pop（谁后到谁写库）。
5. 按钮用 `type=1` + `keyboard={"content":{"rows":[...]}}` + `permission.type=2`。
6. 运行时注入 `1<<26` 并重连 WS，`setattr` 包 `on_interaction_create`。
7. ACK 先发（3 秒超时），业务后做。
8. 回消息带 `msg_id` / `event_id`；没有就承认是主动消息，账要算。
9. 三层降级 + 永久保留文字指令通道。
10. 批量私信串行 + 间隔 + 每人结果落库。
