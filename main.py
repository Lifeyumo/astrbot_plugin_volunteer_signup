# -*- coding: utf-8 -*-
"""志愿者报名统计（多志愿版）

成员：/加入志愿 看可报名志愿（带编号） → /志愿1 或 /志愿 志愿名 报名
      /志愿退出 [编号] 退出报名　/志愿列表　/志愿菜单
管理员：/志愿设置（设完自动公告，@全体）、/志愿名单、/志愿导出、/志愿通知、
        /志愿通知图、/志愿删 参加人|活动、/志愿授权、/志愿关闭
"""

import asyncio
import base64
import csv
import os
import random
import re
import sqlite3
import time
from datetime import datetime
from urllib.parse import unquote, urlparse

from astrbot.api import logger
from astrbot.api.event import MessageChain, filter
from astrbot.api.message_components import At, AtAll, File, Image, Plain, Reply
from astrbot.api.star import Context, Star
from astrbot.core.config.astrbot_config import AstrBotConfig
from astrbot.core.star.filter.event_message_type import EventMessageType
from astrbot.core.star.filter.platform_adapter_type import PlatformAdapterType
from astrbot.core.utils.astrbot_path import get_astrbot_data_path

PLUGIN_NAME = "astrbot_plugin_volunteer_signup"
TAG = "[志愿者报名]"
DATA_DIR = os.path.join(get_astrbot_data_path(), "plugin_data", PLUGIN_NAME)
DB_PATH = os.path.join(DATA_DIR, "signup.db")
# 通知图片落盘目录（自己的目录，不受 AstrBot temp 清理影响）
MEDIA_DIR = os.path.join(DATA_DIR, "media")
# 本地图片保留天数：超过就自动删掉（保底，别把磁盘吃满）
MEDIA_KEEP_DAYS = 3

JOIN_CMDS = ("志愿加入", "加入志愿", "参加志愿")
CONFIRM_CMD = "志愿确认加入"
# 打 /志愿通知 后进入收集状态，这段时间内发的内容逐条转发（秒）
NOTIFY_WINDOW_SEC = 300
# 满员提示的前缀标记：带这个标记的文本只私发给点按钮的人，不在群里发卡片
FULL_MARK = "[[FULL]]"
ADD_CMD = "添加志愿"
DEL_CMD = "志愿删除"
ADMIN_PREFIX = "志愿"

ADMIN_ACTIONS = ("授权", "开启", "关闭", "名单", "导出", "通知图", "通知", "清空")

DEFAULT_OK = (
    "报名成功 ✓\n{activity}\n\n"
    "请加一下机器人好友（{bot_qq}），管理员整理好名单后会私信通知你后续安排。"
)
DEFAULT_ALREADY = "你已经报过这个志愿了，不用重复报名哦～"
DEFAULT_CLOSED = "现在没有可以报名的志愿，等管理员发布通知。"
DENY_TEXT = "这条指令只有管理员能用"
GROUP_HINT = 10  # 群里 @ 时每条消息最多带几个人

# 创建志愿的模板：只填核心内容，别的都在报名后统一通知
ADD_TEMPLATE = (
    "======= 创建志愿 =======\n"
    "把下面整条复制回去，括号里填内容再发出来：\n\n"
    "/添加志愿\n"
    "志愿名称（）\n"
    "志愿日期（）　　例：12/05-12/07　或　12/05,12/07\n"
    "志愿地点（）\n"
    "需要人数（）　　写数字=上限，写「不限」或不填=不限\n"
    "备注（）　　　　建好后会连同公告一起 @全体 发到群里\n\n"
    "说明：\n"
    "· 顺序随意，少写几行也行，只读括号里的内容，括号外的话会被忽略\n"
    "· 天数不用填，填日期就行，系统自己数出来\n"
    "· 填完先给你核对一遍，回「确认」才真正建"
)
ADD_USAGE = ADD_TEMPLATE


class VolunteerSignup(Star):
    def __init__(self, context: Context, config: AstrBotConfig):
        super().__init__(context)
        self.config = config
        self._tasks: set = set()
        # (gid, uid) → 已核对待确认的志愿草稿，回「确认」才落库
        self._pending_add: dict = {}
        # 官方线最近收到的消息指纹 → (openid, group_openid, ts)，用于自动绑 QQ 号
        self._recent_official: dict = {}
        # 普通线先到时暂存，等官方线到了再绑（两条线到达顺序不固定）
        self._recent_plain: dict = {}
        # 点了「发通知」按钮后进入待发状态：(群QQ号, QQ号) → dict
        self._pending_notify: dict = {}
        # 通知串行锁：连发多条时排队发，避免同时打腾讯接口被风控
        self._notify_lock = asyncio.Lock()
        # 图片定时清理任务
        self._media_janitor = None
        self._init_db()

    # ---------------- 基础 ----------------

    def _cfg(self, key, default=""):
        try:
            value = self.config.get(key, default)
        except Exception:
            value = default
        return default if value is None else value

    @staticmethod
    def _strip_mentions(text: str) -> str:
        """去掉消息开头的 @ 段。

        方案 B：官方机器人给的是「指令按钮」，用户点一下客户端会替他在群里发
        「@官方机器人 /志愿加入」。普通机器人（aiocqhttp）收到时，非自己的 @
        会被适配器拼成「@昵称(QQ号) 」前缀塞进 message_str，所以必须剥掉，
        否则指令永远匹配不上。也兼容拿不到昵称时的「@(QQ号)」。
        """
        t = str(text or "")
        prev = None
        while prev != t:
            prev = t
            t = re.sub(r"^\s*@[^\s@()]*\(\d+\)\s*", "", t)
        return t

    @staticmethod
    def _norm(text: str) -> str:
        """统一全角空格/全角斜杠，去掉 @ 前缀，再去掉最前面的斜杠"""
        t = VolunteerSignup._strip_mentions(str(text or ""))
        for ch in ("\u3000", "\xa0", "\t", "\u2002", "\u2003", "\u2009", "\u200b"):
            t = t.replace(ch, " ")
        t = t.replace("／", "/").strip()
        while t[:1] == "/":
            t = t[1:].strip()
        return t

    def _save_config(self):
        try:
            self.config.save_config()
        except Exception as e:
            logger.error(f"{TAG} 保存配置失败: {e}")

    def _admins(self) -> set:
        # admin_qqs 的 schema 是 string（逗号分隔），但历史版本/面板可能写成 list，
        # 直接 str(list) 会 split 出 "['123'" 这种垃圾 token，管理员全部失效。
        # 两种形状都要能吃。
        raw = self._cfg("admin_qqs", "") or ""
        if isinstance(raw, (list, tuple, set)):
            return {str(x).strip() for x in raw if str(x).strip()}
        return {
            c.strip()
            for c in str(raw).replace("，", ",").split(",")
            if c.strip()
        }

    def _groups(self) -> set:
        return {str(g) for g in (self._cfg("allowed_groups", []) or [])}

    @staticmethod
    def _nickname(event) -> str:
        try:
            sender = event.message_obj.sender
            return str(getattr(sender, "nickname", "") or "") or str(event.get_sender_id())
        except Exception:
            return str(event.get_sender_id())

    @staticmethod
    def _client(event, context=None):
        bot = getattr(event, "bot", None)
        if bot is not None:
            if hasattr(bot, "call_action"):
                try:
                    logger.info(
                        f"{TAG} 用的是事件自带连接 platform_id={event.get_platform_id()!r} "
                        f"self_id={getattr(bot, 'self_id', '?')!r}"
                    )
                except Exception:
                    pass
                return bot
            api = getattr(bot, "api", None)
            if api is not None and hasattr(api, "call_action"):
                return api
        # 兜底：从平台实例上取连接
        try:
            for inst in context.platform_manager.platform_insts:
                if inst.meta().id == event.get_platform_id():
                    b = getattr(inst, "bot", None)
                    if b is not None and hasattr(b, "call_action"):
                        return b
        except Exception as e:
            logger.warning(f"{TAG} 取协议端连接失败: {str(e)[:120]}")
        return None

    @staticmethod
    def _res_ok(res) -> bool:
        """判断一次发送是否成功。

        注意：AstrBot/aiocqhttp 的 call_action 在 retcode != 0 时会**直接抛异常**，
        正常情况下返回的是响应里的 data 部分（如 {'message_id': -1588474701}），
        并没有 retcode 字段 —— 所以不能只认 retcode==0，否则每次都误判为失败。
        message_id 是负数也是正常的。
        """
        if res is None:
            return False
        if isinstance(res, dict):
            if str(res.get("status", "")).lower() in ("failed", "error"):
                return False
            if res.get("retcode") not in (None, 0):
                return False
            return True
        return True

    def _spawn(self, coro):
        task = asyncio.create_task(coro)
        self._tasks.add(task)

        def _done(t):
            self._tasks.discard(t)
            if t.cancelled():
                logger.warning(f"{TAG} 后台任务被取消")
                return
            exc = t.exception()
            if exc is not None:
                logger.error(f"{TAG} 后台任务异常: {exc!r}", exc_info=exc)

        task.add_done_callback(_done)
        return task

    async def _notice(self, umo, text):
        """主动把回执发回触发会话（不依赖 event，后台任务里也可靠）"""
        if not umo or not text:
            return
        try:
            await self.context.send_message(umo, MessageChain(chain=[Plain(text)]))
        except Exception as e:
            logger.warning(f"{TAG} 回执发送失败: {str(e)[:150]}")

    # ---------------- 数据库 ----------------

    def _conn(self):
        os.makedirs(DATA_DIR, exist_ok=True)
        conn = sqlite3.connect(DB_PATH, timeout=15)
        conn.row_factory = sqlite3.Row
        try:
            conn.execute("PRAGMA journal_mode=WAL")
        except Exception:
            pass
        return conn

    def _init_db(self):
        try:
            with self._conn() as conn:
                conn.execute(
                    """
                    CREATE TABLE IF NOT EXISTS activities (
                        id INTEGER PRIMARY KEY AUTOINCREMENT,
                        name TEXT UNIQUE NOT NULL,
                        intro TEXT DEFAULT '',
                        days TEXT DEFAULT '',
                        hours TEXT DEFAULT '',
                        duration TEXT DEFAULT '',
                        time TEXT DEFAULT '',
                        created_at TEXT
                    )
                    """
                )
                conn.execute(
                    """
                    CREATE TABLE IF NOT EXISTS signups (
                        id INTEGER PRIMARY KEY AUTOINCREMENT,
                        activity TEXT NOT NULL,
                        qq TEXT NOT NULL,
                        group_id TEXT DEFAULT '',
                        nickname TEXT DEFAULT '',
                        signed_at TEXT NOT NULL,
                        greeted INTEGER DEFAULT 0,
                        notified INTEGER DEFAULT 0,
                        notified_at TEXT DEFAULT '',
                        notify_ok INTEGER DEFAULT -1,
                        UNIQUE(activity, qq)
                    )
                    """
                )
                conn.execute("CREATE INDEX IF NOT EXISTS idx_act ON signups(activity, notify_ok)")
                # 官方线 openid ↔ 普通线 QQ 号的对应表（自动建立，用户无感）
                conn.execute(
                    """
                    CREATE TABLE IF NOT EXISTS identity (
                        openid TEXT PRIMARY KEY,
                        qq TEXT DEFAULT '',
                        group_openid TEXT DEFAULT '',
                        updated_at TEXT DEFAULT ''
                    )
                    """
                )
                conn.execute(
                    """
                    CREATE TABLE IF NOT EXISTS group_map (
                        group_openid TEXT PRIMARY KEY,
                        qq_gid TEXT DEFAULT '',
                        updated_at TEXT DEFAULT ''
                    )
                    """
                )
                conn.commit()
                self._ensure_columns(conn)
            self._migrate_legacy()
        except Exception as e:
            logger.error(f"{TAG} 初始化数据库失败: {e}")

    @staticmethod
    def _ensure_columns(conn):
        """老库补列：intro/days/hours，并把旧的 duration/time 搬过来"""
        cols = [r["name"] for r in conn.execute("PRAGMA table_info(activities)").fetchall()]
        for col in ("intro", "days", "hours", "location"):
            if col not in cols:
                try:
                    conn.execute(f"ALTER TABLE activities ADD COLUMN {col} TEXT DEFAULT ''")
                except Exception:
                    pass
        if "capacity" not in cols:
            try:
                conn.execute("ALTER TABLE activities ADD COLUMN capacity INTEGER DEFAULT 0")
            except Exception:
                pass
        if "duration" in cols or "time" in cols:
            try:
                conn.execute("UPDATE activities SET hours = duration WHERE (hours IS NULL OR hours = '') AND duration != ''")
                conn.execute("UPDATE activities SET intro = time WHERE (intro IS NULL OR intro = '') AND time != ''")
            except Exception:
                pass
        conn.commit()

    def _migrate_legacy(self):
        """把旧版单活动的配置迁移成第一个志愿"""
        name = str(self._cfg("activity_name", "") or "").strip()
        if not name or self._activities():
            return
        self._upsert_activity(name, days=str(self._cfg("activity_duration", "") or ""))
        logger.info(f"{TAG} 已把旧配置迁移为志愿「{name}」")

    # ---------------- 活动 ----------------

    def _activities(self) -> list:
        try:
            with self._conn() as conn:
                return [dict(r) for r in conn.execute("SELECT * FROM activities ORDER BY id ASC").fetchall()]
        except Exception as e:
            logger.error(f"{TAG} 读取志愿列表失败: {e}")
            return []

    def _find_activity_by_id(self, aid):
        """按 activities.id 找志愿（按钮里带的是这个，删了别的也不会串号）"""
        if not aid:
            return None
        try:
            target = int(str(aid).strip())
        except (TypeError, ValueError):
            return None
        for a in self._activities():
            if int(a.get("id") or 0) == target:
                return a
        return None

    def _find_activity_exact(self, key):
        """只按「精确名称」或「编号」找，不做模糊匹配。

        通知正文里第一个词经常碰巧撞上志愿名（比如志愿叫「测试」，
        正文是「/志愿通知 测试」），模糊匹配会把正文吃掉。
        """
        key = (key or "").strip()
        if not key:
            return None
        acts = self._activities()
        if key.isdigit():
            idx = int(key)
            return acts[idx - 1] if 1 <= idx <= len(acts) else None
        for a in acts:
            if a["name"] == key:
                return a
        return None

    def _find_activity(self, key):
        acts = self._activities()
        if not acts:
            return None
        key = (key or "").strip()
        if not key:
            return None
        if key.isdigit():
            idx = int(key)
            return acts[idx - 1] if 1 <= idx <= len(acts) else None
        for a in acts:
            if a["name"] == key:
                return a
        hits = [a for a in acts if key in a["name"] or a["name"] in key]
        return hits[0] if len(hits) == 1 else None

    def _upsert_activity(self, name, days="", location="", capacity=0, note=""):
        try:
            with self._conn() as conn:
                conn.execute(
                    "INSERT INTO activities (name, days, location, capacity, intro, created_at)"
                    " VALUES (?, ?, ?, ?, ?, ?)"
                    " ON CONFLICT(name) DO UPDATE SET days = excluded.days,"
                    " location = excluded.location, capacity = excluded.capacity,"
                    " intro = excluded.intro",
                    (
                        name,
                        str(days or ""),
                        str(location or ""),
                        int(capacity or 0),
                        str(note or ""),
                        datetime.now().strftime("%Y-%m-%d %H:%M:%S"),
                    ),
                )
                conn.commit()
            return True
        except Exception as e:
            logger.error(f"{TAG} 保存志愿失败: {e}")
            return False

    def _delete_activity(self, name) -> int:
        try:
            with self._conn() as conn:
                n = conn.execute("DELETE FROM signups WHERE activity = ?", (name,)).rowcount
                conn.execute("DELETE FROM activities WHERE name = ?", (name,))
                conn.commit()
                return n
        except Exception as e:
            logger.error(f"{TAG} 删除志愿失败: {e}")
            return 0

    def _activity_no(self, name) -> int:
        for i, a in enumerate(self._activities(), 1):
            if a["name"] == name:
                return i
        return 0

    def _act_lines(self, a, idx=None) -> list:
        """把一个志愿写成「标签：值」，一行一个字段，谁看都一眼明白。

        不再用「·」串成一坨：`（12/06-12/07 共 2 天 · 123 · 限2人）`
        这种写法分不清哪个是地点、哪个是人数。
        """
        head = f"【{idx}】{a['name']}" if idx else f"【{a['name']}】"
        out = [head]
        days = str(a.get("days") or "").strip()
        out.append(f"　　日期：{days}" if days else "　　日期：未填")
        loc = str(a.get("location") or "").strip()
        out.append(f"　　地点：{loc}" if loc else "　　地点：未填")
        cap = int(a.get("capacity") or 0)
        joined = self._count(a["name"])
        if cap:
            left = cap - joined
            tail = f"已报 {joined} 人，还剩 {left} 个名额" if left > 0 else f"已报 {joined} 人，名额已满"
            out.append(f"　　人数：限 {cap} 人（{tail}）")
        else:
            out.append(f"　　人数：不限（已报 {joined} 人）")
        note = str(a.get("intro") or "").strip()
        if note:
            out.append(f"　　备注：{note}")
        return out

    @staticmethod
    def _act_detail(a) -> str:
        bits = []
        days = str(a.get("days") or "").strip()
        loc = str(a.get("location") or "").strip()
        cap = int(a.get("capacity") or 0)
        if days:
            # 新写法存的已经是「12/05-12/07（共 3 天）」，别再补「天」，也别套括号
            d = days if ("/" in days or "天" in days) else f"{days}天"
            bits.append(d.replace("（", " ").replace("）", " ").strip())
        if loc:
            bits.append(loc)
        if cap:
            bits.append(f"限{cap}人")
        return "（" + "，".join(bits) + "）" if bits else ""

    @staticmethod
    def _parse_add_args(tail: str):
        """老写法：名称 天数 地点 [人数]（人数可省=不限；地点可带空格）

        新写法请走 _parse_add_template（键值 + 括号），这个只做兼容。
        """
        tail = (tail or "").strip()
        if not tail:
            return None
        if "|" in tail or "｜" in tail:
            parts = [p.strip() for p in re.split(r"[|｜]", tail)]
        else:
            parts = tail.split()
        parts = [p for p in parts if p]
        if len(parts) < 3:
            return None
        name, days = parts[0], parts[1]
        rest = parts[2:]
        cap = ""
        if len(rest) >= 2:
            m = re.fullmatch(r"(?:限)?(\d+)\s*人?", rest[-1])
            if m:
                cap = m.group(1)
                rest = rest[:-1]
        location = " ".join(rest).strip()
        return name, days, location, cap

    # ---------------- 日期 ----------------

    @staticmethod
    def _parse_dates(spec: str) -> list:
        """把「12/05-12/07」「12/05,12/07」「2026-12-05」「5号 到 7号」解析成日期列表。

        没写年份就用今年；如果算出来的日期已经过去一个月以上，认为是明年
        （十二月建一月的活动很正常）。返回 [] 表示认不出来。
        """
        from datetime import date, timedelta

        s = str(spec or "")
        for ch in ("－", "—", "~", "～", "至", "到"):
            s = s.replace(ch, "-")
        # 中文月日 → 数字：12月5日 → 12/5
        s = re.sub(r"(\d{1,2})\s*月\s*(\d{1,2})\s*[日号]?", r"\1/\2", s)
        s = re.sub(r"(\d{1,2})\s*[日号]", r"\1", s)
        s = s.replace("，", ",").replace("、", ",")
        s = re.sub(r"\s+", "", s)

        today = date.today()
        year = today.year

        def one(tok: str):
            """单个日期 → date"""
            tok = tok.strip()
            if not tok:
                return None
            m = re.fullmatch(r"(\d{4})[-/.](\d{1,2})[-/.](\d{1,2})", tok)
            if m:
                y, mo, d = (int(x) for x in m.groups())
                try:
                    return date(y, mo, d)
                except ValueError:
                    return None
            m = re.fullmatch(r"(\d{1,2})[-/.](\d{1,2})", tok)
            if m:
                mo, d = int(m.group(1)), int(m.group(2))
                try:
                    dt = date(year, mo, d)
                except ValueError:
                    return None
                # 已经过去一个月以上 → 当作明年
                if (today - dt).days > 31:
                    try:
                        dt = date(year + 1, mo, d)
                    except ValueError:
                        return None
                return dt
            m = re.fullmatch(r"(\d{1,2})", tok)
            if m:  # 只写「5」= 本月 5 号
                d = int(m.group(1))
                try:
                    dt = date(today.year, today.month, d)
                except ValueError:
                    return None
                if dt < today - timedelta(days=1):
                    nxt = today.month + 1
                    y, mo = (today.year + 1, 1) if nxt > 12 else (today.year, nxt)
                    try:
                        dt = date(y, mo, d)
                    except ValueError:
                        return None
                return dt
            return None

        out: list = []
        for chunk in [c for c in s.split(",") if c.strip()]:
            # 完整日期（2027-01-03）先直接认，别当区间拆
            if re.fullmatch(r"\d{4}[-/.]\d{1,2}[-/.]\d{1,2}", chunk):
                d1 = one(chunk)
                if d1:
                    out.append(d1)
                continue
            if "-" in chunk.lstrip("-"):
                a, _, b = chunk.partition("-")
                d1, d2 = one(a), one(b)
                if not d1 or not d2:
                    continue
                if d2 < d1:  # 12/30-1/2 这种跨月
                    d2 = d2.replace(year=d2.year + 1)
                cur = d1
                while cur <= d2 and len(out) < 60:
                    out.append(cur)
                    cur += timedelta(days=1)
            else:
                d1 = one(chunk)
                if d1:
                    out.append(d1)
        # 去重排序
        return sorted(set(out))

    @staticmethod
    def _fmt_dates(days: list) -> str:
        """[date,...] → 「12/05-12/07（共 3 天）」或「12/05、12/07（共 2 天）」"""
        if not days:
            return ""
        from datetime import timedelta

        head = f"{days[0].month:02d}/{days[0].day:02d}"
        if len(days) > 1:
            tail = f"{days[-1].month:02d}/{days[-1].day:02d}"
            span = (days[-1] - days[0]).days + 1
            if span == len(days):
                return f"{head}-{tail}（共 {len(days)} 天）"
            mid = "、".join(f"{d.month:02d}/{d.day:02d}" for d in days)
            return f"{mid}（共 {len(days)} 天）"
        return f"{head}（共 1 天）"

    # ---------------- 模板解析 ----------------

    # 模板里认的标签 → 内部字段。同一个字段可对应多种写法（前后顺序随便）
    TEMPLATE_KEYS = {
        "name": ("志愿名称", "名称", "活动名称"),
        "dates": ("志愿日期", "日期", "活动日期", "时间"),
        "location": ("志愿地点", "地点", "活动地点"),
        "capacity": ("需要人数", "人数", "招人数", "上限"),
        "note": ("备注", "备注信息", "说明"),
    }

    @classmethod
    def _template_field(cls, text: str) -> dict:
        """从模板文本里读「标签（内容）」，返回 {字段: 内容}。

        规则：
        - 只读括号里的内容，括号外的字全部忽略
        - 全角半角括号、【】、[] 都认
        - 同一行可能有多个标签，也可能一个标签跨到下一行
        - 顺序随意，缺哪个字段就不返回那个 key
        """
        out: dict = {}
        if not text:
            return out
        # 标签 → 统一成一行一个「标签（」
        for field, aliases in cls.TEMPLATE_KEYS.items():
            for alias in aliases:
                pat = re.compile(
                    re.escape(alias) + r"\s*[:：]?\s*[（(【\[]\s*([^）)】\]]*?)\s*[）)】\]]",
                    re.S,
                )
                m = pat.search(text)
                if m:
                    val = (m.group(1) or "").strip()
                    if val:
                        out[field] = val
                    break
        return out

    def _parse_add_template(self, raw: str):
        """解析创建志愿的模板。返回 (字段dict, 错误提示) ；错误提示为空串表示成功。"""
        f = self._template_field(raw or "")
        if not f:
            return None, "我没读到任何内容。括号里要填东西，例如「志愿名称（校园迎新）」。"
        missing = [k for k in ("name", "dates", "location") if not f.get(k)]
        if missing:
            label = {"name": "志愿名称", "dates": "志愿日期", "location": "志愿地点"}
            return None, "还差：" + "、".join(label[k] for k in missing) + "。把模板里这几项的括号填上再发。"
        days = self._parse_dates(f["dates"])
        if not days:
            return None, (
                f"日期「{f['dates']}」没看懂。写成 12/05-12/07（连续几天）"
                "或 12/05,12/07（只挑几天）。"
            )
        cap_raw = (f.get("capacity") or "").strip()
        cap = 0
        if cap_raw and cap_raw not in ("不限", "无", "没有", "0"):
            m = re.search(r"\d+", cap_raw)
            cap = int(m.group()) if m else 0
        return {
            "name": f["name"].strip()[:40],
            "days": days,
            "location": f["location"].strip()[:60],
            "capacity": cap,
            "note": (f.get("note") or "").strip(),
        }, ""

    def _add_preview_text(self, d: dict) -> str:
        lines = [
            "======= 请核对 ======= ",
            f"名称　　{d['name']}",
            f"日期　　{self._fmt_dates(d['days'])}",
            f"　　　　" + "、".join(f"{x.month}/{x.day} 周{'一二三四五六日'[x.weekday()]}" for x in d["days"]),
            f"地点　　{d['location']}",
            f"人数　　" + (f"每场 {d['capacity']} 人" if d["capacity"] else "不限"),
        ]
        if d["note"]:
            lines.append(f"备注　　{d['note']}")
        lines.append("")
        lines.append("回「确认」创建；要改就直接改上面哪一行，把整条再发一次。")
        return "\n".join(lines)

    # ---------------- 报名记录 ----------------

    def _add_signup(self, activity, qq, gid, nick) -> bool:
        try:
            with self._conn() as conn:
                cur = conn.execute(
                    "INSERT OR IGNORE INTO signups (activity, qq, group_id, nickname, signed_at)"
                    " VALUES (?, ?, ?, ?, ?)",
                    (activity, qq, gid, nick, datetime.now().strftime("%Y-%m-%d %H:%M:%S")),
                )
                conn.commit()
                return cur.rowcount > 0
        except Exception as e:
            logger.error(f"{TAG} 写入报名失败: {e}")
            return False

    def _count(self, activity) -> int:
        try:
            with self._conn() as conn:
                row = conn.execute("SELECT COUNT(*) AS c FROM signups WHERE activity = ?", (activity,)).fetchone()
                return int(row["c"]) if row else 0
        except Exception as e:
            logger.error(f"{TAG} 统计人数失败: {e}")
            return 0

    def _rows(self, activity, only_pending=False) -> list:
        try:
            with self._conn() as conn:
                sql = "SELECT * FROM signups WHERE activity = ?"
                if only_pending:
                    sql += " AND notify_ok != 1"
                sql += " ORDER BY id ASC"
                return [dict(r) for r in conn.execute(sql, (activity,)).fetchall()]
        except Exception as e:
            logger.error(f"{TAG} 读取名单失败: {e}")
            return []

    def _rows_all(self, activities=None) -> list:
        try:
            with self._conn() as conn:
                if activities:
                    marks = ",".join("?" for _ in activities)
                    sql = f"SELECT * FROM signups WHERE activity IN ({marks}) ORDER BY id ASC"
                    return [dict(r) for r in conn.execute(sql, tuple(activities)).fetchall()]
                return [dict(r) for r in conn.execute("SELECT * FROM signups ORDER BY id ASC").fetchall()]
        except Exception as e:
            logger.error(f"{TAG} 读取名单失败: {e}")
            return []

    def _mark_notified(self, row_ids, ok: bool):
        if not row_ids:
            return
        try:
            with self._conn() as conn:
                marks = ",".join("?" for _ in row_ids)
                conn.execute(
                    f"UPDATE signups SET notified = 1, notify_ok = ?, notified_at = ? WHERE id IN ({marks})",
                    (1 if ok else 0, datetime.now().strftime("%Y-%m-%d %H:%M:%S"), *row_ids),
                )
                conn.commit()
        except Exception as e:
            logger.error(f"{TAG} 更新通知状态失败: {e}")

    def _mark_greeted(self, qq) -> bool:
        try:
            with self._conn() as conn:
                cur = conn.execute("UPDATE signups SET greeted = 1 WHERE qq = ? AND greeted = 0", (qq,))
                conn.commit()
                return cur.rowcount > 0
        except Exception as e:
            logger.error(f"{TAG} 更新私信状态失败: {e}")
            return False

    def _delete_signup(self, activity, qq) -> bool:
        try:
            with self._conn() as conn:
                cur = conn.execute("DELETE FROM signups WHERE activity = ? AND qq = ?", (activity, qq))
                conn.commit()
                return cur.rowcount > 0
        except Exception as e:
            logger.error(f"{TAG} 删除报名失败: {e}")
            return False

    def _delete_row(self, row_id) -> bool:
        try:
            with self._conn() as conn:
                cur = conn.execute("DELETE FROM signups WHERE id = ?", (row_id,))
                conn.commit()
                return cur.rowcount > 0
        except Exception as e:
            logger.error(f"{TAG} 删除报名失败: {e}")
            return False

    def _clear(self, activity) -> int:
        try:
            with self._conn() as conn:
                cur = conn.execute("DELETE FROM signups WHERE activity = ?", (activity,))
                conn.commit()
                return cur.rowcount
        except Exception as e:
            logger.error(f"{TAG} 清空名单失败: {e}")
            return 0

    # ---------------- 发送 ----------------

    @staticmethod
    def _seg_to_onebot(seg):
        if isinstance(seg, Plain):
            return {"type": "text", "data": {"text": seg.text}}
        if isinstance(seg, AtAll):
            return {"type": "at", "data": {"qq": "all"}}
        if isinstance(seg, At):
            return {"type": "at", "data": {"qq": str(getattr(seg, "qq", ""))}}
        if isinstance(seg, Image):
            file = getattr(seg, "file", "") or ""
            # 已经是 base64 → 直接用；file:// 或裸路径 → 立刻读成 base64（临时文件会被清）
            if file.startswith("base64://"):
                return {"type": "image", "data": {"file": file}}
            path = ""
            if file.startswith("file://"):
                path = unquote(urlparse(file).path)
            elif file and "://" not in file:
                path = file
            if path:
                try:
                    if os.path.isfile(path):
                        with open(path, "rb") as f:
                            file = "base64://" + base64.b64encode(f.read()).decode()
                    else:
                        return None  # 文件没了，别发一个坏路径出去
                except OSError:
                    return None
            if not file:
                return None
            return {"type": "image", "data": {"file": file}}
        return None

    async def _send_to(self, client, platform_id, qq, gid, chain) -> str:
        """私信：先普通私信（好友），再群临时会话；返回通道名，失败返回空串

        实测（SnowLuma）：普通私信要给好友才发得出去；
        群临时会话只在对方曾与机器人建立过临时会话时存在（否则 retcode=100 no such temp session）。
        所以两条都试，并用 retcode 判定，别再依赖 send_message 的返回值。
        """
        segs = [s for s in (self._seg_to_onebot(c) for c in chain) if s]
        if client is None or not segs:
            logger.warning(f"{TAG} 无法发送给 {qq}：client={client is not None} segs={len(segs)}")
            return ""
        # 1) 群临时会话（没加好友也收得到）—— 与「卡密分发」顺序一致
        if gid and str(gid).isdigit():
            try:
                res = await asyncio.wait_for(
                    client.call_action("send_private_msg", user_id=int(qq), group_id=int(gid), message=segs), 20
                )
                if self._res_ok(res):
                    return "临时会话"
                logger.info(f"{TAG} {qq} 群临时会话未成功: {str(res)[:150]}")
            except Exception as e:
                logger.info(f"{TAG} {qq} 群临时会话异常: {str(e)[:150]}")
        # 2) 普通私信（好友）
        try:
            res = await asyncio.wait_for(
                client.call_action("send_private_msg", user_id=int(qq), message=segs), 20
            )
            if self._res_ok(res):
                return "私信"
            logger.info(f"{TAG} {qq} 普通私信未成功: {str(res)[:150]}")
        except Exception as e:
            logger.info(f"{TAG} {qq} 普通私信异常: {str(e)[:150]}")
        # 3) 兜底：走 AstrBot 会话通道
        try:
            if await self.context.send_message(
                f"{platform_id}:FriendMessage:{qq}", MessageChain(chain=list(chain))
            ):
                return "会话通道"
        except Exception as e:
            logger.info(f"{TAG} {qq} 会话通道异常: {str(e)[:150]}")
        return ""

    async def _send_group(self, platform_id, gid, chain, at_all=False) -> bool:
        """发群消息；带 @全体 失败时自动降级为不带 @ 重发"""
        if at_all:
            full = [AtAll()] + list(chain)
            try:
                if await self.context.send_message(
                    f"{platform_id}:GroupMessage:{gid}", MessageChain(chain=list(full))
                ):
                    return True
                logger.warning(f"{TAG} 群 {gid} 带@全体发送未成功，降级重发")
            except Exception as e:
                logger.warning(f"{TAG} 群 {gid} 带@全体发送异常，降级重发: {str(e)[:200]}")
        try:
            return bool(
                await self.context.send_message(
                    f"{platform_id}:GroupMessage:{gid}", MessageChain(chain=list(chain))
                )
            )
        except Exception as e:
            logger.error(f"{TAG} 发群消息失败({gid}): {str(e)[:200]}")
            return False

    # ---------------- 文案 ----------------

    def _menu_text(self, is_admin: bool) -> str:
        acts = self._activities()
        if acts:
            head = f"======= 志愿者报名 =======\n当前有 {len(acts)} 个志愿可报名\n"
            for i, a in enumerate(acts, 1):
                head += "\n".join(self._act_lines(a, i)) + "\n\n"
        else:
            head = "======= 志愿者报名 =======\n现在还没有可报名的志愿\n"
        body = (
            "\n成员指令：\n"
            "/志愿加入　　　　看可报名的志愿（带编号）\n"
            "/志愿1　　　　　 报名第 1 个（也可以 /志愿 志愿名称）\n"
            "/志愿退出 [编号]　退出报名（只有一个志愿时不用写编号）\n"
            "/志愿列表　　　　看所有志愿和人数\n"
            "/志愿菜单　　　　看这份菜单\n"
        )
        if not is_admin:
            return head + body
        return head + body + (
            "\n管理员指令：\n"
            "/添加志愿　　　　　　　　发这个拿模板，填好发回来核对，回「确认」建\n"
            "/志愿名单 [编号]　　　　　默认第 1 个\n"
            "/志愿导出 [编号]　　　　　导 CSV\n"
            "/志愿通知　　　　　　　　 开 5 分钟收集：之后发的文字、图片都自动转发\n"
            "/志愿通知 文字　　　　　　立刻发一条（群里、私信都能用）\n"
            "/志愿通知 [编号] 文字　　 只发给某个志愿的报名者\n"
            "/志愿通知图　　　　　　　 只发图片（引用一张图，或用后台上传的图）\n"
            "/志愿删除 编号 QQ号　　　 删某个人的报名（也可以写 @某人）\n"
            "/志愿删除 编号　　　　　　删掉整个志愿（会再问一次确认）\n"
            "/志愿清空 [编号] 确认　　 只清报名、志愿还在\n"
            "/志愿授权　/志愿关闭　　　本群能不能报名\n"
            "\n发图/多条，两种方式：\n"
            "　1) /志愿通知（不带内容）开窗口，之后 5 分钟内发什么都自动转发（推荐）\n"
            "　2) 引用一张图，接着发 /志愿通知 文字 —— 只发这一条"
        )

    def _list_text(self) -> str:
        acts = self._activities()
        if not acts:
            return str(self._cfg("closed_text", DEFAULT_CLOSED))
        lines = ["======= 可报名的志愿 =======", ""]
        for i, a in enumerate(acts, 1):
            lines.extend(self._act_lines(a, i))
            lines.append("")
        lines.append("报名方式：点机器人的按钮，或发 /志愿编号")
        return "\n".join(lines)

    def _publish_text(self) -> str:
        acts = self._activities()
        if not acts:
            return ""
        lines = ["📢 志愿活动报名", ""]
        for i, a in enumerate(acts, 1):
            lines.extend(self._act_lines(a, i))
            lines.append("")
        lines.append("报名方式：点下面的按钮，或发 /志愿编号")
        return "\n".join(lines).rstrip()

    def _fmt_member(self, r) -> str:
        """统一成「群昵称(QQ号)」，昵称缺失时先查缓存，再不行只显示 QQ 号。"""
        qq = str(r["qq"] or "").strip()
        nick = str(r["nickname"] or "").strip()
        if not nick:
            nick = self._nick_of(qq)
            if nick and nick != qq:
                # 补进报名记录，下次列表就不用再查缓存
                try:
                    with self._conn() as conn:
                        conn.execute("UPDATE signups SET nickname = ? WHERE qq = ? AND (nickname IS NULL OR nickname = '')", (nick, qq))
                        conn.commit()
                except Exception:
                    pass
            else:
                nick = ""
        return f"{nick}({qq})" if nick else qq

    def _name_list_text(self, act, rows) -> str:
        if not rows:
            return "\n".join(self._act_lines(act)) + "\n\n还没有人报名。"
        lines = self._act_lines(act)
        lines.append(f"　　报名：共 {len(rows)} 人")
        lines.append("")
        for i, r in enumerate(rows, 1):
            lines.append(f"{i}. {self._fmt_member(r)}")
        return "\n".join(lines)

    # ---------------- 报名 ----------------

    async def _do_signup(self, event, act) -> str:
        qq = str(event.get_sender_id())
        gid = str(event.get_group_id() or "")
        nick = self._nickname(event)
        rows = self._rows(act["name"])
        if any(r["qq"] == qq for r in rows):
            return str(self._cfg("already_text", DEFAULT_ALREADY))
        cap = int(act.get("capacity") or 0)
        if cap and len(rows) >= cap:
            return f"「{act['name']}」名额已经满了（{cap} 人），这次没报上。"
        if not self._add_signup(act["name"], qq, gid, nick):
            return str(self._cfg("already_text", DEFAULT_ALREADY))
        logger.info(f"{TAG} 新报名：{nick}({qq}) 群 {gid} 志愿「{act['name']}」")
        return (
            str(self._cfg("ok_text", DEFAULT_OK))
            .replace("{nickname}", nick)
            .replace("{activity}", act["name"])
            .replace("{bot_qq}", str(event.get_self_id() or ""))
            .replace("{joined}", str(self._count(act["name"])))
            .replace("{days}", str(act.get("days") or ""))
            .replace("{location}", str(act.get("location") or ""))
            .replace("{capacity}", str(cap) if cap else "不限")
        )

    def _withdraw(self, qq, key) -> str:
        acts = self._activities()
        if not acts:
            return "现在还没有志愿。"
        if key:
            act = self._find_activity(key)
            if act is None:
                return f"没找到「{key}」。编号或名称要对得上，可以发 /志愿列表 看一下。"
            if self._delete_signup(act["name"], qq):
                return f"已退出「{act['name']}」。想重新报名发 /志愿{self._activity_no(act['name'])}"
            return f"你没有报名「{act['name']}」。"
        mine = [a for a in acts if qq in [r["qq"] for r in self._rows(a["name"])]]
        if not mine:
            return "你没有报名任何志愿。"
        if len(mine) > 1:
            names = "、".join(f"{self._activity_no(a['name'])}.{a['name']}" for a in mine)
            return f"你报了多个志愿：{names}\n退出哪个请发 /志愿退出 编号"
        act = mine[0]
        self._delete_signup(act["name"], qq)
        return f"已退出「{act['name']}」。想重新报名发 /志愿{self._activity_no(act['name'])}"

    # ---------------- 通知 ----------------

    def _notify_targets(self, activities=None, force=False) -> list:
        rows = self._rows_all(activities)
        merged = {}
        for r in rows:
            e = merged.setdefault(
                r["qq"],
                {"qq": r["qq"], "nickname": r["nickname"], "group_id": r["group_id"], "ids": [], "all_ok": True},
            )
            e["ids"].append(r["id"])
            if r["notify_ok"] != 1:
                e["all_ok"] = False
            if not e["group_id"]:
                e["group_id"] = r["group_id"]
        out = list(merged.values())
        if not force and bool(self._cfg("notify_skip_done", True)):
            out = [e for e in out if not e["all_ok"]]
        return out

    def _notify_window_get(self, chat_key, uid):
        """取未过期的通知收集窗口；过期自动清掉。返回 dict 或 None"""
        it = self._pending_notify.get((chat_key, uid))
        if not it:
            return None
        if time.time() - it["ts"] > NOTIFY_WINDOW_SEC:
            self._pending_notify.pop((chat_key, uid), None)
            return None
        return it

    def _notify_window_start(self, chat_key, uid, scope):
        it = {"ts": time.time(), "scope": scope, "count": 0}
        self._pending_notify[(chat_key, uid)] = it
        return it

    def _notify_window_stop(self, chat_key, uid):
        return self._pending_notify.pop((chat_key, uid), None)

    def _notify_window_text(self, win, scope_text) -> str:
        return (
            f"好，接下来 {NOTIFY_WINDOW_SEC // 60} 分钟内，你在这里发的文字、图片都会自动转发给「{scope_text}」的报名者。\n"
            "一条一条发都行，不用加斜杠、不用 @机器人。\n"
            f"发完了再发一次 /志愿通知 结束，或者等 {NOTIFY_WINDOW_SEC // 60} 分钟自动结束。"
        )

    def _notify_window_end_text(self, win) -> str:
        return (
            f"已经结束了，这条通知共转发 {int(win.get('count') or 0)} 条。\n"
            "要再发一批就重新发 /志愿通知。"
        )

    async def _notify_cmd(self, event, tail, action, chat_key, uid, in_group: bool):
        """群聊 / 私聊共用：/志愿通知 [编号] [内容]

        - 不带内容 → 开启 5 分钟收集窗口（之后发的每条都自动转发，图文都行）
        - 带内容 → 立即发一条
        两边行为完全一致，避免群和私聊各一套。
        """
        acts = self._activities()
        if not acts:
            event.stop_event()
            yield event.plain_result("还没有志愿，先 /添加志愿 建一个")
            return

        tail = (tail or "").strip()

        # ① 只打 /志愿通知 → 开窗口；已经在窗口里 → 结束
        if not tail and action == "通知":
            old = self._notify_window_get(chat_key, uid)
            if old:
                self._notify_window_stop(chat_key, uid)
                event.stop_event()
                yield event.plain_result(self._notify_window_end_text(old))
                return
            self._notify_window_start(chat_key, uid, None)
            scope_text = acts[0]["name"] if len(acts) == 1 else "全部志愿"
            event.stop_event()
            yield event.plain_result(self._notify_window_text(None, scope_text))
            return

        # ② 带内容 → 立即发一条
        target_act, text = None, tail
        parts1 = tail.split(None, 1)
        first = parts1[0] if parts1 else ""
        rest_text = parts1[1].strip() if len(parts1) > 1 else ""
        # 只有「第一个词精确等于志愿名/编号」且后面还有正文时，才算指定志愿
        if first:
            cand = self._find_activity_exact(first) if rest_text else None
            if cand is not None:
                target_act, text = cand, rest_text
            elif first.isdigit():
                event.stop_event()
                yield event.plain_result(f"没有第 {first} 个志愿，现在一共 {len(acts)} 个。")
                return

        scope = [target_act["name"]] if target_act else None
        scope_text = target_act["name"] if target_act else "全部志愿"

        # 图片：本条消息的图 > 引用消息里的图 > 后台上传的图
        try:
            _, _img_seg = self._collect_content(event)
        except Exception:
            _img_seg = None
        image_seg = self._image_from_seg(_img_seg) if _img_seg is not None else None
        # 显式发文字指令时不要把后台配图带上（只有「通知图」才带）
        if image_seg is None and action == "通知图":
            image_seg = self._load_image_from_config()
        if action == "通知图" and not text:
            text = ""

        if not text and image_seg is None:
            event.stop_event()
            yield event.plain_result(
                "没有内容可发。\n"
                "　单发一条：/志愿通知 内容\n"
                "　带图：把图和 /志愿通知 内容 一起发，或引用一张图再发指令\n"
                "　连续发多条：/志愿通知（不带内容），之后 5 分钟内发什么都自动转发"
            )
            return

        self._spawn(
            self._notify_task(
                event.unified_msg_origin,
                self._client(event, self.context),
                event.get_platform_id(),
                self._notify_targets(scope),
                text,
                image_seg,
                scope_text,
            )
        )
        event.stop_event()
        return

    async def _notify_window_message(self, event, chat_key, uid, scope, scope_text) -> bool:
        """收集窗口内收到一条消息：转发出去并返回 True"""
        text, img_seg = self._collect_content(event)
        text = str(text or "").strip()
        image_seg = self._image_from_seg(img_seg) if img_seg is not None else None
        if not text and image_seg is None:
            return False
        win = self._notify_window_get(chat_key, uid)
        if not win:
            return False
        win["count"] = int(win.get("count") or 0) + 1
        logger.info(f"{TAG} 通知窗口内第 {win['count']} 条 → 转发（{uid}）")
        self._spawn(
            self._notify_task(
                event.unified_msg_origin,
                self._client(event, self.context),
                event.get_platform_id(),
                self._notify_targets(scope, force=True),
                text,
                image_seg,
                scope_text,
                quiet=True,
            )
        )
        return True

    async def _notify_all(self, umo, client, platform_id, targets, text, image_seg, scope_text, quiet=False):
        if not targets:
            if quiet:
                return
            total = len(self._rows_all())
            why = (
                "名单是空的（还没有人报名）"
                if total == 0
                else "这些人上次都已经通知成功了（配置里开着「跳过已通知成功的人」）"
            )
            await self._notice(umo, f"没有需要通知的人：{why}。")
            return

        interval = float(self._cfg("notify_interval", 2.0) or 0)
        ok_names, ok_rows, fail_rows = [], [], []
        channels = {}
        at_fail = 0  # 群里 @ 兜底成功了几人（原来没初始化，一进兜底分支就 UnboundLocalError）
        for t in targets:
            body = str(text or "").replace("{nickname}", str(t["nickname"])).replace("{activity}", scope_text)
            chain = []
            if body:
                chain.append(Plain(body))
            if image_seg is not None:
                chain.append(image_seg)
            channel = await self._send_to(client, platform_id, t["qq"], t["group_id"], chain)
            self._mark_notified(t["ids"], bool(channel))
            if channel:
                ok_names.append(f"{t['nickname']}({t['qq']})")
                ok_rows.append(t)
                channels[channel] = channels.get(channel, 0) + 1
            else:
                fail_rows.append(t)
            if interval > 0:
                await asyncio.sleep(interval)

        # 私信发不出去的人：群里补发，这是保底路线（群一定发得出去）
        # 注意：收集窗口(quiet)模式也必须兜底，否则窗口里发的内容永远送不到非好友手里
        if fail_rows and bool(self._cfg("group_at_on_fail", True)):
            by_group = {}
            for t in fail_rows:
                if t["group_id"]:
                    by_group.setdefault(str(t["group_id"]), []).append(t)
            for gid, items in by_group.items():
                # 每 10 个人一条消息：@ 一排在前面，正文只写一次，别把同一段话刷 N 遍
                for i in range(0, len(items), GROUP_HINT):
                    chunk = items[i:i + GROUP_HINT]
                    first = chunk[0]
                    body = str(text or "").replace("{nickname}", str(first["nickname"])).replace("{activity}", scope_text)
                    chain = [At(qq=t["qq"]) for t in chunk]
                    if body:
                        chain.append(Plain(" " + body))
                    if image_seg is not None:
                        chain.append(image_seg)
                    if await self._send_group(platform_id, gid, chain):
                        at_fail += len(chunk)
                    else:
                        logger.warning(f"{TAG} 群内保底补发失败 gid={gid} 人数={len(chunk)}")
                    await asyncio.sleep(1.2)  # 群里连发 @ 也要间隔，别被风控

        if quiet:
            return
        summary = f"通知完成：{len(ok_names)} 人私信收到"
        if fail_rows:
            summary += f"，{len(fail_rows)} 人在群里补发"
            if not at_fail:
                summary += "（补发失败，见日志）"
                summary += "\n失败名单：" + "、".join(f"{t['nickname']}({t['qq']})" for t in fail_rows[:10])
                if len(fail_rows) > 10:
                    summary += f" …等 {len(fail_rows)} 人"
        await self._notice(umo, summary)

    async def _notify_task(self, umo, client, platform_id, targets, text, image_seg, scope_text, quiet=False):
        """后台跑通知；任何异常都留日志并回执，绝不再出现「只回一句就没下文」"""
        try:
            async with self._notify_lock:  # 连发多条时串行，别同时打接口
                await self._notify_all(umo, client, platform_id, targets, text, image_seg, scope_text, quiet=quiet)
        except Exception as e:
            logger.error(f"{TAG} 通知任务失败: {e!r}", exc_info=e)
            await self._notice(
                umo, f"通知发送中断：{type(e).__name__}: {str(e)[:150]}\n（详细原因已写进日志）"
            )

    # ---------------- 图片 / 消息解析 ----------------

    def _official_bot_ids(self) -> set:
        """官方机器人自己的 QQ 号 / openid（各种形态都收进来）"""
        out = set()
        for key in ("official_bot_qq", "official_bot_id"):
            v = str(self._cfg(key, "") or "").strip()
            if v:
                out.add(v)
        try:
            for inst in self.context.platform_manager.platform_insts:
                try:
                    if str(inst.meta().id or "") == "qq_official":
                        sid = str(getattr(inst, "self_id", "") or "")
                        if sid:
                            out.add(sid)
                except Exception:
                    continue
        except Exception:
            pass
        # 想让「@官方机器人」识别更稳，可在配置里填 official_bot_qq
        # （官方机器人显示在群里的那个 QQ 号）；留空则只按已连平台实例判断
        return out

    def _at_official(self, event) -> bool:
        """这条消息是不是 @ 了官方机器人"""
        ids = self._official_bot_ids()
        try:
            for seg in event.get_messages():
                if isinstance(seg, At) and str(getattr(seg, "qq", "")) in ids:
                    return True
        except Exception:
            pass
        # aiocqhttp 会把 @ 渲染进 message_str，兜底按文本认
        s = str(event.message_str or "")
        for i in ids:
            if i and f"({i})" in s:
                return True
        return False

    def _at_me(self, event) -> bool:
        try:
            me = str(event.get_self_id() or "")
            for seg in event.get_messages():
                if isinstance(seg, At) and str(getattr(seg, "qq", "")) == me:
                    return True
        except Exception:
            pass
        return False

    def _collect_content(self, event):
        """收集文字 + 图片（本条消息的图优先，其次引用消息里的图）"""
        texts, image, quoted = [], None, None
        try:
            for seg in event.get_messages():
                if isinstance(seg, Reply):
                    for s in (getattr(seg, "chain", None) or []):
                        if isinstance(s, Image) and quoted is None:
                            quoted = s
                elif isinstance(seg, Plain):
                    t = (seg.text or "").strip()
                    if t:
                        texts.append(t)
                elif isinstance(seg, Image) and image is None:
                    image = seg
        except Exception as e:
            logger.warning(f"{TAG} 解析消息内容失败: {e}")
        return "\n".join(texts).strip(), (image or quoted)

    def _purge_media(self, force: bool = False) -> int:
        """删掉超过 MEDIA_KEEP_DAYS 天的本地通知图。返回删了几个。"""
        if not os.path.isdir(MEDIA_DIR):
            return 0
        cutoff = time.time() - MEDIA_KEEP_DAYS * 86400
        removed = 0
        try:
            for name in os.listdir(MEDIA_DIR):
                path = os.path.join(MEDIA_DIR, name)
                if not os.path.isfile(path):
                    continue
                try:
                    if os.path.getmtime(path) < cutoff:
                        os.remove(path)
                        removed += 1
                except OSError:
                    continue
        except Exception as e:
            logger.warning(f"{TAG} 清理旧图片失败: {e}")
        if removed:
            logger.info(f"{TAG} 清理了 {removed} 张超过 {MEDIA_KEEP_DAYS} 天的通知图")
        return removed

    def _save_media(self, data: bytes, suffix: str = ".jpg") -> str:
        """把图片字节存进自己的 media 目录，返回 base64://（发送用）。

        顺手做两件事：① 定期清理超期图片 ② 单目录超过 200 张就删最老的。
        这样既不会因为 temp 被清理而发不出去，也不会把磁盘吃满。
        """
        os.makedirs(MEDIA_DIR, exist_ok=True)
        # 每次落盘先做一次过期清理（很便宜，目录里最多几百个文件）
        self._purge_media()
        name = f"notify_{datetime.now().strftime('%Y%m%d_%H%M%S_%f')}_{random.randint(1000, 9999)}{suffix}"
        path = os.path.join(MEDIA_DIR, name)
        try:
            with open(path, "wb") as f:
                f.write(data)
        except OSError as e:
            logger.warning(f"{TAG} 保存通知图失败: {e}")
        # 目录里太多就删最老的，避免长期堆积
        try:
            files = [
                os.path.join(MEDIA_DIR, n)
                for n in os.listdir(MEDIA_DIR)
                if os.path.isfile(os.path.join(MEDIA_DIR, n))
            ]
            if len(files) > 200:
                files.sort(key=lambda p: os.path.getmtime(p))
                for old in files[: len(files) - 200]:
                    try:
                        os.remove(old)
                    except OSError:
                        pass
        except Exception:
            pass
        return "base64://" + base64.b64encode(data).decode()

    def _persist_image(self, seg) -> str:
        """收到图就立刻读成字节并存到自己的目录，返回 base64:// 字符串。

        AstrBot 的 /data/temp/media_image_* 会被清理，等发私信时文件就没了
        （实测 ENOENT）。所以在收到消息的当口先把字节存下来，
        存到 DATA_DIR/media/，保留 MEDIA_KEEP_DAYS 天。
        """
        if seg is None:
            return ""
        vals = []
        for attr in ("file", "url", "path"):
            v = getattr(seg, attr, "") or ""
            if v and str(v) not in vals:
                vals.append(str(v))
        for v in vals:
            if v.startswith("base64://"):
                try:
                    data = base64.b64decode(v[len("base64://"):])
                except Exception:
                    return v
                return self._save_media(data)
            if v.startswith("data:") and "base64" in v:
                try:
                    data = base64.b64decode(v.split(",", 1)[1])
                except Exception:
                    return ""
                return self._save_media(data)
        for v in vals:
            path = unquote(urlparse(v).path) if v.startswith("file://") else (v if "://" not in v else "")
            if not path:
                continue
            try:
                if os.path.isfile(path):
                    with open(path, "rb") as f:
                        data = f.read()
                    suffix = os.path.splitext(path)[1] or ".jpg"
                    return self._save_media(data, suffix)
            except OSError:
                continue
        for v in vals:
            if not v.startswith("http"):
                continue
            try:
                import urllib.request

                with urllib.request.urlopen(v, timeout=20) as resp:
                    data = resp.read()
                return self._save_media(data)
            except Exception as e:
                logger.warning(f"{TAG} 下载图片失败: {str(e)[:100]}")
        logger.warning(f"{TAG} 图片取不到内容: {vals[:1]}")
        return ""

    def _image_from_seg(self, seg):
        """把消息里的图片变成 base64 内存图，绝不带出可能失效的本地路径。"""
        if seg is None:
            return None
        b64 = self._persist_image(seg)
        if b64:
            return Image(file=b64)
        return None

    def _load_image_from_config(self):
        files = self._cfg("notify_image", []) or []
        if not isinstance(files, list):
            files = [files]
        for rel in files:
            rel = str(rel or "").strip()
            if not rel:
                continue
            path = os.path.join(DATA_DIR, rel)
            if os.path.isfile(path):
                with open(path, "rb") as f:
                    return Image.fromBytes(f.read())
        return None

    # ---------------- 导出 ----------------

    def _export_csv(self, act, rows) -> str:
        out_dir = os.path.join(DATA_DIR, "exports")
        os.makedirs(out_dir, exist_ok=True)
        safe = re.sub(r"[^\w\u4e00-\u9fa5-]+", "_", act["name"]) or "志愿"
        path = os.path.join(out_dir, f"志愿者名单_{safe}_{datetime.now().strftime('%Y%m%d_%H%M%S')}.csv")
        with open(path, "w", encoding="utf-8-sig", newline="") as f:
            w = csv.writer(f)
            w.writerow(["序号", "QQ号", "群昵称", "群号", "报名时间", "是否私信过", "通知状态"])
            for i, r in enumerate(rows, 1):
                w.writerow(
                    [
                        i,
                        r["qq"],
                        r["nickname"],
                        r["group_id"],
                        r["signed_at"],
                        "是" if r["greeted"] else "否",
                        {0: "未通知", 1: "已通知"}.get(r["notify_ok"], "发送失败"),
                    ]
                )
        return path

    # ---------------- 官方机器人按钮（方案 B：官方只做入口，不处理业务） ----------------

    def _official_buttons_enabled(self) -> bool:
        return bool(self._cfg("official_button_card", True))

    def _official_card_title(self) -> str:
        return str(self._cfg("official_card_title", "志愿者报名") or "志愿者报名")

    def _official_card_body(self) -> str:
        return str(
            self._cfg(
                "official_card_body",
                "点下面的按钮就能操作，不用手动输入指令。\n"
                "加入志愿：报名当前志愿\n"
                "退出志愿：撤掉自己的报名\n"
                "查看志愿：看可报名的志愿和人数",
            )
            or ""
        )

    @staticmethod
    def _official_buttons(is_admin: bool = False) -> list:
        """[按钮id, 标签, 样式, 回调数据]

        action.type = **1（回调）**：点下去只有官方机器人收到事件，自己查库、自己回卡片，
        群里不会出现「用户发了一条 /志愿Xxx」那种假消息。这是和 type=2 的本质区别。
        样式 1=蓝框 0=灰框。
        """
        rows = [
            ("vol_join", "加入志愿", 1, "join"),
            ("vol_quit", "退出志愿", 0, "quit"),
            ("vol_view", "查看志愿", 0, "list"),
        ]
        if is_admin:
            rows += [
                ("vol_add", "创建志愿", 1, "add"),
                ("vol_namelist", "志愿名单", 0, "namelist"),
                ("vol_signup_list", "报名明细", 0, "signup_list"),
                ("vol_notify", "发通知", 0, "notify"),
                ("vol_delete", "删除志愿", 0, "delete"),
            ]
        return rows

    def _official_keyboard(self, is_admin: bool = False, extra: list = None) -> dict:
        # 腾讯要求 keyboard = {"content": {"rows": [...]}}，少包一层 content 会被静默忽略
        # action.permission.type（官方语义，别搞反）：
        #   0 = 指定用户可操作（必须配 specify_user_ids，否则谁点都「无权限」）
        #   1 = 仅管理者可操作（频道角色，群聊里基本没人算管理员）
        #   2 = 所有人可操作  ← 群聊必须用这个
        #   3 = 指定身份组（仅频道）
        # 所以全部按钮都写 2，管理员权限由插件自己判（点错回 ack 4）。
        rows, cur = [], []
        buttons = list(self._official_buttons(is_admin))
        if extra:
            buttons = list(extra)
        for bid, label, style, data in buttons:
            # data 以 / 开头 = 「指令按钮」：点下去客户端把指令塞进输入框，用户补完再发
            if str(data).startswith("/"):
                action = {
                    "type": 2,
                    "permission": {"type": 2},
                    "data": str(data),
                    "enter": True,
                    "unsupport_tips": "当前 QQ 版本不支持按钮，请手动发送 /志愿通知 内容",
                }
            else:
                action = {
                    "type": 1,  # 1 = 回调按钮（官方 bot 自己收到事件，不是替用户发指令）
                    "permission": {"type": 2},
                    "data": data,
                    "unsupport_tips": "当前 QQ 版本不支持按钮，请手动发送 /志愿",
                }
            cur.append(
                {
                    "id": bid,
                    "render_data": {"label": label, "visited_label": label, "style": style},
                    "action": action,
                }
            )
            if len(cur) >= 3:
                rows.append({"buttons": cur})
                cur = []
        if cur:
            rows.append({"buttons": cur})
        return {"content": {"rows": rows}}

    async def _official_send_card(self, event, tail_hint: str = "", is_admin: bool = False) -> bool:
        """发带按钮的卡片：先 markdown+keyboard，失败降级纯文本+keyboard"""
        gid = str(event.get_group_id() or "")
        if not gid:
            return False
        bot = getattr(event, "bot", None)
        api = getattr(bot, "api", None)
        if api is None or not hasattr(api, "post_group_message"):
            logger.warning(f"{TAG} 官方线拿不到 botpy api，按钮发不出去")
            return False

        title, body = self._official_card_title(), self._official_card_body()
        if is_admin:
            body = body + "\n\n（管理员已解锁：创建志愿 / 志愿名单 / 报名明细 / 发通知 / 删除志愿）"
        if tail_hint:
            body = body + "\n" + tail_hint
        keyboard = self._official_keyboard(is_admin)
        msg_id = getattr(getattr(event, "message_obj", None), "message_id", None)
        seq = random.randint(1, 10000)

        attempts = [
            ("markdown", {"msg_type": 2, "markdown": {"content": f"**{title}**\n\n{body}"}}),
            ("text", {"msg_type": 0, "content": f"{title}\n{body}"}),
        ]
        for mode, extra in attempts:
            payload = {"group_openid": gid, "keyboard": keyboard, "msg_seq": seq, **extra}
            if msg_id:
                payload["msg_id"] = msg_id
            try:
                ret = await api.post_group_message(**payload)
                mid = getattr(ret, "id", None) or (ret.get("id") if isinstance(ret, dict) else None)
                logger.info(f"{TAG} 官方按钮卡片已发送 mode={mode} msg_id={mid} gid={gid}")
                return True
            except Exception as e:
                logger.warning(f"{TAG} 官方按钮卡片发送失败 mode={mode}: {type(e).__name__}: {e}")
        logger.error(f"{TAG} 官方按钮卡片全部发送方式失败 gid={gid}")
        return False

    def _official_should_react(self, event) -> bool:
        """必须在群里 @ 官方机器人，且说的是「志愿者 / 报名」这类词才发卡片。

        要求 @ 是因为官方线开了全量消息权限（没 @ 也能收到），
        群里谁随手打一个「报名」都弹卡片会吵人。
        """
        if not self._official_buttons_enabled():
            return False
        ig = {str(x).strip() for x in (self._cfg("official_ignore_ids", []) or []) if str(x).strip()}
        if str(event.get_sender_id() or "") in ig:
            return False
        if not self._at_me(event):
            return False
        norm = self._norm(event.message_str or "")
        return norm in ("志愿者", "报名", "志愿按钮", "按钮", "志愿菜单", "志愿")

    # ---------- 按钮回调（type=1，官方机器人自己执行，群里不留用户的假消息） ----------

    @staticmethod
    def _intent_value(v) -> int:
        if isinstance(v, int):
            return v
        raw = getattr(v, "value", 0)
        return raw if isinstance(raw, int) else 0

    def _ensure_interaction_intent(self, client) -> None:
        """给 botpy client 补上 INTERACTION intent，否则按钮点了事件进不来。

        AstrBot 的 qq_official 适配器只开了 public_messages/direct_message，
        没有 1<<26。改完必须让已连着的 WS 重连，服务端才会按新 intent 推事件。
        """
        if client is None or getattr(client, "_vol_intent_patched", False):
            return
        try:
            import asyncio as _aio

            required = self._intent_value(getattr(client, "intents", 0)) | (1 << 26)
            if self._intent_value(getattr(client, "intents", 0)) != required:
                client.intents = required
            for session in getattr(getattr(client, "_connection", None), "_session_list", None) or []:
                if isinstance(session, dict):
                    session["intent"] = required
            setattr(client, "_vol_intent_patched", True)
            logger.info(f"{TAG} 已给官方 botpy 补上 INTERACTION intent={required}")
            # 已连着的 WS 要重连，新 intent 才生效
            for ws in list(getattr(client, "_active_websockets", None) or []):
                session = getattr(ws, "_session", None)
                if not isinstance(session, dict):
                    continue
                session["intent"] = required
                session["session_id"] = ""
                session["last_seq"] = 0
                close = getattr(ws, "close", None)
                if callable(close):
                    try:
                        _aio.create_task(close())
                    except Exception:
                        pass
        except Exception as e:
            logger.warning(f"{TAG} 注入 INTERACTION intent 失败: {e}")

    def _patch_interaction_handler(self, client) -> None:
        """把 on_interaction_create 挂到 client 上，AstrBot 没给这个钩子。"""
        if client is None or getattr(client, "_vol_interaction_patched", False):
            return
        old = getattr(client, "on_interaction_create", None)

        async def handler(interaction):
            handled = False
            try:
                handled = await self._handle_interaction(interaction)
            except Exception as e:
                logger.error(f"{TAG} 处理按钮回调出错: {e}", exc_info=True)
            if handled:
                return
            if old is not None and callable(old):
                await old(interaction)

        setattr(client, "on_interaction_create", handler)
        setattr(client, "_vol_interaction_patched", True)
        logger.info(f"{TAG} 已挂上按钮回调处理器（INTERACTION_CREATE）")

    def _official_clients(self) -> list:
        """找到所有 qq_official 平台实例上的 botpy client"""
        out = []
        try:
            for inst in self.context.platform_manager.platform_insts:
                try:
                    meta = inst.meta()
                except Exception:
                    continue
                if getattr(meta, "name", "") != "qq_official":
                    continue
                c = getattr(inst, "client", None)
                if c is not None:
                    out.append((getattr(meta, "id", ""), c))
        except Exception as e:
            logger.warning(f"{TAG} 枚举平台实例失败: {e}")
        return out

    async def _ensure_official_hooks(self) -> None:
        """幂等：给官方线补 intent + 挂回调。每次收消息都调一次兜住热重载。"""
        for pid, client in self._official_clients():
            try:
                self._ensure_interaction_intent(client)
                self._patch_interaction_handler(client)
            except Exception as e:
                logger.warning(f"{TAG} 挂官方线钩子失败({pid}): {e}")

    @filter.on_platform_loaded()
    async def on_platform_loaded(self):
        """平台加载完立刻挂上，别等到有人发消息"""
        await self._ensure_official_hooks()
        # 启动时清一次超期图片（保底：就算一直没人发新图，旧图也会按时删掉）
        try:
            self._purge_media()
        except Exception as e:
            logger.warning(f"{TAG} 启动清理图片失败: {e}")
        # 之后每小时查一次，只清超过 MEDIA_KEEP_DAYS 天的
        try:
            if self._media_janitor is None or self._media_janitor.done():
                self._media_janitor = asyncio.create_task(self._media_janitor_loop())
        except Exception:
            pass

    async def _media_janitor_loop(self):
        """每小时清一次超期图片，进程活着就一直跑"""
        while True:
            try:
                await asyncio.sleep(3600)
                self._purge_media()
            except asyncio.CancelledError:
                return
            except Exception as e:
                logger.warning(f"{TAG} 定时清理图片出错: {e}")

    async def _ack_interaction(self, api, interaction_id: str, code: int = 0) -> None:
        """回执；不回的话客户端一直转圈。只对 type=11（消息按钮）必须回。"""
        if not interaction_id:
            return
        try:
            import asyncio as _aio

            await _aio.wait_for(api.on_interaction_result(str(interaction_id), int(code)), 3)
        except Exception as e:
            logger.warning(f"{TAG} 按钮回执失败({interaction_id}): {e}")

    async def _handle_interaction(self, interaction) -> bool:
        """按钮被点击 → 自己执行业务，再回一张新卡片。返回 True 表示已消费。"""
        try:
            itype = int(getattr(interaction, "type", 0) or 0)
        except (TypeError, ValueError):
            itype = 0

        data = getattr(interaction, "data", None)
        resolved = getattr(data, "resolved", None) if data else None
        button_id = str(getattr(resolved, "button_id", "") or "")
        button_data = str(getattr(resolved, "button_data", "") or "")
        # 只认自己的按钮；别人的按钮（含其他插件）原样交回去
        if not (button_id.startswith("vol_") or button_data.startswith("vol_")):
            return False
        if itype and itype not in (11, 12):
            logger.info(f"{TAG} 忽略非消息按钮事件 type={itype}")
            return False
        group_openid = str(getattr(interaction, "group_openid", "") or "")
        openid = str(
            getattr(interaction, "group_member_openid", "")
            or getattr(interaction, "user_openid", "")
            or ""
        )
        iid = str(getattr(interaction, "id", "") or "")
        event_id = str(getattr(interaction, "event_id", "") or "")
        api = getattr(interaction, "_api", None)
        logger.info(
            f"{TAG} 按钮点击 button={button_id!r} data={button_data!r} "
            f"openid={openid[:8]}… gid={group_openid[:8]}… iid={iid}"
        )
        if not button_id.startswith("vol_"):
            return False

        qq = await self._await_binding(openid, group_openid)
        is_admin = bool(qq) and qq in self._admins()
        # 兼容两种 id：vol_join / vol_志愿加入
        action = button_id[4:] if button_id.startswith("vol_") else button_id
        action_map = {
            "join": "join", "志愿加入": "join", "加入": "join",
            "quit": "quit", "志愿退出": "quit", "退出": "quit",
            "list": "list", "志愿列表": "list", "查看": "list",
            "add": "add", "创建": "add", "添加志愿": "add",
            "namelist": "namelist", "志愿名单": "namelist", "名单": "namelist",
            "notify": "notify", "志愿通知": "notify", "通知": "notify",
            "signup_list": "signup_list", "报名明细": "signup_list",
            "delete": "delete", "删除志愿": "delete",
            "delete_confirmed": "delete_confirmed", "确认删除": "delete_confirmed",
        }
        action = action_map.get(action, action)
        if not button_data:
            button_data = action
        action = action_map.get(button_data, action)
        # 删除流程的按钮带参数：del_pick:19 / del_ok:19；其他带参数按钮同理
        base_action = action.split(":", 1)[0]
        # 指令按钮（/志愿通知）不该走到这里：那是客户端行为，没有回调
        if str(button_data or "").startswith("/"):
            return False
        if base_action in (
            "add", "namelist", "signup_list", "notify",
            "delete", "delete_confirmed", "del_pick", "del_ok",
            "pick_看名单", "pick_看明细", "join_pick", "quit_pick",
            "notify_cancel",
        ) and not is_admin:
            await self._ack_interaction(api, iid, 4)  # 4 = 没有权限
            return True

        # 没绑定过 QQ 号 → 先让他在群里说句话（随便一句都行），之后就认得了
        if not qq:
            await self._ack_interaction(api, iid, 1)
            await self._official_reply_text(
                api, group_openid, openid,
                "还没认出你是哪位。在群里随便发一句话（例如「志愿者」），"
                "我就能把你的 QQ 号对上，之后点按钮就能用了。",
            )
            return True

        code, text = 0, "已处理"
        confirm_buttons = None
        try:
            if action == "join":
                acts = self._activities()
                if len(acts) > 1:
                    # 多个志愿：按钮直接列出志愿名，点哪个就报哪个
                    text, confirm_buttons = (
                        f"现在有 {len(acts)} 个志愿可以报，点下面的志愿名。",
                        [
                            (f"vol_join_pick:{a['id']}", str(a["name"])[:8], 1, f"join_pick:{a['id']}")
                            for a in acts[:8]
                        ],
                    )
                else:
                    text = await self._official_do_join(qq, group_openid)
            elif action.startswith("join_pick:"):
                a = self._find_activity_by_id(action.split(":", 1)[1])
                if a is None:
                    text = "这个志愿已经不存在了。"
                else:
                    text = await self._official_do_join(qq, group_openid, act=a)
            elif action == "quit":
                acts = self._activities()
                mine = [a for a in acts if qq in [r["qq"] for r in self._rows(a["name"])]]
                if len(mine) > 1:
                    text, confirm_buttons = (
                        "你报了多个志愿，要退出哪个？",
                        [
                            (f"vol_quit_pick:{a['id']}", str(a["name"])[:8], 0, f"quit_pick:{a['id']}")
                            for a in mine[:8]
                        ],
                    )
                else:
                    text = self._withdraw(qq, "")
            elif action.startswith("quit_pick:"):
                a = self._find_activity_by_id(action.split(":", 1)[1])
                if a is None:
                    text = "这个志愿已经不存在了。"
                elif self._delete_signup(a["name"], qq):
                    text = f"已退出「{a['name']}」。"
                    confirm_buttons = [
                        (f"vol_join_pick:{a['id']}", "重新报名", 1, f"join_pick:{a['id']}"),
                    ]
                else:
                    text = f"你没有报名「{a['name']}」。"
            elif action == "list":
                text = self._list_text()
            elif action == "add":
                # 按钮直接出模板，不用先去群里发 /添加志愿
                text = (
                    "把下面这段复制到群里，括号里填好后发出来即可"
                    "（开头必须是 /添加志愿）：\n\n" + ADD_TEMPLATE
                )
            elif action == "namelist":
                acts = self._activities()
                if len(acts) > 1:
                    text, confirm_buttons = self._official_pick_text(acts, "看名单")
                else:
                    text = self._official_do_namelist()
            elif action.startswith("pick_看名单:"):
                a = self._find_activity_by_id(action.split(":", 1)[1])
                text = "这个志愿已经不存在了。" if a is None else self._name_list_text(a, self._rows(a["name"]))
            elif action == "signup_list":
                acts = self._activities()
                if len(acts) > 1:
                    text, confirm_buttons = self._official_pick_text(acts, "看明细")
                else:
                    text = self._official_do_signup_detail()
            elif action.startswith("pick_看明细:"):
                a = self._find_activity_by_id(action.split(":", 1)[1])
                if a is None:
                    text = "这个志愿已经不存在了。"
                else:
                    rows = self._rows(a["name"])
                    if not rows:
                        text = f"「{a['name']}」还没人报名。"
                    else:
                        cap = int(a.get("capacity") or 0)
                        lines = self._act_lines(a)
                        lines.append("")
                        lines.append(f"报名明细：共 {len(rows)} 人" + (f"（上限 {cap}）" if cap else ""))
                        for i, r in enumerate(rows, 1):
                            mark = "✓" if r.get("notify_ok") == 1 else ("✗" if r.get("notify_ok") == 0 else "·")
                            lines.append(
                                f"{i}. {self._fmt_member(r)}　{r['signed_at'][5:16]}　通知{mark}"
                            )
                        text = "\n".join(lines)
            elif action == "delete":
                # 多志愿时先让管理员点选要删哪个，再二次确认
                acts = self._activities()
                if not acts:
                    text = "还没有志愿。"
                elif len(acts) == 1:
                    a = acts[0]
                    text = self._del_confirm_text(a)
                    confirm_buttons = [
                        (f"vol_del_ok:{a['id']}", "确认删除", 1, f"del_ok:{a['id']}"),
                        ("vol_view", "算了，别删", 0, "list"),
                    ]
                else:
                    text = "要删哪个？点下面的志愿名。"
                    confirm_buttons = [
                        (f"vol_del_pick:{a['id']}", str(a["name"])[:8], 0, f"del_pick:{a['id']}")
                        for a in acts[:10]
                    ]
            elif action.startswith("del_pick:"):
                a = self._find_activity_by_id(action.split(":", 1)[1])
                if a is None:
                    text = "这个志愿已经不存在了，点「删除志愿」重新选。"
                else:
                    text = self._del_confirm_text(a)
                    confirm_buttons = [
                        (f"vol_del_ok:{a['id']}", "确认删除", 1, f"del_ok:{a['id']}"),
                        ("vol_delete", "换个志愿", 0, "delete"),
                        ("vol_view", "算了，别删", 0, "list"),
                    ]
            elif action.startswith("del_ok:") or action == "delete_confirmed":
                if action.startswith("del_ok:"):
                    a = self._find_activity_by_id(action.split(":", 1)[1])
                else:  # 老按钮没带 id，兜底删第一个
                    acts = self._activities()
                    a = acts[0] if acts else None
                if a is None:
                    text = "这个志愿已经不存在了，不用删。"
                else:
                    removed = self._delete_activity(a["name"])
                    logger.info(f"{TAG} 按钮删除志愿「{a['name']}」（{removed} 条报名，操作人 {qq}）")
                    text = f"已删除「{a['name']}」，连带 {removed} 条报名记录。"
            elif action == "notify":
                # 通知走普通机器人：/志愿通知 开启收集，之后发的每条内容自动转发。
                # 官方按钮这边只做指引，不自己开窗口（官方线拿不到群昵称、也不好串行发）。
                acts = self._activities()
                if not acts:
                    text = "还没有志愿，先建一个。"
                else:
                    text = (
                        "更新通知的用法：在群里发 /志愿通知 ，之后 5 分钟内你发的文字和图片"
                        "都会自动转发给报名者，一条一条发都行。\n"
                        "发完再发一次 /志愿通知 结束，或者等 5 分钟自动结束。"
                    )
            elif action == "notify_cancel":
                gid_qq = self._group_qq_of(group_openid) or ""
                popped = self._pending_notify.pop((gid_qq, qq), None)
                text = "已取消，不会发通知了。" if popped else "没有待发送的通知。"
            else:
                code, text = 1, "这个按钮暂未实现"
        except Exception as e:
            logger.error(f"{TAG} 按钮业务出错: {e}", exc_info=True)
            code, text = 1, f"处理失败：{str(e)[:80]}"

        await self._ack_interaction(api, iid, code)
        # 满员等「只给他自己看」的提示：走私聊/单聊，不在群里发卡片
        if str(text or "").startswith(FULL_MARK):
            tip = str(text).replace(FULL_MARK, "", 1).strip()
            logger.info(f"{TAG} 只发给点击者本人（不入群）：{tip[:40]}")
            await self._official_dm(api, openid, group_openid, tip)
            return True
        # 回一张新卡片（带按钮，可以继续点）；event_id 是必需的，否则算主动消息
        await self._official_send_card_raw(
            api, group_openid, text, openid=openid, is_admin=is_admin,
            event_id=event_id or iid, extra_buttons=confirm_buttons,
        )
        return True

    async def _official_dm(self, api, openid: str, group_openid: str, text: str) -> bool:
        """只发给某个人：优先单聊(c2c)，不行再用群临时会话。

        按钮回调里拿不到 group 的 @ 能力，所以走单聊通道最干净。
        """
        # ① 单聊（C2C）
        try:
            await api.post_c2c_message(openid=openid, msg_type=0, content=text)
            return True
        except Exception as e:
            logger.warning(f"{TAG} 单聊发送失败({openid[:8]}…): {str(e)[:150]}")
        # ② 群里单独回一句（只有他能看到的效果靠 c2c 兜不住时至少让他看到）
        try:
            if group_openid:
                await api.post_group_message(group_openid=group_openid, msg_type=0, content=text)
                return True
        except Exception as e:
            logger.warning(f"{TAG} 群内单发失败: {str(e)[:150]}")
        return False

    async def _official_do_join(self, qq: str, group_openid: str, act=None) -> str:
        """按钮「加入志愿」：直接按 QQ 号报名，不用用户发指令"""
        acts = self._activities()
        if not acts:
            return str(self._cfg("closed_text", DEFAULT_CLOSED))
        if act is None:
            if len(acts) > 1:
                return self._list_text()
            act = acts[0]
        if qq in [r["qq"] for r in self._rows(act["name"])]:
            return FULL_MARK + f"你已经报过「{act['name']}」了，不用重复报名。"
        cap = int(act.get("capacity") or 0)
        if cap and self._count(act["name"]) >= cap:
            # 满员：这条只回给点击的人（私聊），不在群里刷屏
            return FULL_MARK + f"「{act['name']}」名额已经满了（{cap} 人），这次没报上。"
        gid_qq = self._group_qq_of(group_openid) or group_openid
        nick = self._nick_of(qq)
        if not self._add_signup(act["name"], qq, gid_qq, nick):
            return "报名没成功，可能已经报过。"
        logger.info(f"{TAG} 按钮报名：QQ {qq} → 志愿「{act['name']}」")
        return (
            str(self._cfg("ok_text", DEFAULT_OK))
            .replace("{nickname}", qq)
            .replace("{activity}", act["name"])
            .replace("{bot_qq}", "")
            .replace("{joined}", str(self._count(act["name"])))
            .replace("{days}", str(act.get("days") or ""))
            .replace("{location}", str(act.get("location") or ""))
            .replace("{capacity}", str(cap) if cap else "不限")
        )

    def _del_confirm_text(self, a) -> str:
        n = self._count(a["name"])
        return (
            f"「{a['name']}」和它的 {n} 条报名会一起删掉，恢复不了。\n"
            "确定就点下面的「确认删除」。"
        )

    def _official_pick_text(self, acts, what: str) -> tuple:
        """多个志愿时让管理员点选，返回 (文案, 按钮)"""
        return (
            f"有 {len(acts)} 个志愿，要{what}哪个？点下面的志愿名。",
            [
                (f"vol_pick_{what}:{a['id']}", str(a["name"])[:8], 0, f"pick_{what}:{a['id']}")
                for a in acts[:8]
            ],
        )

    def _official_do_namelist(self) -> str:
        acts = self._activities()
        if not acts:
            return "还没有志愿。"
        act = acts[0]
        return self._name_list_text(act, self._rows(act["name"]))

    def _official_do_signup_detail(self) -> str:
        """报名明细：每个人什么时候报的、通知过没有"""
        acts = self._activities()
        if not acts:
            return "还没有志愿。"
        act = acts[0]
        rows = self._rows(act["name"])
        if not rows:
            return f"「{act['name']}」还没人报名。"
        cap = int(act.get("capacity") or 0)
        lines = self._act_lines(act)
        lines.append("")
        lines.append(f"报名明细：共 {len(rows)} 人" + (f"（上限 {cap}）" if cap else ""))
        for i, r in enumerate(rows, 1):
            mark = "✓" if r.get("notify_ok") == 1 else ("✗" if r.get("notify_ok") == 0 else "·")
            lines.append(f"{i}. {self._fmt_member(r)}　{r['signed_at'][5:16]}　通知{mark}")
        return "\n".join(lines)

    def _group_qq_of(self, group_openid: str) -> str:
        if not group_openid:
            return ""
        try:
            with self._conn() as conn:
                row = conn.execute(
                    "SELECT qq_gid FROM group_map WHERE group_openid = ?", (group_openid,)
                ).fetchone()
                return str(row["qq_gid"]) if row and row["qq_gid"] else ""
        except Exception:
            return ""

    async def _official_reply_text(self, api, group_openid: str, openid: str, text: str) -> None:
        try:
            if group_openid:
                await api.post_group_message(group_openid=group_openid, msg_type=0, content=text)
            elif openid:
                await api.post_c2c_message(openid=openid, msg_type=0, content=text)
        except Exception as e:
            logger.warning(f"{TAG} 官方线回话失败: {e}")

    def _group_openid_of(self, qq_gid: str) -> str:
        """群 QQ 号 → group_openid（靠 group_map 反查，没绑过返回空串）"""
        if not qq_gid:
            return ""
        try:
            with self._conn() as conn:
                row = conn.execute(
                    "SELECT group_openid FROM group_map WHERE qq_gid = ? ORDER BY updated_at DESC LIMIT 1",
                    (str(qq_gid),),
                ).fetchone()
                return str(row["group_openid"]) if row and row["group_openid"] else ""
        except Exception:
            return ""

    async def _official_push_card(self, qq_gid: str = "", group_openid: str = "", is_admin: bool = False) -> bool:
        """主动往群里推一张按钮卡片（创建志愿后用，让成员点按钮报名）"""
        if not self._official_buttons_enabled():
            return False
        gid = group_openid or self._group_openid_of(qq_gid)
        if not gid:
            logger.info(f"{TAG} 群 {qq_gid} 还没在官方线出现过，跳过按钮卡片")
            return False
        for pid, client in self._official_clients():
            api = getattr(client, "api", None)
            if api is None or not hasattr(api, "post_group_message"):
                continue
            if await self._official_send_card_raw(api, gid, self._official_card_body(), is_admin=is_admin):
                logger.info(f"{TAG} 已主动推送按钮卡片 gid={gid} platform={pid}")
                return True
        logger.warning(f"{TAG} 主动推送按钮卡片失败 gid={gid}")
        return False

    async def _official_send_card_raw(
        self,
        api,
        group_openid: str,
        body: str,
        openid: str = "",
        is_admin: bool = False,
        event_id: str = "",
        extra_buttons: list = None,
    ) -> bool:
        """往群里推一张按钮卡片。

        - 带 event_id：算被动回复（按钮回调之后用）
        - 不带 event_id：算主动消息，受额度/权限限制（创建志愿之后用）
        """
        if not group_openid:
            return False
        title = self._official_card_title()
        keyboard = self._official_keyboard(is_admin, extra=extra_buttons)
        base = {"group_openid": group_openid, "keyboard": keyboard, "msg_seq": random.randint(1, 10000)}
        if event_id:
            base["event_id"] = str(event_id)
        for mode, extra in (
            ("markdown", {"msg_type": 2, "markdown": {"content": f"**{title}**\n\n{body}"}}),
            ("text", {"msg_type": 0, "content": f"{title}\n{body}"}),
        ):
            try:
                await api.post_group_message(**base, **extra)
                logger.info(f"{TAG} 按钮回调后已回卡片 mode={mode} gid={group_openid}")
                return True
            except Exception as e:
                logger.warning(f"{TAG} 回调后发卡片失败 mode={mode}: {e}")
                # markdown 失败时去掉 markdown 再试纯文本（已经在上面的循环里）
        return False

    # ---------- 身份对应（官方 openid ↔ 普通 QQ 号） ----------

    @staticmethod
    def _msg_fingerprint(text: str) -> str:
        """消息指纹：去掉 @ 前缀和空白后的小写文本，用于把两条线的同一条消息对上"""
        t = VolunteerSignup._strip_mentions(str(text or ""))
        t = re.sub(r"\s+", "", t).strip().lower()
        return t[:80]

    def _bind_identity(self, openid: str, group_openid: str, fp: str) -> None:
        """官方线收到消息：①记下 openid↔指纹 ②看看普通线是不是已经记过同一条（先到就先反查）"""
        if not (openid and fp):
            return
        # 先看普通线有没有已记下的同一条消息 → 直接绑定
        hit = self._recent_plain.pop(fp, None)
        if hit:
            qq, qq_gid, ts = hit
            if time.time() - ts <= 60:
                self._write_identity(openid, qq, group_openid, qq_gid)
                return
        self._recent_official[fp] = (openid, group_openid, time.time())
        # 只留最近 200 条，防止内存涨
        if len(self._recent_official) > 200:
            for k, (_, _, ts) in sorted(self._recent_official.items(), key=lambda x: x[1][2])[:50]:
                self._recent_official.pop(k, None)

    def _cache_nick(self, qq: str, nick: str) -> None:
        """普通线能看到群昵称，顺手存下来，按钮报名时才有名字可用。"""
        qq = str(qq or "").strip()
        nick = str(nick or "").strip()
        if not qq or not nick or nick == qq:
            return
        try:
            with self._conn() as conn:
                conn.execute(
                    "CREATE TABLE IF NOT EXISTS nick_cache ("
                    " qq TEXT PRIMARY KEY, nickname TEXT DEFAULT '', updated_at TEXT DEFAULT '')"
                )
                conn.execute(
                    "INSERT INTO nick_cache (qq, nickname, updated_at) VALUES (?, ?, ?)"
                    " ON CONFLICT(qq) DO UPDATE SET nickname = excluded.nickname,"
                    " updated_at = excluded.updated_at",
                    (qq, nick, datetime.now().strftime("%Y-%m-%d %H:%M:%S")),
                )
                conn.commit()
        except Exception as e:
            logger.warning(f"{TAG} 缓存昵称失败: {e}")

    def _nick_of(self, qq: str) -> str:
        qq = str(qq or "").strip()
        if not qq:
            return ""
        try:
            with self._conn() as conn:
                conn.execute(
                    "CREATE TABLE IF NOT EXISTS nick_cache ("
                    " qq TEXT PRIMARY KEY, nickname TEXT DEFAULT '', updated_at TEXT DEFAULT '')"
                )
                row = conn.execute("SELECT nickname FROM nick_cache WHERE qq = ?", (qq,)).fetchone()
                return str(row["nickname"] or "") if row else ""
        except Exception:
            return ""

    def _note_plain_msg(self, qq: str, qq_gid: str, fp: str) -> None:
        """普通线收到消息：先记下来，等官方线到了再绑（普通线通常先到 ~300ms）"""
        if not (qq and fp):
            return
        # 官方线已经先记过 → 立刻绑
        hit = self._recent_official.pop(fp, None)
        if hit:
            openid, group_openid, ts = hit
            if time.time() - ts <= 60:
                self._write_identity(openid, qq, group_openid, qq_gid)
                return
        self._recent_plain[fp] = (qq, qq_gid, time.time())
        if len(self._recent_plain) > 300:
            for k, (_, _, ts) in sorted(self._recent_plain.items(), key=lambda x: x[1][2])[:80]:
                self._recent_plain.pop(k, None)

    def _write_identity(self, openid: str, qq: str, group_openid: str, qq_gid: str) -> None:
        try:
            with self._conn() as conn:
                conn.execute(
                    "INSERT INTO identity (openid, qq, group_openid, updated_at) VALUES (?, ?, ?, ?)"
                    " ON CONFLICT(openid) DO UPDATE SET qq = excluded.qq,"
                    " group_openid = excluded.group_openid, updated_at = excluded.updated_at",
                    (openid, qq, group_openid, datetime.now().strftime("%Y-%m-%d %H:%M:%S")),
                )
                if group_openid and qq_gid:
                    conn.execute(
                        "INSERT INTO group_map (group_openid, qq_gid, updated_at) VALUES (?, ?, ?)"
                        " ON CONFLICT(group_openid) DO UPDATE SET qq_gid = excluded.qq_gid,"
                        " updated_at = excluded.updated_at",
                        (group_openid, qq_gid, datetime.now().strftime("%Y-%m-%d %H:%M:%S")),
                    )
                conn.commit()
            logger.info(f"{TAG} 已绑定身份 openid={openid[:8]}… ↔ QQ {qq}（群 {qq_gid}）")
        except Exception as e:
            logger.warning(f"{TAG} 绑定身份失败: {e}")

    def _claim_identity(self, qq: str, qq_gid: str, fp: str) -> None:
        """老入口，保留兼容：等价于 _note_plain_msg"""
        self._note_plain_msg(qq, qq_gid, fp)

    def _qq_of(self, openid: str) -> str:
        """官方 openid → 已绑定的 QQ 号（没绑过返回空串）"""
        if not openid:
            return ""
        try:
            with self._conn() as conn:
                row = conn.execute("SELECT qq FROM identity WHERE openid = ?", (openid,)).fetchone()
                return str(row["qq"]) if row and row["qq"] else ""
        except Exception:
            return ""

    def _qq_of_any(self, openid: str, group_openid: str) -> str:
        """openid → QQ 号；同一个群里同一个人换群也认（先按 openid，再按群里最近绑定）"""
        qq = self._qq_of(openid)
        if qq:
            return qq
        if not (openid and group_openid):
            return ""
        try:
            with self._conn() as conn:
                row = conn.execute(
                    "SELECT qq FROM identity WHERE openid = ? AND group_openid = ?",
                    (openid, group_openid),
                ).fetchone()
                return str(row["qq"]) if row and row["qq"] else ""
        except Exception:
            return ""

    async def _await_binding(self, openid: str, group_openid: str, timeout: float = 2.0) -> str:
        """等普通线把同一条消息处理完、写上绑定。

        两条线到达顺序不固定（实测普通线先到 ~300ms），所以两边都会往
        _recent_plain / _recent_official 里放，谁后到谁负责写库。
        这里最多轮询 2 秒（200ms 一次），避免"第一次点按钮认不出人"。
        """
        qq = self._qq_of_any(openid, group_openid)
        if qq:
            return qq
        waited = 0.0
        while waited < timeout:
            await asyncio.sleep(0.2)
            waited += 0.2
            qq = self._qq_of_any(openid, group_openid)
            if qq:
                logger.info(f"{TAG} 绑定等到 {waited:.1f}s 后到位：openid={openid[:8]}… → QQ {qq}")
                return qq
        return ""

    def _is_admin_openid(self, openid: str) -> bool:
        qq = self._qq_of(openid)
        return bool(qq) and qq in self._admins()

    @filter.platform_adapter_type(PlatformAdapterType.QQOFFICIAL)
    @filter.event_message_type(EventMessageType.GROUP_MESSAGE)
    async def on_official_group_message(self, event):
        """官方机器人：发按钮卡片；按钮本身是 type=1 回调，点下去由官方 bot 自己执行。"""
        # 先把这条消息记下来，等普通线看到同一条就能把 openid 和 QQ 号对上
        try:
            self._bind_identity(
                str(event.get_sender_id() or ""),
                str(event.get_group_id() or ""),
                self._msg_fingerprint(event.message_str or ""),
            )
        except Exception:
            pass
        # 兜底：热重载后钩子可能丢了，每收一条消息都确认一次
        try:
            await self._ensure_official_hooks()
        except Exception:
            pass
        if not self._official_should_react(event):
            return
        # 群里 @ 了才发卡片，管理员会看到多出来的三个按钮
        openid = str(event.get_sender_id() or "")
        gid = str(event.get_group_id() or "")
        qq = await self._await_binding(openid, gid)
        is_admin = bool(qq) and qq in self._admins()
        if await self._official_send_card(event, is_admin=is_admin):
            event.stop_event()

    # ---------------- 事件 ----------------

    @filter.event_message_type(EventMessageType.GROUP_MESSAGE)
    async def on_group_message(self, event):
        # 官方机器人那条线交给 on_official_group_message，业务只走普通机器人
        if str(event.get_platform_name() or "") == "qq_official":
            return
        gid = str(event.get_group_id() or "")
        uid = str(event.get_sender_id() or "")

        # 官方机器人自己发的消息（公告/卡片）不要当用户消息处理，否则会自己触发自己
        official_ids = self._official_bot_ids()
        if uid and uid in official_ids:
            return

        # 只处理白名单群，别的群一律不理
        if not gid or gid not in self._groups():
            return

        # @ 了官方机器人 + 「志愿者/报名」这类词 → 归官方线发卡片，普通线别插嘴
        # 但按钮 prefill 出来的「@官方机器人 /志愿通知 内容」是给普通线的指令，必须放行
        norm = self._norm(event.message_str or "")

        # ① 通知收集窗口：/志愿通知 之后 5 分钟内，发的每条内容都自动转发
        win = self._notify_window_get(gid, uid)
        if win and not norm.startswith(ADMIN_PREFIX):
            if uid not in self._admins():
                return
            acts = self._activities()
            scope_text = acts[0]["name"] if len(acts) == 1 else "全部志愿"
            if await self._notify_window_message(event, gid, uid, win.get("scope"), scope_text):
                event.stop_event()
            return

        # 绑定要在所有拦截之前做：@ 官方机器人的人也得能对上 QQ 号
        try:
            self._note_plain_msg(uid, gid, self._msg_fingerprint(event.message_str or ""))
            self._cache_nick(uid, self._nickname(event))
        except Exception:
            pass

        looks_like_cmd = bool(
            norm in JOIN_CMDS
            or norm.startswith(ADMIN_PREFIX)
            or re.match(r"^" + ADD_CMD + r"(?:$|\s)", norm)
        )
        if self._at_official(event) and not looks_like_cmd:
            return

        logger.info(f"{TAG} 群消息 norm={norm!r} uid={uid} gid={gid}")

        # 管理员 @机器人 + 图片（或引用一张图）/「通知 内容」 → 群发通知
        if (
            self._at_me(event)
            and not norm.startswith(ADMIN_PREFIX)
            and norm not in JOIN_CMDS
            and norm != CONFIRM_CMD
        ):
            if uid not in self._admins() or not bool(self._cfg("at_trigger_notify", True)):
                return
            text, img_seg = self._collect_content(event)
            with_text_cmd = text.startswith("通知")
            if with_text_cmd:
                text = text[len("通知"):].strip()
            if img_seg is None and not with_text_cmd:
                return
            image_seg = (
                self._image_from_seg(img_seg) if img_seg is not None else self._load_image_from_config()
            )
            if not text and image_seg is None:
                return
            logger.info(f"{TAG} 管理员 {uid} 用 @机器人 触发通知群发")
            # 同上：先启动任务，再 yield 回执
            self._spawn(
                self._notify_task(
                    event.unified_msg_origin,
                    self._client(event, self.context),
                    event.get_platform_id(),
                    self._notify_targets(),
                    text,
                    image_seg,
                    "全部志愿",
                )
            )
            event.stop_event()
            return

        if not norm:
            return

        group_ok = bool(gid) and gid in self._groups()

        # /添加志愿 名称 每天时长 天数 [简介]  或  /添加志愿 拿模板（可换行填写）
        if re.match(r"^" + ADD_CMD + r"(?:$|\s)", norm):
            if uid not in self._admins():
                event.stop_event()
                yield event.plain_result(DENY_TEXT)
                return
            async for item in self._handle_add(event, norm[len(ADD_CMD):].strip(), gid, uid):
                yield item
            return

        # 回「确认」= 把核对过的志愿草稿落库（只对刚填过模板的管理员有效）
        if norm in ("确认", "確認", "确认创建") and uid in self._admins():
            pending = self._pending_add.get((gid, uid))
            if pending:
                async for item in self._handle_add(event, "确认", gid, uid):
                    yield item
                return

        # /志愿删除 [编号] [QQ号]
        if norm == DEL_CMD or norm.startswith(DEL_CMD + " "):
            if uid not in self._admins():
                event.stop_event()
                yield event.plain_result(DENY_TEXT)
                return
            async for item in self._handle_delete(event, norm[len(DEL_CMD):].strip(), uid):
                yield item
            return

        if norm in JOIN_CMDS:
            if not group_ok:
                return
            event.stop_event()
            yield event.chain_result([At(qq=uid), Plain(" " + self._list_text())])
            return

        if not norm.startswith(ADMIN_PREFIX):
            return

        rest = norm[len(ADMIN_PREFIX):].strip()
        # 「志愿」「志愿菜单」这类空的 / 只有菜单的，直接当菜单，不要落到"没认出"
        if not rest or rest in ("菜单", "帮助", "help"):
            event.stop_event()
            yield event.plain_result(self._menu_text(uid in self._admins()))
            return
        parts0 = rest.split(None, 1)
        action = parts0[0].strip() if parts0 else ""
        tail = parts0[1].strip() if len(parts0) > 1 else ""
        # 没打空格也认：/志愿通知测试 → 「通知」+「测试」
        if not tail and action:
            for kw in sorted(set(ADMIN_ACTIONS) | {"菜单", "列表", "退出"}, key=len, reverse=True):
                if action.startswith(kw) and len(action) > len(kw):
                    tail, action = action[len(kw):].strip(), kw
                    break
        # 别名：/志愿添加、/志愿创建 都当「建志愿」；/志愿加入、/志愿参加 都当看列表
        if action in ("添加", "添加志愿", "创建", "创建志愿", "新建"):
            action = "添加志愿"
        elif action in ("加入", "参加"):
            action = "加入"
        is_admin = uid in self._admins()
        logger.info(f"{TAG} 解析 action={action!r} tail={tail!r} 管理员={is_admin}")

        if action == "菜单":
            event.stop_event()
            yield event.plain_result(self._menu_text(is_admin))
            return

        if action in ("设置", "删"):
            event.stop_event()
            yield event.plain_result(
                "这两条指令改了：\n"
                "/添加志愿　← 发这个拿模板，填好发回来核对，回「确认」建\n"
                "/志愿删除 编号 QQ号　← 删某个人的报名\n"
                "/志愿删除 编号　← 删掉整个志愿"
            )
            return

        if action in ADMIN_ACTIONS:
            if not is_admin:
                event.stop_event()
                yield event.plain_result(DENY_TEXT)
                return
            async for item in self._handle_admin(event, action, tail, gid, uid):
                yield item
            return

        # /志愿添加、/志愿创建 → 直接进建志愿流程
        if action == "添加志愿":
            if not is_admin:
                event.stop_event()
                yield event.plain_result(DENY_TEXT)
                return
            async for item in self._handle_add(event, tail, gid, uid):
                yield item
            return

        if action in ("加入",):
            if not group_ok:
                return
            event.stop_event()
            yield event.chain_result([At(qq=uid), Plain(" " + self._list_text())])
            return

        if action == "退出":
            if not group_ok:
                return
            event.stop_event()
            yield event.plain_result(self._withdraw(uid, rest[len("退出"):].strip()))
            return

        if action == "列表":
            event.stop_event()
            yield event.chain_result([At(qq=uid), Plain(" " + self._list_text())])
            return

        act = self._find_activity(rest)
        if act is not None:
            if not group_ok:
                return
            event.stop_event()
            yield event.plain_result(await self._do_signup(event, act))
            return
        if rest.isdigit():
            event.stop_event()
            yield event.plain_result(f"没有第 {rest} 个志愿，现在一共 {len(self._activities())} 个。发 /志愿列表 看一下编号。")
            return
        if rest == "确认加入":
            if not group_ok:
                return
            acts = self._activities()
            if not acts:
                event.stop_event()
                yield event.plain_result(str(self._cfg("closed_text", DEFAULT_CLOSED)))
                return
            if len(acts) > 1:
                event.stop_event()
                yield event.chain_result([At(qq=uid), Plain(" " + self._list_text())])
                return
            event.stop_event()
            yield event.plain_result(await self._do_signup(event, acts[0]))
            return

        # 认不出来的 /志愿xxx 也回一句，绝不静默
        event.stop_event()
        yield event.plain_result(
            f"没认出「{rest}」这条指令。\n"
            "报名发 /志愿1（或 /志愿 志愿名称）；管理员指令看 /志愿菜单。"
        )

    async def _handle_add(self, event, tail, gid, uid):
        """创建志愿：模板式填写 → 回显核对 → 确认后建 + 群公告"""
        tail = (tail or "").strip()
        # 1) 什么都没带 → 把模板发给他
        if not tail:
            self._pending_add.pop((gid, uid), None)
            event.stop_event()
            yield event.plain_result(ADD_TEMPLATE)
            return

        # 2) 只回了「确认」→ 用上一次核对过的那份建
        if tail in ("确认", "確認", "确认创建", "好的", "好"):
            d = self._pending_add.get((gid, uid))
            if not d:
                event.stop_event()
                yield event.plain_result(
                    "没有待创建的志愿。先发 /添加志愿 拿模板，填好发回来，我核对完再回「确认」。"
                )
                return
            self._pending_add.pop((gid, uid), None)
            name = d["name"]
            self._upsert_activity(
                name,
                self._fmt_dates(d["days"]),
                d["location"],
                int(d["capacity"] or 0),
                d["note"],
            )
            no = self._activity_no(name)
            logger.info(
                f"{TAG} 创建志愿「{name}」{self._fmt_dates(d['days'])} {d['location']} "
                f"上限={d['capacity'] or '不限'}（操作人 {uid}）"
            )
            ok = await self._send_group(
                event.get_platform_id(),
                gid,
                [Plain(self._publish_text())],
                at_all=bool(self._cfg("publish_at_all", True)),
            )
            # 官方机器人补一张按钮卡片，成员点一下就能报名，不用打指令
            await self._official_push_card(qq_gid=gid, is_admin=False)
            event.stop_event()
            if not ok:
                yield event.plain_result("公告发送失败，看日志")
            return

        # 3) 模板内容 → 解析 + 回显核对（不落库）
        parsed, err = self._parse_add_template(tail)
        if parsed is None:
            # 兼容老写法：/添加志愿 名称 天数 地点 [人数]
            old = self._parse_add_args(tail)
            if old:
                name, days, location, cap = old
                parsed = {"name": name, "days": [], "location": location, "capacity": int(cap or 0), "note": ""}
                self._upsert_activity(name, days, location, int(cap or 0), "")
                no = self._activity_no(name)
                logger.info(f"{TAG} 用老写法创建志愿「{name}」{days} {location}（操作人 {uid}）")
                ok = await self._send_group(
                    event.get_platform_id(),
                    gid,
                    [Plain(self._publish_text())],
                    at_all=bool(self._cfg("publish_at_all", True)),
                )
                event.stop_event()
                yield event.plain_result(
                    f"已添加志愿「{name}」✓（编号 {no}）\n"
                    f"天数：{days or '（未填）'}\n地点：{location or '（未填）'}\n"
                    f"人数上限：{cap or '不限'}\n\n"
                    + ("公告已发到本群（带 @全体成员）✓" if ok else "公告发送失败，看下日志")
                    + "\n\n提示：新写法发 /添加志愿 拿模板，填日期就行，不用自己数天数。"
                )
                return
            event.stop_event()
            yield event.plain_result(err + "\n\n发 /添加志愿（不带内容）看我给的模板。")
            return

        self._pending_add[(gid, uid)] = parsed
        event.stop_event()
        yield event.plain_result(self._add_preview_text(parsed))

    @staticmethod
    def _at_qqs(event) -> list:
        """取出消息里 @ 的 QQ 号（用于 /志愿删除 编号 @某人）"""
        out = []
        try:
            for seg in event.get_messages():
                if isinstance(seg, At):
                    q = str(getattr(seg, "qq", "") or "")
                    if q.isdigit() and q not in out:
                        out.append(q)
        except Exception:
            pass
        return out

    async def _handle_delete(self, event, tail, uid):
        """<编号> 删整个志愿；<编号> <QQ号> 删某个人的报名；只有一个志愿时编号可省"""
        acts = self._activities()
        if not acts:
            event.stop_event()
            yield event.plain_result("还没有志愿。")
            return

        need_confirm = "确认" not in tail
        raw = tail.replace("确认", "").strip()
        parts = raw.split() if raw else []

        no, qq = "", ""
        at_qqs = self._at_qqs(event)
        if at_qqs:
            # /志愿删除 1 @某人  或（只有一个志愿时）/志愿删除 @某人
            qq = at_qqs[0]
            left = [p for p in (tail.replace("确认", "").replace("@", " ")).split() if p]
            left = [p for p in left if p not in at_qqs]
            if left:
                no = left[0]
        elif len(parts) >= 2:
            no, qq = parts[0], parts[1]
        elif len(parts) == 1:
            one = parts[0]
            default_act = acts[0] if acts else None
            looks_qq = (
                one.isdigit()
                and len(one) >= 4
                and default_act is not None
                and any(r["qq"] == one for r in self._rows(default_act["name"]))
            )
            if looks_qq:
                qq = one
            else:
                no = one

        def pick(key):
            if key:
                return self._find_activity(key)
            return acts[0] if acts else None

        act = pick(no)
        if act is None:
            event.stop_event()
            yield event.plain_result(
                "没找到这个志愿，编号看 /志愿列表。"
                if no
                else "用法：/志愿删除 编号 QQ号（删某人）　/志愿删除 编号（删整个志愿）"
            )
            return

        if qq:
            if not qq.isdigit():
                event.stop_event()
                yield event.plain_result("QQ 号要写数字，例如 /志愿删除 1 10000001")
                return
            rows = self._rows(act["name"])
            target = next((r for r in rows if r["qq"] == qq), None)
            if target is None:
                event.stop_event()
                yield event.plain_result(f"「{act['name']}」里没有 QQ {qq} 这个人。")
                return
            self._delete_row(target["id"])
            logger.info(f"{TAG} 删除报名 {qq}（{act['name']}，操作人 {uid}）")
            event.stop_event()
            yield event.plain_result(f"已从「{act['name']}」删除：{self._fmt_member(target)}")
            return

        n = self._count(act["name"])
        if need_confirm:
            event.stop_event()
            yield event.plain_result(
                f"「{act['name']}」和它的 {n} 条报名记录会一起删掉，恢复不了。\n"
                f"确认请发：/志愿删除 {self._activity_no(act['name'])} 确认"
            )
            return
        removed = self._delete_activity(act["name"])
        logger.info(f"{TAG} 删除志愿「{act['name']}」（{removed} 条报名，操作人 {uid}）")
        event.stop_event()
        yield event.plain_result(f"已删除志愿「{act['name']}」和它的 {removed} 条报名记录。")

    async def _handle_admin(self, event, action, tail, gid, uid):
        if action in ("授权", "开启"):
            groups = [str(g) for g in (self._cfg("allowed_groups", []) or [])]
            if gid in groups:
                event.stop_event()
                yield event.plain_result("本群早就允许报名了")
                return
            groups.append(gid)
            self.config["allowed_groups"] = groups
            self._save_config()
            logger.info(f"{TAG} 群 {gid} 开启报名（操作人 {uid}）")
            event.stop_event()
            yield event.plain_result("本群已开启志愿者报名 ✓")
            return

        if action == "关闭":
            groups = [str(g) for g in (self._cfg("allowed_groups", []) or [])]
            if gid not in groups:
                event.stop_event()
                yield event.plain_result("本群本来就没开启报名")
                return
            self.config["allowed_groups"] = [g for g in groups if g != gid]
            self._save_config()
            event.stop_event()
            yield event.plain_result("本群已关闭志愿者报名")
            return

        acts = self._activities()

        def pick(key):
            if key:
                return self._find_activity(key)
            return acts[0] if acts else None

        if action == "名单":
            act = pick(tail)
            if act is None:
                event.stop_event()
                yield event.plain_result(
                    "没找到这个志愿。发送 /志愿名单 编号 试试，或先 /添加志愿 建一个。" if acts else "还没有志愿。"
                )
                return
            event.stop_event()
            yield event.plain_result(self._name_list_text(act, self._rows(act["name"])))
            return

        if action == "导出":
            act = pick(tail)
            if act is None:
                event.stop_event()
                yield event.plain_result("还没有志愿，没有可导出的内容。")
                return
            rows = self._rows(act["name"])
            if not rows:
                event.stop_event()
                yield event.plain_result(f"志愿「{act['name']}」还没有人报名。")
                return
            path = self._export_csv(act, rows)
            event.stop_event()
            yield event.chain_result([File(name=os.path.basename(path), file=path), Plain(f"共 {len(rows)} 人")])
            return

        if action == "清空":
            act = pick(tail.replace("确认", "").strip())
            if act is None:
                event.stop_event()
                yield event.plain_result("还没有志愿。")
                return
            if "确认" not in tail:
                event.stop_event()
                yield event.plain_result(
                    f"这会清空志愿「{act['name']}」的全部报名（{self._count(act['name'])} 人）。\n"
                    f"确认请发：/志愿清空 {self._activity_no(act['name'])} 确认"
                )
                return
            n = self._clear(act["name"])
            logger.info(f"{TAG} 清空「{act['name']}」名单 {n} 条（操作人 {uid}）")
            event.stop_event()
            yield event.plain_result(f"已清空「{act['name']}」的 {n} 条报名记录。")
            return

        if action in ("通知", "通知图"):
            async for item in self._notify_cmd(event, tail, action, gid, uid, True):
                yield item
            return

    @filter.event_message_type(EventMessageType.PRIVATE_MESSAGE)
    async def on_private_message(self, event):
        """私聊：① 记录「已私信机器人」（决定通知能不能私信送达）
        ② 管理员在私聊里也能用 /志愿通知 [编号] 内容、/志愿菜单、/志愿列表
        ③ 普通成员私聊发报名指令 → 引导回群里
        """
        # 官方机器人的私聊走另一套身份（openid），报名要按 QQ 号算，这里不接
        if str(event.get_platform_name() or "") == "qq_official":
            return
        raw = (event.message_str or "").strip()
        uid = str(event.get_sender_id() or "")
        if raw and self._mark_greeted(uid):
            logger.info(f"{TAG} {uid} 已私信机器人，可正常接收通知")
        norm = self._norm(raw)
        if not norm:
            # 私聊里发图（没有文字）也要能在收集窗口里转发
            win = self._notify_window_get(f"private:{uid}", uid)
            if win and uid in self._admins():
                acts = self._activities()
                scope_text = acts[0]["name"] if len(acts) == 1 else "全部志愿"
                if await self._notify_window_message(event, f"private:{uid}", uid, win.get("scope"), scope_text):
                    event.stop_event()
            return

        # 私聊收集窗口内：接下来发的每条内容都自动转发（和群里一致）
        win = self._notify_window_get(f"private:{uid}", uid)
        if win and not norm.startswith(ADMIN_PREFIX):
            if uid not in self._admins():
                return
            acts = self._activities()
            scope_text = acts[0]["name"] if len(acts) == 1 else "全部志愿"
            if await self._notify_window_message(event, f"private:{uid}", uid, win.get("scope"), scope_text):
                event.stop_event()
            return

        # 管理员私聊里的管理指令
        if uid in self._admins() and norm.startswith(ADMIN_PREFIX):
            rest = norm[len(ADMIN_PREFIX):].strip()
            parts0 = rest.split(None, 1)
            action = parts0[0].strip() if parts0 else ""
            tail = parts0[1].strip() if len(parts0) > 1 else ""
            if not tail and action:
                for kw in sorted(("通知图", "通知", "菜单", "列表", "名单", "导出"), key=len, reverse=True):
                    if action.startswith(kw) and len(action) > len(kw):
                        tail, action = action[len(kw):].strip(), kw
                        break
            logger.info(f"{TAG} 管理员 {uid} 私聊指令 action={action!r} tail={tail!r}")
            if action == "菜单":
                event.stop_event()
                yield event.plain_result(self._menu_text(True))
                return
            if action == "列表":
                event.stop_event()
                yield event.plain_result(self._list_text())
                return
            if action in ("通知", "通知图"):
                async for item in self._notify_cmd(event, tail, action, f"private:{uid}", uid, False):
                    yield item
                return

        if norm in JOIN_CMDS or norm == CONFIRM_CMD or norm.startswith(ADMIN_PREFIX):
            event.stop_event()
            yield event.plain_result("报名要在群里发哦～请回到群里发送 /加入志愿")

