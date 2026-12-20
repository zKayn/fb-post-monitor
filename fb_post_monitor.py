# ====================================================================================
# Điều kiện riêng của từng người khai trong Railway → Variables (không sửa code):
#   AUTHOR_CODE            (bắt buộc) mã nhân viên
#   AUTHOR_USERNAME        username trên web (bỏ trống = AUTHOR_CODE)
#   WEB_SITES, WEB_API_URL website + token;  ENABLE_WEB_PUBLISH=true để tự đăng web
#   PAGE_NUMBERS           (không bắt buộc) "Tên Page A=1;Tên Page B=2"
#   ALERT_RULES            ngưỡng views/comments, ví dụ "4000/0, 3000/50"  
#   COMMENT_ONLY_THRESHOLD comments vượt mốc này thì báo luôn (mặc định 70)
#   ONLY_POSTS_NEWER_THAN_HOURS  chỉ xét bài đăng trong N giờ (mặc định 120)
#   ALERT_RULES_VIDEO, COMMENT_ONLY_VIDEO, ALERT_RULES_PHOTO, COMMENT_ONLY_PHOTO
#                          (không bắt buộc) ngưỡng riêng cho bài VIDEO / ẢNH; bỏ trống = dùng ngưỡng chung
#   SEND_STORY_TXT         true = gửi 3 file TXT sau thông báo; false = ẩn (mặc định false)
#   INCLUDE_PAGE_NAMES     (không bắt buộc) chỉ theo dõi các Page này, ví dụ "Page A;Page B"
#   STORY_WORKERS          (không bắt buộc) số bài viết truyện song song, 1–6 (mặc định 3). Mỗi bài vẫn đúng thứ tự
#                          tin; giữa các bài thì bài xong trước báo trước. Đặt 1 nếu muốn báo đúng thứ tự đạt điều kiện.
#   INSTANT_PAGE_IDS       (không bắt buộc) Page ĐẶC BIỆT: bài mới là viết truyện ngay, không cần ngưỡng.
#                          Ghi Page ID, nhiều Page ngăn cách bằng dấu phẩy. Bỏ trống = không có Page đặc biệt.
#   USER_ACCESS_TOKEN_2    (không bắt buộc) token Meta/FB THỨ 2 (via khác) để theo dõi thêm Page của via đó.
#                          Cần thêm nữa thì USER_ACCESS_TOKEN_3, _4, _5. Bỏ trống = chỉ dùng USER_ACCESS_TOKEN như cũ.
#   SERIES_MODE            (không bắt buộc) true = tìm series theo đúng tên truyện trên web (chưa có thì tạo), mọi Part gắn series_id.
#                          Mặc định false = như cũ. Áp dụng cho luồng đăng từng Part (không áp dụng cho PAGE6_CHAPTER_MODE).
#   SERIES_CATEGORY_ID     (không bắt buộc) ID danh mục khi tạo series mới.
#   LINK_LABEL             (không bắt buộc) chữ trước mỗi link truyện trên Telegram, {n} = số Part,
#                          ví dụ "READ FULL PART {n} HERE:". Bỏ trống = "PART 2: link" như cũ.
# =====================================================================================
import json
import os
import re
import time
import requests
import threading
import queue
import hashlib
import unicodedata
import html
from urllib.parse import urlparse
from io import BytesIO
import mimetypes
from requests.adapters import HTTPAdapter
from urllib3.util.retry import Retry
from datetime import datetime, timezone, timedelta

# ========================== CONFIG ==========================
USER_ACCESS_TOKEN = os.getenv("USER_ACCESS_TOKEN", "")


def _clean_env_token(value):
    return (value or "").strip().strip('"').strip("'").strip()


# Railway (không bắt buộc): USER_ACCESS_TOKEN_2 (… _5) = token Meta/FB của via khác -> theo dõi thêm Page của via đó.
# Không khai = chỉ dùng USER_ACCESS_TOKEN như trước. Page trùng giữa các token chỉ quét 1 lần.
USER_ACCESS_TOKENS = [("USER_ACCESS_TOKEN", USER_ACCESS_TOKEN)] + [
    (f"USER_ACCESS_TOKEN_{i}", _clean_env_token(os.getenv(f"USER_ACCESS_TOKEN_{i}")))
    for i in range(2, 6) if _clean_env_token(os.getenv(f"USER_ACCESS_TOKEN_{i}"))]
_seen_tokens = set()
USER_ACCESS_TOKENS = [(n, t) for n, t in USER_ACCESS_TOKENS if t and not (t in _seen_tokens or _seen_tokens.add(t))] \
    or [("USER_ACCESS_TOKEN", USER_ACCESS_TOKEN)]

# Đổi user token trực tiếp qua chat Telegram của bot. Token đã lưu trong volume /data ưu tiên hơn biến môi trường.
USER_TOKEN_FILE = "/data/user_tokens.json"
_FB_TOKEN_RE = re.compile(r"\b(EAA[0-9A-Za-z]{30,})\b")


def _set_user_token_slot(name, token, persist=True):
    """Gắn token vào đúng slot (USER_ACCESS_TOKEN, _2 ... _5). persist=True thì ghi vào volume."""
    global USER_ACCESS_TOKEN
    for i, (n, _) in enumerate(USER_ACCESS_TOKENS):
        if n == name:
            USER_ACCESS_TOKENS[i] = (name, token)
            break
    else:
        USER_ACCESS_TOKENS.append((name, token))
    if name == "USER_ACCESS_TOKEN":
        USER_ACCESS_TOKEN = token
    cache = globals().get("_managed_pages_cache")
    if cache is not None:
        cache["at"] = 0.0  # buộc quét lại danh sách Page ở lần sau
    if persist:
        try:
            try:
                with open(USER_TOKEN_FILE, encoding="utf-8") as f:
                    saved = json.load(f)
            except (OSError, ValueError):
                saved = {}
            saved[name] = token
            os.makedirs(os.path.dirname(USER_TOKEN_FILE), exist_ok=True)
            tmp = USER_TOKEN_FILE + ".tmp"
            fd = os.open(tmp, os.O_WRONLY | os.O_CREAT | os.O_TRUNC, 0o600)
            with os.fdopen(fd, "w", encoding="utf-8") as f:
                json.dump(saved, f)
            os.replace(tmp, USER_TOKEN_FILE)
        except OSError as exc:
            print(f"[TOKEN] không ghi được {USER_TOKEN_FILE}: {exc}", flush=True)
            raise


def _load_saved_user_tokens():
    try:
        with open(USER_TOKEN_FILE, encoding="utf-8") as f:
            saved = json.load(f)
    except (OSError, ValueError):
        return
    for name, token in (saved or {}).items():
        if name.startswith("USER_ACCESS_TOKEN") and isinstance(token, str) and token.strip():
            _set_user_token_slot(name, token.strip(), persist=False)
            print(f"[TOKEN] đang dùng token đã lưu cho {name}", flush=True)


_load_saved_user_tokens()
TELEGRAM_BOT_TOKEN = os.getenv("TELEGRAM_BOT_TOKEN", "")
TELEGRAM_CHAT_ID = os.getenv("TELEGRAM_CHAT_ID", "")
OPENAI_API_KEY = os.getenv("OPENAI_API_KEY", "")

# ---------- Danh sách website của team + website đang dùng ----------
# WEB_SITES: mỗi dòng "link API: token" (ngăn cách bằng xuống dòng hoặc dấu ;), ví dụ:
#   https://puretales.idolsgift.com/api: qe2hmux...
#   https://twisttales.idolsgift.com/api: eo4chw3...
# WEB_API_URL: link của website đang dùng. Muốn đổi web chỉ cần sửa biến này (token tự lấy theo link).
def _parse_web_sites(raw):
    sites = {}
    for item in re.split(r"[\n;]+", raw or ""):
        item = item.strip()
        if ":" not in item:
            continue
        url, _, token = item.rpartition(":")  # token không chứa dấu ":"
        url, token = url.strip().rstrip("/"), token.strip()
        if url.lower().endswith("/api"):
            url = url[:-4].rstrip("/")
        host = (urlparse(url).hostname or "").lower()
        if host and token and url.lower().startswith("https://"):
            sites[host] = {"base": url, "token": token}
    return sites


WEB_SITES = _parse_web_sites(os.getenv("WEB_SITES", ""))
# Danh sách web gốc trong Railway. Dashboard chỉ THÊM/SỬA web theo host, không xóa web gốc.
_ENV_WEB_SITES = dict(WEB_SITES)


def _resolve_active_site():
    raw = (os.getenv("WEB_API_URL") or os.getenv("WEB_BASE_URL") or "").strip().rstrip("/")
    if not raw:
        return "", ""
    if "://" not in raw:
        raw = "https://" + raw
    if raw.lower().endswith("/api"):
        raw = raw[:-4].rstrip("/")
    host = (urlparse(raw).hostname or "").lower()
    token = (WEB_SITES.get(host) or {}).get("token") or os.getenv("BIOBLOG_API_TOKEN", "").strip()
    if not token:
        print(f"[CONFIG-WARN] Không tìm thấy token cho website {host!r}: thêm dòng 'link: token' vào WEB_SITES.", flush=True)
    return raw, token


ACTIVE_WEB_BASE_URL, ACTIVE_WEB_TOKEN = _resolve_active_site()

# Domain link bài đọc: tự gồm mọi website trong WEB_SITES + website đang dùng + ARTICLE_LINK_DOMAINS (nếu có).
_ARTICLE_LINK_ENV_DOMAINS = [d.strip().lower() for d in os.getenv(
    "ARTICLE_LINK_DOMAINS", "storyly.chosouthrussianovcharka.com").split(",") if d.strip()]


def _build_article_domains(sites, active_base):
    return sorted(set(
        list(sites.keys())
        + ([urlparse(active_base).hostname.lower()] if active_base else [])
        + _ARTICLE_LINK_ENV_DOMAINS))


ARTICLE_LINK_DOMAINS = _build_article_domains(WEB_SITES, ACTIVE_WEB_BASE_URL)
COMMENT_LINK_MAX_PAGES = 30  # quét tối đa 30 trang x 100 comments trước khi báo / gọi OpenAI
COMMENT_COUNT_MAX_PAGES = 10  # fallback đếm comment thực tế khi summary có thể thấp hơn UI
COMMENT_COUNT_NEAR_THRESHOLD = 15  # chỉ deep-count khi còn cách mốc comment <= 15 để tiết kiệm Graph API

# --- Tự viết Part 2 → Part 6 (5 Part), mỗi Part 1 request OpenAI liên tiếp ---
STORY_PARTS = (2, 3, 4, 5, 6)   # Part 1 là bài gốc trên Facebook
LAST_PART = STORY_PARTS[-1]     # Part cuối = THE END
STORY_MIN_WORDS = 2000          # mỗi Part tối thiểu 2.000 từ
STORY_TARGET_WORDS = 2500       # mục tiêu ~2.000–3.000 từ
ENABLE_STORY_CONTINUATION = True
OPENAI_MODEL = "gpt-6-luna"     # model Luna mới nhất của OpenAI (hỗ trợ reasoning_effort=none)
# Giá OpenAI (USD / 1 triệu token) để ước tính chi tiêu báo về dashboard. Đổi được qua Railway nếu giá thay đổi.
OPENAI_PRICE_IN_PER_1M = float(os.getenv("OPENAI_PRICE_IN_PER_1M", "0.10") or 0.10)
OPENAI_PRICE_OUT_PER_1M = float(os.getenv("OPENAI_PRICE_OUT_PER_1M", "0.50") or 0.50)
_cost_lock = threading.Lock()
_cost_pending_usd = 0.0  # chi phí OpenAI đã tiêu nhưng chưa báo về dashboard


def _track_openai_cost(usage):
    """Cộng dồn chi phí 1 lần gọi OpenAI (từ usage trả về)."""
    global _cost_pending_usd
    try:
        pin = int((usage or {}).get("prompt_tokens", 0) or 0)
        pout = int((usage or {}).get("completion_tokens", 0) or 0)
    except Exception:
        return
    c = pin * OPENAI_PRICE_IN_PER_1M / 1_000_000 + pout * OPENAI_PRICE_OUT_PER_1M / 1_000_000
    if c > 0:
        with _cost_lock:
            _cost_pending_usd += c


def _flush_openai_cost():
    """Lấy & reset chi phí tích lũy để gửi 1 lần về dashboard (tránh đếm trùng)."""
    global _cost_pending_usd
    with _cost_lock:
        c = _cost_pending_usd
        _cost_pending_usd = 0.0
    return round(c, 6)
OPENAI_MAX_OUTPUT_TOKENS = 5500  # đủ cho 2.000–3.000 từ/Part (mỗi câu 1 dòng)
OPENAI_TIMEOUT_SECONDS = 600
OPENAI_PART_RETRIES = 1  # Không tự lặp request có thể đã bị tính phí  # chỉ retry lỗi API/network/content rỗng; không regenerate nội dung ngắn

STORY_WRITING_RULES = """You are a professional storyteller and novelist, skilled in crafting emotionally resonant works of fiction, with a focus on character depth and the ability to deeply move a wide audience. You are a bestselling author known for your emotionally rich and insightful stories. Your writing style is rich, flowing. You never write in short AI-style fragments.

You are continuing the ORIGINAL STORY (Part 1) in five more parts: Part 2, Part 3, Part 4, Part 5 and Part 6. Write ONLY the part requested in the CURRENT TASK.

REQUIREMENTS
• Part 2 must begin by continuing the sequence of events already provided in Part 1. Every later part continues directly from the previous part.
• At the beginning of the part, use a consistent header line in exactly this format: "Part [number] – [Title]" (for example: "Part 3 – The Letter in the Drawer").
• Employ a natural, engaging novelistic writing style.
• Focus on character development, emotional depth, interpersonal relationships, personal growth, elements of mystery, and meaningful storytelling.
• Maintain reader suspense and curiosity without resorting to elements such as mistreatment, cruelty, threats, excessive violence, or cheap, sensationalist shock tactics. Avoid plotlines involving extreme revenge, public shaming, unrealistic scenarios, or the abuse of power. Ensure that events unfold in a credible manner, rooted in a solid emotional foundation.
• Build tension through dialogue, hidden secrets, unexpected discoveries, and character decisions, rather than relying on direct, aggressive confrontations.
• Sustain an engaging pace that appeals to a broad audience.
• Employ vivid descriptions, authentic dialogue, and emotionally resonant storytelling.
• Length: approximately 2,000–3,000 words for this part. NEVER finish below 2,000 words.
• Preserve 100% of Part 1's characters, relationships, events, timeline, personalities, and story logic, and stay consistent with every earlier part supplied above.
• Follow the STORY PLAN (if provided) so every clue and revelation connects logically to the final resolution. Never print the plan.
• Maintain a tone suitable for all ages, appropriate for mainstream publishing platforms, and compliant with safety standards for advertiser-friendly content.
• FORMAT: Each sentence on a separate line, with line spacing (one blank line) between the sentences.
• Write the story only, without explanations or commentary.
• IMPORTANT: Do NOT write any END OF PART line, NEXT line, THE END line, Facebook CTA, comment/like/share request, or other ending marker. The program will append the correct ending line (in bold) only after the part has been fully generated.
"""

# Vai trò từng Part theo cấu trúc truyện
PART_ROLES = {
    2: "Deepen emotional connections and reveal the first meaningful secret.",
    3: "Complicate relationships through unexpected but believable discoveries.",
    4: "Reveal a major hidden truth that changes the characters' understanding of the past.",
    5: "Reach the emotional climax through a difficult, meaningful choice, ending with powerful anticipation.",
    6: "Resolve everything with an emotionally rewarding, unforgettable happy ending.",
}

PART_ENDINGS = {
    2: '–END OF PART 2–CLICK "NEXT" AT THE BOTTOM OF THE PAGE TO CONTINUE READING',
    3: '–END OF PART 3–CLICK "NEXT" AT THE BOTTOM OF THE PAGE TO CONTINUE READING',
    4: '–END OF PART 4–CLICK "NEXT" AT THE BOTTOM OF THE PAGE TO CONTINUE READING',
    5: '–END OF PART 5–CLICK "NEXT" AT THE BOTTOM OF THE PAGE TO CONTINUE READING',
    6: '–THE END–PLEASE COMMENT "YES," AND LIKE AND SHARE THIS POST ON FACEBOOK TO GIVE US THE MOTIVATION TO SHARE EVEN MORE STORIES',
}
# Dòng thêm (không in đậm) ngay sau câu kết của Part cuối.
PART_AFTER_ENDING = {
    6: "Share your thoughts or feedback to motivate us to create more stories ♥️",
}


def _ending_block(n):
    """Câu kết IN ĐẬM (**...**) + dòng thêm nếu có; dùng chung cho TXT và web."""
    text = "**" + PART_ENDINGS[n] + "**"
    if PART_AFTER_ENDING.get(n):
        text += "\n\n" + PART_AFTER_ENDING[n]
    return text


# Railway (không bắt buộc): LINK_LABEL = chữ đứng trước mỗi link truyện trong tin Telegram. {n} = số Part.
#   Bỏ trống  -> "PART 2: https://..."  (như cũ, link cùng dòng)
#   Ví dụ LINK_LABEL="READ FULL PART {n} HERE:" -> dòng "READ FULL PART 2 HERE:" rồi link ở dòng dưới.
LINK_LABEL = os.getenv("LINK_LABEL", "").strip().strip('"').strip("'").strip()

# LINK_PREFIX = chuỗi chèn NGAY TRƯỚC link gốc khi gửi Telegram.
#   Mặc định (không khai biến): "https://l.facebook.com/l.php?u=" -> link gửi đi thành
#   "https://l.facebook.com/l.php?u=https://dailyspark.treeiq.biz/blog/..."
#   Muốn gửi link gốc, đặt LINK_PREFIX trên Railway thành để trống (giá trị rỗng, không xóa biến).
LINK_PREFIX_DEFAULT = "https://l.facebook.com/l.php?u="
LINK_PREFIX = os.getenv("LINK_PREFIX", LINK_PREFIX_DEFAULT).strip().strip('"').strip("'").strip()


def _wrap_url(url):
    """Chèn LINK_PREFIX trước link gốc (nếu có khai và chưa được chèn sẵn)."""
    u = str(url or "")
    if LINK_PREFIX and u and not u.startswith(LINK_PREFIX):
        return LINK_PREFIX + u
    return u


def _link_lines(urls):
    """Khối link truyện gửi Telegram theo LINK_LABEL (urls: {số Part: link})."""
    if not LINK_LABEL:
        return "\n".join(f"PART {n}: {_wrap_url(urls[n])}" for n in STORY_PARTS)
    return "\n".join(f"{LINK_LABEL.replace('{n}', str(n))}\n{_wrap_url(urls[n])}" for n in STORY_PARTS)


def _part_label(n):
    """Nhãn Part: Part cuối có (THE END)."""
    return f"PART {n} (THE END)" if n == LAST_PART else f"PART {n}"



# Để trống [] = theo dõi TẤT CẢ Page bạn quản lý.
# Railway: INCLUDE_PAGE_NAMES="Page A;Page B" để chỉ theo dõi vài Page (bỏ trống = tất cả).
INCLUDE_PAGE_NAMES = [x.strip() for x in re.split(r"[;\n]+", os.getenv("INCLUDE_PAGE_NAMES", "")) if x.strip()]

# Mã Page (KHÔNG BẮT BUỘC) — ai muốn đánh số để dễ nhận biết thì khai trong env:
#   PAGE_NUMBERS="Tên Page A=1;Tên Page B=2;..."
#   WEB_PUBLISH_PAGES="all"   (mặc định all = MỌI Page đều đăng web; hoặc liệt kê mã "1,6,15")
PAGE_NUMBER_BY_NAME = {}
for _item in re.split(r"[;\n]+", os.getenv("PAGE_NUMBERS", "")):
    _name, _, _num = _item.rpartition("=")
    if _name.strip() and _num.strip().isdigit():
        PAGE_NUMBER_BY_NAME[_name.strip()] = int(_num.strip())
# Mặc định "all": mọi Page (có hay không có mã số) đều tự đăng web sau khi đủ 3 TXT. Muốn giới hạn: WEB_PUBLISH_PAGES="1,6,15".
_web_publish_raw = os.getenv("WEB_PUBLISH_PAGES", "all").strip().lower()
WEB_PUBLISH_ALL_PAGES = _web_publish_raw in ("", "all", "*")
WEB_PUBLISH_PAGE_NUMBERS = set() if WEB_PUBLISH_ALL_PAGES else {int(x) for x in re.findall(r"\d+", _web_publish_raw)}


def _web_publish_allowed(page_number):
    if WEB_PUBLISH_ALL_PAGES:
        return True  # "all": mọi Page đều đăng, kể cả Page không đánh số
    return page_number is not None and page_number in WEB_PUBLISH_PAGE_NUMBERS


def _page_number_or_none(page_name, page_id):
    """Như _page_number nhưng trả None nếu Page chưa gán mã (không làm hỏng vòng quét)."""
    try:
        return _page_number(page_name, page_id)
    except ValueError:
        return None


def _page_number(page_name, page_id):
    # Tra theo tên Page trong PAGE_NUMBERS (không phân biệt hoa thường, khoảng trắng thừa).
    normalized = re.sub(r"\s+", " ", str(page_name or "")).strip().casefold()
    for name, number in PAGE_NUMBER_BY_NAME.items():
        if name.casefold() == normalized:
            return number
    raise ValueError(f"Chưa gán mã số cho Page {page_name!r} ({page_id}); không đăng sai tiêu đề")


# --- Page đặc biệt ---
# Page đặc biệt (không bắt buộc): bài MỚI của các Page này được viết truyện ngay, không cần đạt ngưỡng.
# Railway: INSTANT_PAGE_IDS="123456789012345" (nhiều Page ngăn cách bằng dấu phẩy). Bỏ trống = không có Page đặc biệt.
SPECIAL_INSTANT_PAGE_IDS = {x for x in re.findall(r"\d+", os.getenv("INSTANT_PAGE_IDS", ""))}
SPECIAL_BASELINE_FILE = "/data/special_instant_baseline_posts.json"

# Website: 
ENABLE_WEB_PUBLISH_TEST = os.getenv("ENABLE_WEB_PUBLISH_TEST", "true").lower() == "true"
ENABLE_AUTO_WEB_PUBLISH = False  # Chặn luồng web cũ; chỉ test qua API công khai cho Page 6
# Railway: SEND_STORY_TXT=true để gửi 3 file TXT ngay sau thông báo; false (mặc định) = ẩn.
SEND_STORY_TXT_TELEGRAM = os.getenv("SEND_STORY_TXT", "false").strip().lower() in ("1", "true", "yes", "on")
WEB_BASE_URL = ACTIVE_WEB_BASE_URL  # lấy từ WEB_API_URL
# Domain công khai của site (nơi người đọc vào). Để trống = dùng WEB_BASE_URL.
# Ví dụ: https://endlesschapters.idolsgift.com khi WEB_API_URL là https://endlesschapters.blogbio.app
WEB_PUBLIC_URL = os.getenv("WEB_PUBLIC_URL", "").strip().rstrip("/")
# Upload ảnh đại diện qua API công khai (token bsu_ do bên cung cấp web cấp). Trống = dùng cách admin cũ.
WEB_UPLOAD_TOKEN = _clean_env_token(os.getenv("WEB_UPLOAD_TOKEN", ""))
WEB_UPLOAD_URL = os.getenv("WEB_UPLOAD_URL", "https://storage.igallery.blog/api/v1/files").strip()
WEB_UPLOAD_WEBSITE = os.getenv("WEB_UPLOAD_WEBSITE", "").strip()  # trống = host của WEB_API_URL
# Chế độ API mới (tài liệu /api/posts + /api/series + storage). CHỈ bật cho website dùng API mới:
# bật khi có WEB_UPLOAD_TOKEN hoặc WEB_API_V2=true. Website khác giữ đúng logic cũ.
# Website đã xác nhận dùng API mới: bật MẶC ĐỊNH trong code, không cần chỉnh từng người.
# Thêm web khác (tên miền, cách nhau bằng dấu phẩy) bằng biến WEB_API_V2_HOSTS nếu cần.
WEB_API_V2_HOSTS = {h.strip().lower() for h in ("endlesschapters.blogbio.app," + os.getenv("WEB_API_V2_HOSTS", "")).split(",") if h.strip()}
_WEB_API_V2_ENV = os.getenv("WEB_API_V2", "").strip().lower()  # true/false ghi đè mặc định (để trống = theo web)


def _v2_default():
    """Mặc định API mới: biến WEB_API_V2 nếu có khai; không thì bật khi có token upload hoặc web nằm trong WEB_API_V2_HOSTS."""
    if _WEB_API_V2_ENV in ("1", "true", "yes", "on"):
        return True
    if _WEB_API_V2_ENV in ("0", "false", "no", "off"):
        return False
    if WEB_UPLOAD_TOKEN:
        return True
    return (urlparse(WEB_BASE_URL or "").hostname or "").lower() in WEB_API_V2_HOSTS


WEB_API_V2 = _v2_default()
# Chỉ Epic Stories (Page số 6) được phép thử đăng web; tất cả Page khác chỉ TXT.
# Tắt ngay bằng ENABLE_PAGE6_WEB_TEST=false trên Railway.
ENABLE_PAGE6_WEB_TEST = os.getenv("ENABLE_WEB_PUBLISH", os.getenv("ENABLE_PAGE6_WEB_TEST", "false")).strip().lower() in ("1", "true", "yes", "on")  # tên cũ vẫn dùng được
BIOBLOG_API_TOKEN = ACTIVE_WEB_TOKEN  # token tự lấy theo website đang dùng
PAGE6_TEST_MARKER = "/data/page6_web_test_one_post.json"
# Chỉ cho phép khôi phục lỗi validation HTTP 422 permalink thiếu của phiên bản cũ.
PAGE6_FIX_422_PERMALINK = os.getenv("PAGE6_FIX_422_PERMALINK", "true").strip().lower() in ("true", "1", "yes", "on")
PAGE6_CHAPTER_MODE = os.getenv("PAGE6_CHAPTER_MODE", "false").strip().lower() in ("1", "true", "yes", "on")
# Series (luồng normal): SERIES_MODE=true -> tìm series theo tên truyện trên web, chưa có thì tạo; mọi Part gắn series_id.
SERIES_MODE = os.getenv("SERIES_MODE", "false").strip().lower() in ("1", "true", "yes", "on")
SERIES_CATEGORY_ID = os.getenv("SERIES_CATEGORY_ID", "").strip()  # tùy chọn: ID danh mục cho series mới
PAGE6_TEST_MAX_AGE_HOURS = float(os.getenv("PAGE6_TEST_MAX_AGE_HOURS", "3"))  # nhận cả bài vừa đăng trước lúc deploy
# Sau khi 3 Part đã tạo xong mà bước nối chương / gửi link lỗi: thử lại sau N giây (an toàn, không tạo lại bài).
PAGE6_LINK_RETRY_SECONDS = int(os.getenv("PAGE6_LINK_RETRY_SECONDS", "300"))
WEB_BACKFILL_HOURS = float(os.getenv("WEB_BACKFILL_HOURS", "168"))  # bài cũ trong N giờ chưa có link web sẽ được đăng bù khi chạy lại

PUBLISH_PLATFORM = os.getenv("PUBLISH_PLATFORM", "bioblog").strip().lower()
if PUBLISH_PLATFORM not in ("bioblog", "wordpress"):
    raise ValueError("PUBLISH_PLATFORM phải là bioblog hoặc wordpress")
WP_BASE_URL = os.getenv("WP_BASE_URL", "https://storyly.chosouthrussianovcharka.com").rstrip("/")
WP_USERNAME = os.getenv("WP_USERNAME", "")
WP_APPLICATION_PASSWORD = os.getenv("WP_APPLICATION_PASSWORD", "")
WP_POSTS_PUBLIC = os.getenv("WP_POSTS_PUBLIC", "false").lower() == "true"
WEB_ADMIN_EMAIL = os.getenv("WEB_ADMIN_EMAIL", "")
WEB_ADMIN_PASSWORD = os.getenv("WEB_ADMIN_PASSWORD", "")
# Đường dẫn login tùy cấu hình website; cần xác minh trước khi bật publish.
WEB_LOGIN_PATH = os.getenv("WEB_LOGIN_PATH", "/login")
WEB_LOGIN_EMAIL_FIELD = os.getenv("WEB_LOGIN_EMAIL_FIELD", "email")
WEB_LOGIN_PASSWORD_FIELD = os.getenv("WEB_LOGIN_PASSWORD_FIELD", "password")
WEB_POST_IMAGE_URL = os.getenv("WEB_POST_IMAGE_URL", "")  # Chỉ fallback khi WEB_ALLOW_IMAGE_FALLBACK=true
WEB_ALLOW_IMAGE_FALLBACK = os.getenv("WEB_ALLOW_IMAGE_FALLBACK", "false").lower() == "true"
WEB_IMAGE_MAX_BYTES = 15 * 1024 * 1024
WEB_POSTS_PUBLIC = os.getenv("WEB_POSTS_PUBLIC", "true").lower() == "true"
WEB_UPDATE_METHOD = "PUT"
AUTHOR_CODE = os.getenv("AUTHOR_CODE", "").strip()
if not re.fullmatch(r"[0-9A-Za-z_-]{1,16}", AUTHOR_CODE):
    raise ValueError("AUTHOR_CODE không hợp lệ")
# Server ghép "author" vào cuối slug (slug = permalink + "-" + author).
# Dùng AUTHOR_CODE làm author để mọi link kết thúc bằng -<AUTHOR_CODE> (ví dụ ...say15-026).
# Đổi mã cá nhân chỉ cần đổi biến AUTHOR_CODE trên Railway.
# author gửi lên API phải là USERNAME của tài khoản người đăng trên web (cột Username, không có @), ví dụ "phi".
# Nếu không khớp, bài bị gán cho tài khoản chủ token. Slug lấy từ tiêu đề (đã chứa mã số AUTHOR_CODE).
AUTHOR_USERNAME = (os.getenv("AUTHOR_USERNAME", "").strip().lstrip("@") or AUTHOR_CODE)
if not re.fullmatch(r"[0-9A-Za-z_.-]{1,40}", AUTHOR_USERNAME):
    raise ValueError("AUTHOR_USERNAME không hợp lệ")
BIOBLOG_AUTHOR_USERNAME = AUTHOR_USERNAME
# Server tự thêm "-<author>" vào cuối slug; permalink gửi lên phải bỏ đoạn đó để mã số không bị lặp (...door15-026, không phải ...-026-026).
AUTHOR_SLUG_SUFFIX = "-" + re.sub(r"[^a-z0-9]+", "-", AUTHOR_USERNAME.lower()).strip("-")
PUBLISH_APPROVAL_POLL_SECONDS = 8
ENABLE_STORY_CACHE = os.getenv("ENABLE_STORY_CACHE", "true").lower() == "true"
STORY_CACHE_DIR = "/data/story_cache"


# Điều kiện thông báo (OR — chỉ cần đạt 1 trong các điều kiện là báo). Khai trong Railway:
#   ALERT_RULES="4000/0, 3000/50"   nghĩa là (>= 4000 views) HOẶC (>= 3000 views VÀ >= 50 comments)
#   COMMENT_ONLY_THRESHOLD=70       comments VƯỢT mốc này thì báo luôn, không cần xét views
def _parse_rules(raw, default):
    rules = []
    for item in re.split(r"[,;\n]+", raw or ""):
        nums = re.findall(r"\d+", item)
        if len(nums) >= 2:
            rules.append({"min_views": int(nums[0]), "min_comments": int(nums[1])})
        elif len(nums) == 1:
            rules.append({"min_views": int(nums[0]), "min_comments": 0})
    if (raw or "").strip() and not rules:
        print(f"[CONFIG-WARN] Ngưỡng {raw!r} sai định dạng (ví dụ đúng: 4000/0, 3000/50); dùng mặc định.", flush=True)
    return rules or default


def _env_int(name, default):
    value = os.getenv(name, "").strip()
    if not value:
        return default
    try:
        return int(float(value))
    except ValueError:
        print(f"[CONFIG-WARN] {name}={value!r} không phải số; dùng mặc định {default}.", flush=True)
        return default


THRESHOLD_RULES = _parse_rules(os.getenv("ALERT_RULES", ""),
                               [{"min_views": 4000, "min_comments": 0}, {"min_views": 3000, "min_comments": 50}])
COMMENT_ONLY_THRESHOLD = _env_int("COMMENT_ONLY_THRESHOLD", 70)

# Ngưỡng riêng theo LOẠI BÀI (không bắt buộc). Bỏ trống thì loại đó dùng ngưỡng chung ở trên.
#   ALERT_RULES_VIDEO="2000/0"  COMMENT_ONLY_VIDEO=1000   (video / reels)
#   ALERT_RULES_PHOTO="0/30"    COMMENT_ONLY_PHOTO=1000   (ảnh, album, bài chữ)
THRESHOLD_RULES_VIDEO = _parse_rules(os.getenv("ALERT_RULES_VIDEO", ""), THRESHOLD_RULES)
COMMENT_ONLY_THRESHOLD_VIDEO = _env_int("COMMENT_ONLY_VIDEO", COMMENT_ONLY_THRESHOLD)
THRESHOLD_RULES_PHOTO = _parse_rules(os.getenv("ALERT_RULES_PHOTO", ""), THRESHOLD_RULES)
COMMENT_ONLY_THRESHOLD_PHOTO = _env_int("COMMENT_ONLY_PHOTO", COMMENT_ONLY_THRESHOLD)
MEDIA_RULES_ENABLED = any(os.getenv(k, "").strip() for k in
                          ("ALERT_RULES_VIDEO", "COMMENT_ONLY_VIDEO", "ALERT_RULES_PHOTO", "COMMENT_ONLY_PHOTO"))
MEDIA_LABELS = {"video": "🎬 Video", "photo": "🖼️ Ảnh", "unknown": "❔ Không rõ"}


def _rules_for(kind):
    """Trả (danh sách điều kiện, mốc comments-only) theo loại bài."""
    if kind == "video":
        return THRESHOLD_RULES_VIDEO, COMMENT_ONLY_THRESHOLD_VIDEO
    if kind == "photo":
        return THRESHOLD_RULES_PHOTO, COMMENT_ONLY_THRESHOLD_PHOTO
    return THRESHOLD_RULES, COMMENT_ONLY_THRESHOLD


# Chỉ theo dõi các bài đăng trong N giờ gần nhất (Railway: ONLY_POSTS_NEWER_THAN_HOURS, mặc định 120)
ONLY_POSTS_NEWER_THAN_HOURS = _env_int("ONLY_POSTS_NEWER_THAN_HOURS", 120)
print(f"[CONFIG] Mã NV={os.getenv('AUTHOR_CODE', '').strip()} | ngưỡng={THRESHOLD_RULES} | comments>{COMMENT_ONLY_THRESHOLD} "
      f"| {ONLY_POSTS_NEWER_THAN_HOURS} giờ | gửi TXT={SEND_STORY_TXT_TELEGRAM}"
      + (f" | VIDEO={THRESHOLD_RULES_VIDEO}/>{COMMENT_ONLY_THRESHOLD_VIDEO} ẢNH={THRESHOLD_RULES_PHOTO}/>{COMMENT_ONLY_THRESHOLD_PHOTO}"
         if MEDIA_RULES_ENABLED else ""), flush=True)
# Bắt buộc gắn Railway Volume vào /data để không reset khi redeploy.
NEW_POST_CUTOFF_FILE = "/data/new_posts_since_utc.json"


def _load_or_create_new_post_cutoff():
    from pathlib import Path
    path = Path(NEW_POST_CUTOFF_FILE)
    if path.exists():
        with path.open(encoding="utf-8") as f:
            payload = json.load(f)
        stamp = datetime.fromisoformat(payload["since_utc"].replace("Z", "+00:00"))
        if stamp.tzinfo is None:
            raise ValueError("Mốc lọc bài mới phải có timezone UTC")
        return stamp.astimezone(timezone.utc)
    path.parent.mkdir(parents=True, exist_ok=True)
    stamp = datetime.now(timezone.utc)
    temp = path.with_name(path.name + ".tmp")
    with temp.open("w", encoding="utf-8") as f:
        json.dump({"since_utc": stamp.isoformat()}, f)
        f.flush()
        os.fsync(f.fileno())
    os.replace(temp, path)
    print(f"[NEW-POSTS] Đã thiết lập mốc bắt đầu: {stamp.isoformat()}; bỏ qua bài đăng trước mốc.")
    return stamp


NEW_POSTS_SINCE_UTC = _load_or_create_new_post_cutoff()


# --- Phát hiện "dựng đứng" (viral spike) dựa trên tốc độ tăng views ---
# Railway Variable: ENABLE_SPIKE_ALERT=true để BẬT, false để TẮT.
# Mặc định false để không tự phát sinh cảnh báo ngoài ý muốn sau khi deploy.
ENABLE_SPIKE_ALERT = os.getenv("ENABLE_SPIKE_ALERT", "true").strip().lower() in ("1", "true", "yes", "on")
# Thuật toán "ĐANG DỰNG ĐỨNG": so TỐC ĐỘ tăng views hiện tại với TỐC ĐỘ NỀN của chính bài đó
# (không dùng số tuyệt đối, nên bắt được cả bài nhỏ). Có thể chỉnh bằng biến Railway nếu cần:
VERTICAL_SHORT_MINUTES = float(os.getenv("VERTICAL_SHORT_MINUTES", "30"))     # cửa sổ tốc độ hiện tại
VERTICAL_BASE_MAX_MINUTES = float(os.getenv("VERTICAL_BASE_MAX_MINUTES", "360"))  # tốc độ nền: tới 6 giờ trước
VERTICAL_BASE_MIN_SPAN = float(os.getenv("VERTICAL_BASE_MIN_SPAN", "60"))     # nền phải có ít nhất 60 phút dữ liệu
VERTICAL_MIN_RATIO = float(os.getenv("VERTICAL_MIN_RATIO", "3"))              # tốc độ hiện tại >= 3 lần tốc độ nền
VERTICAL_MIN_RATE = float(os.getenv("VERTICAL_MIN_RATE", "5"))                # và >= 5 views/phút (300 views/giờ); bài tăng chậm hơn không tính là dựng
VERTICAL_SUSTAIN_MINUTES = float(os.getenv("VERTICAL_SUSTAIN_MINUTES", "20")) # giữ được >= 20 phút mới báo
VERTICAL_MIN_VIEWS = int(os.getenv("VERTICAL_MIN_VIEWS", "1000"))             # chỉ báo khi bài đã có >= 1.000 views
VERTICAL_STALE_MINUTES = 25   # Facebook cập nhật views theo đợt: số đứng yên tới 25 phút chưa coi là "chậm lại"
# Bài dựng đứng (chưa có link) được xử lý như BÀI ĐANG LÊN luôn: viết truyện + đăng web + báo kèm link,
# KHÔNG đợi đủ ngưỡng views/comments. Mặc định TẮT — ai cần mới bật (dashboard hoặc biến Railway).
VERTICAL_TRIGGERS_ALERT = os.getenv("VERTICAL_TRIGGERS_ALERT", "false").strip().lower() in ("1", "true", "yes", "on")
VERTICAL_ALERT_MIN_RATE_PER_HOUR = 240   # tốc độ tối thiểu để tính là BÀI ĐANG LÊN (views/giờ)
VIEW_HISTORY_KEEP_MINUTES = VERTICAL_SHORT_MINUTES + VERTICAL_BASE_MAX_MINUTES + 30
VIEW_HISTORY_FILE = "/data/view_history_v2.json"  # v2: chỉ chứa số của metric views chính (bỏ lịch sử cũ lẫn metric dự phòng)
STORY_COMPLETED_FILE = "/data/story_completed_posts.json"
STORY_CLAIMED_FILE = "/data/story_claimed_posts.json"
STORY_PROGRESS_DIR = "/data/story_progress"
LINKED_RECHECK_SECONDS = 1800  # bài ĐÃ có link: 30 phút mới kiểm tra lại (trước đây 1 phút) để giảm chi phí
STORY_RETRY_SECONDS = 60  # thử lại sau 60 giây để không phải chờ 15 phút
# Mỗi lần viết truyện lỗi là tốn tiền OpenAI: lùi dần (60s, 2p, 4p, ...) và DỪNG hẳn sau STORY_MAX_ATTEMPTS lần.
STORY_MAX_ATTEMPTS = int(os.getenv("STORY_MAX_ATTEMPTS", "5"))
STORY_RETRY_MAX_SECONDS = int(os.getenv("STORY_RETRY_MAX_SECONDS", "900"))
ERROR_ONCE_FILE = "/data/error_once_keys.json"
ENABLE_PAID_GENERATION = True  # chỉ đánh dấu sau khi TXT đủ Part 2+3+4 đã gửi thành công

# --- Retry khi gặp lỗi mạng tạm thời ---
MAX_RETRIES = 5
RETRY_BACKOFF_SECONDS = 3  # 3s, 6s, 9s...; cộng thêm retry ở HTTP adapter

# --- Batch API ---
# Mỗi bài viết cần 3 sub-request: 2 request insights riêng biệt (giữ cơ chế
# fallback metric để không mất dữ liệu nếu 1 metric không áp dụng được cho
# bài đó) + 1 request lấy message/comments/link. 16 bài x 3 = 48, dưới giới
# hạn tối đa 50 sub-request/batch của Facebook.
POSTS_PER_BATCH = 16
METRIC_FALLBACKS = ["post_media_view", "post_total_media_view_unique"]

# --- Cảnh báo token sắp hết hạn ---
TOKEN_EXPIRY_WARNING_DAYS = 5

CHECK_INTERVAL_SECONDS = 60  # vòng quét nhanh; từng bài được adaptive polling để giảm tải Graph API
POST_POLL_NEAR_SECONDS = 60
POST_POLL_WARM_SECONDS = 120
POST_POLL_COLD_SECONDS = 300
MANAGED_PAGES_CACHE_SECONDS = 600
POSTS_PAGE_LIMIT = 100
POSTS_MAX_PAGES = 20

GRAPH_API_VERSION = "v20.0"
NOTIFIED_FILE = "/data/notified_posts.json"
# ==============================================================

GRAPH_URL = f"https://graph.facebook.com/{GRAPH_API_VERSION}"
URL_PATTERN = re.compile(r"https?://", re.IGNORECASE)


# ==================== RETRY HELPER ====================
def _build_http_session():
    # Retry cả lỗi connect/read và HTTP tạm thời. POST được phép retry vì các POST
    # Facebook ở đây chỉ là Batch API đọc dữ liệu; Telegram/OpenAI vẫn có retry riêng.
    retry = Retry(
        total=3,
        connect=3,
        read=3,
        status=3,
        backoff_factor=1.5,
        status_forcelist=(429, 500, 502, 503, 504),
        allowed_methods=frozenset(("GET", "POST")),
        raise_on_status=False,
    )
    adapter = HTTPAdapter(max_retries=retry, pool_connections=20, pool_maxsize=20)
    session = requests.Session()
    session.mount("https://", adapter)
    session.mount("http://", adapter)
    return session

HTTP_SESSION = _build_http_session()

def api_get(url, params=None, timeout=20):
    """GET có nhiều lớp retry; chỉ raise sau khi đã thử hết."""
    last_exc = None
    for attempt in range(1, MAX_RETRIES + 1):
        try:
            return HTTP_SESSION.get(url, params=params, timeout=(10, timeout))
        except requests.exceptions.RequestException as e:
            last_exc = e
            print(f"[CẢNH BÁO] GET lỗi mạng (vòng {attempt}/{MAX_RETRIES}): {e}")
            if attempt < MAX_RETRIES:
                time.sleep(min(RETRY_BACKOFF_SECONDS * attempt, 20))
    raise last_exc

def api_post(url, data=None, timeout=30):
    """POST có nhiều lớp retry; dùng cho Facebook Batch/Telegram text."""
    last_exc = None
    for attempt in range(1, MAX_RETRIES + 1):
        try:
            return HTTP_SESSION.post(url, data=data, timeout=(10, timeout))
        except requests.exceptions.RequestException as e:
            last_exc = e
            print(f"[CẢNH BÁO] POST lỗi mạng (vòng {attempt}/{MAX_RETRIES}): {e}")
            if attempt < MAX_RETRIES:
                time.sleep(min(RETRY_BACKOFF_SECONDS * attempt, 20))
    raise last_exc


def meets_threshold(views: int, comments: int, kind: str = "unknown") -> bool:
    rules, comment_only = _rules_for(kind)
    if comments > comment_only:
        return True
    for rule in rules:
        if views >= rule["min_views"] and comments >= rule["min_comments"]:
            return True
    return False


# -------------------- Lưu/đọc trạng thái đã báo --------------------
def load_notified():
    if os.path.exists(NOTIFIED_FILE):
        try:
            with open(NOTIFIED_FILE, "r", encoding="utf-8") as f:
                return set(json.load(f))
        except Exception:
            return set()
    return set()


_FILE_WRITE_LOCK = threading.RLock()


def _atomic_json_write(path, data):
    """Ghi JSON an toàn khi nhiều luồng cùng ghi: ghi file tạm rồi đổi tên (không bao giờ ra file hỏng)."""
    with _FILE_WRITE_LOCK:
        os.makedirs(os.path.dirname(path) or ".", exist_ok=True)
        tmp = f"{path}.{threading.get_ident()}.tmp"
        with open(tmp, "w", encoding="utf-8") as f:
            json.dump(data, f, ensure_ascii=False, indent=2)
        os.replace(tmp, path)


def save_notified(notified_set):
    try:
        _atomic_json_write(NOTIFIED_FILE, sorted(list(notified_set)))
    except Exception as e:
        print(f"[LỖI] Không lưu được {NOTIFIED_FILE}: {e}")


already_notified = load_notified()

def load_special_baseline():
    if os.path.exists(SPECIAL_BASELINE_FILE):
        try:
            with open(SPECIAL_BASELINE_FILE, "r", encoding="utf-8") as f:
                return set(str(x) for x in json.load(f))
        except Exception:
            return set()
    return set()

def save_special_baseline(items):
    try:
        os.makedirs(os.path.dirname(SPECIAL_BASELINE_FILE) or ".", exist_ok=True)
        tmp = SPECIAL_BASELINE_FILE + ".tmp"
        with open(tmp, "w", encoding="utf-8") as f:
            json.dump(sorted(items), f, ensure_ascii=False)
            f.flush()
            os.fsync(f.fileno())
        os.replace(tmp, SPECIAL_BASELINE_FILE)
    except Exception as e:
        print(f"[LỖI] Không lưu được {SPECIAL_BASELINE_FILE}: {e}")

special_baseline_posts = load_special_baseline()
_special_baseline_ready = bool(special_baseline_posts)

def load_story_completed():
    if os.path.exists(STORY_COMPLETED_FILE):
        try:
            with open(STORY_COMPLETED_FILE, "r", encoding="utf-8") as f:
                return set(json.load(f))
        except Exception:
            return set()
    return set()

def save_story_completed(items):
    try:
        _atomic_json_write(STORY_COMPLETED_FILE, sorted(list(items)))
    except Exception as e:
        print(f"[LỖI] Không lưu được {STORY_COMPLETED_FILE}: {e}")

story_completed = load_story_completed()

def _load_keys(path):
    try:
        with open(path, "r", encoding="utf-8") as f:
            return set(json.load(f))
    except (OSError, ValueError, TypeError):
        return set()

def _save_keys(path, keys):
    os.makedirs(os.path.dirname(path), exist_ok=True)
    temp = path + ".tmp"
    with open(temp, "w", encoding="utf-8") as f:
        json.dump(sorted(keys), f, ensure_ascii=False)
        f.flush()
        os.fsync(f.fileno())
    os.replace(temp, path)

story_claimed = _load_keys(STORY_CLAIMED_FILE)
error_once_keys = _load_keys(ERROR_ONCE_FILE)

# already_spike_notified không dùng set riêng nữa -> lưu chung vào already_notified
# với tiền tố "spike_" để không bị mất khi restart (trước đây chỉ lưu trong bộ nhớ).


# -------------------- Lưu/đọc lịch sử views (spike detection) --------------------
def load_view_history():
    if os.path.exists(VIEW_HISTORY_FILE):
        try:
            with open(VIEW_HISTORY_FILE, "r", encoding="utf-8") as f:
                return json.load(f)
        except Exception:
            return {}
    return {}


def save_view_history(history: dict):
    try:
        os.makedirs(os.path.dirname(VIEW_HISTORY_FILE) or ".", exist_ok=True)
        with open(VIEW_HISTORY_FILE, "w", encoding="utf-8") as f:
            json.dump(history, f, ensure_ascii=False, indent=2)
    except Exception as e:
        print(f"[LỖI] Không lưu được {VIEW_HISTORY_FILE}: {e}")


view_history = load_view_history()


# Thông tin lần đo gần nhất, chỉ dùng để giải thích cảnh báo; không ảnh hưởng checkpoint.
spike_evidence = {}
_vertical_since = {}   # post_id -> thời điểm (epoch) bắt đầu thỏa điều kiện dựng đứng
_vertical_miss = {}    # post_id -> số lần trượt liên tiếp (cho phép trượt 1 lần do Facebook cập nhật số theo đợt)
_vertical_base = {}    # post_id -> tốc độ nền CHỐT lúc bắt đầu dựng (so với lúc trước khi dựng, không bị chính đợt dựng kéo lên)
_vertical_last = {}    # post_id -> (vs, ratio) lần đo có số mới gần nhất (dùng khi Facebook chưa cập nhật số)


def _sample_epoch(stamp):
    if isinstance(stamp, (int, float)):
        return float(stamp)
    dt = datetime.fromisoformat(str(stamp))
    return dt.timestamp()


def _slope_per_minute(points):
    """Tốc độ views/phút bằng đường thẳng khớp qua nhiều mẫu (bình phương tối thiểu),
    để một lần Facebook trả số giật không làm báo nhầm."""
    if len(points) < 2:
        return None
    n = len(points)
    mx = sum(t for t, _ in points) / n
    my = sum(v for _, v in points) / n
    den = sum((t - mx) ** 2 for t, _ in points)
    if den <= 0:
        return None
    return sum((t - mx) * (v - my) for t, v in points) / den


def _steady_growth(points, max_share=0.6):
    """Tăng LIÊN TỤC: >= 2 lần tăng và không lần tăng nào chiếm > 60% tổng lượng tăng của đoạn.
    Một cú nhảy đơn lẻ (đổi metric, Facebook giật số) không phải dựng đứng."""
    steps = [b[1] - a[1] for a, b in zip(points, points[1:]) if b[1] > a[1]]
    total = sum(steps)
    return len(steps) >= 2 and total > 0 and max(steps) <= max_share * total


def record_and_check_spike(post_id: str, current_views, now: datetime):
    """Ghi mẫu views và kiểm tra bài có ĐANG DỰNG ĐỨNG không.

    Vs = tốc độ 30 phút gần nhất, Vb = tốc độ nền (30 phút → 6 giờ trước, hoặc từ lúc có dữ liệu).
    Dựng đứng khi Vs >= VERTICAL_MIN_RATE views/phút VÀ Vs >= VERTICAL_MIN_RATIO × Vb,
    giữ liên tục >= VERTICAL_SUSTAIN_MINUTES phút (qua ít nhất 2 lần đo).
    """
    post_id = str(post_id)
    spike_evidence.pop(post_id, None)
    if current_views is None:
        return False
    current_views = int(current_views)
    now_ts = now.timestamp()
    # Lần đo dùng metric dự phòng ("người xem" ~ 1/2 views) -> KHÔNG ghi, không so (tránh nhảy số giả).
    if _views_metric.get(post_id, 0) != 0:
        return False
    # Số TỤT so với lần trước (Facebook trả số lỗi) -> bỏ qua lần đo này.
    _hist = view_history.get(post_id) or []
    try:
        if _hist and current_views < int(_hist[-1][1]) * 0.98:
            return False
    except (ValueError, TypeError, IndexError):
        pass

    samples = []
    for entry in view_history.get(post_id, []):
        try:
            ts, value = _sample_epoch(entry[0]), int(entry[1])
        except (ValueError, TypeError, IndexError, OverflowError):
            continue
        age_min = (now_ts - ts) / 60
        if 0 <= age_min <= VIEW_HISTORY_KEEP_MINUTES and value >= 0:
            samples.append((ts, value))
    samples.sort()
    samples.append((now_ts, current_views))

    # Lưu gọn: giữ đủ mẫu trong 60 phút gần nhất, cũ hơn thì 1 mẫu / 5 phút.
    kept, last_bucket = [], None
    for ts, value in samples:
        if (now_ts - ts) / 60 <= 60:
            kept.append((ts, value))
            continue
        bucket = int(ts // 300)
        if bucket != last_bucket:
            kept.append((ts, value))
            last_bucket = bucket
    view_history[post_id] = [[round(ts), value] for ts, value in kept]

    # Facebook thường cập nhật views theo đợt (vài phút đến ~20 phút): chỉ dùng các mẫu mà số views THAY ĐỔI,
    # tránh đoạn "đứng yên" giả làm tốc độ tụt rồi lại vọt.
    pts = []
    for ts, value in kept:
        if not pts or value != pts[-1][1]:
            pts.append((ts, value))
    fresh = pts[-1][0] == now_ts
    stale_min = (now_ts - pts[-1][0]) / 60
    stale_hold = False
    if not fresh and post_id in _vertical_since and stale_min <= VERTICAL_STALE_MINUTES:
        # Lần đo này Facebook chưa cập nhật số: KHÔNG đánh giá lại (không tính trượt, cũng không tính đạt).
        # Chỉ giữ trạng thái nếu lần có số mới gần nhất vẫn đang dựng.
        if _vertical_miss.get(post_id) or post_id not in _vertical_last:
            return False
        vs, ratio = _vertical_last[post_id]
        vb = _vertical_base.get(post_id, 0.3)
        hit = stale_hold = True
    else:
        win = VERTICAL_SHORT_MINUTES
        short = [((ts - now_ts) / 60, v) for ts, v in pts if (now_ts - ts) / 60 <= win]
        if len(short) < 3:  # cập nhật thưa: nới cửa sổ tốc độ hiện tại lên tối đa 60 phút
            win = 2 * VERTICAL_SHORT_MINUTES
            short = [((ts - now_ts) / 60, v) for ts, v in pts if (now_ts - ts) / 60 <= win]
        base = [((ts - now_ts) / 60, v) for ts, v in pts
                if win <= (now_ts - ts) / 60 <= win + VERTICAL_BASE_MAX_MINUTES]
        short_span = (short[-1][0] - short[0][0]) if len(short) >= 2 else 0
        base_span = (base[-1][0] - base[0][0]) if len(base) >= 2 else 0
        if len(short) < 3 or short_span < 10 or len(base) < 2 or base_span < VERTICAL_BASE_MIN_SPAN:
            if post_id not in _vertical_since:
                return False  # chưa đủ dữ liệu để so
            # Đang trong đợt dựng mà thiếu mẫu: giữ trạng thái tới khi đủ dữ liệu / hết hạn đứng yên.
            if stale_min > VERTICAL_STALE_MINUTES:
                _vertical_since.pop(post_id, None)
                _vertical_base.pop(post_id, None)
            return False

        vs = _slope_per_minute(short) or 0.0
        vb = max(_slope_per_minute(base) or 0.0, 0.3)  # sàn 0,3 views/phút để bài gần như đứng im không bị chia cho ~0
        if post_id in _vertical_since and post_id in _vertical_base:
            vb = _vertical_base[post_id]  # đang trong đợt dựng: so với tốc độ nền trước khi dựng
        ratio = vs / vb
        # Đoạn cuối vẫn phải đang tăng nhanh: loại cú giật ngắn đã qua (vẫn nằm trong cửa sổ).
        # Ưu tiên ~6 phút cuối; Facebook cập nhật thưa thì dùng 3 lần đổi số gần nhất.
        tail = [p for p in short if p[0] >= -6]
        if len(tail) < 2 or (tail[-1][0] - tail[0][0]) < 4:
            tail = short[-3:]
        vt = _slope_per_minute(tail) if len(tail) >= 2 and (tail[-1][0] - tail[0][0]) >= 4 else vs
        hit = (vs >= VERTICAL_MIN_RATE and ratio >= VERTICAL_MIN_RATIO
               and (vt or 0) >= max(VERTICAL_MIN_RATE, 0.5 * vs, VERTICAL_MIN_RATIO * vb * 0.7)
               and _steady_growth(short))
        if hit:
            _vertical_last[post_id] = (vs, ratio)

    if hit:
        if not stale_hold:
            _vertical_miss.pop(post_id, None)
        if post_id not in _vertical_since:
            _vertical_since[post_id] = now_ts
            _vertical_base[post_id] = vb
    else:
        misses = _vertical_miss.get(post_id, 0) + 1
        _vertical_miss[post_id] = misses
        if misses >= 2 or post_id not in _vertical_since:
            _vertical_since.pop(post_id, None)
            _vertical_base.pop(post_id, None)
            _vertical_last.pop(post_id, None)
        return False

    held_min = ((pts[-1][0] if stale_hold else now_ts) - _vertical_since[post_id]) / 60
    if current_views < VERTICAL_MIN_VIEWS:
        # Vẫn theo dõi để tính thời gian giữ, nhưng chưa báo khi bài còn ít views.
        print(f"[VERTICAL] {post_id}: đang dựng ({ratio:.1f} lần) nhưng mới {current_views} views < {VERTICAL_MIN_VIEWS}; chưa báo.")
        return False
    print(f"[VERTICAL] {post_id}: views={current_views} | tốc độ={vs * 60:.0f}/giờ | nền={vb * 60:.0f}/giờ "
          f"| gấp {ratio:.1f} lần | đã giữ {held_min:.0f}/{VERTICAL_SUSTAIN_MINUTES:.0f} phút")
    if held_min < VERTICAL_SUSTAIN_MINUTES:
        return False

    spike_evidence[post_id] = {
        "rate_per_hour": round(vs * 60),
        "base_per_hour": round(vb * 60),
        "ratio": round(ratio, 1),
        "held_minutes": round(held_min),
    }
    return True


# -------------------- Telegram --------------------
TELEGRAM_GROUP_LOCK = threading.RLock() 

def _send_telegram_message_unlocked(text: str):
    url = f"https://api.telegram.org/bot{TELEGRAM_BOT_TOKEN}/sendMessage"
    try:
        resp = api_post(url, data={"chat_id": TELEGRAM_CHAT_ID, "text": text})
        if resp.status_code != 200:
            print(f"[LỖI] Gửi Telegram thất bại: {resp.text}")
            return False
        return bool(resp.json().get("ok"))
    except Exception as e:
        print(f"[LỖI] Gửi Telegram thất bại (mạng): {e}")
        return False


# ==================== BẢNG QUẢN LÝ (DASHBOARD) — TÙY CHỌN ====================
# Bot gửi báo cáo (đang chạy, bài đạt ngưỡng, truyện, link web, lỗi) về trang quản lý chung.
# Điền 2 dòng dưới MỘT LẦN trong code (hoặc khai biến Railway DASHBOARD_URL / DASHBOARD_KEY).
# Bỏ trống = tắt hoàn toàn, bot chạy y như cũ. Trang quản lý lỗi/tắt cũng KHÔNG ảnh hưởng bot.
DASHBOARD_URL_DEFAULT = "https://bot-dashboard-production-af6e.up.railway.app"
DASHBOARD_KEY_DEFAULT = "99eb222774dc7aafc4096f46fac41dad3d4bb5c8637aba2e"   # = INGEST_KEY của dashboard
DASHBOARD_URL = (os.getenv("DASHBOARD_URL") or DASHBOARD_URL_DEFAULT).strip().strip('"').rstrip("/")
DASHBOARD_KEY = (os.getenv("DASHBOARD_KEY") or DASHBOARD_KEY_DEFAULT).strip().strip('"')
DASHBOARD_ON = bool(DASHBOARD_URL and DASHBOARD_KEY)
_DASH_MAX = 1000
_dash_buf = []
_dash_lock = threading.Lock()
_dash_last = {}
_DASH_STARTED = datetime.now(timezone.utc).isoformat()


def _dash_emp():
    return (os.getenv("AUTHOR_CODE") or "").strip() or (os.getenv("RAILWAY_PROJECT_NAME") or "unknown")


def _dash_event(etype, **data):
    """Đưa 1 sự kiện vào hàng gửi. Không bao giờ chặn/làm lỗi bot."""
    if not DASHBOARD_ON:
        return
    try:
        ev = {"type": etype, "ts": datetime.now(timezone.utc).isoformat(), "emp": _dash_emp()}
        ev.update(data)
        with _dash_lock:
            _dash_buf.append(ev)
            if len(_dash_buf) > _DASH_MAX:
                del _dash_buf[: len(_dash_buf) - _DASH_MAX]
    except Exception:
        pass


def _dash_alert_fields(alert_text):
    out = {}
    for line in str(alert_text or "").split("\n"):
        m = re.match(r"\s*(Views|Comments|Link):\s*(.+)$", line)
        if m:
            out[m.group(1).lower()] = m.group(2).strip()
    return out


def _dash_qualified(page_name, post_id, caption, alert_text):
    f = _dash_alert_fields(alert_text)
    _dash_event("post", post_id=str(post_id), page_name=page_name, caption=str(caption or "")[:300],
                views=f.get("views"), comments=f.get("comments"), fb_link=f.get("link"), stage="qualified")


def _dash_progress(post_id, state, done=False):
    """Tóm tắt trạng thái bài; chỉ gửi khi có thay đổi."""
    if not DASHBOARD_ON or not isinstance(state, dict):
        return
    try:
        parts = state.get("parts") or {}
        posts = state.get("page6_api_posts") or state.get("page6_chapter_posts") or {}
        links = [(posts.get(str(n)) or {}).get("url") for n in STORY_PARTS]
        links = [u for u in links if u]
        snap = {
            "page_name": state.get("page_name"),
            "parts_done": sum(1 for n in STORY_PARTS if parts.get(str(n))),
            "parts_total": len(STORY_PARTS),
            "alert_sent": bool(state.get("alert_key")) and not state.get("alert_pending"),
            "web_complete": bool(state.get("web_publish_complete")),
            "links": links,
            "blocked": str(state.get("page6_test_blocked") or "")[:300],
            "done": bool(done or str(post_id) in story_completed),
        }
        key = json.dumps(snap, sort_keys=True, ensure_ascii=False)
        if _dash_last.get(str(post_id)) == key:
            return
        _dash_last[str(post_id)] = key
        cap = str(state.get("fb_caption") or state.get("caption") or "")[:300]
        _dash_event("post", post_id=str(post_id), caption=cap, stage="progress", **snap)
    except Exception:
        pass


def _dash_heartbeat():
    try:
        pages = [{"id": str(p.get("id")), "name": p.get("name")} for p in (_managed_pages_cache.get("pages") or [])]
        with _ERROR_LOCK:
            open_errors = sorted(k for k, v in _error_status.items() if v in ("active", "sending"))
        config = {
            "rules": THRESHOLD_RULES,
            "comment_only": COMMENT_ONLY_THRESHOLD,
            "post_hours": ONLY_POSTS_NEWER_THAN_HOURS,
            "send_txt": bool(SEND_STORY_TXT_TELEGRAM),
            "spike": bool(ENABLE_SPIKE_ALERT),
            "vertical_link": bool(VERTICAL_TRIGGERS_ALERT),
            "target_words": STORY_TARGET_WORDS,
            "link_label": LINK_LABEL or "",
            "link_prefix": LINK_PREFIX or "",
            "web_api_url": ACTIVE_WEB_BASE_URL or "",
            "web_hosts": sorted(WEB_SITES.keys()),
            "web_api_v2": bool(WEB_API_V2),
        }
        if MEDIA_RULES_ENABLED:
            config["video"] = {"rules": THRESHOLD_RULES_VIDEO, "comment_only": COMMENT_ONLY_THRESHOLD_VIDEO}
            config["photo"] = {"rules": THRESHOLD_RULES_PHOTO, "comment_only": COMMENT_ONLY_THRESHOLD_PHOTO}
        _dash_event("heartbeat", name=os.getenv("RAILWAY_PROJECT_NAME") or _dash_emp(),
                    started_at=_DASH_STARTED, pages=pages, queue=STORY_QUEUE.qsize(),
                    writing=len(_story_pending), workers=STORY_WORKERS, model=OPENAI_MODEL,
                    web=urlparse(WEB_BASE_URL).hostname if WEB_BASE_URL else "",
                    completed_total=len(story_completed), open_errors=open_errors[:50],
                    tokens=len(USER_ACCESS_TOKENS), cost_usd=_flush_openai_cost(), config=config)
    except Exception as exc:
        print(f"[DASHBOARD] heartbeat lỗi: {exc}", flush=True)


def _dash_sender():
    sess = requests.Session()
    last_hb = 0.0
    fails = 0
    while True:
        try:
            if time.monotonic() - last_hb >= 60:
                _dash_heartbeat()
                last_hb = time.monotonic()
            with _dash_lock:
                batch = _dash_buf[:100]
            if batch:
                r = sess.post(DASHBOARD_URL + "/api/ingest", json={"events": batch},
                              headers={"X-Dashboard-Key": DASHBOARD_KEY}, timeout=15)
                if r.status_code == 200:
                    with _dash_lock:
                        del _dash_buf[: len(batch)]
                    fails = 0
                    continue
                raise RuntimeError(f"HTTP {r.status_code}: {r.text[:120]}")
        except Exception as exc:
            fails += 1
            if fails in (1, 10) or fails % 60 == 0:
                print(f"[DASHBOARD] chưa gửi được báo cáo ({exc}); bot vẫn chạy bình thường.", flush=True)
            time.sleep(min(60, 5 * fails))
            continue
        time.sleep(5)


# ===== Nạp cài đặt từ dashboard (GIAI ĐOẠN 2) — chỉnh ngưỡng/LINK_LABEL/TXT/spike không cần deploy =====
_ENV_DEFAULTS = {}


def _as_int(v, default):
    try:
        return int(float(str(v).strip()))
    except (TypeError, ValueError, AttributeError):
        return default


def _as_bool(v, default):
    if isinstance(v, bool):
        return v
    s = str(v).strip().lower()
    if s in ("1", "true", "yes", "on"):
        return True
    if s in ("0", "false", "no", "off", ""):
        return False
    return default


def _resolve_active_from(sites, web_api_url):
    """Tính (base_url, token) của web đang dùng từ 1 danh sách sites + link web, giống _resolve_active_site."""
    raw = (web_api_url or "").strip().rstrip("/")
    if not raw:
        return "", ""
    if "://" not in raw:
        raw = "https://" + raw
    if raw.lower().endswith("/api"):
        raw = raw[:-4].rstrip("/")
    host = (urlparse(raw).hostname or "").lower()
    token = (sites.get(host) or {}).get("token") or os.getenv("BIOBLOG_API_TOKEN", "").strip()
    return raw, token


def _recompute_web(web_sites_raw, web_api_url):
    """Nạp nóng cấu hình web (danh sách web + web đang dùng). Trả (host, có_token?, đổi gì)."""
    global WEB_SITES, ACTIVE_WEB_BASE_URL, ACTIVE_WEB_TOKEN, WEB_BASE_URL, BIOBLOG_API_TOKEN, ARTICLE_LINK_DOMAINS
    # Ghép web gốc (Railway) với web nhập trên dashboard theo host: web mới chỉ cần nhập trên dashboard.
    sites = {**_ENV_WEB_SITES, **_parse_web_sites(web_sites_raw)}
    base, token = _resolve_active_from(sites, web_api_url)
    changed = []
    if sites != WEB_SITES:
        WEB_SITES = sites
        changed.append("danh sách web")
    if base != WEB_BASE_URL:
        ACTIVE_WEB_BASE_URL = WEB_BASE_URL = base
        changed.append(f"web={urlparse(base).hostname or '—'}")
    if token != BIOBLOG_API_TOKEN:
        ACTIVE_WEB_TOKEN = BIOBLOG_API_TOKEN = token
        if "web=" not in " ".join(changed):
            changed.append("token web")
    ARTICLE_LINK_DOMAINS = _build_article_domains(WEB_SITES, ACTIVE_WEB_BASE_URL)
    return (urlparse(base).hostname or ""), bool(token), changed


def _apply_config_override(ov):
    """Áp cài đặt từ dashboard. ov rỗng -> quay về mặc định từ biến Railway (đã chụp lúc khởi động)."""
    global THRESHOLD_RULES, THRESHOLD_RULES_VIDEO, THRESHOLD_RULES_PHOTO
    global COMMENT_ONLY_THRESHOLD, COMMENT_ONLY_THRESHOLD_VIDEO, COMMENT_ONLY_THRESHOLD_PHOTO
    global ONLY_POSTS_NEWER_THAN_HOURS, LINK_LABEL, LINK_PREFIX, SEND_STORY_TXT_TELEGRAM, ENABLE_SPIKE_ALERT
    global VERTICAL_TRIGGERS_ALERT, STORY_TARGET_WORDS, WEB_API_V2
    d = _ENV_DEFAULTS
    if not d:
        return
    ov = ov or {}
    has = bool(ov)
    rules = _parse_rules(str(ov.get("alert_rules") or ""), d["rules"]) if (has and ov.get("alert_rules")) else d["rules"]
    comment_only = _as_int(ov.get("comment_only"), d["comment_only"]) if has else d["comment_only"]
    post_hours = _as_int(ov.get("post_hours"), d["post_hours"]) if has else d["post_hours"]
    # Thiếu khóa trong override thì dùng mặc định Railway (tránh link_label/link_prefix bị rỗng khi override chỉ có ngưỡng).
    link_label = (str(ov["link_label"] or "").strip() if "link_label" in ov else d["link_label"]) if has else d["link_label"]
    link_prefix = (str(ov["link_prefix"] or "").strip() if "link_prefix" in ov else d["link_prefix"]) if has else d["link_prefix"]
    send_txt = _as_bool(ov.get("send_txt"), d["send_txt"]) if has else d["send_txt"]
    spike = _as_bool(ov.get("spike"), d["spike"]) if has else d["spike"]
    vertical_link = _as_bool(ov.get("vertical_link"), d["vertical_link"]) if has else d["vertical_link"]
    # Web: chỉ ghi đè khi dashboard khai rõ; để trống -> giữ nguyên cấu hình web trong Railway.
    target_words = _as_int(ov.get("target_words"), d["target_words"]) if (has and ov.get("target_words") not in (None, "")) else d["target_words"]
    media = {}
    for kind in ("video", "photo"):
        r_key, c_key = f"{kind}_rules", f"{kind}_comment_only"
        if has and ov.get(r_key):
            media[r_key] = _parse_rules(str(ov.get(r_key)), d[r_key])
        elif not MEDIA_RULES_ENABLED and not (has and r_key in ov):
            media[r_key] = rules  # không đặt riêng: theo ngưỡng chính mới
        else:
            media[r_key] = d[r_key]
        if has and ov.get(c_key) not in (None, ""):
            media[c_key] = _as_int(ov.get(c_key), d[c_key])
        elif not MEDIA_RULES_ENABLED and not (has and c_key in ov):
            media[c_key] = comment_only
        else:
            media[c_key] = d[c_key]
    web_sites_raw = str(ov.get("web_sites") or "").strip() if (has and str(ov.get("web_sites") or "").strip()) else d["web_sites_raw"]
    web_api_url = str(ov.get("web_api_url") or "").strip() if (has and str(ov.get("web_api_url") or "").strip()) else d["web_api_url"]

    changed = []
    web_host, web_has_token, web_changed = _recompute_web(web_sites_raw, web_api_url)
    if web_changed:
        changed.extend(web_changed)
        if web_host and not web_has_token:
            print(f"[CONFIG-SYNC] CẢNH BÁO: web {web_host} chưa có token (thêm dòng 'link: token' vào danh sách web).", flush=True)
    if rules != THRESHOLD_RULES:
        THRESHOLD_RULES = rules
        if not MEDIA_RULES_ENABLED:
            THRESHOLD_RULES_VIDEO = THRESHOLD_RULES_PHOTO = rules
        changed.append(f"ngưỡng={rules}")
    if comment_only != COMMENT_ONLY_THRESHOLD:
        COMMENT_ONLY_THRESHOLD = comment_only
        if not MEDIA_RULES_ENABLED:
            COMMENT_ONLY_THRESHOLD_VIDEO = COMMENT_ONLY_THRESHOLD_PHOTO = comment_only
        changed.append(f"comment>{comment_only}")
    if post_hours != ONLY_POSTS_NEWER_THAN_HOURS:
        ONLY_POSTS_NEWER_THAN_HOURS = post_hours
        changed.append(f"{post_hours}h")
    if target_words != STORY_TARGET_WORDS:
        STORY_TARGET_WORDS = target_words
        changed.append(f"độ dài={target_words}")
    if media["video_rules"] != THRESHOLD_RULES_VIDEO or media["video_comment_only"] != COMMENT_ONLY_THRESHOLD_VIDEO:
        THRESHOLD_RULES_VIDEO = media["video_rules"]
        COMMENT_ONLY_THRESHOLD_VIDEO = media["video_comment_only"]
        changed.append("ngưỡng video")
    if media["photo_rules"] != THRESHOLD_RULES_PHOTO or media["photo_comment_only"] != COMMENT_ONLY_THRESHOLD_PHOTO:
        THRESHOLD_RULES_PHOTO = media["photo_rules"]
        COMMENT_ONLY_THRESHOLD_PHOTO = media["photo_comment_only"]
        changed.append("ngưỡng ảnh")
    if link_label != LINK_LABEL:
        LINK_LABEL = link_label
        changed.append("LINK_LABEL")
    if link_prefix != LINK_PREFIX:
        LINK_PREFIX = link_prefix
        changed.append("LINK_PREFIX")
    if send_txt != SEND_STORY_TXT_TELEGRAM:
        SEND_STORY_TXT_TELEGRAM = send_txt
        changed.append(f"TXT={send_txt}")
    if spike != ENABLE_SPIKE_ALERT:
        ENABLE_SPIKE_ALERT = spike
        changed.append(f"spike={spike}")
    if vertical_link != VERTICAL_TRIGGERS_ALERT:
        VERTICAL_TRIGGERS_ALERT = vertical_link
        changed.append(f"dựng-đứng-tạo-link={vertical_link}")
    # Công tắc API mới theo nhân viên: có khóa web_api_v2 trên dashboard thì dùng, không có thì về biến Railway.
    v2_default = _v2_default()
    v2_want = _as_bool(ov.get("web_api_v2"), v2_default) if (has and "web_api_v2" in ov) else v2_default
    if v2_want != WEB_API_V2:
        WEB_API_V2 = v2_want
        changed.append(f"API mới={'BẬT' if v2_want else 'TẮT'}")
    if changed:
        print(f"[CONFIG-SYNC] Áp dụng ({'dashboard' if has else 'mặc định Railway'}): {', '.join(changed)}", flush=True)


def _config_sync_loop():
    sess = requests.Session()
    url = f"{DASHBOARD_URL}/api/config/{_dash_emp()}"
    fails = 0
    while True:
        try:
            r = sess.get(url, headers={"X-Dashboard-Key": DASHBOARD_KEY}, timeout=15)
            if r.status_code == 200:
                _apply_config_override(r.json() or {})
                fails = 0
        except Exception as exc:
            fails += 1
            if fails in (1, 10) or fails % 60 == 0:
                print(f"[CONFIG-SYNC] chưa lấy được cài đặt ({exc}); giữ cài đặt hiện tại.", flush=True)
        time.sleep(90)


# ===== Chỉnh điều kiện báo qua chat riêng của nhân viên (có bước xác nhận) =====
# Chỉ nhận tin từ đúng COMMAND_CHAT_ID (chat riêng của nhân viên với bot). Lưu cần trả lời OK trong 5 phút.
_TG_CHAT_FALLBACK = (os.getenv("TELEGRAM_CHAT_ID", "") or "").strip()
# Không khai COMMAND_CHAT_ID thì dùng TELEGRAM_CHAT_ID, nhưng chỉ khi là chat riêng (số dương).
# Group có ID âm nên không dùng, tránh thành viên group ra lệnh đổi điều kiện.
COMMAND_CHAT_ID = (os.getenv("COMMAND_CHAT_ID", "").strip()
                   or (_TG_CHAT_FALLBACK if _TG_CHAT_FALLBACK.isdigit() else ""))
_CMD_STARTED_AT = time.time()
_CMD_PENDING = {}          # {"p": {...}} — thay đổi đang chờ xác nhận
_CMD_PENDING_TTL = 300
_CMD_CONFIRM = ("ok", "có", "xác nhận", "xac nhan", "lưu", "luu")
_CMD_CANCEL = ("hủy", "huỷ", "huy", "không", "khong")
_CMD_TERMS_CMT = r"(?:cmts?|comments?|bình luận|binh luan|bình luân|bl)"
_CMD_NUM = r"\d{1,3}(?:[.,]\d{3})+|\d+(?:[.,]\d+)?"
_CMD_SUF = r"(k|nghìn|ngàn|nghin|tr|triệu|trieu|m)"
_CMD_VIEW_WORD = r"(?:views?|lượt xem|luot xem|lx|lượt|luot)"
_CMD_TERMS_VIEW = r"(" + _CMD_NUM + r")\s*" + _CMD_SUF + r"?\s*" + _CMD_VIEW_WORD + r"\b"
_CMD_SPLIT = r"\s*(?:\bhoặc\b|\bhoac\b|\bhay\b|\bor\b|\bhoặt\b|\bhoăc\b|\||;|\n|/)\s*"


def _cmd_to_num(s, suf=None):
    """'2.000' -> 2000 (dấu chấm/phẩy ngăn nghìn); '1.5' + k -> 1500; '1' + tr -> 1000000."""
    s = (s or "").strip()
    if suf:
        v = float(s.replace(",", "."))
        v *= 1_000_000 if suf in ("tr", "triệu", "trieu", "m") else 1000
    elif re.fullmatch(r"\d{1,3}(?:[.,]\d{3})+", s):
        v = float(re.sub(r"[.,]", "", s))
    else:
        v = float(s.replace(",", "."))
    return int(round(v))


def _cmd_find_views(clause):
    """Trả (số view, (đầu, cuối)) hoặc (None, None). Nhận 'N k view' và 'view N'."""
    m = re.search(_CMD_TERMS_VIEW, clause)
    if m:
        return _cmd_to_num(m.group(1), m.group(2)), m.span()
    m = re.search(r"(?:views?|lượt xem|luot xem|lx)\s*:?\s*(" + _CMD_NUM + r")\s*" + _CMD_SUF + r"?", clause)
    if m:
        return _cmd_to_num(m.group(1), m.group(2)), m.span()
    return None, None


def _cmd_find_cmt(clause):
    """Số cmt trong mệnh đề (nói 'không cmt' là 0). None nếu không nhắc tới."""
    if re.search(r"(không|khong|ko)\s*" + _CMD_TERMS_CMT, clause):
        return 0
    m = re.search(r"(" + _CMD_NUM + r")\s*" + _CMD_TERMS_CMT, clause)
    if m:
        return _cmd_to_num(m.group(1))
    m = re.search(_CMD_TERMS_CMT + r"\s*:?\s*(" + _CMD_NUM + r")", clause)
    if m:
        return _cmd_to_num(m.group(1))
    return None


def _cmd_parse(text):
    """'1k view và 60cmt hoặc 5k view và 0cmt' -> ('1000/60, 5000/0', comment_only|None, lỗi).
    Mỗi mệnh đề cách nhau bởi 'hoặc' là một điều kiện (OR). 'báo luôn N cmt' đặt mốc báo luôn.
    Ngưỡng 0 view được chấp nhận khi có cmt (chỉ xét số cmt)."""
    t = (text or "").lower().strip()
    cmt_only = None
    op = r"\s*(?:>=|≥|>|=|:)?\s*"   # cho phép "comment >50", "cmt: 50", "comment ≥ 50"
    m = (re.search(r"(?:báo luôn|bao luon|luôn báo|luon bao)\D{0,25}?" + _CMD_TERMS_CMT + op + "(" + _CMD_NUM + ")", t)
         or re.search(r"(?:báo luôn|bao luon|luôn báo|luon bao)\D{0,25}?(" + _CMD_NUM + r")\s*" + _CMD_TERMS_CMT, t)
         or re.search(r"(?:báo luôn|bao luon|luôn báo|luon bao)\D{0,25}?(" + _CMD_NUM + r")(?!\s*(?:view|lượt|luot))", t)
         or re.search(r"(" + _CMD_NUM + r")\s*" + _CMD_TERMS_CMT + r"\D{0,15}(?:báo luôn|bao luon)", t)
         or re.search(_CMD_TERMS_CMT + op + "(" + _CMD_NUM + r")\D{0,15}(?:báo luôn|bao luon)", t))
    if m:
        cmt_only = _cmd_to_num(m.group(m.lastindex))
        t = t.replace(m.group(0), " ")
    rules = []
    for clause in re.split(_CMD_SPLIT, t):
        if not clause.strip():
            continue
        views, span = _cmd_find_views(clause)
        if views is None:
            if not re.search(_CMD_NUM + r"\s*" + _CMD_TERMS_CMT + "|" + _CMD_TERMS_CMT + r"\s*:?\s*\d", clause):
                continue
            views, rest = 0, clause
        else:
            rest = clause[:span[0]] + " " + clause[span[1]:]
        cmts = _cmd_find_cmt(rest)
        rules.append((views, 0 if cmts is None else cmts))
    if not rules:
        return "", cmt_only, "Không đọc được ngưỡng view hoặc cmt."
    if any(v == 0 and c == 0 for v, c in rules):
        if all(v == 0 and c == 0 for v, c in rules):
            return "", cmt_only, "Ngưỡng 0 view phải kèm số cmt (ví dụ 0 view và 20 cmt)."
        rules = [(v, c) for v, c in rules if not (v == 0 and c == 0)]   # "0 view hoặc 20 cmt": bỏ "0 view" trống
    if any(v < 0 or v > 10_000_000 or c < 0 or c > 1_000_000 for v, c in rules):
        return "", cmt_only, "Số không hợp lệ (view 0–10.000.000, cmt 0–1.000.000)."
    # "0 view và N cmt" = chỉ theo comment -> thay vào mốc "báo luôn" (không tạo ngưỡng view)
    zero = [c for v, c in rules if v == 0]
    rules = [(v, c) for v, c in rules if v > 0]
    if zero and cmt_only is None:
        cmt_only = max(zero)
    if cmt_only is not None and not (0 <= cmt_only <= 1_000_000):
        return "", cmt_only, "Mốc báo luôn không hợp lệ."
    return ", ".join(f"{v}/{c}" for v, c in rules), cmt_only, ""


_CMD_CONFIRM_WORDS = {"ok", "oke", "okê", "okie", "đồng ý", "dong y", "xác nhận", "xac nhan", "lưu", "luu",
                      "chốt", "chot", "được", "duoc", "yes", "ừ", "uh", "đúng", "đúng rồi", "ừm"}
_CMD_CANCEL_WORDS = {"hủy", "huỷ", "huy", "thôi", "thoi", "không", "khong", "bỏ", "bo", "đừng", "dung", "thôi đi", "no"}
_CMD_CHANGE_VERBS = ("đổi", "doi", "chỉnh", "chinh", "sửa", "sua", "thành", "thanh", "đặt", "dat", "set",
                     "lên", "len", "xuống", "xuong", "tăng", "tang", "giảm", "giam", "muốn", "muon", "bật", "bat", "tắt", "tat")
_CMD_QUERY_WORDS = ("hiện", "hien", "đang", "dang", "bây giờ", "bay gio", "là gì", "la gi", "bao nhiêu", "bao nhieu",
                    "thế nào", "the nao", "ra sao", "xem", "cho biết", "cho biet", "cho xem", "?", "nào", "nao",
                    "check", "kiểm tra", "kiem tra", "xem lại", "xem lai", "coi", "kiểm", "kiem", "soát", "soat")
_CMD_TOPIC_WORDS = ("điều kiện", "dieu kien", "ngưỡng", "nguong", "mốc", "moc", "báo", "bao", "view", "cmt", "luôn", "luon",
                    "txt", "dựng", "dung", "giờ", "gio", "độ dài", "do dai", "video", "ảnh", "anh", "thông báo", "thong bao", "thông", "thong")
_CMD_RESET_WORDS = ("mặc định", "mac dinh", "ban đầu", "ban dau", "như cũ", "nhu cu", "reset", "khôi phục", "khoi phuc")
_CMD_HELP_WORDS = ("hướng dẫn", "huong dan", "help", "cách", "cach", "làm sao", "lam sao", "hỏi gì", "hoi gi")


def _cmd_has(low, words):
    return any(w in low for w in words)


def _cmd_onoff(clause):
    """True/False nếu mệnh đề nói bật/tắt, None nếu không nói."""
    if re.search(r"\b(tắt|tat|không|khong|off|bỏ|bo)\b", clause):
        return False
    if re.search(r"\b(bật|bat|mở|mo|có|co|on)\b", clause):
        return True
    return None


def _cmd_parse_all(raw):
    """Tách một tin nhắn thành các thay đổi cài đặt. Trả (changes, errors).
    changes: {khóa_override: giá_trị}; giá trị None nghĩa là bỏ ghi đè (về mặc định / theo chung)."""
    changes, errors, main = {}, [], []
    for clause in re.split(r"[;\n]|,(?!\d)", raw):
        cl = clause.strip()
        lc = cl.lower()
        if not lc:
            continue
        mm = re.search(r"(?i)\b(video|ảnh|anh)\b", cl)
        if mm:
            kind = "video" if mm.group(1).lower() == "video" else "photo"
            label = "Video" if kind == "video" else "Ảnh"
            rest = re.sub(r"(?i)\b(video|ảnh|anh)\b", " ", cl, count=1)
            if re.search(r"(?i)theo chung|mặc định|mac dinh|bỏ riêng|bo rieng", rest):
                changes[f"{kind}_rules"] = None
                changes[f"{kind}_comment_only"] = None
                continue
            rules, cmt, err = _cmd_parse(rest)
            if err:
                if cmt is not None:
                    changes[f"{kind}_comment_only"] = cmt
                else:
                    errors.append(f"{label}: {err}")
                continue
            if rules:
                changes[f"{kind}_rules"] = rules
            if cmt is not None:
                changes[f"{kind}_comment_only"] = cmt
            continue
        if re.search(r"(?i)\btxt\b", cl):
            v = _cmd_onoff(lc)
            if v is None:
                errors.append("TXT: hãy nói rõ bật hoặc tắt")
            else:
                changes["send_txt"] = v
            continue
        if re.search(r"(?i)dựng đứng|dung dung", cl):
            v = _cmd_onoff(lc)
            if v is None:
                errors.append("dựng đứng: hãy nói rõ bật hoặc tắt")
            elif re.search(r"(?i)link", cl):
                changes["vertical_link"] = v
            else:
                changes["spike"] = v
            continue
        ml = re.search(r"(?i)(\d{3,5})\s*(?:từ|tu)\b", cl) or re.search(r"(?i)(?:độ dài|do dai|dài|dai)\D{0,12}(\d{3,5})", cl)
        if ml and not re.search(r"(?i)view|cmt", cl):
            n = int(ml.group(1))
            if 500 <= n <= 10000:
                changes["target_words"] = n
            else:
                errors.append("độ dài truyện phải từ 500 đến 10.000 từ")
            continue
        mh = re.search(r"(?i)(\d{1,3})\s*(?:giờ|gio|h)\b", cl)
        if mh and not re.search(r"(?i)view|cmt", cl):
            n = int(mh.group(1))
            if 1 <= n <= 720:
                changes["post_hours"] = n
            else:
                errors.append("số giờ phải từ 1 đến 720")
            continue
        has_v = _cmd_find_views(lc)[0] is not None
        has_c = _cmd_find_cmt(lc) is not None
        if main and has_c and not has_v and _cmd_find_views(main[-1].lower())[0] is not None \
                and _cmd_find_cmt(main[-1].lower()) is None:
            main[-1] = main[-1] + " và " + cl       # "1k view, 60 cmt" = một điều kiện
            continue
        main.append(cl)
    if main:
        rules, cmt, err = _cmd_parse(" hoặc ".join(main))
        if not err:
            if rules:
                changes["alert_rules"] = rules
            if cmt is not None:
                changes["comment_only"] = cmt
        elif cmt is not None:
            changes["comment_only"] = cmt
        elif not changes:
            errors.append(err)
    return changes, errors


def _cmd_fmt_rules(rules):
    out = []
    for part in rules.split(", "):
        v, c = part.split("/")
        out.append(f"≥ {int(v):,} view & ≥ {c} cmt".replace(",", "."))
    return " hoặc ".join(out)


def _cmd_preview(changes):
    lines = []
    if "alert_rules" in changes:
        lines.append(f"• Ngưỡng chính: {_cmd_fmt_rules(changes['alert_rules'])}")
    if "comment_only" in changes:
        lines.append(f"• Báo luôn khi comment > {changes['comment_only']}")
    if "video_rules" in changes:
        lines.append("• Video: theo chung" if changes["video_rules"] is None
                     else f"• Video: {_cmd_fmt_rules(changes['video_rules'])}")
    if "video_comment_only" in changes and changes["video_comment_only"] is not None:
        lines.append(f"• Video báo luôn khi comment > {changes['video_comment_only']}")
    if "photo_rules" in changes:
        lines.append("• Ảnh: theo chung" if changes["photo_rules"] is None
                     else f"• Ảnh: {_cmd_fmt_rules(changes['photo_rules'])}")
    if "photo_comment_only" in changes and changes["photo_comment_only"] is not None:
        lines.append(f"• Ảnh báo luôn khi comment > {changes['photo_comment_only']}")
    if "post_hours" in changes:
        lines.append(f"• Chỉ xét bài trong {changes['post_hours']} giờ")
    if "send_txt" in changes:
        lines.append(f"• Gửi file TXT: {'Bật' if changes['send_txt'] else 'Tắt'}")
    if "spike" in changes:
        lines.append(f"• Báo dựng đứng: {'Bật' if changes['spike'] else 'Tắt'}")
    if "vertical_link" in changes:
        lines.append(f"• Dựng đứng tạo link: {'Bật' if changes['vertical_link'] else 'Tắt'}")
    if "target_words" in changes:
        lines.append(f"• Độ dài truyện: {changes['target_words']} từ")
    return "Xem trước thay đổi:\n" + "\n".join(lines)


def _cmd_help(header="Bạn có thể nhắn các câu sau:"):
    return (header + "\n"
            "• Đổi ngưỡng: \"1k view và 60cmt\" hoặc \"1k view và 60cmt hoặc 5k view và 0cmt\"\n"
            "• Báo luôn: \"báo luôn 100 cmt\" hoặc \"0 view và 20 cmt\"\n"
            "• Video: \"video 2k view và 30cmt\" · Ảnh: \"ảnh 3k view\"\n"
            "• Video / ảnh theo chung: \"video theo chung\" · \"ảnh theo chung\"\n"
            "• Bài trong: \"bài trong 72 giờ\"\n"
            "• Gửi file TXT: \"bật txt\" hoặc \"tắt txt\"\n"
            "• Dựng đứng: \"bật dựng đứng\" hoặc \"tắt dựng đứng\"\n"
            "• Dựng đứng tạo link: \"bật dựng đứng tạo link\" hoặc \"tắt dựng đứng tạo link\"\n"
            "• Độ dài truyện: \"2500 từ\"\n"
            "• Xem điều kiện đang dùng: \"điều kiện hiện tại là gì\" hoặc \"check lại điều kiện thông báo\"\n"
            "• Về mặc định: \"đưa về mặc định\"\n"
            "Sau khi bạn gửi thay đổi, bot hiện bản xem trước. Trả lời OK để lưu, HỦY để bỏ.")


def _cmd_current():
    def fr(rules):
        return ", ".join(f"{r['min_views']}/{r['min_comments']}" for r in rules) or "—"
    lines = [
        f"• Ngưỡng chính: {fr(THRESHOLD_RULES)}",
        f"• Báo luôn khi comment > {COMMENT_ONLY_THRESHOLD}",
        f"• Video: {fr(THRESHOLD_RULES_VIDEO)} · báo luôn > {COMMENT_ONLY_THRESHOLD_VIDEO}",
        f"• Ảnh: {fr(THRESHOLD_RULES_PHOTO)} · báo luôn > {COMMENT_ONLY_THRESHOLD_PHOTO}",
        f"• Chỉ xét bài trong {ONLY_POSTS_NEWER_THAN_HOURS} giờ",
        f"• Gửi file TXT: {'Bật' if SEND_STORY_TXT_TELEGRAM else 'Tắt'}",
        f"• Báo dựng đứng: {'Bật' if ENABLE_SPIKE_ALERT else 'Tắt'}",
        f"• Dựng đứng tạo link: {'Bật' if VERTICAL_TRIGGERS_ALERT else 'Tắt'}",
        f"• Độ dài truyện: {STORY_TARGET_WORDS} từ",
    ]
    return "Điều kiện đang dùng:\n" + "\n".join(lines)


def _cmd_token_preview(raw, token, message_id=None):
    """Kiểm tra user token mới rồi chờ xác nhận OK/HỦY. Không bao giờ in token ra chat hay log."""
    m = re.search(r"token\s*(\d)", raw, re.I)
    n = int(m.group(1)) if m else 1
    if not 1 <= n <= 5:
        return "Số slot token chỉ từ 1 đến 5. Ví dụ: token 2 EAA..."
    slot = "USER_ACCESS_TOKEN" if n == 1 else f"USER_ACCESS_TOKEN_{n}"
    # Xóa tin chứa token khỏi chat (bot có thể không được phép xóa tin của người dùng; khi đó báo người dùng xóa tay)
    deleted = False
    if message_id:
        try:
            dr = requests.post(f"https://api.telegram.org/bot{TELEGRAM_BOT_TOKEN}/deleteMessage",
                               data={"chat_id": COMMAND_CHAT_ID, "message_id": message_id}, timeout=15)
            deleted = dr.status_code == 200
        except Exception:
            deleted = False
    try:
        r = requests.get(f"{GRAPH_URL}/me", params={"fields": "id,name", "access_token": token}, timeout=20)
        me = r.json() if r.content else {}
    except Exception:
        return "Không kiểm tra được token (lỗi mạng). Thử gửi lại sau."
    if not isinstance(me, dict) or "id" not in me or me.get("error"):
        return "Token không hợp lệ hoặc đã hết hạn. Lấy token mới rồi gửi lại."
    try:
        pr = requests.get(f"{GRAPH_URL}/me/accounts", params={"fields": "id", "limit": 100, "access_token": token}, timeout=20)
        page_count = len((pr.json() or {}).get("data", [])) if pr.status_code == 200 else 0
    except Exception:
        page_count = 0
    _CMD_PENDING["p"] = {"kind": "token", "slot": slot, "token": token,
                         "expires": time.time() + _CMD_PENDING_TTL}
    msg = (f"Token thuộc tài khoản: {me.get('name') or me.get('id')} (quản lý {page_count} Page trong lần kiểm tra này).\n"
           f"Sẽ dùng cho {slot} và thay token cũ.")
    if not deleted:
        msg += "\n⚠ Bot không xóa được tin chứa token. Bạn hãy xóa tin đó khỏi chat."
    return msg + "\n\nTrả lời OK để lưu, HỦY để bỏ (hết hạn sau 5 phút)."


def _cmd_token_apply(p):
    try:
        _set_user_token_slot(p["slot"], p["token"], persist=True)
    except OSError as exc:
        return f"Không lưu được token trên bot: {str(exc)[:120]}. Báo admin kiểm tra volume /data."
    print(f"[TOKEN] đã cập nhật {p['slot']} (không ghi giá trị token)", flush=True)
    return "Đã lưu token. Bot sẽ dùng token mới ở lần quét Page tiếp theo."


def _cmd_save(p):
    body = {"reset": True} if p.get("reset") else dict(p.get("changes") or {})
    r = requests.post(f"{DASHBOARD_URL}/api/rules/{_dash_emp()}", json=body,
                      headers={"X-Dashboard-Key": DASHBOARD_KEY}, timeout=20)
    return r.status_code, (r.text or "")[:150]


def _cmd_handle(text, message_id=None):
    """Hiểu ý người dùng theo nghĩa: hỏi điều kiện, đổi một hoặc nhiều mục, về mặc định, xác nhận/hủy, đổi token."""
    raw = " ".join(text.split())
    low = raw.lower()
    core = " ".join(re.sub(r"[^\w\sà-ỹ]", " ", low).split())
    now = time.time()
    has_num = bool(re.search(r"\d", low))
    words = core.split()

    tm = _FB_TOKEN_RE.search(raw)
    if tm:
        return _cmd_token_preview(raw, tm.group(1), message_id)

    if not has_num and words and (core in _CMD_CONFIRM_WORDS or (words[0] in _CMD_CONFIRM_WORDS and len(words) <= 3)):
        p = _CMD_PENDING.pop("p", None)
        if not p or now > p["expires"]:
            return "Hiện không có thay đổi nào đang chờ xác nhận. Bạn muốn đổi mục nào?"
        if p.get("kind") == "token":
            return _cmd_token_apply(p)
        try:
            status, body = _cmd_save(p)
        except Exception as exc:
            return f"Lưu thất bại (lỗi mạng): {str(exc)[:120]}. Thử lại sau."
        if status == 200:
            return "Đã lưu. Bot sẽ áp dụng trong khoảng 90 giây."
        print(f"[CMD] dashboard trả {status}: {body}", flush=True)
        return f"Dashboard từ chối lưu (mã {status}). Báo admin kiểm tra."
    if not has_num and core in _CMD_CANCEL_WORDS:
        if _CMD_PENDING.pop("p", None):
            return "Đã hủy, giữ nguyên điều kiện cũ."
        return "Không có gì để hủy. Điều kiện vẫn như cũ."

    toggle_cue = (_cmd_has(low, ("dựng đứng", "dung dung", "txt", "theo chung"))
                  and _cmd_has(low, ("bật", "bat", "tắt", "tat", "mở", "mo", "có", "co", "không", "khong")))
    if has_num or toggle_cue:
        changes, errors = _cmd_parse_all(raw)
        cue = _cmd_has(low, _CMD_CHANGE_VERBS) or _cmd_has(low, _CMD_TOPIC_WORDS)
        if changes or (errors and cue and has_num):
            if not changes:
                return (f"Mình chưa đọc được ({'; '.join(errors)}).\n"
                        "Ví dụ: 1k view và 60cmt hoặc 5k view và 0cmt")
            _CMD_PENDING["p"] = {"changes": changes, "reset": False, "expires": now + _CMD_PENDING_TTL}
            msg = _cmd_preview(changes)
            if errors:
                msg += "\n\n⚠ Chưa hiểu phần: " + "; ".join(errors)
            return msg + "\n\nTrả lời OK để lưu, HỦY để bỏ (hết hạn sau 5 phút)."

    if not has_num and _cmd_has(low, _CMD_RESET_WORDS):
        _CMD_PENDING["p"] = {"reset": True, "changes": {}, "expires": now + _CMD_PENDING_TTL}
        return "Sẽ đưa toàn bộ điều kiện về cấu hình mặc định của bot. Trả lời OK để xác nhận, HỦY để bỏ (5 phút)."

    if core in ("xem", "hiện tại", "hien tai") or (_cmd_has(low, _CMD_TOPIC_WORDS) and _cmd_has(low, _CMD_QUERY_WORDS)):
        return _cmd_current()

    if _cmd_has(low, _CMD_HELP_WORDS) or _cmd_has(low, ("lệnh", "lenh", "danh sách", "danh sach", "menu", "làm được gì", "lam duoc gi", "dùng sao", "dung sao")):
        return _cmd_help()

    return _cmd_help("Mình chưa hiểu ý bạn. Đây là các câu bạn có thể nhắn:")


def _cmd_reply(text):
    try:
        requests.post(f"https://api.telegram.org/bot{TELEGRAM_BOT_TOKEN}/sendMessage",
                      data={"chat_id": COMMAND_CHAT_ID, "text": text}, timeout=20)
    except Exception as exc:
        print(f"[CMD] không gửi được phản hồi: {exc}", flush=True)


def _command_loop():
    offset = None
    webhook_cleared = False
    while True:
        try:
            params = {"timeout": 25, "allowed_updates": json.dumps(["message"])}
            if offset is not None:
                params["offset"] = offset
            r = requests.get(f"https://api.telegram.org/bot{TELEGRAM_BOT_TOKEN}/getUpdates", params=params, timeout=35)
            if r.status_code != 200:
                print(f"[CMD] getUpdates HTTP {r.status_code}: {r.text[:200]}", flush=True)
                if r.status_code == 409 and "webhook" in r.text.lower() and not webhook_cleared:
                    # Bot này chỉ dùng getUpdates; webhook còn sót lại sẽ chặn nhận lệnh -> xóa một lần.
                    dr = requests.get(f"https://api.telegram.org/bot{TELEGRAM_BOT_TOKEN}/deleteWebhook", timeout=20)
                    webhook_cleared = True
                    print(f"[CMD] đã gọi deleteWebhook: HTTP {dr.status_code}", flush=True)
                    continue
                time.sleep(10)
                continue
            for up in r.json().get("result", []):
                offset = up["update_id"] + 1
                msg = up.get("message") or {}
                if str((msg.get("chat") or {}).get("id", "")) != COMMAND_CHAT_ID:
                    continue
                if (msg.get("date") or 0) < _CMD_STARTED_AT - 5:
                    continue  # bỏ tin cũ gửi trước khi bot khởi động
                text = msg.get("text") or ""
                if not text or (len(text) > 300 and not _FB_TOKEN_RE.search(text)):
                    continue
                try:
                    _cmd_reply(_cmd_handle(text, msg.get("message_id")))
                except Exception as exc:
                    print(f"[CMD] lỗi xử lý tin: {exc}", flush=True)
                    _cmd_reply("Có lỗi khi xử lý lệnh. Thử lại sau.")
        except Exception as exc:
            print(f"[CMD] lỗi getUpdates: {exc}", flush=True)
            time.sleep(10)


def start_dashboard_reporter():
    if DASHBOARD_ON:
        global _ENV_DEFAULTS
        _ENV_DEFAULTS = {"rules": THRESHOLD_RULES, "comment_only": COMMENT_ONLY_THRESHOLD,
                         "post_hours": ONLY_POSTS_NEWER_THAN_HOURS, "link_label": LINK_LABEL,
                         "link_prefix": LINK_PREFIX,
                         "web_sites_raw": os.getenv("WEB_SITES", ""),
                         "web_api_url": (os.getenv("WEB_API_URL") or os.getenv("WEB_BASE_URL") or "").strip(),
                         "send_txt": SEND_STORY_TXT_TELEGRAM, "spike": ENABLE_SPIKE_ALERT,
                         "vertical_link": VERTICAL_TRIGGERS_ALERT,
                         "target_words": STORY_TARGET_WORDS,
                         "video_rules": THRESHOLD_RULES_VIDEO, "video_comment_only": COMMENT_ONLY_THRESHOLD_VIDEO,
                         "photo_rules": THRESHOLD_RULES_PHOTO, "photo_comment_only": COMMENT_ONLY_THRESHOLD_PHOTO}
        threading.Thread(target=_dash_sender, name="dashboard", daemon=True).start()
        threading.Thread(target=_config_sync_loop, name="config-sync", daemon=True).start()
        if COMMAND_CHAT_ID and TELEGRAM_BOT_TOKEN:
            threading.Thread(target=_command_loop, name="cmd", daemon=True).start()
            print("[CMD] đã bật nhận lệnh chỉnh điều kiện qua chat riêng", flush=True)
        print(f"[DASHBOARD] gửi báo cáo + nhận cài đặt từ {urlparse(DASHBOARD_URL).hostname}", flush=True)


def send_telegram_message(text: str):
    with TELEGRAM_GROUP_LOCK:
        return _send_telegram_message_unlocked(text)


def _send_telegram_document_unlocked(file_path: str, caption: str = ""):
    """Gửi file Telegram với retry để giảm lỗi mạng tạm thời."""
    url = f"https://api.telegram.org/bot{TELEGRAM_BOT_TOKEN}/sendDocument"
    last_error = None
    for attempt in range(1, MAX_RETRIES + 1):
        try:
            with open(file_path, "rb") as f:
                resp = requests.post(url, data={"chat_id": TELEGRAM_CHAT_ID, "caption": caption[:1024]}, files={"document": f}, timeout=180)
            if resp.status_code == 200:
                resolve_error_alert("telegram_document_failed", "Gửi file TXT qua Telegram đã hoạt động lại.")
                return True
            last_error = f"HTTP {resp.status_code}: {resp.text[:1000]}"
        except Exception as e:
            last_error = str(e)
        print(f"[CẢNH BÁO] Gửi file Telegram lần {attempt}/{MAX_RETRIES} thất bại: {last_error}")
        if attempt < MAX_RETRIES:
            time.sleep(RETRY_BACKOFF_SECONDS * attempt)
    send_error_alert("telegram_document_failed", f"Gửi file TXT thất bại sau {MAX_RETRIES} lần: {last_error}")
    return False

def send_telegram_document(file_path: str, caption: str = ""):
    with TELEGRAM_GROUP_LOCK:
        return _send_telegram_document_unlocked(file_path, caption)




# -------------------- Tự viết Part 2 + Part 3 + Part 4 (3 request liên tiếp) --------------------
def call_openai_part(story_context: str, part_number: int):
    """Sinh đúng 1 part. Chỉ trả content; ending được nối đúng 1 lần sau khi part thành công."""
    if not OPENAI_API_KEY:
        print("[CẢNH BÁO] Chưa cấu hình OPENAI_API_KEY, bỏ qua bước viết truyện.")
        return None

    if part_number not in STORY_PARTS:
        raise ValueError(f"part_number không hợp lệ: {part_number}")
    role = PART_ROLES.get(part_number, "")
    if part_number == STORY_PARTS[0]:
        part_instruction = f"""Write Part {part_number} only.
The first line must be the header "Part {part_number} – [Title]", where the title is an engaging, curiosity-driven headline for this story.
Begin by continuing the sequence of events already provided in Part 1.
Purpose of this part: {role}
End the part with an unexpected twist, an intriguing revelation, or an open-ended question that creates a natural bridge to Part {part_number + 1}, offering a surprise and compelling the reader to dive immediately into the next installment.
Do not write any later part."""
    elif part_number < LAST_PART:
        part_instruction = f"""Write Part {part_number} only.
The first line must be the header "Part {part_number} – [Title]" with a new title for this part. Continue directly from Part {part_number - 1}.
Purpose of this part: {role}
End the part with an unexpected twist, an intriguing revelation, or an open-ended question that creates a natural bridge to Part {part_number + 1}, offering a surprise and compelling the reader to dive immediately into the next installment.
Do not rewrite earlier parts and do not write any later part."""
    else:
        part_instruction = f"""Write Part {part_number} (the final part) only.
The first line must be the header "Part {part_number} – [Title]" with a new title for this part. Continue directly from Part {part_number - 1}.
Purpose of this part: {role}
Deliver a deeply satisfying, heartwarming ending that resolves all major mysteries and rewards the characters' emotional growth.
Do not rewrite earlier parts."""

    full_prompt = f"""STORY CONTEXT (continuity reference):

{story_context}

--- WRITING RULES ---
{STORY_WRITING_RULES}

--- CURRENT TASK ---
{part_instruction}

Start now with the header line. Each sentence on a separate line with a blank line between sentences. Do NOT output END OF PART / NEXT / THE END / Facebook CTA lines."""

    last_error = "unknown"
    force_length_retry = False
    total_attempts = OPENAI_PART_RETRIES + 1  # thêm 1 lượt CHỈ dành cho content rỗng + finish_reason=length
    for attempt in range(1, total_attempts + 1):
        try:
            # Bình thường dùng trần 6000 và reasoning=none để giảm chi phí/độ trễ.
            # Chỉ nếu content rỗng + length mới cứu đúng request đó với 7000; checkpoint cũ vẫn giữ.
            request_token_budget = 7000 if force_length_retry else OPENAI_MAX_OUTPUT_TOKENS
            force_length_retry = False
            resp = requests.post(
                "https://api.openai.com/v1/chat/completions",
                headers={"Authorization": f"Bearer {OPENAI_API_KEY}", "Content-Type": "application/json"},
                json={
                    "model": OPENAI_MODEL,
                    "messages": [{"role": "user", "content": full_prompt}],
                    "reasoning_effort": "none",
                    "max_completion_tokens": request_token_budget,
                },
                timeout=OPENAI_TIMEOUT_SECONDS,
            )
            try:
                data = resp.json()
            except Exception:
                data = {}

            if resp.status_code != 200:
                last_error = data.get("error", {}).get("message", resp.text[:1000])
                print(f"[CẢNH BÁO] Part {part_number} HTTP {resp.status_code}, lần {attempt}/{OPENAI_PART_RETRIES}: {last_error}")
            else:
                choices = data.get("choices") or []
                if choices:
                    choice = choices[0] or {}
                    msg = choice.get("message") or {}
                    text = msg.get("content") or ""
                    if isinstance(text, list):
                        text = "".join(x.get("text", "") if isinstance(x, dict) else str(x) for x in text)
                    text = str(text).strip()
                    finish_reason = choice.get("finish_reason")
                    usage = data.get("usage", {})
                    _track_openai_cost(usage)
                    if text:
                        print(f"[OPENAI] Part {part_number} OK | finish_reason={finish_reason} | usage={usage}")
                        return text
                    last_error = f"content rỗng; finish_reason={finish_reason}; usage={usage}"
                    if finish_reason == "length" and attempt < total_attempts:
                        force_length_retry = True
                        print(
                            f"[OPENAI] Part {part_number}: content rỗng + finish_reason=length "
                            f"-> retry riêng với 7000 tokens."
                        )
                    elif attempt >= OPENAI_PART_RETRIES:
                        # Không dùng lượt dự phòng cho các lỗi khác.
                        break
                else:
                    last_error = f"không có choices; response={str(data)[:1200]}"
                    if attempt >= OPENAI_PART_RETRIES:
                        break
                print(f"[CẢNH BÁO] Part {part_number} rỗng/lỗi, lần {attempt}/{total_attempts}: {last_error}")
        except requests.exceptions.RequestException as e:
            last_error = f"network/timeout: {e}"
            print(f"[CẢNH BÁO] Part {part_number}, lần {attempt}/{OPENAI_PART_RETRIES}: {last_error}")
        except Exception as e:
            last_error = f"parse/process: {e}"
            print(f"[CẢNH BÁO] Part {part_number}, lần {attempt}/{OPENAI_PART_RETRIES}: {last_error}")

        if force_length_retry and attempt < total_attempts:
            time.sleep(min(RETRY_BACKOFF_SECONDS * attempt, 20))
            continue
        if attempt < OPENAI_PART_RETRIES:
            time.sleep(min(RETRY_BACKOFF_SECONDS * attempt, 20))
        else:
            break

    send_error_alert(f"openai_api_part_{part_number}_failed", f"Không tạo được Part {part_number}. Chi tiết cuối: {last_error}")
    return None


def call_openai_story_plan(caption: str):
    """Lập dàn ý TOÀN BỘ Part 2→6 trước khi viết (yêu cầu của prompt), để mọi manh mối nối logic tới kết.
    Dàn ý chỉ dùng nội bộ, không in ra truyện. Lỗi thì bỏ qua, vẫn viết bình thường."""
    if not OPENAI_API_KEY:
        return None
    prompt = f"""ORIGINAL STORY (PART 1):

{caption}

TASK: Before any part is written, plan the entire continuation of this story in five parts:
""" + "\n".join(f"PART {n}{' (THE END)' if n == LAST_PART else ''}: {PART_ROLES[n]}" for n in STORY_PARTS) + """

Write a concise private story plan (about 300-450 words): the hidden truths, the key clues and where each one appears, how relationships change, the difficult choice in Part 5, and the happy resolution in Part 6. Keep 100% consistency with Part 1. Family-friendly. Output only the plan."""
    try:
        resp = requests.post(
            "https://api.openai.com/v1/chat/completions",
            headers={"Authorization": f"Bearer {OPENAI_API_KEY}", "Content-Type": "application/json"},
            json={"model": OPENAI_MODEL, "messages": [{"role": "user", "content": prompt}],
                  "max_completion_tokens": 1500, "reasoning_effort": "none"},
            timeout=OPENAI_TIMEOUT_SECONDS,
        )
        data = resp.json() if resp.content else {}
        if resp.status_code != 200:
            print(f"[OPENAI] Dàn ý lỗi HTTP {resp.status_code}; viết tiếp không có dàn ý.")
            return None
        content = (((data.get("choices") or [{}])[0].get("message") or {}).get("content") or "").strip()
        _track_openai_cost(data.get("usage"))
        if content:
            print(f"[OPENAI] Đã lập dàn ý truyện ({_word_count(content)} từ) | usage={data.get('usage', {})}")
            return content
    except Exception as exc:
        print(f"[OPENAI] Không lập được dàn ý: {exc}; viết tiếp không có dàn ý.")
    return None


def _strip_program_endings(text: str) -> str:
    """Loại ending/CTA nếu model lỡ tự sinh; code sẽ chèn đúng 1 lần sau validation."""
    if not text:
        return ""
    cleaned = text.strip()
    for ending in PART_ENDINGS.values():
        for variant in (ending, f"**{ending}**"):
            cleaned = cleaned.replace(variant, "")
    # Loại các dòng CTA phổ biến mà model có thể tự thêm ngoài ý muốn.
    cleaned = re.sub(r"(?im)^\s*[-–—]*\s*END OF PART [2-9].*$", "", cleaned)
    cleaned = re.sub(r"(?im)^.*PRESS NEX(?:T)? PART.*$", "", cleaned)
    cleaned = re.sub(r"(?im)^.*LIKE,? SHARE THIS POST.*$", "", cleaned)
    cleaned = re.sub(r"(?im)^.*CLICK\s+\W?NEXT\W?\s+AT THE BOTTOM.*$", "", cleaned)
    cleaned = re.sub(r"(?im)^\s*\W*THE END\W*PLEASE.*$", "", cleaned)
    cleaned = re.sub(r"(?im)^.*COMMENT AND SHARE THIS POST.*$", "", cleaned)
    cleaned = re.sub(r"(?im)^\W*SHARE YOUR THOUGHTS OR FEEDBACK.*$", "", cleaned)
    return cleaned.strip()


def _ensure_part_header(text: str, part_number: int) -> str:
    """Bảo đảm dòng đầu là tiêu đề duy nhất "Part n – Title"; thiếu thì tự thêm, không tạo tiêu đề đôi."""
    text = text.strip()
    lines = text.splitlines()
    if re.match(rf"(?i)^\s*[*#]*\s*PART\s+{part_number}\b", lines[0] if lines else ""):
        return text
    first = lines[0].strip().strip("*# ") if lines else ""
    rest = "\n".join(lines[1:]).strip()
    # Model viết tiêu đề riêng rồi mới tới dòng "Part n ..." -> gộp thành 1 tiêu đề, bỏ tiêu đề đôi.
    m = re.search(rf"(?im)^\s*[*#]*\s*PART\s+{part_number}\b(.*)$", rest)
    if m and first and not re.search(r"[.!?\"”]$", first) and rest[:m.start()].strip() == "":
        tail = m.group(1).strip().strip("*# ").lstrip(":-–— ").strip()
        title = tail or first
        return f"Part {part_number} – {title}\n\n" + rest[m.end():].strip()
    # Dòng đầu ngắn, không có dấu chấm câu -> là tiêu đề model viết thiếu chữ "Part n".
    if len(lines) >= 2 and first and len(first) <= 120 and not re.search(r"[.!?\"”]$", first):
        return f"Part {part_number} – {first}\n\n" + rest
    if re.search(rf"(?im)^\s*[*#]*\s*PART\s+{part_number}\b", text):
        return text
    label = _part_label(part_number)
    return f"{label}\n\n{text}"


def _validate_part(text: str, part_number: int):
    """Validation trước khi cho phép đi tiếp. Không đạt => coi như request lỗi và không tạo TXT."""
    if not text or not text.strip():
        return False, "content rỗng"
    words = len(re.findall(r"\b[\w’'-]+\b", text, flags=re.UNICODE))
    # 2500-3000 là mục tiêu để kiểm soát chi phí. Chỉ <2500 mới là lỗi.
    # Nếu model hiếm khi vượt mục tiêu, vẫn giữ và xuất TXT để không vứt nội dung đã trả tiền.
    if words < STORY_MIN_WORDS:
        return False, f"quá ngắn ({words} từ; bắt buộc tối thiểu {STORY_MIN_WORDS} từ)"
    if part_number != STORY_PARTS[0] and not re.search(rf"(?i)PART\s+{part_number}", text):
        return False, f"thiếu nhãn PART {part_number}"
    return True, f"OK ({words} từ)"


def _word_count(text: str) -> int:
    return len(re.findall(r"\b[\w’'-]+\b", text or "", flags=re.UNICODE))


def call_openai_continue_part(story_context: str, existing_part: str, part_number: int, target_words: int = STORY_TARGET_WORDS):
    """Bổ sung phần còn thiếu thay vì vứt content đã trả tiền và generate lại từ đầu."""
    current_words = _word_count(existing_part)
    need_words = max(100, target_words - current_words)
    # Cho dư nhẹ để model có thể kết thúc tự nhiên, nhưng tránh sinh quá dài/tốn tiền.
    requested_words = min(max(need_words + 40, 150), 750)

    if part_number < LAST_PART:
        ending_instruction = f"End with an unexpected twist, an intriguing revelation, or an open-ended question that creates a natural bridge to Part {part_number + 1}."
    else:
        ending_instruction = "Resolve the remaining story threads with a satisfying, emotionally relieving ending."

    prompt = f"""You are continuing an existing story part. DO NOT rewrite, summarize, or repeat text already written.

STORY CONTEXT:
{story_context}

EXISTING PART {part_number} (already paid for and must be preserved):
{existing_part}

TASK:
Continue PART {part_number} from the exact final sentence above. Add only approximately {requested_words} words. The COMPLETE part should stop around 2000-3000 words, ideally near 2500 words. Stop immediately once it reaches a natural ending; no filler, recap, repetition, or extra scenes.
Keep the same format: each sentence on a separate line, with a blank line between sentences.
Maintain exact continuity, characters, timeline, tone, and facts.
{ending_instruction}
Do NOT add a Part header, headline, END OF PART line, NEXT line, THE END line, Facebook CTA, like/comment/share request, or commentary.
Output ONLY the new continuation paragraphs."""

    last_error = "unknown"
    for attempt in range(1, OPENAI_PART_RETRIES + 1):
        try:
            resp = requests.post(
                "https://api.openai.com/v1/chat/completions",
                headers={"Authorization": f"Bearer {OPENAI_API_KEY}", "Content-Type": "application/json"},
                json={
                    "model": OPENAI_MODEL,
                    "messages": [{"role": "user", "content": prompt}],
                    "reasoning_effort": "none",
                    # Continuation chỉ mua phần còn thiếu; không mở trần 6000 vô ích.
                    "max_completion_tokens": min(2200, max(900, int(requested_words * 1.6) + 300)),
                },
                timeout=OPENAI_TIMEOUT_SECONDS,
            )
            try:
                data = resp.json()
            except Exception:
                data = {}

            if resp.status_code != 200:
                last_error = data.get("error", {}).get("message", resp.text[:1000])
            else:
                choices = data.get("choices") or []
                if choices:
                    choice = choices[0] or {}
                    msg = choice.get("message") or {}
                    extra = msg.get("content") or ""
                    if isinstance(extra, list):
                        extra = "".join(x.get("text", "") if isinstance(x, dict) else str(x) for x in extra)
                    extra = _strip_program_endings(str(extra).strip())
                    if extra:
                        usage = data.get("usage", {})
                        _track_openai_cost(usage)
                        print(f"[OPENAI] Part {part_number} continuation OK | +{_word_count(extra)} từ | usage={usage}")
                        return extra
                    last_error = f"continuation rỗng; finish_reason={choice.get('finish_reason')}; usage={data.get('usage', {})}"
                else:
                    last_error = f"không có choices; response={str(data)[:1200]}"
        except requests.exceptions.RequestException as e:
            last_error = f"network/timeout: {e}"
        except Exception as e:
            last_error = f"parse/process: {e}"

        print(f"[CẢNH BÁO] Bổ sung Part {part_number} lần {attempt}/{OPENAI_PART_RETRIES} thất bại: {last_error}")
        if attempt < OPENAI_PART_RETRIES:
            time.sleep(min(RETRY_BACKOFF_SECONDS * attempt, 20))

    return None


def generate_valid_part(story_context: str, part_number: int):
    """Sinh 1 lần; nếu ngắn thì GIỮ content và chỉ mua thêm phần còn thiếu."""
    raw = call_openai_part(story_context, part_number)
    if not raw:
        send_error_alert(
            f"openai_part_{part_number}_generation_failed",
            f"Part {part_number} không tạo được content nên KHÔNG xuất TXT.",
        )
        return None

    raw = _strip_program_endings(raw)
    raw = _ensure_part_header(raw, part_number)
    words = _word_count(raw)

    # Nếu chưa đủ 2500 từ, tuyệt đối không regenerate toàn bộ.
    # Giữ content và gọi continuation để đạt tối thiểu 2500 từ.
    continuation_rounds = 1
    while words < STORY_MIN_WORDS and continuation_rounds > 0:
        print(f"[OPENAI] Part {part_number} mới có {words} từ -> giữ nguyên và viết bổ sung, KHÔNG regenerate.")
        extra = call_openai_continue_part(story_context, raw, part_number, target_words=STORY_TARGET_WORDS)
        if not extra:
            break
        raw = f"{raw.rstrip()}\n\n{extra.strip()}"
        raw = _strip_program_endings(raw)
        words = _word_count(raw)
        continuation_rounds -= 1

    ok, reason = _validate_part(raw, part_number)
    if ok:
        resolve_error_alert(f"openai_api_part_{part_number}_failed", f"OpenAI đã viết được Part {part_number} trở lại.", quiet=True)
        resolve_error_alert(f"openai_part_{part_number}_generation_failed", f"Đã tạo được Part {part_number}.", quiet=True)
        resolve_error_alert(f"openai_part_{part_number}_validation_failed", f"Part {part_number} đã đạt kiểm tra nội dung.", quiet=True)
        print(f"[OPENAI] Part {part_number} validation: {reason}")
        return raw

    send_error_alert(
        f"openai_part_{part_number}_validation_failed",
        f"Part {part_number} chưa đạt điều kiện hoàn chỉnh nên KHÔNG xuất TXT. Lý do cuối: {reason}",
    )
    return None


def call_openai_story(caption: str):
    """ALL-OR-NOTHING: chỉ trả story khi Part 2, Part 3 và Part 4 đều hoàn chỉnh."""
    print("[OPENAI] Request 1/3: Đang viết Part 2...")
    p2_raw = generate_valid_part(caption, 2)
    if not p2_raw:
        return None

    print("[OPENAI] Request 2/3: Đang viết Part 3 với context Part 1 + Part 2...")
    p3_raw = generate_valid_part(f"{caption}\n\n{p2_raw}", 3)
    if not p3_raw:
        return None

    print("[OPENAI] Request 3/3: Đang viết Part 4 với context Part 1 + Part 2 + Part 3...")
    p4_raw = generate_valid_part(f"{caption}\n\n{p2_raw}\n\n{p3_raw}", 4)
    if not p4_raw:
        return None

    # Ending chỉ chèn sau khi cả content của part đó đã hoàn chỉnh.
    separator = "=" * 60
    part2 = f"{p2_raw}\n\n{_ending_block(2)}"
    part3 = f"{separator}\n\n{p3_raw}\n\n{_ending_block(3)}"
    part4 = f"{separator}\n\n{p4_raw}\n\n{_ending_block(4)}"
    return "\n\n".join((part2, part3, part4))


def validate_complete_story(story_text: str):
    """Cổng cuối: TXT tuyệt đối không được tạo nếu thiếu bất kỳ Part 2/3/4 hoặc ending."""
    if not story_text:
        return False, "story_text rỗng"
    for n in STORY_PARTS:
        if not re.search(rf"(?i)PART\s+{n}", story_text):
            return False, f"thiếu PART {n}"
        if story_text.count(PART_ENDINGS[n]) != 1:
            return False, f"ending Part {n} không xuất hiện đúng 1 lần"
    return True, f"đủ {len(STORY_PARTS)} Part"


def split_story_into_parts(story_text: str):
    """Tách story đã hoàn chỉnh thành 3 nội dung TXT độc lập, không gọi lại OpenAI."""
    ok, reason = validate_complete_story(story_text)
    if not ok:
        raise ValueError(f"Từ chối tách TXT: {reason}")

    separator = "=" * 60
    chunks = story_text.split(separator)
    if len(chunks) != len(STORY_PARTS):
        raise ValueError(f"Không thể tách chính xác {len(STORY_PARTS)} Part (tìm thấy {len(chunks)} khối)")

    parts = {}
    for n, chunk in zip(STORY_PARTS, chunks):
        clean = chunk.replace("**", "").strip() + "\n"
        if not re.search(rf"(?i)PART\s+{n}", clean):
            raise ValueError(f"Khối TXT thứ {n - 1} không chứa PART {n}")
        if clean.count(PART_ENDINGS[n]) != 1:
            raise ValueError(f"TXT Part {n} không có ending đúng 1 lần")
        parts[n] = clean
    return parts


def create_part_txt(part_text: str, part_number: int, out_path: str):
    """Ghi đúng một Part thành một file TXT UTF-8 riêng."""
    if not re.search(rf"(?i)PART\s+{part_number}", part_text):
        raise ValueError(f"Từ chối tạo TXT: thiếu PART {part_number}")
    if part_text.count(PART_ENDINGS[part_number]) != 1:
        raise ValueError(f"Từ chối tạo TXT: ending Part {part_number} không đúng 1 lần")

    with open(out_path, "w", encoding="utf-8", newline="\n") as f:
        f.write(part_text.strip() + "\n")

    if not os.path.exists(out_path) or os.path.getsize(out_path) < 500:
        raise IOError(f"File Part {part_number} TXT không tồn tại hoặc kích thước bất thường")
    return True


def _progress_path(post_id):
    safe = re.sub(r"[^a-zA-Z0-9_]", "_", str(post_id))
    return os.path.join(STORY_PROGRESS_DIR, safe + ".json")


def _save_progress(post_id, progress):
    os.makedirs(STORY_PROGRESS_DIR, exist_ok=True)
    path = _progress_path(post_id)
    tmp = path + ".tmp"
    with open(tmp, "w", encoding="utf-8") as f:
        json.dump(progress, f, ensure_ascii=False)
        f.flush()
        os.fsync(f.fileno())
    os.replace(tmp, path)
    _dash_progress(post_id, progress)


def _load_progress(post_id):
    try:
        with open(_progress_path(post_id), "r", encoding="utf-8") as f:
            value = json.load(f)
        return _migrate_old_checkpoint(value) if isinstance(value, dict) else {}
    except (OSError, ValueError, TypeError):
        return {}


def _migrate_old_checkpoint(state):
    """Checkpoint do bản Son cũ ghi (publish_platform=bioblog_api, web_posts...): đổi sang tên của code chung
    để bài đang đăng dở được đăng tiếp, bài đã đăng không bị đăng lại."""
    if state.get("publish_platform") == "bioblog_api":
        if state.get("web_posts") and not state.get("page6_api_posts"):
            state["page6_api_posts"] = state["web_posts"]
        if state.get("web_links_telegram_sent"):
            state["page6_api_links_sent"] = True
        if state.get("web_publish_blocked") and not state.get("page6_test_blocked"):
            state["page6_test_blocked"] = state["web_publish_blocked"]
        if state.get("web_retry_after") and not state.get("page6_retry_after"):
            state["page6_retry_after"] = state["web_retry_after"]
        state["publish_platform"] = "bioblog_api_page6_test"
    return state


def _retry_due(post_id):
    state = _load_progress(post_id)
    if state.get("gave_up"):
        return False  # đã thử đủ số lần: dừng, chờ người xử lý (không tốn thêm tiền OpenAI)
    return time.time() >= float(state.get("retry_after", 0))


def _normalized_caption(caption):
    """Chỉ loại khác biệt Unicode và khoảng trắng; không ghép truyện gần giống."""
    import unicodedata
    return " ".join(unicodedata.normalize("NFC", caption).split())


def _cache_key(caption):
    return hashlib.sha256(json.dumps({"caption": _normalized_caption(caption), "model": OPENAI_MODEL, "rules": STORY_WRITING_RULES, "v": 2}, ensure_ascii=False, sort_keys=True).encode("utf-8")).hexdigest()


def _cache_path(caption):
    return os.path.join(STORY_CACHE_DIR, _cache_key(caption) + ".json")


def _valid_cached_parts(parts):
    return isinstance(parts, dict) and all(
        isinstance(parts.get(str(n)), str) and _validate_part(parts[str(n)], n)[0]
        for n in STORY_PARTS
    )


def _cache_read(caption):
    if not ENABLE_STORY_CACHE:
        return None
    path = _cache_path(caption)
    try:
        with open(path, encoding="utf-8") as f:
            entry = json.load(f)
        if entry.get("caption_normalized") == _normalized_caption(caption) and _valid_cached_parts(entry.get("parts")):
            return dict(entry["parts"])
    except (OSError, ValueError, TypeError, AttributeError):
        pass
    return None


def _cache_write(caption, parts):
    if not ENABLE_STORY_CACHE or not _valid_cached_parts(parts):
        return
    os.makedirs(STORY_CACHE_DIR, exist_ok=True)
    path = _cache_path(caption)
    temp = path + ".tmp"
    with open(temp, "w", encoding="utf-8") as f:
        json.dump({"caption_normalized": _normalized_caption(caption), "parts": parts}, f, ensure_ascii=False)
        f.flush()
        os.fsync(f.fileno())
    os.replace(temp, path)


def _story_links_for_alert(state):
    """3 link thật đã đăng web (API thường hoặc chapter). Thiếu bất kỳ link nào -> None."""
    posts = state.get("page6_api_posts") or state.get("page6_chapter_posts") or {}
    links = {n: (posts.get(str(n)) or {}).get("url") for n in STORY_PARTS}
    return links if state.get("web_publish_complete") and all(links.values()) else None


def _alert_with_note(alert_text, note):
    """Thay dòng "⏳ Đang tạo file TXT..." / "🔄 Tiếp tục..." bằng 3 link (hoặc ghi chú)."""
    lines = alert_text.split("\n")
    out, replaced = [], False
    for line in lines:
        if line.startswith("⏳ Đang tạo file TXT") or line.startswith("🔄 Tiếp tục tạo/gửi"):
            if note and not replaced:
                out.append(note)
            replaced = True
            continue
        out.append(line)
    if note and not replaced:
        out.append(note)
    return "\n".join(out)


def _send_pending_alert(post_id, alert_text, note, links_included=False):
    """Gửi thông báo BÀI ĐANG LÊN đang chờ (đúng 1 lần). Trả False nếu Telegram chưa nhận."""
    state = _load_progress(post_id)
    if not state.get("alert_pending"):
        return True
    if not alert_text:
        return True
    with TELEGRAM_GROUP_LOCK:
        print(f"[ALERT-SEND] {post_id}: gửi Telegram BÀI ĐANG LÊN" + (" kèm link truyện." if links_included else "."))
        # Các ghi chú bị dời (đã chờ) gộp vào CHUNG tin BÀI ĐANG LÊN, không gửi thành tin riêng.
        held = [str(x).strip() for x in (state.get("deferred_notes") or []) if str(x).strip()]
        if held:
            note = "\n".join(([note] if note else []) + held)
        if not send_telegram_message(_alert_with_note(alert_text, note)):
            return False
        key = state.get("alert_key")
        if key:
            already_notified.add(key)
            save_notified(already_notified)
        state = _load_progress(post_id)
        state.pop("alert_pending", None)
        if held:
            state.pop("deferred_notes", None)
        if links_included:
            state["page6_api_links_sent"] = True
        _save_progress(post_id, state)
        print(f"[ALERT-SENT] {post_id}: đã lưu notified sau khi gửi Telegram.")
    return True


def _links_deferred(post_id):
    st = _load_progress(post_id)
    return bool(st.get("defer_links_to_alert") and st.get("alert_pending"))


def _telegram_or_defer(post_id, text, state=None):
    """Khi thông báo bài còn đang chờ: dời tin phụ (ảnh tạm, kho truyện...) ra SAU thông báo + TXT.
    Truyền state đang dùng để không bị bản lưu sau ghi đè mất ghi chú."""
    if state is None:
        state = _load_progress(post_id)
    if state.get("alert_pending"):
        state.setdefault("deferred_notes", []).append(text)
        _save_progress(post_id, state)
        return True
    return send_telegram_message(text)


def _flush_deferred_notes(post_id):
    state = _load_progress(post_id)
    notes = state.get("deferred_notes") or []
    while notes:
        if not send_telegram_message(notes[0]):
            break
        notes.pop(0)
        _save_progress(post_id, state)
    if not notes and "deferred_notes" in state:
        state.pop("deferred_notes", None)
        _save_progress(post_id, state)


def _resume_story(page_name, post_id, caption, alert_text=""):
    """Persist each successful part; only generate missing parts. Never re-buy saved parts."""
    state = _load_progress(post_id)
    if state.get("caption") and state["caption"] != caption:
        # A changed caption cannot safely be combined with already-generated parts.
        send_error_alert("caption_changed_" + str(post_id), f"Bài {post_id}: caption đã thay đổi; giữ bản đã lưu, không tạo lại để tránh phí trùng.")
        return False
    if not state:
        state = {"caption": caption, "parts": {}, "sent": [], "retry_after": 0}
        _save_progress(post_id, state)  # fail closed before any paid request
    if not state.get("page_name"):
        state["page_name"] = page_name
        _save_progress(post_id, state)
    parts = state.setdefault("parts", {})
    # Chỉ áp dụng cache nếu bài hiện tại chưa sinh phần nào.
    if not parts:
        cached = _cache_read(caption)
        if cached:
            parts.update(cached)
            state["cache_reused"] = True
            _save_progress(post_id, state)
            _telegram_or_defer(post_id, f"♻️ Bài {post_id}: tái sử dụng Part 2–6 từ kho truyện; không gọi OpenAI.", state)
    # Lập dàn ý toàn truyện 1 lần trước Part 2 (lưu checkpoint, không lập lại).
    if not all(str(n) in parts for n in STORY_PARTS) and "story_plan" not in state:
        state["story_plan"] = call_openai_story_plan(caption) or ""
        _save_progress(post_id, state)
    plan = state.get("story_plan") or ""
    for n in STORY_PARTS:
        key = str(n)
        if key in parts:
            valid, reason = _validate_part(parts[key], n)
            if not valid:
                raise ValueError(f"Part {n} đã lưu không hợp lệ ({reason}); không tự mua lại")
            continue
        context = (("[PRIVATE STORY PLAN — follow it, never print it]\n" + plan + "\n[END OF PLAN]\n\nPART 1 (ORIGINAL STORY):\n") if plan else "") \
            + caption + "".join("\n\n" + parts[str(k)] for k in STORY_PARTS if k < n)
        print(f"[OPENAI] Bài {post_id}: tiếp tục Part {n}, giữ các Part đã lưu.")
        result = generate_valid_part(context, n)
        if not result:
            return False
        parts[key] = result
        _save_progress(post_id, state)  # atomic checkpoint immediately after success

    _cache_write(caption, parts)
    story = "\n\n".join((
        ("=" * 60 + "\n\n" if n > 2 else "") + parts[str(n)] + "\n\n" + _ending_block(n)
        for n in STORY_PARTS
    ))
    # Vẫn kiểm tra nội dung 3 phần trước khi xuất bản web.
    outputs = split_story_into_parts(story)
    # Đăng web TRƯỚC khi gửi thông báo để chèn 3 link vào thông báo BÀI ĐANG LÊN.
    web_on = bool(state.get("auto_publish_eligible") and ENABLE_PAGE6_WEB_TEST
                  and _web_publish_allowed(_page6_number_for_post(post_id)))
    if state.get("alert_pending"):
        if web_on:
            state["defer_links_to_alert"] = True
            _save_progress(post_id, state)
            try:
                _page6_try_publish_once(post_id)
            except Exception as exc:  # web lỗi không được chặn thông báo/TXT
                print(f"[PAGE6] {post_id}: đăng web lỗi trước thông báo: {exc}", flush=True)
        state = _load_progress(post_id)
    links = _story_links_for_alert(state) if web_on else None
    group_lock_held = False
    if state.get("alert_pending"):
        TELEGRAM_GROUP_LOCK.acquire()  # giữ khóa xuyên suốt: thông báo + 3 TXT liền nhau
        group_lock_held = True
        if links:
            note = _link_lines(links)
        elif web_on:
            note = "⚠️ Web chưa đăng xong — link truyện sẽ gửi riêng ngay khi bot đăng được."
        else:
            note = ""
        if not _send_pending_alert(post_id, alert_text, note, links_included=bool(links)):
            TELEGRAM_GROUP_LOCK.release()
            return False
        state = _load_progress(post_id)
    try:
        if not _resume_send_txt(page_name, post_id, state, outputs):
            return False
    finally:
        if group_lock_held:
            TELEGRAM_GROUP_LOCK.release()
    _flush_deferred_notes(post_id)
    state = _load_progress(post_id)
    if state.pop("defer_links_to_alert", None):
        _save_progress(post_id, state)
    # Web xong nhưng link chưa nằm trong thông báo (ví dụ luồng khác đăng xong cùng lúc) -> gửi tin link riêng.
    if (web_on and state.get("web_publish_complete") and not state.get("page6_api_links_sent")
            and _story_links_for_alert(state)):
        links = _story_links_for_alert(state)
        if send_telegram_message(_link_lines(links)):
            state["page6_api_links_sent"] = True
            _save_progress(post_id, state)
    return _resume_finish(post_id, state)


def _resume_send_txt(page_name, post_id, state, outputs):
    sent = state.setdefault("sent", [])
    for n in STORY_PARTS:
        if n in sent:
            continue
        if SEND_STORY_TXT_TELEGRAM:
            path = f"/tmp/story_{re.sub(r'[^a-zA-Z0-9_]', '_', str(post_id))}_PART_{n}.txt"
            try:
                create_part_txt(outputs[n], n, path)
                if not send_telegram_document(path, caption=f"📄 PART {n} — Page: {page_name}"):
                    return False
            finally:
                if os.path.exists(path):
                    os.remove(path)
        # 'sent' là checkpoint đã xử lý phần, để web publishing không bị chặn.
        sent.append(n)
        _save_progress(post_id, state)
    return True


def _resume_finish(post_id, state):
    # Chỉ những bài được worker xác nhận mới sau mốc kích hoạt mới tự xuất bản.
    # Không backfill những checkpoint cũ đã hoàn thành trước bản nâng cấp.
    if state.get("auto_publish_eligible") and ENABLE_PAGE6_WEB_TEST and _web_publish_allowed(_page6_number_for_post(post_id)):
        if not state.get("web_publish_complete"):
            _page6_try_publish_once(post_id)
    story_completed.add(str(post_id))
    save_story_completed(story_completed)
    _dash_progress(post_id, _load_progress(post_id), done=True)
    resolve_error_alert("story_resume_" + str(post_id), f"Bài {post_id} đã gửi đủ 3 file TXT.")
    resolve_error_alert(f"worker_{post_id}", f"Bài {post_id} đã xử lý xong.")
    print(f"[OPENAI] Bài {post_id}: đã hoàn tất Part 2/3/4, không tạo lại.")
    return True



# ==================== WEBSITE PUBLISH ====================
# Chỉ sau khi 3 TXT đã hoàn tất, Telegram /publish POST_ID mới cho phép xuất bản.

def _story_title(part2):
    for line in part2.splitlines():
        line = line.strip().strip("*# ")
        # Tiêu đề mới dạng "Part 2 – Title": lấy phần Title làm tên truyện.
        line = re.sub(r"(?i)^PART\s*2\s*[:\-–—]\s*", "", line).strip()
        if line and not re.fullmatch(r"PART\s+2", line, re.I):
            return line[:180]
    return "Story continuation"


def _web_part_title(base_title, n, page_number):
    """Có mã Page: "PART 2: The Lifeboat Key6 026". Không có mã Page: "PART 2: The Lifeboat Key 026"."""
    page_number = int(page_number) if page_number is not None else None
    title = base_title.strip()
    title = re.sub(r"(?i)^PART\s*[2-9](?:\s*\(THE END\))?\s*[:\-–—]?\s*", "", title).strip()
    # Xóa hậu tố từ các bản code cũ (FB Page ID dài hoặc mã số ngắn).
    title = re.sub(r"\s*\d{1,20}\s+" + re.escape(AUTHOR_CODE) + r"$", "", title, flags=re.I).strip()
    title = re.sub(r"\s+" + re.escape(AUTHOR_CODE) + r"$", "", title, flags=re.I).strip()
    # Gỡ mã Page cũ dính sát chữ cuối nếu tiêu đề đã được chuẩn hóa trước đó.
    title = re.sub(r"(?<=\D)(?:" + "|".join(map(str, sorted(PAGE_NUMBER_BY_NAME.values(), key=lambda x: -len(str(x))))) + r")$", "", title).strip() if re.search(r"\d$", title) and re.search(r"\s+" + re.escape(AUTHOR_CODE) + r"$", base_title.strip(), flags=re.I) else title
    prefix = f"{_part_label(n)}: "
    if page_number is None:
        return f"{prefix}{title} {AUTHOR_CODE}"
    return f"{prefix}{title}{page_number} {AUTHOR_CODE}"


def _story_body(raw, part):
    raw = _strip_program_endings(raw)
    raw = re.sub(r"(?im)^\s*PART\s+%d(?:\s*\(THE END\))?\s*$" % part, "", raw).strip()
    # Giữ nguyên dòng tiêu đề "Part n – Title" cho MỌI phần, kể cả Part 2 (trước đây Part 2 bị cắt mất tiêu đề).
    return raw


def _to_html(body, navigation=None):
    paragraphs = re.split(r"\n\s*\n", body.strip())
    def _para(p):
        safe = html.escape(p).replace("\n", "<br>")
        # Chuyển **chữ đậm** kiểu markdown thành thẻ HTML, tránh hiện nguyên dấu ** trên web.
        safe = re.sub(r"\*\*(.+?)\*\*", r"<strong>\1</strong>", safe, flags=re.S)
        return "<p>" + safe + "</p>"
    content = "\n".join(_para(p) for p in paragraphs if p.strip())
    if navigation:
        content += '<hr><nav aria-label="Story chapters">' + " | ".join(
            '<a href="%s">%s</a>' % (html.escape(url, quote=True), html.escape(label))
            for label, url in navigation
        ) + '</nav>'
    return content


def _web_login():
    """Đăng nhập bằng Laravel session và CSRF; kiểm tra API /me trước khi ghi."""
    if not WEB_ADMIN_EMAIL or not WEB_ADMIN_PASSWORD:
        raise RuntimeError("Thiếu WEB_ADMIN_EMAIL hoặc WEB_ADMIN_PASSWORD")
    session = requests.Session()
    login_url = WEB_BASE_URL + WEB_LOGIN_PATH
    r = session.get(login_url, timeout=25)
    r.raise_for_status()
    patterns = (
        r'<input[^>]*name=["\']_token["\'][^>]*value=["\']([^"\']+)',
        r'<meta[^>]*name=["\']csrf-token["\'][^>]*content=["\']([^"\']+)',
    )
    token = next((html.unescape(m.group(1)) for pattern in patterns if (m := re.search(pattern, r.text, re.I))), None)
    if not token:
        raise RuntimeError("Không tìm thấy CSRF trong form đăng nhập")
    form = {"email": WEB_ADMIN_EMAIL, "password": WEB_ADMIN_PASSWORD, "_token": token}
    result = session.post(login_url, data=form, headers={"Referer": login_url}, timeout=25, allow_redirects=False)
    if result.status_code not in (302, 303):
        raise RuntimeError(f"Đăng nhập không trả redirect hợp lệ: HTTP {result.status_code}")
    redirect = result.headers.get("Location", "")
    if "dashboard" not in redirect and "admin" not in redirect:
        raise RuntimeError("Đăng nhập không chuyển đến Admin; có thể sai thông tin")
    session.headers.update({"Accept": "application/json", "X-Requested-With": "XMLHttpRequest"})
    # Laravel session thường xoay CSRF token sau login: lấy token mới ở trang admin.
    dashboard = session.get(WEB_BASE_URL + "/admin/dashboard", timeout=25)
    dashboard.raise_for_status()
    fresh = re.search(r'<meta[^>]*name=["\']csrf-token["\'][^>]*content=["\']([^"\']+)', dashboard.text, re.I)
    if fresh:
        token = html.unescape(fresh.group(1))
    session.headers["X-CSRF-TOKEN"] = token
    # Cookie XSRF-TOKEN tự động được requests gửi kèm.
    xsrf = session.cookies.get("XSRF-TOKEN")
    if xsrf:
        from urllib.parse import unquote
        session.headers["X-XSRF-TOKEN"] = unquote(xsrf)
    me = session.get(WEB_BASE_URL + "/admin/api/v1/me", timeout=25)
    if me.status_code != 200:
        raise RuntimeError(f"Không xác minh được phiên Admin qua /me: HTTP {me.status_code}")
    try:
        info = me.json()
    except ValueError:
        raise RuntimeError("API /me không trả JSON")
    if not info:
        raise RuntimeError("API /me trả dữ liệu rỗng")
    return session


def _facebook_original_image(post_id, page_token):
    """Tìm ảnh gốc của bài (ưu tiên ảnh full). Thử nhiều cách hỏi vì Reel/video có thể không hỗ trợ một số trường.
    Không lấy được thì trả None (KHÔNG làm hỏng việc đăng web)."""
    last_err = None
    for fields in ("full_picture,attachments{type,media,subattachments{media,type}}",
                   "full_picture", "attachments{media,subattachments{media}}", "picture"):
        try:
            response = requests.get(f"{GRAPH_URL}/{post_id}", params={"fields": fields, "access_token": page_token}, timeout=30)
            obj = response.json() if response.content else {}
        except Exception as exc:
            last_err = exc
            continue
        if response.status_code != 200 or not isinstance(obj, dict) or obj.get("error"):
            last_err = ((obj.get("error") or {}).get("message") if isinstance(obj, dict) else None) or f"HTTP {response.status_code}"
            continue
        attachments = ((obj.get("attachments") or {}).get("data") or [])
        candidates = []
        for att in attachments:
            candidates.append(((att.get("media") or {}).get("image") or {}).get("src"))
            for sub in ((att.get("subattachments") or {}).get("data") or []):
                candidates.append(((sub.get("media") or {}).get("image") or {}).get("src"))
        candidates += [obj.get("full_picture"), obj.get("picture")]
        url = next((u for u in candidates if isinstance(u, str) and u.startswith("https://")), None)
        if url:
            return url
    print(f"[WEB-IMAGE] {post_id}: Facebook không trả ảnh của bài ({_mask_secrets(str(last_err))[:200]}); đăng web không ảnh.", flush=True)
    return None


def _download_facebook_image(image_url):
    """Giới hạn domain và dung lượng, tránh truy cập URL tùy ý."""
    host = (urlparse(image_url).hostname or "").lower()
    if not (host == "fbcdn.net" or host.endswith(".fbcdn.net") or
            host == "fbsbx.com" or host.endswith(".fbsbx.com")):
        raise RuntimeError("URL ảnh Facebook không thuộc miền CDN được phép")
    with requests.get(image_url, timeout=50, stream=True, allow_redirects=False) as response:
        response.raise_for_status()
        chunks, size = [], 0
        for chunk in response.iter_content(128 * 1024):
            size += len(chunk)
            if size > WEB_IMAGE_MAX_BYTES:
                raise RuntimeError("Ảnh Facebook vượt giới hạn 15MB")
            chunks.append(chunk)
        raw = b"".join(chunks)
    if raw.startswith(b"\x89PNG\r\n\x1a\n"):
        return raw, "image/png", "png"
    if raw.startswith(b"\xff\xd8\xff"):
        return raw, "image/jpeg", "jpg"
    if raw.startswith(b"RIFF") and raw[8:12] == b"WEBP":
        return raw, "image/webp", "webp"
    raise RuntimeError("Không nhận diện được ảnh PNG/JPEG/WebP từ Facebook")


def _web_upload_via_storage(raw, content_type, ext, post_id):
    """Upload ảnh qua API công khai của website (tài liệu: POST storage.../api/v1/files, token bsu_).
    Trả về URL vĩnh viễn của ảnh (không phải fbcdn hết hạn). Không cần đăng nhập admin."""
    website = WEB_UPLOAD_WEBSITE or urlparse(WEB_BASE_URL).hostname or ""
    fname = f"fb_{post_id.replace('_', '-')}.{ext}"
    resp = requests.post(
        WEB_UPLOAD_URL,
        headers={"Authorization": "Bearer " + WEB_UPLOAD_TOKEN, "Accept": "application/json"},
        data={"provider": "blog", "website": website},
        files={"file": (fname, raw, content_type)},
        timeout=100,
    )
    if resp.status_code not in (200, 201):
        raise RuntimeError(f"Upload ảnh lỗi HTTP {resp.status_code}: {resp.text[:200]}")
    body = resp.json() if resp.content else {}
    data = body.get("data", body) if isinstance(body, dict) else {}
    url = data.get("url") if isinstance(data, dict) else None
    if not isinstance(url, str) or not url.startswith("https://"):
        raise RuntimeError("Upload ảnh không trả URL HTTPS")
    return url


def _web_upload_featured_image(session, post_id, page_token):
    image_url = _facebook_original_image(post_id, page_token)
    if not image_url:
        if WEB_ALLOW_IMAGE_FALLBACK and WEB_POST_IMAGE_URL.startswith("https://"):
            return WEB_POST_IMAGE_URL
        raise RuntimeError("Không lấy được ảnh gốc Facebook; dừng đăng web")
    raw, content_type, ext = _download_facebook_image(image_url)
    if WEB_UPLOAD_TOKEN:
        return _web_upload_via_storage(raw, content_type, ext, post_id)
    names = [f"fb_{post_id.replace('_', '-')}.{ext}", f"fb-{int(time.time())}.{ext}", f"img-{int(time.time())}.{ext}"]
    resp = None
    for attempt, fname in enumerate(names, 1):
        payload = {"fileName": fname, "contentType": content_type, "size": len(raw),
                   "auditContext": {"record_type": "Post", "action_label": "upload_featured_image"}}
        resp = session.post(WEB_BASE_URL + "/admin/api/v1/uploads/presigned-image-url",
            json=payload, headers={"Origin": WEB_BASE_URL,
                                   "Referer": WEB_BASE_URL + "/admin/posts/new"}, timeout=40)
        if resp.status_code < 500:
            break
        print(f"[WEB-IMAGE] presigned HTTP {resp.status_code} (lần {attempt}/{len(names)}): {resp.text[:160]!r}", flush=True)
        if attempt < len(names):
            time.sleep(4 * attempt)
    resp.raise_for_status()
    data = (resp.json().get("data") or {})
    upload = data.get("upload") or {}
    signed_url, public_url = upload.get("url"), data.get("fileUrl")
    if upload.get("method") != "PUT" or not signed_url or not public_url:
        raise RuntimeError("API cấp URL upload thiếu upload.url/fileUrl")
    signed_host = (urlparse(signed_url).hostname or "").lower()
    public_host = (urlparse(public_url).hostname or "").lower()
    # Mỗi website có thể dùng kho ảnh khác nhau, nên không gắn cứng domain; chỉ bắt buộc HTTPS.
    if not (signed_host and public_host and
            urlparse(signed_url).scheme == urlparse(public_url).scheme == "https"):
        raise RuntimeError("API trả URL ảnh không hợp lệ (thiếu domain hoặc không phải HTTPS)")
    headers = dict(upload.get("headers") or {})
    headers["Content-Type"] = content_type
    # requests tự xác định Content-Length khớp bytes; không chuyển Cookie admin lên R2.
    headers.pop("Content-Length", None)
    put = requests.put(signed_url, data=raw, headers=headers, timeout=100)
    if put.status_code not in (200, 201, 204):
        raise RuntimeError(f"R2 upload ảnh thất bại HTTP {put.status_code}")
    return public_url


def _web_featured_image_or_fallback(post_id, page_token):
    """Đăng nhập admin + tải ảnh lên web. Lỗi tạm thời (500/522...) thì thử lại; nếu vẫn lỗi thì dùng
    thẳng link ảnh gốc Facebook (API chỉ cần URL) để KHÔNG chặn việc đăng bài.
    Trả (url, kiểu): kiểu False = ảnh trên web; True = tạm link Facebook; "none" = không có ảnh (vẫn đăng bài)."""
    if not _facebook_original_image(post_id, page_token):
        return "", "none"
    last = None
    for attempt in range(1, 4):
        try:
            session = _web_login()
            return _web_upload_featured_image(session, post_id, page_token), False
        except Exception as exc:
            last = exc
            print(f"[WEB-IMAGE] tải ảnh lên web lỗi (lần {attempt}/3): {exc}", flush=True)
            time.sleep(6 * attempt)
    fb_url = _facebook_original_image(post_id, page_token)
    if not fb_url:
        return "", "none"
    print(f"[WEB-IMAGE] dùng tạm link ảnh Facebook vì web lỗi: {last}", flush=True)
    return fb_url, True


def _web_create_post(session, title, body_html, image_url, slug=""):
    payload = {
        "title": title, "slug": slug, "description": body_html,
        "image": image_url, "is_active": WEB_POSTS_PUBLIC,
        "is_home": False, "is_top": False, "next_chapter": "", "prev_chapter": "",
        "selected_categories": [], "selected_tags": [],
        "seo_description": "", "seo_keywords": "", "seo_title": "", "series_id": None,
    }
    response = session.post(WEB_BASE_URL + "/admin/api/v1/posts", json=payload, timeout=45,
                            headers={"Origin": WEB_BASE_URL, "Referer": WEB_BASE_URL + "/admin/posts/new"})
    if response.status_code != 201:
        raise RuntimeError(f"Website HTTP {response.status_code}: {response.text[:250]}")
    data = response.json()
    if data.get("ok") is not True:
        raise RuntimeError("Website không xác nhận ok=true")
    record = data.get("data") or {}
    link = record.get("public_url") or record.get("permalink")
    parsed = urlparse(link or "")
    if parsed.scheme != "https" or parsed.netloc != urlparse(WEB_BASE_URL).netloc:
        raise RuntimeError("Website trả về public_url không hợp lệ")
    return {"url": link, "id": record.get("id"), "slug": record.get("slug")}


def _web_update_chapter(session, post_record, title, description, image_url, prev_slug="", next_slug="", series_id=None):
    """PUT đúng payload đã quan sát trong DevTools, với slug chương liền kề."""
    post_id = post_record.get("id")
    if not post_id or not post_record.get("slug"):
        raise RuntimeError("Thiếu id/slug của bài web")
    payload = {"title": title, "slug": post_record["slug"], "description": description,
               "is_active": WEB_POSTS_PUBLIC, "is_home": False, "is_top": False,
               "image": image_url, "selected_categories": [], "selected_tags": [],
               "seo_description": None, "seo_keywords": None, "seo_title": None,
               "series_id": int(series_id) if series_id else None,
               "next_chapter": next_slug, "prev_chapter": prev_slug, "version": "1"}
    response = session.put(f"{WEB_BASE_URL}/admin/api/v1/posts/{post_id}", json=payload,
        headers={"Origin": WEB_BASE_URL, "Referer": f"{WEB_BASE_URL}/admin/posts/{post_id}/edit"}, timeout=45)
    if response.status_code != 200:
        print(f"[PAGE6-NAV-ERROR] PUT post_id={post_id} HTTP={response.status_code} body={response.text[:400]}", flush=True)
        raise RuntimeError(f"Không cập nhật được liên kết chương post_id={post_id}: HTTP {response.status_code}: {response.text[:200]}")
    result = response.json()
    if result.get("ok") is not True:
        print(f"[PAGE6-NAV-ERROR] PUT post_id={post_id} JSON={str(result)[:400]}", flush=True)
        raise RuntimeError(f"API sửa bài post_id={post_id} không xác nhận ok=true")


def _wp_request(method, path, **kwargs):
    if not WP_USERNAME or not WP_APPLICATION_PASSWORD:
        raise RuntimeError("Thiếu WP_USERNAME hoặc WP_APPLICATION_PASSWORD")
    response = requests.request(method, WP_BASE_URL + path,
        auth=(WP_USERNAME, WP_APPLICATION_PASSWORD), timeout=65, **kwargs)
    if response.status_code >= 400:
        raise RuntimeError(f"WordPress {method} {path}: HTTP {response.status_code}: {response.text[:350]}")
    return response.json()


def _wp_upload_featured_image(post_id, page_token):
    source = _facebook_original_image(post_id, page_token)
    if not source:
        raise RuntimeError("Không có ảnh Facebook gốc để đăng WordPress")
    raw, mime, ext = _download_facebook_image(source)
    filename = f"fb_{post_id.replace('_', '-')}.{ext}"
    response = _wp_request("POST", "/wp-json/wp/v2/media", data=raw,
        headers={"Content-Type": mime, "Content-Disposition": f'attachment; filename="{filename}"'})
    if not response.get("id"):
        raise RuntimeError("WordPress không trả media ID")
    return int(response["id"])


def _wp_create_post(title, body_html, media_id):
    record = _wp_request("POST", "/wp-json/wp/v2/posts", json={
        "title": title, "content": body_html,
        "status": "publish" if WP_POSTS_PUBLIC else "draft", "featured_media": media_id})
    if not record.get("id"):
        raise RuntimeError("WordPress không trả post ID")
    return {"id": record["id"], "url": record.get("link", ""), "slug": record.get("slug", "")}


def _wp_update_post(post_record, body_html):
    return _wp_request("POST", f"/wp-json/wp/v2/posts/{int(post_record['id'])}", json={"content": body_html})


# WordPress: ending khớp nguyên văn TXT, các liên kết chương là thẻ <a> bấm được.
def _wp_chapter_html(parts, n, records):
    content = _to_html(_story_body(parts[str(n)], n))
    content += "\n" + _to_html(_ending_block(n))
    links = []
    if n > 2:
        url = records.get(str(n-1), {}).get("url")
        if not url:
            raise RuntimeError(f"Thiếu URL Part {n-1} để tạo liên kết chương")
        links.append((f"← PREVIOUS: PART {n-1}", url))
    if n < LAST_PART:
        url = records.get(str(n+1), {}).get("url")
        if not url:
            raise RuntimeError(f"Thiếu URL Part {n+1} để tạo liên kết chương")
        links.append((f"NEXT: PART {n+1} →", url))
    if links:
        content += '\n<nav aria-label="Story chapter links" class="story-chapter-links">'
        for label, url in links:
            parsed = urlparse(url)
            if parsed.scheme != "https" or parsed.netloc != urlparse(WP_BASE_URL).netloc:
                raise RuntimeError("URL chương WordPress không thuộc website đang chọn")
            content += '<p><a href="%s"><strong>%s</strong></a></p>' % (
                html.escape(url, quote=True), html.escape(label))
        content += '</nav>'
    return content


def repair_existing_wordpress_links(post_id):
    """Chỉ cập nhật 3 bài WordPress đã tồn tại; KHÔNG tạo bài, ảnh hay gọi OpenAI."""
    state = _load_progress(post_id)
    if state.get("publish_platform") != "wordpress" or state.get("publish_target") != WP_BASE_URL:
        raise RuntimeError("Checkpoint không thuộc WordPress đang chọn")
    records = state.get("web_posts") or {}
    parts = state.get("parts") or {}
    if not all(records.get(str(n), {}).get("id") and records[str(n)].get("url")
               and parts.get(str(n)) for n in STORY_PARTS):
        raise RuntimeError("Checkpoint chưa đủ 3 chương WordPress; không sửa để tránh sai bài")
    for n in STORY_PARTS:
        _wp_update_post(records[str(n)], _wp_chapter_html(parts, n, records))
        print(f"[WP-REPAIR] {post_id}: updated Part {n}")
    state["wp_chapter_format_version"] = 2
    _save_progress(post_id, state)


def _wp_repair_requested_once():
    post_id = os.getenv("WP_REPAIR_EXISTING_POST_ID", "").strip()
    if not post_id:
        return
    if not re.fullmatch(r"\d+_\d+", post_id):
        print("[WP-REPAIR] WP_REPAIR_EXISTING_POST_ID không hợp lệ")
        return
    try:
        repair_existing_wordpress_links(post_id)
    except Exception as exc:
        print(f"[WP-REPAIR] {post_id}: lỗi: {exc}")


def publish_wordpress_story(post_id):
    post_id = str(post_id).strip()
    if not re.fullmatch(r"\d+_\d+", post_id):
        raise ValueError("POST_ID không hợp lệ")
    state = _load_progress(post_id)
    if not all(str(n) in (state.get("parts") or {}) for n in STORY_PARTS) or not all(n in state.get("sent", []) for n in STORY_PARTS):
        raise RuntimeError("Chưa gửi đủ ba TXT")
    if not ENABLE_WEB_PUBLISH_TEST:
        raise RuntimeError("ENABLE_WEB_PUBLISH_TEST=false")
    target = WP_BASE_URL
    if state.get("publish_target") and state["publish_target"] != target:
        raise RuntimeError("Checkpoint thuộc website khác; không tự chuyển bài đã đăng dở")
    if state.get("web_posts") and not state.get("publish_target"):
        raise RuntimeError("Checkpoint cũ đã có bài web nhưng chưa ghi domain; cần xác minh thủ công")
    state["publish_target"] = target
    state["publish_platform"] = "wordpress"
    _save_progress(post_id, state)
    if state.get("web_posts") and not state.get("publish_target"):
        raise RuntimeError("Checkpoint cũ đã có bài web nhưng chưa ghi domain; cần xác minh thủ công")
    records = state.setdefault("web_posts", {})
    parts = state["parts"]
    base_title = _story_title(parts["2"])
    page_id = post_id.split("_", 1)[0]
    page_name = state.get("page_name")
    if not page_name:
        page = next((p for p in get_managed_pages() if str(p.get("id")) == page_id), None)
        page_name = (page or {}).get("name")
    page_number = _page_number_or_none(page_name, page_id)
    media_id = state.get("wp_media_id")
    if not media_id:
        page = next((p for p in get_managed_pages() if str(p.get("id")) == page_id), None)
        if not page or not page.get("access_token"):
            raise RuntimeError("Thiếu Facebook Page token để lấy ảnh")
        media_id = _wp_upload_featured_image(post_id, page["access_token"])
        state["wp_media_id"] = media_id
        _save_progress(post_id, state)
    for n in (4, 3, 2):
        key = str(n)
        if records.get(key, {}).get("id"):
            continue
        nav = [(f"READ PART {n+1}", records[str(n+1)]["url"])] if n < LAST_PART and records.get(str(n+1), {}).get("url") else []
        title = _web_part_title(base_title, n, page_number)
        records[key] = _wp_create_post(title, _to_html(_story_body(parts[key], n)) + "\n" + _to_html(_ending_block(n)), media_id)
        _save_progress(post_id, state)
        print(f"[WORDPRESS] {post_id}: created Part {n}, ID={records[key]['id']}")
    # Version 2: ghi lại tất cả chương kể cả checkpoint cũ đã đánh dấu linked.
    if state.get("wp_chapter_format_version") != 2:
        for n in STORY_PARTS:
            _wp_update_post(records[str(n)], _wp_chapter_html(parts, n, records))
            _save_progress(post_id, state)
        state["wp_chapter_format_version"] = 2
        state["web_linked"] = [2, 3, 4]
        _save_progress(post_id, state)
    if not state.get("web_links_telegram_sent"):
        message = _link_lines({n: records[str(n)]["url"] for n in STORY_PARTS})
        if not all(records[str(n)].get("url") for n in STORY_PARTS):
            raise RuntimeError("WordPress thiếu link chương")
        if not send_telegram_message(message):
            raise RuntimeError("Telegram chưa xác nhận thông báo ba link")
        state["web_links_telegram_sent"] = True
        _save_progress(post_id, state)


def publish_approved_story(post_id):
    if not _web_publish_allowed(_page6_number_for_post(post_id)):
        raise RuntimeError("Page này chưa được bật đăng web (xem biến WEB_PUBLISH_PAGES)")
    return publish_page6_bioblog_test(post_id)


def generate_and_send_story_continuation(page_name: str, post_id: str, caption: str, alert_text: str = ""):
    if not ENABLE_STORY_CONTINUATION or not ENABLE_PAID_GENERATION or not caption.strip():
        return False
    if str(post_id) in story_completed:
        return True
    if not _retry_due(post_id):
        return False
    ok = False
    try:
        # Old claimed keys are no longer permanent locks; checkpoint is authoritative.
        ok = _resume_story(page_name, post_id, caption, alert_text)
        return ok
    except (OSError, ValueError, TypeError, RuntimeError) as exc:
        print(f"[STORY] {post_id}: {exc}")
        send_error_alert("story_resume_" + str(post_id), f"Bài {post_id}: tạm hoãn tiếp tục truyện: {exc}")
        return False
    finally:
        if not ok and alert_text and not all(
                str(n) in (_load_progress(post_id).get("parts") or {}) for n in STORY_PARTS):
            # Viết truyện lỗi: KHÔNG giữ thông báo lại mãi -> vẫn báo bài đang lên (chưa có link).
            _send_pending_alert(post_id, alert_text,
                                ("⚠️ Tạo truyện chưa xong (bot tự thử lại) — link truyện sẽ gửi sau." if not SEND_STORY_TXT_TELEGRAM
                                 else "⚠️ Tạo truyện chưa xong (bot tự thử lại) — file TXT và link truyện sẽ gửi sau."))
        state = _load_progress(post_id)
        if state and str(post_id) not in story_completed and not ok:
            attempts = int(state.get("story_attempts", 0)) + 1
            state["story_attempts"] = attempts
            delay = min(STORY_RETRY_SECONDS * (2 ** (attempts - 1)), STORY_RETRY_MAX_SECONDS)
            state["retry_after"] = time.time() + delay
            if attempts >= STORY_MAX_ATTEMPTS:
                state["gave_up"] = True
                state.pop("retry_after", None)
                send_error_alert(
                    f"story_gaveup_{post_id}",
                    f"Bài {post_id}: viết truyện lỗi {attempts} lần liên tiếp, bot DỪNG tự thử để không tốn thêm tiền OpenAI. "
                    f"Cần xem log và xử lý tay (sau khi sửa, xóa 'gave_up' trong checkpoint để bot thử lại).")
            try:
                _save_progress(post_id, state)
            except OSError as exc:
                print(f"[STORY] Không lưu được lịch thử lại {post_id}: {exc}")
        elif state and str(post_id) not in story_completed:
            try:
                _save_progress(post_id, state)
            except OSError as exc:
                print(f"[STORY] Không lưu được trạng thái {post_id}: {exc}")


# ==================== BÁO LỖI TELEGRAM ====================
# Mỗi lỗi chỉ báo MỘT lần khi phát sinh (kể cả sau khi restart/redeploy).
# Khi lỗi được sửa: báo "✅ ĐÃ KHẮC PHỤC" một lần. Nếu sau đó lỗi xảy ra lại thì mới báo lại.
ERROR_STATUS_FILE = "/data/error_status.json"
_ERROR_LOCK = threading.RLock()


def _load_error_status():
    try:
        with open(ERROR_STATUS_FILE, "r", encoding="utf-8") as f:
            data = json.load(f)
        if isinstance(data, dict):
            return {k: ("active" if v == "resolving" else v) for k, v in data.items() if v != "sending"}
    except (OSError, ValueError, TypeError):
        pass
    # Lần đầu chạy bản mới: lỗi đã báo ở bản cũ coi như đang mở (không báo lại),
    # đánh dấu "legacy" để khi hết lỗi thì đóng im lặng, không gửi tin khắc phục cho lỗi cũ.
    return {k: "legacy" for k in error_once_keys if not str(k).startswith("recovered_")}


_error_status = _load_error_status()


def _save_error_status():
    try:
        os.makedirs(os.path.dirname(ERROR_STATUS_FILE), exist_ok=True)
        tmp = ERROR_STATUS_FILE + ".tmp"
        with open(tmp, "w", encoding="utf-8") as f:
            json.dump(_error_status, f, ensure_ascii=False, indent=2)
            f.flush()
            os.fsync(f.fileno())
        os.replace(tmp, ERROR_STATUS_FILE)
    except OSError as exc:
        print(f"[CẢNH BÁO] Không lưu được trạng thái lỗi: {exc}")


def _mask_secrets(text):
    """Không bao giờ để lộ token/key trong tin Telegram hay log."""
    text = str(text)
    text = re.sub(r"(access_token=|input_token=)[^&\s\"']+", r"\1***", text)
    text = re.sub(r"(Bearer\s+)[A-Za-z0-9._\-]+", r"\1***", text)
    text = re.sub(r"\bsk-[A-Za-z0-9_\-]{10,}", "sk-***", text)
    text = re.sub(r"\bEAA[A-Za-z0-9]{20,}", "EAA***", text)
    text = re.sub(r"bot\d{6,}:[A-Za-z0-9_\-]{20,}", "bot***", text)
    return text


def send_error_alert(error_key: str, text: str):
    """Mỗi lỗi chỉ báo MỘT lần khi phát sinh (kể cả sau restart). Gửi Telegram NGOÀI khóa để không treo bot."""
    key = str(error_key)
    # Luôn đồng bộ lỗi lên dashboard (kể cả lỗi đang lặp lại/đã báo Telegram) để trang quản lý thấy nội dung mới nhất.
    _dash_event("error", key=key, text=_mask_secrets(text)[:1000])
    with _ERROR_LOCK:
        if _error_status.get(key) in ("active", "legacy", "sending"):
            print(f"[LỖI-ĐÃ-BÁO] {key}: {_mask_secrets(text)[:300]}")
            return False
        _error_status[key] = "sending"  # giữ chỗ, luồng khác không gửi trùng
    now = datetime.now()
    message = f"⚠️ LỖI SCRIPT!\n{_mask_secrets(text)}\n\nThời gian: {now.strftime('%H:%M:%S %d/%m/%Y')}"
    ok = send_telegram_message(message)
    with _ERROR_LOCK:
        if ok:
            _error_status[key] = "active"
            _save_error_status()
        else:
            _error_status.pop(key, None)
            print(f"[CẢNH BÁO] Gửi báo lỗi {key} chưa thành công; sẽ thử lại lần lỗi sau.")
    return bool(ok)


def resolve_error_alert(error_key: str, description: str = "", quiet: bool = False):
    """Gọi khi phần việc đó chạy lại bình thường. Chỉ gửi tin nếu lỗi từng được báo. Gửi ngoài khóa.
    quiet=True: chỉ xóa trạng thái lỗi, KHÔNG gửi "ĐÃ KHẮC PHỤC" (dùng cho lỗi nội bộ từng phần)."""
    key = str(error_key)
    with _ERROR_LOCK:
        state = _error_status.get(key)
        if state not in ("active", "legacy"):
            return False
        if quiet:
            _error_status.pop(key, None)
            _save_error_status()
            _dash_event("resolved", key=key, text=_mask_secrets(description or key)[:500])
            return True
        if state == "legacy":
            _error_status.pop(key, None)
            _save_error_status()
            _dash_event("resolved", key=key, text=_mask_secrets(description or key)[:500])
            return True
        _error_status[key] = "resolving"
    _dash_event("resolved", key=key, text=_mask_secrets(description or key)[:500])
    now = datetime.now()
    ok = send_telegram_message(
        f"✅ ĐÃ KHẮC PHỤC: {_mask_secrets(description or key)}\n\nThời gian: {now.strftime('%H:%M:%S %d/%m/%Y')}")
    with _ERROR_LOCK:
        if ok:
            _error_status.pop(key, None)
        else:
            _error_status[key] = "active"
        _save_error_status()
    return bool(ok)


def resolve_error_prefix(prefix: str, description: str):
    """Đóng mọi lỗi có mã bắt đầu bằng prefix (ví dụ các lỗi riêng của một bài)."""
    for key in [k for k in list(_error_status) if k.startswith(prefix)]:
        resolve_error_alert(key, description)


# ==================== CHI TIẾT LỖI FACEBOOK ====================
_FB_ERROR_HINTS = {
    190: "Token hết hạn hoặc không còn hợp lệ — lấy token mới và cập nhật đúng biến token bị lỗi (USER_ACCESS_TOKEN hoặc USER_ACCESS_TOKEN_2).",
    102: "Phiên đăng nhập Facebook hết hạn — lấy token mới.",
    10: "Thiếu quyền — token chưa được cấp quyền cần thiết cho Page này.",
    200: "Thiếu quyền — tài khoản có thể không còn quyền quản lý Page này.",
    100: "Facebook không cho đọc Page này — kiểm tra tài khoản còn quyền quản lý Page, Page có bị hạn chế/ẩn/xóa không.",
    368: "Page hoặc tài khoản đang bị Facebook tạm chặn tính năng.",
    4: "Gọi API quá nhiều (giới hạn của ứng dụng) — bot sẽ tự thử lại.",
    17: "Gọi API quá nhiều (giới hạn của tài khoản) — bot sẽ tự thử lại.",
    32: "Gọi API quá nhiều cho Page này — bot sẽ tự thử lại.",
    613: "Gọi API quá nhiều — bot sẽ tự thử lại.",
    80001: "Gọi API quá nhiều cho Page này — bot sẽ tự thử lại.",
}
_FB_SUBCODE_HINTS = {
    458: "Ứng dụng đã bị gỡ khỏi tài khoản.",
    459: "Tài khoản Facebook đang bị checkpoint — đăng nhập Facebook để xác minh.",
    460: "Mật khẩu Facebook đã đổi — lấy token mới.",
    463: "Token đã hết hạn — lấy token mới.",
    464: "Tài khoản chưa xác minh.",
    467: "Token không hợp lệ (đã đăng xuất hoặc bị thu hồi) — lấy token mới.",
    492: "Tài khoản không còn vai trò hợp lệ trên Page.",
}


def _fb_error_detail(resp=None, data=None):
    """Lấy lý do lỗi Facebook trả về (message, code, subcode) + gợi ý cách sửa bằng tiếng Việt."""
    if data is None and resp is not None:
        try:
            data = resp.json()
        except ValueError:
            data = None
    err = (data or {}).get("error") if isinstance(data, dict) else None
    if not isinstance(err, dict):
        status = getattr(resp, "status_code", "?")
        body = (getattr(resp, "text", "") or "")[:200]
        return f"HTTP {status}: {_mask_secrets(body) or 'không có nội dung'}"
    code, sub = err.get("code"), err.get("error_subcode")
    parts = [f"Facebook báo: {_mask_secrets(err.get('message', 'không rõ'))}"]
    parts.append(f"(code={code}" + (f", subcode={sub}" if sub else "") + (f", type={err.get('type')}" if err.get("type") else "") + ")")
    hint = _FB_SUBCODE_HINTS.get(sub) or _FB_ERROR_HINTS.get(code)
    if hint:
        parts.append(f"\n👉 Cách xử lý: {hint}")
    return " ".join(parts)


def _fb_page_access_revoked(data):
    """True nếu token KHÔNG còn quyền trên Page này (đã bị gỡ khỏi via / mất vai trò admin).
    Đây là thao tác chủ động của quản trị via, KHÔNG phải sự cố -> bỏ qua Page, không báo lỗi."""
    err = (data or {}).get("error") if isinstance(data, dict) else None
    if not isinstance(err, dict):
        return False
    if err.get("error_subcode") == 492:
        return True
    msg = str(err.get("message") or "").lower()
    return err.get("code") in (190, 200) and "administrator, editor, or moderator" in msg


# Lỗi cấp TÀI KHOẢN/TOKEN (checkpoint, hết hạn, đổi mật khẩu, chưa xác minh, token thu hồi, app bị gỡ):
# ảnh hưởng MỌI Page cùng lúc -> gộp báo 1 tin thay vì mỗi Page 1 tin.
FB_ACCOUNT_ERR_KEY = "fb_account_token"
_FB_ACCOUNT_SUBCODES = {458, 459, 460, 463, 464, 467}


def _fb_account_level_error(data):
    """True nếu lỗi nằm ở tài khoản/token (ảnh hưởng toàn bộ Page), không phải sự cố riêng 1 Page."""
    err = (data or {}).get("error") if isinstance(data, dict) else None
    if not isinstance(err, dict):
        return False
    sub = err.get("error_subcode")
    if sub == 492:            # mất quyền 1 Page -> KHÔNG phải cấp tài khoản (đã bỏ qua riêng)
        return False
    if sub in _FB_ACCOUNT_SUBCODES:
        return True
    code = err.get("code")
    msg = str(err.get("message") or "").lower()
    if code == 190:           # OAuthException token lỗi (checkpoint, hết hạn, thu hồi…)
        return True
    return code == 200 and "access blocked" in msg


def _page_label(page_id):
    page = next((p for p in (_managed_pages_cache.get("pages") or []) if str(p.get("id")) == str(page_id)), None)
    return f"{page.get('name')} ({page_id})" if page and page.get("name") else str(page_id)


# -------------------- Cảnh báo token sắp hết hạn --------------------
def check_token_expiry():
    """Kiểm tra hạn của từng token Meta (USER_ACCESS_TOKEN, USER_ACCESS_TOKEN_2, ...)."""
    for var_name, token in USER_ACCESS_TOKENS:
        if token:
            _check_one_token_expiry(var_name, token)


def _check_one_token_expiry(var_name="USER_ACCESS_TOKEN", token=None):
    """Tự hỏi Facebook token còn bao lâu hết hạn, cảnh báo nếu sắp hết."""
    token = USER_ACCESS_TOKEN if token is None else token
    sfx = "" if var_name == "USER_ACCESS_TOKEN" else "_" + var_name.rsplit("_", 1)[-1]  # token 1 giữ key cảnh báo cũ
    try:
        r = api_get(
            f"{GRAPH_URL}/debug_token",
            params={"input_token": token, "access_token": token},
        )
        data = r.json().get("data", {})
    except Exception as e:
        print(f"[CẢNH BÁO] Không kiểm tra được hạn token: {e}")
        return

    if data.get("is_valid", True):
        resolve_error_alert("token_invalid" + sfx, f"{var_name} đã hợp lệ trở lại.")
    if not data.get("is_valid", True):
        send_error_alert(
            "token_invalid" + sfx,
            f"{var_name} không còn hợp lệ (có thể đã hết hạn hoặc bị thu hồi)! "
            "Hãy lấy token mới và cập nhật vào Railway Variables ngay.",
        )
        return

    expires_at = data.get("expires_at")
    if not expires_at:  # 0 hoặc None = token không có hạn / không xác định được
        return

    expire_dt = datetime.fromtimestamp(expires_at)
    days_left = (expire_dt - datetime.now()).days
    if days_left > TOKEN_EXPIRY_WARNING_DAYS:
        resolve_error_alert("token_expiry_warning" + sfx, f"{var_name} đã được gia hạn.")
    if days_left <= TOKEN_EXPIRY_WARNING_DAYS:
        send_error_alert(
            "token_expiry_warning" + sfx,
            f"{var_name} sắp hết hạn! Còn khoảng {days_left} ngày "
            f"(hết hạn lúc {expire_dt.strftime('%H:%M %d/%m/%Y')}).\n"
            "Hãy lấy Long-Lived Token mới tại Graph API Explorer và cập nhật "
            f"vào Railway -> Variables -> {var_name}.",
        )


# -------------------- Chống spam cảnh báo lỗi mạng Facebook --------------------
FB_NETWORK_ALERT_AFTER_FAILURES = 3
_fb_network_failures = {}
_fb_network_alerted = set()

def note_fb_network_failure(error_key: str, text: str):
    """Chỉ Telegram sau 3 vòng lỗi liên tiếp; lỗi thoáng qua chỉ log. Đã báo thì không báo lại tới khi sửa xong."""
    count = _fb_network_failures.get(error_key, 0) + 1
    _fb_network_failures[error_key] = count
    print(f"[FACEBOOK] {error_key}: lỗi liên tiếp {count}/{FB_NETWORK_ALERT_AFTER_FAILURES} - {_mask_secrets(text)}")
    if count >= FB_NETWORK_ALERT_AFTER_FAILURES:
        send_error_alert(error_key, f"Facebook lỗi {count} lần liên tiếp.\n{text}")


def note_fb_network_success(error_key: str, description: str = ""):
    """Request Facebook chạy lại được: reset bộ đếm và báo đã khắc phục (nếu lỗi từng được báo)."""
    had_failures = _fb_network_failures.get(error_key, 0)
    _fb_network_failures[error_key] = 0
    if had_failures:
        print(f"[FACEBOOK] {error_key}: đã phục hồi sau {had_failures} lần lỗi.")
    resolve_error_alert(error_key, description or f"Facebook ({error_key}) đã chạy lại bình thường.")

# -------------------- Facebook API --------------------
_managed_pages_cache = {"at": 0.0, "pages": []}
_post_next_check = {}


def _adaptive_poll_seconds(views: int, comments: int) -> int:
    """Bài càng gần ngưỡng càng được kiểm tra nhanh; bài xa ngưỡng giảm tần suất để tiết kiệm Graph API."""
    views = int(views or 0)
    comments = int(comments or 0)
    if views >= 2000 or comments >= 25:
        return POST_POLL_NEAR_SECONDS
    if views >= 1000 or comments >= 10:
        return POST_POLL_WARM_SECONDS
    return POST_POLL_COLD_SECONDS


_managed_pages_by_token = {}  # lần lấy thành công gần nhất của từng token (dùng tạm khi token đó lỗi)


def _fetch_pages_for_token(var_name, token):
    """Lấy danh sách Page của 1 token. Trả (pages, ok)."""
    sfx = "" if var_name == "USER_ACCESS_TOKEN" else "_" + var_name.rsplit("_", 1)[-1]  # token 1 giữ key cảnh báo cũ
    url = f"{GRAPH_URL}/me/accounts"
    params = {
        "fields": "id,name,access_token",
        "limit": 100,
        "access_token": token,
    }
    pages = []
    ok = True

    while url:
        try:
            r = api_get(url, params=params)
            data = r.json()
        except Exception as e:
            note_fb_network_failure(
                "get_managed_pages_network" + sfx,
                f"Không kết nối được Facebook để lấy danh sách Page ({var_name}): {e}",
            )
            ok = False
            break

        note_fb_network_success("get_managed_pages_network" + sfx)

        if "error" in data:
            detail = _fb_error_detail(data=data)
            print(f"[LỖI] Không lấy được danh sách Page ({var_name}): {_mask_secrets(detail)}")
            send_error_alert(
                "get_managed_pages" + sfx,
                f"Không lấy được danh sách Page từ {var_name}.\n{detail}",
            )
            ok = False
            break
        resolve_error_alert("get_managed_pages" + sfx, f"Đã lấy lại được danh sách Page Facebook ({var_name}).")

        pages.extend(data.get("data", []))
        url = data.get("paging", {}).get("next")
        params = None
    return pages, ok


def get_managed_pages():
    """Lấy toàn bộ Page do via tổng USER_ACCESS_TOKEN (và USER_ACCESS_TOKEN_2... nếu có) quản lý."""
    now_mono = time.monotonic()
    cached = _managed_pages_cache.get("pages") or []
    if cached and now_mono - float(_managed_pages_cache.get("at", 0)) < MANAGED_PAGES_CACHE_SECONDS:
        return cached

    multi = len(USER_ACCESS_TOKENS) > 1
    pages = []
    for var_name, token in USER_ACCESS_TOKENS:
        got, ok = _fetch_pages_for_token(var_name, token)
        if multi:
            if ok:
                _managed_pages_by_token[var_name] = got
            elif _managed_pages_by_token.get(var_name):
                # Token này lỗi tạm thời: dùng lại danh sách Page lần trước để không mất Page của via đó.
                got = _managed_pages_by_token[var_name]
                print(f"[FACEBOOK] {var_name} lỗi, tạm dùng {len(got)} Page đã lấy lần trước.")
            print(f"[FACEBOOK] {var_name}: {len(got)} Page")
        pages.extend(got)

    # Khử trùng Page ID nếu Facebook trả lặp qua pagination (hoặc 2 token cùng quản lý 1 Page).
    unique = {}
    for page in pages:
        pid = str(page.get("id") or "")
        if pid and pid not in unique:
            unique[pid] = page
    pages = list(unique.values())

    if INCLUDE_PAGE_NAMES:
        pages = [p for p in pages if p.get("name") in INCLUDE_PAGE_NAMES]

    _managed_pages_cache["pages"] = pages
    _managed_pages_cache["at"] = time.monotonic()

    print(f"[FACEBOOK] Tổng Page từ {'các token' if multi else 'USER_ACCESS_TOKEN'}: {len(pages)}")
    for p in pages:
        pid = str(p.get("id") or "")
        pname = p.get("name") or "(không tên)"
        marker = "  <<< SPECIAL-INSTANT" if pid in SPECIAL_INSTANT_PAGE_IDS else ""
        print(f"[PAGE] {pname} | ID={pid}{marker}")

    return pages

def get_recent_post_ids(page_id: str, page_token: str):
    """Đọc nhiều trang /posts thay vì chỉ 25 bài đầu; không đánh dấu thiếu dữ liệu là đã xử lý."""
    url = f"{GRAPH_URL}/{page_id}/posts"
    params = {"fields": "id,created_time", "limit": POSTS_PAGE_LIMIT, "access_token": page_token}
    cutoff = datetime.now(timezone.utc) - timedelta(hours=ONLY_POSTS_NEWER_THAN_HOURS)
    found, seen = [], set()
    for page_no in range(POSTS_MAX_PAGES):
        try:
            r = api_get(url, params=params)
        except Exception as e:
            note_fb_network_failure(f"posts_{page_id}", f"Page {_page_label(page_id)}: không kết nối được Facebook khi lấy danh sách bài: {type(e).__name__}: {e}")
            return found  # các trang trước vẫn được kiểm tra; trang thiếu sẽ thử lại vòng sau
        try:
            data = r.json()
        except ValueError:
            data = None
        if r.status_code != 200 or not isinstance(data, dict) or "error" in data:
            if _fb_page_access_revoked(data):
                # Page bị gỡ khỏi via (admin chủ động) -> không coi là lỗi: reset bộ đếm, gỡ cảnh báo cũ nếu có.
                _fb_network_failures[f"posts_{page_id}"] = 0
                resolve_error_alert(f"posts_{page_id}",
                                    f"Page {_page_label(page_id)}: đã gỡ khỏi via (không còn quyền) — bỏ qua, không tính là lỗi.")
                print(f"[PAGE-SKIP] Page {_page_label(page_id)}: không còn quyền truy cập "
                      f"(có thể đã bị gỡ khỏi via) -> bỏ qua, không coi là lỗi.", flush=True)
                return found
            if _fb_account_level_error(data):
                # Lỗi cấp tài khoản/token: gộp 1 tin cho cả via thay vì mỗi Page 1 tin.
                print(f"[FB-ACCOUNT] Page {_page_label(page_id)}: lỗi cấp tài khoản -> gộp báo chung.", flush=True)
                note_fb_network_failure(FB_ACCOUNT_ERR_KEY,
                                        f"Tài khoản Facebook gặp sự cố — tất cả Page không lấy được bài.\n{_fb_error_detail(r, data)}")
                return found
            note_fb_network_failure(f"posts_{page_id}", f"Page {_page_label(page_id)}: không lấy được danh sách bài.\n{_fb_error_detail(r, data)}")
            return found
        note_fb_network_success(FB_ACCOUNT_ERR_KEY, "Tài khoản Facebook đã truy cập lại bình thường — mọi Page lấy được bài trở lại.")
        note_fb_network_success(f"posts_{page_id}", f"Page {_page_label(page_id)} đã đọc được danh sách bài bình thường.")
        oldest = None
        for post in data.get("data", []):
            pid, created = post.get("id"), post.get("created_time")
            if not pid or not created or pid in seen:
                continue
            try:
                dt = datetime.strptime(created, "%Y-%m-%dT%H:%M:%S%z")
            except (ValueError, TypeError):
                continue
            oldest = min(oldest, dt) if oldest else dt
            if dt >= cutoff:
                found.append(pid)
                seen.add(pid)
        url = data.get("paging", {}).get("next")
        params = None
        if not url or (oldest is not None and oldest < cutoff):
            break
    else:
        print(f"[CẢNH BÁO] Page {page_id}: đã quét {POSTS_MAX_PAGES} trang, có thể còn bài cũ hơn.")
    print(f"[FACEBOOK] Page {page_id}: tìm thấy {len(found)} bài trong {ONLY_POSTS_NEWER_THAN_HOURS} giờ.")
    return found


def chunked(lst, n):
    for i in range(0, len(lst), n):
        yield lst[i : i + n]


_post_media_kind = {}


def _detect_media_kind(body):
    """'video' cho video/reels, 'photo' cho ảnh/album/bài chữ, 'unknown' nếu Facebook không trả thông tin."""
    atts = ((body.get("attachments") or {}).get("data") or []) if isinstance(body, dict) else []
    if not atts:
        return "photo" if isinstance(body, dict) else "unknown"  # không có đính kèm = bài chữ, tính như ảnh
    for att in atts:
        media_type = str(att.get("media_type") or "").lower()
        att_type = str(att.get("type") or "").lower()
        if media_type == "video" or "video" in att_type or "reel" in att_type:
            return "video"
    return "photo"


_views_metric = {}  # post_id -> metric đã dùng ở lần đo gần nhất (0 = post_media_view)


def get_stats_batch(post_ids: list, page_token: str) -> dict:
    """Lấy views/comments/link/message của nhiều bài viết cùng lúc qua
    Facebook Batch API (tối đa POSTS_PER_BATCH bài/lần gọi HTTP).
    Mỗi bài dùng 2 sub-request insights riêng biệt theo METRIC_FALLBACKS
    (không gộp chung 1 câu truy vấn) để giữ cơ chế fallback: nếu metric A
    không áp dụng được cho bài đó, vẫn còn kết quả từ metric B, tránh mất
    dữ liệu oan uổng do 1 metric lỗi kéo cả bài xuống."""
    results = {}

    for group in chunked(post_ids, POSTS_PER_BATCH):
        batch_items = []
        for pid in group:
            for metric in METRIC_FALLBACKS:
                batch_items.append(
                    {
                        "method": "GET",
                        "relative_url": f"{pid}/insights?metric={metric}&period=lifetime",
                    }
                )
            batch_items.append(
                {
                    "method": "GET",
                    "relative_url": f"{pid}?fields=message,comments.limit(0).summary(true),permalink_url"
                                    + (",attachments{media_type,type}" if MEDIA_RULES_ENABLED else ""),
                }
            )

        try:
            resp = api_post(
                f"{GRAPH_URL}/",
                data={"access_token": page_token, "batch": json.dumps(batch_items)},
            )
        except Exception as e:
            note_fb_network_failure("batch_request_network", f"Lỗi mạng khi gọi Batch API: {e}")
            continue

        note_fb_network_success("batch_request_network")
        try:
            batch_resp = resp.json()
        except Exception as e:
            print(f"[LỖI] Batch request lỗi parse JSON: {e}")
            continue

        if not isinstance(batch_resp, list):
            err = _fb_error_detail(resp, batch_resp if isinstance(batch_resp, dict) else None)
            print(f"[LỖI] Batch request thất bại: {_mask_secrets(err)}")
            send_error_alert("batch_request_error", f"Lấy số liệu bài (Batch API) thất bại.\n{err}")
            continue
        resolve_error_alert("batch_request_error", "Facebook Batch API đã trả số liệu bình thường.")

        n_metrics = len(METRIC_FALLBACKS)
        items_per_post = n_metrics + 1  # 2 insights + 1 fields

        for idx, pid in enumerate(group):
            base = idx * items_per_post
            insight_items = batch_resp[base : base + n_metrics] if base + n_metrics <= len(batch_resp) else []
            fields_item = batch_resp[base + n_metrics] if base + n_metrics < len(batch_resp) else None

            # Thử lần lượt từng metric, lấy kết quả đầu tiên hợp lệ
            views = None
            _views_metric.pop(str(pid), None)
            for metric_idx, insight_item in enumerate(insight_items):
                if insight_item and insight_item.get("code") == 200:
                    try:
                        body = json.loads(insight_item["body"])
                        data_list = body.get("data", [])
                        if data_list:
                            vals = data_list[0].get("values", [])
                            if vals and vals[-1].get("value") is not None:
                                views = vals[-1]["value"]
                                _views_metric[str(pid)] = metric_idx  # 0 = views thật; 1 = metric dự phòng
                                break
                    except Exception:
                        continue

            comments = None
            link = None
            message = ""
            if fields_item and fields_item.get("code") == 200:
                try:
                    body = json.loads(fields_item["body"])
                    message = body.get("message", "") or ""
                    if MEDIA_RULES_ENABLED:
                        _post_media_kind[str(pid)] = _detect_media_kind(body)
                    if "comments" in body:
                        comments = body["comments"]["summary"]["total_count"]
                        link = body.get("permalink_url")
                except Exception:
                    pass
            elif fields_item and fields_item.get("code") != 200:
                try:
                    err_body = json.loads(fields_item["body"])
                    err_msg = err_body.get("error", {}).get("message", "Không rõ")
                except Exception:
                    err_msg = "Không rõ"
                print(f"[LỖI] {pid}: {err_msg}")

            results[pid] = (views, comments, link, message)

    return results



def get_comment_count_fallback(post_id: str, page_token: str, summary_count=None):
    """Đếm comment bằng pagination khi summary.total_count có thể thấp hơn UI.

    Trả về (effective_count, details).
    - effective_count luôn >= summary_count nếu summary_count hợp lệ.
    - Dùng filter=stream và limit=100 để đếm các comment Graph thực sự trả về.
    - Nếu API lỗi giữa chừng, vẫn giữ summary_count và không làm mất dữ liệu.
    - Chỉ đếm top-level objects Graph trả về; nếu từng comment có comments.summary,
      cộng thêm replies_count để gần hơn với tổng comment/conversation trên UI.
    """
    summary = int(summary_count or 0)
    url = f"{GRAPH_URL}/{post_id}/comments"
    params = {
        "filter": "stream",
        "limit": 100,
        "fields": "id,comments.limit(0).summary(true)",
        "access_token": page_token,
    }

    top_level = 0
    replies = 0
    pages = 0
    complete = True

    while url and pages < COMMENT_COUNT_MAX_PAGES:
        try:
            r = api_get(url, params=params)
            data = r.json()
        except Exception as exc:
            print(f"[COMMENT-COUNT] {post_id}: lỗi đọc comments page {pages + 1}: {exc}")
            complete = False
            break

        if "error" in data or not isinstance(data.get("data"), list):
            err = data.get("error", {}).get("message", "response không hợp lệ")
            print(f"[COMMENT-COUNT] {post_id}: Graph API lỗi: {err}")
            complete = False
            break

        rows = data.get("data", [])
        top_level += len(rows)

        for row in rows:
            try:
                replies += int(
                    ((row.get("comments") or {}).get("summary") or {}).get("total_count") or 0
                )
            except (TypeError, ValueError):
                pass

        url = data.get("paging", {}).get("next")
        params = None
        pages += 1

    if url:
        complete = False

    enumerated = top_level + replies

    # Facebook UI của Page này khớp sát nhất với số comment top-level.
    # Vì vậy khi pagination đọc HOÀN TẤT, dùng top_level để xét threshold,
    # KHÔNG cộng replies để tránh đếm trùng (ví dụ 73 + 34 = 107).
    #
    # Nếu pagination không hoàn tất/lỗi, không được dùng số đếm dở dang;
    # fallback về summary để tránh quyết định từ dữ liệu thiếu.
    effective = top_level if complete else summary

    print(
        f"[COMMENT-COUNT] {post_id}: summary={summary} | top_level={top_level} "
        f"| replies={replies} | enumerated={enumerated} | effective(top_level)={effective} "
        f"| pages={pages} | complete={complete}"
    )
    return effective, {
        "summary": summary,
        "top_level": top_level,
        "replies": replies,
        "enumerated": enumerated,
        "pages": pages,
        "complete": complete,
    }


def should_deep_count_comments(views: int, comments: int, kind: str = "unknown") -> bool:
    """Deep-count mọi bài có khả năng đạt/gần ngưỡng để Telegram dùng TOP_LEVEL sát Facebook."""
    views = int(views or 0)
    comments = int(comments or 0)
    rules, comment_only = _rules_for(kind)

    # Nếu views đã đạt bất kỳ rule nào, cần top_level chính xác trước khi xét/báo.
    for rule in rules:
        if views >= int(rule["min_views"]):
            return True

    # Hoặc summary comments đang gần mốc comments-only.
    if comments >= max(0, comment_only - COMMENT_COUNT_NEAR_THRESHOLD):
        return True

    # Hoặc summary đang gần min_comments của bất kỳ rule.
    for rule in rules:
        min_comments = int(rule["min_comments"])
        if min_comments > 0 and comments >= max(0, min_comments - COMMENT_COUNT_NEAR_THRESHOLD):
            return True

    return False

def contains_article_link(text: str) -> bool:
    """Nhận diện link bài đọc cần tránh tạo TXT. Domain cấu hình riêng để không nhầm URL Facebook/permalink."""
    value = (text or "").lower()
    return any(domain in value for domain in ARTICLE_LINK_DOMAINS)


def post_already_has_link(post_id: str, page_id: str, page_token: str, post_message: str) -> bool:
    """
    Kiểm tra link chắc hơn:
    1) Caption có URL -> coi là đã gắn link (giữ hành vi cũ).
    2) Quét comment có phân trang, tối đa COMMENT_LINK_MAX_PAGES.
    3) Nếu comment chứa domain bài đọc cấu hình -> coi là đã gắn link, không phụ thuộc from.id.
    4) Nếu Graph API trả đúng from.id của Page và comment có bất kỳ URL -> cũng coi là đã gắn link.
    """
    if URL_PATTERN.search(post_message or ""):
        return True

    url = f"{GRAPH_URL}/{post_id}/comments"
    params = {
        "filter": "stream",
        "limit": 100,
        "fields": "message,from",
        "access_token": page_token,
    }

    pages_checked = 0
    while url and pages_checked < COMMENT_LINK_MAX_PAGES:
        try:
            r = api_get(url, params=params)
            data = r.json()
        except Exception as e:
            print(f"[CẢNH BÁO] {post_id}: không kiểm tra được comment link: {e}")
            return None  # Không xác minh được link: tuyệt đối không coi là chưa có link.

        if "error" in data:
            err = data.get("error", {}).get("message", "Không rõ")
            print(f"[CẢNH BÁO] {post_id}: Graph API lỗi khi kiểm tra comment link: {err}")
            return None  # Facebook lỗi quyền/API: chặn OpenAI.

        if not isinstance(data.get("data"), list):
            return None
        for c in data.get("data", []):
            msg = c.get("message", "") or ""
            from_id = str((c.get("from") or {}).get("id") or "")

            # Domain bài đọc: không phụ thuộc from.id vì Graph đôi khi không trả author ổn định.
            if contains_article_link(msg):
                print(f"[LINK] {post_id}: phát hiện article link trong comment -> SKIP.")
                return True

            # Fallback: nếu xác định chắc comment là của Page thì bất kỳ URL nào cũng được tính.
            if from_id == str(page_id) and URL_PATTERN.search(msg):
                print(f"[LINK] {post_id}: phát hiện URL trong comment của Page -> SKIP.")
                return True

        url = data.get("paging", {}).get("next")
        params = None
        pages_checked += 1

    # Nếu đã chạm giới hạn phân trang mà còn bình luận chưa đọc, kết quả chưa chắc chắn.
    if url:
        print(f"[LINK] {post_id}: chưa đọc hết comments; bỏ qua để tránh tạo trùng.")
        return None
    return False


STORY_QUEUE = queue.Queue()
_story_pending = set()
_story_lock = threading.Lock()

# Số luồng viết truyện chạy song song (Railway: STORY_WORKERS, 1–6; mặc định 3). Nhiều bài đạt cùng lúc
# không phải chờ nhau. Muốn báo đúng thứ tự đạt điều kiện tuyệt đối thì khai STORY_WORKERS=1.
STORY_WORKERS = max(1, min(_env_int("STORY_WORKERS", 3), 6))
STORY_QUEUE_MAX = 3 if STORY_WORKERS == 1 else STORY_WORKERS * 4
_enqueue_reason = {}


def enqueue_story(page_name, post_id, message, page_id, page_token, alert_text, notified_key):
    with _story_lock:
        if post_id in _story_pending:
            _enqueue_reason[post_id] = "đang viết truyện / đang chờ đến lượt"
            return False
        if post_id in story_completed:
            _enqueue_reason[post_id] = "đã xử lý xong trước đó"
            return False
        if not _retry_due(post_id):
            _enqueue_reason[post_id] = "vừa lỗi, chờ thử lại"
            return False
        if STORY_QUEUE.qsize() >= STORY_QUEUE_MAX:
            _enqueue_reason[post_id] = f"hàng đợi đầy ({STORY_QUEUE.qsize()} bài đang chờ)"
            return False
        _story_pending.add(post_id)
    STORY_QUEUE.put((page_name, post_id, message, page_id, page_token, alert_text, notified_key))
    _dash_qualified(page_name, post_id, message, alert_text)
    return True

def story_worker():
    while True:
        page_name, post_id, message, page_id, page_token, alert_text, notified_key = STORY_QUEUE.get()
        try:
            if post_id in story_completed or not _retry_due(post_id):
                continue
            if not ENABLE_PAID_GENERATION:
                print(f"[COST GUARD] {post_id}: chưa bật ENABLE_PAID_GENERATION; bỏ qua hàng đợi.")
                continue
            # Kiểm tra link/ngày đăng. KHÔNG giữ khóa Telegram lúc viết truyện + đăng web (mất vài phút);
            # khóa chỉ giữ lúc gửi cả nhóm "thông báo + 3 TXT" để nhóm tin vẫn liền nhau.
            link_status = post_already_has_link(post_id, page_id, page_token, message)
            if link_status is not False:
                print(f"[WORKER] {post_id}: đã có link hoặc không xác minh được; không gọi OpenAI.")
                continue
            try:
                verify = api_get(f"{GRAPH_URL}/{post_id}", params={"fields": "created_time", "access_token": page_token}).json()
                published = datetime.strptime(verify["created_time"], "%Y-%m-%dT%H:%M:%S%z")
                age = datetime.now(timezone.utc) - published
                if not (timedelta(0) <= age <= timedelta(hours=ONLY_POSTS_NEWER_THAN_HOURS)):
                    print(f"[COST GUARD] {post_id}: bài ngoài {ONLY_POSTS_NEWER_THAN_HOURS} giờ; bỏ qua.")
                    continue
                # Ngày giờ đăng bài (giờ Việt Nam) chèn ngay dưới dòng tiêu đề thông báo.
                posted_at = published.astimezone(timezone(timedelta(hours=7))).strftime("%H:%M %d/%m/%Y")
                if alert_text and "🕒 Đăng lúc:" not in alert_text:
                    head, _, rest = alert_text.partition("\n")
                    alert_text = f"{head}\n🕒 Đăng lúc: {posted_at}\n{rest}" if rest else f"{head}\n🕒 Đăng lúc: {posted_at}"
            except (KeyError, ValueError, TypeError, requests.RequestException) as exc:
                print(f"[COST GUARD] {post_id}: không xác minh được ngày đăng: {exc}; bỏ qua.")
                continue
            # Đã xác nhận bài mới theo thời gian Facebook: đánh dấu đủ điều kiện auto-web.
            # Lưu trước khi gọi OpenAI để retry/redeploy không mất quyền xử lý.
            state = _load_progress(post_id)
            changed_state = False
            if not state.get("auto_publish_eligible"):
                state["auto_publish_eligible"] = True
                state["page_name"] = page_name
                changed_state = True
            if notified_key not in already_notified and not state.get("alert_pending"):
                # Chưa báo: KHOAN gửi. Thông báo sẽ gửi sau khi có link truyện.
                state["alert_pending"] = True
                state["alert_key"] = notified_key
                changed_state = True
                print(f"[ALERT-WAIT] {post_id}: chờ viết truyện + đăng web để gửi thông báo kèm link truyện.")
            elif not state.get("alert_pending"):
                print(f"[WORKER] {post_id}: đã báo trước đó; không báo lặp.")
            if changed_state:
                _save_progress(post_id, state)
            generate_and_send_story_continuation(page_name, post_id, message, alert_text)
        except Exception as exc:
            print(f"[WORKER] Bài {post_id} lỗi: {exc}")
            send_error_alert(f"worker_{post_id}", f"Bài {post_id}: {exc}")
        finally:
            with _story_lock:
                _story_pending.discard(post_id)
            STORY_QUEUE.task_done()

# ==================== NHẮC GẮN LINK ====================
# Bài đã báo + đã gửi TXT/link nhưng sau đó vẫn CHƯA gắn link mà views/comments tăng mạnh so với lúc báo
# -> nhắc lại MỘT lần trên Telegram (chỉ tin nhắc, KHÔNG gửi lại TXT hay link truyện).
# Tùy chỉnh bằng env (không bắt buộc):
#   ENABLE_LINK_REMINDER=true            bật/tắt (mặc định bật)
#   Điều kiện nhắc: bài ĐANG DỰNG ĐỨNG theo đúng thuật toán ở trên (VERTICAL_...).
#   REMIND_MIN_MINUTES=15                chỉ xét sau khi báo ít nhất N phút
#   REMIND_POLL_SECONDS=60               bao lâu kiểm tra lại 1 bài đã báo
ENABLE_LINK_REMINDER = os.getenv("ENABLE_LINK_REMINDER", "true").strip().lower() in ("1", "true", "yes", "on")
REMIND_MIN_MINUTES = float(os.getenv("REMIND_MIN_MINUTES", "15"))
REMIND_POLL_SECONDS = int(os.getenv("REMIND_POLL_SECONDS", "60"))  # đo dày hơn để thuật toán dựng đứng chính xác
LINK_REMIND_FILE = "/data/link_reminders.json"


def _load_link_reminders():
    try:
        with open(LINK_REMIND_FILE, "r", encoding="utf-8") as f:
            data = json.load(f)
        return data if isinstance(data, dict) else {}
    except (OSError, ValueError, TypeError):
        return {}


_link_reminders = _load_link_reminders()
_remind_next_check = {}


def _save_link_reminders():
    try:
        os.makedirs(os.path.dirname(LINK_REMIND_FILE), exist_ok=True)
        tmp = LINK_REMIND_FILE + ".tmp"
        with open(tmp, "w", encoding="utf-8") as f:
            json.dump(_link_reminders, f, ensure_ascii=False)
            f.flush()
            os.fsync(f.fileno())
        os.replace(tmp, LINK_REMIND_FILE)
    except OSError as exc:
        print(f"[REMIND] Không lưu được {LINK_REMIND_FILE}: {exc}")


# Luật "BẺ LÊN" cho nhắc gắn link: bắt ngay đầu đợt tăng vọt.
JUMP_WINDOW_MINUTES = 10          # đo tốc độ ~10 phút gần nhất (Facebook cập nhật thưa thì nới tới 30 phút)
JUMP_MIN_RATIO = 4                # nhanh gấp >= 4 lần tốc độ trước đó
JUMP_MIN_RATE_PER_HOUR = 1800     # và >= 1.800 views/giờ
JUMP_MIN_GAIN = 300               # và đã tăng >= 300 views trong đoạn đo
JUMP_SURE_GAIN = 1000             # tăng >= 1.000 views thì nhắc luôn, không cần đo xác nhận
_jump_pending = {}                # post_id -> thời điểm lần đo đầu tiên thấy bẻ lên (chờ xác nhận)


def _jump_check(pid, alert_base, since_ts=None):
    """Trả (True, mô tả) nếu bài VỪA BẺ LÊN. Dùng lịch sử views đã ghi (chỉ các lần số views thay đổi)."""
    now_ts = time.time()
    pts = []
    for entry in view_history.get(str(pid), []):
        try:
            ts, v = _sample_epoch(entry[0]), int(entry[1])
        except (ValueError, TypeError, IndexError, OverflowError):
            continue
        if not pts or v != pts[-1][1]:
            pts.append((ts, v))
    if len(pts) < 2:
        return False, ""
    last_t, last_v = pts[-1]
    fresh = (now_ts - last_t) <= 90  # lần đo này có số mới
    if (now_ts - last_t) / 60 > 20:
        return False, ""  # số views đã đứng yên quá lâu: đợt tăng (nếu có) đã qua
    # Điểm đầu đoạn đo: lần đổi số gần nhất cách điểm cuối >= ~8 phút (tối đa 30 phút).
    # Nhắc gắn link: chỉ tính lượt tăng SAU lúc báo (since_ts), không dùng đợt tăng cũ trước đó.
    start = None
    for t, v in reversed(pts[:-1]):
        if since_ts is not None and t < since_ts:
            break
        if (last_t - t) / 60 >= JUMP_WINDOW_MINUTES * 0.8:
            start = (t, v)
            break
    if not start or (last_t - start[0]) / 60 > 30:
        return False, ""
    span = (last_t - start[0]) / 60
    gain = last_v - start[1]
    rate = gain / span  # views/phút
    # Tốc độ trước đó: đoạn 60 phút trước điểm đầu; thiếu dữ liệu thì tính từ lúc báo.
    before = [(t, v) for t, v in pts if 0 <= (start[0] - t) / 60 <= 60]
    if len(before) >= 2 and (before[-1][0] - before[0][0]) / 60 >= 20:
        base_rate = (before[-1][1] - before[0][1]) / ((before[-1][0] - before[0][0]) / 60)
    else:
        try:
            alert_ts = datetime.fromisoformat(alert_base["at"]).timestamp()
            mins = (start[0] - alert_ts) / 60
            base_rate = (start[1] - int(alert_base.get("views") or 0)) / mins if mins >= 10 else None
        except (KeyError, ValueError, TypeError):
            base_rate = None
        if base_rate is None:
            return False, ""
    base_rate = max(base_rate, 0.5)  # sàn 30 views/giờ
    hit = (rate * 60 >= JUMP_MIN_RATE_PER_HOUR and rate >= JUMP_MIN_RATIO * base_rate and gain >= JUMP_MIN_GAIN)
    desc = (f"vừa BẺ LÊN: +{gain:,} views trong {span:.0f} phút (~{rate * 60:,.0f} views/giờ, "
            f"gấp {rate / base_rate:.1f} lần trước đó)")
    if not hit:
        if fresh:
            _jump_pending.pop(str(pid), None)
        return False, ""
    first = _jump_pending.get(str(pid))
    if first is None:
        _jump_pending[str(pid)] = (last_t, last_v)
        return False, ""
    # Xác nhận: từ lần thấy bẻ lên đến lần đổi số mới, bài VẪN tăng nhanh (loại cú giật số 1 lần rồi đứng).
    dt = (last_t - first[0]) / 60
    if dt >= 1 and (last_v - first[1]) / dt * 60 >= JUMP_MIN_RATE_PER_HOUR / 2:
        return True, desc
    if dt >= 1 and fresh:
        _jump_pending.pop(str(pid), None)
    return False, ""


def _record_alert_baseline(post_id, views, comments):
    """Ghi số liệu lúc báo BÀI ĐANG LÊN làm mốc so sánh (chỉ ghi lần đầu)."""
    if str(post_id) in _link_reminders:
        return
    _link_reminders[str(post_id)] = {
        "views": int(views or 0), "comments": int(comments or 0),
        "at": datetime.now(timezone.utc).isoformat(), "status": "watching"}
    _save_link_reminders()


def check_link_reminders(page_id, page_name, page_token, all_post_ids):
    """Theo dõi bài đã gửi đủ TXT nhưng chưa gắn link; tăng mạnh thì nhắc đúng 1 lần."""
    if not ENABLE_LINK_REMINDER:
        return
    now_mono = time.monotonic()
    candidates = [
        str(pid) for pid in all_post_ids
        if str(pid) in story_completed
        and (_link_reminders.get(str(pid)) or {}).get("status") not in ("reminded", "has_link")
        and now_mono >= _remind_next_check.get(str(pid), 0)
    ]
    if not candidates:
        return
    for pid in candidates:
        _remind_next_check[pid] = now_mono + REMIND_POLL_SECONDS
    stats = get_stats_batch(candidates, page_token)
    changed = False
    for pid in candidates:
        views, comments, link, message = stats.get(pid, (None, None, None, ""))
        if comments is None and views is None:
            continue
        base = _link_reminders.get(pid)
        if not base:
            # Bài đã báo từ trước khi có chức năng này: lấy số hiện tại làm mốc, theo dõi từ bây giờ.
            _link_reminders[pid] = {"views": int(views or 0), "comments": int(comments or 0),
                                    "at": datetime.now(timezone.utc).isoformat(), "status": "watching"}
            changed = True
            continue
        try:
            minutes = (datetime.now(timezone.utc) - datetime.fromisoformat(base["at"])).total_seconds() / 60
        except (KeyError, ValueError, TypeError):
            minutes = REMIND_MIN_MINUTES
        # Ghi mẫu views + thuật toán "đang dựng đứng" (cho bài nhỏ tăng chậm).
        vertical = record_and_check_spike(pid, views, datetime.now())
        # Luật BẺ LÊN: bắt ngay mấy phút đầu của đợt tăng vọt (trước khi dựng xong).
        try:
            alert_ts = datetime.fromisoformat(base["at"]).timestamp()
        except (KeyError, ValueError, TypeError):
            alert_ts = None
        jump, jump_desc = _jump_check(pid, base, since_ts=alert_ts)
        # Phải tăng thật sau lúc báo (>= 300 views); tránh nhắc khi views đứng yên.
        grown = int(views or 0) - int(base.get("views") or 0) >= JUMP_MIN_GAIN
        if not (jump or vertical) or not grown or minutes < REMIND_MIN_MINUTES:
            continue
        ev = spike_evidence.get(pid, {})
        reason = jump_desc if jump else (
            f"tốc độ ~{ev.get('rate_per_hour', '?'):,} views/giờ, gấp {ev.get('ratio', '?')} lần trước đó, "
            f"đã giữ {ev.get('held_minutes', '?')} phút")
        link_status = post_already_has_link(pid, page_id, page_token, message)
        if link_status is True:
            base["status"] = "has_link"
            changed = True
            print(f"[REMIND] [{page_name}] {pid}: đã gắn link -> ngừng theo dõi.")
            continue
        if link_status is None:
            print(f"[REMIND] [{page_name}] {pid}: chưa xác minh được link, thử lại lần sau.")
            continue
        try:
            alert_time = datetime.fromisoformat(base["at"]).astimezone(timezone(timedelta(hours=7))).strftime("%H:%M %d/%m")  # giờ Việt Nam
        except (KeyError, ValueError, TypeError):
            alert_time = "trước đó"
        headline = reason if jump else f"đang DỰNG ĐỨNG ({reason})"
        dv = int(views or 0) - int(base.get("views") or 0)
        dc = int(comments or 0) - int(base.get("comments") or 0)
        text = (
            f"⏰ NHẮC GẮN LINK! (Page: {page_name})\n"
            f"Bài đã báo lúc {alert_time} nhưng VẪN CHƯA có link mà {headline}:\n"
            f"Views: {int(base.get('views') or 0):,} → {int(views or 0):,} ({dv:+,})\n"
            f"Comments: {int(base.get('comments') or 0):,} → {int(comments or 0):,} ({dc:+,})\n"
            + (f"Link: {link}\n" if link else "")
            + "=> Gắn link ngay!"
        )
        if send_telegram_message(text):
            base["status"] = "reminded"
            base["reminded_at"] = datetime.now(timezone.utc).isoformat()
            changed = True
            print(f"[REMIND] [{page_name}] {pid}: đã nhắc gắn link ({reason}).")
    if changed:
        _save_link_reminders()
    save_view_history(view_history)


def check_all_pages():
    global _special_baseline_ready, special_baseline_posts
    # Token expiry được kiểm tra theo ngày để vòng quét nhanh hơn.
    if not hasattr(check_all_pages, "_last_token_check") or time.time() - check_all_pages._last_token_check > 86400:
        check_token_expiry()
        check_all_pages._last_token_check = time.time()

    pages = get_managed_pages()
    ts = datetime.now().strftime("%H:%M:%S")

    if not pages:
        print(f"[{ts}] Không tìm thấy Page nào (kiểm tra lại USER_ACCESS_TOKEN).")
        return

    print(f"[{ts}] Đang quét {len(pages)} Page: {', '.join(p['name'] for p in pages)}")

    changed = False
    now_dt = datetime.now()

    for page in pages:
        page_id = page["id"]
        page_name = page["name"]
        page_token = page["access_token"]

        all_post_ids = get_recent_post_ids(page_id, page_token)
        # Chỉ Page đặc biệt (ví dụ Page 15) xử lý ngay khi có bài mới; mọi Page khác vẫn phải đạt ngưỡng.
        is_special_page = str(page_id) in SPECIAL_INSTANT_PAGE_IDS
        is_instant_page = is_special_page

        # Lần đầu bật chế độ đặc biệt: các bài đang tồn tại là baseline (bài cũ).
        # Chỉ post_id xuất hiện SAU baseline mới được coi là "bài mới".
        # Mốc ghi riêng cho từng Page (dòng "<page_id>_baseline"), nên thêm Page đặc biệt mới sau này vẫn đúng.
        if is_special_page and f"{page_id}_baseline" not in special_baseline_posts:
            special_baseline_posts.update(str(pid) for pid in all_post_ids)
            special_baseline_posts.add(f"{page_id}_baseline")
            save_special_baseline(special_baseline_posts)
            _special_baseline_ready = True
            print(
                f"[SPECIAL-BASELINE] [{page_name}] đã ghi nhận {len(all_post_ids)} bài hiện có. "
                "Từ bây giờ bài mới sẽ viết truyện ngay; bài cũ vẫn xét theo ngưỡng thường."
            )
            continue

        # Không quét lại bài đã gửi đủ TXT. Adaptive polling: bài gần ngưỡng 1 phút,
        # bài xa ngưỡng 2-5 phút. Vòng scanner vẫn chạy mỗi 60 giây để bắt bài mới nhanh.
        now_mono = time.monotonic()
        post_ids_to_check = [
            pid for pid in all_post_ids
            if str(pid) not in story_completed
            and now_mono >= _post_next_check.get(str(pid), 0)
        ]

        try:
            check_link_reminders(page_id, page_name, page_token, all_post_ids)
        except Exception as exc:
            print(f"[REMIND] [{page_name}] lỗi: {exc}")

        if not post_ids_to_check:
            continue

        stats = get_stats_batch(post_ids_to_check, page_token)

        for post_id in post_ids_to_check:
            key = f"{page_id}_{post_id}"
            # Page đặc biệt: chỉ bài MỚI (sau mốc) mới bỏ qua ngưỡng; bài cũ vẫn xét ngưỡng như Page thường.
            is_instant_page = is_special_page and str(post_id) not in special_baseline_posts
            views, comments, link, message = stats.get(post_id, (None, None, None, ""))
            kind = _post_media_kind.get(str(post_id), "unknown")
            kind_rules, kind_comment_only = _rules_for(kind)

            if not is_instant_page and (comments is None or (
                views is None and comments <= kind_comment_only
            )):
                print(f"[{ts}] [{page_name}] {post_id}: không lấy được dữ liệu, bỏ qua.")
                # Dữ liệu lỗi: thử lại ngay vòng 60 giây kế tiếp, không cache kết quả lỗi lâu.
                _post_next_check[str(post_id)] = time.monotonic() + CHECK_INTERVAL_SECONDS
                continue

            # Facebook UI và comments.summary.total_count có thể lệch nhau.
            # Deep-count trước khi xét threshold/soạn Telegram cho mọi bài có khả năng đạt/gần ngưỡng.
            # Khi pagination hoàn tất, biến comments được thay bằng TOP_LEVEL; vì vậy cả threshold
            # VÀ dòng "Comments:" trong Telegram đều dùng cùng một số top_level sát Facebook.
            summary_comments = int(comments or 0)
            if not is_instant_page and should_deep_count_comments(views or 0, summary_comments, kind):
                effective_comments, comment_debug = get_comment_count_fallback(
                    post_id, page_token, summary_comments
                )
                if effective_comments > summary_comments:
                    print(
                        f"[COMMENT-FALLBACK] [{page_name}] {post_id}: "
                        f"summary={summary_comments} -> top_level={effective_comments}"
                    )
                comments = effective_comments

            poll_seconds = CHECK_INTERVAL_SECONDS if is_instant_page else _adaptive_poll_seconds(views or 0, comments or 0)
            _post_next_check[str(post_id)] = time.monotonic() + poll_seconds
            print(
                f"[{ts}] [{page_name}] {post_id} -> views={views} | comments={comments}"
                + (f" (summary={summary_comments})" if comments != summary_comments else "")
                + f" | next={poll_seconds}s"
            )

            # Luôn ghi lịch sử views để khi bật công tắc spike đã có baseline 30 phút.
            # Cảnh báo "BÀI ĐANG DỰNG ĐỨNG" độc lập với ngưỡng BÀI ĐANG LÊN
            # và chỉ gửi đúng 1 lần/post nhờ key spike_ được lưu persistent.
            spike_detected = record_and_check_spike(post_id, views, datetime.now())

            spike_key = f"spike_{page_id}_{post_id}"

            spike_ev = spike_evidence.get(str(post_id), {}) if spike_detected else {}
            # Dựng đứng MẠNH: xử lý như BÀI ĐANG LÊN (viết truyện + link) thay vì chỉ báo riêng.
            vertical_alert = bool(VERTICAL_TRIGGERS_ALERT and spike_detected
                                  and (views or 0) >= VERTICAL_MIN_VIEWS
                                  and (spike_ev.get("rate_per_hour") or 0) >= VERTICAL_ALERT_MIN_RATE_PER_HOUR)
            jump_desc = ""
            jumped = False
            if not spike_detected and (views or 0) >= VERTICAL_MIN_VIEWS:
                # Vọt lên gắt (cả đợt chỉ 30-40 phút): báo theo dõi ngay mấy phút đầu, không đợi giữ đủ 20 phút.
                jumped, jump_desc = _jump_check(post_id, {})
                if VERTICAL_TRIGGERS_ALERT:
                    vertical_alert = bool(jumped)

            # Dựng đứng / vừa bẻ lên: CHỈ báo "ĐANG DỰNG ĐỨNG" để theo dõi (1 lần/bài), không viết truyện.
            # Bài đã báo BÀI ĐANG LÊN thì không báo thêm (phần nhắc gắn link lo).
            if (ENABLE_SPIKE_ALERT and (spike_detected or jumped) and not vertical_alert
                    and spike_key not in already_notified and key not in already_notified):

                # Spike cũng phải kiểm tra link TRƯỚC khi báo Telegram.

                spike_link_status = post_already_has_link(post_id, page_id, page_token, message)

                if spike_link_status is True:

                    print(f"[SPIKE-SKIP-LINK] [{page_name}] {post_id}: đang dựng đứng nhưng đã có link -> KHÔNG BÁO.")

                elif spike_link_status is None:

                    print(f"[SPIKE-BLOCKED] [{page_name}] {post_id}: chưa xác minh được link -> KHÔNG BÁO, thử lại vòng sau.")

                    _post_next_check[str(post_id)] = time.monotonic() + CHECK_INTERVAL_SECONDS

                else:

                    evidence = spike_evidence.get(str(post_id), {})
                    speed = (f"Bài {jump_desc}.\n" if jumped and not spike_detected else
                             f"Tốc độ hiện tại: ~{evidence.get('rate_per_hour', '?'):,} views/giờ "
                             f"(trước đó ~{evidence.get('base_per_hour', '?'):,} views/giờ, "
                             f"gấp {evidence.get('ratio', '?')} lần), đã giữ {evidence.get('held_minutes', '?')} phút.\n")
                    spike_msg = (
                        f"🚀 BÀI ĐANG DỰNG ĐỨNG! (Page: {page_name})\n"
                        + (f"Loại: {MEDIA_LABELS.get(kind, kind)}\n" if MEDIA_RULES_ENABLED else "")
                        + f"Views: {views}\n"
                        f"Comments: {comments}\n"
                        + (f"Link: {link}\n" if link else "")
                        + speed
                        + "👀 Chỉ báo để theo dõi — khi đạt điều kiện BÀI ĐANG LÊN bot mới viết truyện + tạo link."
                    )

                    print(f"[SPIKE] [{page_name}] {post_id}: dựng đứng + CHƯA có link -> gửi Telegram.")

                    if send_telegram_message(spike_msg):
                        already_notified.add(spike_key)
                        save_notified(already_notified)
                        changed = True
                    else:
                        print(f"[SPIKE-TELEGRAM-FAILED] [{page_name}] {post_id}: chưa đánh dấu đã báo; sẽ thử lại.")
                        _post_next_check[str(post_id)] = time.monotonic() + CHECK_INTERVAL_SECONDS

            # Page đặc biệt (INSTANT_PAGE_IDS): bài xuất hiện sau baseline được xử lý ngay, kể cả 0 views/comments.
            # Những Page còn lại vẫn phải đạt ngưỡng tương tác.
            if not is_instant_page and not meets_threshold(views or 0, comments or 0, kind) and not vertical_alert:
                continue

            qualified_reasons = (["Page đặc biệt: bài mới, không cần ngưỡng"] if is_instant_page else [])
            if vertical_alert:
                qualified_reasons.append(jump_desc or
                    f"dựng đứng ~{spike_ev.get('rate_per_hour')}/giờ, gấp {spike_ev.get('ratio')} lần")
            if MEDIA_RULES_ENABLED:
                qualified_reasons.append(f"loại={kind}")
            if (comments or 0) > kind_comment_only:
                qualified_reasons.append(f"comments>{kind_comment_only}")
            for rule in kind_rules:
                if (views or 0) >= rule["min_views"] and (comments or 0) >= rule["min_comments"]:
                    qualified_reasons.append(
                        f"views>={rule['min_views']} & comments>={rule['min_comments']}"
                    )
            print(
                f"[QUALIFIED] [{page_name}] {post_id} | views={views} | comments={comments} "
                f"| reason={'; '.join(qualified_reasons) or 'threshold'}"
            )

            # QUAN TRỌNG: luôn kiểm tra link TRƯỚC khi tin trạng thái already_notified.
            # Các phiên bản cũ từng ghi cả bài "đã có link" vào notified_posts.json,
            # làm notified bị lẫn giữa "đã gửi Telegram" và "chỉ bị skip vì có link".
            # Vì vậy notified cũ không được phép chặn một bài đạt ngưỡng trước khi link được xác minh.
            link_status = post_already_has_link(post_id, page_id, page_token, message)
            if link_status is None:
                time.sleep(3)  # Facebook lỗi thoáng qua (giới hạn tốc độ) thường qua sau vài giây
                link_status = post_already_has_link(post_id, page_id, page_token, message)
            if link_status is None and not (str(post_id) in story_completed or os.path.exists(_progress_path(post_id))):
                # Bot CHƯA từng xử lý bài này (không có checkpoint, không có trong danh sách đã hoàn tất):
                # không có bằng chứng bài đã có link nên tiếp tục, tránh chặn vô thời hạn vì lỗi API comment.
                print(f"[LINK-UNVERIFIED-PROCEED] [{page_name}] {post_id}: Facebook không trả comment; bài mới với bot -> tiếp tục.")
                link_status = False
            if link_status is not None:
                resolve_error_alert(f"qualified_link_check_{post_id}", f"Bài {post_id} đã kiểm tra được comment/link.")
            if link_status is None:
                print(
                    f"[QUALIFIED-BUT-BLOCKED] [{page_name}] {post_id}: "
                    f"đã đủ điều kiện xử lý nhưng KHÔNG xác minh được comments/link; "
                    f"không gọi OpenAI để tránh tạo trùng."
                )
                send_error_alert(
                    f"qualified_link_check_{post_id}",
                    f"Bài {post_id} trên Page {page_name} ĐÃ ĐẠT NGƯỠNG "
                    f"(views={views}, comments={comments}) nhưng Facebook API không cho "
                    f"xác minh đầy đủ comments/link. Bot tạm chặn thông báo + OpenAI để "
                    f"tránh tạo TXT trùng. Hãy xem log [QUALIFIED-BUT-BLOCKED] để biết bài nào bị giữ."
                )
                # Thử lại ngay ở vòng quét kế tiếp thay vì chờ adaptive interval.
                _post_next_check[str(post_id)] = time.monotonic() + CHECK_INTERVAL_SECONDS
                continue
            if link_status:
                # Có link thì chỉ SKIP. KHÔNG ghi vào already_notified nữa.
                # notified phải chỉ mang nghĩa "Telegram alert thực sự đã được gửi".
                print(f"[{ts}] [{page_name}] {post_id}: đã có link rồi, bỏ qua không báo.")
                # Bài đã gắn link: không cần quét lại mỗi phút (tốn CPU/RAM/egress Railway), 30 phút xem lại 1 lần.
                _post_next_check[str(post_id)] = time.monotonic() + LINKED_RECHECK_SECONDS
                continue

            # Tới đây đã xác minh chắc chắn: bài đạt ngưỡng + CHƯA có link.
            # Xử lý notified sau link-check để sửa dữ liệu legacy bị ô nhiễm.
            if key in already_notified or key in load_notified():
                if str(post_id) in story_completed:
                    print(f"[QUALIFIED] {post_id}: đã gửi đủ TXT -> SKIP.")
                    already_notified.add(key)
                    continue

                progress = _load_progress(post_id)
                has_saved_progress = bool(progress and (
                    progress.get("parts") or progress.get("sent") or progress.get("caption")
                ))

                if has_saved_progress:
                    # Đây là dấu hiệu mạnh rằng alert trước đó đã thật sự đi qua worker.
                    already_notified.add(key)
                    if _retry_due(post_id):
                        retry_msg = (
                            f"🔥 BÀI ĐANG LÊN! (Page: {page_name})\n"
                            + (f"Loại: {MEDIA_LABELS.get(kind, kind)}\n" if MEDIA_RULES_ENABLED else "")
                            + f"Views: {views}\nComments: {comments}\n"
                            + (f"Link: {link}\n" if link else "")
                            + "=> Gắn link ngay!\n"
                            + "🔄 Tiếp tục tạo/gửi các file TXT còn thiếu..."
                        )
                        queued = enqueue_story(
                            page_name, post_id, message, page_id, page_token,
                            retry_msg, key
                        )
                        print(
                            f"[RESUME] {post_id}: có checkpoint thật | queued={queued} "
                            f"| parts={sorted((progress.get('parts') or {}).keys())} "
                            f"| sent={progress.get('sent') or []}"
                        )
                    else:
                        print(f"[RESUME-WAIT] {post_id}: có checkpoint nhưng chưa tới retry_after.")
                    continue

                # Legacy repair:
                # notified nhưng KHÔNG completed và KHÔNG có checkpoint thường là key
                # do bản cũ ghi nhầm khi gặp bài đã có link. Xóa key đó để bài được báo bình thường.
                print(
                    f"[LEGACY-NOTIFIED-FIX] {post_id}: có notified cũ nhưng không có "
                    f"story checkpoint/completed; coi là trạng thái legacy không đáng tin "
                    f"và cho phép bài đi tiếp."
                )
                already_notified.discard(key)
                disk_notified = load_notified()
                if key in disk_notified:
                    disk_notified.discard(key)
                    save_notified(disk_notified)
                changed = True

            msg = (
                f"🔥 BÀI ĐANG LÊN! (Page: {page_name})\n"
                + (f"Loại: {MEDIA_LABELS.get(kind, kind)}\n" if MEDIA_RULES_ENABLED else "")
                + f"Views: {views}\n"
                f"Comments: {comments}\n"
                + (f"🚀 Đang dựng đứng: ~{spike_ev.get('rate_per_hour', 0):,} views/giờ "
                   f"(gấp {spike_ev.get('ratio', '?')} lần trước đó)\n" if spike_ev else "")
                + (f"🚀 Bài {jump_desc}\n" if jump_desc and not spike_ev else "")
                + (f"Link: {link}\n" if link else "")
                + "=> Gắn link ngay!\n"
                + "⏳ Đang tạo file TXT Part 2–6 cho chính bài này..."
            )
            # Chặn bài đã bắt đầu tạo và không xếp hàng khi chế độ trả phí đang tắt.
            if not _retry_due(post_id) or not ENABLE_PAID_GENERATION:
                continue
            # Worker gửi thông báo SAU khi đã viết truyện + có 3 link web (kèm 3 link), rồi 3 TXT.
            queued = enqueue_story(page_name, post_id, message, page_id, page_token, msg, key)
            if queued:
                _record_alert_baseline(post_id, views, summary_comments)
                print(f"[QUEUE] [{page_name}] {post_id}: đã xếp hàng thông báo + TXT.")
            else:
                print(
                    f"[QUEUE-BUSY] [{page_name}] {post_id}: đạt ngưỡng, chưa vào hàng đợi vì "
                    f"{_enqueue_reason.get(post_id, 'không rõ')}. Sẽ xét lại vòng sau."
                )
                # Đừng để adaptive polling kéo dài lần thử lại của một bài đã đạt ngưỡng.
                _post_next_check[str(post_id)] = time.monotonic() + CHECK_INTERVAL_SECONDS

    if changed:
        save_notified(already_notified)
    save_view_history(view_history)


# ==================== PAGE 6 / BIOBLOG API TEST ====================
def _page6_number_for_post(post_id):
    state = _load_progress(str(post_id))
    name = state.get("page_name", "")
    if name:
        try:
            return _page_number(name, str(post_id).split("_", 1)[0])
        except ValueError:
            return None
    # Không suy đoán Page từ ID nếu chưa có page_name trong checkpoint.
    return None

def _page6_test_reserved(post_id):
    os.makedirs(os.path.dirname(PAGE6_TEST_MARKER), exist_ok=True)
    if os.path.exists(PAGE6_TEST_MARKER):
        with open(PAGE6_TEST_MARKER, encoding="utf-8") as f:
            value = json.load(f)
        return str(value.get("post_id")) == str(post_id)
    tmp = PAGE6_TEST_MARKER + ".tmp"
    with open(tmp, "w", encoding="utf-8") as f:
        json.dump({"post_id": str(post_id), "reserved_at": datetime.now(timezone.utc).isoformat()}, f)
        f.flush()
        os.fsync(f.fileno())
    os.replace(tmp, PAGE6_TEST_MARKER)
    return True

def _page6_permalink(title):
    """Slug ngắn theo tiêu đề + mã Page + AUTHOR_CODE; không thêm Facebook ID."""
    value = unicodedata.normalize("NFKD", title)
    value = "".join(c for c in value if not unicodedata.combining(c))
    slug = re.sub(r"[^a-z0-9]+", "-", value.lower()).strip("-")
    # Slug lấy từ tiêu đề; bỏ đuôi trùng với username vì server tự thêm "-<author>" (tránh lặp mã số).
    if slug.endswith(AUTHOR_SLUG_SUFFIX):
        slug = slug[:-len(AUTHOR_SLUG_SUFFIX)]
    return slug


def _page6_navigation(part, urls):
    links = []
    if part > 2:
        links.append((f"PREVIOUS: PART {part-1}", urls[part-1]))
    if part < LAST_PART:
        links.append((f"NEXT: PART {part+1}(THE END)" if part + 1 == LAST_PART else f"NEXT: PART {part+1}", urls[part+1]))
    return ('<hr><nav aria-label="Story chapters">' + ' | '.join(
        '<a href="%s">%s</a>' % (html.escape(url, quote=True), html.escape(label))
        for label, url in links) + '</nav>') if links else ''


def _bioblog_predicted_url(permalink):
    """Đoán trước link bài: server ghép slug = permalink + "-" + author (ví dụ ...-026-phi).
    Dùng để chèn link PREVIOUS/NEXT vào nội dung ngay lúc tạo; sau khi tạo xong sẽ đối chiếu với link thật."""
    author = re.sub(r"[^a-z0-9]+", "-", AUTHOR_USERNAME.lower()).strip("-")
    return f"{WEB_BASE_URL}/blog/{permalink}-{author}"


def _page6_nav_html(links):
    """Nav HTML từ danh sách (label, url); dùng khi chỉ biết một phía (ví dụ lúc mới tạo Part)."""
    if not links:
        return ''
    return ('<hr><nav aria-label="Story chapters">' + ' | '.join(
        '<a href="%s">%s</a>' % (html.escape(url, quote=True), html.escape(label))
        for label, url in links) + '</nav>')


class WebRejected(RuntimeError):
    """Website TỪ CHỐI yêu cầu (Cloudflare chặn / HTTP 4xx): chắc chắn CHƯA tạo bài -> thử lại an toàn."""
    def __init__(self, message, cloudflare=False):
        super().__init__(message)
        self.cloudflare = cloudflare


def _is_cloudflare_block(status, text):
    t = (text or "")[:3000].lower()
    return status in (403, 429, 503) and ("just a moment" in t or "cf-chl" in t or "challenge-platform" in t
                                          or "attention required" in t or "cloudflare" in t)


def _web_rejection(status, text):
    """Trả WebRejected nếu phản hồi chắc chắn là bị từ chối (chưa tạo bài); None nếu không chắc."""
    if _is_cloudflare_block(status, text):
        host = urlparse(WEB_BASE_URL).hostname
        return WebRejected(f"Website {host} đang bị Cloudflare chặn bot (trang 'Just a moment', HTTP {status}); "
                           f"chưa tạo bài, bot sẽ tự thử lại.", cloudflare=True)
    if status in (521, 522, 523, 525, 526, 530):
        # Cloudflare KHÔNG kết nối được tới máy chủ web (web sập/quá tải) -> request chưa tới web, chắc chắn chưa tạo bài.
        # (Không gồm 520/524: khi đó request có thể đã tới web.)
        host = urlparse(WEB_BASE_URL).hostname
        return WebRejected(f"Website {host} đang sập/không phản hồi (Cloudflare HTTP {status}: không kết nối được máy chủ web); "
                           f"chưa tạo bài, bot sẽ tự thử lại.")
    if 400 <= status < 500 and status not in (408, 409):
        body = re.sub(r"\s+", " ", re.sub(r"<[^>]+>", " ", text or "")).strip()[:250]
        return WebRejected(f"BioBlog từ chối HTTP {status}: {body}")
    return None


def _series_enabled():
    """Series tự động: LUÔN bật cho web API mới (có WEB_API_V2); web cũ chỉ bật khi SERIES_MODE=true (như cũ)."""
    return bool(WEB_API_V2) or SERIES_MODE


def _series_slug(base_title):
    """Slug series luôn có mã nhân viên (cùng quy tắc với bài): tên -> slug, rồi thêm AUTHOR_SLUG_SUFFIX."""
    return _page6_permalink(base_title) + AUTHOR_SLUG_SUFFIX


def _series_id_for_story(state, post_id, base_title, image_url):
    """Trả series_id của truyện: tìm theo đúng tên trên web, chưa có thì tạo. Lưu vào checkpoint để mọi Part dùng chung.
    Chưa bật series -> trả None (giữ hành vi cũ). Lỗi thì raise để chưa đăng Part nào (tránh Part mồ côi ngoài series)."""
    if not _series_enabled():
        return None
    if state.get("series_id"):
        return int(state["series_id"])
    if not BIOBLOG_API_TOKEN:
        raise RuntimeError("Thiếu BIOBLOG_API_TOKEN để tạo series")
    headers = {"Authorization": "Bearer " + BIOBLOG_API_TOKEN, "Accept": "application/json"}
    want = re.sub(r"\s+", " ", base_title).strip().lower()
    found = None
    found_slug = None
    series_params = {"search": base_title[:100]}
    if WEB_API_V2:
        series_params["author"] = BIOBLOG_AUTHOR_USERNAME  # API mới: chỉ lấy series của đúng tài khoản nhân viên
    resp = requests.get(WEB_BASE_URL + "/api/series", params=series_params,
                        headers=headers, timeout=40)
    if resp.status_code != 200:
        raise RuntimeError(f"Tra cứu series lỗi HTTP {resp.status_code}")
    obj = resp.json()
    for item in (obj.get("data") or []) if isinstance(obj, dict) else []:
        if re.sub(r"\s+", " ", str(item.get("name", ""))).strip().lower() == want:
            found = int(item["id"])
            found_slug = item.get("slug")
            break
    if found is None:
        payload = {"title": base_title, "description": "", "seo_title": base_title[:150],
                   "seo_description": "", "seokeyword": ""}
        if image_url and image_url.startswith("https://"):
            payload["feature_image"] = image_url
        if SERIES_CATEGORY_ID.isdigit():
            payload["category_id"] = int(SERIES_CATEGORY_ID)
        if WEB_API_V2:
            payload["author"] = BIOBLOG_AUTHOR_USERNAME  # API mới: series thuộc đúng tài khoản nhân viên
            payload["slug"] = _series_slug(base_title)  # API mới: slug có mã nhân viên, không để server tự sinh (tránh "-1")
        # Không retry POST: nếu lần này tạo được nhưng mất phản hồi, lần sau tra cứu theo tên sẽ thấy series đó.
        resp = requests.post(WEB_BASE_URL + "/api/series", json=payload, headers=headers, timeout=40)
        if resp.status_code not in (200, 201):
            raise RuntimeError(f"Tạo series lỗi HTTP {resp.status_code}: {resp.text[:200]}")
        data = resp.json()
        data = data.get("data", data) if isinstance(data, dict) else {}
        found = int(data.get("id"))
        found_slug = data.get("slug")
    state["series_id"] = found
    state["series_slug"] = found_slug
    _save_progress(post_id, state)
    series_link = (WEB_BASE_URL + "/series/" + str(found_slug).lstrip("/")) if found_slug else "(chưa rõ slug)"
    print(f"[SERIES] {post_id}: dùng series id={found} slug={found_slug!r} cho truyện {base_title!r}; link {series_link}", flush=True)
    return found


def _bioblog_delete_post(post_id):
    """API mới: DELETE /api/posts {"id": ...}. Chỉ dùng thủ công (dọn bài mồ côi), KHÔNG tự gọi."""
    if not WEB_API_V2:
        raise RuntimeError("Xóa bài qua API chỉ bật cho website API mới")
    resp = requests.delete(WEB_BASE_URL + "/api/posts",
                           headers={"Authorization": "Bearer " + BIOBLOG_API_TOKEN,
                                    "Accept": "application/json", "Content-Type": "application/json"},
                           json={"id": int(post_id)}, timeout=40)
    if resp.status_code != 200:
        raise RuntimeError(f"Xóa bài lỗi HTTP {resp.status_code}: {resp.text[:200]}")
    return True


def _page6_bioblog_create(post_id, part, title, content, image_url, permalink, prev_slug="", series_id=None):
    # (Giữ lại để tương thích; luồng normal hiện tạo bài qua admin API để có id nối chương.)
    if image_url and not image_url.startswith("https://"):
        raise RuntimeError("Ảnh đại diện không phải HTTPS; không tạo bài BioBlog")
    payload = {"title": title, "content": content, "author": BIOBLOG_AUTHOR_USERNAME,
               "permalink": permalink, "mode": "normal"}
    if image_url:
        payload["feature_image"] = image_url  # không có ảnh thì vẫn đăng bài (thêm ảnh tay sau)
    if prev_slug:
        payload["prev_chapter"] = prev_slug  # API: slug của bài chương trước
    if series_id:
        payload["series_id"] = int(series_id)
    # Không retry POST vì request có thể đã tạo bài dù mất phản hồi.
    resp = requests.post(WEB_BASE_URL + "/api/posts",
        headers={"Authorization": "Bearer " + BIOBLOG_API_TOKEN, "Accept": "application/json"},
        json=payload, timeout=65)
    if resp.status_code not in (200, 201):
        rejected = _web_rejection(resp.status_code, resp.text)
        if rejected:
            raise rejected
        raise RuntimeError(f"BioBlog HTTP {resp.status_code}: {re.sub(r'<[^>]+>', ' ', resp.text or '')[:300]}")
    obj = resp.json()
    data = obj.get("data", obj) if isinstance(obj, dict) else {}
    if not isinstance(data, dict):
        raise RuntimeError("BioBlog trả JSON không đúng cấu trúc")
    url = data.get("link") or data.get("frontend_link") or data.get("url") or data.get("public_url")
    slug = data.get("slug")
    # Ưu tiên link server trả về; thiếu thì ghép https://<domain>/blog/<slug>
    # (server ghép permalink + author thành slug, ví dụ ...-collapse6-026).
    public_base = WEB_PUBLIC_URL or WEB_BASE_URL
    if not url and slug:
        url = public_base + "/blog/" + str(slug).lstrip("/")
    # API mới: luôn dùng link trên domain BioBlog của web (theme đang kích hoạt nằm ở đó),
    # không dùng domain rút gọn/công khai khác mà server có thể trả về. Web cũ giữ nguyên.
    if WEB_API_V2 and slug:
        canonical = WEB_BASE_URL + "/blog/" + str(slug).lstrip("/")
        if url and str(url) != canonical:
            print(f"[LINK-DOMAIN] {post_id}: server trả {url}; dùng link BioBlog {canonical}", flush=True)
        url = canonical
    # Bài ĐÃ được tạo trên web lúc này: KHÔNG raise ở đây, nếu raise thì bài web thành mồ côi và dễ bị đăng lại.
    # Domain API (WEB_API_URL) và domain công khai (WEB_PUBLIC_URL) có thể khác nhau; chỉ cảnh báo.
    if not WEB_API_V2:
        # Website cũ: giữ nguyên hành vi cũ (dừng nếu link không đúng domain).
        if not url or urlparse(str(url)).netloc != urlparse(WEB_BASE_URL).netloc:
            raise RuntimeError("BioBlog không trả link thuộc domain đã cấu hình; cần kiểm tra thủ công")
    else:
        allowed_hosts = {urlparse(WEB_BASE_URL).netloc, urlparse(public_base).netloc}
        if url and urlparse(str(url)).netloc not in allowed_hosts:
            print(f"[WEB-DOMAIN] {post_id}: link {url} khác domain đã cấu hình {sorted(allowed_hosts)}; "
                  "đặt WEB_PUBLIC_URL nếu domain công khai khác domain API.", flush=True)
    print(f"[SLUG] permalink gửi={permalink!r}, slug server trả={slug!r}", flush=True)
    # API trả id ở trường "postId" (không phải "id").
    return {"id": data.get("postId") or data.get("post_id") or data.get("id"), "slug": slug, "url": str(url),
            "author_sent": BIOBLOG_AUTHOR_USERNAME, "permalink_sent": permalink}


def _page6_check_author(post_id, rec):
    """Kiểm tra (chỉ đọc) bài thuộc đúng tài khoản. API: author phải là USERNAME có sẵn trên web, nếu không
    bài bị gán cho tài khoản chủ token và người làm sẽ KHÔNG thấy bài trong tài khoản của mình."""
    try:
        resp = requests.get(WEB_BASE_URL + "/api/posts/" + str(rec["slug"]).lstrip("/"),
            headers={"Authorization": "Bearer " + BIOBLOG_API_TOKEN, "Accept": "application/json"}, timeout=40)
        obj = resp.json() if resp.status_code == 200 else {}
        data = obj.get("data", obj) if isinstance(obj, dict) else {}
        if isinstance(data, dict) and isinstance(data.get("post"), dict):
            data = data["post"]
        author = data.get("author") if isinstance(data, dict) else None
        print(f"[AUTHOR-CHECK] {post_id}: gửi author={BIOBLOG_AUTHOR_USERNAME!r}, server ghi author={author!r}", flush=True)
        uname = author.get("username") if isinstance(author, dict) else (author if isinstance(author, str) else None)
        if uname and str(uname).strip().lstrip("@").lower() != AUTHOR_USERNAME.lower():
            send_error_alert("author_mismatch",
                f"Bài đăng lên web đang thuộc tài khoản {uname!r}, KHÔNG phải {AUTHOR_USERNAME!r}. "
                f"Kiểm tra biến AUTHOR_USERNAME phải đúng cột Username của tài khoản bạn trên web.")
    except Exception as exc:
        print(f"[AUTHOR-CHECK] {post_id}: không kiểm tra được: {exc}", flush=True)


def _page6_bioblog_lookup_id(slug):
    """Lấy id bài theo slug qua GET /api/posts/{slug} (tài liệu API) khi POST không trả id. Chỉ đọc, an toàn."""
    resp = requests.get(WEB_BASE_URL + "/api/posts/" + str(slug).lstrip("/"),
        headers={"Authorization": "Bearer " + BIOBLOG_API_TOKEN, "Accept": "application/json"}, timeout=40)
    if resp.status_code != 200:
        raise RuntimeError(f"Không lấy được id theo slug {slug!r}: HTTP {resp.status_code}: {resp.text[:200]}")
    obj = resp.json()
    data = obj.get("data", obj) if isinstance(obj, dict) else {}
    if isinstance(data, dict) and isinstance(data.get("post"), dict):
        data = data["post"]
    post_id = (data.get("postId") or data.get("post_id") or data.get("id")) if isinstance(data, dict) else None
    if not post_id:
        raise RuntimeError(f"API chi tiết bài không trả id cho slug {slug!r}")
    return post_id


def _series_test_lookup(title):
    """Chỉ ĐỌC: xem trên web đã có series trùng tên với tài khoản này chưa. Không tạo, không sửa gì."""
    try:
        resp = requests.get(WEB_BASE_URL + "/api/series",
                            params={"search": str(title)[:100], "author": BIOBLOG_AUTHOR_USERNAME},
                            headers={"Authorization": "Bearer " + BIOBLOG_API_TOKEN, "Accept": "application/json"},
                            timeout=40)
        obj = resp.json() if resp.status_code == 200 else {}
        items = obj.get("data", []) if isinstance(obj, dict) else []
        want = re.sub(r"\s+", " ", str(title)).strip().lower()
        hits = [{"id": i.get("id"), "slug": i.get("slug"), "name": i.get("name"), "author": i.get("author")}
                for i in items if isinstance(i, dict)
                and re.sub(r"\s+", " ", str(i.get("name", ""))).strip().lower() == want]
        print(f"[SERIES-TEST] tra cứu {title!r} (author={BIOBLOG_AUTHOR_USERNAME!r}): HTTP {resp.status_code}; "
              f"trùng tên={hits or 'không có'}", flush=True)
    except Exception as exc:
        print(f"[SERIES-TEST] tra cứu lỗi, bỏ qua (chỉ đọc): {exc}", flush=True)


def _page6_chapter_response(obj):
    """Chỉ chấp nhận đúng 3 chapter có URL riêng; không đoán slug."""
    root = obj.get("data", obj) if isinstance(obj, dict) else obj
    candidates = []
    if isinstance(root, list):
        candidates = root
    elif isinstance(root, dict):
        for key in ("posts", "chapters", "items", "results"):
            if isinstance(root.get(key), list):
                candidates = root[key]
                break
        if not candidates and isinstance(root.get("data"), list):
            candidates = root["data"]
    if len(candidates) != len(STORY_PARTS):
        raise RuntimeError(
            f"API chapter không trả đúng {len(STORY_PARTS)} bài (hoặc cấu trúc response chưa được hỗ trợ); "
            "đã gửi request, KHÔNG tự gửi lại để tránh trùng. Kiểm tra BioBlog thủ công."
        )
    result = {}
    for n, item in zip(STORY_PARTS, candidates):
        if not isinstance(item, dict):
            raise RuntimeError("Response chapter không có thông tin từng bài; kiểm tra thủ công")
        slug = item.get("slug")
        url = item.get("link") or item.get("frontend_link") or item.get("url") or item.get("public_url")
        if not url and slug:
            url = WEB_BASE_URL + "/blog/" + str(slug).lstrip("/")
        if WEB_API_V2 and slug:  # API mới: link trên domain BioBlog của web
            canonical = WEB_BASE_URL + "/blog/" + str(slug).lstrip("/")
            if url and str(url) != canonical:
                print(f"[LINK-DOMAIN] chapter {slug}: server trả {url}; dùng link BioBlog {canonical}", flush=True)
            url = canonical
        if isinstance(url, str) and url.startswith("/"):
            url = WEB_BASE_URL + url
        parsed = urlparse(str(url or ""))
        if parsed.scheme != "https" or parsed.netloc != urlparse(WEB_BASE_URL).netloc:
            raise RuntimeError("Response chapter thiếu URL hợp lệ; kiểm tra thủ công, không POST lại")
        result[str(n)] = {"id": item.get("postId") or item.get("post_id") or item.get("id"), "slug": slug, "url": url}
    if len({v["url"] for v in result.values()}) != len(STORY_PARTS):
        raise RuntimeError("API trả URL trùng chương; cần kiểm tra thủ công")
    return result


def _page6_publish_chapter_batch(post_id, state):
    """Một POST cho 3 chương; trạng thái 'started' ngăn retry không an toàn."""
    if state.get("page6_chapter_request_started") and not state.get("page6_chapter_posts"):
        raise RuntimeError("Chapter POST đã bắt đầu, chưa xác nhận response; kiểm tra website trước khi thử lại")
    if not state.get("page6_chapter_posts"):
        image_url = state.get("web_featured_image")
        if not image_url:
            page_id = str(post_id).split("_", 1)[0]
            page = next((p for p in get_managed_pages() if str(p.get("id")) == page_id), None)
            if not page or not page.get("access_token"):
                raise RuntimeError("Thiếu Facebook Page token để tải ảnh")
            # Có WEB_UPLOAD_TOKEN thì upload qua API công khai, không cần đăng nhập admin.
            session = None if WEB_UPLOAD_TOKEN else _web_login()
            image_url = _web_upload_featured_image(session, post_id, page["access_token"])
            if not isinstance(image_url, str) or not image_url.startswith("https://"):
                raise RuntimeError("Ảnh upload không có HTTPS URL")
            state["web_featured_image"] = image_url
            _save_progress(post_id, state)
        base_title = _story_title(state["parts"]["2"])
        title = re.sub(r"(?i)^PART\s*2\s*[:\-–—]?\s*", "", base_title).strip()
        chapters = []
        for n in STORY_PARTS:
            chapter_title = _web_part_title(base_title, n, _page6_number_for_post(post_id))
            body = _to_html(_story_body(state["parts"][str(n)], n))
            body += "\n" + _to_html(_ending_block(n))
            chapters.append(f"CHAPTER {n} - {chapter_title}\n{body}")
        content = "\n".join(chapters)
        payload = {
            "title": title,
            "content": content,
            "author": BIOBLOG_AUTHOR_USERNAME,
            "permalink": _page6_permalink(_web_part_title(base_title, 2, _page6_number_for_post(post_id))),
            "feature_image": image_url,
            "mode": "chapter",
            "apply_image_to_all": True,
        }
        state["page6_chapter_request_started"] = True
        state["page6_chapter_started_at"] = datetime.now(timezone.utc).isoformat()
        _save_progress(post_id, state)
        # Không dùng session retry POST: kết quả timeout có thể đã tạo đủ 3 bài.
        if WEB_API_V2:  # chỉ web API mới; web cũ giữ nguyên luồng cũ
            _series_test_lookup(title)
        print(f"[PAGE6-TEST] {post_id}: POST /api/posts mode=chapter bắt đầu", flush=True)
        resp = requests.post(
            WEB_BASE_URL + "/api/posts",
            headers={"Authorization": "Bearer " + BIOBLOG_API_TOKEN,
                     "Accept": "application/json", "Content-Type": "application/json"},
            json=payload, timeout=100,
        )
        print(f"[PAGE6-TEST] {post_id}: chapter API HTTP {resp.status_code}", flush=True)
        if resp.status_code not in (200, 201):
            raise RuntimeError(f"Chapter API HTTP {resp.status_code}: {resp.text[:400]}")
        try:
            obj = resp.json()
        except ValueError:
            raise RuntimeError("Chapter API không trả JSON; kiểm tra website, không POST lại")
        print(f"[PAGE6-TEST] {post_id}: response chapter dạng {type(obj).__name__}; keys={list(obj) if isinstance(obj, dict) else 'list'}", flush=True)
        posts = _page6_chapter_response(obj)
        state["page6_chapter_posts"] = posts
        state["publish_target"] = WEB_BASE_URL
        state["publish_platform"] = "bioblog_api_page6_chapter_test"
        _save_progress(post_id, state)
    posts = state["page6_chapter_posts"]
    if not state.get("page6_api_links_sent") and not _links_deferred(post_id):
        message = f"🧪 PAGE {_page6_number_for_post(post_id)} — BioBlog CHAPTER TEST\n" + _link_lines(
            {n: posts[str(n)]["url"] for n in STORY_PARTS})
        message += "\n⚠️ Kiểm tra nút Previous/Next trên giao diện BioBlog trước khi bật chính thức."
        if not send_telegram_message(message):
            raise RuntimeError("Gửi link Telegram chưa thành công")
        state["page6_api_links_sent"] = True
        _save_progress(post_id, state)
    state["web_publish_complete"] = True
    _save_progress(post_id, state)
    print(f"[PAGE6-TEST] {post_id}: chapter batch đủ các Part, dùng chung ảnh.")
    return True


def publish_page6_bioblog_test(post_id):
    if not ENABLE_PAGE6_WEB_TEST:
        raise RuntimeError("ENABLE_PAGE6_WEB_TEST chưa bật")
    page_number = _page6_number_for_post(post_id)
    if not _web_publish_allowed(page_number):
        raise RuntimeError("Page này chưa được bật đăng web (xem biến WEB_PUBLISH_PAGES)")
    if not WEB_BASE_URL.startswith("https://"):
        raise RuntimeError("WEB_BASE_URL phải là HTTPS")
    if not BIOBLOG_API_TOKEN:
        raise RuntimeError("Thiếu BIOBLOG_API_TOKEN")
    state = _load_progress(post_id)
    if not state.get("auto_publish_eligible"):
        raise RuntimeError("Checkpoint chưa xác nhận bài mới đủ điều kiện")
    if not all(str(n) in (state.get("parts") or {}) for n in STORY_PARTS) or not (
            all(n in state.get("sent", []) for n in STORY_PARTS)
            or (state.get("defer_links_to_alert") and state.get("alert_pending"))):
        print(f"[PAGE6-TEST] {post_id}: chờ gửi đủ 3 TXT rồi mới đăng web.")
        return False
    # Ưu tiên chapter API TRƯỚC khi tạo checkpoint legacy page6_api_posts.
    # Bài đã đăng bằng normal mode (dù chỉ Part 4) không được tự chuyển mode.
    legacy_posts = state.get("page6_api_posts") or {}
    if PAGE6_CHAPTER_MODE:
        if not BIOBLOG_API_TOKEN:
            raise RuntimeError("Thiếu BIOBLOG_API_TOKEN")
        if state.get("web_publish_complete"):
            print(f"[PAGE6-TEST] {post_id}: đã hoàn tất, bỏ qua")
            return True
        if legacy_posts or state.get("web_posts"):
            print(f"[PAGE6-TEST] {post_id}: phát hiện checkpoint normal/legacy, KHÔNG đăng chapter để tránh trùng")
            raise RuntimeError("Bài đã bắt đầu đăng theo normal mode; cần đối chiếu và khôi phục riêng, không POST chapter")
        print(f"[PAGE6-TEST] {post_id}: CHAPTER MODE được kích hoạt, chuẩn bị gửi 3 chương trong một request", flush=True)
        return _page6_publish_chapter_batch(post_id, state)
    if state.get("page6_chapter_request_started"):
        raise RuntimeError("Đã bắt đầu chapter mode; không chuyển về normal để tránh trùng")
    if state.get("web_posts") and not state.get("page6_api_posts"):
        raise RuntimeError("Đã có checkpoint web phiên bản cũ; cần đối chiếu trước khi đăng")
    if state.get("publish_target") and state["publish_target"] != WEB_BASE_URL:
        raise RuntimeError("Checkpoint thuộc website khác")
    state["publish_target"] = WEB_BASE_URL
    state["publish_platform"] = "bioblog_api_page6_test"
    state.setdefault("page6_api_posts", {})
    _save_progress(post_id, state)
    posts = state["page6_api_posts"]
    base_title = _story_title(state["parts"]["2"])
    titles = {n: _web_part_title(base_title, n, page_number) for n in STORY_PARTS}
    # Slug nguồn như bản đầu: theo tiêu đề, bỏ hậu tố AUTHOR_CODE (server ghép author vào slug cuối).
    slugs = _page6_plan_slugs(post_id, state, titles)
    if len(set(slugs.values())) != len(STORY_PARTS):
        raise RuntimeError("Trùng permalink giữa các Part")

    # ---- Tạo bài bằng API công khai (đúng author + permalink như bản đầu),
    # ---- sau đó lấy id và PUT prev/next bằng admin API, cuối cùng gửi link Telegram một lần.
    image_url = state.get("web_featured_image") or ""
    if "web_featured_image" not in state:
        if any(posts.get(str(n)) for n in STORY_PARTS):
            raise RuntimeError("Checkpoint đã có bài nhưng thiếu ảnh gốc; không tiếp tục để tránh sai ảnh")
        page_id = str(post_id).split("_", 1)[0]
        page = next((p for p in get_managed_pages() if str(p.get("id")) == page_id), None)
        if not page or not page.get("access_token"):
            raise RuntimeError("Không có Facebook Page token để lấy ảnh gốc")
        image_url, used_fb = _web_featured_image_or_fallback(post_id, page["access_token"])
        if image_url and not str(image_url).startswith("https://"):
            raise RuntimeError("Ảnh upload không có HTTPS URL")
        state["web_featured_image"] = image_url or ""
        _save_progress(post_id, state)
        if used_fb == "none":
            _telegram_or_defer(post_id, state=state, text=f"⚠️ Bài {post_id}: Facebook không cho lấy ảnh của bài (thường gặp với Reel). Truyện vẫn đăng lên web nhưng CHƯA có ảnh đại diện — nên thêm ảnh trong trang quản trị.")
        elif used_fb:
            _telegram_or_defer(post_id, state=state, text="⚠️ Web lỗi khi tải ảnh lên (HTTP 500/đăng nhập). Bài vẫn đăng, ảnh đại diện đang dùng tạm link ảnh Facebook — có thể hết hạn, nên thay ảnh trong trang quản trị sau.")
        print(f"[PAGE6-TEST] {post_id}: đã xử lý ảnh đại diện dùng chung các Part")

    def _base_body(n):
        return _to_html(_story_body(state["parts"][str(n)], n)) + "\n" + _to_html(_ending_block(n))

    index_key = None
    if WEB_API_V2:
        index_key = _page6_index_key(base_title, [_base_body(n) for n in STORY_PARTS])
        if _series_enabled() and not state.get("series_id"):
            _series_id_for_story(state, post_id, base_title, image_url)
        _page6_try_reuse(post_id, state, titles, image_url, _base_body, index_key)

    # Tạo theo thứ tự Part 2 -> 3 -> 4, mỗi bài gửi prev_chapter = slug bài trước (API hỗ trợ).
    for n in STORY_PARTS:
        if _series_enabled() and not state.get("series_id"):
            _series_id_for_story(state, post_id, base_title, image_url)
        k = str(n)
        if posts.get(k, {}).get("url"):
            continue
        if posts.get(k, {}).get("request_started"):
            raise RuntimeError(f"Part {n} đã gọi POST nhưng chưa rõ kết quả; kiểm tra thủ công trước khi tiếp tục")
        prev_slug = posts[str(n - 1)]["slug"] if n > 2 else ""
        if n > 2 and not prev_slug:
            raise RuntimeError(f"Part {n-1} thiếu slug để làm prev_chapter")
        # Link chữ PREVIOUS/NEXT cuối bài (như "PREVIOUS: PART 2 | NEXT: PART 4(THE END)"):
        # Part đã tạo thì dùng link thật, Part chưa tạo thì dùng link đoán trước theo quy tắc slug.
        nav_urls = {m: (posts.get(str(m)) or {}).get("url") or _bioblog_predicted_url(slugs[m]) for m in STORY_PARTS}
        body = _base_body(n) + "\n" + _page6_navigation(n, nav_urls)
        posts[k] = {"request_started": True, "started_at": datetime.now(timezone.utc).isoformat()}
        _save_progress(post_id, state)
        try:
            result = _page6_bioblog_create(post_id, n, titles[n], body, image_url, slugs[n], prev_slug,
                                           series_id=state.get("series_id"))
        except WebRejected:
            posts.pop(k, None)  # web đã từ chối -> chắc chắn chưa tạo Part này, gỡ dấu để thử lại an toàn
            _save_progress(post_id, state)
            raise
        result["nav_used"] = {str(m): nav_urls[m] for m in STORY_PARTS if m != n}
        posts[k] = result
        _save_progress(post_id, state)
        print(f"[PAGE6-TEST] {post_id}: đã đăng Part {n}: {result.get('url')} id={result.get('id')} slug={result.get('slug')}", flush=True)

    for n in STORY_PARTS:
        rec = posts.get(str(n)) or {}
        if not (rec.get("slug") and rec.get("url")):
            raise RuntimeError(f"Part {n} thiếu slug/url từ website; cần kiểm tra thủ công")
    actual_urls = {n: posts[str(n)]["url"] for n in STORY_PARTS}
    if len(set(actual_urls.values())) != len(STORY_PARTS):
        raise RuntimeError("Ba chương có URL trùng; dừng liên kết")

    _page6_fix_text_nav(post_id, state, titles, image_url, _base_body)
    _page6_series_check(post_id, state, titles, image_url, _base_body)

    # Chuỗi chương do SERVER tự đồng bộ 2 chiều: gửi prev_chapter=slug bài trước khi tạo thì bài trước
    # tự có next_chapter trỏ lại (theo tài liệu API). Không cần PUT admin nữa.
    _page6_check_author(post_id, posts["2"])

    # Chỉ gửi MỘT tin Telegram chứa đủ 3 URL sau khi tạo và nối chương xong.
    # Lưu checkpoint để retry/redeploy không gửi lại.
    if not state.get("page6_api_links_sent") and not _links_deferred(post_id):
        message = _link_lines(actual_urls)
        if send_telegram_message(message) is False:
            raise RuntimeError("Telegram chưa xác nhận gửi thông báo link")
        state["page6_api_links_sent"] = True
        _save_progress(post_id, state)
        print(f"[PAGE6-LINKS] {post_id}: đã gửi đủ URL sau khi nối chương", flush=True)

    if WEB_API_V2 and index_key and all(posts[str(n)].get("slug") and posts[str(n)].get("url") for n in STORY_PARTS):
        _page6_index_save(index_key, post_id, state, posts, image_url)
    state["web_publish_complete"] = True
    state.pop("page6_retry_after", None)
    _save_progress(post_id, state)
    resolve_error_alert(f"web_link_retry_{post_id}", f"Bài {post_id}: đã nối chương và gửi đủ link.")
    resolve_error_alert(f"web_publish_retry_{post_id}", f"Bài {post_id}: đã đăng lên web thành công.")
    resolve_error_alert(f"web_cloudflare_{urlparse(WEB_BASE_URL).hostname}",
                        f"Website {urlparse(WEB_BASE_URL).hostname} đã nhận bài trở lại (hết bị Cloudflare chặn).")
    if state.get("page6_422_recovered") and not state.get("page6_422_recovery_notified"):
        if send_telegram_message("✅ ĐÃ KHẮC PHỤC: Page 6 đăng BioBlog thành công sau lỗi HTTP 422 thiếu permalink."):
            state["page6_422_recovery_notified"] = True
            _save_progress(post_id, state)
    return True

def _page6_slug_exists(permalink):
    """Kiểm tra slug (permalink + AUTHOR_SLUG_SUFFIX) đã có trên web chưa. Chỉ đọc.
    404 = còn trống; lỗi khác = dừng để không đăng với thông tin chưa rõ."""
    slug = permalink + AUTHOR_SLUG_SUFFIX
    resp = requests.get(WEB_BASE_URL + "/api/posts/" + slug,
        headers={"Authorization": "Bearer " + BIOBLOG_API_TOKEN, "Accept": "application/json"}, timeout=40)
    if resp.status_code == 404:
        return False
    if resp.status_code == 200:
        return True
    raise RuntimeError(f"Không kiểm tra được slug {slug!r}: HTTP {resp.status_code}")


def _letters_tag(seed, offset=0, length=4):
    """Chuỗi 4 chữ cái a–z lấy từ sha1(seed): không có số, ổn định giữa các lần chạy."""
    h = hashlib.sha1(str(seed).encode("utf-8")).hexdigest()
    return "".join(chr(ord("a") + int(c, 16) % 26) for c in h[offset:offset + length])


def _page6_plan_slugs(post_id, state, titles):
    """Chọn permalink cho từng Part MỘT LẦN rồi lưu checkpoint.
    Nguyên nhân web thêm "-3": hai Page cùng AUTHOR_CODE đăng cùng một truyện (cache truyện cho ra cùng tiêu đề)
    nên slug trùng; web tự thêm số. Ở đây nếu slug gốc đã có thì thêm hậu tố ngắn theo post_id."""
    planned = state.setdefault("page6_slugs", {})
    # Hậu tố chỉ dùng CHỮ CÁI a–z (không số), lấy từ hash của post_id để ổn định khi chạy lại
    tag1 = _letters_tag(post_id, 0)
    tag2 = _letters_tag(post_id, 4)
    created = state.get("page6_api_posts") or {}
    for n in STORY_PARTS:
        k = str(n)
        if planned.get(k):
            continue
        base = _page6_permalink(titles[n])
        rec = created.get(k) or {}
        if rec.get("slug"):  # Part đã tạo từ trước: giữ slug thật, không đoán lại
            current = str(rec["slug"])
            planned[k] = current[:-len(AUTHOR_SLUG_SUFFIX)] if current.endswith(AUTHOR_SLUG_SUFFIX) else base
            continue
        for cand in (base, f"{base}-{tag1}", f"{base}-{tag2}"):
            if not _page6_slug_exists(cand):
                planned[k] = cand
                break
        else:
            raise RuntimeError(f"Part {n}: mọi slug dự kiến đều đã tồn tại; cần kiểm tra thủ công")
    _save_progress(post_id, state)
    return {n: planned[str(n)] for n in STORY_PARTS}


def _page6_bioblog_update_post(rec, title, content, image_url, permalink, series_id=None, nav_fields=None):
    """Sửa nội dung bài qua API công khai (token) và GIỮ NGUYÊN slug.
    Lý do không dùng trang quản trị: PUT admin không gửi author nên server gán bài cho tài khoản đăng nhập (Admin);
    và đăng nhập admin có thể thất bại. API này nhận author cố định, theo tài liệu: không gửi author thì bài bị gán cho
    tài khoản của token."""
    if not rec.get("id"):
        raise RuntimeError("Thiếu id bài để cập nhật")
    payload = {"title": title, "content": content, "permalink": permalink,
               "author": BIOBLOG_AUTHOR_USERNAME}
    if image_url:
        payload["feature_image"] = image_url
    if series_id:
        payload["series_id"] = int(series_id)
    if nav_fields:
        payload.update(nav_fields)  # prev_chapter / next_chapter (null = không có chương)
    resp = requests.put(WEB_BASE_URL + f"/api/posts/{rec['id']}",
        headers={"Authorization": "Bearer " + BIOBLOG_API_TOKEN, "Accept": "application/json"},
        json=payload, timeout=65)
    if resp.status_code != 200:
        raise RuntimeError(f"BioBlog PUT post_id={rec['id']} HTTP {resp.status_code}: {re.sub(r'<[^>]+>', ' ', resp.text or '')[:200]}")
    obj = resp.json() if resp.content else {}
    data = obj.get("data", obj) if isinstance(obj, dict) else {}
    slug = data.get("slug") if isinstance(data, dict) else None
    if slug and rec.get("slug") and str(slug) != str(rec["slug"]):
        raise RuntimeError(f"Sửa bài làm đổi slug {rec['slug']!r} -> {slug!r}; dừng để không đổi link đã đăng")
    print(f"[NAV-FIX] post_id={rec['id']} đã sửa nội dung, author={BIOBLOG_AUTHOR_USERNAME!r}, slug giữ {rec.get('slug')!r}", flush=True)


def _page6_fix_text_nav(post_id, state, titles, image_url, base_body):
    """Đối chiếu link PREVIOUS/NEXT đã chèn với link thật. Nếu web đặt slug khác dự đoán (ví dụ trùng tên),
    thử sửa nội dung qua trang quản trị; không sửa được thì báo Telegram để sửa tay. Không tạo lại bài."""
    if state.get("page6_text_nav_checked"):
        return
    posts = state["page6_api_posts"]
    actual = {m: posts[str(m)]["url"] for m in STORY_PARTS}
    wrong = []
    for n in STORY_PARTS:
        used = posts[str(n)].get("nav_used")
        if not used:
            continue  # bài tạo từ bản cũ, chưa có link chữ
        needed = [m for m in ((n - 1,) if n > 2 else ()) + ((n + 1,) if n < LAST_PART else ())]
        if any(used.get(str(m)) != actual[m] for m in needed):
            wrong.append(n)
    if wrong:
        print(f"[TEXT-NAV] {post_id}: link chữ sai ở Part {wrong}; thử sửa qua trang quản trị", flush=True)
        try:
            for n in wrong:
                rec = posts[str(n)]
                planned = state.get("page6_slugs", {}).get(str(n)) or _page6_permalink(titles[n])
                if rec.get("slug") != planned + AUTHOR_SLUG_SUFFIX:
                    raise RuntimeError(f"Part {n} có slug {rec.get('slug')!r} khác slug dự kiến; không sửa tự động để không đổi link")
                if not rec.get("id"):
                    rec["id"] = _page6_bioblog_lookup_id(rec["slug"])
                _page6_bioblog_update_post(rec, titles[n], base_body(n) + "\n" + _page6_navigation(n, actual), image_url, planned)
                rec["nav_used"] = {str(m): actual[m] for m in STORY_PARTS if m != n}
                _save_progress(post_id, state)
        except Exception as exc:
            send_error_alert("text_nav_wrong",
                f"Bài {post_id}: link chữ PREVIOUS/NEXT ở Part {', '.join(map(str, wrong))} có thể trỏ sai "
                f"(web đặt link khác dự đoán) và không tự sửa được: {str(exc)[:200]}. "
                f"Link đúng: " + " | ".join(f"PART {m}: {actual[m]}" for m in STORY_PARTS))
    state["page6_text_nav_checked"] = True
    _save_progress(post_id, state)


def _bioblog_post_series_id(slug):
    """Chỉ ĐỌC: GET /api/posts/{slug} trả series_id của bài (None nếu không có / lỗi)."""
    resp = requests.get(WEB_BASE_URL + "/api/posts/" + str(slug).lstrip("/"),
        headers={"Authorization": "Bearer " + BIOBLOG_API_TOKEN, "Accept": "application/json"}, timeout=40)
    if resp.status_code != 200:
        raise RuntimeError(f"Kiểm tra series slug {slug!r}: HTTP {resp.status_code}")
    obj = resp.json()
    data = obj.get("data", obj) if isinstance(obj, dict) else {}
    if isinstance(data, dict) and isinstance(data.get("post"), dict):
        data = data["post"]
    if not isinstance(data, dict):
        return None
    sid = data.get("series_id")
    if sid in (None, "") and isinstance(data.get("series"), dict):
        sid = data["series"].get("id")
    return int(sid) if sid not in (None, "") else None


def _slug_of(value):
    """Lấy slug từ slug hoặc URL (ví dụ https://.../blog/abc -> abc)."""
    if not value:
        return None
    return str(value).rstrip("/").split("/")[-1] or None


def _page6_series_check(post_id, state, titles, image_url, base_body):
    """API mới: sau khi đăng đủ Part, kiểm tra (chỉ đọc) mỗi Part: (1) đúng series, (2) nút Previous/Next
    trỏ đúng chương trước/sau. Part nào sai thì PUT lại (giữ nguyên slug, nội dung, link chữ).
    Vẫn sai thì báo Telegram. Web cũ không chạy hàm này."""
    if not WEB_API_V2 or not state.get("series_id") or state.get("page6_series_checked"):
        return
    sid = int(state["series_id"])
    posts = state["page6_api_posts"]
    actual = {m: posts[str(m)]["url"] for m in STORY_PARTS}
    slugs = {str(m): posts[str(m)]["slug"] for m in STORY_PARTS}

    def _nav_want(n):
        prev_slug = slugs[str(n - 1)] if n > 2 else None
        next_slug = slugs[str(n + 1)] if n < LAST_PART else None
        return prev_slug, next_slug

    def _bad():
        out = []
        for n in STORY_PARTS:
            info = _bioblog_post_info(posts[str(n)]["slug"])
            prev_want, next_want = _nav_want(n)
            problems = []
            if info["series_id"] != sid:
                problems.append("series")
            if _slug_of(info.get("prev")) != prev_want:
                problems.append("prev")
            if _slug_of(info.get("next")) != next_want:
                problems.append("next")
            if problems:
                out.append((n, problems))
        return out

    try:
        bad = _bad()
        print(f"[SERIES-CHECK] {post_id}: series id={sid}; Part lỗi={bad or 'không có'}", flush=True)
        for n, problems in bad:
            rec = posts[str(n)]
            planned = state.get("page6_slugs", {}).get(str(n)) or _page6_permalink(titles[n])
            prev_want, next_want = _nav_want(n)
            if not rec.get("id"):
                rec["id"] = _page6_bioblog_lookup_id(rec["slug"])
            print(f"[SERIES-CHECK] Part {n} sửa {problems}: prev={prev_want} next={next_want}", flush=True)
            _page6_bioblog_update_post(rec, titles[n], base_body(n) + "\n" + _page6_navigation(n, actual),
                                       image_url, planned, series_id=sid,
                                       nav_fields={"prev_chapter": prev_want, "next_chapter": next_want})
            _save_progress(post_id, state)
        if bad:
            still = _bad()
            print(f"[SERIES-CHECK] {post_id}: sau khi sửa, còn lỗi={still or 'không có'}", flush=True)
            if still:
                send_error_alert("series_link_wrong",
                    f"Bài {post_id}: Part {', '.join(str(n) for n, _ in still)} chưa đúng series hoặc nút Previous/Next. "
                    "Các link Part vẫn đăng bình thường; kiểm tra trong trang quản trị.")
    except Exception as exc:
        print(f"[SERIES-CHECK] {post_id}: lỗi kiểm tra/sửa series: {exc}", flush=True)
        send_error_alert("series_check_failed",
            f"Bài {post_id}: không kiểm tra/sửa được series: {str(exc)[:200]}. Các link Part vẫn đã đăng.")
    state["page6_series_checked"] = True
    _save_progress(post_id, state)


BIOBLOG_INDEX_PATH = os.path.join(os.path.dirname(STORY_PROGRESS_DIR), "bioblog_story_index.json")
_bioblog_index_lock = threading.Lock()


def _index_read():
    """Đọc chỉ mục truyện đã đăng. Trả None nếu file lỗi (để không ghi đè làm mất dữ liệu)."""
    try:
        with open(BIOBLOG_INDEX_PATH, encoding="utf-8") as f:
            data = json.load(f)
        return data if isinstance(data, dict) else {}
    except FileNotFoundError:
        return {}
    except Exception as exc:
        print(f"[REUSE] không đọc được chỉ mục {BIOBLOG_INDEX_PATH}: {exc}", flush=True)
        return None


def _index_get(key):
    data = _index_read()
    return data.get(key) if data else None


def _index_put(key, entry):
    with _bioblog_index_lock:
        data = _index_read()
        if data is None:
            print("[REUSE] không ghi chỉ mục vì file lỗi; giữ nguyên để tránh mất dữ liệu", flush=True)
            return
        data[key] = entry
        os.makedirs(os.path.dirname(BIOBLOG_INDEX_PATH), exist_ok=True)
        tmp = BIOBLOG_INDEX_PATH + ".tmp"
        with open(tmp, "w", encoding="utf-8") as f:
            json.dump(data, f, ensure_ascii=False, indent=1)
        os.replace(tmp, BIOBLOG_INDEX_PATH)


def _page6_index_key(base_title, bodies):
    """Khóa truyện = tài khoản + tên truyện + mã băm nội dung (KHÔNG dùng ảnh)."""
    import hashlib
    norm = re.sub(r"\s+", " ", str(base_title)).strip().lower()
    digest = hashlib.sha256("\n".join(bodies).encode("utf-8")).hexdigest()[:16]
    return f"{BIOBLOG_AUTHOR_USERNAME.lower()}|{norm}|{digest}"


def _bioblog_post_info(slug):
    """Chỉ ĐỌC: GET /api/posts/{slug} -> id, tài khoản tác giả, series_id."""
    resp = requests.get(WEB_BASE_URL + "/api/posts/" + str(slug).lstrip("/"),
        headers={"Authorization": "Bearer " + BIOBLOG_API_TOKEN, "Accept": "application/json"}, timeout=40)
    if resp.status_code != 200:
        raise RuntimeError(f"Không đọc được bài {slug!r}: HTTP {resp.status_code}")
    obj = resp.json()
    data = obj.get("data", obj) if isinstance(obj, dict) else {}
    if isinstance(data, dict) and isinstance(data.get("post"), dict):
        data = data["post"]
    if not isinstance(data, dict):
        raise RuntimeError(f"Chi tiết bài {slug!r} không đúng cấu trúc")
    author = data.get("author")
    uname = author.get("username") if isinstance(author, dict) else author
    sid = data.get("series_id")
    if sid in (None, "") and isinstance(data.get("series"), dict):
        sid = data["series"].get("id")
    return {"id": data.get("postId") or data.get("post_id") or data.get("id"),
            "author": str(uname or ""), "series_id": int(sid) if sid not in (None, "") else None,
            "prev": data.get("prev_chapter"), "next": data.get("next_chapter")}


def _page6_try_reuse(post_id, state, titles, image_url, base_body, index_key):
    """API mới: truyện đã đăng (cùng tài khoản, tên, nội dung) thì DÙNG LẠI link cũ, không POST bài mới.
    Chỉ dùng khi kiểm tra trên web thấy đúng tài khoản và đúng series. Ảnh khác thì PUT ảnh mới (giữ nguyên slug)."""
    entry = _index_get(index_key)
    if not entry:
        return False
    parts = entry.get("parts") or {}
    for n in STORY_PARTS:
        p = parts.get(str(n)) or {}
        if not (p.get("slug") and p.get("url")):
            return False
    if state.get("series_id") and entry.get("series_id") and int(state["series_id"]) != int(entry["series_id"]):
        print(f"[REUSE] series khác ({state.get('series_id')} / {entry.get('series_id')}); đăng bài mới", flush=True)
        return False
    sid = int(state["series_id"]) if state.get("series_id") else (int(entry["series_id"]) if entry.get("series_id") else None)
    try:
        for n in STORY_PARTS:
            info = _bioblog_post_info(parts[str(n)]["slug"])
            if info["author"].strip().lstrip("@").lower() != BIOBLOG_AUTHOR_USERNAME.lower():
                raise ValueError(f"Part {n} không thuộc tài khoản {BIOBLOG_AUTHOR_USERNAME!r}")
            if sid and info["series_id"] != sid:
                raise ValueError(f"Part {n} không nằm trong series {sid}")
    except Exception as exc:
        print(f"[REUSE] không dùng lại link cũ: {exc}; sẽ đăng bài mới", flush=True)
        return False

    posts = state["page6_api_posts"]
    planned = {}
    for n in STORY_PARTS:
        p = parts[str(n)]
        posts[str(n)] = {"id": p.get("id"), "slug": p["slug"], "url": p["url"],
                         "nav_used": p.get("nav_used") or {}, "reused": True}
        slug = str(p["slug"])
        planned[str(n)] = slug[:-len(AUTHOR_SLUG_SUFFIX)] if slug.endswith(AUTHOR_SLUG_SUFFIX) else slug
    state["page6_slugs"] = planned
    if sid:
        state["series_id"] = sid
        state["series_slug"] = entry.get("series_slug")
    state["page6_reused_from"] = index_key
    _save_progress(post_id, state)
    print(f"[REUSE] {post_id}: truyện đã đăng trước đó, dùng lại link cũ (không POST bài mới)", flush=True)

    # Ảnh khác: cập nhật ảnh mới của bài (PUT giữ nguyên slug, nội dung và link chữ)
    if image_url and entry.get("image") != image_url:
        actual = {n: parts[str(n)]["url"] for n in STORY_PARTS}
        try:
            for n in STORY_PARTS:
                rec = posts[str(n)]
                if not rec.get("id"):
                    rec["id"] = _page6_bioblog_lookup_id(rec["slug"])
                _page6_bioblog_update_post(rec, titles[n], base_body(n) + "\n" + _page6_navigation(n, actual),
                                           image_url, rec["slug"], series_id=sid)
            print(f"[REUSE] {post_id}: đã cập nhật ảnh đại diện mới cho các Part", flush=True)
        except Exception as exc:
            print(f"[REUSE] {post_id}: không cập nhật được ảnh mới: {exc}", flush=True)
            send_error_alert(f"reuse_image_{post_id}",
                f"Bài {post_id}: truyện đã đăng trước đó, nhưng không cập nhật được ảnh mới: {str(exc)[:160]}. "
                "Link vẫn đúng; cần đổi ảnh tay trong trang quản trị nếu muốn.")
    return True


def _page6_index_save(index_key, post_id, state, posts, image_url):
    """Ghi lại link đã đăng của truyện để lần đăng lại sau dùng lại."""
    entry = {"series_id": state.get("series_id"), "series_slug": state.get("series_slug"),
             "image": image_url or "", "post_id": post_id,
             "updated": datetime.now(timezone.utc).isoformat(),
             "parts": {str(n): {"id": posts[str(n)].get("id"), "slug": posts[str(n)].get("slug"),
                                "url": posts[str(n)].get("url"),
                                "nav_used": posts[str(n)].get("nav_used") or {}} for n in STORY_PARTS}}
    _index_put(index_key, entry)
    print(f"[REUSE] {post_id}: đã lưu chỉ mục truyện ({index_key.split('|')[1][:40]})", flush=True)


_web_publishing_now = set()
_web_publishing_mutex = threading.Lock()


def _page6_try_publish_once(post_id):
    """Mỗi bài chỉ được một luồng đăng web tại một thời điểm (tránh đăng trùng giữa worker và luồng khôi phục)."""
    with _web_publishing_mutex:
        if str(post_id) in _web_publishing_now:
            return False
        _web_publishing_now.add(str(post_id))
    try:
        return _page6_try_publish_once_unlocked(post_id)
    finally:
        with _web_publishing_mutex:
            _web_publishing_now.discard(str(post_id))


def _page6_reconcile_unknown(post_id, state):
    """Bài bị khóa vì 'chưa rõ kết quả' (HTTP 502/504/520/524 / timeout): GET /api/posts/{slug dự đoán} (chỉ đọc).
    404 hai lần (cách nhau >= 5 phút, lần đầu sau >= 10 phút) -> gỡ khóa đăng lại; 200 -> nhận bài đã có. Trả True nếu đã gỡ khóa."""
    reason = str(state.get("page6_test_blocked", ""))
    if not (re.search(r"BioBlog HTTP (502|504|520|524)\b", reason) or "timed out" in reason.lower() or "timeout" in reason.lower()):
        return False
    posts = state.get("page6_api_posts") or {}
    pending = [k for k, r in posts.items() if r.get("request_started") and not r.get("url")]
    if len(pending) != 1 or not (state.get("parts") or {}).get("2"):
        return False
    k = pending[0]
    try:
        started = datetime.fromisoformat(str(posts[k].get("started_at"))).timestamp()
    except Exception:
        started = 0
    now = time.time()
    if now - started < 600 or now < float(state.get("page6_reconcile_after", 0)):
        return False
    try:
        base_title = _story_title(state["parts"]["2"])
        permalink = _page6_permalink(_web_part_title(base_title, int(k), _page6_number_for_post(post_id)))
        slug = _bioblog_predicted_url(permalink).rsplit("/blog/", 1)[1]
        resp = requests.get(WEB_BASE_URL + "/api/posts/" + slug,
            headers={"Authorization": "Bearer " + BIOBLOG_API_TOKEN, "Accept": "application/json"}, timeout=40)
    except Exception as exc:
        print(f"[PAGE6-RECONCILE] {post_id}: chưa kiểm tra được Part {k} ({exc}); thử lại sau", flush=True)
        state["page6_reconcile_after"] = now + 300
        _save_progress(post_id, state)
        return False
    if resp.status_code == 200:
        try:
            obj = resp.json()
        except ValueError:
            obj = {}
        data = obj.get("data", obj) if isinstance(obj, dict) else {}
        if isinstance(data, dict) and isinstance(data.get("post"), dict):
            data = data["post"]
        web_title = str(data.get("title") or "").strip() if isinstance(data, dict) else ""
        want_title = _web_part_title(base_title, int(k), _page6_number_for_post(post_id))
        if web_title and _page6_permalink(web_title) != _page6_permalink(want_title):
            print(f"[PAGE6-RECONCILE] {post_id}: slug {slug!r} trên web là bài khác ({web_title[:80]!r}); giữ khóa, kiểm tra tay", flush=True)
            state["page6_reconcile_after"] = now + 3600
            _save_progress(post_id, state)
            return False
        real_slug = (data.get("slug") if isinstance(data, dict) else None) or slug
        posts[k] = {"id": (data.get("postId") or data.get("post_id") or data.get("id")) if isinstance(data, dict) else None,
                    "slug": real_slug, "url": WEB_BASE_URL + "/blog/" + str(real_slug).lstrip("/"),
                    "author_sent": BIOBLOG_AUTHOR_USERNAME, "permalink_sent": permalink, "reconciled": True}
        print(f"[PAGE6-RECONCILE] {post_id}: Part {k} ĐÃ có trên web ({posts[k]['url']}) -> dùng bài này, không tạo lại", flush=True)
    elif resp.status_code == 404:
        if not state.get("page6_reconcile_404"):
            state["page6_reconcile_404"] = now  # xác nhận lần 2 sau 5 phút cho chắc
            state["page6_reconcile_after"] = now + 300
            _save_progress(post_id, state)
            print(f"[PAGE6-RECONCILE] {post_id}: Part {k} chưa thấy trên web; kiểm tra lại sau 5 phút", flush=True)
            return False
        posts.pop(k, None)
        print(f"[PAGE6-RECONCILE] {post_id}: Part {k} không có trên web (đã kiểm tra 2 lần) -> đăng lại", flush=True)
    else:
        state["page6_reconcile_after"] = now + 300
        _save_progress(post_id, state)
        print(f"[PAGE6-RECONCILE] {post_id}: web trả HTTP {resp.status_code} khi kiểm tra Part {k}; thử lại sau 5 phút", flush=True)
        return False
    state.pop("page6_test_blocked", None)
    state.pop("page6_reconcile_404", None)
    state.pop("page6_reconcile_after", None)
    _save_progress(post_id, state)
    resolve_error_alert(f"web_publish_unknown_{post_id}", f"Bài {post_id}: đã tự đối chiếu với web, tiếp tục đăng.")
    return True


def _page6_try_publish_once_unlocked(post_id):
    if not ENABLE_PAGE6_WEB_TEST or not _web_publish_allowed(_page6_number_for_post(post_id)):
        return False
    state = _load_progress(post_id)
    if state.get("web_publish_complete"):
        return True
    # Sau khi 3 Part đã tạo xong mà nối chương/gửi link lỗi: chờ rồi thử lại (không tạo lại bài).
    if time.time() < float(state.get("page6_retry_after", 0)):
        return False
    if state.get("page6_test_blocked"):
        reason = str(state.get("page6_test_blocked", ""))
        records = state.get("page6_api_posts") or {}
        if "thiếu id/slug/url thực tế" in reason and all(
                (records.get(str(n)) or {}).get("url") and (records.get(str(n)) or {}).get("slug")
                for n in STORY_PARTS):
            state.pop("page6_test_blocked", None)
            _save_progress(post_id, state)
            print(f"[PAGE6-RECOVERY] {post_id}: gỡ khóa cũ thiếu id; không POST lại", flush=True)
    if state.get("page6_test_blocked"):
        # Khóa cũ do web TỪ CHỐI (trang Cloudflare 'Just a moment' / HTTP 4xx): chắc chắn chưa tạo Part đó -> mở khóa.
        _reason = str(state.get("page6_test_blocked", ""))
        _m = re.search(r"BioBlog HTTP (\d{3})", _reason)
        if _m and _web_rejection(int(_m.group(1)), _reason) is not None:
            _recs = state.get("page6_api_posts") or {}
            for _k in [k for k, r in _recs.items() if r.get("request_started") and not r.get("url")]:
                _recs.pop(_k, None)
            state.pop("page6_test_blocked", None)
            _save_progress(post_id, state)
            print(f"[PAGE6-RECOVERY] {post_id}: gỡ khóa do web từ chối (HTTP {_m.group(1)}); sẽ đăng tiếp", flush=True)
    if state.get("page6_test_blocked"):
        # Khóa do web trả 520/524 hoặc timeout (yêu cầu CÓ THỂ đã tới web): tự đối chiếu trên web (chỉ đọc)
        # sau >= 10 phút. Không thấy bài -> chắc chắn chưa tạo, mở khóa đăng tiếp; thấy bài -> dùng bài đó, không tạo lại.
        _reconciled = _page6_reconcile_unknown(post_id, state)
        if _reconciled:
            state = _load_progress(post_id)
    if state.get("page6_test_blocked"):
        # Khóa cũ do lỗi XẢY RA TRƯỚC KHI gọi POST tạo bài (ví dụ web 500 lúc tải ảnh) thì chưa có bài nào -> mở khóa, đăng lại.
        _recs = state.get("page6_api_posts") or {}
        if not any(r.get("request_started") or r.get("url") for r in _recs.values()):
            state.pop("page6_test_blocked", None)
            _save_progress(post_id, state)
            print(f"[PAGE6-RECOVERY] {post_id}: gỡ khóa cũ (chưa tạo bài nào), đăng lại", flush=True)
    if state.get("page6_test_blocked"):
        # Chỉ mở khóa lỗi 422 validation xác định được: không có bài nào tạo thành công
        # trong phần đang lỗi, và 3 TXT đã gửi. Không mở khóa lỗi mạng/timeout/5xx.
        reason = str(state.get("page6_test_blocked", ""))
        records = state.get("page6_api_posts") or {}
        invalid = [k for k, r in records.items() if r.get("request_started") and not r.get("url")]
        sent = set(state.get("sent") or [])
        if (PAGE6_FIX_422_PERMALINK and "HTTP 422" in reason
                and "permalink" in reason.lower() and len(invalid) == 1
                and all(n in sent for n in STORY_PARTS)):
            records.pop(invalid[0], None)
            state.pop("page6_test_blocked", None)
            state["page6_422_recovered"] = True
            _save_progress(post_id, state)
            print(f"[PAGE6-TEST] {post_id}: đã gỡ chặn lỗi 422 permalink, retry đúng Part {invalid[0]}.")
        else:
            return False
    try:
        return publish_page6_bioblog_test(post_id)
    except WebRejected as exc:
        # Web từ chối (Cloudflare / 4xx): chưa tạo Part đang đăng -> tự thử lại sau 5 phút, không khóa bài.
        state = _load_progress(post_id)
        state["page6_retry_after"] = time.time() + 300
        state["page6_last_error"] = str(exc)[:800]
        _save_progress(post_id, state)
        print(f"[PAGE6-REJECTED] {post_id}: {exc}; thử lại sau 300s", flush=True)
        if getattr(exc, "cloudflare", False):
            send_error_alert(f"web_cloudflare_{urlparse(WEB_BASE_URL).hostname}",
                f"{exc}\nCác bài chờ đăng sẽ tự đăng khi web mở lại, không tạo trùng.\n"
                "Cách sửa triệt để (người quản trị website): Cloudflare → Security → WAF → tạo rule 'Skip' "
                "(bỏ qua Bot Fight Mode / Managed Challenge) cho đường dẫn /api/, /login và /admin/api/.")
        else:
            send_error_alert(f"web_publish_retry_{post_id}", f"Bài {post_id}: {exc}. Bot tự thử lại, không tạo trùng.")
        return False
    except Exception as exc:
        state = _load_progress(post_id)
        records = state.get("page6_api_posts") or {}
        creation_done = bool(state.get("page6_chapter_posts")) or all(
            (records.get(str(n)) or {}).get("slug") and (records.get(str(n)) or {}).get("url")
            for n in STORY_PARTS)
        if creation_done:
            # Các Part đã tồn tại trên web: lỗi nằm ở bước nối chương / gửi link -> thử lại an toàn.
            state["page6_retry_after"] = time.time() + PAGE6_LINK_RETRY_SECONDS
            state["page6_last_error"] = str(exc)[:800]
            _save_progress(post_id, state)
            print(f"[PAGE6-TEST-RETRY] {post_id}: {type(exc).__name__}: {exc}; thử lại sau {PAGE6_LINK_RETRY_SECONDS}s", flush=True)
            send_error_alert(f"web_link_retry_{post_id}",
                             "Đã đăng đủ các Part nhưng nối chương/gửi link chưa xong; bot sẽ tự thử lại, "
                             "không tạo lại bài: " + str(exc)[:400])
        elif not any(r.get("request_started") or r.get("url") for r in records.values()):
            # Lỗi trước khi tạo bất kỳ bài nào (web 500, đăng nhập, ảnh...): chưa có gì để trùng -> tự thử lại.
            state["page6_retry_after"] = time.time() + 120
            state["page6_last_error"] = str(exc)[:800]
            _save_progress(post_id, state)
            print(f"[PAGE6-TEST-RETRY] {post_id}: chưa tạo bài nào, lỗi {type(exc).__name__}: {exc}; thử lại sau 120s", flush=True)
            send_error_alert(f"web_publish_retry_{post_id}",
                             f"Bài {post_id}: chưa đăng được lên web (web đang lỗi), bot tự thử lại mỗi vài phút, không tạo trùng: " + str(exc)[:300])
        else:
            # Đã gọi POST nhưng chưa rõ kết quả -> dừng để tránh đăng trùng, cần kiểm tra tay.
            state["page6_test_blocked"] = str(exc)[:500]
            _save_progress(post_id, state)
            print(f"[PAGE6-TEST-ERROR] {post_id}: {type(exc).__name__}: {exc}", flush=True)
            send_error_alert(f"web_publish_unknown_{post_id}",
                             f"Bài {post_id}: đã gửi yêu cầu tạo bài nhưng chưa rõ kết quả; dừng để tránh đăng trùng, kiểm tra web thủ công: " + str(exc)[:400])
        return False

PROGRESS_KEEP_DAYS = float(os.getenv("PROGRESS_KEEP_DAYS", "3"))
_last_progress_prune = 0.0


def _recent_progress_files():
    """Chỉ trả file tiến độ được sửa trong PROGRESS_KEEP_DAYS ngày (không đọc hết mọi file mỗi phút)."""
    if not os.path.isdir(STORY_PROGRESS_DIR):
        return []
    cutoff = time.time() - PROGRESS_KEEP_DAYS * 86400
    out = []
    for filename in os.listdir(STORY_PROGRESS_DIR):
        if not re.fullmatch(r"[A-Za-z0-9_]+\.json", filename):
            continue
        try:
            if os.path.getmtime(os.path.join(STORY_PROGRESS_DIR, filename)) >= cutoff:
                out.append(filename)
        except OSError:
            continue
    return out


def prune_old_progress():
    """Xóa file tiến độ CŨ của bài đã xong (đã đăng web đủ, hoặc đã hoàn tất truyện và không còn cần đăng bù).
    Bài chưa xong thì giữ lại. Kho truyện (story_cache) không bị đụng tới."""
    if not os.path.isdir(STORY_PROGRESS_DIR):
        return 0
    cutoff = time.time() - PROGRESS_KEEP_DAYS * 86400
    removed = 0
    for filename in os.listdir(STORY_PROGRESS_DIR):
        if not re.fullmatch(r"[A-Za-z0-9_]+\.json", filename):
            continue
        path = os.path.join(STORY_PROGRESS_DIR, filename)
        try:
            if os.path.getmtime(path) >= cutoff:
                continue
            with open(path, encoding="utf-8") as f:
                state = json.load(f)
        except (OSError, ValueError):
            continue
        post_id = filename[:-5]
        done = bool(state.get("web_publish_complete")) or (
            post_id in story_completed and not state.get("auto_publish_eligible"))
        if not done:
            continue
        try:
            os.remove(path)
            removed += 1
        except OSError:
            pass
    if removed:
        print(f"[PRUNE] Đã xóa {removed} file tiến độ cũ của bài đã xong.", flush=True)
    return removed


def page6_test_recovery_worker():
    # Khôi phục các bài Page 6 đã có checkpoint, không phụ thuộc marker một bài cũ.
    # Chỉ thử tiếp các bài đã gửi đủ 3 TXT, chưa hoàn tất web và chưa bị chặn.
    global _last_progress_prune
    while True:
        try:
            if time.time() - _last_progress_prune > 6 * 3600:
                _last_progress_prune = time.time()
                prune_old_progress()
            if True:
                for filename in _recent_progress_files():
                    post_id = filename[:-5]
                    state = _load_progress(post_id)
                    if (_web_publish_allowed(_page6_number_for_post(post_id))
                            and not state.get("web_publish_complete")
                            and all(n in state.get("sent", []) for n in STORY_PARTS)
                            and all(str(n) in (state.get("parts") or {}) for n in STORY_PARTS)):
                        if not state.get("auto_publish_eligible"):
                            # Bài cũ đã viết + gửi TXT đủ 3 Part nhưng chưa lên web: bù đăng (trong WEB_BACKFILL_HOURS giờ gần đây).
                            age_h = (time.time() - os.path.getmtime(os.path.join(STORY_PROGRESS_DIR, filename))) / 3600
                            if age_h > WEB_BACKFILL_HOURS or state.get("web_posts"):
                                continue
                            state["auto_publish_eligible"] = True
                            _save_progress(post_id, state)
                            print(f"[WEB-BACKFILL] {post_id}: bài cũ chưa có link web -> đăng bù", flush=True)
                        _page6_try_publish_once(post_id)
        except Exception as exc:
            print("[PAGE6-TEST] " + str(exc))
        time.sleep(60)


def main():
    print("Bắt đầu theo dõi bài viết trên tất cả các Page... (Ctrl+C để dừng)")
    # Không gắn Railway Volume vào /data thì mỗi lần deploy mất hết trạng thái -> báo trùng, nhắc trùng.
    if not os.path.ismount("/data"):
        print("[DATA-WARN] /data KHÔNG phải Railway Volume: mỗi lần deploy sẽ quên bài đã báo.", flush=True)
        send_telegram_message("⚠️ CẢNH BÁO CẤU HÌNH: service này CHƯA gắn Railway Volume vào /data.\n"
                              "Mỗi lần deploy/khởi động lại bot sẽ quên bài đã báo -> báo trùng, nhắc trùng.\n"
                              "Sửa: Railway → service → Settings/Volumes → Add Volume, Mount path: /data")
    if PUBLISH_PLATFORM == "wordpress":
        threading.Thread(target=_wp_repair_requested_once, name="wp-repair", daemon=True).start()
    start_dashboard_reporter()
    for _i in range(STORY_WORKERS):
        threading.Thread(target=story_worker, name=f"story-worker-{_i + 1}", daemon=True).start()
    print(f"[CONFIG] Số luồng viết truyện song song: {STORY_WORKERS}", flush=True)
    if ENABLE_PAGE6_WEB_TEST:
        threading.Thread(target=page6_test_recovery_worker, name="page6-web-test", daemon=True).start()
    while True:
        scan_started = time.monotonic()
        try:
            check_all_pages()
            resolve_error_alert("main_loop_exception", "Vòng quét Facebook đã chạy lại bình thường.")
        except Exception as e:
            print(f"[LỖI] Lỗi không xác định trong vòng quét: {e}")
            send_error_alert("main_loop_exception", f"Lỗi không xác định trong vòng quét:\n{e}")
        time.sleep(max(0, CHECK_INTERVAL_SECONDS - (time.monotonic() - scan_started)))


if __name__ == "__main__":
    main()
