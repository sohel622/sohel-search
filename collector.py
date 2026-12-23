#!/usr/bin/env python3
"""Sohel Search automatic collector — runs every 5 minutes on GitHub Actions
(GitHub cron minimum; Sohel asked for 3 minutes).

Each run picks rotating topics (by UTC hour/day), fetches new items from
the internet (Openverse images, iTunes songs, YouTube video links,
DuckDuckGo websites), filters bad sites, dedupes against catalog.json,
uploads new images + song/video thumbnails to Sohel's private Telegram
channel, and writes the updated catalog.json back. The Sohel Search app
downloads catalog.json from this repo and merges it.

Token comes ONLY from env TELEGRAM_BOT_TOKEN (GitHub Actions secret).
It is never printed. Without it, the catalog still updates and uploads
are skipped with a clear log line.
"""
import argparse, hashlib, html as htmlmod, json, os, re, sys, time
import urllib.error, urllib.parse, urllib.request
from collections import Counter
from concurrent.futures import ThreadPoolExecutor
from datetime import datetime, timezone

HERE = os.path.dirname(os.path.abspath(__file__))
CATALOG = os.path.join(HERE, "catalog.json")
UA = {"User-Agent": "Mozilla/5.0 (X11; Linux x86_64) AppleWebKit/537.36 "
                    "Chrome/120 Safari/537.36"}
MAX_POSTS = 100         # Telegram posts per round (Sohel asked 100; paced 1 per 3s = Telegram channel limit)
FETCH_PER_TYPE = 80     # candidates fetched per type per run (Sohel asked 80)
ADD_PER_TYPE = 30       # max NEW catalog items per type per run
PAUSE = 3               # seconds between Telegram uploads: 20/min, Telegram per-channel limit

# (image query, song term, video query, website query, keywords, category)
TOPICS = [
    ("nature landscape", "nature song", "nature documentary",
     "nature photography", "প্রকৃতি nature green পাহাড় নদী", "প্রকৃতি"),
    ("animals wildlife", "animal song", "wild animals",
     "animals facts", "পশু animal wildlife পাখি", "পশুপাখি"),
    ("cars", "car song", "new cars review",
     "best cars 2026", "গাড়ি car automobile", "গাড়ি"),
    ("motorcycle", "bike song", "motorcycle review",
     "best motorcycles", "বাইক bike motorcycle", "বাইক"),
    ("food dish", "food song", "Bangladeshi food recipe",
     "easy recipes", "খাবার food dish রান্না", "খাবার"),
    ("Bangladesh", "Bangla song new", "Bangladesh travel",
     "Bangladesh news", "বাংলাদেশ Bangladesh Dhaka ঢাকা", "বাংলাদেশ"),
    ("India", "Hindi song new", "India travel",
     "India news", "ভারত India", "ভারত"),
    ("technology computer", "technology song", "new technology",
     "technology news", "প্রযুক্তি technology computer মোবাইল", "প্রযুক্তি"),
    ("football sport", "cricket song", "cricket highlights",
     "sports news", "খেলা football sport cricket ক্রিকেট", "খেলা"),
    ("flowers rose", "flower song", "beautiful flowers",
     "flower garden tips", "ফুল flower rose গোলাপ", "ফুল"),
    ("travel mountains", "travel song", "travel vlog Bangladesh",
     "travel guide", "ভ্রমণ travel পাহাড় সমুদ্র", "ভ্রমণ"),
    ("music concert", "Arijit Singh", "Bangla song new",
     "music news", "গান music concert সুর", "গান"),
    ("cinema movie", "movie song Hindi", "new movie trailer",
     "movie news", "সিনেমা movie film ছবি", "সিনেমা"),
    ("education school", "education song", "learn English Bangla",
     "education news Bangladesh", "শিক্ষা education school পড়া", "শিক্ষা"),
    ("health fitness", "health song", "health tips Bangla",
     "health tips", "স্বাস্থ্য health fitness ব্যায়াম", "স্বাস্থ্য"),
    ("business market", "business song", "business ideas Bangla",
     "business news Bangladesh", "ব্যবসা business market বাজার", "ব্যবসা"),
    ("river village", "folk song Bangla", "Bangladesh village life",
     "Bangladesh village", "গ্রাম village নদী river", "গ্রাম"),
    ("city night", "city song", "Dhaka city tour",
     "Dhaka city", "শহর city Dhaka রাত", "শহর"),
    ("ocean beach", "sea song", "Cox's Bazar travel",
     "best beaches", "সমুদ্র ocean beach সৈকত", "সমুদ্র"),
    ("West Bengal government scheme", "Bangla folk song", "Annapurna Bhandar status check",
     "annapurna bhandar status check myscheme india government",
     "অন্নপূর্ণা ভাণ্ডার annapurna bhandar সরকারি প্রকল্প government scheme india", "Government"),
    ("space stars", "space song", "space documentary",
     "space news", "মহাকাশ space stars তারা", "মহাকাশ"),
]

BAD_WORDS = [
    "porn", "porno", "xxx", "adult video", "nude", "nudity", "sex video",
    "erotic", "escort", "casino", "gambling", "betting", "lottery winner",
    "free money", "crypto giveaway", "double your money", "work from home scam",
    "viagra", "dating girls", "hot girls", "18+", "onlyfans",
]
BAD_DOMAINS = [
    "pornhub", "xvideos", "xnxx", "xhamster", "redtube", "youporn",
    "onlyfans", "bet365", "1xbet", "casino", "gambling",
]
BAD_RE = re.compile(r"\b(" + "|".join(re.escape(w) for w in BAD_WORDS) + r")\b",
                    re.IGNORECASE)


def is_bad(*texts):
    blob = " ".join(t or "" for t in texts).lower()
    if BAD_RE.search(blob):
        return True
    return any(d in blob for d in BAD_DOMAINS)


def get(url, timeout=10):
    req = urllib.request.Request(url, headers=UA)
    with urllib.request.urlopen(req, timeout=timeout) as r:
        return r.read()


def get_json(url):
    return json.loads(get(url).decode("utf-8", "ignore"))


def now_ms():
    return int(time.time() * 1000)


# ---------- fetchers (no API keys) ----------
def fetch_images(topic, limit):
    q, _, _, _, kw, cat = topic
    out = []
    # rotate pages by 5-minute slot so new pages keep arriving
    base = (int(time.time()) // 300) % 10
    results = []
    for pg in range(base + 1, base + 5):
        if len(results) >= limit:
            break
        url = ("https://api.openverse.org/v1/images/?q=" + urllib.parse.quote(q)
               + "&page_size=20&page=%d&license_type=all&filter_dead=false" % pg)
        try:
            results += get_json(url).get("results", [])
        except Exception as e:
            print("images ERR", q, repr(e)[:100]); break
    for r in results:
        img = r.get("url") or ""
        title = (r.get("title") or q).strip()[:120]
        if not img.startswith("http") or is_bad(title, img, r.get("foreign_landing_url")):
            continue
        if (r.get("filetype") or "").lower() not in ("jpg", "jpeg", "png", "webp", ""):
            continue
        out.append({
            "id": "img_" + (r.get("id") or hashlib.sha1(img.encode()).hexdigest())[:16],
            "type": "image", "title": title,
            "keywords": kw + " " + title.lower(), "category": cat,
            "url": img, "thumb_url": r.get("thumbnail") or img,
            "source_url": r.get("foreign_landing_url") or img,
            "license": ((r.get("license") or "") + " " +
                        (r.get("license_version") or "")).strip(),
            "tg_state": "none", "tg_file_id": "", "tg_message_id": 0,
            "created": now_ms(),
        })
        if len(out) >= limit:
            break
    return out


def fetch_songs(topic, limit):
    _, term, _, _, kw, _ = topic
    out = []
    results = []
    for t in (term, term + " song", term + " new"):
        if len(results) >= limit:
            break
        try:
            data = get_json("https://itunes.apple.com/search?term="
                            + urllib.parse.quote(t)
                            + "&media=music&entity=song&limit=%d" % limit)
            results += data.get("results", [])
        except Exception as e:
            print("songs ERR", t, repr(e)[:100]); break
    for r in results:
        tid = str(r.get("trackId") or "")
        title = (r.get("trackName") or "").strip()
        artist = (r.get("artistName") or "").strip()
        if not tid or is_bad(title, artist):
            continue
        out.append({
            "id": "song_" + tid, "type": "song",
            "title": (title + " — " + artist)[:140],
            "keywords": "গান song music " + kw + " " + artist.lower()
                        + " " + title.lower(),
            "category": "গান", "url": r.get("trackViewUrl") or "",
            "thumb_url": (r.get("artworkUrl100") or "").replace("100x100", "400x400"),
            "preview_url": r.get("previewUrl") or "",
            "source_url": r.get("trackViewUrl") or "",
            "tg_state": "none", "tg_file_id": "", "tg_message_id": 0,
            "created": now_ms(),
        })
        if len(out) >= limit:
            break
    return out


def fetch_videos(topic, limit):
    _, _, q, _, kw, _ = topic
    out = []
    pairs = []
    for qq in (q, q + " new", q + " Bangladesh"):
        if len(pairs) >= limit:
            break
        try:
            page = get("https://www.youtube.com/results?search_query="
                       + urllib.parse.quote(qq), timeout=12).decode("utf-8", "ignore")
        except Exception as e:
            print("videos ERR", qq, repr(e)[:100]); break
        pairs += re.findall(
            r'"videoId":"([\w-]{11})".{0,400}?"title":\{"runs":\[\{"text":"((?:[^"\\]|\\.)*)"',
            page)
    for vid, raw in pairs:
        try:
            title = json.loads('"' + raw + '"')
        except Exception:
            title = raw
        if is_bad(title):
            continue
        out.append({
            "id": "vid_" + vid, "type": "video", "title": title[:140],
            "keywords": "ভিডিও video youtube " + kw + " " + title.lower(),
            "category": "ভিডিও",
            "url": "https://www.youtube.com/watch?v=" + vid,
            "thumb_url": "https://i.ytimg.com/vi/" + vid + "/hqdefault.jpg",
            "source_url": "https://www.youtube.com/watch?v=" + vid,
            "tg_state": "none", "tg_file_id": "", "tg_message_id": 0,
            "created": now_ms(),
        })
        if len(out) >= limit:
            break
    return out


def fetch_websites(topic, limit):
    _, _, _, q, kw, cat = topic
    out = []
    pairs = []
    for qq in (q, q + " Bangladesh", q + " guide", q + " news",
               q + " online", q + " Bangla", q + " best", q + " top"):
        if len(pairs) >= limit:
            break
        try:
            page = get("https://html.duckduckgo.com/html/?q="
                       + urllib.parse.quote(qq), timeout=8).decode("utf-8", "ignore")
            pairs += re.findall(
                r'class="result__a"[^>]*href="([^"]+)"[^>]*>(.*?)</a>', page, re.S)
        except Exception as e:
            print("websites DDG ERR", qq, repr(e)[:100])
    if len(pairs) < limit:  # supplement with Bing result parsing
      for qq in (q, q + " Bangladesh", q + " guide"):
        if len(pairs) >= limit:
            break
        try:
            import base64
            page = get("https://www.bing.com/search?q="
                       + urllib.parse.quote(qq), timeout=8).decode("utf-8", "ignore")
            for href, raw_title in re.findall(
                    r'<h2[^>]*><a[^>]+href="([^"]+)"[^>]*>(.*?)</a>',
                    page, re.S):
                href = htmlmod.unescape(href)
                m = re.search(r"[?&]u=a1([A-Za-z0-9_-]+)", href)
                if m:
                    try:
                        href = base64.urlsafe_b64decode(
                            m.group(1) + "=" * (-len(m.group(1)) % 4)
                        ).decode("utf-8", "ignore")
                    except Exception:
                        continue
                pairs.append((href, raw_title))
        except Exception as e:
            print("websites Bing ERR", qq, repr(e)[:100])
    for href, raw_title in pairs:
        href = htmlmod.unescape(href)
        m = re.search(r"[?&]uddg=([^&]+)", href)
        url = urllib.parse.unquote(m.group(1)) if m else href
        title = htmlmod.unescape(re.sub(r"<[^>]+>", "", raw_title)).strip()[:140]
        if not url.startswith("http") or not title or is_bad(title, url):
            continue
        if "duckduckgo.com" in url or "bing.com" in url or "microsoft.com" in url:
            continue
        out.append({
            "id": "web_" + hashlib.sha1(url.encode()).hexdigest()[:16],
            "type": "website", "title": title,
            "keywords": kw + " website ওয়েবসাইট " + title.lower(),
            "category": cat, "url": url, "thumb_url": "",
            "source_url": url,
            "tg_state": "none", "tg_file_id": "", "tg_message_id": 0,
            "created": now_ms(),
        })
        if len(out) >= limit:
            break
    return out


# ---------- Telegram ----------
class RateLimited(Exception):
    pass


def tg_send_photo(token, chat, photo_url, caption):
    import uuid
    req = urllib.request.Request(photo_url, headers=UA)
    with urllib.request.urlopen(req, timeout=20) as r:
        data = r.read()
        ctype = r.headers.get_content_type() or "image/jpeg"
    if len(data) > 9 * 1024 * 1024:
        raise ValueError("image too big")
    ext = "png" if "png" in ctype else "jpg"
    boundary = "----collector" + uuid.uuid4().hex
    body = b""
    for name, val in [("chat_id", chat), ("caption", caption)]:
        body += ("--%s\r\nContent-Disposition: form-data; name=\"%s\"\r\n\r\n%s\r\n"
                 % (boundary, name, val)).encode("utf-8")
    body += ("--%s\r\nContent-Disposition: form-data; name=\"photo\"; "
             "filename=\"item.%s\"\r\nContent-Type: %s\r\n\r\n"
             % (boundary, ext, ctype)).encode("utf-8")
    body += data + ("\r\n--%s--\r\n" % boundary).encode("utf-8")
    req = urllib.request.Request(
        "https://api.telegram.org/bot" + token + "/sendPhoto", data=body,
        headers={"Content-Type": "multipart/form-data; boundary=" + boundary})
    try:
        with urllib.request.urlopen(req, timeout=60) as r:
            res = json.load(r)
    except urllib.error.HTTPError as e:
        try:
            res = json.load(e)
        except Exception:
            raise
        if e.code == 429 or res.get("error_code") == 429:
            raise RateLimited(str(res.get("parameters", {}).get("retry_after", "?")))
        raise ValueError(res.get("description", "sendPhoto failed"))
    if not res.get("ok"):
        if res.get("error_code") == 429:
            raise RateLimited(str(res.get("parameters", {}).get("retry_after", "?")))
        raise ValueError(res.get("description", "sendPhoto failed"))
    msg = res["result"]
    photos = msg.get("photo") or []
    return (photos[-1]["file_id"] if photos else ""), msg.get("message_id", 0)


def caption(it):
    lines = [it["title"], it.get("keywords", ""),
             "ক্যাটাগরি: " + it.get("category", "")]
    if it.get("source_url"):
        lines.append(it["source_url"])
    if it.get("license"):
        lines.append("License: " + it["license"])
    return "\n".join(x for x in lines if x)[:1000]


# ---------- main ----------
def load_catalog():
    try:
        with open(CATALOG, encoding="utf-8") as f:
            data = json.load(f)
        return data if isinstance(data, list) else data.get("items", [])
    except Exception:
        return []


def save_catalog(items):
    items.sort(key=lambda i: i.get("created", 0), reverse=True)
    tmp = CATALOG + ".tmp"
    with open(tmp, "w", encoding="utf-8") as f:
        json.dump(items, f, ensure_ascii=False, indent=1)
    os.replace(tmp, CATALOG)


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--dry-run", action="store_true",
                    help="fetch + dedupe only; no uploads, no catalog write")
    ap.add_argument("--max-posts", type=int, default=MAX_POSTS)
    args = ap.parse_args()

    items = load_catalog()
    before = Counter(i["type"] for i in items)
    seen_ids = {i.get("id") for i in items}
    seen_urls = {i.get("source_url") for i in items} | {i.get("url") for i in items}
    seen_titles = {(i.get("type"), (i.get("title") or "").strip().lower())
                   for i in items}

    slot = int(time.time()) // 300  # new slot every 5 minutes
    topics = [TOPICS[(slot + i * 5) % len(TOPICS)] for i in range(4)]
    print("topics:", [t[0] for t in topics], "catalog before:", dict(before),
          "total", len(items))

    # Fetch all 4 topics x 4 types in parallel (was fully sequential:
    # one slow/blocked source with a 35-40s timeout stalled the whole
    # round for minutes). Results are gathered in submission order, so
    # candidate order, caps, filters and dedupe are unchanged.
    per = FETCH_PER_TYPE // len(topics)  # 20 per topic = 80 per type
    jobs = []
    with ThreadPoolExecutor(max_workers=16) as pool:
        for topic in topics:
            for fn in (fetch_images, fetch_songs, fetch_videos,
                       fetch_websites):
                jobs.append((fn.__name__, topic[0], pool.submit(fn, topic, per)))
        fresh = []
        for name, topic_name, fut in jobs:
            try:
                fresh += fut.result()
            except Exception as e:
                print(name, "ERR", topic_name, repr(e)[:100])

    added = []
    added_counts = Counter()
    for it in fresh:
        if added_counts[it["type"]] >= ADD_PER_TYPE:
            continue
        key = (it["type"], it["title"].strip().lower())
        if (it["id"] in seen_ids or it["source_url"] in seen_urls
                or it["url"] in seen_urls or key in seen_titles):
            continue
        if is_bad(it["title"], it["url"], it["source_url"]):
            continue
        seen_ids.add(it["id"]); seen_urls.add(it["source_url"])
        seen_urls.add(it["url"]); seen_titles.add(key)
        added.append(it)
        added_counts[it["type"]] += 1
    items += added
    print("candidates:", len(fresh), dict(Counter(i["type"] for i in fresh)))
    print("new items:", len(added), dict(Counter(i["type"] for i in added)))

    token = os.environ.get("TELEGRAM_BOT_TOKEN", "").strip()
    chat = os.environ.get("TELEGRAM_CHANNEL_ID", "").strip()
    pending = [i for i in items
               if i["type"] != "website" and i.get("tg_state") != "uploaded"
               and (i.get("url") if i["type"] == "image" else i.get("thumb_url"))]
    # newest first so fresh content lands in the channel first
    pending.sort(key=lambda i: i.get("created", 0), reverse=True)

    if args.dry_run:
        print("dry-run: would upload up to", min(args.max_posts, len(pending)),
              "of", len(pending), "pending; catalog not written")
        return 0
    if not token or not chat:
        print("TELEGRAM_BOT_TOKEN/TELEGRAM_CHANNEL_ID not set: catalog "
              "updated, uploads skipped (%d pending). Set the "
              "TELEGRAM_BOT_TOKEN Actions secret to start uploads."
              % len(pending))
        save_catalog(items)
        print("catalog after:", dict(Counter(i["type"] for i in items)),
              "total", len(items))
        return 0

    posted = failed = 0
    for it in pending[:args.max_posts]:
        photo = it["url"] if it["type"] == "image" else it["thumb_url"]
        try:
            fid, mid = tg_send_photo(token, chat, photo, caption(it))
            it["tg_file_id"], it["tg_message_id"] = fid, mid
            it["tg_state"] = "uploaded"
            posted += 1
            print("posted", it["type"], it["title"][:60])
        except RateLimited as e:
            print("Telegram 429 rate limit (retry_after=%s); stopping "
                  "uploads gracefully, rest stay pending." % e)
            break
        except Exception as e:
            failed += 1
            print("upload failed", it["type"], it["title"][:60],
                  repr(e)[:120])
        time.sleep(PAUSE)
    save_catalog(items)
    print("posted", posted, "failed", failed,
          "catalog after:", dict(Counter(i["type"] for i in items)),
          "total", len(items))
    return 0


if __name__ == "__main__":
    sys.exit(main())
