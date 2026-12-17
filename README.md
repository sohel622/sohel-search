# Sohel Search — অটোমেটিক কালেক্টর / automatic collector

Sohel Search অ্যাপের জন্য ইন্টারনেট থেকে নিজে নিজে ছবি, ওয়েবসাইট, গান আর
ভিডিও সংগ্রহ করে। কাউকে হাতে কাজ করতে হয় না।

Every 5 minutes (GitHub cron minimum), GitHub Actions runs `collector.py`, which:

- picks rotating topics (nature, animals, cars, Bangladesh, technology,
  sports, travel, music, education, health, business, …),
- fetches new items — images from Openverse (freely licensed), songs from
  the iTunes Search API, YouTube video links/thumbnails (never downloads
  videos), websites from DuckDuckGo,
- filters bad/adult/gambling/scam sites and dedupes against `catalog.json`,
- uploads new images and song/video thumbnails (max 20 posts per run, flood-safe) to
  the private Telegram channel **Sohel Search Storage** via
  @sohel_search_storage_bot, with title/keywords/category/source captions,
- commits the updated `catalog.json` back to this repo.

The Sohel Search app downloads `catalog.json` from this repo on open and
merges it, so new items appear in search automatically. Images then load
directly from Telegram. No Firebase, no Supabase.

## একটাই সেটআপ / one setup step

Repo → Settings → Secrets and variables → Actions → New repository secret:

- Name: `TELEGRAM_BOT_TOKEN`
- Value: the @sohel_search_storage_bot token from BotFather

Until that secret is set, the collector still updates `catalog.json` every
5 minutes but skips Telegram uploads (the workflow stays green). The channel ID
is a plain value in the workflow; the token lives only in Actions secrets
and is never committed.

## Schedule

Hourly (`7 * * * *` UTC) plus manual runs from the Actions tab
("Collect search items" → Run workflow).
