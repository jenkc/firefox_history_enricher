# 🦊 Firefox History Crawler for macOS

> *"What did I even do on the internet last year?"* — You, probably


A cozy little Python script that digs through your Firefox browsing history, crawls all those URLs you visited, and enriches them with titles, descriptions, content, and social media metadata. Perfect for digital archaeologists, data hoarders, and anyone who wants to remember that one article they read at 3am.

```
┌─────────────────────────────────────────────────────────┐
│  🦊 Firefox Database                                    │
│     └── 56,000 URLs you forgot about                    │
└─────────────────────────────────────────────────────────┘
                          │
                          ▼ ✨ magic ✨
┌─────────────────────────────────────────────────────────┐
│  📊 Rich Dataset                                        │
│     ├── Titles, descriptions, word counts               │
│     ├── YouTube video IDs, Twitter authors              │
│     ├── Reddit posts, GitHub repos                      │
│     └── All the things you meant to read later          │
└─────────────────────────────────────────────────────────┘
```

## ✨ Features

* 🗄️ **Extracts** your full Firefox browsing history (visit counts, timestamps, frecency)
* 🕷️ **Crawls** every URL to fetch fresh metadata and content
* 🎬 **Parses** social media URLs (YouTube, Twitter, Reddit, TikTok, and more!)
* 💾 **Checkpoints** progress so you can stop and resume anytime
* 🐢 **Polite** crawling with rate limiting (we say thank you in the user agent!)
* 📈 **Progress bar** because watching numbers go up is satisfying

## 🚀 Quick Start

### Prerequisites

```bash
# You'll need these friends
pip install aiohttp pandas beautifulsoup4 lxml tqd
```

### Run it!

```bash
# Close Firefox first (or don't, we'll handle it 😉)
python firefox_history_crawler.py
```

That's it. Go meditate or make some tea. ☕

### What happens next

```
============================================================
FIREFOX HISTORY EXTRACTION PIPELINE
============================================================
Output folder: crawl_output/

Step 1: Loading Firefox history...
  Loaded 56,847 URLs from Firefox history
  Combined 1,234 duplicate URLs (visit counts summed)
  Final URL count: 55,613 unique URLs

============================================================
ASYNC WEB CRAWLER
============================================================
Crawling URLs: 100%|████████████████| 55613/55613 [1:42:30<00:00]

[Checkpoint saved every 500 URLs, don't worry!]
```

## ⚙️ Configuration

Tweak these settings at the top of the script:

```python
CONFIG = {
  'delay_per_domain': 0.5,      # Seconds between requests to same domain
  'max_concurrent': 100,        # Parallel connections (be nice!)
  'max_retries': 3,             # Attempts before giving up
  'timeout': 5,                 # Seconds to wait for slow servers
  'min_visit_count': 1,         # Skip URLs you only visited once? Set to 2+
  'max_content_length': 15000,  # Truncate War and Peace
  'checkpoint_interval': 500,   # Save progress every N URLs
}
```

### 🐢 vs 🐇 Mode

| Setting | Polite 🐢 | Speedy 🐇 | Chaotic 🐆 |
|----|----|----|----|
| `delay_per_domain` | 1.0 | 0.5 | 0.1 |
| `max_concurrent` | 50 | 100 | 200 |
| `timeout` | 10 | 5 | 3 |
| **\~56K URLs** | \~3 hours | \~1.5 hours | \~45 min\* |

*\*Some sites may get grumpy*

## 📁 Output Files

```
crawl_output/
├── 🥒 firefox_history.pkl          # Full data, fast to reload
├── 📄 firefox_history.csv          # Full data, human-readable
├── ✨ firefox_history_clean.csv    # Only successful crawls
├── 😅 firefox_history_errors.csv   # The ones that got away
└── 💾 firefox_crawl_checkpoint.pkl # Temporary, deleted when done
```

## 📊 Data Schema

### From Firefox (the nostalgia)

| Column | Description |
|----|----|
| `url` | The URL you visited |
| `title` | Firefox's cached title |
| `visit_count` | How many times (no judgment) |
| `last_visit` | Most recent visit |
| `first_visit` | When it all began |
| `domain` | The website |
| `frecency` | Firefox's "how much do you love this site" score |

### From Crawling (the enrichment)

| Column | Description |
|----|----|
| `og_title` | Open Graph title (the fancy one) |
| `og_description` | Open Graph description |
| `og_image` | Thumbnail URL |
| `page_title` | The `<title>` tag |
| `content` | Extracted page text |
| `word_count` | How long was that article anyway |
| `crawled_description` | Meta description |
| `fetch_error` | What went wrong (if anything) |

### From Social Parsing (the good stuff)

| Column | Description |
|----|----|
| `is_social` | Is this a recognized social/video site? |
| `platform` | youtube, twitter, reddit, etc. |
| `content_type` | video, tweet, post, profile, etc. |
| `content_id` | The platform-specific ID |
| `parsed_author` | Username from the URL |
| `extra` | Platform-specific goodies (JSON) |

### Final Merged Columns (the useful ones)

| Column | Fallback Chain |
|----|----|
| `final_title` | title → og_title → page_title → title_hint |
| `final_author` | parsed_author → fetched_author |

## 🎬 Supported Platforms

The script recognizes and extracts IDs from:

| Platform | What we extract |
|----|----|
| 📺 YouTube | Video ID, channel, playlist, shorts |
| 🐦 Twitter/X | Tweet ID, username |
| 🤖 Reddit | Post ID, subreddit, username |
| 🐙 GitHub | Repo, issue/PR number, file path |
| 📸 Instagram | Post, reel, story, profile |
| 🎵 TikTok | Video ID, username |
| 💼 LinkedIn | Profile, company, job |
| 🎮 Twitch | Channel, video, clip |
| 🎬 Vimeo | Video ID, channel |
| 🎧 Spotify | Track, album, artist, playlist |
| 📘 Facebook | Post, profile, group, event |
| 🍿 Netflix | Title ID (watch/browse) |

Plus basic support for Medium, Quora, Pinterest, Tumblr, and SoundCloud!

## 🏗️ How It Works

```
┌──────────────────┐
│  Firefox         │
│  places.sqlite   │
└────────┬─────────┘
         │ SQLite backup API
         ▼
┌──────────────────┐
│  Load & Clean    │
│  • Deduplicate   │
│  • Filter        │
└────────┬─────────┘
         │
         ▼
┌──────────────────┐     ┌─────────────────────────────────┐
│  For each URL:   │     │  Rate Limiting                  │
│                  │     │  ┌─────┐ ┌─────┐ ┌─────┐        │
│  1. Parse social │     │  │dom A│ │dom B│ │dom C│ ...    │
│  2. Wait turn    │────▶│  │0.5s │ │0.5s │ │0.5s │        │
│  3. Fetch HTML   │     │  └─────┘ └─────┘ └─────┘        │
│  4. Extract data │     │  (up to 100 concurrent!)        │
└────────┬─────────┘     └─────────────────────────────────┘
         │
         ▼
┌──────────────────┐
│  Save Results    │
│  📊 CSV + Pickle │
└──────────────────┘
```

## ⚠️ Limitations & Caveats

* **Some sites fight back** — Cloudflare, bot detection, login walls. We try 3 times then move on.
* **Social media is shy** — Many platforms require authentication to see content. We get what we can from public pages.
* **Memory grows** — 56K URLs × extracted content ≈ 500MB-1GB RAM. Your laptop can handle it.
* **macOS only (for now)** — Auto-detection works on macOS. Linux/Windows users need to set `firefox_profile_path` manually.

## 🤔 FAQ

**Q: Will this get me banned/rate-limited?**
A: We're polite! 0.5s delay per domain, honest user agent, max 3 connections per host. Most sites won't even notice.

**Q: Can I run this while Firefox is open?**
A: Yes! We use SQLite's backup API to safely copy the database.

**Q: What if my internet dies mid-crawl?**
A: Checkpoints save every 500 URLs. Just run it again and it'll resume.

**Q: Why is X website always erroring?**
A: Some sites block crawlers aggressively. Check `firefox_history_errors.csv` for details.

## 🙏 Acknowledgments

* Firefox for keeping our browsing history so nicely organized
* aiohttp for making async HTTP not painful
* BeautifulSoup for parsing the HTML jungle
* You for reading this far 💖

## 📜 License

MIT — Do whatever you want with it! If you build something cool, I'd love to hear about it.


*Made with 🦊 and way too much browsing history*

```
   ∧＿∧
  ( ･ω･)  ♪ happy crawling!
  /    つ🍪
```


