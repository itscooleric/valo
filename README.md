# valo

```text

  ██╗   ██╗ █████╗ ██╗      ██████╗
  ██║   ██║██╔══██╗██║     ██╔═══██╗
  ██║   ██║███████║██║     ██║   ██║
  ╚██╗ ██╔╝██╔══██║██║     ██║   ██║
   ╚████╔╝ ██║  ██║███████╗╚██████╔╝
    ╚═══╝  ╚═╝  ╚═╝╚══════╝ ╚═════╝

  Valorant match data scraper + tracker
  ──────────────────────────────────────

  vlr.gg ──scrape──► CSV archive ──► analysis

```

Python scraper for Valorant match and event data from [vlr.gg](https://www.vlr.gg). Collects match results, schedules, and VOD links into structured CSV archives for analysis.

## Usage

```bash
python main.py
```

```
1. Scrape VLR matches
2. Exit

Enter the number of pages to scrape: 5
```

## Data

Scraped data lands in `data/`:

```
data/
  schedule/
    vlr_matches.csv        # latest match results
    archive/               # timestamped snapshots
  vods/
    vods.json              # VOD links by match
```

## Requirements

```bash
pip install -r requirements.txt
```

Python 3.8+. No API key required — scrapes public vlr.gg pages.
