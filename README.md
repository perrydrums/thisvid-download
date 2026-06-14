# thisvid-download

Bulk downloader for [ThisVid](https://thisvid.com) listing pages (favourites, uploads, category listings, etc.). It scrapes listing HTML, resolves direct MP4 URLs (including KVS player URL descrambling), and streams files into `./videos`.

Designed for logged-in sessions: member favourites, friends-only private videos, and category filtering.

## Requirements

- Node.js **18+**
- npm

## Setup

```bash
git clone <your-repo-url>
cd thisvid-download
npm install
cp .env.example .env
```

Edit `.env` and set your session cookie (see below). **Do not commit `.env`** — it is gitignored.

## Cookie (required for private / member content)

While logged in on thisvid.com in your browser:

1. Open DevTools → **Application** → **Cookies** → `thisvid.com`, or copy the `Cookie` header from any request on the **Network** tab.
2. Build a string like: `PHPSESSID=…; kt_member=…; kt_ips=…` (include the same values the site sets for your account).

Put it in `.env`:

```env
THISVID_COOKIE=PHPSESSID=abc123; kt_member=…; kt_ips=…
```

Alternatives:

- `export THISVID_COOKIE='…'` in your shell
- `--cookie "PHPSESSID=…; …"` on the command line (overrides `.env`)

Cookies expire; refresh them if you get login pages or empty listings.

## Quick test (recommended before a long run)

Verify the cookie with a single private video download:

```bash
# First private thumb on page 1 of a listing
npx tsx download.ts --test-private "https://thisvid.com/members/YOUR_ID/favourite_videos/1/"

# Or a specific watch page URL
npx tsx download.ts --test "https://thisvid.com/videos/some-video-slug/"
```

On success you get `./videos/_cookie-test-<slug>.mp4`. Delete it and run the full job.

## Bulk download

```bash
npm run download -- "https://thisvid.com/members/YOUR_ID/favourite_videos/1/"
```

With category filter (case-insensitive substring match on video categories):

```bash
npm run download -- "https://thisvid.com/members/YOUR_ID/favourite_videos/1/" --category scat
```

`npm start` is an alias for the same script.

### How a bulk run works

1. Fetches all pages of the listing URL (pagination is detected automatically).
2. Collects unique video links (private thumbs are included when a cookie is set).
3. **Pipeline:** scans watch pages (category filter + MP4 extraction) while **starting downloads as soon as a match is found** — no need to wait for the full scan.
4. Skips files that already exist in `./videos` (matched by filename slug).
5. Shows progress bars on stderr and periodic scan/download status lines.

Output files:

- **Your account** (`3129565` in the URL) → `./videos/<slug>.mp4` (flat, no subfolder)
- **Other members** (e.g. `6639837`) → `./videos/6639837/<slug>.mp4`
- Non-member listing URLs → `./videos/`

To change which IDs use the flat folder, edit `FLAT_OUTPUT_MEMBER_IDS` in `download.ts`.

Downloaded files are named from the watch page: `Title - AuthorName (memberId) [tag1, tag2].mp4` (author/uploader from `a.author`; tags from `ul.description`).

## Options

| Flag | Description |
|------|-------------|
| `--category`, `-c <text>` | Only download videos whose categories contain this substring (case-insensitive). |
| `--cookie "<string>"` | Session cookie header value (overrides `.env`). |
| `--include-private` | Include private thumbs on listings even without inferring from cookie (still needs cookie to fetch watch pages). |
| `--output-dir <name>`, `-o`, `--folder <name>` | Save under `./videos/<name>/` (overrides member-id subfolder). |
| `--unique`, `-u` | Skip download if the video slug or target filename already exists anywhere under `./videos/`. |
| `--urls-file <path>`, `-f` | Download videos from a text file (extracts `https://thisvid.com/videos/…` from any line). |
| `--max-pages <n>`, `--pages <n>` | Only scrape listing pages 1 through *n* (default: all pages). |
| `--max-gb <n>` | Stop starting new downloads when `./videos` total size would exceed *n* gibibytes. |
| `--test <video-url>` | Test mode: download one watch page to `_cookie-test-*.mp4`. |
| `--test-private <listing-url>` | Test mode: first private video on listing page 1. |

Priority for cookies: `--cookie` → `THISVID_COOKIE` in environment (including from `.env` via dotenv).

## Examples

```bash
# Your favourites (flat under ./videos/)
npx tsx download.ts "https://thisvid.com/members/3129565/favourite_videos/1/"

# Another member’s favourites (./videos/6639837/)
npx tsx download.ts "https://thisvid.com/members/6639837/favourite_videos/1/"

# Favourites + category filter, first 5 listing pages only
npx tsx download.ts "https://thisvid.com/members/3129565/favourite_videos/1/" --category scat --max-pages 5

# Another member’s favourites
npx tsx download.ts "https://thisvid.com/members/6639837/favourite_videos/1/" --category scat

# Cap size for that member’s folder only (50 GiB under ./videos/6639837/)
npx tsx download.ts "https://thisvid.com/members/6639837/favourite_videos/1/" --max-gb 50

# URL list + custom folder + skip duplicates already in ./videos/
npx tsx download.ts --urls-file lalala.txt --folder lalala --unique
```

## Project layout

```
thisvid-download/
  download.ts      # CLI entrypoint
  videos/          # your downloads (3129565) + root for other members
    6639837/       # per-member folder for everyone except FLAT_OUTPUT_MEMBER_IDS
  .env             # your cookies (gitignored)
  .env.example     # template
```

## Notes

- **Concurrency:** up to 10 parallel page fetches and 5 parallel downloads (constants at top of `download.ts`).
- **Duplicates:** the same output filename is only downloaded once per run even if the listing contains duplicate URLs.
- **Retries:** failed fetches/downloads retry with backoff (3 attempts).
- **Legal / ToS:** only use this for content you are allowed to access and save. You are responsible for complying with the site’s terms and applicable law.

## License

Private / personal use — no license file in repo unless you add one.
