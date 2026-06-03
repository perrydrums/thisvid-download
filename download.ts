/**
 * ThisVid bulk downloader: scrape listing pages, extract MP4 URLs from HTML,
 * optionally filter by category substring, stream downloads to ./videos.
 */

import * as cheerio from "cheerio";
import { createWriteStream } from "node:fs";
import { mkdir, unlink } from "node:fs/promises";
import path from "node:path";
import { pipeline } from "node:stream/promises";
import { Readable, Transform } from "node:stream";
import pLimit from "p-limit";
import cliPkg from "cli-progress";

const BASE_ORIGIN = "https://thisvid.com";

const USER_AGENT =
  "Mozilla/5.0 (Macintosh; Intel Mac OS X 10_15_7) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/122.0.0.0 Safari/537.36";

const FETCH_CONCURRENCY = 10;
const DOWNLOAD_CONCURRENCY = 5;
const MAX_RETRIES = 3;
const INITIAL_BACKOFF_MS = 500;

const OUTPUT_DIR = path.join(process.cwd(), "videos");

type CliMultiBar = InstanceType<(typeof cliPkg)["MultiBar"]>;
type CliBar = ReturnType<CliMultiBar["create"]>;

function truncateForProgressTitle(label: string, maxChars: number): string {
  const t = label.trim();
  if (t.length <= maxChars) return t;
  return t.slice(0, maxChars - 1) + "…";
}

function formatTransferredBytes(n: number): string {
  if (!Number.isFinite(n) || n <= 0) return "0 B";
  const abs = Math.floor(n);
  if (abs < 1024) return `${abs} B`;
  if (abs < 1024 ** 2) return `${(abs / 1024).toFixed(1)} KiB`;
  if (abs < 1024 ** 3) return `${(abs / 1024 ** 2).toFixed(2)} MiB`;
  return `${(abs / 1024 ** 3).toFixed(2)} GiB`;
}

function xferCaption(transferred: number, totalKnown?: number): string {
  if (totalKnown !== undefined && Number.isFinite(totalKnown) && totalKnown > 0) {
    return `${formatTransferredBytes(transferred)} / ${formatTransferredBytes(totalKnown)}`;
  }
  return `${formatTransferredBytes(transferred)} (size unknown)`;
}

function spinnerFrame(): string {
  return "|/-\\"[Math.floor(Date.now() / 200) % 4];
}

function disposeDownloadBar(mb: CliMultiBar | undefined, bar: CliBar | undefined): void {
  if (!bar) return;
  bar.stop();
  mb?.remove(bar);
}

/** Total size of regular files under `rootDir`; missing dir → 0. */
async function directoryByteSize(rootDir: string): Promise<number> {
  const { readdir, stat } = await import("node:fs/promises");
  let total = 0;
  async function walk(dir: string): Promise<void> {
    let entries;
    try {
      entries = await readdir(dir, { withFileTypes: true });
    } catch (e: unknown) {
      if ((e as NodeJS.ErrnoException).code === "ENOENT") return;
      throw e;
    }
    for (const e of entries) {
      const full = path.join(dir, e.name);
      if (e.isDirectory()) await walk(full);
      else if (e.isFile()) {
        try {
          total += (await stat(full)).size;
        } catch {
          /* race: ignore vanished files */
        }
      }
    }
  }
  await walk(rootDir);
  return total;
}

class AsyncMutex {
  private tail = Promise.resolve();

  run<T>(fn: () => Promise<T>): Promise<T> {
    const result = this.tail.then(fn);
    this.tail = result.then(
      () => undefined as void,
      () => undefined as void,
    );
    return result;
  }
}

class StorageCapExceededError extends Error {
  constructor(message = "Storage limit reached (--max-gb)") {
    super(message);
    this.name = "StorageCapExceededError";
  }
}

interface StorageLimiter {
  maxBytes: number;
  dirPath: string;
  mutex: AsyncMutex;
  /** Bytes reserved for in-flight known-Length downloads (not yet on disk). */
  reserved: number;
}

async function storageTryReserveKnownBytes(
  limiter: StorageLimiter,
  bytes: number,
): Promise<void> {
  await limiter.mutex.run(async () => {
    const used = await directoryByteSize(limiter.dirPath);
    if (used + limiter.reserved + bytes > limiter.maxBytes) {
      throw new StorageCapExceededError();
    }
    limiter.reserved += bytes;
  });
}

async function storageReleaseKnownBytes(
  limiter: StorageLimiter,
  bytes: number,
): Promise<void> {
  await limiter.mutex.run(async () => {
    limiter.reserved -= bytes;
  });
}

async function storageEnsureHeadroomForUnknownDownload(
  limiter: StorageLimiter,
): Promise<void> {
  await limiter.mutex.run(async () => {
    const used = await directoryByteSize(limiter.dirPath);
    if (used >= limiter.maxBytes) {
      throw new StorageCapExceededError();
    }
  });
}

async function storageAssertWithinCap(limiter: StorageLimiter): Promise<void> {
  await limiter.mutex.run(async () => {
    const used = await directoryByteSize(limiter.dirPath);
    if (used >= limiter.maxBytes) {
      throw new StorageCapExceededError();
    }
  });
}

const UNKNOWN_DOWNLOAD_STORAGE_CHECK_EVERY = 5 * 1024 * 1024;

interface StreamDownloadProgress {
  multiBar?: CliMultiBar;
  progressLabel?: string;
}

/** Optional Cookie header from `--cookie` or THISVID_COOKIE (may help some listings). */
let sessionCookieHeader: string | undefined;

/** Regex from plan: flashvars video_url wrapped as function/0/<url>/ */
const VIDEO_URL_REGEX =
  /video_url:\s*['"]function\/0\/(https?:\/\/[^'"]+)['"]/;

async function sleep(ms: number): Promise<void> {
  return new Promise((r) => setTimeout(r, ms));
}

function cookieHeaders(): Record<string, string> {
  return sessionCookieHeader ? { Cookie: sessionCookieHeader } : {};
}

async function fetchWithRetry(url: string): Promise<Response> {
  let lastErr: unknown;
  for (let attempt = 0; attempt < MAX_RETRIES; attempt++) {
    try {
      const res = await fetch(url, {
        headers: {
          "User-Agent": USER_AGENT,
          Accept:
            "text/html,application/xhtml+xml,application/xml;q=0.9,*/*;q=0.8",
          "Accept-Language": "en-US,en;q=0.9",
          ...cookieHeaders(),
        },
      });
      if (res.ok) return res;
      if (res.status >= 500 || res.status === 429) {
        await sleep(INITIAL_BACKOFF_MS * 2 ** attempt);
        continue;
      }
      throw new Error(`HTTP ${res.status} ${res.statusText} for ${url}`);
    } catch (e) {
      lastErr = e;
      await sleep(INITIAL_BACKOFF_MS * 2 ** attempt);
    }
  }
  throw lastErr instanceof Error
    ? lastErr
    : new Error(`fetch failed after ${MAX_RETRIES} retries: ${url}`);
}

async function fetchText(url: string): Promise<string> {
  const res = await fetchWithRetry(url);
  return res.text();
}

function toAbsoluteUrl(href: string): string {
  if (href.startsWith("http")) return href;
  return `${BASE_ORIGIN}${href.startsWith("/") ? "" : "/"}${href}`;
}

/**
 * Normalize listing URL so page segment ends with /<n>/ or /<n>.
 */
function listingUrlForPage(baseListingUrl: URL, pageNum: number): string {
  const pathname = baseListingUrl.pathname.replace(/\/+$/, "");
  const segments = pathname.split("/").filter(Boolean);
  const last = segments[segments.length - 1];
  const lastIsNum = last !== undefined && /^\d+$/.test(last);

  if (lastIsNum) {
    segments[segments.length - 1] = String(pageNum);
  } else {
    segments.push(String(pageNum));
  }

  const newPath = "/" + segments.join("/") + "/";
  const out = new URL(baseListingUrl.href);
  out.pathname = newPath;
  out.search = "";
  out.hash = "";
  return out.href;
}

function parseLastPage(html: string): number {
  const $ = cheerio.load(html);
  const lastLink = $("ul.pagination-list li.pagination-last a").first();
  const href = lastLink.attr("href");
  if (!href) return 1;
  const m = href.match(/\/(\d+)\/?$/);
  if (m) return Math.max(1, parseInt(m[1]!, 10));
  return 1;
}

function extractVideoLinksFromListing(html: string): string[] {
  const $ = cheerio.load(html);
  const urls: string[] = [];
  $("a.tumbpu").each((_, el) => {
    const thumb = $(el).find("span.thumb");
    if (thumb.hasClass("private")) return;
    const href = $(el).attr("href");
    if (!href) return;
    if (!href.includes("/videos/")) return;
    urls.push(toAbsoluteUrl(href));
  });
  return urls;
}

function parseCategories(html: string): string[] {
  const $ = cheerio.load(html);
  const cats: string[] = [];
  $("ul.description li").each((_, li) => {
    const span = $(li).find("span").first();
    const label = span.text().trim().toLowerCase();
    if (!label.startsWith("categories")) return;
    $(li)
      .find("a")
      .each((__, a) => {
        const t = $(a).text().trim();
        if (t) cats.push(t);
      });
  });
  return cats;
}

function parseVideoTitle(html: string): string | undefined {
  const $ = cheerio.load(html);
  const h1 = $("div.headline h1").first().text().trim();
  if (h1) return h1;
  const title = $("title").first().text().replace(/\s*-\s*ThisVid\.com\s*$/i, "").trim();
  return title || undefined;
}

function extractMp4Url(html: string): string | undefined {
  const m = html.match(VIDEO_URL_REGEX);
  return m?.[1];
}

function extractLicenseCode(html: string): string | undefined {
  const m = html.match(/license_code:\s*['"]([0-9$]{16})['"]/);
  return m?.[1];
}

/** KT Player flashvars often include rnd used on get_file URLs in the browser. */
function extractFlashvarsRnd(html: string): string | undefined {
  const m = html.match(/\brnd:\s*['"](\d+)['"]/);
  return m?.[1];
}

/**
 * KVS player URL descrambling (ported from yt-dlp _kvs_get_real_url).
 * The hash in the get_file URL is scrambled; license_code is the key.
 */
function kvsGetLicenseToken(licenseCode: string): number[] {
  const code = licenseCode.replaceAll("$", "");
  const licenseValues = [...code].map(Number);

  let modlicense = code.replaceAll("0", "1");
  const center = Math.floor(modlicense.length / 2);
  const fronthalf = parseInt(modlicense.slice(0, center + 1), 10);
  const backhalf = parseInt(modlicense.slice(center), 10);
  modlicense = String(4 * Math.abs(fronthalf - backhalf)).slice(0, center + 1);

  const result: number[] = [];
  for (let index = 0; index < modlicense.length; index++) {
    const current = parseInt(modlicense[index]!, 10);
    for (let offset = 0; offset < 4; offset++) {
      result.push((licenseValues[index + offset]! + current) % 10);
    }
  }
  return result;
}

function kvsDescrambleUrl(videoUrl: string, licenseCode: string): string {
  if (!videoUrl.startsWith("function/0/")) {
    return videoUrl;
  }

  const stripped = videoUrl.slice("function/0/".length);
  const url = new URL(stripped);
  const pathParts = url.pathname.split("/");

  const HASH_LENGTH = 32;
  const hashPart = pathParts[3]!.slice(0, HASH_LENGTH);
  const remainder = pathParts[3]!.slice(HASH_LENGTH);

  const licenseToken = kvsGetLicenseToken(licenseCode);
  const indices = Array.from({ length: HASH_LENGTH }, (_, i) => i);

  let accum = 0;
  for (let src = HASH_LENGTH - 1; src >= 0; src--) {
    accum += licenseToken[src]!;
    const dest = (src + accum) % HASH_LENGTH;
    [indices[src], indices[dest]] = [indices[dest]!, indices[src]!];
  }

  pathParts[3] = indices.map((i) => hashPart[i]).join("") + remainder;
  url.pathname = pathParts.join("/");
  return url.href;
}

/** Append flashvars rnd query param when missing. */
function finalizeVideoDownloadUrl(rawUrl: string, rnd?: string): string {
  try {
    const u = new URL(rawUrl.trim());
    if (rnd && !u.searchParams.has("rnd")) {
      u.searchParams.set("rnd", rnd);
    }
    return u.href;
  } catch {
    return rawUrl.trim();
  }
}

function isThisVidHostname(hostname: string): boolean {
  return hostname === "thisvid.com" || hostname.endsWith(".thisvid.com");
}

/** Approximate Chrome Sec-Fetch-Site for media redirects (thisvid ↔ jupiter ↔ CDN). */
function secFetchSite(refererHref: string, targetHref: string): string {
  try {
    const r = new URL(refererHref);
    const t = new URL(targetHref);
    if (r.origin === t.origin) return "same-origin";
    if (isThisVidHostname(r.hostname) && isThisVidHostname(t.hostname)) {
      return "same-site";
    }
    return "cross-site";
  } catch {
    return "cross-site";
  }
}

function buildMediaFetchHeaders(targetUrl: string, refererUrl: string): Record<string, string> {
  const h: Record<string, string> = {
    "User-Agent": USER_AGENT,
    Referer: refererUrl,
    Accept: "*/*",
    "Accept-Language": "en-US,en;q=0.9",
    "Accept-Encoding": "gzip, deflate, br, zstd",
    "Sec-Ch-Ua":
      '"Chromium";v="122", "Not(A:Brand";v="24", "Google Chrome";v="122"',
    "Sec-Ch-Ua-Mobile": "?0",
    "Sec-Ch-Ua-Platform": '"macOS"',
    "Sec-Fetch-Dest": "video",
    "Sec-Fetch-Mode": "no-cors",
    "Sec-Fetch-Site": secFetchSite(refererUrl, targetUrl),
  };

  try {
    const t = new URL(targetUrl);
    if (isThisVidHostname(t.hostname)) {
      h.Origin = "https://thisvid.com";
    }
  } catch {
    /* skip */
  }

  Object.assign(h, cookieHeaders());
  return h;
}

/**
 * Follow redirects (thisvid → jupiter → ahcdn) like the browser. Uses redirect: follow
 * (verified equivalent to manual hop-by-hop for these hosts).
 */
async function fetchVideoResponseFollowingRedirects(
  initialUrl: string,
  watchPageReferer: string,
  rnd?: string,
): Promise<Response> {
  const startUrl = finalizeVideoDownloadUrl(initialUrl, rnd);

  const res = await fetch(startUrl, {
    redirect: "follow",
    headers: buildMediaFetchHeaders(startUrl, watchPageReferer),
  });

  if (!res.ok) {
    const snippet = await res.text().catch(() => "");
    const hint404 =
      res.status === 404
        ? " (embed URL returns 404 for everyone — file removed or token expired; not a redirect bug.)"
        : "";
    throw new Error(
      `HTTP ${res.status} ${res.statusText} for ${res.url}${hint404}${snippet ? ` — ${snippet.slice(0, 200)}` : ""}`,
    );
  }

  return res;
}

function sanitizeFilename(title: string): string {
  const cleaned = title
    .replace(/[<>:"/\\|?*\x00-\x1f]/g, "")
    .replace(/\s+/g, " ")
    .trim()
    .slice(0, 180);
  return cleaned.length ? cleaned : "video";
}

function parseArgs(argv: string[]): {
  listingUrl: string;
  categoryFilter?: string;
  cookie?: string;
  maxStorageGiB?: number;
} {
  const args = argv.slice(2);
  let categoryFilter: string | undefined;
  let cookie: string | undefined;
  let maxStorageGiB: number | undefined;
  const positional: string[] = [];
  for (let i = 0; i < args.length; i++) {
    const a = args[i];
    if (a === "--category" || a === "-c") {
      categoryFilter = args[++i];
      continue;
    }
    if (a === "--cookie") {
      cookie = args[++i];
      continue;
    }
    if (a === "--max-gb" || a === "--max-storage-gb") {
      const raw = args[++i];
      const n = raw === undefined ? NaN : Number(raw);
      if (!Number.isFinite(n) || n <= 0) {
        console.error("--max-gb expects a positive number (gibibytes), e.g. --max-gb 25");
        process.exit(1);
      }
      maxStorageGiB = n;
      continue;
    }
    if (!a.startsWith("-")) positional.push(a);
  }
  const listingUrl = positional[0];
  if (!listingUrl) {
    console.error(
      "Usage: npx tsx download.ts <listing-url> [--category <substring>] [--cookie \"name=value; ...\"] [--max-gb <GiB>]",
    );
    console.error(
      'Example: npx tsx download.ts "https://thisvid.com/members/3129565/favourite_videos/1/" --category scat',
    );
    console.error(
      "Cookie (recommended): export THISVID_COOKIE='session_id=…; kt_ips=…' or pass --cookie \"…\"",
    );
    console.error(
      "Storage cap: --max-gb 50  (skip new downloads when ./videos would exceed this total size)",
    );
    process.exit(1);
  }
  return { listingUrl, categoryFilter, cookie, maxStorageGiB };
}

async function streamDownload(
  filePath: string,
  videoUrl: string,
  watchPageUrl: string,
  rnd?: string,
  progress?: StreamDownloadProgress,
  storageLimit?: StorageLimiter,
): Promise<void> {
  const multiBar = progress?.multiBar;
  const progressLabel = progress?.progressLabel;

  let lastErr: unknown;
  for (let attempt = 0; attempt < MAX_RETRIES; attempt++) {
    let bar: CliBar | undefined;
    let reservedKnownBytes = 0;
    try {
      const res = await fetchVideoResponseFollowingRedirects(
        videoUrl,
        watchPageUrl,
        rnd,
      );
      if (!res.body) {
        throw new Error(`No response body after redirects for ${videoUrl}`);
      }

      let totalBytes: number | undefined;
      const rawLen = res.headers.get("content-length");
      if (rawLen !== null) {
        const parsed = Number.parseInt(rawLen, 10);
        if (Number.isFinite(parsed) && parsed > 0) totalBytes = parsed;
      }

      if (storageLimit) {
        if (totalBytes !== undefined) {
          await storageTryReserveKnownBytes(storageLimit, totalBytes);
          reservedKnownBytes = totalBytes;
        } else {
          await storageEnsureHeadroomForUnknownDownload(storageLimit);
        }
      }

      if (multiBar !== undefined && progressLabel !== undefined) {
        bar = multiBar.create(
          totalBytes ?? 1,
          0,
          {
            title: truncateForProgressTitle(progressLabel, 42),
            xfer: xferCaption(0, totalBytes),
          },
          totalBytes !== undefined
            ? {
                format:
                  "| {title} | {bar} | {percentage}% | {eta_formatted} | {xfer}",
                stopOnComplete: false,
              }
            : {
                stopOnComplete: false,
                barsize: 16,
                format: (_, params: { value: number }, payload) => {
                  const title =
                    typeof payload.title === "string"
                      ? payload.title
                      : "download";
                  return `| ${title} | [--${spinnerFrame()}--] | ${xferCaption(params.value)}`;
                },
              },
        );
      }

      await mkdir(path.dirname(filePath), { recursive: true });
      const nodeBody = Readable.fromWeb(
        res.body as import("stream/web").ReadableStream,
      );
      let received = 0;
      const needMidCheck =
        storageLimit !== undefined && totalBytes === undefined;
      let sinceLastDiskCheck = 0;
      const counted = new Transform({
        transform(chunk, _encoding, cb) {
          received += chunk.length;
          bar?.update(received, { xfer: xferCaption(received, totalBytes) });
          const done = (): void => {
            cb(null, chunk);
          };
          if (!needMidCheck) {
            done();
            return;
          }
          sinceLastDiskCheck += chunk.length;
          const firstChunk = received === chunk.length;
          if (
            !firstChunk &&
            sinceLastDiskCheck < UNKNOWN_DOWNLOAD_STORAGE_CHECK_EVERY
          ) {
            done();
            return;
          }
          sinceLastDiskCheck = 0;
          void storageAssertWithinCap(storageLimit!)
            .then(done)
            .catch((err) => cb(err as Error));
        },
      });
      await pipeline(nodeBody, counted, createWriteStream(filePath));
      if (bar !== undefined && totalBytes !== undefined) {
        bar.update(totalBytes, { xfer: xferCaption(totalBytes, totalBytes) });
      }
      return;
    } catch (e) {
      lastErr = e;
      if (e instanceof StorageCapExceededError) {
        await unlink(filePath).catch(() => {});
        break;
      }
      const msg = e instanceof Error ? e.message : String(e);
      const retryable =
        msg.includes("429") ||
        msg.includes("HTTP 5") ||
        msg.includes("fetch failed") ||
        msg.includes("ECONNRESET") ||
        msg.includes("ETIMEDOUT");
      if (!retryable || attempt === MAX_RETRIES - 1) break;
      await sleep(INITIAL_BACKOFF_MS * 2 ** attempt);
    } finally {
      disposeDownloadBar(multiBar, bar);
      if (reservedKnownBytes > 0 && storageLimit) {
        await storageReleaseKnownBytes(storageLimit, reservedKnownBytes);
        reservedKnownBytes = 0;
      }
    }
  }
  throw lastErr instanceof Error
    ? lastErr
    : new Error(`download failed after ${MAX_RETRIES} tries: ${videoUrl}`);
}

async function main(): Promise<void> {
  const {
    listingUrl: listingUrlRaw,
    categoryFilter,
    cookie: cookieCli,
    maxStorageGiB,
  } = parseArgs(process.argv);


  const cookie = "wpcc=dismiss; PHPSESSID=a0ddaff917eb20b78585c39bb816776d; kt_tcookie=1; _ym_uid=177408031811638070; _ym_d=1774080318; _ga=GA1.1.1790585976.1774440628; settings=%22.Video_Control%2Cnull%2Cvideo%2Cnull%2Cnull%7Bfilter%3A%20contrast(100%25)brightness(100%25)saturate(100%25)sepia(0%25)%20url(%23Sharpen0)%20url(%23MIRROR0)%20url(%23Video_Control_Gamma)%20url(%23my_chanel)%20url(%23unsharpy)%20!important%3Btransform%3Ascalex(1)%3Btransition%3A%200.5s%3B%7D%22; _ga_1J81RZNFH0=deleted; __nuvt=5c22d3f15bdad424d8762e87d7a114f3; __suvt=97839f403ce1409c184b632bfb04a02f; kt_member=d59683426d43b27608caefad38b1577f; kt_ips=77.248.142.189; kt_tcookie=1; kt_is_visited=1; _ym_isad=1; _ym_visorc=b; kt_qparams=dir%3Deat-fist-pigs; kt_vast_642926=38f1bb66865f7c273fd2dc302d9f28d1; _ga_1J81RZNFH0=GS2.1.s1778937860$o109$g1$t1778940858$j40$l0$h0";

  sessionCookieHeader =
    cookie || process.env.THISVID_COOKIE?.trim() || undefined;
  if (!sessionCookieHeader) {
    console.warn(
      "No THISVID_COOKIE / --cookie (only needed if HTML requests return login or empty lists).",
    );
  }

  let listingParsed: URL;
  try {
    listingParsed = new URL(listingUrlRaw);
  } catch {
    console.error("Invalid URL:", listingUrlRaw);
    process.exit(1);
  }

  console.log("Listing:", listingParsed.href);
  if (categoryFilter) {
    console.log("Category filter (substring, case-insensitive):", categoryFilter);
  }

  const firstPageHtml = await fetchText(listingParsed.href);
  const lastPage = parseLastPage(firstPageHtml);
  console.log(`Pages to fetch: 1–${lastPage}`);

  const fetchLimit = pLimit(FETCH_CONCURRENCY);
  const pagePromises = Array.from({ length: lastPage }, (_, i) =>
    fetchLimit(() =>
      i === 0
        ? Promise.resolve(firstPageHtml)
        : fetchText(listingUrlForPage(listingParsed, i + 1)),
    ),
  );
  const pagesHtml = await Promise.all(pagePromises);

  const seen = new Set<string>();
  const allVideoUrls: string[] = [];
  for (const html of pagesHtml) {
    for (const u of extractVideoLinksFromListing(html)) {
      if (seen.has(u)) continue;
      seen.add(u);
      allVideoUrls.push(u);
    }
  }
  console.log(`Unique public video links: ${allVideoUrls.length}`);

  type Job =
    | { url: string; skip: true; reason: string }
    | {
        url: string;
        skip: false;
        mp4Url: string;
        title: string;
        /** URL path basename — stable unique filename stem */
        slug: string;
        /** KT Player rnd for get_file query string */
        rnd?: string;
      };

  const fetchDetailLimit = pLimit(FETCH_CONCURRENCY);
  const jobs = await Promise.all(
    allVideoUrls.map((url) =>
      fetchDetailLimit(async (): Promise<Job> => {
        try {
          const html = await fetchText(url);
          const cats = parseCategories(html);
          const catsJoined = cats.join(", ");

          if (categoryFilter) {
            const needle = categoryFilter.toLowerCase();
            const match = cats.some((c) =>
              c.toLowerCase().includes(needle),
            );
            if (!match) {
              return {
                url,
                skip: true,
                reason: `category mismatch (${catsJoined || "none"})`,
              };
            }
          }

          const rawMp4Url = extractMp4Url(html);
          if (!rawMp4Url) {
            return { url, skip: true, reason: "no MP4 URL in page (private/embed only?)" };
          }

          const licenseCode = extractLicenseCode(html);
          const mp4Url = licenseCode
            ? kvsDescrambleUrl("function/0/" + rawMp4Url, licenseCode)
            : rawMp4Url;

          const rnd = extractFlashvarsRnd(html);

          const slug =
            path.basename(new URL(url).pathname).replace(/\/$/, "") || "video";
          const title = parseVideoTitle(html) ?? slug;

          return { url, skip: false, mp4Url, title, slug, rnd };
        } catch (e) {
          const msg = e instanceof Error ? e.message : String(e);
          return { url, skip: true, reason: msg };
        }
      }),
    ),
  );

  const toDownload = jobs.filter((j): j is Extract<Job, { skip: false }> => !j.skip);
  const skipped = jobs.filter((j) => j.skip);

  console.log(`Will download: ${toDownload.length}`);
  console.log(`Skipped: ${skipped.length}`);
  for (const s of skipped.slice(0, 20)) {
    console.log(`  skip ${s.url} — ${s.reason}`);
  }
  if (skipped.length > 20) {
    console.log(`  … and ${skipped.length - 20} more skipped`);
  }

  let storageLimiter: StorageLimiter | undefined;
  if (maxStorageGiB !== undefined) {
    const maxBytes = maxStorageGiB * 1024 ** 3;
    const usedNow = await directoryByteSize(OUTPUT_DIR);
    console.log(
      `Storage cap: ${maxStorageGiB} GiB (${formatTransferredBytes(maxBytes)}); ./videos now ${formatTransferredBytes(usedNow)}`,
    );
    if (usedNow >= maxBytes) {
      console.warn(
        "Videos folder is already at or over the cap; new downloads will not start.",
      );
    }
    storageLimiter = {
      maxBytes,
      dirPath: OUTPUT_DIR,
      mutex: new AsyncMutex(),
      reserved: 0,
    };
  }

  // Sliding-window concurrency: when any download ends, the next job starts (not "wait for all 5").
  const dlLimit = pLimit(DOWNLOAD_CONCURRENCY);
  let ok = 0;
  let fail = 0;
  let skippedStorage = 0;

  const dlMultibar: CliMultiBar | undefined =
    toDownload.length > 0
      ? new cliPkg.MultiBar(
          {
            clearOnComplete: false,
            hideCursor: true,
            autopadding: true,
            fps: 5,
            stream: process.stderr,
            gracefulExit: true,
            forceRedraw: true,
            stopOnComplete: false,
            format:
              "| {title} | {bar} | {percentage}% | {eta_formatted} | {xfer}",
          },
          cliPkg.Presets.shades_classic,
        )
      : undefined;

  await Promise.all(
    toDownload.map((job, idx) =>
      dlLimit(async () => {
        const safeName = `${sanitizeFilename(job.slug)}.mp4`;
        const filePath = path.join(OUTPUT_DIR, safeName);

        try {
          const { stat } = await import("node:fs/promises");
          try {
            await stat(filePath);
            dlMultibar?.log(
              `[${idx + 1}/${toDownload.length}] exists, skip: ${safeName}\n`,
            );
            ok++;
            return;
          } catch {
            /* not exists */
          }

          await streamDownload(
            filePath,
            job.mp4Url,
            job.url,
            job.rnd,
            {
              multiBar: dlMultibar,
              progressLabel: safeName,
            },
            storageLimiter,
          );
          ok++;
        } catch (e) {
          if (e instanceof StorageCapExceededError) {
            skippedStorage++;
            dlMultibar?.log(
              `SKIP (storage cap): ${safeName} — ${job.url}\n`,
            );
            return;
          }
          fail++;
          const msg = e instanceof Error ? e.message : String(e);
          dlMultibar?.log(`FAIL ${job.url}: ${msg}\n`);
        }
      }),
    ),
  );

  dlMultibar?.stop();
  let summary = `Done. Downloaded OK: ${ok}, failed: ${fail}`;
  if (skippedStorage > 0) {
    summary += `, skipped (storage cap): ${skippedStorage}`;
  }
  console.log(summary);
}

main().catch((e) => {
  console.error(e);
  process.exit(1);
});
