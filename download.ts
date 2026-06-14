/**
 * ThisVid bulk downloader: scrape listing pages, extract MP4 URLs from HTML,
 * optionally filter by category substring, stream downloads to ./videos/<member-id>/.
 */

import * as cheerio from "cheerio";
import dotenv from "dotenv";
import { createWriteStream } from "node:fs";
import { appendFile, mkdir, readFile, unlink } from "node:fs/promises";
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

const VIDEOS_ROOT = path.join(process.cwd(), "videos");
const SLUG_INDEX_FILE = ".downloaded-slugs.txt";

/** Listings for these member IDs save directly under ./videos/ (no subfolder). */
const FLAT_OUTPUT_MEMBER_IDS = new Set(["3129565"]);

/** Member id from URLs like /members/6639837/favourite_videos/1/ */
function extractMemberId(href: string): string | undefined {
  const m = href.match(/\/members\/(\d+)(?:\/|$)/i);
  return m?.[1];
}

function outputDirForListing(listingUrl: URL): string {
  const memberId = extractMemberId(listingUrl.href);
  if (!memberId || FLAT_OUTPUT_MEMBER_IDS.has(memberId)) return VIDEOS_ROOT;
  return path.join(VIDEOS_ROOT, memberId);
}

/** Matches watch-page URLs in plain text (chat exports, one URL per line, etc.). */
const THISVID_VIDEO_URL_RE =
  /https?:\/\/(?:www\.)?thisvid\.com\/videos\/[a-z0-9_-]+\/?/gi;

function extractThisVidVideoUrls(text: string): string[] {
  const seen = new Set<string>();
  const urls: string[] = [];
  for (const m of text.matchAll(THISVID_VIDEO_URL_RE)) {
    try {
      const normalized = new URL(m[0]).href;
      if (seen.has(normalized)) continue;
      seen.add(normalized);
      urls.push(normalized);
    } catch {
      /* skip malformed */
    }
  }
  return urls;
}

async function readVideoUrlsFromFile(filePath: string): Promise<string[]> {
  const abs = path.isAbsolute(filePath)
    ? filePath
    : path.join(process.cwd(), filePath);
  let text: string;
  try {
    text = await readFile(abs, "utf8");
  } catch (e) {
    const msg = e instanceof Error ? e.message : String(e);
    console.error(`Cannot read URLs file ${abs}: ${msg}`);
    process.exit(1);
  }
  const urls = extractThisVidVideoUrls(text);
  if (urls.length === 0) {
    console.error(`No thisvid.com/videos/… URLs found in ${abs}`);
    process.exit(1);
  }
  return urls;
}

function resolveOutputDir(opts: {
  outputSubdir?: string;
  listingUrl?: URL;
}): string {
  if (opts.outputSubdir) {
    if (path.isAbsolute(opts.outputSubdir)) return opts.outputSubdir;
    return path.join(VIDEOS_ROOT, opts.outputSubdir.replace(/^\/+/, ""));
  }
  if (opts.listingUrl) return outputDirForListing(opts.listingUrl);
  return VIDEOS_ROOT;
}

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

/** Periodic status updates for long-running parallel phases. */
class PhaseProgress {
  private completed = 0;
  private lastLogAt = 0;
  private readonly startedAt = Date.now();

  constructor(
    private readonly label: string,
    private readonly total: number,
    private readonly logEveryMs = 2000,
    private readonly emit: (line: string) => void = (line) => console.log(line),
  ) {}

  tick(extra?: string): void {
    this.completed++;
    const now = Date.now();
    const step = Math.max(1, Math.floor(this.total / 50));
    const shouldLog =
      this.completed === this.total ||
      this.completed === 1 ||
      this.completed % step === 0 ||
      now - this.lastLogAt >= this.logEveryMs;
    if (!shouldLog) return;
    this.lastLogAt = now;
    const pct = this.total
      ? ((this.completed / this.total) * 100).toFixed(1)
      : "100.0";
    const elapsed = ((now - this.startedAt) / 1000).toFixed(0);
    const suffix = extra ? ` — ${extra}` : "";
    this.emit(
      `[${this.label}] ${this.completed}/${this.total} (${pct}%) — ${elapsed}s${suffix}`,
    );
  }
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

/** Optional Cookie header from `--cookie`, `.env`, or THISVID_COOKIE. */
let sessionCookieHeader: string | undefined;

function loadEnvFile(): void {
  const result = dotenv.config({ path: path.join(process.cwd(), ".env") });
  if (result.error && (result.error as NodeJS.ErrnoException).code !== "ENOENT") {
    console.warn("Could not read .env:", result.error.message);
  }
}

function resolveSessionCookie(cliCookie?: string): string | undefined {
  return cliCookie?.trim() || process.env.THISVID_COOKIE?.trim() || undefined;
}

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

function pageNumFromListingHref(href: string): number | undefined {
  const m = href.match(/\/(\d+)\/?$/);
  if (m) return parseInt(m[1]!, 10);
  return undefined;
}

function parseLastPage(html: string): number {
  const $ = cheerio.load(html);
  const list = $("ul.pagination-list").first();
  if (!list.length) return 1;

  // Many-page listings expose a dedicated "last page" link.
  const lastHref = list.find("li.pagination-last a").first().attr("href");
  if (lastHref) {
    const n = pageNumFromListingHref(lastHref);
    if (n !== undefined) return Math.max(1, n);
  }

  // Short listings show every page number inline (no pagination-last).
  let maxPage = 1;
  list.find("a[href]").each((_, el) => {
    const href = $(el).attr("href");
    if (href) {
      const fromHref = pageNumFromListingHref(href);
      if (fromHref !== undefined) maxPage = Math.max(maxPage, fromHref);
    }
    const fromText = parseInt($(el).text().trim(), 10);
    if (!Number.isNaN(fromText)) maxPage = Math.max(maxPage, fromText);
  });
  list.find("li.active span, li.active a").each((_, el) => {
    const n = parseInt($(el).text().trim(), 10);
    if (!Number.isNaN(n)) maxPage = Math.max(maxPage, n);
  });
  return maxPage;
}

function extractVideoLinksFromListing(
  html: string,
  includePrivate: boolean,
  privateOnly = false,
): string[] {
  const $ = cheerio.load(html);
  const urls: string[] = [];
  $("a.tumbpu").each((_, el) => {
    const thumb = $(el).find("span.thumb");
    const isPrivate = thumb.hasClass("private");
    if (privateOnly && !isPrivate) return;
    if (!includePrivate && isPrivate) return;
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

function parseVideoTags(html: string): string[] {
  const $ = cheerio.load(html);
  const tags: string[] = [];
  $("ul.description li").each((_, li) => {
    const span = $(li).find("span").first();
    const label = span.text().trim().toLowerCase();
    if (!label.startsWith("tags")) return;
    $(li)
      .find("a")
      .each((__, a) => {
        const t = $(a).text().trim();
        if (t) tags.push(t);
      });
  });
  return tags;
}

function parseVideoTitle(html: string): string | undefined {
  const $ = cheerio.load(html);
  const h1 = $("h1").first().text().trim();
  if (h1) return h1;
  const headline = $("div.headline h1").first().text().trim();
  if (headline) return headline;
  const title = $("title").first().text().replace(/\s*-\s*ThisVid\.com\s*$/i, "").trim();
  return title || undefined;
}

function parseVideoAuthor(html: string): {
  authorName?: string;
  authorId?: string;
} {
  const $ = cheerio.load(html);
  const authorLink = $("a.author").first();
  if (!authorLink.length) return {};
  const authorName = authorLink.text().trim() || undefined;
  const href = authorLink.attr("href") ?? "";
  const authorId = extractMemberId(href);
  return { authorName, authorId };
}

function parseVideoPageMeta(
  html: string,
  pageUrl: string,
): Pick<DownloadJob, "url" | "title" | "slug" | "authorName" | "authorId" | "tags"> {
  const slug =
    path.basename(new URL(pageUrl).pathname).replace(/\/$/, "") || "video";
  const title = parseVideoTitle(html) ?? slug;
  const { authorName, authorId } = parseVideoAuthor(html);
  const tags = parseVideoTags(html);
  return { url: pageUrl, title, slug, authorName, authorId, tags };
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
    .slice(0, 200);
  return cleaned.length ? cleaned : "video";
}

/** `Title - Author (memberId) [tag1, tag2].mp4` from watch-page metadata. */
function buildVideoFilename(job: Pick<
  DownloadJob,
  "title" | "slug" | "authorName" | "authorId" | "tags"
>): string {
  let label = job.title || job.slug;
  if (job.authorName) {
    label = `${label} - ${job.authorName}`;
  }
  if (job.authorId) {
    label = `${label} (${job.authorId})`;
  }
  if (job.tags?.length) {
    label = `${label} [${job.tags.join(", ")}]`;
  }
  return `${sanitizeFilename(label)}.mp4`;
}

/** Tracks video slugs / filenames already present anywhere under ./videos. */
class GlobalVideoRegistry {
  private readonly slugs = new Set<string>();
  private readonly filenames = new Set<string>();

  static async load(): Promise<GlobalVideoRegistry> {
    const registry = new GlobalVideoRegistry();
    await registry.scanVideosTree();
    return registry;
  }

  get slugCount(): number {
    return this.slugs.size;
  }

  get filenameCount(): number {
    return this.filenames.size;
  }

  isAlreadyDownloaded(slug: string, filename: string): boolean {
    return this.slugs.has(slug) || this.filenames.has(filename);
  }

  async register(slug: string, filename: string): Promise<void> {
    if (!this.slugs.has(slug)) {
      this.slugs.add(slug);
      await mkdir(VIDEOS_ROOT, { recursive: true });
      await appendFile(
        path.join(VIDEOS_ROOT, SLUG_INDEX_FILE),
        `${slug}\n`,
        "utf8",
      );
    }
    this.filenames.add(filename);
  }

  private async scanVideosTree(): Promise<void> {
    const indexPath = path.join(VIDEOS_ROOT, SLUG_INDEX_FILE);
    try {
      const text = await readFile(indexPath, "utf8");
      for (const line of text.split("\n")) {
        const slug = line.trim();
        if (slug) this.slugs.add(slug);
      }
    } catch {
      /* no index yet */
    }

    const { readdir, stat } = await import("node:fs/promises");
    const walk = async (dir: string): Promise<void> => {
      let entries;
      try {
        entries = await readdir(dir, { withFileTypes: true });
      } catch {
        return;
      }
      for (const entry of entries) {
        const full = path.join(dir, entry.name);
        if (entry.isDirectory()) {
          await walk(full);
        } else if (entry.isFile() && entry.name.toLowerCase().endsWith(".mp4")) {
          this.filenames.add(entry.name);
          const base = entry.name.slice(0, -4);
          if (!base.includes(" - ") && /^[a-z0-9_-]+$/i.test(base)) {
            this.slugs.add(base);
          }
        }
      }
    };
    await walk(VIDEOS_ROOT);
  }
}

type DownloadJob = {
  url: string;
  mp4Url: string;
  title: string;
  slug: string;
  authorName?: string;
  authorId?: string;
  tags: string[];
  rnd?: string;
};

function parseArgs(argv: string[]): {
  listingUrl?: string;
  testVideoUrl?: string;
  testPrivateListing: boolean;
  categoryFilter?: string;
  cookie?: string;
  includePrivate: boolean;
  maxStorageGiB?: number;
  maxPages?: number;
  urlsFile?: string;
  outputSubdir?: string;
  uniqueGlobally: boolean;
} {
  const args = argv.slice(2);
  let categoryFilter: string | undefined;
  let cookie: string | undefined;
  let includePrivate = false;
  let testVideoUrl: string | undefined;
  let testPrivateListing = false;
  let maxStorageGiB: number | undefined;
  let maxPages: number | undefined;
  let urlsFile: string | undefined;
  let outputSubdir: string | undefined;
  let uniqueGlobally = false;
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
    if (a === "--include-private") {
      includePrivate = true;
      continue;
    }
    if (a === "--test") {
      testVideoUrl = args[++i];
      if (!testVideoUrl) {
        console.error("--test requires a video page URL");
        process.exit(1);
      }
      continue;
    }
    if (a === "--test-private") {
      testPrivateListing = true;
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
    if (a === "--max-pages" || a === "--pages") {
      const raw = args[++i];
      const n = raw === undefined ? NaN : Number.parseInt(raw, 10);
      if (!Number.isFinite(n) || n < 1) {
        console.error("--max-pages expects a positive integer, e.g. --max-pages 3");
        process.exit(1);
      }
      maxPages = n;
      continue;
    }
    if (a === "--urls-file" || a === "-f") {
      urlsFile = args[++i];
      if (!urlsFile) {
        console.error("--urls-file requires a path to a text file");
        process.exit(1);
      }
      continue;
    }
    if (a === "--output-dir" || a === "-o" || a === "--folder") {
      outputSubdir = args[++i];
      if (!outputSubdir) {
        console.error(
          "--output-dir / --folder requires a folder name, e.g. --folder lalala",
        );
        process.exit(1);
      }
      continue;
    }
    if (a === "--unique" || a === "-u") {
      uniqueGlobally = true;
      continue;
    }
    if (!a.startsWith("-")) positional.push(a);
  }
  const listingUrl = positional[0];
  const isTest = !!testVideoUrl || testPrivateListing;
  const isUrlsFile = !!urlsFile;

  if (!isTest && !isUrlsFile && !listingUrl) {
    console.error(
      "Usage: npx tsx download.ts <listing-url> [options]",
    );
    console.error(
      "   or: npx tsx download.ts --urls-file <file.txt> [--output-dir <name>] [options]",
    );
    console.error(
      'Example: npx tsx download.ts "https://thisvid.com/members/3129565/favourite_videos/1/" --category scat',
    );
    console.error(
      "Cookie: put THISVID_COOKIE=… in .env (see .env.example), export it, or pass --cookie \"…\"",
    );
    console.error(
      "Test cookie (private video): --test <video-page-url>",
    );
    console.error(
      '  or: --test-private "https://thisvid.com/members/…/favourite_videos/1/"',
    );
    console.error(
      "Private listings are included automatically when a cookie is set, or use --include-private (still needs cookie to fetch video pages).",
    );
    console.error(
      "Storage cap: --max-gb 50  (skip new downloads when ./videos would exceed this total size)",
    );
    console.error(
      "Page limit: --max-pages 5  (only scrape listing pages 1–5; default is all pages)",
    );
    console.error(
      "URL list: --urls-file urls.txt  (plain text; extracts https://thisvid.com/videos/… links)",
    );
    console.error(
      "Output folder: --folder lalala  or  --output-dir lalala  → ./videos/lalala/",
    );
    console.error(
      "Unique: --unique / -u  skip if video slug or filename exists anywhere under ./videos/",
    );
    process.exit(1);
  }

  if (isUrlsFile && listingUrl) {
    console.error("Use either a listing URL or --urls-file, not both.");
    process.exit(1);
  }

  if (testPrivateListing && !testVideoUrl && !listingUrl) {
    console.error(
      '--test-private needs a listing URL, e.g. --test-private "https://thisvid.com/members/…/favourite_videos/1/"',
    );
    process.exit(1);
  }

  return {
    listingUrl,
    testVideoUrl,
    testPrivateListing,
    categoryFilter,
    cookie,
    includePrivate,
    maxStorageGiB,
    maxPages,
    urlsFile,
    outputSubdir,
    uniqueGlobally,
  };
}

async function resolveVideoFromWatchPage(watchPageUrl: string): Promise<DownloadJob> {
  const html = await fetchText(watchPageUrl);
  const cats = parseCategories(html).join(", ");

  if (/sign\s*in|log\s*in/i.test(html) && !extractMp4Url(html)) {
    throw new Error(
      "Page looks like a login wall — check THISVID_COOKIE in .env (expired or incomplete?)",
    );
  }

  const rawMp4Url = extractMp4Url(html);
  if (!rawMp4Url) {
    throw new Error(
      "No MP4 URL in page HTML (private/embed-only, or cookie lacks access).",
    );
  }

  const licenseCode = extractLicenseCode(html);
  const mp4Url = licenseCode
    ? kvsDescrambleUrl("function/0/" + rawMp4Url, licenseCode)
    : rawMp4Url;
  const rnd = extractFlashvarsRnd(html);
  const meta = parseVideoPageMeta(html, watchPageUrl);

  console.log(`  Title: ${meta.title ?? "(unknown)"}`);
  if (cats) console.log(`  Categories: ${cats}`);
  if (meta.tags.length) console.log(`  Tags: ${meta.tags.join(", ")}`);
  if (meta.authorName) {
    console.log(
      `  Author: ${meta.authorName}${meta.authorId ? ` (${meta.authorId})` : ""}`,
    );
  }
  console.log(`  Slug: ${meta.slug}`);
  console.log(`  Filename: ${buildVideoFilename(meta)}`);
  console.log(`  MP4 source: ${rawMp4Url.slice(0, 80)}…`);

  return { ...meta, mp4Url, rnd };
}

async function runCookieTest(
  watchPageUrl: string,
  outputDir: string,
): Promise<void> {
  console.log("Cookie test — single video download");
  console.log("Watch page:", watchPageUrl);
  console.log("Output:", outputDir);
  console.log(`Cookie: set (${sessionCookieHeader!.length} chars from .env / --cookie)`);

  console.log("\n1/3 Fetching watch page…");
  const job = await resolveVideoFromWatchPage(watchPageUrl);

  await mkdir(outputDir, { recursive: true });
  const fileName = `_cookie-test-${buildVideoFilename(job)}`;
  const filePath = path.join(outputDir, fileName);

  console.log("\n2/3 Downloading file…");
  console.log(`  → ${filePath}`);
  await streamDownload(filePath, job.mp4Url, job.url, job.rnd, {
    progressLabel: fileName,
  });

  const { stat } = await import("node:fs/promises");
  const size = (await stat(filePath)).size;
  console.log("\n3/3 OK — cookie works for this video.");
  console.log(`  Saved ${formatTransferredBytes(size)} to ${filePath}`);
  console.log("You can delete the test file and run the full listing download.");
}

type ScanJob =
  | { url: string; skip: true; reason: string }
  | ({ url: string; skip: false } & DownloadJob);

async function scanVideoPage(
  url: string,
  categoryFilter?: string,
): Promise<ScanJob> {
  try {
    const html = await fetchText(url);
    const cats = parseCategories(html);
    const catsJoined = cats.join(", ");

    if (categoryFilter) {
      const needle = categoryFilter.toLowerCase();
      const match = cats.some((c) => c.toLowerCase().includes(needle));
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
      return {
        url,
        skip: true,
        reason: "no MP4 URL in page (private/embed only?)",
      };
    }

    const licenseCode = extractLicenseCode(html);
    const mp4Url = licenseCode
      ? kvsDescrambleUrl("function/0/" + rawMp4Url, licenseCode)
      : rawMp4Url;
    const rnd = extractFlashvarsRnd(html);
    const meta = parseVideoPageMeta(html, url);

    return { ...meta, skip: false as const, mp4Url, rnd };
  } catch (e) {
    const msg = e instanceof Error ? e.message : String(e);
    return { url, skip: true, reason: msg };
  }
}

function createDownloadProgressBar(
  multiBar: CliMultiBar,
  progressLabel: string,
  totalBytes?: number,
): CliBar {
  return multiBar.create(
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
              typeof payload.title === "string" ? payload.title : "download";
            return `| ${title} | [--${spinnerFrame()}--] | ${xferCaption(params.value)}`;
          },
        },
  );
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

  let bar: CliBar | undefined;
  let barTotalBytes: number | undefined;

  let lastErr: unknown;
  for (let attempt = 0; attempt < MAX_RETRIES; attempt++) {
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
        if (bar === undefined) {
          bar = createDownloadProgressBar(multiBar, progressLabel, totalBytes);
          barTotalBytes = totalBytes;
        } else if (totalBytes !== undefined && barTotalBytes !== totalBytes) {
          bar.setTotal(totalBytes);
          barTotalBytes = totalBytes;
        }
        if (attempt > 0) {
          bar.update(0, { xfer: xferCaption(0, barTotalBytes) });
        }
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
      disposeDownloadBar(multiBar, bar);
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
      await unlink(filePath).catch(() => {});
      await sleep(INITIAL_BACKOFF_MS * 2 ** attempt);
    } finally {
      if (reservedKnownBytes > 0 && storageLimit) {
        await storageReleaseKnownBytes(storageLimit, reservedKnownBytes);
      }
    }
  }
  disposeDownloadBar(multiBar, bar);
  throw lastErr instanceof Error
    ? lastErr
    : new Error(`download failed after ${MAX_RETRIES} tries: ${videoUrl}`);
}

async function runDownloadPipeline(params: {
  allVideoUrls: string[];
  outputDir: string;
  categoryFilter?: string;
  maxStorageGiB?: number;
  sourceDescription: string;
  uniqueGlobally?: boolean;
}): Promise<void> {
  const {
    allVideoUrls,
    outputDir,
    categoryFilter,
    maxStorageGiB,
    sourceDescription,
    uniqueGlobally = false,
  } = params;

  const registry = uniqueGlobally
    ? await GlobalVideoRegistry.load()
    : undefined;
  if (registry) {
    console.log(
      `Unique mode (-u): ${registry.slugCount} slug(s), ${registry.filenameCount} filename(s) indexed under ${VIDEOS_ROOT}`,
    );
  }

  if (categoryFilter) {
    console.log(
      `Category filter "${categoryFilter}" — only matching videos are downloaded (not all ${allVideoUrls.length} URLs).`,
    );
  }

  await mkdir(outputDir, { recursive: true });

  const scanTotal = allVideoUrls.length;
  console.log(
    `Pipeline: scan ${scanTotal} pages (${FETCH_CONCURRENCY} concurrent) + download matches as found (${DOWNLOAD_CONCURRENCY} concurrent) → ${outputDir}`,
  );

  let storageLimiter: StorageLimiter | undefined;
  if (maxStorageGiB !== undefined) {
    const maxBytes = maxStorageGiB * 1024 ** 3;
    const usedNow = await directoryByteSize(outputDir);
    console.log(
      `Storage cap: ${maxStorageGiB} GiB (${formatTransferredBytes(maxBytes)}); output folder now ${formatTransferredBytes(usedNow)}`,
    );
    if (usedNow >= maxBytes) {
      console.warn(
        "Output folder is already at or over the cap; new downloads will not start.",
      );
    }
    storageLimiter = {
      maxBytes,
      dirPath: outputDir,
      mutex: new AsyncMutex(),
      reserved: 0,
    };
  }

  const scanStats = {
    matched: 0,
    categorySkip: 0,
    noMp4: 0,
    otherSkip: 0,
  };
  const dlStats = {
    queued: 0,
    done: 0,
    ok: 0,
    fail: 0,
    exists: 0,
    storageCap: 0,
    duplicate: 0,
    uniqueSkip: 0,
  };
  const skipped: Array<{ url: string; reason: string }> = [];

  const dlMultibar: CliMultiBar | undefined =
    scanTotal > 0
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

  const logStatus = (line: string): void => {
    if (dlMultibar) dlMultibar.log(`${line}\n`);
    else console.log(line);
  };

  const scanProgress = new PhaseProgress(
    "video scan",
    scanTotal,
    2000,
    logStatus,
  );

  const dlLimit = pLimit(DOWNLOAD_CONCURRENCY);
  const downloadTasks: Promise<void>[] = [];
  const downloadPathsActive = new Set<string>();

  const enqueueDownload = (job: Extract<ScanJob, { skip: false }>): void => {
    const safeName = buildVideoFilename(job);
    const filePath = path.join(outputDir, safeName);

    if (registry?.isAlreadyDownloaded(job.slug, safeName)) {
      dlStats.uniqueSkip++;
      logStatus(`unique skip: ${safeName} (${job.slug})`);
      return;
    }

    if (downloadPathsActive.has(filePath)) {
      dlStats.duplicate++;
      return;
    }
    downloadPathsActive.add(filePath);
    dlStats.queued++;

    downloadTasks.push(
      dlLimit(async () => {
        try {
          const { stat } = await import("node:fs/promises");
          try {
            await stat(filePath);
            dlStats.exists++;
            logStatus(`exists, skip: ${safeName}`);
            await registry?.register(job.slug, safeName);
            return;
          } catch {
            /* not on disk */
          }

          await streamDownload(
            filePath,
            job.mp4Url,
            job.url,
            job.rnd,
            { multiBar: dlMultibar, progressLabel: safeName },
            storageLimiter,
          );
          await registry?.register(job.slug, safeName);
          dlStats.ok++;
        } catch (e) {
          if (e instanceof StorageCapExceededError) {
            dlStats.storageCap++;
            logStatus(`SKIP (storage cap): ${safeName} — ${job.url}`);
            return;
          }
          dlStats.fail++;
          const msg = e instanceof Error ? e.message : String(e);
          logStatus(`FAIL ${job.url}: ${msg}`);
        } finally {
          downloadPathsActive.delete(filePath);
          dlStats.done++;
        }
      }),
    );
  };

  const recordScanSkip = (result: Extract<ScanJob, { skip: true }>): void => {
    skipped.push({ url: result.url, reason: result.reason });
    if (result.reason.startsWith("category mismatch")) {
      scanStats.categorySkip++;
    } else if (result.reason.includes("no MP4 URL")) {
      scanStats.noMp4++;
    } else {
      scanStats.otherSkip++;
    }
  };

  const scanStatusExtra = (): string => {
    const scanPart = categoryFilter
      ? `matched ${scanStats.matched}, category skip ${scanStats.categorySkip}, no MP4 ${scanStats.noMp4}, other skip ${scanStats.otherSkip}`
      : `matched ${scanStats.matched}, no MP4 ${scanStats.noMp4}, other skip ${scanStats.otherSkip}`;
    return `${scanPart} | dl queued ${dlStats.queued}, done ${dlStats.done} (ok ${dlStats.ok})`;
  };

  const fetchDetailLimit = pLimit(FETCH_CONCURRENCY);
  await Promise.all(
    allVideoUrls.map((url) =>
      fetchDetailLimit(async () => {
        const result = await scanVideoPage(url, categoryFilter);
        if (result.skip) {
          recordScanSkip(result);
        } else {
          scanStats.matched++;
          enqueueDownload(result);
        }
        scanProgress.tick(scanStatusExtra());
      }),
    ),
  );

  console.log("\nVideo scan complete; waiting for in-flight downloads…");
  await Promise.all(downloadTasks);
  dlMultibar?.stop();

  console.log("\n--- Summary ---");
  console.log(`${sourceDescription}: ${allVideoUrls.length}`);
  if (categoryFilter) {
    console.log(`Category "${categoryFilter}" matched: ${scanStats.matched}`);
    console.log(`  Category mismatch:      ${scanStats.categorySkip}`);
  } else {
    console.log(`Videos with MP4 URL:      ${scanStats.matched}`);
  }
  console.log(`  No MP4 on page:         ${scanStats.noMp4}`);
  if (scanStats.otherSkip > 0) {
    console.log(`  Other scan errors:      ${scanStats.otherSkip}`);
  }
  console.log("Downloads this run:");
  console.log(`  Newly downloaded:       ${dlStats.ok}`);
  console.log(`  Already had file:       ${dlStats.exists}`);
  console.log(`  Failed:                 ${dlStats.fail}`);
  if (dlStats.duplicate > 0) {
    console.log(`  Duplicate URLs skipped: ${dlStats.duplicate}`);
  }
  if (dlStats.uniqueSkip > 0) {
    console.log(`  Unique skip (elsewhere): ${dlStats.uniqueSkip}`);
  }
  if (dlStats.storageCap > 0) {
    console.log(`  Storage cap skipped:    ${dlStats.storageCap}`);
  }
  const expectedOnDisk = scanStats.matched;
  const accountedFor = dlStats.ok + dlStats.exists + dlStats.fail;
  if (accountedFor < expectedOnDisk) {
    console.log(
      `  (Queued: ${dlStats.queued}; still in flight or not started: ${expectedOnDisk - accountedFor})`,
    );
  }

  for (const s of skipped.slice(0, 20)) {
    console.log(`  skip ${s.url} — ${s.reason}`);
  }
  if (skipped.length > 20) {
    console.log(`  … and ${skipped.length - 20} more skipped (see counts above)`);
  }
}

async function main(): Promise<void> {
  const {
    listingUrl: listingUrlRaw,
    testVideoUrl,
    testPrivateListing,
    categoryFilter,
    cookie: cookieCli,
    includePrivate: includePrivateCli,
    maxStorageGiB,
    maxPages,
    urlsFile,
    outputSubdir,
    uniqueGlobally,
  } = parseArgs(process.argv);

  loadEnvFile();
  sessionCookieHeader = resolveSessionCookie(cookieCli);

  if (testVideoUrl || testPrivateListing) {
    if (!sessionCookieHeader) {
      console.error(
        "Cookie required for --test / --test-private. Set THISVID_COOKIE in .env (see .env.example).",
      );
      process.exit(1);
    }

    let watchUrl = testVideoUrl;
    if (testPrivateListing) {
      const listingHref = listingUrlRaw!;
      console.log("Finding first private video on listing page 1…");
      console.log("Listing:", listingHref);
      const html = await fetchText(listingHref);
      const privateLinks = extractVideoLinksFromListing(html, true, true);
      if (privateLinks.length === 0) {
        console.error(
          "No private videos on page 1 (or cookie cannot see member listing).",
        );
        process.exit(1);
      }
      watchUrl = privateLinks[0]!;
      console.log(`Found ${privateLinks.length} private link(s) on page 1; testing first.`);
    }

    try {
      watchUrl = new URL(watchUrl!).href;
    } catch {
      console.error("Invalid video URL:", watchUrl);
      process.exit(1);
    }

    const testOutputDir = resolveOutputDir({
      outputSubdir,
      listingUrl: listingUrlRaw ? new URL(listingUrlRaw) : undefined,
    });
    await runCookieTest(watchUrl, testOutputDir);
    return;
  }

  if (urlsFile) {
    if (!sessionCookieHeader) {
      console.warn(
        "No cookie set — private videos in the list may fail (set THISVID_COOKIE in .env).",
      );
    }
    const allVideoUrls = await readVideoUrlsFromFile(urlsFile);
    const outputDir = resolveOutputDir({ outputSubdir: outputSubdir ?? "urls" });
    console.log("URLs file:", path.isAbsolute(urlsFile) ? urlsFile : path.join(process.cwd(), urlsFile));
    console.log(`Extracted ${allVideoUrls.length} video URL(s)`);
    console.log("Output directory:", outputDir);
    await runDownloadPipeline({
      allVideoUrls,
      outputDir,
      categoryFilter,
      maxStorageGiB,
      sourceDescription: "URLs from file",
      uniqueGlobally,
    });
    return;
  }

  const includePrivate = includePrivateCli || !!sessionCookieHeader;

  if (!sessionCookieHeader) {
    console.warn(
      "No cookie in .env (THISVID_COOKIE), env, or --cookie (needed for member listings and private videos).",
    );
  } else if (includePrivate) {
    console.log("Including private video links from listings (session cookie set).");
  }
  if (includePrivate && !sessionCookieHeader) {
    console.warn(
      "--include-private without a cookie: private links may be listed but video pages will not download.",
    );
  }

  let listingParsed: URL;
  try {
    listingParsed = new URL(listingUrlRaw!);
  } catch {
    console.error("Invalid URL:", listingUrlRaw);
    process.exit(1);
  }

  const outputDir = resolveOutputDir({
    outputSubdir,
    listingUrl: listingParsed,
  });
  const memberId = extractMemberId(listingParsed.href);

  console.log("Listing:", listingParsed.href);
  console.log("Output directory:", outputDir);
  if (memberId) {
    console.log("Member ID:", memberId);
  }
  if (categoryFilter) {
    console.log("Category filter (substring, case-insensitive):", categoryFilter);
  }

  console.log("Fetching first listing page…");
  const firstPageHtml = await fetchText(listingParsed.href);
  const lastPageListed = parseLastPage(firstPageHtml);
  const pagesToFetch =
    maxPages !== undefined
      ? Math.min(lastPageListed, maxPages)
      : lastPageListed;
  if (maxPages !== undefined && pagesToFetch < lastPageListed) {
    console.log(
      `Pages to fetch: 1–${pagesToFetch} (--max-pages ${maxPages}; listing has ${lastPageListed} total)`,
    );
  } else {
    console.log(
      `Pages to fetch: 1–${pagesToFetch} (${FETCH_CONCURRENCY} concurrent)`,
    );
  }

  const listingProgress = new PhaseProgress("listing pages", pagesToFetch);
  const fetchLimit = pLimit(FETCH_CONCURRENCY);
  const pagePromises = Array.from({ length: pagesToFetch }, (_, i) =>
    fetchLimit(async () => {
      const html =
        i === 0
          ? firstPageHtml
          : await fetchText(listingUrlForPage(listingParsed, i + 1));
      listingProgress.tick();
      return html;
    }),
  );
  const pagesHtml = await Promise.all(pagePromises);
  console.log(`Listing pages done (${pagesToFetch} pages).`);

  const seen = new Set<string>();
  const allVideoUrls: string[] = [];
  for (const html of pagesHtml) {
    for (const u of extractVideoLinksFromListing(html, includePrivate)) {
      if (seen.has(u)) continue;
      seen.add(u);
      allVideoUrls.push(u);
    }
  }
  console.log(
    `Unique video links${includePrivate ? " (public + private)" : ""}: ${allVideoUrls.length}`,
  );
  if (categoryFilter) {
    console.log(
      "To download every favourite, omit --category. Re-running skips files already on disk.",
    );
  }

  await runDownloadPipeline({
    allVideoUrls,
    outputDir,
    categoryFilter,
    maxStorageGiB,
    sourceDescription: "Listing URLs scraped",
    uniqueGlobally,
  });
}

main().catch((e) => {
  console.error(e);
  process.exit(1);
});
