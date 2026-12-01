'use client';

/* ─────────────────────────────────────────────────────────────
   POST MEDIA — a post's picture.

   PostPicture is the picture itself, filling whatever box it is
   given: always the poster (the stable /api/media picture), the
   same <img> in the same place whatever the view, so a post moved
   between the Feed's views never draws its picture again. A post
   with no picture to show (the stream says so) wears its drawn
   cover straight away (PostCover), and so does one whose picture
   fails. In a 4:5 frame (framed: the Day view) a picture
   fills it edge to edge (a square loses a sliver at its sides, as
   on a profile grid); only a landscape one shows whole, over the
   wash behind it. Under a picture is never the page's light
   surface: the feeder's tone (a grid) or the wash's dark ground.

   Over the poster, only while the post is the one in view (active):
   a reel's stored preview (muted, inline, looping, one at a time
   app-wide, shown only from its first presented frame; one that
   won't start within 2.5s, or errors, is let go and the poster
   drifts once instead), or a carousel's slides (a horizontal snap,
   its own scroller, dots, arrows on a wide screen, a video slide
   playing while it is the one showing). A card's preview, and a
   card's video slide, plays only when asked (play: its ▶), and
   says how far it has got and when it won't play. Nothing plays or drifts by itself under
   reduced motion or with Save-Data on, and nothing while the page
   is hidden.

   Wash is the picture shrunk to a few dozen pixels (softened and
   saturated there) and stretched over its box: the backdrop of a
   framed post, blurred for free. Tone is the colour of the
   picture's foot, taken deep: what a card runs on in under its
   picture, and what the picture melts into.
   ───────────────────────────────────────────────────────────── */

import { memo, useCallback, useEffect, useLayoutEffect, useRef, useState, useSyncExternalStore, type CSSProperties, type MouseEvent as ReactMouseEvent, type RefObject, type SyntheticEvent } from 'react';
import { useReducedMotion } from 'framer-motion';
import { ChevronLeft, ChevronRight } from 'lucide-react';
import PostCover from '@/components/feed/stream/PostCover';
import { claimPlayback } from '@/components/feed/stream/playback';
import { mediaProxyUrl, type StreamPost, type StreamSlide } from '@/lib/feedStream/contract';
import { BEAT_EASE_CSS } from '@/lib/motion';
import { cn } from '@/lib/utils';
import '@/components/feed/stream/stream.css';

// a preview that hasn't started playing by now is let go, and the poster drifts instead
const START_TIMEOUT_MS = 2500;
// the drift: one slow push-in over the poster, held where it ends (never looped)
const DRIFT_MS = 8000;
const DRIFT_EASE = 'cubic-bezier(0.25, 0.1, 0.25, 1)';
const DRIFT_FRAMES: Keyframe[] = [
  { transform: 'translate3d(0px, 0px, 0px) scale(1)' },
  { transform: 'translate3d(-6px, -5px, 0px) scale(1.06)' },
];
// a drift let go while its card is still on screen eases back to rest rather than jumping
const DRIFT_RELEASE_MS = 420;

const useIsoLayoutEffect = typeof window !== 'undefined' ? useLayoutEffect : useEffect;

const IMG = 'st-img absolute inset-0 block h-full w-full object-cover';
const VIDEO = 'st-video absolute inset-0 block h-full w-full object-cover';

type VideoWithFrames = HTMLVideoElement & { requestVideoFrameCallback?: (callback: () => void) => number };

/* the poster's picture, or null for the cover: none to show, or this one failed (it is forgotten when the post's
   URL changes). The picture handles its own failure (data-media-fallback="off" keeps the global swap away) */
function usePoster(post: StreamPost) {
  const [failedSrc, setFailedSrc] = useState<string | null>(null);
  const src = post.thumbnailUrl && post.thumbnailUrl !== failedSrc ? post.thumbnailUrl : null;
  const onError = useCallback((event: SyntheticEvent<HTMLImageElement>) => {
    setFailedSrc(event.currentTarget.getAttribute('src'));
  }, []);
  return { src, onError };
}

// a landscape picture shows whole in a frame (letterboxed over its wash); anything squarer fills it (stream.css,
// .st-framed): a square's sliver at the sides is the profile grid's own crop, and the frame never changes shape round
// it as a post goes from a tile to its card
const LANDSCAPE = 1.1;
function markShape(img: HTMLImageElement) {
  img.dataset.shape = img.naturalWidth / img.naturalHeight >= LANDSCAPE ? 'wide' : 'tall';
}

/* A picture already decoded in the cache shows at once; the rest develop when they load (stream.css, .st-img). One that
   loads within a beat of being drawn came from the cache too (WebKit reports even those a frame or two late): it shows
   at once as well, rather than developing up from dark on every move that brings it on screen */
const INSTANT_MS = 150;
const born = new WeakMap<HTMLImageElement, number>();

function markIfLoaded(img: HTMLImageElement | null) {
  if (!img) return;
  if (!born.has(img)) born.set(img, performance.now());
  if (img.complete && img.naturalWidth > 0) {
    markShape(img);
    img.dataset.instant = '';
    img.dataset.loaded = '';
  }
}

function markLoaded(event: SyntheticEvent<HTMLImageElement>) {
  const img = event.currentTarget;
  markShape(img);
  /* (a phone Day's cover: there as soon as it has loaded, never developing in over its blur. Waiting on decode() there
     held a picture back for seconds (filmed Nov 30: a post opened as its blur alone until the next swipe), and a fade in
     over the blur read as a shadow coming off the post as it settled) */
  if (performance.now() - (born.get(img) ?? 0) < INSTANT_MS || img.closest('.st-day-deck')) {
    img.dataset.instant = '';
    img.dataset.loaded = '';
    return;
  }
  // one arriving later develops once it can be drawn: faded in while still decoding (decoding="async"), it showed
  // nothing for the first part of the fade, then the picture all at once
  const reveal = () => {
    img.dataset.loaded = '';
  };
  if (typeof img.decode === 'function') img.decode().then(reveal, reveal);
  else reveal();
}

/* ── the page's visibility, and the quiet signals ─────────────────────────── */

function subscribeVisibility(onChange: () => void) {
  document.addEventListener('visibilitychange', onChange);
  return () => document.removeEventListener('visibilitychange', onChange);
}

const readHidden = () => document.hidden;
// on the server and while hydrating the page counts as hidden, so a clip never mounts before the client can tell
const readHiddenOnServer = () => true;

function saveData() {
  if (typeof navigator === 'undefined') return false;
  return Boolean((navigator as Navigator & { connection?: { saveData?: boolean } }).connection?.saveData);
}

/* ── the wash ─────────────────────────────────────────────────────────────── */

const WASH_SIZE = 24;
const WASH_KEEP = 240;
const washes = new Map<string, HTMLCanvasElement>();
// ...and, learnt with it, each picture's shape: its height over its width
const ratios = new Map<string, number>();

// a picture's wash made ahead (a card about to be shown): drawn at once when its card mounts, no fade
export function warmWash(src: string | null | undefined) {
  if (src && !washes.has(src)) void washOf(src);
}

function washOf(src: string): Promise<HTMLCanvasElement | null> {
  const kept = washes.get(src);
  if (kept) return Promise.resolve(kept);
  const image = new Image();
  image.decoding = 'async';
  image.src = src;
  return image.decode().then(() => {
    if (image.naturalWidth > 0) ratios.set(src, image.naturalHeight / image.naturalWidth);
    const scale = WASH_SIZE / Math.max(image.naturalWidth, image.naturalHeight);
    const wash = document.createElement('canvas');
    wash.width = Math.max(1, Math.round(image.naturalWidth * scale));
    wash.height = Math.max(1, Math.round(image.naturalHeight * scale));
    const context = wash.getContext('2d');
    if (!context) return null;
    context.imageSmoothingEnabled = true;
    context.imageSmoothingQuality = 'high';
    // where the canvas filter exists (it is only ever drawn this small)
    // (over the picture drawn plain first: the blur alone fades its edges to nothing, and stretched over a frame that is
    // a soft rim, round at the corners, the picture showing through it: a frost laid on the picture showed one)
    if ('filter' in context) context.filter = 'saturate(1.25)';
    context.drawImage(image, 0, 0, wash.width, wash.height);
    if ('filter' in context) context.filter = 'blur(0.8px) saturate(1.25)';
    context.drawImage(image, 0, 0, wash.width, wash.height);
    if (washes.size >= WASH_KEEP) washes.delete(washes.keys().next().value as string);
    washes.set(src, wash);
    return wash;
  }, () => null);
}

/* A picture's height over its width, once its wash is made (the same load), and `guess` until then. Known at once for a
   picture seen before */
export function useMediaRatio(src: string | null, guess: number): number {
  const [learnt, setLearnt] = useState<{ src: string; ratio: number } | null>(null);
  useEffect(() => {
    if (!src || ratios.has(src)) return undefined;
    let live = true;
    void washOf(src).then(() => {
      const ratio = ratios.get(src);
      if (live && ratio) setLearnt({ src, ratio });
    });
    return () => {
      live = false;
    };
  }, [src]);
  if (!src) return guess;
  return ratios.get(src) ?? (learnt?.src === src ? learnt.ratio : guess);
}

export const Wash = memo(function Wash({ src, className }: { src: string | null; className?: string }) {
  const canvasRef = useRef<HTMLCanvasElement | null>(null);
  // one made already is drawn before the first paint, whole (no fade); the rest come up as they are made
  useIsoLayoutEffect(() => {
    const canvas = canvasRef.current;
    if (!canvas || !src) return undefined;
    let live = true;
    const draw = (wash: HTMLCanvasElement | null, instant: boolean) => {
      if (!live || !wash) return;
      canvas.width = wash.width;
      canvas.height = wash.height;
      canvas.getContext('2d')?.drawImage(wash, 0, 0);
      if (instant) canvas.dataset.instant = '';
      canvas.dataset.ready = '';
    };
    const kept = washes.get(src);
    if (kept) draw(kept, true);
    else void washOf(src).then((wash) => draw(wash, false));
    return () => {
      live = false;
    };
  }, [src]);
  return (
    // (its ground is the media's dark, never the page's light surface: the frame it backs is a picture's)
    <span aria-hidden="true" className={cn('pointer-events-none absolute inset-0 block overflow-hidden bg-[var(--st-media)]', className)}>
      {src ? <canvas ref={canvasRef} width={1} height={1} className="st-ambient absolute inset-0 block h-full w-full object-cover" /> : null}
      <span className="absolute inset-0 bg-[linear-gradient(to_bottom,rgb(0_0_0/0.2),rgb(0_0_0/0.55)_60%,rgb(0_0_0/0.75))]" />
    </span>
  );
});

/* ── a card's tone ────────────────────────────────────────────────────────────
   The colour of a picture's foot, taken deep: a card runs on under its picture in it, the picture melting into it, so
   the card reads as one piece the screen's height. Worked out by drawing alone (a stored picture comes from another
   origin: its pixels can be drawn, never read): the foot of what the 4:5 frame shows, shrunk to four colours across,
   each set to one low luminosity (its hue and its colourfulness kept) and calmed toward charcoal */

const TONE_ACROSS = 4;
const TONE_KEEP = 240;
// how light every tone is, whatever its picture (white type over it reads at 12:1 or better), and how far it is calmed
const TONE_LUM = 'rgb(44, 44, 44)';
const TONE_CALM = 'rgba(36, 36, 40, 0.34)';
// the share of the picture's height, from its foot, the tone is taken from
const TONE_BAND = 0.4;
const tones = new Map<string, HTMLCanvasElement>();

function blank(width: number, height: number): [HTMLCanvasElement, CanvasRenderingContext2D] | null {
  const canvas = document.createElement('canvas');
  canvas.width = width;
  canvas.height = height;
  const context = canvas.getContext('2d');
  if (!context) return null;
  context.imageSmoothingEnabled = true;
  context.imageSmoothingQuality = 'high';
  return [canvas, context];
}

// what a post's 4:5 frame shows of its picture, in the wash's pixels (a landscape one stands whole over its wash: all of it)
function shownOf(wash: HTMLCanvasElement) {
  const { width, height } = wash;
  const ratio = width / height;
  return ratio >= LANDSCAPE
    ? { x: 0, w: width, y: 0, h: height }
    : ratio > 0.8
      ? { x: (width - height * 0.8) / 2, w: height * 0.8, y: 0, h: height }
      : { x: 0, w: width, y: (height - width / 0.8) / 2, h: width / 0.8 };
}

function makeTone(src: string, wash: HTMLCanvasElement): HTMLCanvasElement | null {
  const kept = tones.get(src);
  if (kept) return kept;
  const shown = shownOf(wash);
  const band = shown.h * TONE_BAND;
  // (halved step by step: each step averages whole pixels, so nothing in the picture is skipped over)
  const eight = blank(TONE_ACROSS * 2, 4);
  const four = blank(TONE_ACROSS, 2);
  const one = blank(TONE_ACROSS, 1);
  if (!eight || !four || !one) return null;
  eight[1].drawImage(wash, shown.x, shown.y + shown.h - band, shown.w, band, 0, 0, TONE_ACROSS * 2, 4);
  four[1].drawImage(eight[0], 0, 0, TONE_ACROSS, 2);
  one[1].drawImage(four[0], 0, 0, TONE_ACROSS, 1);
  const tone = one[1];
  tone.globalCompositeOperation = 'luminosity';
  tone.fillStyle = TONE_LUM;
  tone.fillRect(0, 0, TONE_ACROSS, 1);
  tone.globalCompositeOperation = 'source-over';
  tone.fillStyle = TONE_CALM;
  tone.fillRect(0, 0, TONE_ACROSS, 1);
  if (tones.size >= TONE_KEEP) tones.delete(tones.keys().next().value as string);
  tones.set(src, one[0]);
  return one[0];
}

// the melt's fall-off, top to foot: slow to begin (the picture stays itself), whole well before its edge
const MELT: ReadonlyArray<readonly [number, number]> = [[0, 0], [0.1, 0.012], [0.2, 0.05], [0.3, 0.12], [0.4, 0.23], [0.5, 0.38], [0.6, 0.55], [0.7, 0.72], [0.8, 0.865], [0.88, 0.955], [0.94, 1], [1, 1]];
const meltCss = (reach: number) => `linear-gradient(to bottom, ${MELT.map(([at, alpha]) => `rgb(23 23 26 / ${alpha}) ${(at * reach * 100).toFixed(2)}%`).join(', ')})`;
const GROUND_CSS = 'linear-gradient(to bottom, #17171a, #101013)';

/* A phone card's ground: how deep it lies over what is under it (the picture, then the picture's bleed) at a share of
   its fall (0: the picture itself; 1 and on: as deep as it goes). One fall for every card, set by where its reading
   stands, never by where its picture ends: slow to begin, arriving with no edge (smooth at both ends), and never whole
   (the picture's own colours show through it, under the reading too) */
export const GROUND_DEPTH = 0.9;
export function groundAt(share: number) {
  const t = Math.min(1, Math.max(0, share));
  return GROUND_DEPTH * (t * t * (3 - 2 * t)) ** 1.3;
}
// a span of that fall over a box, top to foot
export type Fall = readonly [number, number];
const FALL_STOPS = 24;
const fallStops = ([from, to]: Fall) => Array.from({ length: FALL_STOPS + 1 }, (_, step) => [step / FALL_STOPS, groundAt(from + ((to - from) * step) / FALL_STOPS)] as const);
const fallCss = (fall: Fall) => `linear-gradient(to bottom, ${fallStops(fall).map(([at, alpha]) => `rgb(23 23 26 / ${alpha.toFixed(3)}) ${(at * 100).toFixed(2)}%`).join(', ')})`;

function drawTone(canvas: HTMLCanvasElement, tone: HTMLCanvasElement, melt: boolean, reach: number, fall: Fall | null, deep: boolean) {
  canvas.width = TONE_ACROSS;
  canvas.height = melt || fall ? 64 : 24;
  const context = canvas.getContext('2d');
  if (!context) return;
  context.drawImage(tone, 0, 0, TONE_ACROSS, canvas.height);
  // (deeper toward its foot)
  if (deep || (!melt && !fall)) {
    const down = context.createLinearGradient(0, 0, 0, canvas.height);
    down.addColorStop(0, 'rgba(0, 0, 0, 0)');
    down.addColorStop(1, 'rgba(0, 0, 0, 0.36)');
    context.fillStyle = down;
    context.fillRect(0, 0, TONE_ACROSS, canvas.height);
  }
  if (!melt && !fall) return;
  const alpha = context.createLinearGradient(0, 0, 0, canvas.height);
  if (fall) fallStops(fall).forEach(([at, value]) => alpha.addColorStop(at, `rgba(0, 0, 0, ${value})`));
  else MELT.forEach(([at, value]) => alpha.addColorStop(Math.min(1, at * reach), `rgba(0, 0, 0, ${value})`));
  context.globalCompositeOperation = 'destination-in';
  context.fillStyle = alpha;
  context.fillRect(0, 0, TONE_ACROSS, canvas.height);
  context.globalCompositeOperation = 'source-over';
}

/* A card's tone: its ground under the picture, or (melt) the fall the picture's foot melts into it by, whole from `reach`
   of its height down, or (fall) a span of a phone card's ground (groundAt), deeper toward its foot too with `deep`.
   Charcoal until the picture's is made */
export const Tone = memo(function Tone({ src, melt = false, reach = 1, fall = null, deep = false, className, style }: { src: string | null; melt?: boolean; reach?: number; fall?: Fall | null; deep?: boolean; className?: string; style?: CSSProperties }) {
  const boxRef = useRef<HTMLSpanElement | null>(null);
  const canvasRef = useRef<HTMLCanvasElement | null>(null);
  const fallFrom = fall ? fall[0] : null;
  const fallTo = fall ? fall[1] : null;
  useIsoLayoutEffect(() => {
    const box = boxRef.current;
    const canvas = canvasRef.current;
    if (!box || !canvas || !src) return undefined;
    let live = true;
    const draw = (wash: HTMLCanvasElement | null, instant: boolean) => {
      const tone = live && wash ? makeTone(src, wash) : null;
      if (!tone) return;
      drawTone(canvas, tone, melt, reach, fallFrom != null && fallTo != null ? [fallFrom, fallTo] : null, deep);
      if (instant) box.dataset.instant = '';
      box.dataset.ready = '';
    };
    const kept = washes.get(src);
    if (kept) draw(kept, true);
    else void washOf(src).then((wash) => draw(wash, false));
    return () => {
      live = false;
    };
  }, [src, melt, reach, fallFrom, fallTo, deep]);
  const still = fallFrom != null && fallTo != null ? fallCss([fallFrom, fallTo]) : melt ? meltCss(reach) : GROUND_CSS;
  return (
    <span ref={boxRef} aria-hidden="true" className={cn('st-tone pointer-events-none absolute block overflow-hidden', className)} style={style}>
      <span className="st-tone-still absolute inset-0 block" style={{ background: still }} />
      {src ? <canvas ref={canvasRef} width={1} height={1} className="st-tone-own absolute inset-0 block h-full w-full" /> : null}
    </span>
  );
});

/* ── a picture's bleed ────────────────────────────────────────────────────────
   The colours along the foot of what the 4:5 frame shows (its last few rows, a dozen across, as they are), run on down:
   what a phone card's ground lies over where the picture itself has ended, so the picture goes on into its own colours
   and never stops at an edge. `ramp`: coming in over its height, laid over the picture's own foot (the picture
   dissolving into it). Nothing until the picture's is made (the ground over it holds) */

const BLEED_ACROSS = 12;
// the share of the frame's height, from its foot, the bleed is taken from
const BLEED_BAND = 0.08;
const bleeds = new Map<string, HTMLCanvasElement>();

function makeBleed(src: string, wash: HTMLCanvasElement): HTMLCanvasElement | null {
  const kept = bleeds.get(src);
  if (kept) return kept;
  const shown = shownOf(wash);
  const band = Math.max(1, shown.h * BLEED_BAND);
  const one = blank(BLEED_ACROSS, 1);
  if (!one) return null;
  // (the wash is saturated for a backdrop: back to the picture's own)
  if ('filter' in one[1]) one[1].filter = 'saturate(0.8)';
  one[1].drawImage(wash, shown.x, shown.y + shown.h - band, shown.w, band, 0, 0, BLEED_ACROSS, 1);
  if (bleeds.size >= TONE_KEEP) bleeds.delete(bleeds.keys().next().value as string);
  bleeds.set(src, one[0]);
  return one[0];
}

export const Bleed = memo(function Bleed({ src, ramp = false, settle = false, className, style }: { src: string | null; ramp?: boolean; settle?: boolean; className?: string; style?: CSSProperties }) {
  const boxRef = useRef<HTMLSpanElement | null>(null);
  const canvasRef = useRef<HTMLCanvasElement | null>(null);
  useIsoLayoutEffect(() => {
    const box = boxRef.current;
    const canvas = canvasRef.current;
    if (!box || !canvas || !src) return undefined;
    let live = true;
    const draw = (wash: HTMLCanvasElement | null, instant: boolean) => {
      const bleed = live && wash ? makeBleed(src, wash) : null;
      if (!bleed) return;
      canvas.width = BLEED_ACROSS;
      canvas.height = ramp || settle ? 32 : 1;
      const context = canvas.getContext('2d');
      if (!context) return;
      context.drawImage(bleed, 0, 0, BLEED_ACROSS, canvas.height);
      // (`settle`: its colours run on into their one mean as they go down, never on as stripes the screen's height)
      if (settle) {
        const one = blank(1, 1);
        const mean = blank(BLEED_ACROSS, canvas.height);
        if (one && mean) {
          one[1].drawImage(bleed, 0, 0, BLEED_ACROSS, 1, 0, 0, 1, 1);
          mean[1].drawImage(one[0], 0, 0, BLEED_ACROSS, canvas.height);
          const fade = mean[1].createLinearGradient(0, 0, 0, canvas.height * 0.6);
          for (let step = 0; step <= 8; step += 1) {
            const t = step / 8;
            fade.addColorStop(t, `rgba(0, 0, 0, ${(t * t * (3 - 2 * t)).toFixed(3)})`);
          }
          mean[1].globalCompositeOperation = 'destination-in';
          mean[1].fillStyle = fade;
          mean[1].fillRect(0, 0, BLEED_ACROSS, canvas.height);
          context.drawImage(mean[0], 0, 0);
        }
      }
      if (ramp) {
        // (in with no edge at either end: the picture is itself at its top, all bleed at its foot)
        const alpha = context.createLinearGradient(0, 0, 0, canvas.height);
        for (let step = 0; step <= 8; step += 1) {
          const t = step / 8;
          alpha.addColorStop(t, `rgba(0, 0, 0, ${(t * t * (3 - 2 * t)).toFixed(3)})`);
        }
        context.globalCompositeOperation = 'destination-in';
        context.fillStyle = alpha;
        context.fillRect(0, 0, BLEED_ACROSS, canvas.height);
        context.globalCompositeOperation = 'source-over';
      }
      if (instant) box.dataset.instant = '';
      box.dataset.ready = '';
    };
    const kept = washes.get(src);
    if (kept) draw(kept, true);
    else void washOf(src).then((wash) => draw(wash, false));
    return () => {
      live = false;
    };
  }, [src, ramp, settle]);
  return (
    <span ref={boxRef} aria-hidden="true" className={cn('st-tone pointer-events-none absolute block overflow-hidden', className)} style={style}>
      {src ? <canvas ref={canvasRef} width={1} height={1} className="st-tone-own absolute inset-0 block h-full w-full" /> : null}
    </span>
  );
});

/* ── a picture's blur (a phone's Day cover: what the picture doesn't fill) ──────
   Drawn once: the picture 64px across, blurred in the canvas itself (over itself drawn plain, so its edges stay whole;
   where the canvas has no filter, shrunk to a few pixels and grown back, the same softness), then stretched over the
   card. Already soft before it is stretched, so it is smooth at any size (the wash, 24px and barely blurred, showed its
   pixels stretched that far). Nothing filtered live, nothing moving */

const BLUR_W = 64;
const BLUR_KEEP = 120;
const blurs = new Map<string, HTMLCanvasElement>();
/* A picture's blur made now, if the picture is already here (in the browser's memory: drawn somewhere on the page, a
   reel's thumbnail, a warmed one): its first frame has its blur, never a dark strip where it isn't, then the blur coming
   in (user, Nov 30: "black strips… a shadow blur which comes on swipe"). Null when it has to be fetched first */
function blurNow(src: string): HTMLCanvasElement | null {
  const kept = blurs.get(src);
  if (kept) return kept;
  const image = new Image();
  image.src = src;
  if (!image.complete || !image.naturalWidth) return null;
  return blurFrom(src, image);
}
function blurOf(src: string): Promise<HTMLCanvasElement | null> {
  const now = blurNow(src);
  if (now) return Promise.resolve(now);
  const image = new Image();
  image.decoding = 'async';
  image.src = src;
  return image.decode().then(() => blurFrom(src, image), () => null);
}
function blurFrom(src: string, image: HTMLImageElement): HTMLCanvasElement | null {
  {
    if (!image.naturalWidth) return null;
    const height = Math.max(1, Math.round((BLUR_W * image.naturalHeight) / image.naturalWidth));
    const made = blank(BLUR_W, height);
    if (!made) return null;
    const [canvas, context] = made;
    context.drawImage(image, 0, 0, BLUR_W, height);
    // (Safari before 18 has no canvas filter: it reads as undefined)
    const canFilter = typeof (context as { filter?: unknown }).filter === 'string';
    if (canFilter) {
      context.filter = 'blur(5px) saturate(1.2)';
      context.drawImage(image, 0, 0, BLUR_W, height);
    } else {
      const small = blank(8, Math.max(1, Math.round((8 * height) / BLUR_W)));
      if (small) {
        small[1].drawImage(image, 0, 0, small[0].width, small[0].height);
        context.drawImage(small[0], 0, 0, BLUR_W, height);
      }
    }
    if (blurs.size >= BLUR_KEEP) blurs.delete(blurs.keys().next().value as string);
    blurs.set(src, canvas);
    return canvas;
  }
}
// (a cover's blur drawn ahead, so a move that opens the cover has it whole from its first frame: DayLayer)
export const warmBlur = (src: string | null | undefined): Promise<unknown> => (src ? blurOf(src) : Promise.resolve(null));

export const Blur = memo(function Blur({ src, className, style }: { src: string | null; className?: string; style?: CSSProperties }) {
  const canvasRef = useRef<HTMLCanvasElement | null>(null);
  useIsoLayoutEffect(() => {
    const canvas = canvasRef.current;
    if (!canvas || !src) return undefined;
    let live = true;
    const draw = (made: HTMLCanvasElement | null) => {
      if (!live || !made) return;
      canvas.width = made.width;
      canvas.height = made.height;
      canvas.getContext('2d')?.drawImage(made, 0, 0);
      canvas.dataset.ready = '';
    };
    // (there at once when the picture is here: drawn before the first paint, no fade)
    const kept = blurNow(src);
    if (kept) draw(kept);
    else void blurOf(src).then(draw);
    return () => {
      live = false;
    };
  }, [src]);
  return (
    <span aria-hidden="true" className={cn('pointer-events-none absolute block overflow-hidden', className)} style={style}>
      {src ? <canvas ref={canvasRef} width={1} height={1} className="st-blur absolute inset-0 block h-full w-full object-cover" /> : null}
    </span>
  );
});

/* ── a reel's preview over its poster ──────────────────────────────────────── */

type PreviewHooks = {
  // a card's ▶: the preview plays only while this is on (undefined: whenever the post is the one in view)
  play?: boolean;
  // how far through the clip it is (0…1), as it plays
  onProgress?: (fraction: number) => void;
  // it won't play (it errored, or never started)
  onFail?: () => void;
};

function usePreview(post: StreamPost, active: boolean, posterRef: RefObject<HTMLImageElement | null>, { play, onProgress, onFail }: PreviewHooks = {}) {
  const videoRef = useRef<HTMLVideoElement | null>(null);
  const reduce = Boolean(useReducedMotion());
  const hidden = useSyncExternalStore(subscribeVisibility, readHidden, readHiddenOnServer);
  // still: no preview and no drift (a preview asked for by its ▶ plays whatever the quiet signals say)
  const still = hidden || (play === undefined && (reduce || saveData()));
  // the preview that wouldn't play while the card was in view, forgotten once it leaves (the next visit tries again)
  const [failedUrl, setFailedUrl] = useState<string | null>(null);
  if (!active && failedUrl !== null) setFailedUrl(null);
  const failed = failedUrl !== null && failedUrl === post.previewUrl;
  const wanted = active && play !== false;
  const playing = wanted && !still && !failed && Boolean(post.previewUrl) && post.slides.length <= 1;
  const drifting = wanted && !still && failed;
  const hooksRef = useRef({ onProgress, onFail });
  useIsoLayoutEffect(() => {
    hooksRef.current = { onProgress, onFail };
  });

  // claim playback, start it, reveal it on its first frame, or give up and let the poster drift
  useEffect(() => {
    const video = videoRef.current;
    const url = post.previewUrl;
    if (!playing || !video || !url) return undefined;
    let settled = false;
    let disposed = false;
    let timer = 0;
    const stopTrying = () => {
      settled = true;
      window.clearTimeout(timer);
    };
    const fail = () => {
      if (settled || disposed) return;
      stopTrying();
      setFailedUrl(url);
      hooksRef.current.onFail?.();
    };
    const onTime = () => {
      if (video.duration > 0) hooksRef.current.onProgress?.(video.currentTime / video.duration);
    };
    const reveal = () => {
      if (!disposed) video.dataset.playing = '';
    };
    const onPlaying = () => {
      if (settled || disposed) return;
      stopTrying();
      const onFrame = (video as VideoWithFrames).requestVideoFrameCallback;
      if (typeof onFrame === 'function') onFrame.call(video, reveal);
      else reveal();
    };
    const release = claimPlayback(post.key, () => {
      stopTrying();
      video.pause();
    });
    video.addEventListener('playing', onPlaying);
    video.addEventListener('error', fail);
    video.addEventListener('timeupdate', onTime);
    timer = window.setTimeout(fail, START_TIMEOUT_MS);
    // muted before play(), as a property and an attribute: what iOS checks to let it play inline on its own
    video.muted = true;
    video.defaultMuted = true;
    video.setAttribute('muted', '');
    video.src = url;
    const attempt = video.play();
    if (attempt) attempt.catch(fail);
    return () => {
      disposed = true;
      stopTrying();
      video.removeEventListener('playing', onPlaying);
      video.removeEventListener('error', fail);
      video.removeEventListener('timeupdate', onTime);
      release();
      video.pause();
      delete video.dataset.playing;
      // let go of the clip and its decoder at once (iOS keeps them otherwise)
      video.removeAttribute('src');
      video.load();
    };
  }, [playing, post.key, post.previewUrl]);

  // the drift: one slow push-in on the poster, only after the preview gave up
  useEffect(() => {
    const poster = posterRef.current;
    if (!drifting || !poster) return undefined;
    const drift = poster.animate(DRIFT_FRAMES, { duration: DRIFT_MS, easing: DRIFT_EASE, fill: 'forwards' });
    return () => {
      if (!poster.isConnected) {
        drift.cancel();
        return;
      }
      const at = getComputedStyle(poster).transform;
      drift.cancel();
      if (at && at !== 'none') poster.animate([{ transform: at }, { transform: 'none' }], { duration: DRIFT_RELEASE_MS, easing: BEAT_EASE_CSS });
    };
  }, [drifting, posterRef]);

  return { videoRef, playing };
}

/* ── a carousel's slides over its poster ──────────────────────────────────── */

const SLIDE_ARROW = 'pointer-events-auto absolute top-1/2 z-[3] grid h-10 w-10 -translate-y-1/2 place-items-center rounded-full bg-black/50 text-white opacity-0 shadow-[inset_0_0_0_1px_rgba(255,255,255,0.12)] outline-none transition-[opacity,transform] duration-200 ease-out hover:bg-black/65 focus-visible:opacity-100 active:scale-[0.92] group-hover/slides:opacity-100';

// a video slide plays while it is the one showing (a card's, only on its ▶), telling the card how far through it is
function SlideVideo({ post, slide, playing, hooks }: { post: StreamPost; slide: StreamSlide; playing: boolean; hooks?: RefObject<PreviewHooks> }) {
  const ref = useRef<HTMLVideoElement | null>(null);
  useEffect(() => {
    const video = ref.current;
    if (!video || !playing) return undefined;
    let disposed = false;
    const fail = () => {
      if (!disposed) hooks?.current.onFail?.();
    };
    const onTime = () => {
      if (video.duration > 0) hooks?.current.onProgress?.(video.currentTime / video.duration);
    };
    const release = claimPlayback(`${post.key}:${slide.role}`, () => video.pause());
    video.addEventListener('error', fail);
    video.addEventListener('timeupdate', onTime);
    video.muted = true;
    video.defaultMuted = true;
    const attempt = video.play();
    if (attempt) attempt.catch(fail);
    return () => {
      disposed = true;
      video.removeEventListener('error', fail);
      video.removeEventListener('timeupdate', onTime);
      release();
      video.pause();
    };
  }, [playing, post.key, slide.role, hooks]);
  return (
    <video
      ref={ref}
      // (from a moment in: iOS draws that frame for a slide that hasn't played, where it drew nothing)
      src={`${mediaProxyUrl(post.key, slide.role)}#t=0.001`}
      className="absolute inset-0 block h-full w-full object-cover"
      muted
      playsInline
      loop
      preload="metadata"
      disablePictureInPicture
      disableRemotePlayback
      aria-hidden="true"
      tabIndex={-1}
    />
  );
}

function SlideImage({ post, slide, eager, first = false }: { post: StreamPost; slide: StreamSlide; eager: boolean; first?: boolean }) {
  const [failed, setFailed] = useState(false);
  /* (the first slide is the post's cover: one that can't be fetched (most carousels' slides aren't kept) leaves the cover
     under it showing, never a drawn stand-in over the picture the post had a moment before, user Nov 30) */
  if (failed) return first ? null : <PostCover handle={post.handle} />;
  return (
    // eslint-disable-next-line @next/next/no-img-element -- the stable media proxy, not a static asset
    <img
      ref={markIfLoaded}
      src={mediaProxyUrl(post.key, slide.role)}
      alt=""
      draggable={false}
      decoding="async"
      loading={eager ? 'eager' : 'lazy'}
      data-media-fallback="off"
      onLoad={markLoaded}
      onError={() => setFailed(true)}
      className={IMG}
    />
  );
}

function Slides({ post, controls, play, hooks, onSlide }: {
  post: StreamPost;
  controls: 'top' | 'bottom';
  // a card's ▶: its video slides play only while it is on (undefined: whichever is showing plays)
  play?: boolean;
  hooks?: RefObject<PreviewHooks>;
  onSlide?: (index: number) => void;
}) {
  const trackRef = useRef<HTMLDivElement | null>(null);
  const reduce = Boolean(useReducedMotion());
  const hidden = useSyncExternalStore(subscribeVisibility, readHidden, readHiddenOnServer);
  const slides = post.slides;
  const count = slides.length;
  const [at, setAt] = useState(0);

  // the card hears which slide is showing (it clears its reading off the slides past the first)
  const onSlideRef = useRef(onSlide);
  useIsoLayoutEffect(() => {
    onSlideRef.current = onSlide;
  });
  useEffect(() => {
    onSlideRef.current?.(at);
  }, [at]);

  // where the track rests: the slide nearest its scroll, read once a frame while it moves
  useEffect(() => {
    const track = trackRef.current;
    if (!track) return undefined;
    let frame = 0;
    const read = () => {
      frame = 0;
      const width = track.clientWidth || 1;
      setAt(Math.max(0, Math.min(count - 1, Math.round(track.scrollLeft / width))));
    };
    const onScroll = () => {
      if (!frame) frame = window.requestAnimationFrame(read);
    };
    track.addEventListener('scroll', onScroll, { passive: true });
    return () => {
      track.removeEventListener('scroll', onScroll);
      if (frame) window.cancelAnimationFrame(frame);
    };
  }, [count]);

  const go = useCallback((to: number) => {
    const track = trackRef.current;
    if (!track) return;
    const next = Math.max(0, Math.min(count - 1, to));
    track.scrollTo({ left: next * track.clientWidth, behavior: reduce ? 'auto' : 'smooth' });
  }, [count, reduce]);

  // (the arrow keys are the Feed's, ← → its zoom and ↑ ↓ its posts: slides flip by their own arrows, a swipe, the trackpad)
  const step = (delta: number) => (event: ReactMouseEvent<HTMLButtonElement>) => {
    event.stopPropagation();
    go(at + delta);
  };

  return (
    <span className="group/slides absolute inset-0 block">
      <div ref={trackRef} className="st-slides absolute inset-0 flex">
        {slides.map((slide, index) => (
          <div key={slide.role} className="st-slide relative h-full w-full shrink-0 overflow-hidden">
            {slide.video ? <SlideVideo post={post} slide={slide} playing={!hidden && index === at && play !== false} hooks={hooks} /> : <SlideImage post={post} slide={slide} eager={index < 2} first={index === 0} />}
          </div>
        ))}
      </div>
      {/* where you are: a dot per slide (the current one a short bar), and the count; they come up as the post comes to
          rest in the Day view, so they fade in (st-controls-in). A card's dots wait for a swipe (st-card-dots), and a card's
          count and dots step clear of the header while it is open over them (st-slide-count, st-slide-dots) */}
      <span className={controls === 'top' ? 'st-card-dots' : 'contents'}>
        <span aria-hidden="true" className={cn('st-slide-dots st-controls-in pointer-events-none absolute inset-x-0 z-[2] flex justify-center gap-[5px]', controls === 'top' ? 'top-[calc(0.75rem+var(--st-pic-top,0px))]' : 'bottom-3')}>
          {slides.map((slide, index) => (
            <span
              key={slide.role}
              className={cn('h-[6px] w-[6px] rounded-full bg-white shadow-[0_1px_3px_rgba(0,0,0,0.45)] transition-[transform,opacity] duration-300 ease-out', index === at ? 'scale-[1.35] opacity-100' : 'opacity-50')}
            />
          ))}
        </span>
      </span>
      <span className={cn('st-slide-count st-controls-in pointer-events-none absolute right-3 z-[2] rounded-full bg-black/55 px-2 py-1 text-[11px] font-bold leading-none tabular-nums text-white', controls === 'top' ? 'top-[calc(0.75rem+var(--st-pic-top,0px))]' : 'bottom-3')}>
        {at + 1}/{count}
      </span>
      <span className="pointer-events-none absolute inset-0 z-[3] hidden [@media(hover:hover)]:block">
        {at > 0 ? (
          <button type="button" aria-label="Previous slide" onClick={step(-1)} className={cn(SLIDE_ARROW, 'left-3')}>
            <ChevronLeft className="h-5 w-5" strokeWidth={2.4} aria-hidden="true" />
          </button>
        ) : null}
        {at < count - 1 ? (
          <button type="button" aria-label="Next slide" onClick={step(1)} className={cn(SLIDE_ARROW, 'right-3')}>
            <ChevronRight className="h-5 w-5" strokeWidth={2.4} aria-hidden="true" />
          </button>
        ) : null}
      </span>
    </span>
  );
}

/* ── the picture ──────────────────────────────────────────────────────────── */

export type PostPictureProps = {
  post: StreamPost;
  // the post in view (the Day view's): its preview plays, its slides swipe
  active: boolean;
  // the first screen: fetch at high priority
  eager: boolean;
  // in a 4:5 frame: a picture 4:5 or wider shows whole (over the wash behind the frame), no tone under it
  framed: boolean;
  // where a carousel's dots sit
  controls?: 'top' | 'bottom';
  // a card's: its preview plays only while play is on (its ▶), how far it has got, and when it won't play
  play?: boolean;
  onProgress?: (fraction: number) => void;
  onPlayFail?: () => void;
  // a carousel's slide showing, as it changes
  onSlide?: (index: number) => void;
  className?: string;
};

export const PostPicture = memo(function PostPicture({ post, active, eager, framed, controls = 'bottom', play, onProgress, onPlayFail, onSlide, className }: PostPictureProps) {
  const posterRef = useRef<HTMLImageElement | null>(null);
  const picture = usePoster(post);
  const { videoRef, playing } = usePreview(post, active, posterRef, { play, onProgress, onFail: onPlayFail });
  // the same hooks for a carousel's video slides
  const slideHooks = useRef<PreviewHooks>({});
  useIsoLayoutEffect(() => {
    slideHooks.current = { onProgress, onFail: onPlayFail };
  });
  const setPoster = useCallback((img: HTMLImageElement | null) => {
    posterRef.current = img;
    markIfLoaded(img);
  }, []);
  const slides = active && post.slides.length > 1;
  return (
    <span data-picture="" className={cn('absolute inset-0 block overflow-hidden', framed && 'st-framed', className)}>
      {/* the feeder's tone under a picture still loading (a framed one shows the wash instead) */}
      {picture.src && !framed ? <PostCover handle={post.handle} bare /> : null}
      {picture.src ? (
        // eslint-disable-next-line @next/next/no-img-element -- the stable media proxy, not a static asset
        <img
          ref={setPoster}
          src={picture.src}
          alt=""
          draggable={false}
          decoding="async"
          // fetched as soon as its post is put up: the stream only puts up the posts within a screen or so of the one
          // in view, so this is the picture arriving before it scrolls on (lazy, Safari waited until it nearly had,
          // and pictures developed on screen as the page moved). The first screen's go first
          loading="eager"
          fetchPriority={eager ? 'high' : undefined}
          data-media-fallback="off"
          onLoad={markLoaded}
          onError={picture.onError}
          className={IMG}
        />
      ) : (
        <PostCover handle={post.handle} />
      )}
      {playing ? (
        <video ref={videoRef} className={VIDEO} muted playsInline loop preload="auto" disablePictureInPicture disableRemotePlayback aria-hidden="true" tabIndex={-1} />
      ) : null}
      {slides ? <Slides post={post} controls={controls} play={play} hooks={slideHooks} onSlide={onSlide} /> : null}
    </span>
  );
});
