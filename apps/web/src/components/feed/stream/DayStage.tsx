'use client';

/* ─────────────────────────────────────────────────────────────
   DAY STAGE — a phone's Day on the browser's own scroll (Nov 30).

   One layer of the page over the grid, from under the clock to
   under the toolbar (never fixed: Safari paints its bars solid over
   a fixed layer at the screen's edges), on the app's own surface,
   light or dark as the app is. In it one scroller the browser moves
   itself, one post a swipe (snap): the posts one under another, the
   one in view and the next moving as one under the finger (user,
   Nov 30: "move together", the curtain with its shade went), with
   no script running while the finger moves. A page is one picture
   filling the screen, or shown whole: a card on the surface, lit
   round by its own colours (Glow). Nothing on the page is blurred.

   One reading at the foot (DayBand) for every post: only what
   changes rolls when the post in view does. Over a post filling the
   screen it stands on the app's own glass (the dock's), its words
   ink or white as the app is, so a pinch never recolours them.

   In and out, two things move on one clock: the picture (its
   window opening from the tile's box to the screen's, the picture
   inside counter-drawn so it never stretches) and the dark under
   it. While the Day is up the grid behind keeps the post's tile in
   the middle of the screen (moved at rest, unseen), so the way home
   is the same short move every time. A swipe right follows the
   finger and can go back; a pinch in shows the post whole, again
   goes home, a spread fills it again. A long press is the quick
   scroll (DayReel).

   Nothing is laid while a finger is down or a move runs: the pages
   either side, the days loaded, the grid's place all wait for rest.
   ───────────────────────────────────────────────────────────── */

/* eslint-disable react-hooks/refs -- refs are read during render on purpose: the pages hold still on what they were laid
   from while a finger or a move has them (heldRef), and the stage reads where it rests without a render. This app has no
   React Compiler (next.config.ts), so nothing memoises around them; DayLayer does the same */
import '@/components/feed/stream/dayStage.css';
import { memo, useCallback, useEffect, useImperativeHandle, useLayoutEffect, useMemo, useRef, useState, type CSSProperties, type ReactNode, type Ref } from 'react';
import { createPortal, flushSync } from 'react-dom';
import DayBand, { type DayBandHandle } from '@/components/feed/stream/DayBand';
import DayReel, { type ReelRect } from '@/components/feed/stream/DayReel';
import { cardPage } from '@/components/feed/stream/flightParts';
import type { DayLayerHandle, DayStart } from '@/components/feed/stream/DayLayer';
import { mediaProxyUrl, type StreamFeeder, type StreamIndex, type StreamPost, type StreamScope } from '@/lib/feedStream/contract';
import { computeLayout, type StreamInsets } from '@/lib/feedStream/layout';
import { bezier, reducedMotion } from '@/lib/feedStream/motion';
import { claimPlayback } from '@/components/feed/stream/playback';
import { DAY_REEL_EVENT, type DayReelDetail, type DayReelPhase } from '@/lib/feedStream/nextMotion';
import { useDayPosts } from '@/lib/feedStream/store';
import { markScrollJump } from '@/lib/useCompressedOnScroll';

const useIsoLayoutEffect = typeof window !== 'undefined' ? useLayoutEffect : useEffect;

/* the Day's pace: every move in, out and between views this much longer than it was (user, Dec 1: "the motion itself
   can be slowed by 10%") */
const PACE = 1.1;
/* ...and its one curve: setting off from rest and settling at rest (user, Dec 1: "animations need better entry and
   exit"). The carry curve it replaced left at full speed, a tenth of the way gone in its first 30 ms, the wall's zoom
   jumping on its first frame (filmed Dec 1); this one is a hundredth of the way in at the same moment, as lively after */
const dayCurve = bezier(0.32, 0, 0.15, 1);
const DAY_EASE_CSS = 'cubic-bezier(0.32, 0, 0.15, 1)';
// the way in and out
const OPEN_MS = Math.round(400 * PACE);
const CLOSE_MS = Math.round(360 * PACE);
/* (each move's first pose held this long inside its own clock: WebKit shows a new layer's first frame a while after its
   clock starts, so a move set off bare lost its start, Nov 25 / Nov 29. Long enough since Dec 1 for the page's own work as
   a way in or home sets off (~180–220 ms on the iPhone sim, the probe): shorter, the first frame showed the post a third
   of the way home. Held in the move's own keyframes, never by pausing it: a paused move hid the reading for 0.1 s) */
const LEAD_MS = 200;
// a move's window and picture sampled this many times (each frame exact: one scale counter-drawn by another)
const SAMPLES = 24;
// the dark comes over the grid by this much of the way in, and is gone by this much of the way out
const GROUND_IN = 0.7;
const GROUND_OUT = 0.85;
// Safari's bars and the page's colours go to the dark this far into the way in, and back this far into the way out
const DARK_IN_AT = 0.55;
const DARK_OUT_AT = 0.12;
// the reading comes up from this far into the way in
const BAND_IN_FROM = 0.55;
const BAND_RISE = 16;
// pages laid either side of the one in view
const PAGES_BEFORE = 2;
const PAGES_AFTER = 3;
// the days asked for either side of it, in posts
const DAYS_AROUND = 6;
// the quiet after the last scroll that counts as rest (where there is no scrollend)
const REST_MS = 120;
// the way home: frames given to the grid to draw the tile it went to, and how long its marks may take to come in softly
const TILE_FRAMES = 12;
const LANDING_MARKS_MS = 1800;
// the reading's foot over Safari's bar, its height, and how far up its fall reaches (DayBand)
const BAND_ABOVE = 14;
const BAND_TALL = 96;
const BAND_FALL = 230;
// the swipe back: taken past this many px sideways; goes home once past this many px (its cue full) or flicked this fast
const TAKE = 10;
const BACK_TRIGGER = 80;
const BACK_FLICK = 0.45;
const BACK_FLICK_MIN = 36;
// ...its cue: this far off the screen's edge at rest, on the screen once the finger has come this far
const CUE_OUT = 62;
const CUE_RUN = 96;
// the long press (DayReel), and the post sinking a touch as it holds
const LONG_MS = 360;
const LONG_SLOP = 10;
/* (laid after this long still: a finger at rest a moment before a swipe or a pinch's second finger, on a phone, came in
   while the reel was being laid at 110 ms and the gesture's first frames waited on it, "horrendously choppy", Nov 30) */
const HOLD_FROM_MS = 240;
const HOLD_SINK = 0.955;
// a pinch: in past this (fingers' span over where it began), out past this: the stage takes the change from there (a
// little way, so it answers at once: "the punch also remains horribly laggy", Nov 30)
const PINCH_IN = 0.92;
const PINCH_OUT = 1.08;
// ...and shown whole, pinched in this far: home to the grid
const PINCH_HOME = 0.8;
// floating: two taps on the post this close in time (ms) and place (px) are a double tap: whole ↔ filling the screen
const DOUBLE_TAP_MS = 300;
const DOUBLE_TAP_SLOP = 40;
// ...a tap: a finger down and up this quickly, never moved
const TAP_MS = 260;
/* (floating: a post's light, once the post has settled, bleeds out of it: from tight behind the card and nothing, spreading
   to its own reach and deepening over this long, slow to start (user, Dec 1: "a gentle glow bleeding from the post once it
   settles and gradual increase in intensity"). dayStage.css holds the same for a post swiped to) */
// (it starts the moment the post arrives and takes over smoothly: quick at first, a long soft tail; user, Dec 1: "the
// glow takes too long to kick in. Should start instantly and smoothly takeover"; "even faster in .5"; then, seen on the
// phone, "way too instant": eased in and out over 0.8 s, so the phone's slow first frame of a move never makes it pop)
const HALO_FADE_MS = 800;
const HALO_FADE_EASE = 'cubic-bezier(0.42, 0, 0.3, 1)';
const HALO_BLEED: Keyframe = { opacity: 0, transform: 'scale(0.86)' };
/* floating: the Day's ground comes over the wall (going out of the frame round the post) from this far into the way in,
   whole this much later (smooth at both ends); the tag's glass goes over this stretch of the way up to the reading, and
   comes back round it over this one on the way down onto its tile. (The ground earlier since Dec 1: the week's heading
   over the tile, zoomed, crossed the screen in giant letters both ways) */
const ZOOM_GROUND_FROM = 0.14;
const ZOOM_GROUND_SPAN = 0.46;
const TAG_GLASS_OUT: [number, number] = [0.15, 0.55];
const TAG_GLASS_IN: [number, number] = [0.45, 0.85];
/* the reading rises this far into its place, and sinks back by this much of the way home */
const FLOAT_RISE = 44;
const FLOAT_SINK_BY = 0.36;
/* the bar slid sideways (user, Dec 1: "split bar side swipe two ways. Right to left for preview and slides. And left to right
   for back"; "bold buttons almost brutalist but luxury and minimal… as if they are under the dock and revealed on swipe…
   a back button big and text below"; short flicks): the bar is a scroller of the browser's own, BAR_REVEAL px aside either
   way, snapping to either end or back to its rest; at rest on an end (within BAR_AT px), its button is done. The browser
   moves it under the finger: nothing of the page's runs while it moves. (Never down: a swipe down near the screen's foot
   is iOS's Reachability) */
const SIDE_SLOP = 8;
/* floating: a finger held this still this long on the bar takes its reads in hand (as the app's dock takes its time frames:
   Dock.tsx, hold then slide), the bar's own sideways scroll stood down till it lets go; a quicker slide stays the bar's */
const SCRUB_HOLD_MS = 300;
/* floating: a pull up the bar opens the rest of the reading as soon as it is plainly a pull, the finger still going (and a
   pull down shuts it), the bar's own sideways scroll stood down for it: a pull is never also a slide toward the way home */
const PULL_OPEN = 30;
const BAR_REVEAL = 128;
const BAR_AT = 3;
// (a button done, the bar comes back over it after this beat, so it is seen taken)
// (a button taken: its flood, seen whole; more of the post: the bar comes back over it once it is full and has been seen)
const CONFIRM_MS = 300;
// (the way home's arrow fired out of its block over this long)
const FIRE_MS = 260;
const MORE_HOLD_MS = 380;
// (the bar's back: the way home's first pose held while the flood plays, then the post sets off)
const QUICK_LEAD_MS = 380;
// (the slide written frame by frame is gone: a way home from a held pose sets off at once from it)
const PULLED_LEAD_MS = 100;
/* more of the post at rest, on call (user, Dec 1: "either reel begins playing or all carousel slides load in for user to
   scroll through"; "on call so page does not need to have to load everything at one go"): a carousel's slides are laid,
   every one of them, and a reel's preview plays, only when the bar is slid left for them; never for the posts either side */
// (the run's posts either side marked once a swipe is this close to its next rest, in posts; the curtain newly laid, after
// this many frames)
const NEAR_STEP = 0.1;
// (floating: a post's light set off once its swipe is this close to its rest, in posts)
const GLOW_STEP = 0.18;
const CURTAIN_FRAMES = 4;
type MoreKind = 'slides' | 'play' | 'stop' | null;
/* (what comes in from nothing on a floating move starts this faint, never at 0: WebKit draws a layer for the first time only
   once it shows, and the reading's first drawing landed 55% into the way in, three 60 ms frames on the iPhone sim (Dec 1);
   this faint it is drawn while the move waits on its first pose, and no one sees it. The Nov 28 lab's fix too) */
const SEEN = 0.002;
/* the change of view: the picture into its new view and the glass with it, one clock; the light round a post shown
   whole is simply there behind it, uncovered as the card comes down to its size (user, Nov 30: "keep glow instant").
   Into the whole view it plays out (user: "play out the pinch out animation more"): longer, landing with a touch of
   give. Its first pose held FIT_LEAD_MS inside its keyframes (its start's own work would eat the first frames) */
const FIT_MS = Math.round(380 * PACE);
const WHOLE_IN_MS = Math.round(460 * PACE);
const WHOLE_IN_EASE = 'cubic-bezier(0.32, 0, 0.18, 1.05)';
const FIT_LEAD_MS = 40;
const FIT_EASE = DAY_EASE_CSS;
// a post shown whole: a card this far off the screen's sides, and off the clock and the reading
const WHOLE_SIDE = 20;
const WHOLE_GAP = 18;
/* the reading's glass over a post filling the screen (the dock's): this far off the screen's sides, round the line (its
   own row, LINE_H) and the number (NUMBER_H, the same for "Measuring": the glass one size on every post, user Nov 30),
   these px past them; the words stand PILL_SIDE + PILL_PAD in (dayStage.css: .st-day-band-col) */
const PILL_SIDE = 10;
const PILL_ABOVE = 14;
const PILL_BELOW = 12;
const LINE_H = 24;
const LINE_GAP = 10;
const NUMBER_H = 60;
const PILL_TALL = PILL_ABOVE + LINE_H + LINE_GAP + NUMBER_H + PILL_BELOW;
// floating, the glass round the bar's instrument (DayBand: DayInstrument; dayStage.css --sd-ins-h), one size on every post
const INS_H = 104;
// (floating, the glass a little closer over the line than the sheet's own: no more air over the words than under them)
const PILL_ABOVE_FLOAT = 12;
const PILL_TALL_FLOAT = PILL_ABOVE_FLOAT + INS_H + PILL_BELOW;
const pillTall = () => (dayFloatOn() ? PILL_TALL_FLOAT : PILL_TALL);
/* floating, the rest of the reading opened: its card comes up from under the screen and the bar goes up on it, this far
   apart, both on one curve (the sheet's own, iOS's), nothing grown, clipped or faded (user, Dec 1: "transition of pop up
   still horrible… Set everything to same standards as the back button") */
const DETAIL_GAP = 8;
// (the card's rows other than its caption, and its padding and gaps: its counts, its foot with Open on Instagram)
const DETAIL_ROWS_H = 168;
// (the card never higher than this under the screen's top: clear of the status bar, a strip of the post above it)
const DETAIL_TOP_ROOM = 72;
/* (the card's way in (user, Dec 1: "pops up in a second, no motion animations, no rise, no entry"): it rises out of the
   bar over 600 ms on a curve that starts softer, and what it holds comes up into it a row at a time once it is on its way.
   Its way out: what it holds goes first, quickly, then the card sinks back into the bar. No delays: a row waiting out a
   delay, held at its start, ran on the page's own thread in WebKit, every frame of the wait ~64 ms, probed Dec 1; each
   row's wait is the first stretch of its own keyframes instead, the whole of it on the compositor from the first frame) */
const DETAIL_IN_MS = 600;
const DETAIL_IN_EASE = 'cubic-bezier(0.22, 0.86, 0.26, 1)';
const DETAIL_OUT_MS = 380;
const DETAIL_OUT_EASE = 'cubic-bezier(0.4, 0, 0.2, 1)';
const DETAIL_ROW_FROM = 140;
const DETAIL_ROW_STEP = 70;
/* (every move a finger sets off begins with this long a still beat inside its own keyframes: the iPhone hands a new move to
   the compositor in a frame of ~77 ms (probed Dec 1), and the move's clock runs from before it, so its first ~77 ms were
   never drawn, half its way on a quick-starting curve, the card seen to pop. Begun still, the late first frame lands on the
   still part and the whole of the motion is seen) */
const STILL_LEAD = 120;
// the open reading's sheet stands this far over the line (DayBand: .st-day-band-sheet, -top-[18px])
const SHEET_OVER = 18;
// the reel's room at the screen's foot
const REEL_FOOT_ROOM = 40;
// a reel run into days not loaded asks for them this often at most
const REEL_NEAR_MS = 260;
// (said as the page's own moves say it: the dock's frost over a range picked from it lifts as the move sets off)
const PAGE_MOVES_EVENT = 'fm:page-moves';

type Box = { left: number; top: number; width: number; height: number };
// a page's window and the picture in it, in the stage's px
type Shot = { win: Box; pic: Box };
type Size = { width: number; height: number };
type Pose = { x: number; y: number; s: number };
// a finger on the stage: where it went down, what it turned into, and what it carries
type Press = { x: number; y: number; t0: number; ts: number; timer: number; arm: number; way: null | 'back' | 'scroll' | 'reel'; lastX: number; lastT: number; vx: number; dx: number; dy: number; charge: { anim: Animation; el: HTMLElement } | null; slides: HTMLElement | null };
type Pinch = { span: number; done: boolean; top: number; held: boolean };



type DayStageProps = {
  ref?: Ref<DayLayerHandle>;
  start: DayStart;
  scope: StreamScope;
  index: StreamIndex;
  feeders: ReadonlyMap<string, StreamFeeder>;
  size: { width: number; height: number; insets: StreamInsets };
  host: HTMLElement;
  page: () => HTMLElement | null;
  tileOf: (key: string) => HTMLElement | null;
  placeTile: (key: string) => number | null;
  onClosed: (key?: string | null) => void;
  onFeeder?: (handle: string) => void;
  onBack?: () => void;
  // the grid the Day goes home to, as the slide back names it ("Week", "Month")
  home?: string;
};

/* ── geometry ── */

const lerp = (a: number, b: number, t: number) => a + (b - a) * t;
const lerpBox = (a: Box, b: Box, t: number): Box => ({ left: lerp(a.left, b.left, t), top: lerp(a.top, b.top, t), width: lerp(a.width, b.width, t), height: lerp(a.height, b.height, t) });
const clamp01 = (value: number) => Math.min(1, Math.max(0, value));
const px = (value: number) => value.toFixed(2);
const k5 = (value: number) => value.toFixed(5);

function cover(natural: Size, box: Box): Box {
  const s = Math.max(box.width / natural.width, box.height / natural.height);
  const width = natural.width * s;
  const height = natural.height * s;
  return { left: box.left + (box.width - width) / 2, top: box.top + (box.height - height) / 2, width, height };
}
// a post shown whole: a card as large as its room lets it, in the room's middle
function whole(natural: Size, box: Box): Box {
  const s = Math.min(box.width / natural.width, box.height / natural.height);
  const width = natural.width * s;
  const height = natural.height * s;
  return { left: box.left + (box.width - width) / 2, top: box.top + (box.height - height) / 2, width, height };
}

// where a picture is drawn on screen (its box, cut by its object-fit and object-position)
const POSITION: Record<string, string> = { left: '0%', top: '0%', center: '50%', right: '100%', bottom: '100%' };
function drawnOf(img: HTMLImageElement): Box | null {
  if (!img.naturalWidth || !img.naturalHeight) return null;
  const at = img.getBoundingClientRect();
  if (at.width < 1 || at.height < 1) return null;
  const style = getComputedStyle(img);
  if (style.objectFit !== 'cover' && style.objectFit !== 'contain') return { left: at.left, top: at.top, width: at.width, height: at.height };
  const s = (style.objectFit === 'cover' ? Math.max : Math.min)(at.width / img.naturalWidth, at.height / img.naturalHeight);
  const width = img.naturalWidth * s;
  const height = img.naturalHeight * s;
  const [x = '50%', y = '50%'] = style.objectPosition.trim().split(/\s+/).map((part) => POSITION[part] ?? part);
  const place = (value: string, free: number) => (value.endsWith('%') ? (free * parseFloat(value)) / 100 : parseFloat(value) || 0);
  return { left: at.left + place(x, at.width - width), top: at.top + place(y, at.height - height), width, height };
}

const inStage = (rect: Box, stage: DOMRect): Box => ({ left: rect.left - stage.left, top: rect.top - stage.top, width: rect.width, height: rect.height });

/* A move between two shots as two sampled keyframe lists: the window (the clip box, scaled unevenly from its rest box)
   and the picture's layer inside it (counter-scaled so the picture keeps its shape and lands where it should). Each
   sample is exact; between samples both go linearly, a sample a frame or so apart, so nothing is seen stretching. The
   first pose is held for `lead` inside the clock */
function windowFrames(from: Shot, to: Shot, rest: Shot, lead: number, total: number, curve: (t: number) => number = dayCurve) {
  const W = rest.win.width;
  const H = rest.win.height;
  const A = rest.pic;
  const poseAt = (e: number) => {
    const win = lerpBox(from.win, to.win, e);
    const pic = lerpBox(from.pic, to.pic, e);
    const sx = Math.max(1e-4, win.width / W);
    const sy = Math.max(1e-4, win.height / H);
    const m = pic.width / Math.max(1e-4, A.width);
    return {
      clip: `translate(${px(win.left)}px, ${px(win.top)}px) scale(${k5(sx)}, ${k5(sy)})`,
      inner: `translate(${px((pic.left - A.left * m - win.left) / sx)}px, ${px((pic.top - A.top * m - win.top) / sy)}px) scale(${k5(m / sx)}, ${k5(m / sy)})`,
    };
  };
  const still = lead / total;
  const clip: Keyframe[] = [];
  const inner: Keyframe[] = [];
  const first = poseAt(0);
  clip.push({ transform: first.clip, offset: 0 });
  inner.push({ transform: first.inner, offset: 0 });
  for (let step = 0; step <= SAMPLES; step += 1) {
    const t = step / SAMPLES;
    const pose = poseAt(curve(t));
    const offset = still + (1 - still) * t;
    clip.push({ transform: pose.clip, offset });
    inner.push({ transform: pose.inner, offset });
  }
  return { clip, inner };
}

// any value over a move, on its clock (`at` from 0 to 1 of the way, after the lead), sampled as the window is
function sampled(lead: number, total: number, value: (t: number) => Keyframe): Keyframe[] {
  const still = lead / total;
  const out: Keyframe[] = [{ ...value(0), offset: 0 }];
  for (let step = 0; step <= SAMPLES; step += 1) {
    const t = step / SAMPLES;
    out.push({ ...value(t), offset: still + (1 - still) * t });
  }
  return out;
}

/* ── the page's scroll held, swipes refused ── */

/* (while the quick scroll runs or the swipe back holds the post, a swipe is refused outright: a non-passive touchmove,
   only then, so the browser's own scroll never waits on script otherwise) */
const refuse = (event: TouchEvent) => event.preventDefault();
let stillTimer = 0;
function still(on: boolean) {
  window.clearTimeout(stillTimer);
  if (on) {
    document.addEventListener('touchmove', refuse, { passive: false });
    stillTimer = window.setTimeout(() => document.removeEventListener('touchmove', refuse), 8000);
  } else document.removeEventListener('touchmove', refuse);
}

// the page under the Day never scrolls by a finger (a touch on the reading would carry the whole stage away with it)
let heldPage: { root: string; body: string } | null = null;
function holdPage(on: boolean) {
  if (on) {
    if (heldPage) return;
    heldPage = { root: document.documentElement.style.overflow, body: document.body.style.overflow };
    document.documentElement.style.overflow = 'hidden';
    document.body.style.overflow = 'hidden';
    return;
  }
  if (!heldPage) return;
  document.documentElement.style.overflow = heldPage.root;
  document.body.style.overflow = heldPage.body;
  heldPage = null;
}

const nextFrame = () => new Promise<void>((resolve) => requestAnimationFrame(() => resolve()));

/* Whether the page's own colours (Safari's strip over the clock) are the cards' dark: over a post filling the screen, or
   on the dark theme. Floating, the theme's alone: the Day stands on the theme's ground either way, and a strip turning
   from the light to the near-black and back at every double tap was a change of colour the post never made, and turned
   in four steps of ~65 ms while the card moved, filmed Dec 1 */
function dayDark(fit: boolean) {
  return dayFloatOn() ? !lightApp() : !fit || !lightApp();
}

/* Floating: a move waits on its first pose till the page draws smoothly, then runs whole. Its first frames had the Day being
   laid and drawn under them (~300 ms at 60 ms a frame on the iPhone 17 Pro sim, Dec 1): the move's own clock already
   running, its first third stuttered. Now nothing is seen to change meanwhile (the picture lies on its tile as the tile,
   which takes the press), and once two frames come in on time every piece sets off together. At most this long */
/* (0: the hold is LEAD_MS, inside each move's keyframes. Waiting here paused the moves, and WebKit showed a paused move's
   reading as nothing for ~0.1 s, filmed Dec 1) */
const CALM_OPEN_MS = 0;
const CALM_CLOSE_MS = 0;
const CALM_GAP = 24;
function whenCalm(cap: number): Promise<void> {
  return new Promise((resolve) => {
    const t0 = performance.now();
    let last = -1;
    let calm = 0;
    const step = (now: number) => {
      if (last >= 0) calm = now - last < CALM_GAP ? calm + 1 : 0;
      last = now;
      if (calm >= 2 || now - t0 > cap) resolve();
      else requestAnimationFrame(step);
    };
    requestAnimationFrame(step);
  });
}

// the share of the Day's ground over the wall at `e` of the camera's way into the post (smooth at both ends)
function zoomGround(e: number, from = ZOOM_GROUND_FROM, span = ZOOM_GROUND_SPAN) {
  const k = clamp01((e - from) / span);
  return k * k * (3 - 2 * k);
}
/* (the way home thins the ground over more of its way than the way in takes it: over the way in's stretch, on the Day's
   curve, the whole wall came through in ~0.1 s mid-move and read as a flash, filmed Dec 1) */
const HOME_GROUND_FROM = 0.06;
const HOME_GROUND_SPAN = 0.68;

/* ?sdprobe (a test only): every frame the page drew through a move, timed, sent to the local server's log
   (/api/dev/probe, a server on this machine only: open the app as http://localhost:… in the Simulator) */
/* (kept for the tab's visit once asked: the Feed takes its address's asks off as it loads) ?sdslow=N (a test only): the
   floating Day's moves in and out N times as long, to see them frame by frame */
const testAsk = (name: string): string | null => {
  if (typeof window === 'undefined') return null;
  try {
    const asked = new RegExp(`[?&]${name}(?:=(\\d+))?\\b`).exec(window.location.search);
    if (asked) window.sessionStorage.setItem(`fm-${name}`, asked[1] ?? '1');
    return window.sessionStorage.getItem(`fm-${name}`);
  } catch {
    return null;
  }
};
const PROBING = testAsk('sdprobe') != null;
// (the stage's renders, timed: a probe's report says which fell inside its move)
const renderTimes: number[] = [];
const SLOW = Math.max(1, Math.min(20, Number(testAsk('sdslow')) || 1));
// ?sdoff=N (a test only, bits): 1 the wall's zoom left out, 2 the tag's flight, 4 the pages either side till landed,
// 8 the post's light till landed, 32 the glass out of the dock
const OFF = Number(testAsk('sdoff')) || 0;
// ?sddouble=N (a test only): two taps this many ms apart still count as a double tap (the Simulator's taps come slowly)
const DOUBLE_TAP_TEST = Number(testAsk('sddouble')) || 0;

function probeMove(name: string, total: number, extra?: Record<string, number>) {
  if (!PROBING) return;
  const times: number[] = [];
  const t0 = performance.now();
  const step = (now: number) => {
    times.push(now);
    if (now - t0 < total + 150) {
      requestAnimationFrame(step);
      return;
    }
    const gaps = times.slice(1).map((time, index) => time - times[index]);
    const report = {
      move: name,
      ...extra,
      ms: Math.round(now - t0),
      frames: gaps.length,
      worst: Math.round(Math.max(0, ...gaps)),
      over20: gaps.filter((gap) => gap > 20).length,
      over34: gaps.filter((gap) => gap > 34).length,
      gaps: gaps.map((gap) => Math.round(gap)),
      renders: renderTimes.filter((time) => time >= t0).map((time) => Math.round(time - t0)),
    };
    void fetch('/api/dev/probe', { method: 'POST', headers: { 'content-type': 'application/json' }, body: JSON.stringify(report) }).catch(() => undefined);
  };
  requestAnimationFrame(step);
}

/* The run's scroll set by script, and the snap it is on taken as WebKit's own: set while snapping is off, snapping back
   on after a layout. (Set with snapping on, WebKit kept the snap it had and, at its next layout (a day coming in, the
   grid moved under the Day), glided back to it by itself: the Day drifting a third of the way to the next post with no
   finger on it, filmed Nov 30, the "keeps scrolling" of before) */
function setScroll(scroller: HTMLElement, top: number) {
  scroller.style.scrollSnapType = 'none';
  void scroller.offsetHeight;
  scroller.scrollTop = top;
  void scroller.offsetHeight;
  scroller.style.scrollSnapType = '';
}
// the app in its light theme (the Day shown whole stands on the app's own surface, light or dark)
const lightApp = () => typeof document !== 'undefined' && !document.documentElement.classList.contains('dark');
const pageTop = (el: HTMLElement) => el.getBoundingClientRect().top + window.scrollY;

// the viewport's height as it is now (100dvh: what Safari leaves the page with its bars in)
const LIVE_PROBE = 'position:fixed;left:0;top:0;width:1px;height:100dvh;visibility:hidden;pointer-events:none';
function liveHeight(): number | undefined {
  if (typeof document === 'undefined') return undefined;
  const probe = document.createElement('div');
  probe.style.cssText = LIVE_PROBE;
  document.body.appendChild(probe);
  const height = probe.getBoundingClientRect().height;
  probe.remove();
  return height || undefined;
}

/* the screen's own foot: the home indicator's strip (env(safe-area-inset-bottom)), as tall as the phone keeps it. With no
   Safari bar under the page (the app on the home screen) the reading stands this far up, as the dock does, never on the
   screen's edge over the indicator (user, Dec 1: "in our pwa, the bottom bar now sits too low") */
function safeInset(side: 'top' | 'bottom'): number {
  if (typeof document === 'undefined') return 0;
  const probe = document.createElement('div');
  probe.style.cssText = `position:fixed;left:0;${side}:0;width:1px;height:env(safe-area-inset-${side});visibility:hidden;pointer-events:none`;
  document.body.appendChild(probe);
  const height = probe.getBoundingClientRect().height;
  probe.remove();
  return height || 0;
}
const safeFoot = () => safeInset('bottom');
/* and its head: the status bar's strip. In Safari the page runs on under the clock past the viewport (over, FeedStream's
   pageBeyond) and this is 0; on the home screen the page starts at the screen's top edge with the clock drawn over it,
   and only this says how tall that is (a post shown whole sat under the clock there, user Dec 1: "Pwa still not
   optimised") */
const safeHead = () => safeInset('top');
// (how far over the screen's foot the reading stands at the least: the dock's own 12 px over the indicator's strip)
const FOOT_CLEAR = 10;

// the faces of the posts round the one at rest, fetched ahead (the reading's row rolls in with its face already there)
const warmedFaces = new Set<string>();
function warmFace(url: string | null | undefined) {
  if (!url || warmedFaces.has(url)) return;
  warmedFaces.add(url);
  const image = new Image();
  image.decoding = 'async';
  image.src = url;
}

// every picture's own size, once seen (a page's picture is laid by it, so a pinch can carry it whole)
const naturals = new Map<string, Size>();

// the days whose posts the pages from `from` to `to` are (counted from the index, a loaded day by its posts)
function daysAround(index: StreamIndex, posts: ReadonlyMap<string, StreamPost[]>, from: number, to: number, also: string | null): string[] {
  const days: string[] = [];
  let at = 0;
  for (const entry of index.days) {
    const count = posts.get(entry.day)?.length ?? entry.count;
    if (at + count > from && at <= to) days.push(entry.day);
    at += count;
    if (at > to) break;
  }
  if (also && !days.includes(also)) days.push(also);
  return days;
}

/* ── a post shown whole: a card on the app's own surface, lit by its own colours ── */

/* the light it throws there, drawn in a canvas a quarter of the page's size and stretched by the browser (never a blur
   on the page: drawn once, it costs nothing as it moves): this many px across. (40 across, 30× under the phone's
   pixels, showed its texels as "dirty pixel blocks", user Nov 30: at 100 the light is smooth long before it is stretched) */
const GLOW_W = 100;
// the picture's colours averaged down to this many across first: no grain or block of it reaches the light
const GLOW_TINY = 12;
// its colours drawn this much larger than the card, so they reach on past its edges, then spread (canvas px: a box this
// far either way, each axis, three times over)
const GLOW_GROW = 1.08;
const GLOW_BLUR = 12;
/* its colours pushed this far toward full (a grey stays grey, a white white), laid this strongly round the card, and
   the whole surface tinted this much: on the light surface a light needs more of itself to be seen than on the dark
   (user, Nov 30: the first strong one "too hard", the softer one "not visible much" in light, "much better" in dark) */
// (an accent: the post's one colour, the same all round the card, a tenth softer than the first even one, user Nov 30)
const GLOW_LIGHT = { sat: 0.38, strength: 0.83, ambient: 0.05 };
const GLOW_DARK = { sat: 0.2, strength: 0.56, ambient: 0.06 };
// the page's top and foot back to the plain surface over this share of its height: page meets page on the surface alone
const GLOW_EDGE = 0.07;
// the light falls away to nothing this far over and under the card (px; a mask: the surface under it shows, and the next
// post's light under it, as one lifts off the other)
const GLOW_REACH = 130;

/* A blur drawn by hand (Safari's canvas has no filter): a box, the source laid over itself at every whole pixel along
   one axis within `radius`, as their average (the n-th laid at 1/n over the rest: exact, every layer opaque). Each axis
   in turn, three times over, gives a Gaussian's shape with no step in it (copies laid 4 px apart both ways at once drew
   the light in bands, Nov 30) */
function boxInto(target: CanvasRenderingContext2D, source: HTMLCanvasElement, radius: number, across: boolean, surface: string) {
  const { width, height } = target.canvas;
  target.globalCompositeOperation = 'source-over';
  target.globalAlpha = 1;
  target.fillStyle = surface;
  target.fillRect(0, 0, width, height);
  /* (the copy in place first, then one either side in turn: laid from the far left first, the first copy (laid whole)
     covered the left edge and missed the right, so near the canvas's edges the light sat heavy on the left and top and
     thin on the right and foot, user Dec 1 "way heavier on the left than the right") */
  for (let i = 0; i <= radius * 2; i += 1) {
    const d = i === 0 ? 0 : (i % 2 ? 1 : -1) * Math.ceil(i / 2);
    target.globalAlpha = 1 / (i + 1);
    target.drawImage(source, across ? d : 0, across ? 0 : d);
  }
  target.globalAlpha = 1;
}

function sheetOf(w: number, h: number, fill: string | null) {
  const canvas = document.createElement('canvas');
  canvas.width = w;
  canvas.height = h;
  const context = canvas.getContext('2d');
  if (context) {
    context.imageSmoothingEnabled = true;
    context.imageSmoothingQuality = 'high';
    if (fill) {
      context.fillStyle = fill;
      context.fillRect(0, 0, w, h);
    }
  }
  return [canvas, context] as const;
}

/* The light a post shown whole throws on the surface round it (the desktop Day's way: the surface stays solid, only its
   colours glow there; user Nov 30, the first halo "not enough, can barely even tell it"): the whole page, the surface
   tinted a little all over by the picture and strongly round where its card stands, its colours lifted, spread smooth,
   back to the plain surface at the page's top and foot. It is the page's own ground (.sd-lit), seen while the post is
   shown whole and coming in with the fingers through a pinch. Drawn, never read (the pictures come from another host) */
const Glow = memo(function Glow({ src, room, width, height }: { src: string; room: Box; width: number; height: number }) {
  const ref = useRef<HTMLCanvasElement | null>(null);
  useEffect(() => {
    const canvas = ref.current;
    if (!canvas || width < 1 || height < 1) return undefined;
    let alive = true;
    const image = new Image();
    image.decoding = 'async';
    image.src = src;
    const draw = () => {
      const w = image.naturalWidth;
      const h = image.naturalHeight;
      const context = canvas.getContext('2d');
      if (!alive || !w || !h || !context) return;
      if (!naturals.has(src)) naturals.set(src, { width: w, height: h });
      const s = GLOW_W / width;
      const cw = GLOW_W;
      const ch = Math.max(8, Math.round(height * s));
      const card = whole({ width: w, height: h }, room);
      const light = lightApp();
      const surface = getComputedStyle(document.documentElement).getPropertyValue('--fm-page').trim() || (light ? '#f4f7f9' : '#030303');
      /* its colours: the picture averaged down in two steps (one step from 1080 px samples a few pixels and keeps their
         grain) to a few across, lifted toward full (a 'saturation' blend: hue and lightness kept) */
      const tw = GLOW_TINY;
      const th = Math.max(2, Math.round((GLOW_TINY * h) / w));
      const [step, sc] = sheetOf(tw * 8, th * 8, null);
      const [pic, pc] = sheetOf(tw, th, null);
      if (!sc || !pc) return;
      sc.drawImage(image, 0, 0, tw * 8, th * 8);
      /* (its one colour: the picture averaged right down, then laid over the whole small copy, so the light is the same on
         every side of the card, never one corner's red heavy on one side and another's blue on the other, user Nov 30:
         "even across the card not heavy on one side… like an accent to the post") */
      /* (halved step by step down to one pixel, each step a true 2×2 average: one draw straight to 1×1 samples only the
         middle few pixels, so a teal post with a face in its middle glowed pink, Dec 1) */
      let one: HTMLCanvasElement = step;
      while (one.width > 1 || one.height > 1) {
        const [half, hc] = sheetOf(Math.max(1, Math.ceil(one.width / 2)), Math.max(1, Math.ceil(one.height / 2)), null);
        if (!hc) return;
        hc.drawImage(one, 0, 0, half.width, half.height);
        one = half;
      }
      pc.drawImage(one, 0, 0, tw, th);
      pc.globalCompositeOperation = 'saturation';
      const look = light ? GLOW_LIGHT : GLOW_DARK;
      pc.globalAlpha = look.sat;
      pc.fillStyle = '#ff0000';
      pc.fillRect(0, 0, tw, th);
      pc.globalCompositeOperation = 'source-over';
      pc.globalAlpha = 1;
      const pw = card.width * s * GLOW_GROW;
      const ph = card.height * s * GLOW_GROW;
      /* the page: the surface (opaque, so the hand blur's average is exact), tinted all over, the picture larger than
         its card where the card stands, spread: across, down, three times over */
      const [first, fc] = sheetOf(cw, ch, surface);
      const [mid, mc] = sheetOf(cw, ch, surface);
      if (!fc || !mc) return;
      fc.globalAlpha = look.ambient;
      fc.drawImage(pic, 0, 0, cw, ch);
      fc.globalAlpha = look.strength;
      fc.drawImage(pic, (card.left + card.width / 2) * s - pw / 2, (card.top + card.height / 2) * s - ph / 2, pw, ph);
      fc.globalAlpha = 1;
      canvas.width = cw;
      canvas.height = ch;
      context.imageSmoothingEnabled = true;
      context.imageSmoothingQuality = 'high';
      for (let pass = 0; pass < 3; pass += 1) {
        boxInto(mc, first, GLOW_BLUR, true, surface);
        boxInto(pass < 2 ? fc : context, mid, GLOW_BLUR, false, surface);
      }
      // (its top and foot taken back to nothing: the surface under it, the page's own colour, shows there alone)
      const edge = Math.max(2, Math.round(ch * GLOW_EDGE));
      context.globalCompositeOperation = 'destination-out';
      for (const [from, to] of [[0, edge], [ch, ch - edge]] as const) {
        const fall = context.createLinearGradient(0, from, 0, to);
        for (let k = 0; k <= 8; k += 1) {
          const t = k / 8;
          fall.addColorStop(t, `rgba(0,0,0,${(1 - t * t * (3 - 2 * t)).toFixed(3)})`);
        }
        context.fillStyle = fall;
        context.fillRect(0, Math.min(from, to), cw, edge);
      }
      context.globalCompositeOperation = 'source-over';
      // (over and under the card, gone to nothing smoothly: the light is laid over the surface, never a sheet of it)
      const stops: string[] = [];
      const fall = (from: number, to: number, rising: boolean) => {
        for (let k = 0; k <= 6; k += 1) {
          const t = k / 6;
          const e = t * t * (3 - 2 * t);
          stops.push(`rgba(0,0,0,${(rising ? e : 1 - e).toFixed(3)}) ${(from + (to - from) * t).toFixed(1)}px`);
        }
      };
      fall(card.top - GLOW_REACH, card.top + 24, true);
      fall(card.top + card.height - 24, card.top + card.height + GLOW_REACH, false);
      const mask = `linear-gradient(to bottom, ${stops.join(', ')})`;
      canvas.style.setProperty('-webkit-mask-image', mask);
      canvas.style.setProperty('mask-image', mask);
    };
    /* (always once it is decoded: already loaded (the card's own picture, cached) and drawn at once, Safari drew it blank
       into the canvas, and the colour lift's red fill landed on nothing: every post's light came out pink, Dec 1) */
    image.decode().then(draw, () => {
      if (image.complete && image.naturalWidth) draw();
    });
    return () => {
      alive = false;
    };
  }, [src, room, width, height]);
  return <canvas ref={ref} aria-hidden="true" className="sd-glow" />;
});

/* ── the floating Day (?day=float, Dec 1): the wall stays, frosted, the post lifted off it ── */

/* the post's one colour, read (the media proxy is this site's own: its pixels can be read; null where they can't): the
   colour most of the picture's colour is in, never the average of all of it. Its pixels sorted by hue, each weighed by
   how much colour it has, and the hue with the most (with its neighbours either side) taken as the mean of its own
   pixels. (The plain average took opposite colours out of each other: a pale blue dress on a beige wall came out grey,
   and its light a grey smudge round the card that read as a shadow, user Dec 1: "Glow is missing".) A picture with next
   to no colour anywhere keeps its plain average: a grey post still glows grey. (Its last figure: 1 where it is one of the
   picture's hues, 0 for that plain average) */
type PostColour = [number, number, number, 0 | 1];
const HUE_BINS = 12;
const GREY_CHROMA = 12;
const LEAST_COLOUR = 6;
function averageOf(image: HTMLImageElement): PostColour | null {
  const w = image.naturalWidth;
  const h = image.naturalHeight;
  if (!w || !h) return null;
  const [sheet, sc] = sheetOf(32, Math.max(2, Math.round((32 * h) / w)), null);
  if (!sc) return null;
  sc.drawImage(image, 0, 0, sheet.width, sheet.height);
  let data: Uint8ClampedArray;
  try {
    data = sc.getImageData(0, 0, sheet.width, sheet.height).data;
  } catch {
    return null;
  }
  const weight = new Float64Array(HUE_BINS);
  const sums = new Float64Array(HUE_BINS * 3);
  let r0 = 0;
  let g0 = 0;
  let b0 = 0;
  let n = 0;
  for (let i = 0; i < data.length; i += 4) {
    const r = data[i];
    const g = data[i + 1];
    const b = data[i + 2];
    r0 += r;
    g0 += g;
    b0 += b;
    n += 1;
    const max = Math.max(r, g, b);
    const c = max - Math.min(r, g, b);
    if (c < GREY_CHROMA) continue;
    let hue = max === r ? ((g - b) / c) % 6 : max === g ? (b - r) / c + 2 : (r - g) / c + 4;
    if (hue < 0) hue += 6;
    const bin = Math.floor((hue / 6) * HUE_BINS) % HUE_BINS;
    weight[bin] += c;
    sums[bin * 3] += r * c;
    sums[bin * 3 + 1] += g * c;
    sums[bin * 3 + 2] += b * c;
  }
  if (!n) return null;
  let best = -1;
  let most = 0;
  for (let k = 0; k < HUE_BINS; k += 1) {
    const around = weight[(k + HUE_BINS - 1) % HUE_BINS] + weight[k] + weight[(k + 1) % HUE_BINS];
    if (around > most) {
      most = around;
      best = k;
    }
  }
  if (best < 0 || most / n < LEAST_COLOUR) return [Math.round(r0 / n), Math.round(g0 / n), Math.round(b0 / n), 0];
  let R = 0;
  let G = 0;
  let B = 0;
  let total = 0;
  for (let k = best - 1; k <= best + 1; k += 1) {
    const j = (k + HUE_BINS) % HUE_BINS;
    R += sums[j * 3];
    G += sums[j * 3 + 1];
    B += sums[j * 3 + 2];
    total += weight[j];
  }
  return [Math.round(R / total), Math.round(G / total), Math.round(B / total), 1];
}

/* its light: the same hue, its colour lifted in proportion to what it has (a grey post glows near grey, never a hue
   made up from its faint tint), its lightness kept where light reads on the frost. On the light theme a hue of the
   picture's is never weaker than this, and never darker than that: a muted colour there, at the halo's strength over
   the light frost, was a darker patch round the card, a shadow, never light (user Dec 1, in the app on the home screen,
   light by default: "Glow is missing") */
const LIGHT_HUE_LEAST = 0.42;
const LIGHT_LEAST = 0.58;
function haloColour([r, g, b, hued]: PostColour, light: boolean): [number, number, number] {
  const R = r / 255;
  const G = g / 255;
  const B = b / 255;
  const max = Math.max(R, G, B);
  const min = Math.min(R, G, B);
  let hue = 0;
  const l = (max + min) / 2;
  const d = max - min;
  const sat = d === 0 ? 0 : d / (1 - Math.abs(2 * l - 1));
  if (d !== 0) {
    if (max === R) hue = ((G - B) / d) % 6;
    else if (max === G) hue = (B - R) / d + 2;
    else hue = (R - G) / d + 4;
    hue *= 60;
    if (hue < 0) hue += 360;
  }
  const S = Math.min(0.62, light && hued ? Math.max(LIGHT_HUE_LEAST, sat * 1.3) : sat * 1.3);
  const L = light ? Math.min(0.72, Math.max(LIGHT_LEAST, l)) : Math.min(0.6, Math.max(0.4, l));
  const c = (1 - Math.abs(2 * L - 1)) * S;
  const x = c * (1 - Math.abs(((hue / 60) % 2) - 1));
  const m = L - c / 2;
  const [r1, g1, b1] = hue < 60 ? [c, x, 0] : hue < 120 ? [x, c, 0] : hue < 180 ? [0, c, x] : hue < 240 ? [0, x, c] : hue < 300 ? [x, 0, c] : [c, 0, x];
  return [Math.round((r1 + m) * 255), Math.round((g1 + m) * 255), Math.round((b1 + m) * 255)];
}

// each picture's one colour, read once
const haloAverages = new Map<string, PostColour | null>();
// the halo reaches this far past the card's sides and over and under it (px), this strong where it meets the card
const HALO_X = 132;
const HALO_Y = 165;
/* (gentler, Dec 1: a vivid post's light was a red wall round it, "the shift looks too much" from post to post; the light
   is simply there with its post, no motion of its own, and never louder than the post. Then a touch more of it and a
   touch further, the light theme's the most, where it hardly showed: "up the glow intensity/spread. By like 10%… not so
   visible specially in light mode", Dec 1) */
const HALO_LIGHT = 0.41;
const HALO_DARK = 0.4;

/* The light a post floating whole throws on the frosted wall round it: one soft ellipse of its colour behind the card,
   the same all round it, fading to nothing (a gradient the browser draws: no canvas, nothing opaque, the frost under it) */
/* (a picture whose pixels can't be read, the media proxy sending it on to its store's own address, with no CORS there:
   many posts had no light at all, Dec 1. Its light is then the same soft ellipse at the same strength, its colour the
   picture's own average as the browser draws it: the picture halved to one pixel on a canvas never read back, that pixel
   stretched over the ellipse and lifted by a filter, the ellipse a mask. Not the whole view's Glow: a band of the
   picture's edge colours, much stronger, it made the light jump from post to post) */
function paintUnread(el: HTMLDivElement, image: HTMLImageElement, light: boolean, strength: number) {
  const [step, sc] = sheetOf(16, Math.max(2, Math.round((16 * image.naturalHeight) / image.naturalWidth)), null);
  if (!sc) return;
  sc.drawImage(image, 0, 0, step.width, step.height);
  let one: HTMLCanvasElement = step;
  while (one.width > 1 || one.height > 1) {
    const [half, hc] = sheetOf(Math.max(1, Math.ceil(one.width / 2)), Math.max(1, Math.ceil(one.height / 2)), null);
    if (!hc) return;
    hc.drawImage(one, 0, 0, half.width, half.height);
    one = half;
  }
  one.className = 'sd-halo-pixel';
  one.style.filter = light ? 'saturate(1.15) brightness(1.15)' : 'saturate(1.15)';
  /* (its strength on the pixel, never on the halo: the whole view's curtain animates the halo's own opacity to 1 as a post
     is uncovered, and a strength there was overruled, these posts' light at full on a swipe, Dec 1) */
  one.style.opacity = String(strength);
  el.replaceChildren(one);
}

const Halo = memo(function Halo({ src, room }: { src: string; room: Box }) {
  const ref = useRef<HTMLDivElement | null>(null);
  useEffect(() => {
    const el = ref.current;
    if (!el) return undefined;
    let alive = true;
    const image = new Image();
    image.decoding = 'async';
    image.src = src;
    const draw = () => {
      const w = image.naturalWidth;
      const h = image.naturalHeight;
      if (!alive || !w || !h) return;
      if (!naturals.has(src)) naturals.set(src, { width: w, height: h });
      const average = haloAverages.has(src) ? haloAverages.get(src)! : averageOf(image);
      haloAverages.set(src, average);
      const light = lightApp();
      const card = whole({ width: w, height: h }, room);
      const rx = card.width / 2 + HALO_X;
      const ry = card.height / 2 + HALO_Y;
      const from = Math.min(card.width / 2 / rx, card.height / 2 / ry);
      const strength = light ? HALO_LIGHT : HALO_DARK;
      const box = { left: `${card.left - HALO_X}px`, top: `${card.top - HALO_Y}px`, width: `${card.width + HALO_X * 2}px`, height: `${card.height + HALO_Y * 2}px` };
      if (!average) {
        const mask = [`#000 ${(from * 100).toFixed(1)}%`];
        for (let k = 1; k <= 6; k += 1) {
          const t = k / 6;
          mask.push(`rgb(0 0 0 / ${(1 - t * t * (3 - 2 * t)).toFixed(3)}) ${((from + (1 - from) * t) * 100).toFixed(1)}%`);
        }
        const fade = `radial-gradient(closest-side, ${mask.join(', ')})`;
        Object.assign(el.style, box, { background: 'none', opacity: '', maskImage: fade, webkitMaskImage: fade });
        paintUnread(el, image, light, strength);
        el.dataset.lit = '';
        if (!reducedMotion()) el.animate([HALO_BLEED, {}], { duration: HALO_FADE_MS, easing: HALO_FADE_EASE });
        return;
      }
      const [r, g, b] = haloColour(average, light);
      const stops = [`rgb(${r} ${g} ${b} / ${strength}) 0%`, `rgb(${r} ${g} ${b} / ${strength}) ${(from * 100).toFixed(1)}%`];
      for (let k = 1; k <= 6; k += 1) {
        const t = k / 6;
        const e = 1 - t * t * (3 - 2 * t);
        stops.push(`rgb(${r} ${g} ${b} / ${(strength * e).toFixed(3)}) ${((from + (1 - from) * t) * 100).toFixed(1)}%`);
      }
      el.replaceChildren();
      Object.assign(el.style, box, { background: `radial-gradient(closest-side, ${stops.join(', ')})`, opacity: '', maskImage: '', webkitMaskImage: '' });
      /* (drawn: it comes up from nothing on its own clock, never there at once, drawn before the first frame (a picture
         already decoded) included, which no transition would have shown) */
      el.dataset.lit = '';
      if (!reducedMotion()) el.animate([HALO_BLEED, {}], { duration: HALO_FADE_MS, easing: HALO_FADE_EASE });
    };
    image.decode().then(draw, () => {
      if (image.complete && image.naturalWidth) draw();
    });
    return () => {
      alive = false;
    };
  }, [src, room]);
  return <div ref={ref} aria-hidden="true" className="sd-halo" />;
});

// whole or filling the screen: the reader's choice, kept (every post, and the next time the Day opens)
const WHOLE_KEY = 'fm-day-whole';
function readWhole(): boolean {
  try {
    return window.localStorage.getItem(WHOLE_KEY) === '1';
  } catch {
    return false;
  }
}
function writeWhole(on: boolean) {
  try {
    if (on) window.localStorage.setItem(WHOLE_KEY, '1');
    else window.localStorage.removeItem(WHOLE_KEY);
  } catch {
    /* (private mode: kept for this visit only) */
  }
}

/* ── the bar's buttons (under it, uncovered as it is slid): a mark and its word, the same face on the outline and in the fill ── */
function ActFace({ mark, word }: { mark: ReactNode; word: string }) {
  return (
    <span className="sd-act-face">
      {mark}
      <span className="sd-act-word">{word}</span>
    </span>
  );
}

/* the way home's arrow, the hero of its move: a heavy shaft and head, drawn back (its shaft growing from a stub) as the bar
   is slid off it, and fired out of the block the way it points as the swipe is taken (dayStage.css; DayStage confirm) */
function BackMark() {
  return (
    <span className="sd-arrow" aria-hidden="true">
      <i className="sd-arrow-shaft" />
      <svg className="sd-arrow-head" viewBox="0 0 16 28" width="16" height="28" fill="none" stroke="currentColor" strokeWidth="5" strokeLinecap="square" strokeLinejoin="miter">
        <path d="M13 3 3.5 14 13 25" />
      </svg>
    </span>
  );
}

function MoreMarks() {
  return (
    <span className="sd-act-mark">
      <svg data-mark="play" viewBox="0 0 24 24" width="34" height="34" fill="currentColor" aria-hidden="true">
        <path d="M6.5 3.5v17l14-8.5z" />
      </svg>
      <svg data-mark="stop" viewBox="0 0 24 24" width="34" height="34" fill="currentColor" aria-hidden="true">
        <rect x="5" y="5" width="14" height="14" />
      </svg>
      <svg data-mark="slides" viewBox="0 0 24 24" width="34" height="34" fill="currentColor" aria-hidden="true">
        <rect x="2.5" y="5" width="13" height="14" />
        <rect x="17.5" y="7" width="4" height="10" />
      </svg>
    </span>
  );
}

/* ── a page ── */

// a page's preview clip (a reel's, only when asked for now) and a carousel's video slides start this long after they are
// laid: a moment, so the frame that lays them is not the one a video starts decoding on, but snappy (user, Dec 1)
const PLAY_AFTER_MS = 60;

/* A reel's preview, over its cover, while its page is the one at rest: muted, inline, looping; shown from its first
   drawn frame (until then the cover is what shows), and let go of (its decoder too) as the post goes */
function Preview({ id, src }: { id: string; src: string }) {
  const ref = useRef<HTMLVideoElement | null>(null);
  useEffect(() => {
    const video = ref.current;
    if (!video) return undefined;
    let alive = true;
    const reveal = () => {
      if (alive) video.dataset.playing = '';
    };
    const onPlaying = () => {
      const onFrame = (video as HTMLVideoElement & { requestVideoFrameCallback?: (callback: () => void) => number }).requestVideoFrameCallback;
      if (typeof onFrame === 'function') onFrame.call(video, reveal);
      else reveal();
    };
    let release: (() => void) | null = null;
    const timer = window.setTimeout(() => {
      release = claimPlayback(id, () => video.pause());
      video.addEventListener('playing', onPlaying);
      // (muted as a property and an attribute before play(): what iOS checks to let it play inline on its own)
      video.muted = true;
      video.defaultMuted = true;
      video.setAttribute('muted', '');
      video.src = src;
      video.play()?.catch(() => undefined);
    }, PLAY_AFTER_MS);
    return () => {
      alive = false;
      window.clearTimeout(timer);
      video.removeEventListener('playing', onPlaying);
      release?.();
      video.pause();
      delete video.dataset.playing;
      video.removeAttribute('src');
      video.load();
    };
  }, [id, src]);
  return <video ref={ref} className="sd-video" muted playsInline loop preload="auto" disablePictureInPicture disableRemotePlayback aria-hidden="true" tabIndex={-1} />;
}

/* A carousel's slides, sideways in the browser's own scroll (one a swipe), over its cover: the first slide is the cover
   again, sharper once it has loaded. Its dots say which is showing (set from the scroll, never a render). A video slide
   plays while it shows. Every slide on a card the cover's own box and corners (Instagram crops a carousel's slides to
   its first's shape): shown whole, square slides over a round cover read as another thing (Dec 1). A slide shows once
   it is whole and decoded, never drawn as it comes in (the first came in half sharp, half blocks, filmed Dec 1), the
   cover under the first meanwhile; the next two are fetched as one comes to show */
function Slides({ post, dots, box, go }: { post: StreamPost; dots: number; box: Box | null; go: number }) {
  const trackRef = useRef<HTMLDivElement | null>(null);
  const dotsRef = useRef<HTMLSpanElement | null>(null);
  const wholeDotsRef = useRef<HTMLSpanElement | null>(null);
  const slides = post.slides;
  useEffect(() => {
    const track = trackRef.current;
    if (!track) return undefined;
    let frame = 0;
    let shown = -1;
    let release: (() => void) | null = null;
    const show = () => {
      frame = 0;
      const at = Math.max(0, Math.min(slides.length - 1, Math.round(track.scrollLeft / Math.max(1, track.clientWidth))));
      if (at === shown) return;
      shown = at;
      for (const row of [dotsRef.current, wholeDotsRef.current]) row?.querySelectorAll<HTMLElement>('i').forEach((dot, index) => dot.toggleAttribute('data-on', index === at));
      // (the next two on their way before a swipe brings them)
      track.querySelectorAll<HTMLImageElement>('img[loading="lazy"]').forEach((img) => {
        if (Number(img.dataset.slide) <= at + 2) img.loading = 'eager';
      });
      // (only the video slide showing plays)
      release?.();
      release = null;
      track.querySelectorAll<HTMLVideoElement>('video').forEach((video) => {
        if (Number(video.dataset.slide) === at) {
          release = claimPlayback(`${post.key}:${at}`, () => video.pause());
          video.muted = true;
          video.play()?.catch(() => undefined);
        } else video.pause();
      });
    };
    const onScroll = () => {
      if (!frame) frame = requestAnimationFrame(show);
    };
    const timer = window.setTimeout(show, PLAY_AFTER_MS);
    track.addEventListener('scroll', onScroll, { passive: true });
    return () => {
      window.clearTimeout(timer);
      if (frame) cancelAnimationFrame(frame);
      track.removeEventListener('scroll', onScroll);
      release?.();
      track.querySelectorAll<HTMLVideoElement>('video').forEach((video) => video.pause());
    };
  }, [post.key, slides.length]);
  /* (the bar slid to the left: on to the next slide, by the browser's own scroll, once that slide is decoded; from the last,
     back to the first) */
  useEffect(() => {
    const track = trackRef.current;
    if (!go || !track) return undefined;
    let alive = true;
    const wide = Math.max(1, track.clientWidth);
    const next = (Math.round(track.scrollLeft / wide) + 1) % slides.length;
    const img = track.querySelector<HTMLImageElement>(`img[data-slide="${next}"]`);
    const move = () => {
      if (alive) track.scrollTo({ left: next * wide, behavior: reducedMotion() ? 'auto' : 'smooth' });
    };
    if (img && img.dataset.ready == null) {
      img.loading = 'eager';
      img.decode().then(move, move);
    } else move();
    return () => {
      alive = false;
    };
  }, [go, slides.length]);
  return (
    <>
      <div ref={trackRef} className="sd-slides">
        {slides.map((slide, index) => (
          <div key={slide.role} className="sd-slide">
            <span className="sd-slide-card" style={box ? { left: box.left, top: box.top, width: box.width, height: box.height } : undefined}>
              {slide.video ? (
                // (from a moment in: iOS draws that frame for a video that hasn't played, where it drew nothing)
                <video data-slide={index} src={`${mediaProxyUrl(post.key, slide.role)}#t=0.001`} muted playsInline loop preload="metadata" disablePictureInPicture disableRemotePlayback aria-hidden="true" tabIndex={-1} />
              ) : (
                // eslint-disable-next-line @next/next/no-img-element -- the stable media proxy, not a static asset
                <img
                  data-slide={index}
                  src={mediaProxyUrl(post.key, slide.role)}
                  alt=""
                  draggable={false}
                  decoding="async"
                  loading="eager"
                  onLoad={(event) => {
                    const img = event.currentTarget;
                    const ready = () => {
                      img.dataset.ready = '';
                    };
                    img.decode().then(ready, ready);
                  }}
                />
              )}
            </span>
          </div>
        ))}
      </div>
      <span ref={dotsRef} aria-hidden="true" className="sd-dots" style={{ bottom: dots }}>
        {slides.map((slide, index) => (
          <i key={slide.role} data-on={index === 0 ? '' : undefined} />
        ))}
      </span>
      {/* (shown whole: the dots on the card's own foot, on a box laid with the slides': under it on the ground, they floated
          over the next post as the card lifted off, filmed Dec 1) */}
      <span aria-hidden="true" className="sd-slide-card sd-dots-card" style={box ? { left: box.left, top: box.top, width: box.width, height: box.height } : undefined}>
        <span ref={wholeDotsRef} className="sd-dots">
          {slides.map((slide, index) => (
            <i key={slide.role} data-on={index === 0 ? '' : undefined} />
          ))}
        </span>
      </span>
    </>
  );
}

// a page's live parts: a reel's preview, a carousel's slides (the page at rest and the ones either side of it)
type PageProps = { place: number; count: number; height: number; width: number; post: StreamPost | null; fit: boolean; room: Box; near: boolean; go: number; playing: boolean; dots: number; glow: boolean; here: boolean; under: number };

/* A page: its light (.sd-lit) and its post (.sd-pg), one over the other in its box. Filling the screen, the box's foot is
   the page's place and the posts lie one under another, moving together. Shown whole, both are pinned at the top of
   the run (sticky), every post's light under every post: the post in view lifts off the next, which waits in the frame
   above the reading (user, Nov 30: "the curtain reveal from within frame above percentage… not from down every time").
   The scroll itself fades the next post and the lights in and out (dayStage.css), no script while it moves */
const Page = memo(function Page({ place, count, height, width, post, fit, room, near, go, playing, dots, glow, here, under }: PageProps) {
  const src = post?.thumbnailUrl ?? null;
  const imgRef = useRef<HTMLImageElement | null>(null);
  // (decoded as it is laid, a page or two off: a swipe never brings on a picture still being decoded)
  useEffect(() => {
    imgRef.current?.decode?.().catch(() => undefined);
  }, [src]);
  const natural = src ? naturals.get(src) ?? null : null;
  const drawn = natural ? (fit ? whole(natural, room) : cover(natural, { left: 0, top: 0, width, height })) : null;
  const slides = Boolean(post && near && post.slides.length > 1);
  const preview = Boolean(post && playing && post.previewUrl && post.slides.length <= 1);
  return (
    <div
      className="sd-w"
      data-page={place}
      data-here={here ? '' : undefined}
      style={{ height: (place + 1) * height, '--sd-in': `${(place - 1) * height}px`, '--sd-at': `${place * height}px`, '--sd-out': `${(place + 1) * height}px`, '--sd-s0': under.toFixed(4) } as CSSProperties}
    >
      {/* shown whole: the light it throws on the surface round it (laid either way, seen only whole) */}
      <div className="sd-lit" style={{ height, zIndex: count - place }}>{src && glow ? (dayFloatOn() ? <Halo src={src} room={room} /> : <Glow src={src} room={room} width={width} height={height} />) : null}</div>
      <div className="sd-pg" style={{ height, zIndex: count * 2 - place }}>
        {/* (what the scroll alone moves, shown whole: the next post coming up from under the one lifting off; its own
            layer, never one a move or a finger animates: on one the moves animate, it put them off WebKit's fast path) */}
        <div className="sd-reveal">
          {/* (and, lifting off, going back a little as it goes: its own layer, the coming up's is the one round it) */}
          <div className="sd-leave">
          <div className="sd-clip">
            <div className="sd-in">
              {src ? (
                /* (the card: its box laid by the picture's own size, its corners rounded by clipping the picture, never on
                   the picture: a picture with rounded corners was painted, and painted again at every new scale under the
                   fingers, 55–70 ms a frame filmed Nov 30, where a plain one is handed to the screen as it is) */
                <span className="sd-card" data-fit={fit ? '' : undefined} style={drawn ? { left: drawn.left, top: drawn.top, width: drawn.width, height: drawn.height } : undefined}>
                  {/* eslint-disable-next-line @next/next/no-img-element -- the stable media proxy, not a static asset */}
                  <img
                    ref={imgRef}
                    className="sd-img"
                    src={src}
                    alt=""
                    draggable={false}
                    decoding="async"
                    onLoad={(event) => {
                      const img = event.currentTarget;
                      const card = img.parentElement;
                      if (!img.naturalWidth || !card) return;
                      const size = naturals.get(src) ?? { width: img.naturalWidth, height: img.naturalHeight };
                      naturals.set(src, size);
                      // (laid by its own size now, as React would lay it: the same picture, nothing seen to move)
                      const box = card.dataset.fit != null ? whole(size, room) : cover(size, { left: 0, top: 0, width, height });
                      const laid = { left: `${box.left}px`, top: `${box.top}px`, width: `${box.width}px`, height: `${box.height}px` };
                      Object.assign(card.style, laid);
                      // (a carousel's slides on the cover's own box)
                      card.parentElement?.querySelectorAll<HTMLElement>('.sd-slide-card').forEach((slide) => Object.assign(slide.style, laid));
                    }}
                  />
                </span>
              ) : null}
              {preview && post?.previewUrl ? <Preview id={post.key} src={post.previewUrl} /> : null}
              {slides && post ? <Slides post={post} dots={dots} box={drawn} go={go} /> : null}
            </div>
          </div>
          </div>
        </div>
      </div>
    </div>
  );
});

/* Every post's snap point, laid once for the stage's life (a list that changes under WebKit moves the snap it remembers
   by its place in the list: rebuilt round the post at every rest, a flick after it coasted on through post after post,
   user Nov 30 "the feed keeps scrolling endlessly") */
const Marks = memo(function Marks({ count, height }: { count: number; height: number }) {
  const marks = [];
  for (let place = 0; place < count; place += 1) marks.push(<div key={place} className="sd-mark" style={{ top: place * height }} />);
  return <>{marks}</>;
});

/* ── the stage ── */

function DayStage({ ref, start, scope, index, feeders, size, host, page, tileOf, placeTile, onClosed, onFeeder, onBack, home = 'Week' }: DayStageProps) {
  // (?sdprobe: every commit of the stage, timed)
  useIsoLayoutEffect(() => {
    if (PROBING) renderTimes.push(performance.now());
  });
  const over = size.insets.over ?? 0;
  const under = size.insets.under ?? 0;
  const screen = size.insets.screen ?? size.height;
  const W = size.width;
  // one page: the whole screen, under the clock and round the toolbar
  const P = Math.round(over + screen + under);

  const stageRef = useRef<HTMLDivElement | null>(null);
  const groundRef = useRef<HTMLDivElement | null>(null);
  const scrollRef = useRef<HTMLDivElement | null>(null);
  const bandRef = useRef<DayBandHandle | null>(null);
  const pillRef = useRef<HTMLSpanElement | null>(null);
  const detailRef = useRef<HTMLDivElement | null>(null);
  const dockRef = useRef<HTMLDivElement | null>(null);
  const [detailHost, setDetailHost] = useState<HTMLDivElement | null>(null);
  // (the reading's foot)
  const bandFootRef = useRef(0);
  const cueRef = useRef<HTMLSpanElement | null>(null);

  // where the stage stands in the host (the screen where the page stood as it opened)
  const [top] = useState(() => Math.round(window.scrollY - over - pageTop(host)));
  // the page the window of pages is laid round (set at rest), and where the days are wanted round (the reel's run)
  const [at, setAt] = useState<number | null>(null);
  const [dataAt, setDataAt] = useState<number | null>(null);
  // shown whole (true) or filling the screen: the reader's choice, kept
  const [fit, setFit] = useState(readWhole);
  const fitRef = useRef(fit);
  fitRef.current = fit;
  // the way in over (a reel's preview plays and a carousel's slides are laid from then)
  const [landed, setLanded] = useState(false);
  // (the post whose slides are laid, the reel whose preview plays, and a count that moves a carousel on a slide each time)
  const [slidesFor, setSlidesFor] = useState<string | null>(null);
  const [playFor, setPlayFor] = useState<string | null>(null);
  const [slideGo, setSlideGo] = useState<{ key: string; n: number } | null>(null);
  // (the curtain just laid: the posts either side kept hidden a few frames, till the scroll's animations have them)
  const curtainFreshRef = useRef(false);
  // (where a slide home left the % on the post's frame, for the way home to fly it on from there)
  const flyFromRef = useRef<{ x: number; y: number; s: number; plate: number } | null>(null);
  const markNearRef = useRef<(place: number) => void>(() => undefined);
  const playForRef = useRef<string | null>(null);
  playForRef.current = playFor;
  // (armed: laid unseen while a press only holds; opened at the long press)
  const [reel, setReel] = useState<{ at: number; from: ReelRect; ratio: number; anchor: number; armed: boolean } | null>(null);
  // the post in view as the finger leaves it (live, as it scrolls), the one it rests on, and its key
  const liveRef = useRef(0);
  const restRef = useRef(0);
  const keyRef = useRef<string | null>(start.key);
  const movingRef = useRef(true);
  const closingRef = useRef(false);
  const restingRef = useRef(false);
  const fingerRef = useRef(false);
  const poseRef = useRef<Pose | null>(null);
  // (a pull on the reading let go far enough: the way home starts from it, the wall as it is, the reading where it was)
  const pulledRef = useRef(false);
  // (the way home asked for by the bar's back: its first pose held only a moment)
  const quickRef = useRef(false);
  const pullShiftRef = useRef(0);
  // (the bar's own sideways scroller: the reading on its seat, its buttons under it either side)
  const barRef = useRef<HTMLDivElement | null>(null);
  // (a pull's paused animations, let go of by the way home in the task its own animations start: see close())
  const scrubRef = useRef<(() => void) | null>(null);
  const animsRef = useRef<Animation[]>([]);
  const timersRef = useRef<number[]>([]);
  const hiddenTileRef = useRef<HTMLElement | null>(null);
  const swallowRef = useRef(0);
  /* floating: one entry in the browser's history while the Day is up, so Safari's own edge swipe (and its back) closes
     it; after the edge swipe Safari has already shown the grid sliding in, so the Day goes at once, no move of its own */
  const histRef = useRef({ pushed: false, ignore: 0 });
  const instantRef = useRef(false);
  const onBackRef = useRef(onBack);
  onBackRef.current = onBack;
  const onClosedRef = useRef(onClosed);
  onClosedRef.current = onClosed;
  const feedersRef = useRef(feeders);
  feedersRef.current = feeders;

  /* ── the posts ── */

  const postsRef = useRef<ReadonlyMap<string, StreamPost[]>>(new Map());
  const startGuess = useMemo(() => {
    if (!start.day) return 0;
    let n = 0;
    for (const entry of index.days) {
      if (entry.day === start.day) return n;
      n += postsRef.current.get(entry.day)?.length ?? entry.count;
    }
    return 0;
  }, [index, start.day]);
  const centre = dataAt ?? at ?? startGuess;
  const wantDays = daysAround(index, postsRef.current, centre - DAYS_AROUND, centre + DAYS_AROUND, start.day);
  const livePosts = useDayPosts(scope, wantDays, { loaded: true });
  /* (what the pages are laid from holds still while a finger or a move has them: a day coming in mid-swipe with more or
     fewer posts than its index said would move the post in view to another place) */
  const heldRef = useRef(livePosts);
  if (restingRef.current && !movingRef.current) heldRef.current = livePosts;
  const posts = heldRef.current;
  postsRef.current = posts;

  const [live, setLive] = useState(liveHeight);
  const [safe, setSafe] = useState(safeFoot);
  const [clock, setClock] = useState(safeHead);
  useLayoutEffect(() => {
    const read = () => {
      const now = liveHeight();
      if (now) setLive((was) => (was != null && Math.abs(was - now) < 0.5 ? was : now));
      const strip = safeFoot();
      setSafe((was) => (Math.abs(was - strip) < 0.5 ? was : strip));
      const bar = safeHead();
      setClock((was) => (Math.abs(was - bar) < 0.5 ? was : bar));
    };
    window.addEventListener('resize', read);
    return () => window.removeEventListener('resize', read);
  }, []);
  const insets = useMemo(() => (live ? { ...size.insets, live } : size.insets), [size.insets, live]);
  const layout = useMemo(
    () => computeLayout({ mode: 'today', days: index.days, posts, width: size.width, height: size.height, insets, wide: false }),
    [index, posts, size.width, size.height, insets],
  );
  const layoutRef = useRef(layout);
  layoutRef.current = layout;
  const count = layout.items.length;
  const startAt = useMemo(() => (start.key ? layout.byPost.get(start.key) ?? startGuess : startGuess), [layout, start.key, startGuess]);
  const centreAt = at ?? startAt;

  const postAt = useCallback((place: number): StreamPost | null => {
    const item = layoutRef.current.items[place];
    return item?.day ? postsRef.current.get(item.day)?.[item.slot] ?? null : null;
  }, []);
  const keyAt = useCallback((place: number) => layoutRef.current.items[place]?.postKey ?? null, []);

  /* the reading's foot (clear of Safari's bar, as the screen is now, and with no bar, as in the app on the home screen, clear
     of the home indicator as the dock is), and the room a post shown whole is centred in */
  const screenFoot = over + (live ?? size.height);
  const bandFoot = Math.max(0, P - screenFoot, safe > 0 ? safe + FOOT_CLEAR : 0) + BAND_ABOVE;
  useLayoutEffect(() => {
    bandFootRef.current = bandFoot;
  });
  // (clear of the clock: the page past the viewport in Safari, the status bar's strip on the home screen)
  const clear = Math.max(over, clock);
  // (the card's caption: the room over the bar, under the status bar and a strip of the post, less the card's other rows)
  const capMax = Math.max(84, Math.round(P - (bandFoot - PILL_BELOW) - pillTall() - DETAIL_GAP - clear - DETAIL_TOP_ROOM - DETAIL_ROWS_H));
  const room = useMemo<Box>(() => {
    const roomTop = clear + WHOLE_GAP;
    // (floating, the reading's glass stands whole under the card too: the card clears the glass, not only its words)
    const roomFoot = P - bandFoot - (dayFloatOn() ? Math.max(BAND_TALL, pillTall() - PILL_BELOW) : BAND_TALL) - WHOLE_GAP;
    return { left: WHOLE_SIDE, top: roomTop, width: W - WHOLE_SIDE * 2, height: Math.max(120, roomFoot - roomTop) };
  }, [clear, P, bandFoot, W]);

  const stage = () => stageRef.current;
  const pageAt = useCallback((place: number) => stageRef.current?.querySelector<HTMLElement>(`.sd-w[data-page="${place}"]`) ?? null, []);


  /* ── the stage kept over the screen as the page moves under it ── */

  const pin = useCallback(() => {
    const el = stageRef.current;
    if (!el) return;
    el.style.top = `${Math.round(window.scrollY - over - pageTop(host))}px`;
  }, [host, over]);
  useEffect(() => {
    window.addEventListener('scroll', pin, { passive: true });
    return () => window.removeEventListener('scroll', pin);
  }, [pin]);

  /* (kept over the screen every frame of a move in or out: the page under it settles as it goes (its header, the grid
     laid for the view it goes back to), and the stage, put by the page's scroll alone, was left off the screen: the
     screen blank for ~170 ms before the way home, filmed Nov 30) */
  const followRef = useRef(0);
  const follow = useCallback(() => {
    cancelAnimationFrame(followRef.current);
    const step = () => {
      pin();
      if (movingRef.current || closingRef.current) followRef.current = requestAnimationFrame(step);
    };
    followRef.current = requestAnimationFrame(step);
  }, [pin]);

  // the page put somewhere under the stage (its tile brought on screen): the stage put back over the screen at once
  const movePage = useCallback((y: number) => {
    markScrollJump('keep', 260);
    window.scrollTo(0, y);
    pin();
  }, [pin]);

  /* ?sddebug (a test only): the stage's measures on screen, for a phone where nothing else can read them */
  useEffect(() => {
    if (!/[?&]sddebug\b/.test(window.location.search)) return undefined;
    const out = document.createElement('pre');
    out.style.cssText = 'position:fixed;left:6px;top:110px;z-index:2147483647;margin:0;padding:6px 8px;border-radius:8px;background:rgba(0,0,0,.78);color:#0f0;font:600 10px/1.35 ui-monospace,monospace;pointer-events:none;white-space:pre';
    document.body.appendChild(out);
    const timer = window.setInterval(() => {
      const el = stageRef.current;
      const col = el?.querySelector<HTMLElement>('.st-day-band-col');
      const rect = el?.getBoundingClientRect();
      const band = col?.getBoundingClientRect();
      const vv = window.visualViewport;
      out.textContent = [
        `scrollY ${Math.round(window.scrollY)} inner ${window.innerHeight} vv ${Math.round(vv?.height ?? 0)}@${Math.round(vv?.offsetTop ?? 0)}`,
        `over ${over} under ${under} screen ${screen} live ${live} P ${P}`,
        `stage top ${rect ? Math.round(rect.top) : '-'} h ${rect ? Math.round(rect.height) : '-'} css ${el?.style.top}`,
        `band ${band ? `${Math.round(band.top)}..${Math.round(band.bottom)}` : '-'} foot ${bandFoot}`,
        `deck ${Math.round(scrollRef.current?.scrollTop ?? 0)} live ${liveRef.current} key ${keyRef.current?.slice(0, 8) ?? '-'}`,
        `html ${document.documentElement.style.overflow || '-'} moving ${movingRef.current} rest ${restingRef.current}`,
      ].join('\n');
    }, 400);
    return () => {
      window.clearInterval(timer);
      out.remove();
    };
  }, [over, under, screen, live, P, bandFoot]);

  /* ?jank=N (a test only): the main thread held busy N ms in every 250, to see what goes on without it */
  useEffect(() => {
    const asked = /[?&]jank=(\d+)/.exec(window.location.search);
    if (!asked) return undefined;
    const busy = Math.min(240, Number(asked[1]) || 0);
    const timer = window.setInterval(() => {
      const until = performance.now() + busy;
      while (performance.now() < until) {
        /* held */
      }
    }, 250);
    return () => window.clearInterval(timer);
  }, []);

  /* ── moves ── */

  const later = useCallback((fn: () => void, wait: number) => {
    timersRef.current.push(window.setTimeout(fn, wait));
  }, []);
  const stopMoves = useCallback(() => {
    animsRef.current.forEach((animation) => animation.cancel());
    animsRef.current = [];
    timersRef.current.forEach((timer) => window.clearTimeout(timer));
    timersRef.current = [];
  }, []);
  const animate = useCallback((el: Element | null, frames: Keyframe[], duration: number) => {
    if (!el) return null;
    const animation = el.animate(frames, { duration, easing: 'linear', fill: 'both' });
    animsRef.current.push(animation);
    return animation;
  }, []);
  const showTile = useCallback(() => {
    const tile = hiddenTileRef.current;
    hiddenTileRef.current = null;
    if (tile) tile.style.visibility = '';
  }, []);
  const hideTile = useCallback((tile: HTMLElement | null) => {
    if (hiddenTileRef.current && hiddenTileRef.current !== tile) showTile();
    if (!tile) return;
    hiddenTileRef.current = tile;
    tile.style.visibility = 'hidden';
  }, [showTile]);
  // the reading and, over a post filling the screen, its glass: in and out together
  // (floating, the glass is the reading's in both views: the dock's own, the one thing in the Day's foot)
  const readings = useCallback(() => [stageRef.current?.querySelector<HTMLElement>('[data-day-band]') ?? null, fitRef.current && !dayFloatOn() ? null : pillRef.current].filter((node): node is HTMLElement => node != null), []);

  /* ── floating: the camera into the post, the tag, and the dock the reading comes out of ── */

  /* The way in is the camera going into the post (user, Dec 1: "zooming into the post, like the whole rest of the post
     goes out of frame… it feels the post stayed the same, everything else around it moved"): the wall (the Feed's own
     page, beside the stage) carries, on every sampled frame, the very transform that takes its tile's picture to where the
     Day's picture is, so the post and the wall round it are one surface; the neighbours leave past the screen's edges and
     the Day's ground comes over the rest. Gone home, it is the same move backwards. Between the two the wall is as it
     was, under the ground (never held zoomed while the Day is up). Boxes in the stage's px; `tilePic` the tile's picture
     as drawn with the wall at rest */
  const zoomRef = useRef<Animation | null>(null);
  const zoomHome = useCallback(() => {
    zoomRef.current?.cancel();
    zoomRef.current = null;
    const wall = page();
    if (wall) wall.style.transformOrigin = '';
  }, [page]);
  const zoomWall = useCallback((tilePic: Box, from: Box, to: Box, total: number) => {
    zoomHome();
    const wall = page();
    const st = stageRef.current?.getBoundingClientRect();
    if (!wall || !st || tilePic.width < 1 || reducedMotion() || OFF & 1) return;
    const box = wall.getBoundingClientRect();
    wall.style.transformOrigin = `${px(tilePic.left + st.left - box.left)}px ${px(tilePic.top + st.top - box.top)}px`;
    zoomRef.current = wall.animate(sampled(LEAD_MS, total, (t) => {
      const pic = lerpBox(from, to, dayCurve(t));
      return { transform: `translate3d(${px(pic.left - tilePic.left)}px, ${px(pic.top - tilePic.top)}px, 0px) scale(${k5(pic.width / tilePic.width)})` };
    }), { duration: total, easing: 'linear', fill: 'forwards' });
  }, [page, zoomHome]);

  /* The tag between its tile's corner and the reading's number: one copy, drawn at the reading's size (only ever scaled
     down, so sharp), on a straight line on the move's clock, the same ink at both ends (user, Dec 1: "the top % shift from
     white to black"); its glass goes as it rises over the picture, and comes back round it as it comes down onto its
     tile. The reading's own figures are hidden while it flies (the tile is, whole); the copy goes in the same task they
     come back */
  const flyRef = useRef<HTMLElement | null>(null);
  const flyAnimsRef = useRef<Animation[]>([]);
  const flyGone = useCallback(() => {
    flyRef.current?.remove();
    flyRef.current = null;
    flyAnimsRef.current = [];
    const roll = stageRef.current?.querySelector<HTMLElement>('.st-band-number .st-roll');
    if (roll) roll.style.visibility = '';
  }, []);
  /* the copy that flies: the tile's tag, set in the reading's figures' size, over them (onRead) or on its tile (onTile), in
     the stage's px and as a scale of its own size; laid in the stage, not yet moved (null where nothing can fly) */
  type FlyPose = { x: number; y: number; s: number; plate: number };
  const flyParts = useCallback((tile: HTMLElement | null) => {
    const el = stageRef.current;
    const tag = tile?.querySelector<HTMLElement>('[data-layer="chips"] .st-tag') ?? null;
    const roll = el?.querySelector<HTMLElement>('.st-band-number .st-roll') ?? null;
    if (!el || !tag || !roll || reducedMotion() || OFF & 2 || !document.documentElement.hasAttribute('data-fm-tags')) return null;
    const st = el.getBoundingClientRect();
    const at = tag.getBoundingClientRect();
    const read = roll.getBoundingClientRect();
    if (at.width < 1 || read.width < 1) return null;
    const size = parseFloat(getComputedStyle(roll).fontSize) || 76;
    const wrap = document.createElement('span');
    wrap.className = 'sd-fly';
    wrap.style.fontSize = `${size}px`;
    wrap.setAttribute('aria-hidden', 'true');
    const plate = document.createElement('span');
    plate.className = 'sd-fly-plate';
    const copy = tag.cloneNode(true) as HTMLElement;
    copy.removeAttribute('data-rank');
    copy.style.setProperty('--st-tag-size', `${size}px`);
    wrap.append(plate, copy);
    el.appendChild(wrap);
    const own = copy.getBoundingClientRect();
    const style = getComputedStyle(copy);
    const onTile: FlyPose = { x: at.left - st.left, y: at.top - st.top, s: at.width / Math.max(1, own.width), plate: 1 };
    const onRead: FlyPose = { x: read.left - st.left - (parseFloat(style.paddingLeft) || 0), y: read.top - st.top - (parseFloat(style.paddingTop) || 0), s: 1, plate: 0 };
    return { wrap, plate, roll, st, tagBox: at, onTile, onRead };
  }, []);
  const flyTag = useCallback((tile: HTMLElement | null, home: boolean, total: number, lead = LEAD_MS, start: FlyPose | null = null) => {
    flyGone();
    const parts = flyParts(tile);
    if (!parts) return;
    const { wrap, plate, roll, onTile, onRead } = parts;
    // (home after a slide: from where the slide left it, on the post's frame, its glass already round it)
    const from = home ? start ?? onRead : onTile;
    const to = home ? onTile : onRead;
    const [g0, g1] = home ? TAG_GLASS_IN : TAG_GLASS_OUT;
    const timing: KeyframeAnimationOptions = { duration: total, easing: 'linear', fill: 'forwards' };
    flyAnimsRef.current = [
      wrap.animate(sampled(lead, total, (t) => {
        const e = dayCurve(t);
        return { transform: `translate3d(${px(lerp(from.x, to.x, e))}px, ${px(lerp(from.y, to.y, e))}px, 0px) scale(${k5(lerp(from.s, to.s, e))})` };
      }), timing),
      plate.animate(sampled(lead, total, (t) => {
        const k = clamp01((dayCurve(t) - g0) / (g1 - g0));
        return { opacity: Math.max(SEEN, home ? lerp(from.plate, 1, start ? dayCurve(t) : k) : 1 - k) };
      }), timing),
    ];
    roll.style.visibility = 'hidden';
    flyRef.current = wrap;
  }, [flyGone, flyParts]);

  /* The dock and the reading trade places (user, Dec 1: the glass grown out of the dock's shape, empty between the dock's
     words and the reading's, "remains frozen on screen"; "the dock's transition from Day to grid is terrible"). Going in,
     the dock itself, whole, sinks away under Safari's bar on the move's first half while the reading rises out of the same
     place on its last; going home, the reading sinks first and the dock rises back into its place, landing with the post.
     The dock is kept on screen for the move (html[data-fm-dock-moving]: the Feed has it stood down the whole Day) and moved
     by `translate`, which leaves its own transform alone */
  const dockMoveRef = useRef<Animation | null>(null);
  const dockHome = useCallback(() => {
    dockMoveRef.current?.cancel();
    dockMoveRef.current = null;
    document.documentElement.removeAttribute('data-fm-dock-moving');
    document.documentElement.removeAttribute('data-fm-dock-leaving');
  }, []);
  /* (floating: the dock goes where it stands as a post opens, its pieces faded as its own coming back fades them in (Dock:
     fm-dock-back; dayStage.css fm-dock-go), never moved: sunk under Safari's bar, Safari took its colour for the strip under
     its toolbar and kept it, "solid strip… at the bottom", user Dec 1) */
  const dockGo = useCallback(() => {
    if (reducedMotion()) return;
    const html = document.documentElement;
    html.setAttribute('data-fm-dock-moving', '');
    html.setAttribute('data-fm-dock-leaving', '');
  }, []);

  /* every piece of a floating move held on its first pose till the page draws smoothly, then set off together (whenCalm);
     `then` once they are off (the timers that ride the move's clock). The probe's report says how long it waited */
  const startCalm = useCallback((name: string, total: number, cap: number, then: () => void, extra?: Record<string, number>) => {
    if (cap <= 0) {
      probeMove(name, total, { ...extra, wait: 0 });
      then();
      return;
    }
    const held = [...animsRef.current, zoomRef.current, dockMoveRef.current, ...flyAnimsRef.current].filter((animation): animation is Animation => animation != null);
    held.forEach((animation) => animation.pause());
    const t0 = performance.now();
    void whenCalm(cap).then(() => {
      if (held.some((animation) => animation.playState === 'idle')) return;
      held.forEach((animation) => animation.play());
      probeMove(name, total, { ...extra, wait: Math.round(performance.now() - t0) });
      then();
    });
  }, []);

  // the page in view's parts, and its picture's natural size
  const partsOf = useCallback((place: number) => {
    const w = pageAt(place);
    const pg = w?.querySelector<HTMLElement>('.sd-pg') ?? null;
    const clip = w?.querySelector<HTMLElement>('.sd-clip') ?? null;
    const inner = w?.querySelector<HTMLElement>('.sd-in') ?? null;
    const img = w?.querySelector<HTMLImageElement>('.sd-img') ?? null;
    // the surface and the light round a post shown whole (the page's own ground), and, shown whole, it as moves carry it
    const lit = w?.querySelector<HTMLElement>('.sd-lit') ?? null;
    const bleed = fitRef.current ? lit : null;
    return { w, pg, clip, inner, img, lit, bleed };
  }, [pageAt]);

  // the page's shot at rest, in the stage's px (its window the whole stage, its picture as laid)
  const restShot = useCallback((place: number, natural: Size | null): Shot => {
    const win = { left: 0, top: 0, width: W, height: P };
    if (natural) return { win, pic: fit ? whole(natural, room) : cover(natural, win) };
    const img = partsOf(place).img;
    const box = img?.getBoundingClientRect();
    const st = stageRef.current?.getBoundingClientRect();
    return { win, pic: box && st && box.width > 0 ? inStage(box, st) : win };
  }, [W, P, fit, room, partsOf]);

  // a tile's shot: its frame's box and its picture as drawn, in the stage's px
  const tileShot = useCallback((tile: HTMLElement | null): { shot: Shot; natural: Size; radius: number } | null => {
    const st = stageRef.current?.getBoundingClientRect();
    if (!tile || !st) return null;
    const frame = tile.querySelector<HTMLElement>('[data-layer="frame"]') ?? tile;
    const img = frame.querySelector<HTMLImageElement>('img.st-img') ?? frame.querySelector<HTMLImageElement>('img');
    if (!img) return null;
    const drawn = drawnOf(img);
    const box = frame.getBoundingClientRect();
    if (!drawn || box.width < 2) return null;
    return {
      shot: { win: inStage(box, st), pic: inStage(drawn, st) },
      natural: { width: img.naturalWidth, height: img.naturalHeight },
      radius: parseFloat(getComputedStyle(frame).borderTopLeftRadius) || 0,
    };
  }, []);

  /* at rest: the pages round the post laid, its days asked for, the grid behind brought to it */
  const gridTimerRef = useRef(0);

  /* the posts a swipe can bring: the one in view and the one either side shown (the curtain), every other hidden. Set at
     rest, and as a swipe comes within a step of its next rest, never at a swipe's start: shown whole while any swipe ran
     (the stage marked, all of it worked out again as the finger set off), the post after the next one stood round the next
     as it came up, then went as the swipe landed: "kills the whole scrolling animation", user Dec 1 */
  const markNear = useCallback((place: number) => {
    stageRef.current?.querySelectorAll<HTMLElement>('.sd-w').forEach((w) => {
      const d = Number(w.dataset.page) - place;
      if (w.hasAttribute('data-near') !== (Math.abs(d) <= 1)) w.toggleAttribute('data-near', Math.abs(d) <= 1);
    });
  }, []);
  markNearRef.current = markNear;
  // (floating: the post whose light is up: marked as it arrives, within GLOW_STEP of its rest, and at rest; dayStage.css)
  const markGlow = useCallback((place: number) => {
    stageRef.current?.querySelectorAll<HTMLElement>('.sd-w').forEach((w) => {
      const on = Number(w.dataset.page) === place;
      if (w.hasAttribute('data-glow') !== on) w.toggleAttribute('data-glow', on);
    });
  }, []);
  const rest = useCallback(() => {
    const scroller = scrollRef.current;
    if (!scroller || movingRef.current || closingRef.current) return;
    const place = Math.max(0, Math.min(layoutRef.current.items.length - 1, Math.round(scroller.scrollTop / P)));
    restingRef.current = true;
    restRef.current = place;
    liveRef.current = place;
    keyRef.current = keyAt(place);
    // (the one now in view marked first, in this task: React marks it too, a moment later)
    stageRef.current?.querySelectorAll<HTMLElement>('.sd-w').forEach((w) => {
      const here = Number(w.dataset.page) === place;
      if (w.hasAttribute('data-here') !== here) w.toggleAttribute('data-here', here);
    });
    if (!curtainFreshRef.current) markNear(place);
    if (dayFloatOn()) markGlow(place);
    setAt(place);
    setDataAt(null);
    bandRef.current?.show(postAt(place), place);
    // (more of another post let go of: only the post at rest has its slides or its preview, and only once asked for)
    const key = keyRef.current;
    setPlayFor((now) => (now === key ? now : null));
    setSlidesFor((now) => (now === key ? now : null));
    setSlideGo((now) => (now && now.key === key ? now : null));
    for (let near = place - 3; near <= place + 3; near += 1) {
      const post = postAt(near);
      if (post) warmFace(feedersRef.current.get(post.handle)?.profilePicUrl);
    }
  }, [P, keyAt, postAt, markNear, markGlow]);

  // the post in view's key kept as the posts before it come in (more or fewer than the index said): the scroll with it
  useIsoLayoutEffect(() => {
    const scroller = scrollRef.current;
    if (!scroller || movingRef.current) return;
    const key = keyRef.current;
    const now = key ? layout.byPost.get(key) : undefined;
    if (now != null && now !== restRef.current) {
      restRef.current = now;
      liveRef.current = now;
      setScroll(scroller, now * P);
      setAt(now);
    }
    /* (the post in view as its day comes in: its key, and its reading on the band, which had nothing to show while the
       day was loading: a Day opened straight onto a post whose day hadn't come in yet showed no reading at all) */
    const place = liveRef.current;
    keyRef.current = keyRef.current ?? keyAt(place);
    bandRef.current?.show(postAt(place), place);
  }, [layout, P, keyAt, postAt]);

  /* ── in ── */

  const land = useCallback(() => {
    const ground = groundRef.current;
    if (ground) ground.style.opacity = '1';
    // (every piece at its rest before the moves let go of it, in the same task: nothing snaps back for a frame)
    stopMoves();
    const { clip } = partsOf(liveRef.current);
    if (clip) clip.style.borderRadius = '';
    stage()?.removeAttribute('data-alone');
    pageAt(liveRef.current)?.removeAttribute('data-at');
    /* (floating: the wall as it was under the Day's ground, the tag in the reading's own figures, all in this task) */
    zoomHome();
    flyGone();
    dockHome();
    showTile();
    // (Safari's bars and the page's colours go dark only over a dark surface: a post shown whole in the light theme
    // stands on the app's light)
    cardPage(dayDark(fitRef.current));
    holdPage(true);
    // (put over the screen again: a tab still settling in under it as it opened put it a few px off)
    pin();
    movingRef.current = false;
    restingRef.current = true;
    // (floating: the post's light bleeds out of it now it has landed, on the compositor's clock)
    const light = dayFloatOn() ? partsOf(liveRef.current).bleed?.querySelector<HTMLElement>('.sd-halo[data-lit]') : null;
    if (light && !reducedMotion()) light.animate([HALO_BLEED, {}], { duration: HALO_FADE_MS, easing: HALO_FADE_EASE });
    setLanded(true);
    rest();
  }, [stopMoves, partsOf, pageAt, showTile, rest, pin, zoomHome, flyGone, dockHome]);

  /* (floating: the page under the Day never left at its very top while the Day is up. There Safari fills the strip over
     the clock with the page's own colour, a solid band over a post filling the screen, where a page scrolled even a
     little shows through under the clock (filmed Dec 1; the user: "solid strips keep getting fixed at the top/bottom
     sometimes", sometimes being a post opened from the top of the wall). A pixel down, before the way in measures
     anything, unseen under the Day; given back as the Day goes, if the page is still there) */
  /* the bar at its rest, over neither button: set with its snapping off and on again round it (WebKit keeps the snap a
     scroll set by script left, and glides back to it on the next layout: setScroll). Before the way in measures anything:
     set after it, the reading's number was measured a button's width to the right, at its scroll's start, and the tag flew
     there and the number came in somewhere else, user Dec 1: "the top% repositioning on open is still constant" */
  useIsoLayoutEffect(() => {
    const bar = barRef.current;
    if (!bar) return;
    bar.style.scrollSnapType = 'none';
    bar.scrollLeft = BAR_REVEAL;
    void bar.offsetWidth;
    bar.style.scrollSnapType = '';
  }, []);

  const nudgedRef = useRef(false);
  useIsoLayoutEffect(() => {
    if (!dayFloatOn() || nudgedRef.current || window.scrollY >= 1) return;
    nudgedRef.current = true;
    movePage(1);
  }, [movePage]);
  const unnudge = useCallback(() => {
    if (!nudgedRef.current) return;
    nudgedRef.current = false;
    if (Math.abs(window.scrollY - 1) < 0.5) movePage(0);
  }, [movePage]);

  useIsoLayoutEffect(() => {
    const el = stageRef.current;
    const scroller = scrollRef.current;
    if (!el || !scroller) return undefined;
    setScroll(scroller, startAt * P);
    liveRef.current = startAt;
    restRef.current = startAt;
    keyRef.current = start.key ?? keyAt(startAt);
    movingRef.current = true;
    closingRef.current = false;
    bandRef.current?.show(postAt(startAt), startAt);
    const ground = groundRef.current;
    if (start.instant || reducedMotion()) {
      land();
      return () => stopMoves();
    }
    window.dispatchEvent(new Event(PAGE_MOVES_EVENT));
    follow();
    el.setAttribute('data-alone', '');
    const current = pageAt(startAt);
    current?.setAttribute('data-at', '');
    const { clip, inner } = partsOf(startAt);
    const total = LEAD_MS + OPEN_MS * (dayFloatOn() ? SLOW : 1);
    const tile = start.key ? tileOf(start.key) : null;
    const from = tileShot(tile);
    const src = postAt(startAt)?.thumbnailUrl ?? null;
    if (from && src && !naturals.has(src)) naturals.set(src, from.natural);
    const natural = (src && naturals.get(src)) || from?.natural || null;
    const to = restShot(startAt, natural);
    if (from && clip && inner) {
      // (its corners the tile's as it sets off, wherever its window's scale puts them)
      const sx = from.shot.win.width / W;
      const sy = from.shot.win.height / P;
      if (from.radius > 0 && !fitRef.current) clip.style.borderRadius = `${(from.radius / sx).toFixed(1)}px / ${(from.radius / sy).toFixed(1)}px`;
      const frames = windowFrames(from.shot, to, to, LEAD_MS, total);
      animate(clip, frames.clip, total);
      animate(inner, frames.inner, total);
      // (the tile hidden once the picture over it is drawn: never a hole, never two)
      const anims = animsRef.current.slice();
      // (a move cancelled before it was ready, a close or React's dev double-mount, rejects its `ready`: nothing to hide)
      void Promise.all(anims.map((animation) => animation.ready)).then(() => requestAnimationFrame(() => {
        if (movingRef.current && !closingRef.current && anims.every((animation) => animation.playState !== 'idle')) hideTile(tile);
      })).catch(() => undefined);
    } else if (current) {
      // (no tile to grow from: the post comes up from a little under, the dark with it)
      animate(current.querySelector('.sd-pg'), sampled(LEAD_MS, total, (t) => ({ transform: `translate3d(0px, ${px((1 - dayCurve(t)) * P * 0.12)}px, 0px)` })), total);
    }
    const floating = dayFloatOn();
    const zooming = floating && from != null && clip != null && inner != null;
    animate(ground, sampled(LEAD_MS, total, (t) => ({ opacity: zooming ? Math.max(SEEN, zoomGround(dayCurve(t))) : clamp01(dayCurve(t) / GROUND_IN) })), total);
    if (floating) {
      /* floating, every piece on the one clock: the camera into the post (the wall going with its picture, out past the
         screen's edges, the Day's ground coming over what is left), the tag up off its tile into the reading, the dock's
         glass growing into the reading's, the words last, and the post's light only once the card is nearly down (never
         a colour before the post). The tag measured before anything moves (the reading at its rest, the wall at its own) */
      if (zooming && from) {
        flyTag(tile, false, total);
        zoomWall(from.shot.pic, from.shot.pic, to.pic, total);
      }
      dockGo();
      /* (floating: the post's light none of the way in; it comes up on its own, slowly, once the post has landed (land):
         ramped in over the open's last half it "fills in within an instant… too abrupt", user Dec 1) */
      animate(partsOf(startAt).bleed, sampled(LEAD_MS, total, () => ({ opacity: SEEN })), total);
    } else {
      /* (shown whole, its light comes in on the dark's own curve: its light lies on the surface, the two come in as one;
         never a bloom of its own, user Nov 30: "keep glow instant") */
      animate(partsOf(startAt).bleed, sampled(LEAD_MS, total, (t) => ({ opacity: clamp01(dayCurve(t) / GROUND_IN) })), total);
    }
    /* (floating: the reading's glass with its words, rising out of where the dock went: the bar as one, its box clipping
       what is in it) */
    if (floating && barRef.current) {
      /* (floating: nothing over the glass is ever faded, or WebKit draws it unblurred till the fade is over, the bar seen as
         a clear tint that turned to glass after a pause, user Dec 1. The bar rises; its glass grows up out of the dock's
         place by its height, from its foot; only the words come in by their light) */
      const inAt = (t: number) => dayCurve(clamp01((t - BAND_IN_FROM) / (1 - BAND_IN_FROM)));
      animate(barRef.current, sampled(LEAD_MS, total, (t) => ({ transform: `translate3d(0px, ${px((1 - inAt(t)) * FLOAT_RISE)}px, 0px)` })), total);
      animate(pillRef.current, sampled(LEAD_MS, total, (t) => ({ transform: `scale(1, ${k5(Math.max(0.001, inAt(t)))})` })), total);
      animate(barRef.current.querySelector('[data-day-band]'), sampled(LEAD_MS, total, (t) => ({ opacity: Math.max(SEEN, inAt(t)) })), total);
    } else readings().forEach((node) => animate(node, sampled(LEAD_MS, total, (t) => {
      const k = clamp01((t - BAND_IN_FROM) / (1 - BAND_IN_FROM));
      const e = dayCurve(k);
      return { opacity: e, transform: `translate3d(0px, ${px((1 - e) * BAND_RISE)}px, 0px)` };
    }), total));
    const timers = () => {
      /* (floating: Safari's bars and the page's colour turn as the post lands, never while it moves: the turn is a glide of
         the page's own background, which WebKit draws again every frame of it, ~60 ms frames on the iPhone sim (Dec 1)) */
      if ((!fitRef.current || !lightApp()) && !floating) later(() => cardPage(true), LEAD_MS + (total - LEAD_MS) * DARK_IN_AT);
      /* (the grid brought to the post halfway in: the dark is whole over it by then and the reading not yet up, so the
         page's jump under the Day is seen by no one; its tile, hidden, goes with it) */
      later(() => {
        // (floating, the wall never moves under the Day: the post is lifted from where it is, and goes back there)
        if (!movingRef.current || closingRef.current || dayFloatOn()) return;
        const key = keyRef.current;
        const y = key ? placeTile(key) : null;
        if (y != null) movePage(y);
      }, LEAD_MS + OPEN_MS * 0.5);
    };
    const first = animsRef.current[0];
    if (first) first.onfinish = () => land();
    else land();
    if (first && floating) startCalm(fitRef.current ? 'open-whole' : 'open-full', total, CALM_OPEN_MS, timers, { sinceTap: Math.round(performance.now() - (start.at ?? performance.now())) });
    else timers();
    return () => {
      stopMoves();
      showTile();
    };
    // (laid once, as it opens)
  }, [, dockGo]);

  // gone: the page as it was
  useEffect(() => () => {
    cancelAnimationFrame(followRef.current);
    stopMoves();
    zoomHome();
    flyGone();
    /* (gone home, the dock's hold is the way home's own to let go of, once the Feed has the dock back: let go here, as
       the Day unmounted, the dock went for a frame and played its own fade back in, filmed Dec 1) */
    if (!closingRef.current) {
      dockHome();
      document.documentElement.removeAttribute('data-fm-dock-catch');
    } else {
      dockMoveRef.current?.cancel();
      dockMoveRef.current = null;
    }
    showTile();
    still(false);
    holdPage(false);
    unnudge();
    window.clearTimeout(gridTimerRef.current);
  }, [stopMoves, showTile, zoomHome, flyGone, dockHome, unnudge]);

  /* ── out ── */

  // back, as every way back goes: through the Feed (its own state with it), or straight home
  const closeRef = useRef<((then?: () => void) => Promise<void>) | null>(null);
  const back = useCallback(() => {
    swallowRef.current = performance.now() + 600;
    if (onBackRef.current) onBackRef.current();
    else void closeRef.current?.();
  }, []);

  // floating: the Day's entry in the browser's history, and the edge a swipe back starts from
  const edgeAtRef = useRef(-1e9);
  useEffect(() => {
    if (!dayFloatOn()) return undefined;
    const hist = histRef.current;
    try {
      window.history.pushState({ ...(window.history.state ?? {}), fmDay: 1 }, '');
      hist.pushed = true;
    } catch {
      /* no history: the Day's own ways back still work */
    }
    const onEdge = (event: TouchEvent) => {
      const x = event.touches[0]?.clientX;
      if (x != null && (x < 30 || x > window.innerWidth - 30)) edgeAtRef.current = performance.now();
    };
    const onPop = () => {
      if (hist.ignore) {
        hist.ignore -= 1;
        return;
      }
      if (!hist.pushed) return;
      hist.pushed = false;
      if (closingRef.current) return;
      // (a swipe from the screen's edge just now: Safari's own; otherwise its back button, and the Day goes home as ever)
      instantRef.current = performance.now() - edgeAtRef.current < 2500;
      back();
    };
    document.addEventListener('touchstart', onEdge, { passive: true, capture: true });
    window.addEventListener('popstate', onPop);
    return () => {
      document.removeEventListener('touchstart', onEdge, { capture: true });
      window.removeEventListener('popstate', onPop);
    };
  }, [back]);

  const close = useCallback(async (then?: () => void) => {
    const el = stageRef.current;
    if (!el || closingRef.current) return;
    closingRef.current = true;
    movingRef.current = true;
    window.clearTimeout(gridTimerRef.current);
    /* (the history entry the Day held, given back once the Day is gone, unless the browser's own back is what closes it.
       Given back as the way home set off, Safari showed its picture of the page from before the Day for ~3 frames, the
       grid in a flash, filmed Dec 1) */
    const hist = histRef.current;
    const holding = hist.pushed;
    hist.pushed = false;
    const giveBack = () => {
      if (!holding) return;
      hist.ignore += 1;
      try {
        window.history.back();
      } catch {
        hist.ignore -= 1;
      }
    };
    // (the dark and the reading as they are now, a move under way included, before it lets go of them)
    const ground = groundRef.current;
    const bleed = partsOf(liveRef.current).bleed;
    const opacityOf = (node: HTMLElement | null) => {
      const value = node ? Number(getComputedStyle(node).opacity) : 1;
      return Number.isFinite(value) ? value : 1;
    };
    const groundFrom = opacityOf(ground);
    const bleedFrom = opacityOf(bleed);
    const floating = dayFloatOn();
    // (floating: the bar as one, the button it was slid off included, its box clipping what is in it)
    const readingsFrom = (floating && barRef.current ? [barRef.current] : readings()).map((node) => [node, opacityOf(node)] as const);
    // (open, the card sinks back into the bar as the Day goes)
    bandRef.current?.shut();
    // (a reel open closes now; one only laid unseen goes with the stage: no render as the way home sets off)
    flushSync(() => setReel((now) => (now && !now.armed ? null : now)));
    still(false);
    stopMoves();
    window.dispatchEvent(new Event(PAGE_MOVES_EVENT));
    const place = liveRef.current;
    const key = keyAt(place);
    const pose = poseRef.current;
    poseRef.current = null;
    el.setAttribute('data-alone', '');
    const current = pageAt(place);
    current?.setAttribute('data-at', '');
    const { pg, clip, inner, img } = partsOf(place);
    // (after Safari's edge swipe: its picture of the grid has already slid in; the Day simply goes, the wall as it was)
    if (instantRef.current) {
      instantRef.current = false;
      scrubRef.current?.();
      scrubRef.current = null;
      giveBack();
      zoomHome();
      flyGone();
      dockHome();
      showTile();
      cardPage(false);
      holdPage(false);
      unnudge();
      el.style.visibility = 'hidden';
      el.removeAttribute('data-press');
      stopMoves();
      onClosedRef.current(key);
      then?.();
      return;
    }
    // (the grid behind brought to the post, if it isn't yet, and a few frames for its tile to be drawn; floating, only
    // when its tile is off the screen: the wall stays where it was)
    const seen = key && dayFloatOn() ? tileOf(key)?.getBoundingClientRect() : null;
    const onScreen = Boolean(seen && seen.height > 0 && seen.top > over + 8 && seen.bottom < over + (live ?? size.height) - 8);
    const y = key && !onScreen ? placeTile(key) : null;
    if (y != null) movePage(y);
    follow();
    let tile = key ? tileOf(key) : null;
    for (let wait = 0; !tile && key && wait < TILE_FRAMES; wait += 1) {
      await nextFrame();
      pin();
      tile = tileOf(key);
    }
    /* (floating: the tile and its tag measured with the wall as it is at rest (a way in still under way let go of), the
       camera then set off from the post, in the same task: no frame between) */
    if (floating) {
      zoomHome();
      flyGone();
    }
    const to = tileShot(tile);
    const natural = img?.naturalWidth ? { width: img.naturalWidth, height: img.naturalHeight } : to?.natural ?? null;
    const restAt = restShot(place, natural);
    // (from where the finger left it, the swipe back's pose, or from rest)
    const posed = (box: Box): Box => {
      if (!pose) return box;
      const cx = W / 2;
      const cy = P / 2;
      return { left: cx + pose.x + (box.left - cx) * pose.s, top: cy + pose.y + (box.top - cy) * pose.s, width: box.width * pose.s, height: box.height * pose.s };
    };
    const from: Shot = { win: posed(restAt.win), pic: posed(restAt.pic) };
    /* (pulled home: the post goes from the hand into its place on the wall as the wall already stands under it, as a
       photo dropped back, setting off at once (held on its first pose as the other ways home are, it sat still in the hand
       after the finger let go: "choppy", user Dec 1); tapped: the camera out of the post) */
    const pulled = pulledRef.current;
    pulledRef.current = false;
    // (from the bar's back: the post sets off nearly at once, the bar still gliding aside meanwhile)
    const quick = quickRef.current;
    quickRef.current = false;
    const lead = pulled ? PULLED_LEAD_MS : quick ? QUICK_LEAD_MS : LEAD_MS;
    const total = lead + CLOSE_MS * (dayFloatOn() ? SLOW : 1);
    if (pg) {
      pg.style.transform = '';
      pg.style.transition = '';
    }
    const flying = floating && to != null && clip != null && inner != null;
    const zooming = flying && !pulled;
    if (to && clip && inner) {
      hideTile(tile);
      if (flying) flyTag(tile, true, total, lead, flyFromRef.current);
      flyFromRef.current = null;
      if (zooming) zoomWall(to.shot.pic, from.pic, to.shot.pic, total);
      const sx = to.shot.win.width / W;
      const sy = to.shot.win.height / P;
      if (to.radius > 0 && !fitRef.current) clip.style.borderRadius = `${(to.radius / sx).toFixed(1)}px / ${(to.radius / sy).toFixed(1)}px`;
      const frames = windowFrames(from, to.shot, restAt, lead, total);
      animate(clip, frames.clip, total);
      animate(inner, frames.inner, total);
    } else if (pg) {
      // (no tile to go into: the post sinks a little and goes, the dark with it)
      animate(pg, sampled(lead, total, (t) => {
        const e = dayCurve(t);
        return { transform: `translate3d(${px(pose?.x ?? 0)}px, ${px((pose?.y ?? 0) + e * P * 0.1)}px, 0px) scale(${k5(lerp(pose?.s ?? 1, 0.9, e))})`, opacity: 1 - e };
      }), total);
    }
    // (the camera going out of the post: the ground gives the wall back as the way in took it, backwards)
    const out = (t: number) => (zooming ? 1 - zoomGround(1 - dayCurve(t), HOME_GROUND_FROM, HOME_GROUND_SPAN) : clamp01(dayCurve(t) / GROUND_OUT));
    animate(ground, sampled(lead, total, (t) => ({ opacity: groundFrom * (1 - out(t)) })), total);
    // (its light gone early, as the card sets off: never left glowing where the card was)
    animate(bleed, sampled(lead, total, (t) => ({ opacity: bleedFrom * (1 - clamp01(dayCurve(t) / 0.4)) })), total);
    // (floating: the reading sinks into where the dock comes back from, gone by the time it rises; from where a pull left it)
    const shift = pullShiftRef.current;
    pullShiftRef.current = 0;
    if (floating && barRef.current) {
      // (floating: the way in backwards, the glass never faded: the bar sinks, its glass goes down into its foot, its words go)
      const outAt = (t: number) => clamp01(t / FLOAT_SINK_BY);
      const words = barRef.current.querySelector<HTMLElement>('[data-day-band]');
      const wordsFrom = words ? opacityOf(words) : 1;
      animate(barRef.current, sampled(lead, total, (t) => ({ transform: `translate3d(0px, ${px(shift + dayCurve(outAt(t)) * FLOAT_RISE)}px, 0px)` })), total);
      animate(pillRef.current, sampled(lead, total, (t) => ({ transform: `scale(1, ${k5(Math.max(0.001, 1 - dayCurve(outAt(t))))})` })), total);
      animate(words, sampled(lead, total, (t) => ({ opacity: wordsFrom * (1 - outAt(t)) })), total);
      /* (and the buttons under the bar, the way home's red block a slide leaves uncovered: they go with the words once the
         post sets off, after their flood has been seen (the lead). Solid, no glass in them: their light can go. Left out, the
         red block stood on the screen to the end of the way home, user Dec 1) */
      barRef.current.querySelectorAll<HTMLElement>('.sd-bar-under').forEach((under) => {
        animate(under, sampled(lead, total, (t) => ({ opacity: 1 - outAt(t) })), total);
      });
    } else readingsFrom.forEach(([node, from]) => animate(node, sampled(lead, total, (t) => {
      const k = clamp01(t / 0.25);
      return { opacity: from * (1 - k) };
    }), total));
    /* (a pull's paused animations let go of in this same task, as the way home's own begin from the pose they hold: no frame
       between, so the post never shows at its full size for one) */
    scrubRef.current?.();
    scrubRef.current = null;
    /* (floating: the dock stays down till the post has landed, then comes back in its own place (Dock: fm-dock-back); moved
       under Safari's bar and back it was a second mover on the way home, and Safari took its colour for the strip under its
       toolbar: "the dock is back… hideous", "solid strip… at the bottom", user Dec 1) */
    // (floating: they turn back as the way home waits on its first pose, not while it moves)
    if (floating) cardPage(false);
    const timers = () => {
      if (!floating) later(() => cardPage(false), lead + (total - lead) * DARK_OUT_AT);
    };
    const finish = () => {
      /* (the tile's own marks, its number and the shade under it, come in softly once the picture is down, whenever the
         grid draws them: the grid draws them a little after the landing, on a tile of its own, and they popped in (user
         Nov 30), so the rule finds the post's tile by its post, whichever element it is. dayStage.css: sd-marks-in) */
      if (key && !reducedMotion()) {
        const cell = `[data-cell="${CSS.escape(`p:${key}`)}"]`;
        const rule = document.createElement('style');
        // (the tag never: it came down with the post, and is there as the picture lands)
        const chips = flying && document.documentElement.hasAttribute('data-fm-tags') ? `${cell} [data-layer="chips"] > :not(.st-tag-wrap)` : `${cell} [data-layer="chips"]`;
        rule.textContent = `${chips}, ${cell} [data-ring] { animation: sd-marks-in 420ms cubic-bezier(0.25, 0, 0.25, 1) both; }`;
        document.head.appendChild(rule);
        window.setTimeout(() => rule.remove(), LANDING_MARKS_MS);
      }
      // (the tile shown and the stage gone in the same task: the picture landed just where the tile draws it)
      showTile();
      cardPage(false);
      holdPage(false);
      unnudge();
      if (floating) {
        /* (the wall as it was, the tag on its tile, the dock in its place: kept on screen till the Feed has it back, and
           let in with no fade of its own there, since it never left) */
        zoomHome();
        flyGone();
        el.style.visibility = 'hidden';
        el.removeAttribute('data-press');
        dockHome();
      } else el.style.visibility = 'hidden';
      el.removeAttribute('data-press');
      stopMoves();
      onClosedRef.current(key);
      then?.();
      giveBack();
    };
    const first = animsRef.current[0];
    if (first) first.onfinish = finish;
    else finish();
    if (first && floating) startCalm(fitRef.current ? 'close-whole' : 'close-full', total, CALM_CLOSE_MS, timers);
    else timers();
  }, [keyAt, pageAt, partsOf, placeTile, movePage, tileOf, tileShot, restShot, W, P, stopMoves, animate, later, hideTile, showTile, readings, follow, pin, over, live, size.height, zoomWall, zoomHome, flyTag, flyGone, dockHome, startCalm, unnudge]);

  useIsoLayoutEffect(() => {
    closeRef.current = close;
  }, [close]);

  const toNewest = useCallback(() => {
    const scroller = scrollRef.current;
    if (!scroller || movingRef.current) return;
    setScroll(scroller, 0);
    liveRef.current = 0;
    bandRef.current?.show(postAt(0), 0);
    rest();
  }, [postAt, rest]);

  useImperativeHandle(ref, () => ({ close, toNewest }), [close, toNewest]);

  /* ── the scroll ── */

  useEffect(() => {
    const scroller = scrollRef.current;
    if (!scroller) return undefined;
    let quiet = 0;
    let nearAt = -1;
    let glowAt = -1;
    const settle = () => {
      window.clearTimeout(quiet);
      // (a slow drag resting under the finger isn't rest: once it lifts)
      if (fingerRef.current) {
        quiet = window.setTimeout(settle, REST_MS);
        return;
      }
      rest();
    };
    const onScroll = () => {
      if (movingRef.current || closingRef.current) return;
      restingRef.current = false;
      window.clearTimeout(gridTimerRef.current);
      const at = scroller.scrollTop / P;
      const place = Math.max(0, Math.min(layoutRef.current.items.length - 1, Math.round(at)));
      /* (within a step of the next rest: the post after it under it now, ready for a swipe on before this one has settled;
         the one coming up is all but its full size by then, so the one under it is hidden behind it) */
      if (Math.abs(at - place) < NEAR_STEP && place !== nearAt && !curtainFreshRef.current) {
        nearAt = place;
        markNear(place);
      }
      // (floating: the light of the post coming in up as it arrives, not once the scroll has settled)
      if (dayFloatOn() && Math.abs(at - place) < GLOW_STEP && place !== glowAt) {
        glowAt = place;
        markGlow(place);
      }
      /* (the reading's words for the post come in at rest (rest), never as the swipe crosses halfway: rendered then, the
         page was busy mid-swipe, and the post coming up from under, whose fade the page works out, went pale for two
         frames, filmed Dec 1) */
      if (place !== liveRef.current) {
        liveRef.current = place;
        keyRef.current = keyAt(place);
        /* (floating: the reading turns to the post coming in as it passes halfway, one quiet crossfade (DayBand calm), not
           once the scroll has settled: "feels kinda slow to react on scroll", user Dec 1. The posts are the browser's own
           scroll, which the page's work never holds up) */
        if (dayFloatOn()) bandRef.current?.show(postAt(place), place);
      }
      window.clearTimeout(quiet);
      quiet = window.setTimeout(settle, REST_MS);
    };
    scroller.addEventListener('scroll', onScroll, { passive: true });
    scroller.addEventListener('scrollend', settle, { passive: true });
    return () => {
      window.clearTimeout(quiet);
      scroller.removeEventListener('scroll', onScroll);
      scroller.removeEventListener('scrollend', settle);
    };
  }, [P, keyAt, postAt, rest, markNear, markGlow]);

  /* ── the reel (a long press: the quick scroll, DayReel) ── */

  const reelNearAt = useRef(0);
  const reelNear = useCallback((place: number) => {
    const now = performance.now();
    if (now - reelNearAt.current < REEL_NEAR_MS) return;
    reelNearAt.current = now;
    setDataAt(place);
  }, []);
  const pictureRect = useCallback((place: number): { rect: ReelRect; ratio: number } | null => {
    const { img } = partsOf(place);
    const st = stageRef.current?.getBoundingClientRect();
    if (!img || !st) return null;
    const box = img.getBoundingClientRect();
    const ratio = img.naturalWidth ? img.naturalHeight / img.naturalWidth : box.height / Math.max(1, box.width);
    /* (the whole picture as the post draws it, filled past the screen's edges: the reel's preview, drawn whole, grows out
       of it and back into it as the same picture at the same size. Cut to the screen, the preview landed showing the
       whole picture and the post took over cropped, a jump, filmed Nov 30) */
    return { rect: { x: box.left - st.left, y: box.top - st.top, w: Math.max(1, box.width), h: Math.max(1, box.height) }, ratio };
  }, [partsOf]);
  const reelJump = useCallback(async (place: number) => {
    const scroller = scrollRef.current;
    if (!scroller) return null;
    liveRef.current = place;
    restRef.current = place;
    keyRef.current = keyAt(place);
    setScroll(scroller, place * P);
    flushSync(() => {
      setAt(place);
      setDataAt(null);
    });
    bandRef.current?.show(postAt(place), place);
    await nextFrame();
    await nextFrame();
    /* (shown whole, the post's light comes up as the reel's preview grows back into it (DayReel: LEAD 90 + 320ms), never
       whole under a preview that has none) */
    const bleed = partsOf(place).bleed;
    if (bleed && !reducedMotion()) bleed.animate([{ opacity: 0 }, { opacity: 0, offset: 0.25 }, { opacity: 1 }], { duration: 470, easing: 'linear' });
    return pictureRect(place);
  }, [P, keyAt, postAt, pictureRect, partsOf]);
  const reelDone = useCallback(() => {
    setReel(null);
    still(false);
    const scroller = scrollRef.current;
    if (scroller) scroller.style.overflowY = '';
    swallowRef.current = performance.now() + 400;
    restingRef.current = true;
  }, []);

  /* ── the touches: the swipe back, the long press, the pinch (passive: the browser's own scroll never waits on them) ── */

  /* (subscribed once for the stage's life, the gesture under way kept in refs and the stage's tools read fresh from a ref:
     re-subscribed on a render, as the reel opening caused, a finger mid-gesture lost its press, so the reel never ran or
     landed, filmed Nov 30) */
  const pressRef = useRef<Press | null>(null);
  /* (a pinch: the fingers' span as it began and now, the point between them on the stage, the picture's layer it scales,
     the page's surface and the reading's glass it brings in or takes away, the view it began in, and the scale at which
     the picture is the other view's size) */
  const pinchRef = useRef<Pinch | null>(null);
  const reelRef = useRef(reel);
  reelRef.current = reel;
  const tools = useRef({ close, partsOf, pictureRect, room, W, P, back, tileOf, hideTile, showTile, over, live: live ?? size.height, flyParts, flyGone, flyRef });
  tools.current = { close, partsOf, pictureRect, room, W, P, back, tileOf, hideTile, showTile, over, live: live ?? size.height, flyParts, flyGone, flyRef };
  // (the bar slid to the left: what the post at rest has more of, the words for it, and doing it)
  const moreRef = useRef<{ kind: () => MoreKind; word: (kind: MoreKind) => string; act: (kind: MoreKind) => void }>({ kind: () => null, word: () => '', act: () => undefined });
  moreRef.current = {
    kind: () => {
      const post = postAt(liveRef.current);
      if (!post) return null;
      if (post.slides.length > 1) return 'slides';
      if (post.previewUrl) return playForRef.current === post.key ? 'stop' : 'play';
      return null;
    },
    word: (kind) => (kind === 'slides' ? 'Slides' : kind === 'play' ? 'Play' : kind === 'stop' ? 'Stop' : ''),
    act: (kind) => {
      const key = keyRef.current;
      if (!key) return;
      if (kind === 'slides') {
        setSlidesFor(key);
        setSlideGo((now) => ({ key, n: (now && now.key === key ? now.n : 0) + 1 }));
      } else if (kind === 'play') setPlayFor(key);
      else if (kind === 'stop') setPlayFor(null);
    },
  };

  useEffect(() => {
    const scroller = scrollRef.current;
    const el = stageRef.current;
    if (!scroller || !el) return undefined;
    // (the stage's tools as they are now, never as they were when this subscribed)
    const partsOf = (place: number) => tools.current.partsOf(place);
    const pictureRect = (place: number) => tools.current.pictureRect(place);
    const dims = () => tools.current;
    const span = (touches: TouchList) => Math.hypot(touches[0].clientX - touches[1].clientX, touches[0].clientY - touches[1].clientY);
    const busy = () => movingRef.current || closingRef.current;
    const send = (phase: DayReelPhase, x: number, y: number) => window.dispatchEvent(new CustomEvent<DayReelDetail>(DAY_REEL_EVENT, { detail: { phase, x, y } }));
    const goBack = () => tools.current.back();
    const uncharge = (at: Press | null) => {
      const charge = at?.charge;
      if (!at || !charge) return;
      at.charge = null;
      const sunk = getComputedStyle(charge.el).scale;
      charge.anim.cancel();
      if (sunk && sunk !== 'none' && sunk !== '1') charge.el.animate([{ scale: sunk }, { scale: '1' }], { duration: 180, easing: 'cubic-bezier(0.3, 0.3, 0.2, 1)' });
    };
    // (a press held still this long: the reel laid, unseen, so the long press opens one already built)
    const armReel = (at: Press) => {
      if (pressRef.current !== at || at.way || busy() || !restingRef.current || reelRef.current) return;
      const place = liveRef.current;
      const picture = pictureRect(place);
      if (!picture) return;
      setReel({ at: place, from: picture.rect, ratio: picture.ratio, anchor: at.y, armed: true });
      /* (the press felt as it holds, the post sinking a touch, from once the reel is laid: set off with the press, the
         reel's laying stalled its first frames, filmed Nov 30) */
      requestAnimationFrame(() => requestAnimationFrame(() => {
        // (about the post's middle: the page's own box, whose transform-origin is its centre)
        const { pg } = partsOf(liveRef.current);
        if (pressRef.current !== at || at.way || !pg || reducedMotion()) return;
        const left = Math.max(120, LONG_MS - (performance.now() - at.t0));
        at.charge = { el: pg, anim: pg.animate([{ scale: '1' }, { scale: String(HOLD_SINK) }], { duration: left, easing: 'cubic-bezier(0.3, 0, 0.5, 1)', fill: 'forwards' }) };
      }));
    };
    const disarm = () => {
      if (reelRef.current?.armed) setReel(null);
    };
    // (a reel laid unseen let go of once the gesture that wasn't one is over: never a render while a finger moves)
    let disarmTimer = 0;
    const disarmAfter = (wait: number) => {
      window.clearTimeout(disarmTimer);
      disarmTimer = window.setTimeout(disarm, wait);
    };
    const openReel = (at: Press) => {
      if (pressRef.current !== at || at.way || busy() || !restingRef.current) return;
      const place = liveRef.current;
      const armed = reelRef.current?.armed ? reelRef.current : null;
      const picture = armed ? null : pictureRect(place);
      if (!armed && !picture) return;
      at.way = 'reel';
      uncharge(at);
      bandRef.current?.shut();
      still(true);
      scroller.style.overflowY = 'hidden';
      flushSync(() => setReel(armed ? { ...armed, at: place, armed: false } : { at: place, from: picture!.rect, ratio: picture!.ratio, anchor: at.y, armed: false }));
    };
    /* ── the swipe back: a cue, then one move home ── */
    /* (the post never follows the finger: a cue at the screen's edge comes in with it and fills once it has come far
       enough, letting go then sets off the one move home, from rest, on its own clock. User, Nov 30: "we show a trigger
       and then it goes smoothly back… we don't do it real time, but just enough confirmation and takeover". The scroll
       is held only if the drag moves it) */
    let backHeld = false;
    let backArmed = false;
    const beginBack = (y: number) => {
      backHeld = false;
      backArmed = false;
      bandRef.current?.shut();
      const cue = cueRef.current;
      if (!cue) return;
      cue.getAnimations().forEach((animation) => animation.cancel());
      cue.removeAttribute('data-armed');
      const st = stageRef.current?.getBoundingClientRect();
      const { P: height } = dims();
      cue.style.top = `${px(Math.min(height - 220, Math.max(140, y - (st?.top ?? 0))))}px`;
    };
    const moveBack = (dx: number) => {
      if (!backHeld && Math.abs(scroller.scrollTop - liveRef.current * dims().P) > 0.5) {
        backHeld = true;
        scroller.style.overflowY = 'hidden';
        setScroll(scroller, liveRef.current * dims().P);
      }
      const p = Math.max(0, dx);
      const armed = p >= BACK_TRIGGER;
      const cue = cueRef.current;
      if (cue) {
        cue.style.transform = `translate3d(${px(-CUE_OUT + Math.min(p, CUE_RUN) * (CUE_OUT / CUE_RUN))}px, 0px, 0px)`;
        cue.style.opacity = clamp01(p / 32).toFixed(3);
        if (armed !== backArmed) cue.toggleAttribute('data-armed', armed);
      }
      backArmed = armed;
    };
    const endBack = (home: boolean) => {
      if (backHeld) {
        backHeld = false;
        scroller.style.overflowY = '';
        setScroll(scroller, liveRef.current * dims().P);
      }
      const cue = cueRef.current;
      if (cue) {
        const from = cue.style.transform || `translate3d(${-CUE_OUT}px, 0px, 0px)`;
        const opacity = Number(cue.style.opacity || 0);
        cue.style.transform = '';
        cue.style.opacity = '';
        // (home: the filled cue goes as the post sets off; not far enough: back out the way it came)
        const done = cue.animate(
          home
            ? [{ transform: from, opacity }, { transform: from, opacity: 0 }]
            : [{ transform: from, opacity }, { transform: `translate3d(${-CUE_OUT}px, 0px, 0px)`, opacity: 0 }],
          { duration: home ? 240 : 200, easing: 'cubic-bezier(0.3, 0.3, 0.2, 1)' },
        );
        done.onfinish = () => cue.removeAttribute('data-armed');
      }
      backArmed = false;
      if (home) goBack();
    };
    /* ── the pinch: past a little way in or out, one change of view on its own clock (never the picture on the fingers:
       a picture scaled at every touch was drawn again at every touch, choppy on a phone) ── */
    const opacityNow = (node: HTMLElement | null, otherwise: number) => {
      const value = node ? Number(getComputedStyle(node).opacity) : otherwise;
      return Number.isFinite(value) ? value : otherwise;
    };
    // (a change still running as two fingers come again: ended where it is)
    let settling: (() => void) | null = null;
    const fitTo = (next: boolean) => {
      const el = stageRef.current;
      const { img, inner, lit } = partsOf(liveRef.current);
      const pill = pillRef.current;
      if (!el || next === fitRef.current) return;
      settling?.();
      el.setAttribute('data-pinch', '');
      const pillFrom = opacityNow(pill, fitRef.current ? 0 : 1);
      const before = img?.getBoundingClientRect();
      fitRef.current = next;
      writeWhole(next);
      /* (the whole view's look now (its surface, its light, the card's room), the post in view laid in its new shape by
         hand; the run's own laying for it, every page pinned one over another (data-curtain), the render and the page's
         colours wait for the move's end: done at its start, on a phone, they held the move's first frames, "horribly
         laggy", Nov 30) */
      el.toggleAttribute('data-fit', next);
      const card = img?.parentElement ?? null;
      if (img?.naturalWidth && card) {
        const natural = { width: img.naturalWidth, height: img.naturalHeight };
        const { room, W: width, P: height } = tools.current;
        const box = next ? whole(natural, room) : cover(natural, { left: 0, top: 0, width, height });
        const laid = { left: `${box.left}px`, top: `${box.top}px`, width: `${box.width}px`, height: `${box.height}px` };
        Object.assign(card.style, laid);
        card.toggleAttribute('data-fit', next);
        // (a carousel's slides in the same box, in the same task)
        inner?.querySelectorAll<HTMLElement>('.sd-slide-card').forEach((slide) => Object.assign(slide.style, laid));
      }
      const after = img?.getBoundingClientRect();
      let done = false;
      let moves: Animation[] = [];
      const finish = () => {
        if (done) return;
        done = true;
        settling = null;
        /* (the posts either side hidden while the scroll's animations take hold of the run newly laid: WebKit draws the pages
           pinned for some frames first, and the next post showed whole round the card, filmed Dec 1) */
        if (next && fitRef.current && !dayFloatOn()) {
          curtainFreshRef.current = true;
          el.querySelectorAll<HTMLElement>('.sd-w[data-near]').forEach((w) => w.removeAttribute('data-near'));
          let frames = 0;
          const wait = () => {
            frames += 1;
            if (frames < CURTAIN_FRAMES) {
              requestAnimationFrame(wait);
              return;
            }
            curtainFreshRef.current = false;
            markNearRef.current(liveRef.current);
          };
          requestAnimationFrame(wait);
        }
        // (floating: no curtain, the posts one strip under the finger, the browser's own scroll and nothing else)
        el.toggleAttribute('data-curtain', next && fitRef.current && !dayFloatOn());
        moves.forEach((move) => move.cancel());
        el.removeAttribute('data-pinch');
        if (fitRef.current === next) cardPage(dayDark(next));
        setFit(next);
      };
      if (!inner || !before || !after || after.width < 1 || reducedMotion()) {
        finish();
        return;
      }
      const st = el.getBoundingClientRect();
      const k = before.width / after.width;
      const tx = before.left - st.left - k * (after.left - st.left);
      const ty = before.top - st.top - k * (after.top - st.top);
      /* (one clock: the picture from where it was into its new view, the glass with it; the light is simply there behind
         the card, uncovered as it comes down to its size. Its first pose held FIT_LEAD_MS inside the keyframes: the
         change's start took the first frames, and on an easing out of the start those carry half the move) */
      const cardMs = (next ? WHOLE_IN_MS : FIT_MS) * (dayFloatOn() ? SLOW : 1);
      const total = FIT_LEAD_MS + cardMs;
      const lead = FIT_LEAD_MS / total;
      const timing = { duration: total, easing: 'linear', fill: 'both' as const };
      // (the card: into the whole view landing with a touch of give; out of it, straight to the screen)
      const cardMove = inner.animate([
        { transform: `translate3d(${px(tx)}px, ${px(ty)}px, 0px) scale(${k5(k)})`, offset: 0 },
        { transform: `translate3d(${px(tx)}px, ${px(ty)}px, 0px) scale(${k5(k)})`, offset: lead, easing: next ? WHOLE_IN_EASE : FIT_EASE },
        { transform: 'translate3d(0px, 0px, 0px) scale(1)', offset: 1 },
      ], timing);
      // (the reading's glass: going early into the whole view, coming late out of it)
      const glass = dayFloatOn() ? null : pill?.animate(
        next
          ? [{ opacity: pillFrom, offset: 0 }, { opacity: pillFrom, offset: lead }, { opacity: 0, offset: Math.min(1, lead + 0.3) }, { opacity: 0, offset: 1 }]
          : [{ opacity: pillFrom, offset: 0 }, { opacity: pillFrom, offset: lead + (1 - lead) * 0.55 }, { opacity: 1, offset: 1 }],
        timing,
      );
      // (the light round the card: coming in over the card's settle as it comes down to its size, on its clock; never
      // simply there at once, "in the face", user Nov 30; out of it, gone as the card starts to grow)
      const light = lit?.animate(
        next
          ? [{ opacity: 0, offset: 0 }, { opacity: 0, offset: lead + (1 - lead) * 0.3 }, { opacity: 1, offset: 1 }]
          : [{ opacity: 1, offset: 0 }, { opacity: 1, offset: lead }, { opacity: 0, offset: Math.min(1, lead + 0.3) }, { opacity: 0, offset: 1 }],
        timing,
      );
      moves = [cardMove, glass, light].filter((move): move is Animation => Boolean(move));
      cardMove.onfinish = finish;
      settling = finish;
      /* (floating: held on its first pose till the new laying has been drawn, then set off: a reel's clip laid anew took
         long enough that the move's clock had run half its way before its first frame showed, the picture jumping most of
         the way in one frame, both ways, filmed Dec 1. A picture alone never did; held, it costs two frames) */
      if (dayFloatOn()) {
        moves.forEach((move) => move.pause());
        requestAnimationFrame(() => requestAnimationFrame(() => {
          if (!done) moves.forEach((move) => move.play());
        }));
      }
      /* (the page's own colours, where Safari's bars show them, once the move is under way: off the move's first frames,
         never left till its end, which kept the strip under the toolbar the old view's colour all through it) */
      /* (floating, the colours never change with the view: dayDark) */
      requestAnimationFrame(() => requestAnimationFrame(() => {
        if (!done && fitRef.current === next) cardPage(dayDark(next));
      }));
    };
    /* (two fingers are the stage's: Safari's own pinch, which shows the tabs at the page's least zoom, user Nov 30, never
       gets them: the stage takes no pinch zoom (touch-action, dayStage.css) and its gesture is refused. No touch listener
       that holds a move up: one had every finger's move wait on the page, a stutter on a phone) */
    const refuseGesture = (event: Event) => event.preventDefault();
    document.addEventListener('gesturestart', refuseGesture, { passive: false });
    document.addEventListener('gesturechange', refuseGesture, { passive: false });
    /* floating: the reading is the Day's dock. Swiped up (or tapped) it opens the rest of the reading on its sheet,
       swiped down it shuts it; its own buttons (the handle, the days) keep their taps */
    let bandPress: { x: number; y: number; lx: number; card: boolean; capTop: boolean; row: boolean; own: boolean; chip: boolean; side?: boolean; pull?: boolean; done?: boolean } | null = null;
    /* (held anywhere on the bar: the four reads under the finger, the one under it shown, as it slides along the bar; user,
       Dec 1: "make long press the trigger to activate scrolling on checkpoints like we do in app Home Screen dock", then "keep
       the entire bar… tap and hold and scrub". On the reads row nothing of the bar's is switched (touch-action none there);
       anywhere else its sideways scroll is stood down for the hold (data-lock). A quick sideways swipe stays the bar's) */
    let scrubTimer = 0;
    let scrubbing: { left: number; width: number } | null = null;
    // (and the click a held finger's lift may still make, on the handle or the bar, refused)
    let scrubbedAt = 0;
    const refuseScrubClick = (event: MouseEvent) => {
      if (performance.now() - scrubbedAt > 450) return;
      event.preventDefault();
      event.stopPropagation();
    };
    barRef.current?.addEventListener('click', refuseScrubClick, true);
    const scrubAt = (x: number) => {
      if (scrubbing) bandRef.current?.scrubTo(Math.min(0.9999, Math.max(0, (x - scrubbing.left) / scrubbing.width)));
    };
    const scrubStart = () => {
      scrubTimer = 0;
      const press = bandPress;
      const barNow = barRef.current;
      if (!press || press.side || !barNow || busy()) return;
      const box = barNow.querySelector<HTMLElement>('.sd-ins-track')?.getBoundingClientRect();
      if (!box || box.width < 1) return;
      scrubbing = { left: box.left, width: box.width };
      /* (held off the reads row, the bar's own sideways scroll stood down for the hold, so the slide is the reads' and never
         a way home; on the row it never pans: touch-action none) */
      if (!press.row) {
        barNow.setAttribute('data-lock', '');
        if (barNow.scrollLeft !== BAR_REVEAL) barNow.scrollLeft = BAR_REVEAL;
      }
      probeMove('hold', 400, { row: press.row ? 1 : 0 });
      barNow.setAttribute('data-scrub', '');
      stageRef.current?.removeAttribute('data-press');
      bandRef.current?.scrub(true);
      scrubAt(press.lx);
    };
    const scrubEnd = () => {
      window.clearTimeout(scrubTimer);
      scrubTimer = 0;
      if (!scrubbing) return false;
      scrubbing = null;
      scrubbedAt = performance.now();
      barRef.current?.removeAttribute('data-scrub');
      barRef.current?.removeAttribute('data-lock');
      bandRef.current?.scrub(false);
      return true;
    };
    /* ── floating: the bar, a sideways scroller of the browser's own (user, Dec 1: "bold buttons… under the dock and revealed
       on swipe"; the bar slide written frame by frame was "the most hideous motion design ever"). The bar moves under the
       finger as the browser scrolls it, nothing of the page's in it, and uncovers what lies under it: the way home on its
       left, more of the post (Play, Stop, Slides) on its right. It snaps to either, or back; come to rest on one, that is
       done: the way home sets off (its own move, made whole, as a tap's), or the reel plays, or the slides come in and the
       bar goes back over its button ── */
    const bar = barRef.current;
    // (one act a time the bar comes aside: ready again once it is back over its buttons)
    let barDone = false;
    /* (taken: what you see as the swipe registers, played out whole however quick the swipe was (user, Dec 1: "I don't even
       get to see the back fill up… something users will be able to see… that will look like a confirmation"). The block
       floods from its mark with its colour, the words turning white, the mark giving a kick the way it goes; only once it
       is full does the post set off (QUICK_LEAD_MS), or the bar come back over it (MORE_HOLD_MS). On the compositor's
       clock: the flood is a circle scaled up under the words) */
    const confirm = (side: 'back' | 'more') => {
      const block = bar?.querySelector<HTMLElement>(`.sd-bar-under[data-side="${side}"] .sd-act`);
      if (!block) return;
      block.setAttribute('data-go', '');
      if (reducedMotion()) return;
      const flood = block.querySelector<HTMLElement>('.sd-act-flood');
      flood?.getAnimations().forEach((move) => move.cancel());
      if (side === 'back') {
        /* (the arrow fires: a breath back, then off out of the block the way it points, gathering pace; the red floods in
           from where it stood as it goes) */
        block.querySelector<HTMLElement>('.sd-arrow')?.animate(
          [{ translate: '0px 0px' }, { translate: '7px 0px', offset: 0.22 }, { translate: '-130px 0px' }],
          { duration: FIRE_MS, easing: 'cubic-bezier(0.5, 0, 0.75, 0.2)', fill: 'forwards' },
        );
        flood?.animate([{ transform: 'scale(0.1)' }, { transform: 'scale(1)' }], { duration: CONFIRM_MS, delay: FIRE_MS * 0.3, easing: 'cubic-bezier(0.4, 0, 0.25, 1)', fill: 'both' });
        return;
      }
      // (from a dot under the mark, spreading evenly to the corners; the mark gives a beat)
      flood?.animate([{ transform: 'scale(0.1)' }, { transform: 'scale(1)' }], { duration: CONFIRM_MS, easing: 'cubic-bezier(0.4, 0, 0.25, 1)', fill: 'forwards' });
      block.querySelector<HTMLElement>('.sd-act-mark')?.animate(
        [{ scale: '1' }, { scale: '1.22', offset: 0.55 }, { scale: '1.08' }],
        { duration: CONFIRM_MS, easing: 'cubic-bezier(0.3, 0, 0.2, 1)', fill: 'forwards' },
      );
    };
    // (the bar back over its buttons: their floods and kicks let go of, ready for the next)
    const unconfirm = () => {
      bar?.querySelectorAll<HTMLElement>('.sd-act[data-go]').forEach((block) => {
        block.removeAttribute('data-go');
        block.querySelectorAll<HTMLElement>('.sd-act-flood, .sd-act-mark, .sd-arrow').forEach((node) => node.getAnimations().forEach((move) => move.cancel()));
      });
    };
    /* (taken the moment the finger is off with the bar past halfway, or a flick carries it past: the browser's snap is going
       there anyway. Waiting for it to arrive, then holding the post's first pose, was half a second of nothing between
       letting go and the post moving: "it needs to be snappy", user Dec 1) */
    const barCheck = () => {
      if (!bar || fingerRef.current || barDone || !dayFloatOn()) return;
      const x = bar.scrollLeft;
      if (x < BAR_REVEAL / 2) {
        if (busy() || !restingRef.current) return;
        barDone = true;
        confirm('back');
        bandRef.current?.shut();
        quickRef.current = true;
        goBack();
        return;
      }
      if (bar.hasAttribute('data-more') && x > BAR_REVEAL * 1.5) {
        barDone = true;
        confirm('more');
        const kind = moreRef.current.kind();
        if (kind) moreRef.current.act(kind);
        // (the button seen taken, then the bar back over it, by the browser's own glide)
        window.setTimeout(() => {
          if (!closingRef.current) bar.scrollTo({ left: BAR_REVEAL, behavior: reducedMotion() ? 'auto' : 'smooth' });
        }, MORE_HOLD_MS);
      }
    };
    let barProbe = 0;
    const onBarScroll = () => {
      if (bar && Math.abs(bar.scrollLeft - BAR_REVEAL) < BAR_AT && barDone) {
        barDone = false;
        unconfirm();
      }
      barCheck();
      // (?sdprobe: where the bar came to rest, and what it could do there)
      if (PROBING && bar) {
        window.clearTimeout(barProbe);
        barProbe = window.setTimeout(() => {
          void fetch('/api/dev/probe', { method: 'POST', headers: { 'content-type': 'application/json' }, body: JSON.stringify({ move: 'bar', x: Math.round(bar.scrollLeft), max: bar.scrollWidth - bar.clientWidth, more: bar.hasAttribute('data-more'), kind: moreRef.current.kind(), done: barDone }) }).catch(() => undefined);
        }, 160);
      }
    };
    bar?.addEventListener('scroll', onBarScroll, { passive: true });
    /* floating: the post's double tap, read off the touches themselves (Safari takes two quick taps for its own zoom and
       sends the page neither click: user Dec 1, "not at all responsive"); the change sets off as the second finger comes
       down, not as it lifts */
    let lastTap: { t: number; x: number; y: number } | null = null;
    const onStart = (event: TouchEvent) => {
      fingerRef.current = true;
      // (?sdprobe: every touch's frames, whatever it turns into)
      if (PROBING && event.touches.length === 1) probeMove(`touch:${(event.target as Element | null)?.closest?.('[data-day-band], .sd-pill') ? 'reading' : 'post'}`, 900);
      if (busy()) return;
      if (event.touches.length === 2) {
        if (pressRef.current) {
          window.clearTimeout(pressRef.current.timer);
          window.clearTimeout(pressRef.current.arm);
        }
        uncharge(pressRef.current);
        if (pressRef.current?.way === 'back') endBack(false);
        pressRef.current = null;
        if (!reelRef.current && restingRef.current) {
          pinchRef.current = { span: span(event.touches), done: false, top: scroller.scrollTop, held: false };
          bandRef.current?.shut();
        }
        return;
      }
      if (event.touches.length !== 1) return;
      const touch = event.touches[0];
      // (a reel open with no finger on it, its own lost: this one runs it, and lands it as it lifts)
      if (reelRef.current && !reelRef.current.armed) {
        pressRef.current = { x: touch.clientX, y: touch.clientY, t0: performance.now(), ts: event.timeStamp, timer: 0, arm: 0, way: 'reel', lastX: touch.clientX, lastT: event.timeStamp, vx: 0, dx: 0, dy: 0, charge: null, slides: null };
        return;
      }
      const target = event.target as Element | null;
      if (dayFloatOn() && lastTap && !target?.closest?.('[data-day-band], .sd-pill, .sd-detail')) {
        const was = lastTap;
        lastTap = null;
        if (event.timeStamp - was.t < (DOUBLE_TAP_TEST || DOUBLE_TAP_MS) && Math.hypot(touch.clientX - was.x, touch.clientY - was.y) < DOUBLE_TAP_SLOP && restingRef.current && !bandRef.current?.open()) {
          pressRef.current = null;
          disarm();
          swallowRef.current = performance.now() + 500;
          fitTo(!fitRef.current);
          return;
        }
      }
      if (target?.closest?.('[data-day-band], .sd-pill, .sd-detail')) {
        bandPress = dayFloatOn() ? { x: touch.clientX, y: touch.clientY, lx: touch.clientX, card: Boolean(target.closest('.sd-detail')), capTop: (target.closest<HTMLElement>('.sd-detail-cap')?.scrollTop ?? 0) <= 0, row: Boolean(target.closest('.sd-ck')), own: Boolean(target.closest('button, a, [role="radio"], [role="button"], [role="tab"]')), chip: Boolean(target.closest('[role="radio"], .st-strip, .st-seg')) } : null;
        // (the reading gives under the finger at once, as a button does: dayStage.css [data-press])
        if (bandPress && !bandPress.own && !bandRef.current?.open() && !dayFloatOn()) stageRef.current?.setAttribute('data-press', '');
        window.clearTimeout(scrubTimer);
        scrubTimer = bandPress && !bandPress.card ? window.setTimeout(scrubStart, SCRUB_HOLD_MS) : 0;
        return;
      }
      const at: Press = { x: touch.clientX, y: touch.clientY, t0: performance.now(), ts: event.timeStamp, timer: 0, arm: 0, way: null, lastX: touch.clientX, lastT: event.timeStamp, vx: 0, dx: 0, dy: 0, charge: null, slides: (event.target as Element | null)?.closest?.<HTMLElement>('.sd-slides') ?? null };
      pressRef.current = at;
      at.timer = window.setTimeout(() => openReel(at), LONG_MS);
      at.arm = window.setTimeout(() => armReel(at), HOLD_FROM_MS);
    };
    const onMove = (event: TouchEvent) => {
      if (pinchRef.current && event.touches.length === 2) {
        const pinch = pinchRef.current;
        if (!pinch.held && Math.abs(scroller.scrollTop - pinch.top) > 0.5) {
          pinch.held = true;
          scroller.style.overflowY = 'hidden';
          setScroll(scroller, pinch.top);
        }
        if (pinch.done || busy()) return;
        const ratio = span(event.touches) / Math.max(1, pinch.span);
        // (far enough to be sure: the change is the stage's from here, whatever the fingers do next)
        if (!fitRef.current && ratio < PINCH_IN) {
          pinch.done = true;
          fitTo(true);
        } else if (fitRef.current && ratio > PINCH_OUT) {
          pinch.done = true;
          fitTo(false);
        } else if (fitRef.current && ratio < PINCH_HOME) {
          pinch.done = true;
          goBack();
        }
        return;
      }
      if (bandPress && event.touches.length === 1) {
        const touch = event.touches[0];
        const dy = touch.clientY - bandPress.y;
        const dx = touch.clientX - bandPress.x;
        bandPress.lx = touch.clientX;
        if (scrubbing) {
          scrubAt(touch.clientX);
          return;
        }
        // (moved before the hold is up: a slide or a pull, never the reads)
        if (scrubTimer && Math.hypot(dx, dy) > SIDE_SLOP) {
          window.clearTimeout(scrubTimer);
          scrubTimer = 0;
        }
        // (plainly a pull: the bar held still sideways, put back on its rest if it had begun to go)
        if (!bandPress.side && !bandPress.pull && Math.abs(dy) > SIDE_SLOP && Math.abs(dy) > Math.abs(dx)) {
          bandPress.pull = true;
        }
        // (far enough: open (or shut) now, as the finger goes, not once it lifts)
        if (bandPress.pull && !bandPress.done && !busy()) {
          const band = bandRef.current;
          if (band && dy < -PULL_OPEN && !band.open() && !bandPress.card) {
            bandPress.done = true;
            stageRef.current?.removeAttribute('data-press');
            band.toggle();
          } else if (band && dy > PULL_OPEN && band.open() && bandPress.capTop) {
            bandPress.done = true;
            stageRef.current?.removeAttribute('data-press');
            band.shut();
          }
        }
        // (sideways: the browser's own scroll of the bar has it; the press's dip let go of, the bar glides as it is)
        if (!bandPress.side && !bandPress.pull && Math.abs(dx) > SIDE_SLOP && Math.abs(dx) > Math.abs(dy)) {
          bandPress.side = true;
          stageRef.current?.removeAttribute('data-press');
        }
        return;
      }
      const at = pressRef.current;
      const touch = event.touches[0];
      if (!at || !touch) return;
      if (at.way === 'reel') {
        send('move', touch.clientX, touch.clientY);
        return;
      }
      const dx = touch.clientX - at.x;
      const dy = touch.clientY - at.y;
      at.dx = dx;
      at.dy = dy;
      if (!at.way && Math.hypot(dx, dy) > LONG_SLOP) {
        window.clearTimeout(at.timer);
        window.clearTimeout(at.arm);
        uncharge(at);
        // (a carousel past its first slide keeps a swipe right for its slides)
        // (floating: no swipe back of the stage's own: the screen's edge is Safari's, and sideways is a carousel's)
        at.way = !dayFloatOn() && dx > TAKE && dx > Math.abs(dy) * 1.3 && !busy() && !(at.slides && at.slides.scrollLeft > 4) ? 'back' : 'scroll';
        if (at.way === 'back') beginBack(touch.clientY);
      }
      if (at.way === 'back') {
        const dt = Math.max(1, event.timeStamp - at.lastT);
        at.vx = at.vx * 0.35 + ((touch.clientX - at.lastX) / dt) * 0.65;
        at.lastX = touch.clientX;
        at.lastT = event.timeStamp;
        moveBack(dx);
      }
    };
    const onEnd = (event: TouchEvent) => {
      fingerRef.current = event.touches.length > 0;
      if (bandPress) {
        const press = bandPress;
        bandPress = null;
        // (a pull: its move already set off; the bar's sideways scroll back once that move is over)
        if (press.done) {
          stageRef.current?.removeAttribute('data-press');
          swallowRef.current = performance.now() + 300;
          return;
        }
        // (the reads let go of: the one under the finger stays; nothing of a tap's)
        if (scrubEnd()) {
          stageRef.current?.removeAttribute('data-press');
          swallowRef.current = performance.now() + 400;
          return;
        }
        // (a slide of the bar: whatever it came to rest on, now the finger is off it)
        if (press.side) {
          stageRef.current?.removeAttribute('data-press');
          swallowRef.current = performance.now() + 300;
          barCheck();
          return;
        }
        // (the reading let go of: it comes back up from its dip as the finger lifts)
        const unpress = () => stageRef.current?.removeAttribute('data-press');
        const touch = event.changedTouches[0];
        const band = bandRef.current;
        if (!touch || !band || busy()) {
          unpress();
          return;
        }
        const dx = touch.clientX - press.x;
        const dy = touch.clientY - press.y;
        const upright = Math.abs(dy) > Math.abs(dx);
        /* (a tap on the reading: the rest of it, on its sheet (user, Dec 1: the way home is pulling the reading up, not a tap);
           on the open sheet, a tap shuts it. Swiped down: shut. Swiped up: opens it, as a pull-up menu opens (user, Dec 1: the way back is a slide to the right along the bar)) */
        /* (a swipe up opens the rest of the reading, a swipe down shuts it; a tap on the bar does neither (user, Dec 1: "disable
           tap to open the reading. Swipe and down"): the bar's taps are the handle's and the hold's) */
        if (upright && dy < -24) {
          unpress();
          if (!band.open() && !press.card) band.toggle();
        } else if (upright && dy > 24) {
          unpress();
          // (a caption scrolled down a way takes its swipe down back up first; from its first line, the card shuts)
          if (band.open() && press.capTop) band.shut();
        } else unpress();
        swallowRef.current = performance.now() + 300;
        return;
      }
      if (pinchRef.current && event.touches.length < 2) {
        const pinch = pinchRef.current;
        pinchRef.current = null;
        swallowRef.current = performance.now() + 400;
        if (pinch.held) {
          scroller.style.overflowY = '';
          setScroll(scroller, liveRef.current * dims().P);
        }
        // (a reel laid unseen as the first finger held: let go of once the change is over)
        disarmAfter(FIT_MS + 80);
        return;
      }
      const at = pressRef.current;
      if (!at) return;
      pressRef.current = null;
      window.clearTimeout(at.timer);
      window.clearTimeout(at.arm);
      uncharge(at);
      if (at.way === 'reel') {
        const touch = event.changedTouches[0];
        send('end', touch?.clientX ?? at.x, touch?.clientY ?? at.y);
        return;
      }
      if (at.way === 'back') {
        // (home: the cue filled, or a flick; otherwise the cue goes back out and nothing else has moved)
        const home = at.dx >= BACK_TRIGGER || (at.vx > BACK_FLICK && at.dx > BACK_FLICK_MIN);
        endBack(home);
        if (!home) disarmAfter(240);
        return;
      }
      // (a scroll: once it has come to rest; a tap: now)
      if (at.way === 'scroll') disarmAfter(REST_MS + 360);
      else {
        disarm();
        /* (a quick still tap on the post: the first of a double tap, maybe. Timed by the touches' own times, not by when
           this runs: just after a landing the page is busy a moment, and a quick tap read as a long one, the double tap
           missed, Dec 1) */
        if (dayFloatOn() && !at.way && event.timeStamp - at.ts < TAP_MS) lastTap = { t: event.timeStamp, x: at.x, y: at.y };
      }
    };
    // (on the stage, not the scroller: a touch on the reel's own layer over it reaches them too)
    el.addEventListener('touchstart', onStart, { passive: true });
    el.addEventListener('touchmove', onMove, { passive: true });
    el.addEventListener('touchend', onEnd, { passive: true });
    el.addEventListener('touchcancel', onEnd, { passive: true });
    return () => {
      el.removeEventListener('touchstart', onStart);
      el.removeEventListener('touchmove', onMove);
      el.removeEventListener('touchend', onEnd);
      el.removeEventListener('touchcancel', onEnd);
      bar?.removeEventListener('scroll', onBarScroll);
      bar?.removeEventListener('click', refuseScrubClick, true);
      scrubEnd();
      window.clearTimeout(disarmTimer);
      document.removeEventListener('gesturestart', refuseGesture);
      document.removeEventListener('gesturechange', refuseGesture);
    };
    // (readings: stable, read through refs)
  }, [readings]);

  /* a tap on the post: the rest of its reading (DayBand), never after a gesture of the stage's own. Floating: a double
     tap on the post shows it whole or fills the screen with it (user, Dec 1: a single tap "can easily get triggered…
     accidentally"; a double tap is "like a like on Instagram: you really liked the post so want to see it whole"), a
     single one does nothing; the way home is a tap on the reading; the rest of the reading is the reading's own (swiped
     up), and a tap anywhere shuts it first */
  const tap = useCallback(() => {
    if (performance.now() < swallowRef.current || movingRef.current || closingRef.current) return;
    if (!dayFloatOn()) {
      bandRef.current?.toggle();
      return;
    }
    // (floating: the double tap is read off the touches; a tap on the post only shuts the open sheet)
    if (bandRef.current?.open()) bandRef.current.shut();
  }, []);

  /* ── drawn ── */

  const pages = [];
  const from = Math.max(0, centreAt - PAGES_BEFORE);
  const to = Math.min(count - 1, centreAt + PAGES_AFTER);
  for (let place = from; place <= to; place += 1) {
    if (OFF & 4 && !landed && place !== centreAt) continue;
    const item = layout.items[place];
    const post = item?.day ? posts.get(item.day)?.[item.slot] ?? null : null;
    /* (shown whole, the post under the one in view starts small enough to lie wholly behind it, its own size reached as
       it is uncovered: at the 0.9 of every post, a taller or wider one showed round the one over it as a swipe began, the
       user Dec 1 "next image also is already sitting under the current image") */
    const prevItem = layout.items[place - 1];
    const prevPost = prevItem?.day ? posts.get(prevItem.day)?.[prevItem.slot] ?? null : null;
    const coverOf = (one: StreamPost | null) => {
      const size = one?.thumbnailUrl ? naturals.get(one.thumbnailUrl) : undefined;
      return size ? whole(size, room) : null;
    };
    const above = coverOf(prevPost);
    const mine = coverOf(post);
    const under = above && mine ? Math.min(0.9, (0.96 * above.width) / mine.width, (0.96 * above.height) / mine.height) : 0.9;
    pages.push(
      <Page
        key={post ? `p:${post.key}` : `x:${item?.day}:${item?.slot}`}
        place={place}
        count={count}
        height={P}
        width={W}
        post={post}
        fit={fit}
        room={room}
        near={Boolean(landed && post && slidesFor === post.key)}
        go={post && slideGo && slideGo.key === post.key ? slideGo.n : 0}
        playing={Boolean(landed && !(reel && !reel.armed) && place === centreAt && post && playFor === post.key)}
        dots={bandFoot + BAND_TALL + 14}
        /* (floating: the light of the posts either side read once the way in is over, never while it runs) */
        glow={!dayFloatOn() || landed || (place === centreAt && !(OFF & 8))}
        here={place === centreAt}
        under={under}
      />,
    );
  }
  const reelPost = useCallback((place: number) => postAt(place), [postAt]);
  // (the day each place is in, from the layout: known for days not loaded yet too)
  const reelDay = useCallback((place: number) => layoutRef.current.items[place]?.day ?? null, []);
  const head = layout.head;
  /* the rest of the reading open (a tap): the glass turns solid where it stands, and that solid shape grows into the
     sheet the whole reading stands on as the words rise (the glass's own shape at first, then the sheet's), on the
     words' own clock; shut, the same back (user, Nov 30: the glass then a sheet fading in "feels very random") */
  const pillMoveRef = useRef<Animation | null>(null);
  const rowMovesRef = useRef<Animation[]>([]);
  const sheetMoveRef = useRef<Animation | null>(null);
  const moreMoveRef = useRef<Animation | null>(null);
  const barFreeRef = useRef(0);
  const onOpen = useCallback((open: boolean, rise: number, ms: number, moving: boolean) => {
    const stage = stageRef.current;
    /* floating: two slides on the compositor, set off together: the card up from under the screen to just under where the
       bar stood, and the bar up by the card's height, on it. Turned back mid-way, each goes from where it is */
    if (dayFloatOn()) {
      const move = detailRef.current;
      const rest = 'translate3d(0px, 0px, 0px)';
      // (where it stands: read off the page only if a move is under way, turned back; at rest it is where it was put)
      const midway = pillMoveRef.current?.playState === 'running';
      const from = move ? (midway ? getComputedStyle(move).transform : move.style.transform || 'none') : 'none';
      pillMoveRef.current?.cancel();
      pillMoveRef.current = null;
      rowMovesRef.current.forEach((row) => row.cancel());
      rowMovesRef.current = [];
      const lift = open ? rise + DETAIL_GAP : 0;
      const to = lift ? `translate3d(0px, ${px(-lift)}px, 0px)` : rest;
      if (move) move.style.transform = lift ? to : '';
      if (!moving || reducedMotion() || !move) return;
      const rows = Array.from(move.querySelectorAll<HTMLElement>('.sd-detail-body > *'));
      const fromAt = from === 'none' ? rest : from;
      const total = STILL_LEAD + (open ? DETAIL_IN_MS : DETAIL_OUT_MS);
      const lead = STILL_LEAD / total;
      if (open) {
        pillMoveRef.current = move.animate(
          [{ transform: fromAt, offset: 0 }, { transform: fromAt, offset: lead, easing: DETAIL_IN_EASE }, { transform: to, offset: 1 }],
          { duration: total, easing: 'linear' },
        );
        const down = { opacity: 0, transform: 'translate3d(0px, 18px, 0px)' };
        // (each row's own stretch of the card's clock, so all of it ends as the card lands: one end, not four)
        rowMovesRef.current = rows.map((row, index) => {
          const wait = Math.min(0.7, (STILL_LEAD + DETAIL_ROW_FROM + index * DETAIL_ROW_STEP) / total);
          return row.animate(
            [{ ...down, offset: 0 }, { ...down, offset: wait, easing: DETAIL_IN_EASE }, { opacity: 1, transform: 'translate3d(0px, 0px, 0px)', offset: 1 }],
            { duration: total, easing: 'linear' },
          );
        });
      } else {
        // (gone in the first stretch of the card's own clock and kept gone to its end, never held after it: a held end ran
        // on the page's thread, ~64 ms frames, probed Dec 1. Down out of sight, they are whole again for the next time)
        const gone = lead + (1 - lead) * 0.36;
        rowMovesRef.current = rows.map((row) => row.animate([{ opacity: 1, offset: 0 }, { opacity: 1, offset: lead }, { opacity: 0, offset: gone }, { opacity: 0, offset: 1 }], { duration: total, easing: 'linear' }));
        pillMoveRef.current = move.animate(
          [{ transform: fromAt, offset: 0 }, { transform: fromAt, offset: lead, easing: DETAIL_OUT_EASE }, { transform: to, offset: 1 }],
          { duration: total, easing: 'linear' },
        );
      }
      probeMove(open ? 'sheet-open' : 'sheet-shut', total, { lift: Math.round(lift) });
      return;
    }
    stage?.toggleAttribute('data-open', open);
    /* (the bar's box clips the reading to the glass; its sheet rises past it, so while it is open the box lets it be (its
       scroll held by a transform instead, nothing seen to move), and takes it back once the sheet is down) */
    const bar = barRef.current;
    window.clearTimeout(barFreeRef.current);
    if (bar && open) bar.setAttribute('data-free', '');
    else if (bar) {
      barFreeRef.current = window.setTimeout(() => {
        if (stageRef.current?.hasAttribute('data-open')) return;
        bar.removeAttribute('data-free');
        bar.style.scrollSnapType = 'none';
        bar.scrollLeft = BAR_REVEAL;
        void bar.offsetWidth;
        bar.style.scrollSnapType = '';
      }, ms + 40);
    }
    const pill = pillRef.current;
    const sheet = stage?.querySelector<HTMLElement>('.st-day-band-sheet') ?? null;
    pillMoveRef.current?.cancel();
    pillMoveRef.current = null;
    sheetMoveRef.current?.cancel();
    sheetMoveRef.current = null;
    moreMoveRef.current?.cancel();
    moreMoveRef.current = null;
    if (!moving || reducedMotion()) return;
    const timing = { duration: ms, easing: DAY_EASE_CSS };
    // (the rest of the reading seen only on the sheet: in once the sheet has grown under it, out before it shrinks away)
    const more = stage?.querySelector<HTMLElement>('.st-band-more') ?? null;
    moreMoveRef.current = more?.animate(
      open
        ? [{ opacity: 0, offset: 0 }, { opacity: 0, offset: 0.38 }, { opacity: 1, offset: 0.75 }, { opacity: 1, offset: 1 }]
        : [{ opacity: 1, offset: 0 }, { opacity: 0, offset: 0.3 }, { opacity: 0, offset: 1 }],
      timing,
    ) ?? null;
    // (the glass's own shape inside the sheet's box: the sheet stands SHEET_OVER above the line, the glass PILL_ABOVE)
    if (sheet) {
      const tall = sheet.offsetHeight;
      const glass = `inset(${SHEET_OVER - PILL_ABOVE}px ${PILL_SIDE}px ${Math.max(0, tall - (SHEET_OVER - PILL_ABOVE) - pillTall())}px ${PILL_SIDE}px round 34px)`;
      const whole = 'inset(0px 0px 0px 0px round 26px 26px 0px 0px)';
      sheetMoveRef.current = sheet.animate(
        open
          ? [{ clipPath: glass, opacity: 0, offset: 0 }, { clipPath: glass, opacity: 1, offset: 0.22 }, { clipPath: whole, opacity: 1, offset: 1 }]
          : [{ clipPath: whole, opacity: 1, offset: 0 }, { clipPath: glass, opacity: 1, offset: 0.72 }, { clipPath: glass, opacity: 0, offset: 1 }],
        timing,
      );
    }
    if (!pill || fitRef.current) return;
    const up = `translate3d(0px, ${px(-rise)}px, 0px)`;
    const rest = 'translate3d(0px, 0px, 0px)';
    // (the glass goes as the solid comes over it, in its place; and comes back as the solid gives way to it)
    pillMoveRef.current = open
      ? pill.animate([{ transform: rest, opacity: 1, offset: 0 }, { opacity: 0, offset: 0.24 }, { transform: up, opacity: 0, offset: 1 }], { ...timing, fill: 'forwards' })
      : pill.animate([{ transform: up, opacity: 0, offset: 0 }, { opacity: 0, offset: 0.7 }, { transform: rest, opacity: 1, offset: 1 }], timing);
  }, []);

  // (what the bar slid left would do for the post at rest: its slides, or its preview played or stopped; nothing for a photo)
  const restPost = postAt(centreAt);
  const moreKind: MoreKind = restPost ? (restPost.slides.length > 1 ? 'slides' : restPost.previewUrl ? (playFor === restPost.key ? 'stop' : 'play') : null) : null;

  return createPortal(
    <div
      ref={stageRef}
      className="sd-stage"
      data-day-stage=""
      data-fit={fit ? '' : undefined}
      data-curtain={fit && !dayFloatOn() ? '' : undefined}
      data-light={lightApp() ? '' : undefined}
      data-float={dayFloatOn() ? '' : undefined}
      data-reel={reel && !reel.armed ? '' : undefined}
      style={{ top, height: P, '--sd-cx': `${W / 2}px`, '--sd-cy': `${room.top + room.height / 2}px`, '--sd-over': `${over}px`, '--sd-room-top': `${room.top}px`, '--sd-room-h': `${room.height}px`, '--sd-room-left': `${room.left}px`, '--sd-room-w': `${room.width}px` } as CSSProperties}
    >
      <div ref={groundRef} className="sd-ground" />
      <div ref={scrollRef} className="sd-scroll" onClick={tap}>
        <div className="sd-content" style={{ height: Math.max(1, count) * P }}>
          <Marks count={count} height={P} />
          {pages}
        </div>
      </div>
      {/* the reading's glass over a post filling the screen (the dock's own; its own layer, not the band's: there the
          browser would blur nothing behind it) */}
      {/* the swipe back's cue: comes in from the screen's edge with the finger, full once letting go goes home */}
      <span ref={cueRef} aria-hidden="true" className="sd-back-cue">
        <svg viewBox="0 0 24 24" width="22" height="22" fill="none" stroke="currentColor" strokeWidth="2.6" strokeLinecap="round" strokeLinejoin="round">
          <path d="M14.5 5.5 8 12l6.5 6.5" />
        </svg>
      </span>
      {/* the bar: a sideways scroller of the browser's own, the glass and the reading on its seat, and under it on either side
          a button it uncovers as it is slid (DayStage: barCheck): the way home on the left, more of the post on the right */}
      {/* (floating: the rest of the reading's card, in a box that ends at the bar's top edge, tucked under that edge till the
          reading is opened; opening slides the card alone up out of the bar, to stand over it. The bar never moves: a native
          scroller and its glass moved with a transform had WebKit stall as each move set off and ended, ~70 ms and ~150 ms,
          probed Dec 1) */}
      {dayFloatOn() ? (
        <div ref={dockRef} className="sd-dock" style={{ bottom: bandFoot - PILL_BELOW + pillTall() }}>
          <div ref={detailRef} className="sd-detail" style={{ left: PILL_SIDE, right: PILL_SIDE, '--sd-cap-max': `${capMax}px` } as CSSProperties}>
            <div ref={setDetailHost} className="sd-detail-host" />
          </div>
        </div>
      ) : null}
      <div ref={barRef} className="sd-bar" data-more={moreKind ? '' : undefined} style={{ '--sd-reveal': `${BAR_REVEAL}px`, bottom: bandFoot - PILL_BELOW, height: pillTall() } as CSSProperties}>
        <div className="sd-bar-track">
          <i aria-hidden="true" className="sd-bar-mark" style={{ left: 0 }} />
          <i aria-hidden="true" className="sd-bar-mark" style={{ left: BAR_REVEAL }} />
          <i aria-hidden="true" className="sd-bar-mark" data-more="" style={{ left: BAR_REVEAL * 2 }} />
          <div className="sd-bar-under" data-side="back" style={{ left: 0 }}>
            <div className="sd-bar-hold" style={{ left: 0, width: W }}>
              <span className="sd-act" data-side="back" style={{ left: PILL_SIDE }}>
                {/* (taken: the block floods from its mark with the app's red, the words turning white: dayStage.css [data-go]) */}
                <span className="sd-act-flood" />
                <ActFace mark={<BackMark />} word={home} />
              </span>
            </div>
          </div>
          {/* (the seat the stage's own size and place, so the glass and the reading sit where they always have; the bar's box clips
              it to the glass, but while the reading's sheet is open: data-free) */}
          <div className="sd-bar-seat" style={{ left: BAR_REVEAL, width: W, height: P, bottom: -(bandFoot - PILL_BELOW) }}>
            <span ref={pillRef} aria-hidden="true" className="sd-pill" style={{ left: PILL_SIDE, right: PILL_SIDE, bottom: bandFoot - PILL_BELOW, height: pillTall() }} />
            <DayBand ref={bandRef} first={postAt(startAt)} place={startAt} bottom={bandFoot} fall={BAND_FALL} feeders={feeders} solo={Boolean(scope.handle)} onFeeder={onFeeder} onOpen={onOpen} calm={dayFloatOn()} restHost={dayFloatOn() ? detailHost : null} />
          </div>
          <div className="sd-bar-under" data-side="more" data-kind={moreKind ?? undefined} style={{ left: BAR_REVEAL + W }}>
            <div className="sd-bar-hold" style={{ right: 0, width: W }}>
              <span className="sd-act" data-side="more" style={{ right: PILL_SIDE }}>
                <span className="sd-act-flood" />
                <ActFace mark={<MoreMarks />} word={moreRef.current.word(moreKind)} />
              </span>
            </div>
          </div>
        </div>
      </div>
      {reel ? (
        <DayReel
          count={count}
          postAt={reelPost}
          dayAt={reelDay}
          at={reel.at}
          from={reel.from}
          ratio={reel.ratio}
          anchor={reel.anchor}
          width={W}
          safeTop={head + 8}
          safeBottom={over + (live ?? size.height) - REEL_FOOT_ROOM}
          onNear={reelNear}
          band={bandRef.current}
          feeders={feeders}
          solo={Boolean(scope.handle)}
          jump={reelJump}
          onDone={reelDone}
          armed={reel.armed}
        />
      ) : null}
    </div>,
    host,
  );
}

export default DayStage;

// the new Day (DayStage) in place of the old (DayLayer): ?day=stage turns it on and keeps it on, ?day=layer turns it off
// (?day=float: the stage, floating over the frosted wall, kept on too; ?day=stage alone takes the float off)
let stageAsked: boolean | null = null;
let floatAsked: boolean | null = null;
export function dayStageOn(): boolean {
  if (stageAsked != null) return stageAsked;
  if (typeof window === 'undefined') return false;
  /* the floating Day is the Feed tab's Day (user, Dec 1: "I want this wired in our main feed tab itself"). A link can still
     ask for the others, and the browser keeps what it asked: ?day=layer the Day as it was, ?day=stage the curtain Day,
     ?day=float this one again */
  const search = window.location.search;
  try {
    const store = window.localStorage;
    if (/[?&]day=float\b/.test(search)) {
      store.setItem('fm-day-stage', '1');
      store.setItem('fm-day-float', '1');
    } else if (/[?&]day=stage\b/.test(search)) {
      store.setItem('fm-day-stage', '1');
      store.setItem('fm-day-float', '0');
    } else if (/[?&]day=layer\b/.test(search)) {
      store.setItem('fm-day-stage', '0');
      store.setItem('fm-day-float', '0');
    }
    stageAsked = store.getItem('fm-day-stage') !== '0';
    floatAsked = stageAsked && store.getItem('fm-day-float') !== '0';
  } catch {
    stageAsked = !/[?&]day=layer\b/.test(search);
    floatAsked = stageAsked && !/[?&]day=stage\b/.test(search);
  }
  return stageAsked;
}
export function dayFloatOn(): boolean {
  if (floatAsked == null) dayStageOn();
  return Boolean(floatAsked);
}
