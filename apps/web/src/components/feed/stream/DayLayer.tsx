'use client';

/* ─────────────────────────────────────────────────────────────
   DAY LAYER — a phone's Day view, as a layer over the grid.

   The page never becomes the cards: it stays the grid it was
   (WEEK or MONTH), and Day is a layer of the page laid over the
   screen where the page stands (from under the clock to under
   the toolbar), a scroller of its own, one card a swipe, the
   same cards the page drew before (PostCell: the 5:8 frame,
   slides, previews, the stack as it scrolls).

   Nothing scrolls the page to come or go, so nothing is copied
   and nothing is left unpainted: in, the tile's picture grows to
   its card as the grid zooms out behind it; out, the card's
   picture flies back into its tile as the grid zooms back in
   (swiped far, the page first goes to that tile behind the
   whole-screen card, the layer with it, in one frame). The post's
   number flies with it both ways (flightParts: rankFlight).

   Each move is laid out at its first frame and held there two
   frames before its clock runs (the first paint of a new layer
   would eat its start), and while it runs a swipe is refused: one
   Safari hands to the page would carry the layer away with it.
   The dock folds with the layer's scroll as it does with the
   page's (setScrollSource).
   ───────────────────────────────────────────────────────────── */

import { memo, useCallback, useEffect, useImperativeHandle, useLayoutEffect, useMemo, useRef, useState, type CSSProperties, type Ref } from 'react';
import { createPortal, flushSync } from 'react-dom';
import DayReel, { type ReelRect } from '@/components/feed/stream/DayReel';
import PostCell, { DECK_TAIL, PlaceholderCell, STATUS_SHADE_PAST } from '@/components/feed/stream/PostCell';
import { Blur, warmBlur } from '@/components/feed/stream/PostMedia';
import { DAY_HOLD_MS, DAY_MOVE_MS, PRIME_FRAMES, frames, heldReady, layDayMove, layRise, shifted, steady } from '@/components/feed/stream/dayMove';
import { cardPage, type RankEnd } from '@/components/feed/stream/flightParts';
import DayBand, { type DayBandHandle } from '@/components/feed/stream/DayBand';
import type { StreamFeeder, StreamIndex, StreamPost, StreamScope } from '@/lib/feedStream/contract';
import { computeLayout, type StreamInsets } from '@/lib/feedStream/layout';
import { CARRY_EASE_CSS, endFlight, flightDone, padFlight, reducedMotion, releaseFlight, run, startFlight, type Flight } from '@/lib/feedStream/motion';
import { logMove } from '@/lib/feedStream/moveLog';
import { DAY_REEL_EVENT, nextMotion, type DayReelDetail, type DayReelPhase } from '@/lib/feedStream/nextMotion';
import { playHaptic } from '@/lib/haptics';
import { useDayPosts } from '@/lib/feedStream/store';
import { markScrollJump, setScrollSource } from '@/lib/useCompressedOnScroll';
import { ms } from '@/lib/tempo';

// one move in or out, and how long it is held at its first frame (dayMove)
/* (a phone's way in and out of the Day at the finger's pace, not the app's slow tempo: the Day is browsed quickly, user
   Nov 30 "browsing just feels like… it's taking so long". The wide Day keeps DAY_MOVE_MS) */
const MOVE_MS = 400;
const HOLD_MS = DAY_HOLD_MS;
// the cards mounted either side of the one in view (the next one loads before a swipe brings it)
const AROUND = 3;
// ...laid round the post in view again once it is this far from where they were
const RELAY_AT = 2;
// the days asked for either side of it, in cards
const DAYS_AROUND = 6;
// the blurs of the cards this many either side made ahead, this long after the deck rests
const WARM_AROUND = AROUND + 2;
const WARM_AFTER_MS = 60;
// the page's colours go to the cards' dark this far into the move in, and back this far into the move out
const DARK_IN_AT = 0.4;
const DARK_OUT_AT = 0.5;
/* (next motion: the cover and its blur open as one window over a clear grid, the ground whole only once it covers the
   screen, and gone at once going home: the page's colours turn with it, so Safari's bars never darken over a light grid) */
const WINDOW_DARK_IN_AT = 0.62;
const WINDOW_DARK_OUT_AT = 0.08;
const darkInAt = () => (nextMotion() ? WINDOW_DARK_IN_AT : DARK_IN_AT);
const darkOutAt = () => (nextMotion() ? WINDOW_DARK_OUT_AT : DARK_OUT_AT);
// (a close's first pose held this long inside its clock, for the heavy frame its release brings: releaseFlight's lead)
const CLOSE_LEAD_MS = 110;
// (...and from a drag, whose layers are already drawn: shorter, the cover having stood still since the finger lifted)
const DRAG_LEAD_MS = 110;
/* The layer's own ground (the cards' dark), the one ground of the whole screen through a move: it comes over the
   zooming grid evenly, so nothing of the page (its gaps, three times their size, the strip under the clock) is left
   light round the card, and lifts evenly as the grid zooms back (dayMove). The card's own ground comes in once its
   picture covers most of the screen, and goes before the ground lifts */
const GROUND = 'rgb(20, 20, 22)';
const GROUND_CLEAR = 'rgba(20, 20, 22, 0)';
// the swiped-far way out: how long the page is given to draw the tile it went to
const TILE_WAIT_FRAMES = 24;
// the way in: how long the card it carries is given to be drawn (its day still coming in)
const CELL_WAIT_FRAMES = 12;
// ...and its blur (next motion), at most
const BLUR_WAIT_MS = 160;
/* (a move setting off, said as the page's own moves say it: the dock holds its frost over a range picked from it till
   then, and without it let go only after its fallback wait, so a move from the dock flew under the frost) */
const PAGE_MOVES_EVENT = 'fm:page-moves';
/* The pager (the desktop Day's way between posts, lib/feedStream/dayWide.ts): the post in view drifts up by DRIFT of a
   page (eased in) and darkens by SINK as the next comes up over it under the finger; past either end the deck gives
   RUBBER of the finger's way. Let go, the step ends as the compositor's own animation (springOf, below) */
const DRIFT = 0.34;
const SINK = 0.28;
const RUBBER = 0.3;
/* How one post gives way to the next (user, Nov 30: "the switching of cards can be done better"), ?swap= to try them:
   - diffuse (the user's own ask, Nov 29: "the page diffuses, picture and bg"): the next comes up under the finger out of a
     haze of its own colours (no edge, no dark band over the one in view), while the one in view drifts up, sinks a
     little (SINK_SOFT) and melts into its own blur (its picture down to 1 − DIFFUSE over it);
   - stack (Nov 30 morning's): the same drift, a deeper sink, a dark fall over the coming post's edge;
   - strip: the two go up together, one sheet, as a reels feed does */
type Swap = 'place' | 'reveal' | 'diffuse' | 'stack' | 'strip';
let swapAsked: Swap | null = null;
function swapLook(): Swap {
  if (swapAsked) return swapAsked;
  const asked = typeof window === 'undefined' ? null : new URLSearchParams(window.location.search).get('swap');
  swapAsked = asked === 'reveal' || asked === 'diffuse' || asked === 'stack' || asked === 'strip' ? asked : 'place';
  return swapAsked;
}
/* place (the default, user Nov 30: "in its place, like the image will reveal… no swiping… under that image, or over
   that image if you want to go upwards", then "not the whole picture diffusing: a strip of blur that unveils, a curtain
   raiser"): nothing travels. The next post waits whole under the one in view (a touch dimmed and smaller); the swipe
   raises the one in view like a curtain, its hem a soft strip of its own blur HEM tall, on the finger, unveiling the one
   under it. Back down, the one before comes down over it the same way. The hem runs from under the screen's foot to over
   its top: a post's whole way is the page and a hem (the finger 1:1 with the hem) */
/* (Nov 30, user on the first curtain: "no blur or smoothness to it, and way too fast… a mid swipe stall should show
   half of each": the hem is two strips of blur meeting at the edge, the one in view's melting down over it and the one
   under it's coming up out of it, and a let-go never runs faster than a steady glide) */
const HEM = 300;
// (where on the hem the edge stands: the one in view's blur thickest there, and the share of it past the edge)
const HEM_PEAK = 0.62;
/* the edge from the deck's foot (the hems coming in under the finger over its first HEM_IN of the way) to just over the
   screen's top, the one under's blur clearing over the last stretch (from HEM_CLEAR): a post's whole way, CURTAIN_RUN */
const CURTAIN_RUN = (H: number) => H + HEM * (1 - HEM_PEAK) + 8;
const edgeAt = (p: number, H: number) => H - p * CURTAIN_RUN(H);
const HEM_IN = 0.05;
const HEM_CLEAR = 0.6;
/* (the finger's way for a whole post: CURTAIN_SPAN of the curtain's, the edge running ahead of the finger. User Nov 30:
   "need to scroll too much to transform the page") */
const CURTAIN_SPAN = 0.55;
const PLACE_UNDER_DIM = 0.22;
const PLACE_UNDER_SCALE = 0.015;
/* reveal (the default, user Nov 30: "a smooth blur reveal based on swipe movement… you start and stop you can see half
   of this and next post"): diffuse, and the coming post comes up as its own blur and sharpens as it arrives (its picture
   from REVEAL_FROM over it), so a swipe held half way shows the two half revealed, and a swipe back blurs it away again */
const REVEAL_FROM = 0.02;
const SINK_SOFT = 0.16;
const DIFFUSE = 0.82;
/* The let-go (user, Nov 30: the scroll not yet premium): a spring that sets off at the finger's own speed as it lifts
   and comes to rest on the post without passing it (critically damped, quicker if the finger was), never a curve of its
   own that launched the post the moment the finger left it. From still, a step lands within half a pixel in SPRING_MS
   (at the app's tempo), most of the way there in half that. Its path is the compositor's: STEP_SAMPLES keyframes */
// (the finger's own pace, not the app's slow tempo: people browse the Day quickly, user Nov 30 "it's taking so long";
// then, of the curtain at 300, "way too fast": a steady glide, a flick never throwing it faster than SPEED_CAP posts a ms)
const SPRING_MS = 520;
const SPEED_CAP = 0.0032;
const SPRING_EDGE = 9.2;
const STEP_SAMPLES = 30;
// a swipe goes on to the next post past COMMIT of a screen, or flicked faster than FLING_TAKES (posts a ms) as it lifts
// (a speed older than FLING_STALE_MS is a finger that stopped before lifting)
const COMMIT = 0.18;
const FLING_TAKES = 0.0006;
const FLING_STALE_MS = 140;
/* A step lays the cards round the post it goes to as it sets off (a card mounting is the heaviest frame there is: in
   the step, the compositor's own, it costs the move nothing; after it, a stall the next swipe began on). The post it
   lands on plays only once it has stood ACTIVE_AFTER_MS (a reel's clip never starting under a swipe) */
const RELAY_FRAMES = 2;
const ACTIVE_AFTER_MS = 200;
const clamp01 = (value: number) => Math.min(1, Math.max(0, value));
const smooth = (from: number, to: number, value: number) => {
  const t = clamp01((value - from) / (to - from));
  return t * t * (3 - 2 * t);
};
/* the spring between two places of the deck (in posts) set off at `speed` (posts a ms, + toward later posts), H the
   page's height: where it is at a time, and when it has landed */
function springOf(from: number, to: number, flung: number, H: number): { at: (t: number) => number; duration: number } {
  const gap = from - to;
  const speed = Math.max(-SPEED_CAP, Math.min(SPEED_CAP, flung));
  const edge = SPRING_EDGE / SPRING_MS;
  // (a finger quicker toward the post than the spring would go lands it quicker, never past it)
  const rate = gap * speed < 0 ? Math.max(edge, -speed / gap) : edge;
  const lean = speed + rate * gap;
  const at = (t: number) => to + (gap + lean * t) * Math.exp(-rate * t);
  const near = 0.5 / Math.max(1, H);
  let duration = 2000;
  for (let t = 40; t < 2000; t += 4) {
    if (Math.abs(at(t) - to) < near && Math.abs(at(t + 16) - to) < near) {
      duration = t;
      break;
    }
  }
  return { at, duration };
}

/* the curtain (place): a page's window (its foot at `edge`, the page's px; null: whole), the picture held in place inside
   it, and its hem (a strip of its own blur, centred on the edge, the blur in it held in place too) */
function curtainAt(edge: number | null, H: number, under = false, on = 0) {
  if (edge == null) return { clip: 'none', inner: 'none', innerY: 0, hem: 'translate3d(0px, 0px, 0px)', hemIn: 'none', hemOn: 0 };
  // (the one under it: whole, its own blur strip from the edge down, fading into it)
  const cut = under ? 0 : Math.min(0, edge - H);
  const top = under ? edge - HEM * 0.06 : edge - HEM * HEM_PEAK;
  const showing = on;
  return {
    clip: `translate3d(0px, ${cut.toFixed(2)}px, 0px)`,
    inner: `translate3d(0px, ${(-cut).toFixed(2)}px, 0px)`,
    innerY: -cut,
    hem: `translate3d(0px, ${top.toFixed(2)}px, 0px)`,
    hemIn: `translate3d(0px, ${(-top).toFixed(2)}px, 0px)`,
    hemOn: Number(showing.toFixed(3)),
  };
}
function curtainOf(el: HTMLElement) {
  const clip = el.querySelector<HTMLElement>(':scope > .st-day-clip');
  const inner = clip?.firstElementChild as HTMLElement | null;
  if (!clip || !inner) return null;
  const hem = el.querySelector<HTMLElement>(':scope > .st-day-hem');
  return { clip, inner, hem, hemIn: (hem?.firstElementChild as HTMLElement | null) ?? null };
}
/* Fill (user, Nov 30: "show the post in original size compared to fill… all in the same frame", a pinch): a page's
   picture grown about the screen's middle until it covers it (a reel losing a little of its sides, a square more), on
   the page's inner (inside the curtain's window, so the curtain stays on the finger). `amount` 0 is its own size */
type Fill = { t: number; s: number };
const NO_FILL: Fill = { t: 0, s: 1 };
function fillOf(el: HTMLElement, amount: number, H: number): Fill {
  if (amount <= 0) return NO_FILL;
  const cell = el.querySelector<HTMLElement>('[data-fill-h]');
  if (!cell) return NO_FILL;
  const top = Number(cell.dataset.fillTop);
  const tall = Math.max(1, Number(cell.dataset.fillH));
  if (!Number.isFinite(top)) return NO_FILL;
  const full = Math.max(1, H / tall);
  return { t: amount * full * (H / 2 - (top + tall / 2)), s: 1 + amount * (full - 1) };
}
const innerTransform = (innerY: number, fill: Fill) => `translate3d(0px, ${(innerY + fill.t).toFixed(2)}px, 0px)${Math.abs(fill.s - 1) > 1e-4 ? ` scale(${fill.s.toFixed(4)})` : ''}`;
// a page's place as a transform (moved, and in place grown or shrunk a touch about the screen's middle)
const poseTransform = (at: { y: number; scale?: number }) => `translate3d(0px, ${at.y.toFixed(2)}px, 0px)${at.scale != null && Math.abs(at.scale - 1) > 1e-4 ? ` scale(${at.scale.toFixed(4)})` : ''}`;
// a page's picture, the one thing its melt fades (no move touches it)
const pictureOfPage = (el: HTMLElement) => el.querySelector<HTMLElement>('[data-layer="frame"] [data-picture]');

/* The band (DayBand): its foot BAND_ABOVE over the foot of what Safari leaves the page (100dvh: its bar's top is ~16px
   under that), the room under it no longer lost (user, Nov 30, a screenshot circling the dark under the number: "can we
   add fixed number there and posts above adapts"); its ground falls BAND_FALL above. Its line and number stand BAND_TALL
   tall: every cover's picture is centred in the room over that, from the status bar's foot (PostCell `room`; user, Nov
   30: "images and fall need to be centred"), one taller than the room running on under the band */
const BAND_ABOVE = 14;
const BAND_TALL = 96;
/* the haze a coming post rises out of (diffuse, strip): its own blur, mirrored up over its top edge, this share of the
   page tall, fading to nothing at its top */
const HAZE = 0.32;
// (...grown whole by this share of the coming post's way in: none of it at rest, under the deck's foot with its post)
const HAZE_GROWN = 0.3;
// (stack: its dark edge's height)
const STACK_EDGE = 140;
const BAND_FALL = 230;
// a card a reel landed on plays, and the cards round it are laid, this long after the reel has gone
const LAND_SETTLE_MS = 320;
// the reel's room at the screen's foot (DayReel)
const REEL_FOOT_ROOM = 40;
/* A cover's gestures (nextMotion): held still this long it is a long press (the reel); moved this far first it is a
   swipe or a scroll. A swipe right this far goes back to the grid, and so does a pinch in to this share of its span */
const LONG_MS = 360;
// (held, the cover sinks to HOLD_SINK from HOLD_FROM_MS on: a tap or a swipe never sees it)
const HOLD_SINK = 0.955;
const HOLD_FROM_MS = 110;
const LONG_SLOP = 10;
const PINCH_TAKES = 0.82;
// (a pinch out fills the picture by FILL_GAIN of its spread (half again as wide: filled); let go, it settles in FILL_MS)
const FILL_GAIN = 2;
const FILL_MS = 240;
/* The swipe back (next motion): the cover follows the finger from its first move, the grid showing under it, so the
   way home is seen being taken, never a trigger fired blind (user, Nov 29: "user has to do it and wait hoping they did it
   correctly"). It goes a touch smaller as it goes (BACK_SHRINK by BACK_SHRINK_AT of the screen's width), the ground
   lifting off the grid (BACK_LIFT of it by BACK_LIFT_AT); past BACK_ARM of the width a disc at the screen's edge turns
   solid: letting go there (or flicking right) goes home from where the cover is, short of it springs back. No haptic
   counts: iOS gives the web none */
const BACK_ARM = 0.3;
/* (Nov 30, user: "back animation feels very bad and does not give a proper feedback": the cover now goes much smaller as
   it follows the finger, a card with corners, the ground off the grid by BACK_LIFT_AT, and the tile it goes home to
   wears a ring from the first move, solid once letting go takes it there; arming, the card dips a touch) */
const BACK_SHRINK = 0.4;
const BACK_SHRINK_AT = 0.6;
const BACK_LIFT = 1;
const BACK_LIFT_AT = 0.4;
const BACK_FOLLOW_Y = 0.6;
const BACK_CORNER = 34;
// (let go past its arm: the card from where the finger left it into its tile in this long)
const BACK_HOME_MS = 300;
// (drawn toward its tile: this share of the way there, and of the way to the tile's size, by the end of the drag)
const BACK_PULL = 0.65;
const BACK_SCALE_PULL = 0.7;
const BACK_SMALLEST = 0.28;
const BACK_FLICK = 0.5;
const BACK_FLICK_MIN = 36;
const BACK_SPRING_MS = 240;
const STILL_POSE = 'translate3d(0px, 0px, 0px) scale(1)';
// (a drag back's pose, handed from the finger to the way home it sets off: close starts from it)
type BackHome = { x: number; y: number; scale: number; box: { left: number; top: number; width: number; height: number; radius: number } };
type BackPose = { transform: string; origin: string; shade: HTMLElement; shadeFrom: number; cue: HTMLElement; ring: HTMLElement | null; home: BackHome | null };
// a reel run into days not loaded asks for them this often at most
const REEL_NEAR_MS = 260;
const setOff = () => window.dispatchEvent(new Event(PAGE_MOVES_EVENT));

export type DayStart = { key: string | null; day: string | null; seq: number; instant: boolean; at?: number };

export type DayLayerHandle = {
  // out to the grid, onto the post in view's tile; `then` once landed
  close: (then?: () => void) => void;
  // back to the newest post (a re-tap on the nav)
  toNewest: () => void;
};

type DayLayerProps = {
  ref?: Ref<DayLayerHandle>;
  start: DayStart;
  scope: StreamScope;
  index: StreamIndex;
  feeders: ReadonlyMap<string, StreamFeeder>;
  size: { width: number; height: number; insets: StreamInsets };
  // where the layer is put (the tab's own box, beside the stream: the grid's zoom never carries it)
  host: HTMLElement;
  // the grid under it (zoomed and faded as the layer comes and goes)
  page: () => HTMLElement | null;
  // a post's tile in the grid, when it is drawn
  tileOf: (key: string) => HTMLElement | null;
  // the page's scroll that brings a post's tile on screen (null: it is on screen, or the grid hasn't it)
  placeTile: (key: string) => number | null;
  // gone (the post that was in view: what a zoom between grids after it is about)
  onClosed: (key?: string | null) => void;
  // a card's @handle tapped (not on a feeder's own page)
  onFeeder?: (handle: string) => void;
  // a cover swiped right or pinched in: back to the grid (FeedStream)
  onBack?: () => void;
};

// ?daydebug: the open's and close's timings, on screen
export function note(text: string) {
  if (typeof window === 'undefined' || !window.location.search.includes('daydebug')) return;
  let out = document.getElementById('fm-day-debug');
  if (!out) {
    out = document.createElement('pre');
    out.id = 'fm-day-debug';
    out.style.cssText = 'position:fixed;left:8px;top:120px;z-index:9999;margin:0;padding:6px 8px;border-radius:8px;background:rgba(0,0,0,.75);color:#0f0;font:600 11px/1.35 ui-monospace,monospace;pointer-events:none;white-space:pre';
    document.body.appendChild(out);
  }
  const lines = (out.textContent ?? '').split('\n').filter(Boolean);
  lines.push(`${performance.now().toFixed(0)} ${text}`);
  out.textContent = lines.slice(-14).join('\n');
}

/* A move that hasn't landed well past its time (a frame budget blown, an animation held by something else) is landed
   where it was going: never a screen left half way */
function watch(flight: Flight, label: string) {
  window.setTimeout(() => {
    if (flight.ended) return;
    const late = flight.animations.filter((animation) => animation.playState !== 'finished' && animation.playState !== 'idle');
    if (!late.length) return;
    note(`${label} landed late: ${late.map((animation) => `${animation.playState}:${Math.round(Number(animation.currentTime) || 0)}`).join(' ')}`);
    logMove({ surface: 'phone', way: label === 'open' ? 'in' : 'out', kind: 'cut', why: `landed late (${late.map((animation) => animation.playState).join(',')})`, startMs: null, key: null });
    late.forEach((animation) => {
      try {
        animation.finish();
      } catch {
        animation.cancel();
      }
    });
  }, HOLD_MS + MOVE_MS + 900);
}

// what a card's picture wears that its tile doesn't (its melt into the ground, the bleed at its foot, the shade under the
// clock): in late on the way in, gone early on the way out (dayMove)
const CARD_ONLY = ':scope > .st-card-scrim, :scope > .st-status-shade';

// where an element's top is in the page
const pageTop = (el: HTMLElement) => el.getBoundingClientRect().top + window.scrollY;

/* While a move runs a swipe is refused outright (a non-passive touchmove): Safari gives a swipe made over a grid still
   zooming to the page, not the layer, and the layer, part of the page, slid away with it */
const refuse = (event: TouchEvent) => event.preventDefault();
/* (never held past a move's longest: one cut short somewhere unforeseen left the whole page refusing swipes, the Feed
   unscrollable till a reload) */
const STILL_MAX_MS = DAY_HOLD_MS + DAY_MOVE_MS + 1400;
let stillTimer = 0;
function still(on: boolean) {
  note(`still ${on}`);
  window.clearTimeout(stillTimer);
  if (on) {
    document.addEventListener('touchmove', refuse, { passive: false });
    stillTimer = window.setTimeout(() => document.removeEventListener('touchmove', refuse), STILL_MAX_MS);
  } else document.removeEventListener('touchmove', refuse);
}

/* A gesture of the Day's own (the reel, the swipe back) holds the scrolls still under the finger as it takes over: the
   deck's, and the page's (which a drag would reach once the deck is held). Never by cancelling the touch's moves (see
   the deck's listeners). What the page's root and body had is put back as it lets go */
let held: { deck: HTMLElement; root: string; body: string } | null = null;
function holdScroll(deck: HTMLElement, on: boolean) {
  if (on) {
    if (held) return;
    held = { deck, root: document.documentElement.style.overflow, body: document.body.style.overflow };
    deck.style.overflowY = 'hidden';
    document.documentElement.style.overflow = 'hidden';
    document.body.style.overflow = 'hidden';
    return;
  }
  if (!held) return;
  held.deck.style.overflowY = '';
  document.documentElement.style.overflow = held.root;
  document.body.style.overflow = held.body;
  held = null;
}

/* The viewport's height as it is now (100dvh: short of 100lvh by as much as the browser's bars are in), the cards' reading
   cleared of the dock where it stands now (layout: StreamInsets.live). Measured as the layer is drawn, so a move in sets
   off from the reading where it will rest */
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

// the days whose posts the cards from `from` to `to` are (counted from the index, a loaded day by its posts)
export function daysAround(index: StreamIndex, posts: ReadonlyMap<string, StreamPost[]>, from: number, to: number, also: string | null): string[] {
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

function DayLayer({ ref, start, scope, index, feeders, size, host, page, tileOf, placeTile, onClosed, onFeeder, onBack }: DayLayerProps) {
  const over = size.insets.over ?? 0;
  const layerRef = useRef<HTMLDivElement | null>(null);
  const deckRef = useRef<HTMLDivElement | null>(null);
  const postsRef = useRef<ReadonlyMap<string, StreamPost[]>>(new Map());
  // the card the deck is at (rounded, as it scrolls), and the one it rests on (it plays)
  const [near, setNear] = useState<number | null>(null);
  const [active, setActive] = useState<number | null>(null);
  // a move under way (the stack off), and the way in over (the card in view plays from then, on through the way out)
  const [moving, setMoving] = useState(true);
  const [inDone, setInDone] = useState(false);
  // the way out under way (what the cards are laid out from is held, as on the way in)
  const [leaving, setLeaving] = useState(false);
  /* The post a move carries: its card keeps the shape it rests in all through the move (PostCell's `arriving`: a reel's
     frame grown up under the clock, opened and shut by the move's clip). Without it the card flew as its bare 4:5 with
     the stack off, its top under the clock came in one frame after the move in had landed, and went in one frame as the
     move out set off */
  const [moveKey, setMoveKey] = useState<string | null>(start.key);
  const movingRef = useRef(true);
  const nearRef = useRef<number | null>(null);
  const restKeyRef = useRef<string | null>(start.key);
  const settleRef = useRef(0);
  // how far the page was shifted down under the clock as it opened at its very top (and back as it closes)
  const nudgeRef = useRef(0);
  const closingRef = useRef(false);
  const flightRef = useRef<Flight | null>(null);
  // the copy of a tile's shade and ▶ riding the card's frame through a move (tileWear)
  const wearRef = useRef<HTMLElement | null>(null);
  // where the layer stands in the host (the screen where the page stood as it opened)
  const [top] = useState(() => Math.round(window.scrollY - over - pageTop(host)));
  // the scroll the layer last moved the page to itself (its shift at the top, the way out onto a far tile)
  const ownYRef = useRef<number | null>(null);

  /* The page scrolled by anything but the layer (the stream putting you back where you were as it opens, or holding the
     reading line as days come in under it): the layer is part of the page and went with it, so it is put back over the
     screen. Past the top by then, the shift it opened with is let go (the page is unseen under it) */
  useLayoutEffect(() => {
    const pin = () => {
      const layer = layerRef.current;
      if (!layer || closingRef.current) return;
      const y = Math.round(window.scrollY);
      if (ownYRef.current !== y && nudgeRef.current && y >= over) {
        const root = page();
        if (root) root.style.transform = '';
        nudgeRef.current = 0;
      }
      layer.style.top = `${Math.round(y - over - pageTop(host))}px`;
    };
    window.addEventListener('scroll', pin, { passive: true });
    return () => window.removeEventListener('scroll', pin);
  }, [host, over, page]);

  /* ?jank=N (a test only): the main thread held busy N ms in every 250, to see which of the Day's moves go on without it
     (the compositor's) and which stall with it (the page's) */
  useEffect(() => {
    const asked = typeof window === 'undefined' ? null : /[?&]jank=(\d+)/.exec(window.location.search);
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

  /* ── the cards ── */

  // the days wanted: round the card in view (where it opened, before the deck has moved)
  const startGuess = useMemo(() => {
    if (!start.day) return 0;
    let at = 0;
    for (const entry of index.days) {
      if (entry.day === start.day) return at;
      at += postsRef.current.get(entry.day)?.length ?? entry.count;
    }
    return 0;
  }, [index, start.day]);
  // (the reel running far ahead asks for the days round where it is, without moving the deck's cards: reelNear)
  const [dataAt, setDataAt] = useState<number | null>(null);
  // the cards either side of the one in view laid (off while a reel lands, back once it has: reelDone)
  const [wide, setWide] = useState(true);
  const wideTimer = useRef(0);
  const centre = dataAt ?? near ?? startGuess;
  const wantDays = daysAround(index, postsRef.current, centre - DAYS_AROUND, centre + DAYS_AROUND, start.day);
  const livePosts = useDayPosts(scope, wantDays, { loaded: true });
  postsRef.current = livePosts;
  /* Through a move the cards are laid out from what they were as it began: a day coming in mid-flight (its posts not as
     many as its index said) would move the card in flight to another place in the list. What came in meanwhile is let
     in once it has landed, the deck kept on its post (below) */
  const heldRef = useRef(livePosts);
  const holding = !inDone || leaving;
  if (!holding) heldRef.current = livePosts;
  const posts = holding ? heldRef.current : livePosts;

  // (the bars coming in or going while it is up: Safari's toolbar tapped out, a phone turned)
  const [live, setLive] = useState(liveHeight);
  useLayoutEffect(() => {
    const probe = document.createElement('div');
    probe.setAttribute('aria-hidden', 'true');
    probe.style.cssText = LIVE_PROBE;
    document.body.appendChild(probe);
    const read = () => {
      const now = probe.getBoundingClientRect().height;
      if (now) setLive((was) => (was != null && Math.abs(was - now) < 0.5 ? was : now));
    };
    const observer = typeof ResizeObserver === 'undefined' ? null : new ResizeObserver(read);
    observer?.observe(probe);
    window.addEventListener('resize', read);
    return () => {
      observer?.disconnect();
      window.removeEventListener('resize', read);
      probe.remove();
    };
  }, []);
  const insets = useMemo(() => (live ? { ...size.insets, live } : size.insets), [size.insets, live]);
  const layout = useMemo(
    () => computeLayout({ mode: 'today', days: index.days, posts, width: size.width, height: size.height, insets, wide: false }),
    [index, posts, size.width, size.height, insets],
  );
  const layoutRef = useRef(layout);
  layoutRef.current = layout;
  const stride = layout.stride;
  const head = layout.head;
  const height = layout.head + layout.cardHeight;
  const count = layout.items.length;
  const startAt = useMemo(() => (start.key ? layout.byPost.get(start.key) ?? 0 : 0), [layout, start.key]);
  const at = near ?? startAt;
  // where the pager stands (in posts: 3.4 is four tenths of the way from the fourth post to the fifth), and its working
  // parts, for the deck's touches (set below)
  const posRef = useRef(startAt);
  // where the cards were last laid round (the deck's window: `at`)
  const laidRef = useRef(at);
  laidRef.current = at;
  // a pinch out's fill of every picture (0: its own size, 1: the screen covered), kept as the posts go by
  const fillRef = useRef(0);
  const fillTweenRef = useRef(0);
  // (to filled or its own size from where the fingers left it, on the carry curve; at once, `now`)
  const fillTo = useCallback((target: number, now = false) => {
    cancelAnimationFrame(fillTweenRef.current);
    const from = fillRef.current;
    if (now || reducedMotion() || Math.abs(target - from) < 1e-3) {
      fillRef.current = target;
      pagerRef.current?.pose(posRef.current);
      return;
    }
    const start = performance.now();
    const frame = (time: number) => {
      const t = Math.min(1, (time - start) / FILL_MS);
      fillRef.current = from + (target - from) * (1 - (1 - t) ** 3);
      pagerRef.current?.pose(posRef.current);
      if (t < 1) fillTweenRef.current = requestAnimationFrame(frame);
    };
    fillTweenRef.current = requestAnimationFrame(frame);
  }, []);
  const pagerRef = useRef<{ pose: (pos: number) => void; step: (target: number, speed?: number) => void; stop: () => void; stepping: () => boolean; heading: () => number | null } | null>(null);
  const bandRef = useRef<DayBandHandle | null>(null);

  /* ── the reel (nextMotion): the dock's swipe up runs the Day as a column (DayReel) ── */

  const [reel, setReel] = useState<{ at: number; from: ReelRect; ratio: number; anchor: number } | null>(null);
  const reelRef = useRef(reel);
  reelRef.current = reel;
  // where a card's picture stands on the layer, and its shape
  const pictureOf = useCallback((key: string | null | undefined): { rect: ReelRect; ratio: number } | null => {
    const deck = deckRef.current;
    const layer = layerRef.current;
    if (!deck || !layer || !key) return null;
    const frame = deck.querySelector<HTMLElement>(`[data-cell="${CSS.escape(`p:${key}`)}"] > [data-layer="frame"]`);
    if (!frame) return null;
    const img = frame.querySelector<HTMLImageElement>('img.st-img') ?? frame.querySelector<HTMLImageElement>('img');
    const ratio = img?.naturalWidth ? img.naturalHeight / img.naturalWidth : 1.25;
    const box = frame.getBoundingClientRect();
    const top = layer.getBoundingClientRect().top;
    return { rect: { x: box.left, y: box.top - top, w: box.width, h: box.width * ratio }, ratio };
  }, []);
  const inDoneRef = useRef(inDone);
  inDoneRef.current = inDone;
  // a finger on the deck now, and the deck's settling (see settle) to run once it has lifted
  const fingerRef = useRef(false);
  const settleNowRef = useRef<() => void>(() => undefined);
  const onBackRef = useRef(onBack);
  onBackRef.current = onBack;

  /* ── the swipe back (next motion): the cover on the finger, the grid under it (BACK_ARM and the rest, above) ── */

  // the page put where the post's tile is (a post swiped to far from the one opened), the layer kept over the screen
  const bringTile = useCallback(async (key: string) => {
    const layer = layerRef.current;
    const root = page();
    const goal = placeTile(key);
    if (goal == null || !layer || !root) return;
    nudgeRef.current = 0;
    root.style.transform = '';
    markScrollJump('keep', 600);
    layer.style.top = `${Math.round(goal - over - pageTop(host))}px`;
    ownYRef.current = Math.round(goal);
    window.scrollTo(0, goal);
    for (let wait = 0; wait < TILE_WAIT_FRAMES && !tileOf(key); wait += 1) await frames(1);
    await frames(2);
  }, [host, over, page, placeTile, tileOf]);

  // (home: where the cover would stand on its tile, as the deck's own pose about its origin)
  type BackDrag = { shade: HTMLElement; cue: HTMLElement; disc: HTMLElement; ring: HTMLElement | null; home: BackHome | null; status: HTMLElement | null; origin: string; dx: number; dy: number; armed: boolean; vx: number; lastX: number; lastT: number };
  const dragRef = useRef<BackDrag | null>(null);
  // the drag a finger let go of past the arm, for the way home to set off from (close)
  const backPoseRef = useRef<BackPose | null>(null);
  // a spring back under way, and its ending at once (a new finger)
  const springEndRef = useRef<(() => void) | null>(null);
  const liveRef = useRef(live);
  liveRef.current = live;
  const sizeRef = useRef(size);
  sizeRef.current = size;

  const beginBack = useCallback((x: number) => {
    springEndRef.current?.();
    const deck = deckRef.current;
    const layer = layerRef.current;
    const root = page();
    if (!deck || !layer || !root || dragRef.current || closingRef.current) return;
    const now = layoutRef.current;
    pagerRef.current?.stop();
    const rest = Math.max(0, Math.min(now.items.length - 1, Math.round(posRef.current)));
    const key = now.items[rest]?.postKey ?? null;
    const screen = liveRef.current ?? sizeRef.current.height;
    // (the cover goes smaller about the screen's middle; the layer reaches past the screen, `over` above it)
    const origin = `${(sizeRef.current.width / 2).toFixed(1)}px ${(over + screen / 2).toFixed(1)}px`;
    // the ground under the cover, lifting off the grid as it goes (the layer's own goes clear: it can't be faded alone)
    const shade = document.createElement('div');
    shade.setAttribute('aria-hidden', 'true');
    shade.className = 'st-back-shade';
    layer.insertBefore(shade, deck);
    // the disc at the screen's edge: coming in with the finger, solid once letting go goes home
    const cue = document.createElement('span');
    cue.setAttribute('aria-hidden', 'true');
    cue.className = 'st-back-cue';
    cue.style.top = `${Math.round(over + screen / 2 - 24)}px`;
    cue.innerHTML = '<span class="st-back-disc"><svg viewBox="0 0 24 24" width="22" height="22" fill="none" stroke="currentColor" stroke-width="2.6" stroke-linecap="round" stroke-linejoin="round"><path d="M14.5 5.5 8 12l6.5 6.5"/></svg></span>';
    layer.appendChild(cue);
    // (the disc is the old cue: the ring on the tile says it now)
    cue.style.display = 'none';
    const disc = cue.firstElementChild as HTMLElement;
    const status = layer.querySelector<HTMLElement>(':scope > .st-status-shade');
    layer.style.backgroundColor = GROUND_CLEAR;
    deck.style.transformOrigin = origin;
    deck.style.willChange = 'transform';
    deck.style.clipPath = `inset(0px round ${BACK_CORNER}px)`;
    /* (the card alone goes home: the pages either side, drawn ahead under it, were seen through it as its blur went and
       rode the way home with it, user Nov 30) */
    deck.querySelectorAll<HTMLElement>(':scope > [data-page]').forEach((el) => {
      if (Number(el.dataset.page) !== rest) el.style.visibility = 'hidden';
    });
    const drag: BackDrag = { shade, cue, disc, ring: null, home: null, status, origin, dx: 0, dy: 0, armed: false, vx: 0, lastX: x, lastT: performance.now() };
    // (the cover's picture as it stands before the finger moves it)
    const whole = pictureOf(key);
    dragRef.current = drag;
    // (the grid brought to the post's tile behind the cover, unseen while the cover is whole over it, then there under it,
    // the tile ringed: where letting go takes it)
    void (async () => {
      if (key) await bringTile(key);
      if (dragRef.current !== drag && backPoseRef.current?.shade !== shade) return;
      root.style.opacity = '';
      const tile = key ? tileOf(key) : null;
      const frame = tile?.querySelector<HTMLElement>(':scope > [data-layer="frame"]') ?? tile;
      if (!frame) return;
      const box = frame.getBoundingClientRect();
      const layerBox = layer.getBoundingClientRect();
      const ring = document.createElement('span');
      ring.setAttribute('aria-hidden', 'true');
      ring.className = 'st-back-ring';
      ring.style.left = `${(box.left - layerBox.left).toFixed(1)}px`;
      ring.style.top = `${(box.top - layerBox.top).toFixed(1)}px`;
      ring.style.width = `${box.width.toFixed(1)}px`;
      ring.style.height = `${box.height.toFixed(1)}px`;
      ring.style.borderRadius = getComputedStyle(frame).borderTopLeftRadius;
      ring.style.opacity = '0';
      layer.insertBefore(ring, deck);
      // (the pose that puts the cover's picture on the tile: about the deck's origin, from the picture as it stood whole)
      const picture = whole;
      if (picture && dragRef.current === drag) {
        const [ox, oy] = origin.split(' ').map((part) => parseFloat(part));
        const scale = box.width / Math.max(1, picture.rect.w);
        const cx = picture.rect.x + picture.rect.w / 2;
        const cy = picture.rect.y + picture.rect.h / 2;
        const tx = box.left - layerBox.left + box.width / 2;
        const ty = box.top - layerBox.top + box.height / 2;
        const box2 = { left: box.left - layerBox.left, top: box.top - layerBox.top, width: box.width, height: box.height, radius: parseFloat(getComputedStyle(frame).borderTopLeftRadius) || 0 };
        drag.home = { x: tx - ox - scale * (cx - ox), y: ty - oy - scale * (cy - oy), scale, box: box2 };
      }
      if (dragRef.current === drag) {
        drag.ring = ring;
        ring.toggleAttribute('data-armed', drag.armed);
        ring.style.opacity = Math.min(1, drag.dx / (sizeRef.current.width * BACK_ARM)).toFixed(3);
      } else ring.remove();
    })();
  }, [bringTile, over, page, pictureOf, tileOf]);

  const moveBack = useCallback((dx: number, dy: number, x: number) => {
    const drag = dragRef.current;
    const deck = deckRef.current;
    if (!drag || !deck) return;
    const now = performance.now();
    drag.vx = drag.vx * 0.35 + ((x - drag.lastX) / Math.max(1, now - drag.lastT)) * 0.65;
    drag.lastX = x;
    drag.lastT = now;
    drag.dx = dx;
    const width = sizeRef.current.width;
    const along = Math.max(0, dx);
    const p = Math.min(1, along / (width * BACK_SHRINK_AT));
    const e = 1 - (1 - p) ** 2;
    /* (on the finger at first, then drawn toward its tile as the finger goes on: where letting go takes it, seen before
       it does, the way home a continuation of the drag, never a turn back) */
    const fx = along;
    const fy = dy * BACK_FOLLOW_Y;
    const home = drag.home;
    const pull = home ? BACK_PULL * e : 0;
    const scale = home ? 1 + (Math.max(home.scale, BACK_SMALLEST) - 1) * (BACK_SCALE_PULL * e) : 1 - BACK_SHRINK * e;
    const tx = fx + ((home?.x ?? fx) - fx) * pull;
    const ty = fy + ((home?.y ?? fy) - fy) * pull;
    drag.dy = dy;
    deck.style.transform = `translate3d(${tx.toFixed(1)}px, ${ty.toFixed(1)}px, 0px) scale(${scale.toFixed(4)})`;
    drag.shade.style.opacity = (1 - BACK_LIFT * Math.min(1, along / (width * BACK_LIFT_AT))).toFixed(3);
    if (drag.status) drag.status.style.opacity = Math.max(0, 1 - along / 40).toFixed(3);
    const arm = width * BACK_ARM;
    if (drag.ring) drag.ring.style.opacity = Math.min(1, along / arm).toFixed(3);
    const armed = along >= arm;
    if (armed !== drag.armed) {
      drag.armed = armed;
      drag.ring?.toggleAttribute('data-armed', armed);
      // (taking: the card dips a touch as its tile's ring turns solid, the one sign a phone without a haptic gives; the
      // `scale` of its own, under the finger's transform)
      if (armed && !reducedMotion()) deck.animate([{ scale: '1' }, { scale: '0.95', offset: 0.45 }, { scale: '1' }], { duration: ms(260), easing: 'cubic-bezier(0.2, 0.7, 0.2, 1)' });
    }
  }, []);

  // short of the arm, let go (or a touch taken away): the cover springs back whole over the grid
  const springBack = useCallback((drag: BackDrag) => {
    const deck = deckRef.current;
    const layer = layerRef.current;
    const root = page();
    const from = deck?.style.transform || STILL_POSE;
    const shadeFrom = Number(drag.shade.style.opacity || 1);
    const cueFrom = Number(drag.cue.style.opacity || 0);
    let ended = false;
    let moves: Animation[] = [];
    const end = () => {
      if (ended) return;
      ended = true;
      springEndRef.current = null;
      moves.forEach((move) => move.cancel());
      drag.shade.remove();
      drag.cue.remove();
      drag.ring?.remove();
      if (drag.status) drag.status.style.opacity = '';
      if (deck && !dragRef.current) {
        deck.style.transform = '';
        deck.style.transformOrigin = '';
        deck.style.willChange = '';
        deck.style.clipPath = '';
        // (the pages either side drawn again where they stand)
        pagerRef.current?.pose(posRef.current);
      }
      // (the Day as it rests again: its ground, the grid unseen under it)
      if (!closingRef.current && !dragRef.current) {
        if (layer) layer.style.backgroundColor = GROUND;
        if (root) root.style.opacity = '0';
      }
    };
    if (!deck || reducedMotion()) {
      end();
      return;
    }
    const duration = BACK_SPRING_MS;
    deck.style.transform = '';
    moves = [
      deck.animate([{ transform: from }, { transform: STILL_POSE }], { duration, easing: CARRY_EASE_CSS }),
      drag.shade.animate([{ opacity: shadeFrom }, { opacity: 1 }], { duration, easing: 'linear', fill: 'forwards' }),
      drag.cue.animate([{ opacity: cueFrom }, { opacity: 0 }], { duration: ms(140), easing: 'linear', fill: 'forwards' }),
      ...(drag.ring ? [drag.ring.animate([{ opacity: Number(drag.ring.style.opacity || 0) }, { opacity: 0 }], { duration: ms(140), easing: 'linear', fill: 'forwards' })] : []),
    ];
    springEndRef.current = end;
    void moves[0].finished.then(end, () => undefined);
  }, [page]);

  const endBack = useCallback((cancel: boolean) => {
    const drag = dragRef.current;
    const deck = deckRef.current;
    if (!drag || !deck) return;
    dragRef.current = null;
    const home = !cancel && (drag.armed || (drag.vx > BACK_FLICK && drag.dx > BACK_FLICK_MIN));
    if (home) {
      backPoseRef.current = { transform: deck.style.transform || STILL_POSE, origin: drag.origin, shade: drag.shade, shadeFrom: Number(drag.shade.style.opacity || 1), cue: drag.cue, ring: drag.ring, home: drag.home };
      // (the ring stays on the tile as the card flies into it, gone as it lands: the close's done)
      onBackRef.current?.();
      if (closingRef.current) return;
      // (nothing took it home: as it was)
      backPoseRef.current = null;
    }
    springBack(drag);
  }, [springBack]);

  const backTools = useRef({ begin: beginBack, move: moveBack, end: endBack });
  backTools.current = { begin: beginBack, move: moveBack, end: endBack };

  /* The covers' gestures: a long press opens the reel and the same finger runs it (DayReel, told by DAY_REEL_EVENT); a
     swipe right (not a carousel's own, past its first slide: its slides take it) follows the finger home (above), and a
     pinch in goes back to the grid. Listened for on the deck itself, never on a card, so a card coming and going never
     drops a finger mid-way */
  useEffect(() => {
    const deck = deckRef.current;
    if (!deck || !nextMotion()) return undefined;
    // (way: the swipe back, the pager's up and down, or the browser's own: a carousel's slides)
    // (base: the post a swipe sets off from: the one in view, or the one a step under way was going to)
    type Press = { x: number; y: number; timer: number; reel: boolean; way: null | 'back' | 'page' | 'native'; slides: HTMLElement | null; drag: boolean; from: number; base: number; lastY: number; lastT: number; speed: number; charge: Animation | null };
    /* (a press is felt as it holds: the cover sinks a touch from HOLD_FROM_MS on, and the reel opens out of it; anything
       else the finger does lets it back up at once) */
    const uncharge = (at: Press | null, over = ms(180)) => {
      const charge = at?.charge;
      if (!at || !charge) return;
      at.charge = null;
      const sunk = getComputedStyle(deck).scale;
      charge.cancel();
      if (sunk && sunk !== 'none' && sunk !== '1' && !reducedMotion()) deck.animate([{ scale: sunk }, { scale: '1' }], { duration: over, easing: CARRY_EASE_CSS });
    };
    let press: Press | null = null;
    // (from: the fill as the pinch began)
    let pinch: { span: number; done: boolean; from: number } | null = null;
    let swallowUntil = 0;
    const span = (touches: TouchList) => Math.hypot(touches[0].clientX - touches[1].clientX, touches[0].clientY - touches[1].clientY);
    const send = (phase: DayReelPhase, x: number, y: number) => window.dispatchEvent(new CustomEvent<DayReelDetail>(DAY_REEL_EVENT, { detail: { phase, x, y } }));
    const busy = () => movingRef.current || closingRef.current || !inDoneRef.current;
    const back = () => {
      swallowUntil = performance.now() + 600;
      onBackRef.current?.();
    };
    const openReel = (at: Press) => {
      if (press !== at || at.way || busy() || reelRef.current) return;
      const now = layoutRef.current;
      if (pagerRef.current?.stepping()) return;
      const place = Math.max(0, Math.min(now.items.length - 1, Math.round(posRef.current)));
      const picture = pictureOf(now.items[place]?.postKey);
      if (!picture) return;
      at.reel = true;
      // (the cover sunk under the reel coming up out of it goes back up as the reel's ground covers it)
      uncharge(at, ms(320));
      bandRef.current?.shut();
      note('reel opens');
      // (the deck held still under the finger while the reel runs)
      still(true);
      playHaptic('pick');
      flushSync(() => setReel({ at: place, from: picture.rect, ratio: picture.ratio, anchor: at.y }));
    };
    const onStart = (event: TouchEvent) => {
      fingerRef.current = true;
      window.clearTimeout(settleRef.current);
      if (busy()) return;
      if (event.touches.length === 2 && !press?.reel) {
        if (press) window.clearTimeout(press.timer);
        uncharge(press);
        press = null;
        pagerRef.current?.stop();
        bandRef.current?.shut();
        cancelAnimationFrame(fillTweenRef.current);
        pinch = { span: span(event.touches), done: false, from: fillRef.current };
        return;
      }
      if (event.touches.length !== 1) return;
      // (the band's own parts (its @handle, its strip, its open reading) take their touches: never a swipe or a reel)
      if ((event.target as Element | null)?.closest?.('[data-day-band]')) return;
      const touch = event.touches[0];
      // (a step under way stops where it is: the finger takes the deck from there, the post it was going to its base)
      const heading = pagerRef.current?.heading() ?? null;
      pagerRef.current?.stop();
      const at: Press = { x: touch.clientX, y: touch.clientY, timer: 0, reel: false, way: null, slides: (event.target as Element | null)?.closest?.<HTMLElement>('.st-slides') ?? null, drag: false, from: posRef.current, base: heading ?? Math.round(posRef.current), lastY: touch.clientY, lastT: event.timeStamp, speed: 0, charge: null };
      press = at;
      at.timer = window.setTimeout(() => openReel(at), LONG_MS);
      if (!reducedMotion() && heading == null) {
        at.charge = deck.animate([{ scale: '1' }, { scale: String(HOLD_SINK) }], { duration: LONG_MS - HOLD_FROM_MS, delay: HOLD_FROM_MS, easing: 'cubic-bezier(0.3, 0, 0.5, 1)', fill: 'forwards' });
      }
    };
    const onMove = (event: TouchEvent) => {
      if (pinch && event.touches.length === 2) {
        if (pinch.done) return;
        const ratio = span(event.touches) / Math.max(1, pinch.span);
        // (in, from its own size: the way back to the grid, as before)
        if (pinch.from <= 0.001 && ratio < PINCH_TAKES) {
          pinch.done = true;
          back();
          return;
        }
        // (out: the picture fills the screen with the fingers; in, from filled: back to its own size)
        const amount = clamp01(pinch.from + (ratio - 1) * FILL_GAIN);
        if (Math.abs(amount - fillRef.current) > 1e-3) {
          fillRef.current = amount;
          pagerRef.current?.pose(posRef.current);
        }
        return;
      }
      const at = press;
      const touch = event.touches[0];
      if (!at || !touch) return;
      if (at.reel) {
        send('move', touch.clientX, touch.clientY);
        return;
      }
      const dx = touch.clientX - at.x;
      const dy = touch.clientY - at.y;
      if (!at.way && Math.hypot(dx, dy) > LONG_SLOP) {
        window.clearTimeout(at.timer);
        uncharge(at, ms(140));
        bandRef.current?.shut();
        at.way = Math.abs(dy) >= Math.abs(dx) ? 'page' : dx > 0 && Math.abs(dx) > Math.abs(dy) * 1.3 && !(at.slides && at.slides.scrollLeft > 4) ? 'back' : 'native';
      }
      if (at.way === 'page') {
        // (1:1 with the finger (in place: with the curtain's hem); its speed, in posts a ms, kept smooth)
        const H = swapLook() === 'place' ? CURTAIN_RUN(Math.max(1, layoutRef.current.stride)) * CURTAIN_SPAN : Math.max(1, layoutRef.current.stride);
        const dt = Math.max(1, event.timeStamp - at.lastT);
        at.speed = at.speed * 0.35 + ((at.lastY - touch.clientY) / H / dt) * 0.65;
        at.lastY = touch.clientY;
        at.lastT = event.timeStamp;
        pagerRef.current?.pose(at.from - dy / H);
        return;
      }
      if (at.way === 'back') {
        // (the cover on the finger from its first move: backTools, above)
        if (!at.drag) {
          at.drag = true;
          backTools.current.begin(touch.clientX);
        }
        backTools.current.move(dx, dy, touch.clientX);
      }
    };
    const onEnd = (event: TouchEvent) => {
      if (pinch && event.touches.length < 2) {
        // (let go: filled or its own size, whichever it is nearer)
        if (!pinch.done) {
          swallowUntil = performance.now() + 400;
          fillTo(fillRef.current >= 0.5 ? 1 : 0);
        }
        pinch = null;
        if (!event.touches.length) fingerRef.current = false;
        return;
      }
      if (!event.touches.length) fingerRef.current = false;
      const at = press;
      if (!at || event.touches.length) return;
      press = null;
      window.clearTimeout(at.timer);
      uncharge(at);
      if (at.drag) {
        // (home from where the cover is, or back over the grid; a touch taken away by the system springs back)
        swallowUntil = performance.now() + 600;
        backTools.current.end(event.type === 'touchcancel');
        return;
      }
      if (at.way === 'page') {
        // (one post a swipe at most: to the one it was let go nearest, carried on by a flick)
        const base = at.base;
        const fling = event.timeStamp - at.lastT > FLING_STALE_MS ? 0 : at.speed;
        // (the finger's own way, wherever the deck stood as it came down)
        const moved = posRef.current - at.from;
        // (a short swipe goes on to the next post, as a feed's does: COMMIT of a screen either way, or a flick)
        const way = Math.abs(fling) > FLING_TAKES ? Math.sign(fling) : Math.abs(moved) > COMMIT ? Math.sign(moved) : 0;
        const target = event.type === 'touchcancel' ? base : Math.max(base - 1, Math.min(base + 1, base + way));
        pagerRef.current?.step(target, fling);
        return;
      }
      if (at.reel) {
        // (the reel lands; the tap a long press leaves behind is no tap)
        swallowUntil = performance.now() + 600;
        send('end', 0, 0);
        still(false);
        return;
      }
      // (a tap that caught a step under way: it goes on to the post it was going to, and is no tap)
      if (Math.abs(posRef.current - at.base) > 1e-3) {
        swallowUntil = performance.now() + 600;
        pagerRef.current?.step(at.base);
      }
    };
    const onClick = (event: MouseEvent) => {
      if (performance.now() < swallowUntil) {
        event.stopPropagation();
        event.preventDefault();
        return;
      }
      // (a tap on the post opens or shuts the rest of its reading, on the band: never the card's own, hidden; the band's
      // parts, a link, a button (a slide's arrow) are theirs)
      const target = event.target as Element | null;
      if (target?.closest?.('[data-day-band], a, button')) return;
      event.stopPropagation();
      event.preventDefault();
      bandRef.current?.toggle();
    };
    // (Safari's own pinch, the page's zoom, never: a pinch here is the way back)
    const onGesture = (event: Event) => event.preventDefault();
    deck.addEventListener('touchstart', onStart, { passive: true });
    /* (passive: a listener that may cancel a move makes Safari wait on the page for every move of every swipe, so the
       deck's own scroll stalled whenever the page was busy (filmed Nov 29 with the page held busy: 88ms frames). The
       deck pans only up and down (stream.css), so a sideways drag never scrolls it; the reel and the swipe back hold the
       scrolls still as they take over: holdScroll) */
    deck.addEventListener('touchmove', onMove, { passive: true });
    deck.addEventListener('touchend', onEnd);
    deck.addEventListener('touchcancel', onEnd);
    deck.addEventListener('click', onClick, true);
    deck.addEventListener('gesturestart', onGesture);
    return () => {
      if (press) window.clearTimeout(press.timer);
      deck.removeEventListener('touchstart', onStart);
      deck.removeEventListener('touchmove', onMove);
      deck.removeEventListener('touchend', onEnd);
      deck.removeEventListener('touchcancel', onEnd);
      deck.removeEventListener('click', onClick, true);
      deck.removeEventListener('gesturestart', onGesture);
    };
  }, [fillTo, pictureOf]);
  const reelPost = useCallback((index: number) => {
    const item = layout.items[index];
    return item?.day ? posts.get(item.day)?.[item.slot] ?? null : null;
  }, [layout, posts]);
  const reelNearAt = useRef(0);
  /* (a place the reel has run to whose day isn't loaded: the days round it asked for, the deck's cards left where they
     are. Moving the deck's window there mounted cards under the running reel, each a hitch) */
  const reelNear = useCallback((index: number) => {
    const now = performance.now();
    if (now - reelNearAt.current < REEL_NEAR_MS) return;
    reelNearAt.current = now;
    setDataAt(index);
  }, []);
  // the deck put on the post the reel lets go on, under it, and where its picture stands there
  const reelReadRef = useRef<HTMLElement | null>(null);
  const reelJump = useCallback(async (index: number) => {
    const deck = deckRef.current;
    const now = layoutRef.current;
    if (!deck) return null;
    restKeyRef.current = now.items[index]?.postKey ?? restKeyRef.current;
    nearRef.current = index;
    note(`reel lands on ${index}`);
    /* (laid there now, under the reel, alone (no cards either side yet); it plays only once the reel has gone: reelDone.
       A preview starting under the reel's way home decoded video through it, and five cards mounting at once took 190ms) */
    posRef.current = index;
    flushSync(() => {
      setWide(false);
      setNear(index);
      setDataAt(null);
    });
    pagerRef.current?.pose(index);
    await frames(2);
    const key = layoutRef.current.items[index]?.postKey;
    // (its reading kept off it till the reel has gone: it comes up onto it then, reelDone)
    const read = key ? deck.querySelector<HTMLElement>(`[data-cell="${CSS.escape(`p:${key}`)}"] .st-read-in`) : null;
    if (read && !reducedMotion()) read.style.opacity = '0';
    reelReadRef.current = read;
    return pictureOf(key);
  }, [pictureOf]);
  // (the card landed on: its reading comes up onto it as the reel lets go, never there at once)
  const reelDone = useCallback(() => {
    const read = reelReadRef.current;
    reelReadRef.current = null;
    note('reel done');
    setReel(null);
    /* (the card it landed on plays, and the cards round it are laid, a moment after the reel has gone: done at once, a
       reel's preview starting and four cards mounting fell on the reel's last frames, a 190ms frame, filmed Nov 29) */
    window.clearTimeout(wideTimer.current);
    wideTimer.current = window.setTimeout(() => {
      setActive(nearRef.current);
      setWide(true);
    }, LAND_SETTLE_MS);
    if (!read) return;
    read.style.opacity = '';
    if (!reducedMotion()) read.animate([{ opacity: 0, transform: 'translate3d(0px, 10px, 0px)' }, { opacity: 1, transform: 'translate3d(0px, 0px, 0px)' }], { duration: MOVE_MS * 0.6, easing: 'cubic-bezier(0.2, 0.7, 0.2, 1)' });
  }, []);

  /* ── the scroll ── */

  /* the pictures (and blurs) of the cards round a place fetched and drawn ahead, a moment after the deck rests there or a
     post opens: a card a swipe brings has them already, never coming in as it arrives */
  const warmRef = useRef(0);
  const warmAround = useCallback((rest: number) => {
    window.clearTimeout(warmRef.current);
    warmRef.current = window.setTimeout(() => {
      const now = layoutRef.current;
      const posts = postsRef.current;
      for (let d = -WARM_AROUND; d <= WARM_AROUND; d += 1) {
        const item = now.items[rest + d];
        const post = item?.day ? posts.get(item.day)?.[item.slot] : null;
        if (post?.thumbnailUrl) void warmBlur(post.thumbnailUrl);
      }
      // (the pictures of the pages either side decoded now, not as a finger first brings them on: a decode on the
      // first frame of a swipe)
      const deck = deckRef.current;
      for (let d = -2; d <= 2; d += 1) {
        deck?.querySelectorAll<HTMLImageElement>(`:scope > [data-page="${rest + d}"] [data-picture] img`).forEach((img) => {
          void img.decode?.().catch(() => undefined);
        });
      }
    }, WARM_AFTER_MS);
  }, []);

  /* The deck at rest on a post: it is the one in view (it plays), the cards round it are laid, their pictures fetched
     ahead. Never while a finger or a step moves it */
  const settle = useCallback((rest: number) => {
    const now = layoutRef.current;
    // (a reel up or landing has its own way of putting the deck on a post: reelJump, reelDone)
    if (movingRef.current || reelRef.current) return;
    restKeyRef.current = now.items[rest]?.postKey ?? restKeyRef.current;
    note(`settle ${rest}`);
    nearRef.current = rest;
    /* (the cards round it laid again only once it is RELAY_AT from where they were laid round: a card mounting is the
       heaviest frame there is, and AROUND either side means most steps need none) */
    if (Math.abs(rest - laidRef.current) >= RELAY_AT) setNear(rest);
    window.clearTimeout(activeRef.current);
    activeRef.current = window.setTimeout(() => {
      if (!stepRef.current && Math.round(posRef.current) === rest) setActive(rest);
    }, ms(ACTIVE_AFTER_MS));
    warmAround(rest);
  }, [warmAround]);
  settleNowRef.current = () => settle(Math.round(posRef.current));
  const activeRef = useRef(0);
  useEffect(() => () => window.clearTimeout(activeRef.current), []);

  /* ── the pager ── */

  // the post at a place of the deck (null: its day not come yet)
  const postAtPlace = useCallback((place: number) => {
    const item = layoutRef.current.items[place];
    return item?.day ? postsRef.current.get(item.day)?.[item.slot] ?? null : null;
  }, []);
  /* where a page stands at a place of the deck (pos, in posts): moved, dimmed, its picture melted into its blur (fade),
     and how much of its haze (or the stack's dark edge) has grown out of its top edge (0 at rest, whole by HAZE_GROWN) */
  type Pose = { y: number; dim: number; fade: number; haze: number; on: boolean; scale?: number; alpha?: number; edge?: number | null; under?: boolean; hemOn?: number };
  const poseOf = useCallback((place: number, pos: number, H: number): Pose => {
    const last = Math.max(0, layoutRef.current.items.length - 1);
    const swap = swapLook();
    // the post in view, p of the way to the next
    const leaving = (p: number): Pose => {
      if (swap === 'place') return { y: 0, dim: 0, fade: 1, haze: 0, on: true, edge: edgeAt(p, H), hemOn: smooth(0, HEM_IN, p) };
      if (swap === 'strip') return { y: -p * H, dim: 0, fade: 1, haze: 1, on: true };
      const g = clamp01((p - 0.1) / 0.9);
      const y = -DRIFT * g * g * H;
      if (swap === 'stack') return { y, dim: SINK * smooth(0.1, 0.9, p), fade: 1, haze: 1, on: true };
      return { y, dim: SINK_SOFT * smooth(0.1, 0.9, p), fade: 1 - DIFFUSE * smooth(0.05, 0.85, p), haze: 1, on: true };
    };
    // the post coming up, p of its way in: its top edge from the deck's foot, its haze growing out of it
    const coming = (p: number): Pose => swap === 'place' ? {
      y: 0,
      dim: PLACE_UNDER_DIM * (1 - smooth(0, 1, p)),
      fade: 1,
      haze: 0,
      on: true,
      scale: 1 - PLACE_UNDER_SCALE * (1 - smooth(0, 1, p)),
      edge: edgeAt(p, H),
      under: true,
      hemOn: smooth(0, HEM_IN, p) * (1 - smooth(HEM_CLEAR, 1, p)),
    } : ({
      y: (1 - p) * H,
      dim: 0,
      fade: swap === 'reveal' ? REVEAL_FROM + (1 - REVEAL_FROM) * smooth(0.1, 0.92, p) : 1,
      haze: smooth(0, HAZE_GROWN, p),
      on: true,
    });
    // (in place, the ends give a touch of size, not a way off the screen)
    if (swap === 'place' && (pos < 0 || pos > last)) {
      const over = pos < 0 ? -pos : pos - last;
      const end = pos < 0 ? 0 : last;
      return place === end ? { y: 0, dim: 0, fade: 1, haze: 0, on: true, scale: 1 - 0.06 * Math.min(1, over * RUBBER), alpha: 1 } : { y: 0, dim: 0, fade: 1, haze: 0, on: false };
    }
    const away = (y: number): Pose => ({ y, dim: 0, fade: 1, haze: 0, on: false });
    // (the pages either side of the one at rest stay drawn where a swipe takes them from: drawn ahead, never on its first frame)
    if (pos < 0) return place === 0 ? { y: -pos * RUBBER * H, dim: 0, fade: 1, haze: 1, on: true } : place === 1 ? coming(0) : away(H);
    if (pos > last) return place === last ? { y: -(pos - last) * RUBBER * H, dim: 0, fade: 1, haze: 1, on: true } : place === last - 1 ? leaving(1) : away(-H);
    const i = Math.min(last, Math.floor(pos + 1e-6));
    const p = pos - i;
    if (place === i) return leaving(p);
    if (place === i + 1) return coming(p);
    if (place === i - 1 && p < 1e-4) return leaving(1);
    return away(place < i ? -H : H);
  }, []);
  const shownRef = useRef(-1);
  // the post the band reads (in place: the one whose picture is behind the band, the hem past its middle or not)
  const bandMidRef = useRef(0);
  const nearestOf = useCallback((pos: number) => {
    if (swapLook() !== 'place') return Math.round(pos);
    const H = layoutRef.current.stride;
    const i = Math.floor(pos + 1e-6);
    return edgeAt(pos - i, H) < bandMidRef.current ? i + 1 : i;
  }, []);
  // the deck put at a place, every page where it stands there, the band on the post nearest
  const pose = useCallback((pos: number) => {
    posRef.current = pos;
    const deck = deckRef.current;
    if (!deck) return;
    const H = layoutRef.current.stride;
    deck.querySelectorAll<HTMLElement>(':scope > [data-page]').forEach((el) => {
      const at = poseOf(Number(el.dataset.page), pos, H);
      el.style.transform = poseTransform(at);
      el.style.opacity = at.alpha != null && at.alpha < 0.999 ? at.alpha.toFixed(3) : '';
      el.style.visibility = at.on ? '' : 'hidden';
      if (el.hasAttribute('data-live') !== at.on) el.toggleAttribute('data-live', at.on);
      const dim = el.querySelector<HTMLElement>('[data-depth-dim]');
      if (dim) dim.style.opacity = at.dim.toFixed(3);
      const picture = pictureOfPage(el);
      if (picture && (at.fade < 0.999 || picture.style.opacity)) picture.style.opacity = at.fade < 0.999 ? at.fade.toFixed(3) : '';
      const haze = el.querySelector<HTMLElement>(':scope > .st-page-haze');
      if (haze) haze.style.transform = `scaleY(${at.haze.toFixed(3)})`;
      const parts = curtainOf(el);
      if (parts) {
        const c = curtainAt(at.edge ?? null, H, Boolean(at.under), at.hemOn ?? 0);
        if (parts.hem && parts.hem.hasAttribute('data-under') !== Boolean(at.under)) parts.hem.toggleAttribute('data-under', Boolean(at.under));
        parts.clip.style.transform = c.clip;
        parts.inner.style.transform = innerTransform(c.innerY, fillOf(el, fillRef.current, H));
        if (parts.hem) {
          parts.hem.style.transform = c.hem;
          parts.hem.style.opacity = String(c.hemOn);
          if (parts.hemIn) parts.hemIn.style.transform = c.hemIn;
        }
      }
    });
    const nearest = Math.max(0, Math.min(layoutRef.current.items.length - 1, nearestOf(pos)));
    if (nearest !== shownRef.current) {
      shownRef.current = nearest;
      bandRef.current?.show(postAtPlace(nearest), nearest);
    }
  }, [nearestOf, poseOf, postAtPlace]);
  type Step = { anims: Animation[]; from: number; to: number; at: (t: number) => number };
  const stepRef = useRef<Step | null>(null);
  // where a step under way stands now (a finger landing on it, a move setting off): held there, its animations gone
  const stop = useCallback(() => {
    const step = stepRef.current;
    if (!step) return;
    stepRef.current = null;
    const time = Number(step.anims[0]?.currentTime) || 0;
    const pos = step.anims.length ? step.at(time) : step.to;
    step.anims.forEach((anim) => anim.cancel());
    pose(pos);
  }, [pose]);
  // to a post, as the compositor's own animation (speed: the finger's as it let go, in posts a ms, + toward later posts)
  const step = useCallback((target: number, speed = 0) => {
    const deck = deckRef.current;
    if (!deck) return;
    stop();
    window.clearTimeout(activeRef.current);
    const from = posRef.current;
    const to = Math.max(0, Math.min(layoutRef.current.items.length - 1, target));
    const distance = Math.abs(to - from);
    if (distance < 1e-3 || reducedMotion()) {
      pose(to);
      settle(to);
      return;
    }
    const H = layoutRef.current.stride;
    const { at: path, duration } = springOf(from, to, speed, swapLook() === 'place' ? CURTAIN_RUN(H) : H);
    const anims: Animation[] = [];
    const timing: KeyframeAnimationOptions = { duration, easing: 'linear', fill: 'forwards' };
    deck.querySelectorAll<HTMLElement>(':scope > [data-page]').forEach((el) => {
      const place = Number(el.dataset.page);
      const moves: Keyframe[] = [];
      const dims: Keyframe[] = [];
      const fades: Keyframe[] = [];
      const hazes: Keyframe[] = [];
      const edges: (number | null)[] = [];
      const hemOns: number[] = [];
      let under = false;
      let on = false;
      let fading = false;
      let hazing = false;
      for (let k = 0; k <= STEP_SAMPLES; k += 1) {
        const t = k / STEP_SAMPLES;
        const at = poseOf(place, path(t * duration), H);
        edges.push(at.edge ?? null);
        hemOns.push(at.hemOn ?? 0);
        if (k === 0) under = Boolean(at.under);
        on = on || at.on;
        fading = fading || at.fade < 0.999;
        hazing = hazing || at.haze < 0.999;
        moves.push({ offset: t, transform: poseTransform(at), opacity: at.alpha ?? 1 });
        hazes.push({ offset: t, transform: `scaleY(${at.haze.toFixed(3)})` });
        dims.push({ offset: t, opacity: Number(at.dim.toFixed(3)) });
        fades.push({ offset: t, opacity: Number(at.fade.toFixed(3)) });
      }
      if (!on) return;
      el.style.visibility = '';
      if (!el.hasAttribute('data-live')) el.toggleAttribute('data-live', true);
      anims.push(el.animate(moves, timing));
      const dim = el.querySelector<HTMLElement>('[data-depth-dim]');
      if (dim) anims.push(dim.animate(dims, timing));
      const picture = fading ? pictureOfPage(el) : null;
      if (picture) anims.push(picture.animate(fades, timing));
      const haze = hazing ? el.querySelector<HTMLElement>(':scope > .st-page-haze') : null;
      if (haze) anims.push(haze.animate(hazes, timing));
      // (the curtain: its window, the picture held in place inside it, and its hem on the edge)
      const parts = curtainOf(el);
      if (parts && edges.some((edge) => edge != null)) {
        if (parts.hem && parts.hem.hasAttribute('data-under') !== under) parts.hem.toggleAttribute('data-under', under);
        const at = edges.map((edge, k) => curtainAt(edge, H, under, hemOns[k]));
        const offset = (k: number) => k / STEP_SAMPLES;
        anims.push(parts.clip.animate(at.map((c, k) => ({ offset: offset(k), transform: c.clip })), timing));
        const fill = fillOf(el, fillRef.current, H);
        anims.push(parts.inner.animate(at.map((c, k) => ({ offset: offset(k), transform: innerTransform(c.innerY, fill) })), timing));
        if (parts.hem) {
          anims.push(parts.hem.animate(at.map((c, k) => ({ offset: offset(k), transform: c.hem, opacity: c.hemOn })), timing));
          if (parts.hemIn) anims.push(parts.hemIn.animate(at.map((c, k) => ({ offset: offset(k), transform: c.hemIn })), timing));
        }
      }
    });
    const now: Step = { anims, from, to, at: path };
    stepRef.current = now;
    // (the band goes to the post it ends on as it sets off: its figures turn alongside)
    if (shownRef.current !== to) {
      shownRef.current = to;
      bandRef.current?.show(postAtPlace(to), to);
    }
    // (the cards round where it goes laid while it goes, once its first frames are the compositor's)
    void frames(RELAY_FRAMES).then(() => {
      if (stepRef.current !== now) return;
      if (Math.abs(to - laidRef.current) >= RELAY_AT) setNear(to);
      warmAround(to);
    });
    void Promise.all(anims.map((anim) => anim.finished)).then(() => {
      if (stepRef.current !== now) return;
      stepRef.current = null;
      anims.forEach((anim) => anim.cancel());
      pose(to);
      settle(to);
    }, () => undefined);
  }, [pose, poseOf, postAtPlace, settle, stop, warmAround]);
  pagerRef.current = { pose, step, stop, stepping: () => stepRef.current != null, heading: () => stepRef.current?.to ?? null };
  // (?daydebug: the deck held at any place, to look at a step's frames one by one)
  useEffect(() => {
    if (!window.location.search.includes('daydebug')) return undefined;
    const held = window as unknown as { dayPose?: (pos: number) => void };
    const layerBox = layerRef.current?.getBoundingClientRect();
    note(`geo stride ${layoutRef.current.stride} head ${layoutRef.current.head} layer ${layerBox ? `${Math.round(layerBox.top)}..${Math.round(layerBox.bottom)}` : '-'} inner ${window.innerHeight}`);
    const probe = document.createElement('div');
    probe.style.cssText = 'position:fixed;left:0;top:0;width:1px;visibility:hidden;pointer-events:none;padding-top:env(safe-area-inset-top);padding-bottom:env(safe-area-inset-bottom)';
    document.body.appendChild(probe);
    const tall = (unit: string) => {
      probe.style.height = `100${unit}`;
      probe.style.boxSizing = 'content-box';
      return Math.round(probe.getBoundingClientRect().height - parseFloat(getComputedStyle(probe).paddingTop) - parseFloat(getComputedStyle(probe).paddingBottom));
    };
    const band = layerRef.current?.querySelector<HTMLElement>('.st-day-band-row')?.getBoundingClientRect();
    note(`lvh ${tall('lvh')} dvh ${tall('dvh')} svh ${tall('svh')} safe ${getComputedStyle(probe).paddingTop}/${getComputedStyle(probe).paddingBottom} vv ${Math.round(window.visualViewport?.height ?? 0)}+${Math.round(window.visualViewport?.offsetTop ?? 0)} band ${band ? `${Math.round(band.top)}..${Math.round(band.bottom)}` : '-'}`);
    probe.remove();
    held.dayPose = (pos: number) => pagerRef.current?.pose(pos);
    // (?daypose=0.5: a moment after it opens, the deck held that far on toward the next post)
    const on = Number(new URLSearchParams(window.location.search).get('daypose'));
    const timer = on ? window.setTimeout(() => pagerRef.current?.pose(Math.round(posRef.current) + on), 3000) : 0;
    return () => {
      window.clearTimeout(timer);
      delete held.dayPose;
    };
  }, []);
  // the band's number and the band, for a move's flight (its words: in late, out early)
  const bandRank = useCallback((): RankEnd | null => {
    const el = deckRef.current?.querySelector<HTMLElement>('[data-day-band] [data-rank]');
    return el ? { el, value: el.querySelector<HTMLElement>('.st-roll') ?? el, shift: { x: 0, y: 0 } } : null;
  }, []);
  const bandWords = useCallback(() => Array.from(deckRef.current?.querySelectorAll<HTMLElement>('[data-day-band]') ?? []), []);
  // every page laid stands where the deck is (one just laid would otherwise stand at its rest, over the one in view)
  useLayoutEffect(() => {
    if (!stepRef.current) pose(posRef.current);
  });

  // a day loading under the deck can move the card in view in the list (its posts not as many as its index said): the
  // deck keeps that card, not its number
  useLayoutEffect(() => {
    const deck = deckRef.current;
    const key = restKeyRef.current;
    if (!deck || !key || movingRef.current || stepRef.current) return;
    const place = layout.byPost.get(key);
    if (place == null) return;
    const now = Math.round(posRef.current);
    if (place !== now && Math.abs(posRef.current - now) < 1e-3) {
      pose(place);
      nearRef.current = place;
      setNear(place);
      setActive(place);
    }
  }, [layout, stride, inDone, pose]);

  /* ── in ── */

  const opened = useRef(-1);
  useLayoutEffect(() => {
    if (opened.current === start.seq) return;
    opened.current = start.seq;
    fillRef.current = 0;
    note(`open effect (+${start.at != null ? (performance.now() - start.at).toFixed(0) : '?'} from tap)`);
    const deck = deckRef.current;
    const layer = layerRef.current;
    const root = page();
    if (!deck || !layer) return;
    pose(startAt);
    nearRef.current = startAt;
    restKeyRef.current = start.key ?? layout.items[startAt]?.postKey ?? null;
    still(true);
    setScrollSource(deck);
    if (root) root.style.pointerEvents = 'none';
    // at the page's very top the clock's strip is above the page: the page goes down under it, held where it is by a
    // shift (nothing moves on screen), so the card can reach up under the clock; back as Day closes
    const nudge = root ? Math.max(0, Math.round(over - window.scrollY)) : 0;
    if (root && nudge) {
      markScrollJump('keep', 400);
      ownYRef.current = Math.round(window.scrollY + nudge);
      window.scrollTo(0, window.scrollY + nudge);
      root.style.transform = shifted(nudge);
      nudgeRef.current = nudge;
      layer.style.top = `${Math.round(window.scrollY - over - pageTop(host))}px`;
    }
    const landed = () => {
      movingRef.current = false;
      setMoving(false);
      setInDone(true);
      setActive(nearRef.current ?? startAt);
      still(false);
      warmAround(nearRef.current ?? startAt);
      // (the page's own scroll held while the Day is up: up and down on it are the pager's, never the page's)
      holdScroll(deck, true);
    };
    const key = restKeyRef.current;
    const tile = key ? tileOf(key) : null;
    const tileFrame = tile?.querySelector<HTMLElement>(':scope > [data-layer="frame"]') ?? null;
    note(`key ${key ? key.slice(0, 10) : 'none'} startAt ${startAt} tile ${tile ? 'yes' : 'no'} frame ${tileFrame ? 'yes' : 'no'} instant ${start.instant}`);
    if (start.instant || reducedMotion() || !root) {
      cardPage(true);
      layer.style.backgroundColor = GROUND;
      if (root) root.style.opacity = '0';
      landed();
      logMove({ surface: 'phone', way: 'in', kind: 'cut', why: start.instant ? 'opened with the page' : !root ? 'no grid' : 'reduced motion', startMs: null, key });
      return;
    }
    // (unseen but there: a touch in these first frames lands on the layer, never on the page)
    layer.style.opacity = '0';
    // (unseen: what becomes ready meanwhile, a cover's blur, is simply there when it shows, never fading in under the move)
    layer.dataset.unseen = '';
    void (async () => {
      /* The card the move carries: drawn with the deck, or a few frames on (its day coming in moves it in the list:
         the deck is put on it where it is now). Before, a card not there at once cut straight to the Day */
      const cellOf = () => (key ? deck.querySelector<HTMLElement>(`[data-cell="${CSS.escape(`p:${key}`)}"]`) : null);
      let cell = cellOf();
      for (let wait = 0; wait < CELL_WAIT_FRAMES && key && !cell; wait += 1) {
        const now = layoutRef.current;
        const place = now.byPost.get(key);
        if (place != null && nearRef.current !== place) {
          pose(place);
          nearRef.current = place;
          setNear(place);
        }
        await frames(1);
        cell = cellOf();
      }
      if (flightRef.current || closingRef.current) return;
      {
        // (the deck on the card, wherever the list has it by now)
        const now = layoutRef.current;
        const place = key ? now.byPost.get(key) : undefined;
        if (place != null && Math.abs(posRef.current - place) > 1e-3) {
          pose(place);
          nearRef.current = place;
        }
      }
      const frame = cell?.querySelector<HTMLElement>(':scope > [data-layer="frame"]') ?? null;
      const picture = frame?.querySelector<HTMLImageElement>('img.st-img') ?? frame?.querySelector<HTMLImageElement>('img') ?? null;
      // (a picture still coming in is given a moment: one that has come is drawn as it is)
      if (picture && !picture.complete) await Promise.race([picture.decode().catch(() => undefined), new Promise((resolve) => window.setTimeout(resolve, 200))]);
      /* (next motion: its blur drawn before the window opens, so it is there from the first frame; one still being made
         as the move ran faded in under the flying picture, a haze) */
      if (nextMotion() && cell && key && !cell.querySelector('canvas.st-blur[data-ready]')) {
        const now = layoutRef.current;
        const place = now.byPost.get(key);
        const item = place != null ? now.items[place] : undefined;
        const src = item?.day ? postsRef.current.get(item.day)?.[item.slot]?.thumbnailUrl ?? null : null;
        await Promise.race([warmBlur(src), new Promise((resolve) => window.setTimeout(resolve, BLUR_WAIT_MS))]);
        await frames(1);
      }
      note(`picture ${picture ? (picture.complete ? 'ready' : 'late') : 'none'}`);
      note(`cell ${cell ? 'yes' : 'no'} frame ${frame ? 'yes' : 'no'} cards ${deck.querySelectorAll('[data-cell]').length}`);
      if (!cell || !frame || !tileFrame || !tile) {
        // (no tile to fly from, or no card to fly: the Day comes up over the grid instead of cutting in)
        const flight = startFlight(HOLD_MS);
        flightRef.current = flight;
        layer.style.backgroundColor = GROUND;
        layRise(flight, layer, 'in', MOVE_MS);
        await heldReady(flight);
        if (flightRef.current !== flight) return;
        layer.style.opacity = '';
        delete layer.dataset.unseen;
        await frames(PRIME_FRAMES);
        releaseFlight(flight);
        setOff();
        watch(flight, 'open');
        logMove({ surface: 'phone', way: 'in', kind: 'rose', why: !tileFrame ? 'no tile in the grid' : 'card not drawn', startMs: start.at != null ? performance.now() - start.at : null, key });
        window.setTimeout(() => {
          if (!closingRef.current) cardPage(true);
        }, MOVE_MS * DARK_IN_AT);
        await flightDone(flight);
        if (flightRef.current !== flight) return;
        root.style.opacity = '0';
        endFlight(flight);
        flightRef.current = null;
        landed();
        return;
      }
      const nudge = nudgeRef.current;
      // (the band on the post it opens on, drawn, before the move measures where its number stands)
      {
        const place = layoutRef.current.byPost.get(key ?? '') ?? startAt;
        shownRef.current = place;
        flushSync(() => bandRef.current?.show(postAtPlace(place), place));
      }
      const flight = startFlight(HOLD_MS);
      flightRef.current = flight;
      wearRef.current?.remove();
      // (from the tile's picture just as the tile draws it, cut to the tile's box, wearing what the tile wears)
      const bg = cell.querySelector<HTMLElement>(':scope > [data-layer="bg"]');
      const { wear } = layDayMove(flight, {
        duration: MOVE_MS,
        way: 'in',
        layer,
        frame,
        tile: tile ?? tileFrame,
        tileFrame,
        page: root,
        shift: nudge,
        rank: bandRank(),
        ground: { el: layer, clear: { backgroundColor: GROUND_CLEAR }, whole: { backgroundColor: GROUND } },
        words: bandWords(),
        wears: Array.from(frame.querySelectorAll<HTMLElement>(CARD_ONLY)),
        // (next motion: its blur opens with the picture as one window, never fading in after it)
        late: bg && !nextMotion() ? [bg] : [],
        back: bg,
      });
      wearRef.current = wear;
      // (shown once the move stands at its first frame: never the card whole, then its move)
      note(`held ${flight.animations.length}`);
      await heldReady(flight);
      if (flightRef.current !== flight) {
        note(`open let go (${flightRef.current ? 'another move' : 'ended'})`);
        return;
      }
      layer.style.opacity = '';
      delete layer.dataset.unseen;
      note('laid out');
      await frames(PRIME_FRAMES);
      releaseFlight(flight);
      setOff();
      watch(flight, 'open');
      note('released');
      logMove({ surface: 'phone', way: 'in', kind: 'flew', why: null, startMs: start.at != null ? performance.now() - start.at : null, key });
      window.setTimeout(() => {
        if (!closingRef.current) cardPage(true);
      }, MOVE_MS * darkInAt());
      await flightDone(flight);
      if (flightRef.current !== flight) return;
      // the grid stays unseen under the cards (shifted as it was, if it was), the ground theirs
      root.style.opacity = '0';
      layer.style.backgroundColor = GROUND;
      root.style.transform = nudge ? shifted(nudge) : '';
      endFlight(flight);
      flightRef.current = null;
      if (wearRef.current === wear) {
        wear?.remove();
        wearRef.current = null;
      }
      landed();
    })();
    // (once per opening)
    // eslint-disable-next-line react-hooks/exhaustive-deps
  }, [start.seq]);

  /* ── out ── */

  const close = useCallback((then?: () => void) => {
    const deck = deckRef.current;
    const layer = layerRef.current;
    const root = page();
    if (!deck || !layer || closingRef.current) return;
    closingRef.current = true;
    // (a finger's drag back let go past its arm: the way home sets off from the cover where the finger left it)
    const pose = backPoseRef.current;
    backPoseRef.current = null;
    // (a filled picture goes home as its own size, the move measuring the card as it rests; one dragged home goes as the
    // finger left it, its way home measured from it filled)
    if (fillRef.current > 0 && !pose) fillTo(0, true);
    note(pose ? 'close asked (from a drag)' : 'close asked');
    // (a reel open over it goes at once: the way home is the card's)
    if (reelRef.current) flushSync(() => setReel(null));
    window.clearTimeout(settleRef.current);
    // (a move in still under way lands where it was going first)
    if (flightRef.current) {
      endFlight(flightRef.current);
      flightRef.current = null;
    }
    still(true);
    movingRef.current = true;
    // (the grid takes taps again from the moment the Day sets off home: a post tapped meanwhile opens as it lands)
    // (inert, not only pointer-events: a card's own buttons, the strip's reads among them, take taps whatever its layer says)
    layer.inert = true;
    layer.style.pointerEvents = 'none';
    if (root) root.style.pointerEvents = '';
    // (a step under way ends where it is: the way home sets off from the post nearest)
    pagerRef.current?.stop();
    const rest = Math.max(0, Math.min(count - 1, Math.round(posRef.current)));
    const key = layout.items[rest]?.postKey ?? null;
    /* (from a drag that knows its tile: the card, as the finger left it, goes on straight into the tile, nothing of it
       laid again first: user Nov 30, "the back… too slow and played out again") */
    const straight = Boolean(pose?.home && !reducedMotion());
    // (the stack off for the move, the card it carries kept in its rest shape: nothing of it changes as it sets off)
    if (!straight) {
      flushSync(() => {
        setMoving(true);
        setLeaving(true);
        setMoveKey(key);
      });
    }
    const done = () => {
      layer.style.visibility = 'hidden';
      holdScroll(deck, false);
      if (pose) {
        deck.style.transform = '';
        deck.style.transformOrigin = '';
        deck.style.willChange = '';
        layer.style.transformOrigin = '';
        pose.shade.remove();
        pose.cue.remove();
        pose.ring?.remove();
        deck.style.clipPath = '';
      }
      if (root) {
        root.style.opacity = '';
        root.style.pointerEvents = '';
        root.style.transformOrigin = '';
        root.style.transform = '';
      }
      const nudge = nudgeRef.current;
      nudgeRef.current = 0;
      if (nudge) {
        markScrollJump('keep', 400);
        window.scrollTo(0, Math.max(0, window.scrollY - nudge));
      }
      cardPage(false);
      setScrollSource(null);
      still(false);
      onClosed(key);
      then?.();
    };
    if (!root || !key || reducedMotion()) {
      logMove({ surface: 'phone', way: 'out', kind: 'cut', why: !root ? 'no grid' : !key ? 'no post in view' : 'reduced motion', startMs: null, key });
      done();
      return;
    }
    const asked = performance.now();
    if (straight && pose?.home) {
      const home = pose.home;
      const s = Math.max(home.scale, 0.01);
      const to = `translate3d(${home.x.toFixed(2)}px, ${home.y.toFixed(2)}px, 0px) scale(${s.toFixed(4)})`;
      /* (transform and opacity only, the compositor's: a clip-path animated with it was drawn on the main thread every
         frame, and the way home stuttered on a phone (user, Nov 30). The card's blur goes first, then the card melts into
         its tile as it lands on it) */
      const page = deck.querySelector<HTMLElement>(`:scope > [data-page="${rest}"]`);
      const grounds = page ? Array.from(page.querySelectorAll<HTMLElement>('[data-layer="bg"], .st-card-scrim')) : [];
      const flies = [
        deck.animate([{ transform: pose.transform }, { transform: to }], { duration: BACK_HOME_MS, easing: CARRY_EASE_CSS, fill: 'forwards' }),
        deck.animate([{ opacity: 1 }, { opacity: 1, offset: 0.6 }, { opacity: 0 }], { duration: BACK_HOME_MS, easing: 'linear', fill: 'forwards' }),
        ...grounds.map((ground) => ground.animate([{ opacity: 1 }, { opacity: 0 }], { duration: BACK_HOME_MS * 0.5, easing: 'linear', fill: 'forwards' })),
        pose.shade.animate([{ opacity: pose.shadeFrom }, { opacity: 0 }], { duration: BACK_HOME_MS * 0.5, easing: 'linear', fill: 'forwards' }),
        ...(pose.ring ? [pose.ring.animate([{ opacity: Number(pose.ring.style.opacity || 1) }, { opacity: 1, offset: 0.6 }, { opacity: 0 }], { duration: BACK_HOME_MS, easing: 'linear', fill: 'forwards' })] : []),
        // (the band's words go as the card does: the tile wears its own)
        ...bandWords().map((el) => el.animate([{ opacity: 1 }, { opacity: 0 }], { duration: BACK_HOME_MS * 0.45, easing: 'linear', fill: 'forwards' })),
      ];
      logMove({ surface: 'phone', way: 'out', kind: 'flew', why: 'from a drag, straight', startMs: 0, key });
      void Promise.all(flies.map((fly) => fly.finished.catch(() => undefined))).then(() => {
        layer.style.visibility = 'hidden';
        done();
        flies.forEach((fly) => fly.cancel());
      });
      return;
    }
    void (async () => {
      try {
        // swiped far: the page goes to the post's tile behind the whole-screen card, the layer with it, in one frame
        await bringTile(key);
        // (a drag let go quickly: the page it brought there may still be drawing the tile)
        for (let wait = 0; pose && wait < TILE_WAIT_FRAMES && !tileOf(key); wait += 1) await frames(1);
        const tile = tileOf(key);
        const tileFrame = tile?.querySelector<HTMLElement>(':scope > [data-layer="frame"]') ?? null;
        const cell = deck.querySelector<HTMLElement>(`[data-cell="${CSS.escape(`p:${key}`)}"]`);
        const frame = cell?.querySelector<HTMLElement>(':scope > [data-layer="frame"]') ?? null;
        const nudge = nudgeRef.current;
        const flight = startFlight(HOLD_MS);
        flightRef.current = flight;
        const flies = Boolean(tile && tileFrame && cell && frame);
        if (!tile || !tileFrame || !cell || !frame) {
          // (no tile to land on: the cards go down off the screen, the grid there under them, whole; a dragged cover goes
          // down as the finger left it)
          root.style.opacity = '';
          layRise(flight, layer, 'out', MOVE_MS);
        } else {
          // (onto the tile's picture just as the tile draws it, cut to the tile's box, wearing what the tile wears: the
          // tile takes over from it with nothing moving and nothing coming in; the cards that aren't it go at once)
          wearRef.current?.remove();
          const bg = cell.querySelector<HTMLElement>(':scope > [data-layer="bg"]');
          /* (from a drag: everything measured as the cover stands whole, then the whole layer set where the finger left
             it and carried back to whole over the move, the cover flying home inside it: the two together start just
             where the drag ended and land just on the tile. The grid stays as the drag showed it, the ground already off it) */
          if (pose) deck.style.transform = '';
          const { wear } = layDayMove(flight, {
        duration: MOVE_MS,
            way: 'out',
            layer,
            frame,
            tile,
            tileFrame,
            page: root,
            shift: nudge,
            rank: bandRank(),
            ground: { el: layer, clear: { backgroundColor: GROUND_CLEAR }, whole: { backgroundColor: pose ? GROUND_CLEAR : GROUND } },
            words: bandWords(),
            wears: Array.from(frame.querySelectorAll<HTMLElement>(CARD_ONLY)),
            late: bg && !nextMotion() ? [bg] : [],
            back: bg,
            others: Array.from(deck.querySelectorAll<HTMLElement>(':scope > [data-page] [data-cell]')).filter((other) => other !== cell),
            lean: pose ? false : undefined,
          });
          wearRef.current = wear;
          if (pose) {
            layer.style.transformOrigin = pose.origin;
            run(flight, layer, [{ transform: pose.transform }, { transform: STILL_POSE }], { duration: MOVE_MS, easing: CARRY_EASE_CSS, fill: 'both' });
          }
        }
        // (the drag's ground lifts the rest of the way off the grid as it goes)
        if (pose) run(flight, pose.shade, [{ opacity: pose.shadeFrom }, { opacity: 0, offset: 0.35 }, { opacity: 0 }], { duration: MOVE_MS, easing: 'linear', fill: 'both' });
        note('close laid out');
        /* (shown at its first frame before it runs, as the way in is: WebKit applies a new animation a frame or more after
           it is made, and a close released straight after its laying ran its first third unseen, the cover jumping to half
           its size in one frame (filmed Nov 29)) */
        await heldReady(flight);
        // (the layer gone meanwhile: nothing of it to bring home)
        if (flight.ended) return;
        // (next motion: let go once the frames its laying made are through, not a count of frames on: steady)
        if (nextMotion()) await steady();
        else await frames(PRIME_FRAMES);
        /* (the page's colours back to the theme's restyle the whole page, a heavy frame: never in the move's first frames,
           where WebKit is still handing it over (it ate the start: filmed Nov 29). From a drag, once it has landed (done);
           otherwise at the release, inside a lead its first pose holds through) */
        const drag = Boolean(pose && flies);
        if (flies && nextMotion() && !drag) cardPage(false);
        // (its first pose held inside every piece's own keyframes, the stretch WebKit's late first frame eats: padFlight)
        if (flies && nextMotion()) padFlight(flight, drag ? DRAG_LEAD_MS : CLOSE_LEAD_MS);
        releaseFlight(flight);
        setOff();
        watch(flight, 'close');
        note('close released');
        logMove({ surface: 'phone', way: 'out', kind: flies ? 'flew' : 'sank', why: flies ? null : !tile ? 'no tile in the grid' : 'card not drawn', startMs: performance.now() - asked, key });
        if (!flies || !nextMotion()) window.setTimeout(() => cardPage(false), MOVE_MS * (flies ? darkOutAt() : DARK_OUT_AT));
        await flightDone(flight);
        note('close landed');
        layer.style.visibility = 'hidden';
        endFlight(flight);
        flightRef.current = null;
        done();
      } catch (error) {
        // (a way home that failed part way still ends home: the page itself again, nothing of the Day left over it)
        note(`close failed: ${error instanceof Error ? error.message : String(error)}`);
        endFlight(flightRef.current);
        flightRef.current = null;
        layer.style.visibility = 'hidden';
        done();
      }
    })();
  }, [bandRank, bandWords, bringTile, count, fillTo, layout, onClosed, page, tileOf]);

  // (the newest: one step from the next post, else at once)
  const toNewest = useCallback(() => {
    const pager = pagerRef.current;
    if (!pager || movingRef.current) return;
    if (posRef.current <= 1.001) {
      pager.step(0);
      return;
    }
    pager.stop();
    posRef.current = 0;
    flushSync(() => setNear(0));
    pager.pose(0);
    settleNowRef.current();
  }, []);

  useImperativeHandle(ref, () => ({ close, toNewest }), [close, toNewest]);

  // a card that isn't the one in view (a tap on it): the deck brings it there (true: it is the one in view, the tap
  // goes on to read it)
  const focusCard = useCallback((post: StreamPost, gliding = false) => {
    const place = layout.byPost.get(post.key);
    if (place == null || movingRef.current) return false;
    const inView = gliding || Math.round(posRef.current) === place;
    if (Math.abs(posRef.current - place) > 1e-3 && Math.abs(posRef.current - place) <= 1.001) pagerRef.current?.step(place);
    return inView;
  }, [layout]);
  const openTile = useCallback(() => undefined, []);

  /* (gone with the layer: the page's own scroll and colours again, a swipe free, and a move still under way ended, so
     nothing of it lands on the page after: a window widened or narrowed past a phone's mid-move left the grid unseen) */
  /* (React in development runs every effect's cleanup once just after the first render, the layer staying: that ended
     an open already flying, the Day left unseen over the grid, the touch refusal and the dock's scroll let go, a tap
     on a tile doing nothing and a swipe scrolling the page under it. A layer still there a moment on was never gone) */
  const aliveRef = useRef(false);
  useLayoutEffect(() => {
    aliveRef.current = true;
    return () => {
      aliveRef.current = false;
      window.setTimeout(() => {
        if (aliveRef.current) return;
        endFlight(flightRef.current);
        flightRef.current = null;
        if (held) holdScroll(held.deck, false);
        window.clearTimeout(settleRef.current);
        setScrollSource(null);
        still(false);
      }, 0);
    };
  }, []);

  /* ── drawn ── */

  // the band's foot: where a card's reading stood (clear of Safari's bar), up from the layer's foot
  const screenFoot = over + (live ?? size.height);
  const bandFoot = Math.max(0, height - screenFoot) + BAND_ABOVE;
  // (where the band's middle stands: a curtain's hem past it hands the band to the post under it)
  bandMidRef.current = height - bandFoot - 48;
  // ...and the room every cover's picture is centred in, in a card's px (its top at `head`): the status bar's foot to the
  // band's top
  const room = useMemo(() => ({ top: over - head, bottom: height - bandFoot - BAND_TALL - head }), [over, head, height, bandFoot]);
  const swap = swapLook();
  const hazeReach = Math.round(stride * HAZE);
  const cards = [];
  // (opening, the card alone: what the tap waits on is drawn first, the ones either side once it has landed)
  // (opening, or landing from the reel, the card alone: the ones either side once it has come to rest: see `wide`)
  const around = inDone && wide ? AROUND : 0;
  const from = Math.max(0, at - around);
  const to = Math.min(count, at + around + 1);
  for (let place = from; place < to; place += 1) {
    const item = layout.items[place];
    // (every page stands at the deck's top: the pager moves them, never their place in a list)
    const y = head;
    const post = item.day ? posts.get(item.day)?.[item.slot] ?? null : null;
    if (!post) {
      cards.push(
        <div key={`x:${item.day}:${item.slot}`} data-page={place} className="st-day-page" style={{ zIndex: swapLook() === 'place' ? count - place + 1 : place + 1, visibility: 'hidden' }}>
          <PlaceholderCell cellKey={`x:${item.day}:${item.slot}`} mode="today" x={item.x} y={y} w={item.w} h={item.h} mediaWidth={0} wide={false} lift={layout.lift} />
        </div>,
      );
      continue;
    }
    // (the card a move carries, in its rest shape through the move: see moveKey)
    const carried = moving && moveKey != null && post.key === moveKey;
    cards.push(
      <div key={`p:${post.key}`} data-page={place} className="st-day-page" style={{ zIndex: swap === 'place' ? count - place + 1 : place + 1, visibility: 'hidden' }}>
      {swap === 'place' ? null : <PageHaze src={swap === 'stack' ? null : post.thumbnailUrl} reach={swap === 'stack' ? STACK_EDGE : hazeReach} tall={head + item.h + DECK_TAIL} />}
      <div className="st-day-clip">
      <div className="st-day-inner">
      <PostCell
        cellKey={`p:${post.key}`}
        zid={`${item.day}:${item.slot}`}
        post={post}
        mode="today"
        x={item.x}
        y={y}
        w={item.w}
        h={item.h}
        cols={1}
        rows={1}
        mediaWidth={0}
        wide={false}
        leaving={carried ? 'week' : null}
        leavingShape={null}
        focal={carried}
        active={inDone && !reel && active === place}
        lit={false}
        spot={false}
        standout={false}
        date={post.day || null}
        eager
        feeder={feeders.get(post.handle) ?? null}
        solo={Boolean(scope.handle)}
        depth={!moving}
        order={place}
        clear={layout.footClear}
        head={layout.head}
        lift={layout.lift}
        rise={layout.rise}
        room={room}
        onOpenTile={openTile}
        onFocusCard={focusCard}
        onFeeder={onFeeder}
      />
      </div>
      </div>
      {swap === 'place' ? <PageHem src={post.thumbnailUrl} tall={head + item.h + DECK_TAIL} /> : null}
      </div>,
    );
  }
  // one snap point a card, where it rests (its picture up to the screen's top)

  const vars = { '--st-rest': `${head}px`, '--st-stride': `${stride}px` } as CSSProperties;
  return createPortal(
    <div ref={layerRef} className="fm-stream st-day-layer" data-day-layer="" style={{ top, height }}>
      <div ref={deckRef} className="st-day-deck" data-swap={swap} style={vars}>
        {cards}
        <DayBand ref={bandRef} first={postAtPlace(at)} place={at} bottom={bandFoot} fall={BAND_FALL} feeders={feeders} solo={Boolean(scope.handle)} onFeeder={onFeeder} />
      </div>
      {reel ? (
        <DayReel
          count={count}
          postAt={reelPost}
          at={reel.at}
          from={reel.from}
          ratio={reel.ratio}
          anchor={reel.anchor}
          width={size.width}
          safeTop={head + 8}
          safeBottom={over + (live ?? size.height) - REEL_FOOT_ROOM}
          onNear={reelNear}
          band={bandRef.current}
          feeders={feeders}
          solo={Boolean(scope.handle)}
          jump={reelJump}
          onDone={reelDone}
        />
      ) : null}
      {/* the clock's shade over the covers at rest: the screen's, never a card's (PostCell: one carried up by the card
          coming in showed as a band along its edge). Just where a card's own stood, so nothing changes as a move lands */}
      {nextMotion() && !moving ? (
        <span aria-hidden="true" className="st-status-shade pointer-events-none absolute inset-x-0 top-0 z-[100000] block" style={{ height: Math.max(0, head - layout.lift) + STATUS_SHADE_PAST }} />
      ) : null}
    </div>,
    host,
  );
}

/* the curtain's hem (place): a strip of the post's own blur (as its card lays it, the screen's top to its foot, dimmed as
   there), soft at both edges, on the edge of the picture as it rises off the one under it */
const PageHem = memo(function PageHem({ src, tall }: { src: string | null; tall: number }) {
  return (
    <span aria-hidden="true" className="st-day-hem" style={{ height: HEM, opacity: 0 }}>
      <span className="absolute inset-x-0 top-0 block" style={{ height: tall }}>
        <Blur src={src} className="inset-0" />
      </span>
    </span>
  );
});

/* the haze a coming post rises out of: its own blur (as its card lays it, the screen's top to its foot, dimmed as there),
   mirrored up over the page's top edge, fading to nothing `reach` above it. At rest it stands above the screen */
const PageHaze = memo(function PageHaze({ src, reach, tall }: { src: string | null; reach: number; tall: number }) {
  // (stack: a plain dark fall instead)
  if (!src) return <span aria-hidden="true" className="st-page-haze st-page-edge" style={{ height: reach, transform: 'scaleY(0)' }} />;
  return (
    <span aria-hidden="true" className="st-page-haze" style={{ height: reach, transform: 'scaleY(0)' }}>
      <span className="absolute inset-x-0 top-full block origin-top [transform:scaleY(-1)]" style={{ height: tall }}>
        <Blur src={src} className="inset-0" />
        <span className="absolute inset-0" style={{ background: 'rgb(0 0 0 / 0.24)' }} />
      </span>
    </span>
  );
});

export default DayLayer;
