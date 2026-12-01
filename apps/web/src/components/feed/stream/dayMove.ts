/* ─────────────────────────────────────────────────────────────
   DAY MOVE — the one move between a grid's tile and the Day
   view's post, a phone's (DayLayer) and a wide window's
   (DayWide) alike, so the two feel the same.

   In: the Day's own picture is laid over the tile's picture just
   as the tile draws it (cut to the tile's box, wearing what the
   tile wears) and carried to its place, its cut opening as it
   grows; the grid zooms on the picture's curve, so the tile stays
   under it; the Day's ground comes over the grid by half way;
   the post's number flies from the tile's corner to the Day's
   (rankFlight); what the Day's picture wears comes in late, its
   words later still. Out: all of it back, onto the post's tile.

   A move is laid out at its first frame and held there (its
   flight's hold) till it is drawn, PRIME_FRAMES on: the first
   paint of a new layer would eat its start.
   ───────────────────────────────────────────────────────────── */

import { frameRect, rankFlight, rankIn, type RankEnd, type RankRide, type RankSweep, type SweepBox } from '@/components/feed/stream/flightParts';
import { CARRY_EASE_CSS, carry, carryCurve, enter, leave, onScreen, rectOf, run, type Flight, type Rect } from '@/lib/feedStream/motion';
import { LEAN, nextMotion } from '@/lib/feedStream/nextMotion';
import { moveMs } from '@/lib/tempo';

// one move in or out
export const DAY_MOVE_MS = moveMs(560);
// a move held at its first frame (released PRIME_FRAMES on, once its layers are drawn)
export const DAY_HOLD_MS = 800;
// how many frames a move is held at its first pose before its clock runs (?prime=N to try others)
export const PRIME_FRAMES = typeof window !== 'undefined' && /[?&]prime=(\d)/.test(window.location.search) ? Number(/[?&]prime=(\d)/.exec(window.location.search)?.[1]) : 2;

/* The Day's ground over the grid: in, whole by GROUND_IN (so nothing of the page, its gaps three times their size, is
   left showing round the picture); out, lifting from GROUND_OUT as the grid zooms back */
const GROUND_IN = 0.5;
const GROUND_OUT = 0.4;
/* next motion, a phone's way home: the grid comes to the post from the start, the ground lifting off it as the cover
   shrinks (held a beat, clear by GROUND_LIFT_BY), so the grid is there round the picture all the way home, dimmed and
   brightening. Before, the ground stood whole for the first 40%: the picture shrank into a black screen, the grid
   coming in after it */
const GROUND_LIFT_FROM = 0.05;
const GROUND_LIFT_BY = 0.78;
/* next motion, a phone cover with its own ground (DayMove.back): the picture and the blur under it are one window,
   opened from the tile's box to the whole screen (and shut back onto it), so nothing round the post fades: the grid
   stays clear round the window, and the layer's ground only comes once the window covers the screen (in), and is gone
   before it leaves any of it (out). Before, the ground came over the grid as a grey veil while the picture flew and the
   blur came in after it: three stages, read as haze (user, Nov 29: "too much refractions") */
/* (Nov 30, user: "the shadow on opening a post is still too late": the blur round the picture is up by BACK_UP, and the
   dark comes over the grid evenly from WINDOW_GROUND_IN[0] to [1], no longer only once the window filled the screen) */
const WINDOW_GROUND_IN: [number, number] = [0.15, 0.6];
const BACK_UP = 0.18;
const WINDOW_GROUND_OUT = 0.1;
/* next motion, a wide Day: the grid's other tiles step aside as the picture flies (a short drift away from it, a touch
   smaller, dissolving: motion.ts leave), as iPhone Photos does, and the page's ground only comes over what is left (the
   headings) once they have gone; home, the ground lifts first and the tiles come back round the post (enter). Before,
   the ground came over the whole leaning grid by half way: a milky veil */
const STEP_GROUND_IN: [number, number] = [0.2, 0.46];
const STEP_GROUND_OUT: [number, number] = [0.08, 0.3];
// (home, the tiles come back once the ground is mostly off: this share of the move on)
const STEP_ENTER_AFTER = 0.14;
// (tiles this far past the window's edge step aside too: the ones the lean brings in)
const STEP_MARGIN = 40;
/* What the Day's picture wears that its tile doesn't: in late on the way in, gone early on the way out, so the picture
   flies as the tile's own */
const WEAR_IN_FROM = 0.4;
const WEAR_OUT_BY = 0.3;
// ...and what its tile wears (tileWear): on from here on the way out, whole by here
const WEAR_TILE_FROM = 0.45;
const WEAR_TILE_BY = 0.9;
// the Day's words: in from here (risen a little), out by here
const WORDS_IN_FROM = 0.45;
const WORDS_OUT_BY = 0.22;
const WORDS_RISE = 'translate3d(0px, 10px, 0px)';
const WORDS_STILL = 'translate3d(0px, 0px, 0px)';
/* A wide window's Day (DayMove.wide) moves as its first try did, the one the grid was seen moving in: its ground (the
   light page) on the move's own curve, whole by WIDE_GROUND_IN going in and gone by WIDE_GROUND_OUT coming out, so the
   grid zooms on whole most of the way (a phone's even wash over it read as a fade there); its words slide in from the
   left a beat on and out to the left at once; its number's colour swept over by the picture's edge (RankSweep) */
const WIDE_GROUND_IN = 0.5;
const WIDE_GROUND_HOLD = 0.12;
const WIDE_GROUND_OUT = 0.62;
const WIDE_WORDS_FROM = 'translate3d(-32px, 0px, 0px)';
const WIDE_WORDS_TO = 'translate3d(-24px, 0px, 0px)';
const WIDE_WORDS_AFTER = 0.3;
const WIDE_WORDS_GO = 0.29;
const WIDE_WORDS_GO_EASE = 'cubic-bezier(0.4, 0, 1, 1)';
/* next motion: a wide Day's words line by line, rising into place from LINE_FIRST of the move, LINE_STEP apart (the last
   no later than LINE_LAST), and going home all at once, sinking, gone by LINE_GONE */
const LINE_FIRST = 0.44;
const LINE_STEP = 0.05;
const LINE_LAST = 0.66;
const LINE_RISE = 'translate3d(0px, 14px, 0px)';
const LINE_SINK = 'translate3d(0px, 8px, 0px)';
const LINE_GONE = 0.1;
// the picture's box sampled this often over a move, for the number's sweep
const SWEEP_SAMPLES = 24;

/* Frames flowing at their pace again: two in a row no longer than `gap` apart, after at least `least` (at most `cap`
   ms). A move laid out makes the next frames heavy (its layers made and drawn); released before they are through, WebKit
   starts its clock while the release still waits behind them and shows the move a third of the way in (filmed Nov 29) */
export const steady = (least = 2, gap = 24, cap = 360) =>
  new Promise<void>((resolve) => {
    const start = performance.now();
    let last = start;
    let seen = 0;
    let calm = 0;
    const step = (now: number) => {
      const dt = now - last;
      last = now;
      seen += 1;
      calm = dt <= gap ? calm + 1 : 0;
      if ((seen >= least && calm >= 2) || now - start >= cap) resolve();
      else requestAnimationFrame(step);
    };
    requestAnimationFrame(step);
  });

export const frames = (count: number) =>
  new Promise<void>((resolve) => {
    let left = count;
    const step = () => {
      left -= 1;
      if (left <= 0) resolve();
      else requestAnimationFrame(step);
    };
    requestAnimationFrame(step);
  });

/* The grid's zoom that puts a tile (P, untransformed: where it stands with the page's own shift `shift` taken off) onto
   the Day's picture (to): a translate and scale of the page about its top-left (L) */
function camera(page: Rect, shift: number, tile: Rect, to: Rect): string {
  const k = to.width / Math.max(tile.width, 0.01);
  const left = page.left;
  const top = page.top - shift;
  const tx = to.left - left - (tile.left - left) * k;
  const ty = to.top - top - (tile.top - shift - top) * k;
  return `translate(${tx.toFixed(2)}px, ${ty.toFixed(2)}px) scale(${k.toFixed(4)})`;
}
/* The grid leaning in after the post (next motion): a little larger about the tile's middle, under the Day's ground
   coming over it. Zooming it into the tile (camera) drew every other picture three or four times its size, soft and
   costly, for a grid the ground was already hiding */
function lean(page: Rect, shift: number, tile: Rect): string {
  const cx = tile.left + tile.width / 2 - page.left;
  const cy = tile.top + tile.height / 2 - (page.top - shift);
  return `translate(${(cx * (1 - LEAN)).toFixed(2)}px, ${(cy * (1 - LEAN) + shift).toFixed(2)}px) scale(${LEAN})`;
}
export const shifted = (by: number) => `translate(0px, ${by.toFixed(2)}px) scale(1)`;

/* Where a frame's picture is drawn: its content as object-fit and object-position lay it in the box it is drawn in
   (`box`: its own on screen; a tile's frame, as the tile's picture gives under a finger). For a carousel, the slide in
   view. Null while it has no size */
const POSITION: Record<string, string> = { left: '0%', top: '0%', center: '50%', right: '100%', bottom: '100%' };
function pictureOf(frame: HTMLElement, boxOf: (img: HTMLImageElement) => Rect = rectOf, pictures = 'img.st-img'): Rect | null {
  const frameBox = rectOf(frame);
  for (const img of Array.from(frame.querySelectorAll<HTMLImageElement>(pictures))) {
    if (!img.naturalWidth || !img.naturalHeight) continue;
    const at = boxOf(img);
    const mid = at.left + at.width / 2;
    if (at.width < 1 || at.height < 1 || mid < frameBox.left || mid > frameBox.left + frameBox.width) continue;
    const style = getComputedStyle(img);
    if (style.objectFit !== 'cover' && style.objectFit !== 'contain') return at;
    const sx = at.width / img.naturalWidth;
    const sy = at.height / img.naturalHeight;
    const scale = style.objectFit === 'cover' ? Math.max(sx, sy) : Math.min(sx, sy);
    const width = img.naturalWidth * scale;
    const height = img.naturalHeight * scale;
    const [x = '50%', y = '50%'] = style.objectPosition.trim().split(/\s+/).map((part) => POSITION[part] ?? part);
    const place = (value: string, free: number) => (value.endsWith('%') ? (free * parseFloat(value)) / 100 : parseFloat(value) || 0);
    return { left: at.left + place(x, at.width - width), top: at.top + place(y, at.height - height), width, height };
  }
  return null;
}

/* The Day's frame (at rest at `at`) laid over its tile so the picture stands just where the tile draws it: the tile is
   3:4 and crops its picture about its middle, the Day shows its own window of it (a phone's 4:5 under a top grown up
   under the clock, a wide window's picture off three edges), so the two pictures are matched, not the two boxes.
   `onto`: the Day's frame there; `clip`: its frame cut to the tile's box (frame px); `inCard`: the tile's box in the
   Day's terms, for the grid's zoom */
type Cuts = { top: number; right: number; bottom: number; left: number };
type Landing = { k: number; onto: Rect; clip: string; cuts: Cuts; radius: number; inCard: Rect };
function landing(frame: HTMLElement, at: Rect, tileFrame: HTMLElement, pictures?: string): Landing {
  const tileBox = frameRect(tileFrame);
  const card = pictureOf(frame, rectOf, pictures);
  const tile = pictureOf(tileFrame, () => tileBox);
  let k: number;
  let onto: Rect;
  if (card && tile && card.width > 0) {
    k = tile.width / card.width;
    onto = { left: tile.left - (card.left - at.left) * k, top: tile.top - (card.top - at.top) * k, width: at.width * k, height: at.height * k };
  } else {
    // (no picture to go by: the Day's window onto the tile's box)
    const window = frameRect(frame);
    k = tileBox.width / Math.max(window.width, 0.01);
    onto = { left: tileBox.left - (window.left - at.left) * k, top: tileBox.top - (window.top - at.top) * k, width: at.width * k, height: at.height * k };
  }
  const cutOf = (value: number) => Math.max(0, value / Math.max(k, 0.01));
  const cuts = {
    top: cutOf(tileBox.top - onto.top),
    right: cutOf(onto.left + onto.width - tileBox.left - tileBox.width),
    bottom: cutOf(onto.top + onto.height - tileBox.top - tileBox.height),
    left: cutOf(tileBox.left - onto.left),
  };
  const radius = (parseFloat(getComputedStyle(tileFrame).borderTopLeftRadius) || 0) / Math.max(k, 0.01);
  const px = (value: number) => `${value.toFixed(1)}px`;
  const clip = `inset(${px(cuts.top)} ${px(cuts.right)} ${px(cuts.bottom)} ${px(cuts.left)} round ${radius.toFixed(1)}px)`;
  const inCard = {
    left: at.left + (tileBox.left - onto.left) / k,
    top: at.top + (tileBox.top - onto.top) / k,
    width: tileBox.width / k,
    height: tileBox.height / k,
  };
  return { k, onto, clip, cuts, radius, inCard };
}

/* The picture's box on screen through a move (the frame as carried, cut as its clip is), in the layer's terms, sampled
   linear in time: what the number's white copy is cut to, and its ink copy cut to all but (RankSweep). Near the tile, where the grid shows
   round the frame, the tile's whole box under the zoom counts too: a Day's 4:5 window is shorter than the 3:4 tile, and
   the foot of the number settling into the tile's corner stood under the window's edge, in ink */
const TILE_COUNTS_TO = 0.5;
const TILE_COUNTS_FADE = 0.15;
function pictureBoxes(layer: Rect, at: Rect, tileBox: Rect, fit: Landing, way: 'in' | 'out'): SweepBox[] {
  const frames: SweepBox[] = [];
  const lerp = (from: number, to: number, t: number) => from + (to - from) * t;
  for (let step = 0; step <= SWEEP_SAMPLES; step += 1) {
    const offset = step / SWEEP_SAMPLES;
    const e = carryCurve(offset);
    // (how far it is from the tile to the Day: the frame there, and the share of its cut left)
    const p = way === 'in' ? e : 1 - e;
    const left = lerp(fit.onto.left, at.left, p);
    const top = lerp(fit.onto.top, at.top, p);
    const width = lerp(fit.onto.width, at.width, p);
    const height = lerp(fit.onto.height, at.height, p);
    const scale = (width / Math.max(at.width, 0.01)) * (1 - p);
    let box = { left: left + fit.cuts.left * scale, top: top + fit.cuts.top * scale, right: left + width - fit.cuts.right * scale, bottom: top + height - fit.cuts.bottom * scale };
    const counts = Math.min(1, Math.max(0, (TILE_COUNTS_TO - p) / TILE_COUNTS_FADE));
    if (counts > 0) {
      const tile = {
        left: lerp(tileBox.left, fit.inCard.left, p),
        top: lerp(tileBox.top, fit.inCard.top, p),
        right: lerp(tileBox.left + tileBox.width, fit.inCard.left + fit.inCard.width, p),
        bottom: lerp(tileBox.top + tileBox.height, fit.inCard.top + fit.inCard.height, p),
      };
      box = {
        left: lerp(box.left, Math.min(box.left, tile.left), counts),
        top: lerp(box.top, Math.min(box.top, tile.top), counts),
        right: lerp(box.right, Math.max(box.right, tile.right), counts),
        bottom: lerp(box.bottom, Math.max(box.bottom, tile.bottom), counts),
      };
    }
    frames.push({ offset, left: box.left - layer.left, top: box.top - layer.top, right: box.right - layer.left, bottom: box.bottom - layer.top });
  }
  return frames;
}

/* What a tile wears over its picture and the Day's picture doesn't (its shade, its ▶, a 2×2's face, a winner's ring;
   never its number, which flies on its own): copied into the Day's frame where the tile lies in it, so it rides the
   frame's carry and is the tile's own size as it lands. Without it they were gone the moment a move in set off, and
   came in only as the tile took over, a beat after a move out had landed */
function tileWear(frame: HTMLElement, at: Rect, tileFrame: HTMLElement, fit: Landing): HTMLElement | null {
  const parts = tileFrame.querySelectorAll<HTMLElement>(':scope > [data-layer="chips"], :scope > [data-ring]');
  if (!parts.length) return null;
  const box = frameRect(tileFrame);
  const wear = document.createElement('span');
  wear.setAttribute('aria-hidden', 'true');
  wear.style.cssText = [
    'position:absolute',
    'pointer-events:none',
    'z-index:7',
    'transform-origin:0 0',
    `left:${(fit.inCard.left - at.left).toFixed(2)}px`,
    `top:${(fit.inCard.top - at.top).toFixed(2)}px`,
    `width:${box.width.toFixed(2)}px`,
    `height:${box.height.toFixed(2)}px`,
    `transform:scale(${(1 / Math.max(fit.k, 0.01)).toFixed(5)})`,
    'opacity:0',
  ].join(';');
  parts.forEach((part) => {
    const copy = part.cloneNode(true) as HTMLElement;
    copy.querySelectorAll<HTMLElement>('[data-rank]').forEach((rank) => (rank.style.visibility = 'hidden'));
    wear.appendChild(copy);
  });
  frame.appendChild(wear);
  return wear;
}

/* A phone cover's own ground (its blur, under the picture), carried with the picture as one window: scaled and moved as
   the frame is (the same similarity, about the frame's corner) and cut to the same box at the tile's end (the tile's,
   its corners round as the tile's are), opening to all of itself as the picture does. The window then holds the picture
   whole all the way (the ground's box holds the frame's), so the union on screen is one box growing from the tile to
   the screen, never a picture flying over a ground fading in */
function layBack(flight: Flight, back: HTMLElement, frameAt: Rect, fit: Landing, way: 'in' | 'out', duration: number) {
  const at = rectOf(back);
  if (at.width <= 0 || at.height <= 0) return;
  const k = fit.k;
  const small: Rect = { left: fit.onto.left + (at.left - frameAt.left) * k, top: fit.onto.top + (at.top - frameAt.top) * k, width: at.width * k, height: at.height * k };
  /* (transform and opacity only, the compositor's: the blur round the picture used to open out of the tile's box through
     a clip-path animated with it, drawn on the main thread every frame (a phone's open and close stuttered, Nov 30).
     In, it comes up round the picture as it grows; out, it goes before the picture lands on its tile) */
  if (way === 'in') {
    carry(flight, back, at, small, at, { duration });
    run(flight, back, [{ opacity: 0 }, { opacity: 1, offset: BACK_UP }, { opacity: 1 }], { duration, easing: 'linear', fill: 'backwards' });
  } else {
    carry(flight, back, at, at, small, { duration, fill: 'both' });
    run(flight, back, [{ opacity: 1 }, { opacity: 0, offset: 0.45 }, { opacity: 0 }], { duration, easing: 'linear', fill: 'both' });
  }
}

/* A wide Day's grid round its post: the tiles on screen step aside as the post opens (a short drift away from it, a
   touch smaller, dissolving), and come back round it as it goes home, a ring at a time from it (motion.ts leave, enter).
   Measured when called, before anything of the move is laid (the page's lean would move them); laid by what it returns */
function stepAside(page: HTMLElement, tile: HTMLElement, tileBox: Rect): (flight: Flight, way: 'in' | 'out', duration: number) => void {
  const centre = { x: tileBox.left + tileBox.width / 2, y: tileBox.top + tileBox.height / 2 };
  const width = window.innerWidth;
  const height = window.innerHeight;
  // (the tiles and headings, and what of the page stands beside them: the profile over the grid)
  const beside = Array.from(page.children).filter((el): el is HTMLElement => el instanceof HTMLElement && !el.contains(tile) && !el.querySelector('.st-cell'));
  const cells = [...Array.from(page.querySelectorAll<HTMLElement>('.st-cell')), ...beside]
    .filter((cell) => cell !== tile && !cell.contains(tile))
    .map((cell) => [cell, rectOf(cell)] as const)
    .filter(([cell, box]) => box.width > 0 && box.height > 0 && onScreen(box, width, height, STEP_MARGIN) && getComputedStyle(cell).position !== 'fixed');
  return (flight, way, duration) => {
    cells.forEach(([cell, box]) => {
      // (quickly: gone before the page's ground comes over what is left, and before the words rise)
      if (way === 'in') leave(flight, cell, box, box, centre, { quick: true });
      else enter(flight, cell, box, centre, duration * STEP_ENTER_AFTER);
    });
    /* (the post's own tile: unseen all through, under its picture where the move sets off and lands. With the grid no
       longer leaning it under a veil, it stood there whole as its picture flew out of it: the picture twice) */
    run(flight, tile, [{ opacity: 0 }, { opacity: 0 }], { duration, easing: 'linear', fill: 'both' });
  };
}

export type DayMove = {
  way: 'in' | 'out';
  // the Day's layer (the number's copies fly in it)
  layer: HTMLElement;
  // the Day's picture, carried (and the pictures in it, when not a PostCell's: img.st-img)
  frame: HTMLElement;
  pictures?: string;
  // the post's tile in the grid, and its frame
  tile: HTMLElement;
  tileFrame: HTMLElement;
  // the grid, and the shift it stands at (a phone's page held down under the clock as Day opened at its top)
  page: HTMLElement;
  shift?: number;
  // the Day's number (null: the post has none, or it isn't shown)
  rank: RankEnd | null;
  // the Day's ground, and how it looks gone and whole
  ground: { el: HTMLElement; clear: Keyframe; whole: Keyframe };
  // the Day's words: in late, out early
  words: HTMLElement[];
  // what the Day's picture wears and its tile doesn't
  wears: HTMLElement[];
  // in once the ground is mostly over (a phone card's own ground under its reading)
  late?: HTMLElement[];
  // a phone cover's own ground (its blur): carried and cut with the picture as one window (next motion; layBack)
  back?: HTMLElement | null;
  // false: the grid stays as it stands (a way home a finger has already begun, the grid shown still under it)
  lean?: boolean;
  // what of the Day isn't the post (a phone's other cards): gone at once on the way out
  others?: HTMLElement[];
  // a wide window's Day (its own timing: see WIDE_GROUND_IN), and its pictures' box (the number's ink copy flies under it)
  wide?: { pictures: HTMLElement };
  duration?: number;
};

/* A move laid out is shown only once every piece of it stands at its first frame. WebKit applies a new animation a frame
   or more after it is made; on a busy page (a phone, a first open, development) the layer was painted whole, at rest,
   before its move took hold: the Day appeared at once, with no flight, and only then (or never) moved. `cap`: the
   longest it waits */
export async function heldReady(flight: Flight, cap = 300): Promise<void> {
  await Promise.race([Promise.all(flight.animations.map((animation) => animation.ready.catch(() => undefined))), new Promise((resolve) => window.setTimeout(resolve, cap))]);
  await frames(1);
}

/* No tile to fly from or to (the post's tile isn't drawn: a highlight from the profile, a post under a month's "+N", a
   tile the page couldn't bring on screen): the whole Day comes up from the window's foot over the grid, and goes back
   down it, on the move's own curve and length. Before, it cut in or faded, the one move of the Feed that wasn't one */
export function layRise(flight: Flight, layer: HTMLElement, way: 'in' | 'out', duration = DAY_MOVE_MS) {
  const off = `translate3d(0px, ${Math.round(window.innerHeight)}px, 0px)`;
  const on = 'translate3d(0px, 0px, 0px)';
  layer.style.willChange = 'transform';
  flight.cleanups.push(() => {
    layer.style.willChange = '';
  });
  run(flight, layer, way === 'in' ? [{ transform: off }, { transform: on }] : [{ transform: on }, { transform: off }], { duration, easing: CARRY_EASE_CSS, fill: 'both' });
}

/* Lays a move out on `flight` (held: it runs once released). Everything is measured before anything is moved. Returns
   the tile's wear riding the frame, for the caller to take away once the move is done */
export function layDayMove(flight: Flight, move: DayMove): { wear: HTMLElement | null } {
  const { way, layer, frame, tile, tileFrame, page, ground } = move;
  const duration = move.duration ?? DAY_MOVE_MS;
  const shift = move.shift ?? 0;
  const tileBox = frameRect(tileFrame);
  const at = rectOf(frame);
  const fit = landing(frame, at, tileFrame, move.pictures);
  // (next motion: the number as one piece, and the grid leaning in after its post instead of zooming into its tile)
  const next = nextMotion();
  const wide = move.wide ?? null;
  // (next motion: a wide Day's grid steps aside round its post instead of leaning under a veil; a phone cover and its
  // ground are one window. Measured here, before anything is laid)
  const aside = next && wide ? stepAside(page, tile, tileBox) : null;
  const back = next && !wide && move.back ? move.back : null;
  const wear = tileWear(frame, at, tileFrame, fit);
  // (the number measured where both stand, before anything moves them)
  const tileRank = rankIn(tile, 'frame');
  const layerBox = rectOf(layer);
  const sweep: RankSweep | undefined = wide ? { day: way === 'in' ? 'to' : 'from', under: wide.pictures, size: { width: layerBox.width, height: layerBox.height }, boxes: pictureBoxes(layerBox, at, tileBox, fit, way) } : undefined;
  const ride: RankRide | undefined = wide ? { tile: way === 'in' ? 'from' : 'to', box: tileBox, zoomed: fit.inCard } : undefined;
  const options = next ? { single: { tile: way === 'in' ? ('from' as const) : ('to' as const), boxes: sweep?.boxes } } : { sweep, ride };
  const rank = tileRank && move.rank ? (way === 'in' ? rankFlight(layer, tileRank, move.rank, options) : rankFlight(layer, move.rank, tileRank, options)) : null;
  // (a grid whose tiles step aside stays where it is: only they move)
  const zoomed = aside || move.lean === false ? shifted(shift) : next ? lean(rectOf(page), shift, tileBox) : camera(rectOf(page), shift, tileBox, fit.inCard);
  const still = shifted(shift);
  const linear = (fill: FillMode): KeyframeAnimationOptions => ({ duration, easing: 'linear', fill });
  /* (what fades goes to and from its own look at rest, not to whole: a wide window's picture wears a shade and arrows
     unseen at rest, which a fade to 1 would have shown) */
  const restOf = (el: HTMLElement) => {
    const opacity = Number.parseFloat(getComputedStyle(el).opacity);
    return Number.isFinite(opacity) ? opacity : 1;
  };
  const wears = move.wears.map((el) => [el, restOf(el)] as const);
  const words = move.words.map((el) => [el, restOf(el)] as const);
  const late = (move.late ?? []).map((el) => [el, restOf(el)] as const);
  const curved = (fill: FillMode): KeyframeAnimationOptions => ({ duration, easing: CARRY_EASE_CSS, fill });
  page.style.transformOrigin = '0 0';
  if (way === 'in') {
    carry(flight, frame, at, fit.onto, at, { duration });
    run(flight, frame, [{ clipPath: fit.clip }, { clipPath: 'inset(0px 0px 0px 0px round 0px)' }], curved('backwards'));
    // (the tile's shade and ▶ go with its picture as it grows, gone by the time it is the Day's)
    if (wear) run(flight, wear, [{ opacity: 1 }, { opacity: 0, offset: WEAR_OUT_BY }, { opacity: 0 }], linear('both'));
    if (back) layBack(flight, back, at, fit, 'in', duration);
    aside?.(flight, 'in', duration);
    // (a wide Day's ground comes over the grid at an even pace, whole by half way: on the move's curve it was whole a tenth of a second in, a flash)
    if (aside) run(flight, ground.el, [ground.clear, { ...ground.clear, offset: STEP_GROUND_IN[0] }, { ...ground.whole, offset: STEP_GROUND_IN[1] }, ground.whole], linear('both'));
    else if (wide) run(flight, ground.el, [ground.clear, { ...ground.whole, offset: WIDE_GROUND_IN }, ground.whole], linear('both'));
    else if (back) run(flight, ground.el, [ground.clear, { ...ground.clear, offset: WINDOW_GROUND_IN[0] }, { ...ground.whole, offset: WINDOW_GROUND_IN[1] }, ground.whole], linear('both'));
    else run(flight, ground.el, [ground.clear, { ...ground.whole, offset: GROUND_IN }, ground.whole], linear('both'));
    late.forEach(([el, rest]) => run(flight, el, [{ opacity: 0 }, { opacity: 0, offset: 0.45 }, { opacity: rest }], linear('backwards')));
    wears.forEach(([el, rest]) => run(flight, el, [{ opacity: 0 }, { opacity: 0, offset: WEAR_IN_FROM }, { opacity: rest }], linear('backwards')));
    words.forEach(([el, rest], line) => {
      if (wide && next) {
        // (next motion: each line rises into its place as the picture settles, one a beat after the one above, all on
        // the move's one clock: held still and unseen till its turn)
        const at = Math.min(LINE_LAST, LINE_FIRST + line * LINE_STEP);
        run(flight, el, [
          { offset: 0, opacity: 0, transform: LINE_RISE },
          { offset: at, opacity: 0, transform: LINE_RISE, easing: CARRY_EASE_CSS },
          { offset: 1, opacity: rest, transform: WORDS_STILL },
        ], linear('backwards'));
        return;
      }
      if (wide) {
        run(flight, el, [{ opacity: 0, transform: WIDE_WORDS_FROM }, { opacity: rest, transform: WORDS_STILL }], {
          duration: duration * (1 - WIDE_WORDS_AFTER),
          delay: duration * WIDE_WORDS_AFTER,
          easing: CARRY_EASE_CSS,
          fill: 'backwards',
        });
        return;
      }
      run(flight, el, [
        { opacity: 0, transform: WORDS_RISE },
        { opacity: 0, transform: WORDS_RISE, offset: WORDS_IN_FROM },
        { opacity: rest, transform: WORDS_STILL },
      ], curved('backwards'));
    });
    // the grid zooms on the picture's curve, and goes as the Day's ground comes over it
    run(flight, page, [{ transform: still }, { transform: zoomed }], curved('both'));
  } else {
    // (it holds where it lands till the Day is taken down: never a frame back where it was)
    carry(flight, frame, at, at, fit.onto, { duration, fill: 'both' });
    run(flight, frame, [{ clipPath: 'inset(0px 0px 0px 0px round 0px)' }, { clipPath: fit.clip }], curved('both'));
    // (the tile's shade and ▶ come on with the picture as it shrinks into its place, whole as it lands)
    if (wear) run(flight, wear, [{ opacity: 0 }, { opacity: 0, offset: WEAR_TILE_FROM }, { opacity: 1, offset: WEAR_TILE_BY }, { opacity: 1 }], linear('both'));
    if (back) layBack(flight, back, at, fit, 'out', duration);
    aside?.(flight, 'out', duration);
    if (aside) run(flight, ground.el, [ground.whole, { ...ground.whole, offset: STEP_GROUND_OUT[0] }, { ...ground.clear, offset: STEP_GROUND_OUT[1] }, ground.clear], linear('both'));
    else if (wide) run(flight, ground.el, [ground.whole, { ...ground.whole, offset: WIDE_GROUND_HOLD }, { ...ground.clear, offset: WIDE_GROUND_OUT }, ground.clear], linear('both'));
    else if (back) run(flight, ground.el, [ground.whole, { ...ground.clear, offset: WINDOW_GROUND_OUT }, ground.clear], linear('both'));
    else if (next) run(flight, ground.el, [ground.whole, { ...ground.whole, offset: GROUND_LIFT_FROM }, { ...ground.clear, offset: GROUND_LIFT_BY }, ground.clear], linear('both'));
    else run(flight, ground.el, [ground.whole, { ...ground.whole, offset: GROUND_OUT }, ground.clear], linear('both'));
    late.forEach(([el, rest]) => run(flight, el, [{ opacity: rest }, { opacity: rest, offset: next && !wide ? GROUND_LIFT_FROM : 0.15 }, { opacity: 0, offset: GROUND_OUT }, { opacity: 0 }], linear('both')));
    wears.forEach(([el, rest]) => run(flight, el, [{ opacity: rest }, { opacity: 0, offset: WEAR_OUT_BY }, { opacity: 0 }], linear('both')));
    words.forEach(([el, rest]) => {
      // (next motion: every line sinks a little and goes at once, before the picture leaves: no stagger going home)
      if (wide && next) run(flight, el, [{ opacity: rest, transform: WORDS_STILL, easing: WIDE_WORDS_GO_EASE }, { opacity: 0, transform: LINE_SINK, offset: LINE_GONE }, { opacity: 0, transform: LINE_SINK }], linear('both'));
      else if (wide) run(flight, el, [{ opacity: rest, transform: WORDS_STILL }, { opacity: 0, transform: WIDE_WORDS_TO }], { duration: duration * WIDE_WORDS_GO, easing: WIDE_WORDS_GO_EASE, fill: 'both' });
      else run(flight, el, [{ opacity: rest }, { opacity: 0, offset: WORDS_OUT_BY }, { opacity: 0 }], linear('both'));
    });
    move.others?.forEach((el) => run(flight, el, [{ opacity: 0 }, { opacity: 0 }], linear('both')));
    run(flight, page, [{ transform: zoomed }, { transform: still }], curved('both'));
    // (the grid whole under the ground from the start: it shows as the ground lifts)
    run(flight, page, [{ opacity: 1 }, { opacity: 1 }], linear('both'));
  }
  rank?.(flight, duration);
  return { wear };
}
