/* ─────────────────────────────────────────────────────────────
   FLIGHT PARTS — what a move between a grid and a phone's Day
   cards measures and flies, shared by the stream (FeedStream)
   and the Day layer over it (DayLayer): a post's frame as its
   4:5, and its number flown between its tile and its card.
   ───────────────────────────────────────────────────────────── */

import { CARRY_EASE_CSS, carryCurve, rectOf, run, type Flight, type Rect } from '@/lib/feedStream/motion';
import { THEME_COLORS } from '@/lib/themeBootstrap';

/* The page's own colours while a phone's Day card is up: the cards' dark (globals.css, [data-feed-card]), so the strip
   Safari tints at its status bar and round its toolbar reads as the card's; the theme's again once it is down */
const CARD_PAGE = '#141416';
export function cardPage(on: boolean) {
  const html = document.documentElement;
  const metas = document.querySelectorAll<HTMLMetaElement>('meta[name="theme-color"]');
  if (on) html.dataset.feedCard = '';
  else delete html.dataset.feedCard;
  const color = on ? CARD_PAGE : THEME_COLORS[html.classList.contains('dark') ? 'dark' : 'light'];
  metas.forEach((meta) => meta.setAttribute('content', color));
}

/* A post's frame on screen: a phone card's grown up under the status bar and on down to its 5:8 (PostCell, data-grown,
   data-below) counts as its 4:5, the picture a move carries */
export function frameRect(el: HTMLElement): Rect {
  const rect = rectOf(el);
  const grown = Number(el.dataset.grown) || 0;
  const below = Number(el.dataset.below) || 0;
  return grown > 0 || below > 0 ? { ...rect, top: rect.top + grown, height: rect.height - grown - below } : rect;
}

/* The post's number, one thing in both views (a card's "Top 27%", its tile's "27%"): two exact copies of it fly as one,
   each laid where its own stands (the old one where it stood as the move began), their first figures' baselines matched
   and scaled by their sizes, the first handing over to the second on the way (RANK_HAND). The two real ones are hidden
   meanwhile and shown again as it lands, where the second copy stands. Before, the one went and the other came in
   where it was, the number gone for a moment between */
export const RANK_HAND: [number, number] = [0.35, 0.65];
export type RankEnd = { el: HTMLElement; value: HTMLElement; shift: { x: number; y: number } };
/* where a line of type stands: its first letter's left and its baseline (an empty inline probe), and its size. The probe
   is a tag no stylesheet names, its place held inline: a span was caught by the wide Day's `.dw-col span` (absolute, at
   the figure's top), so the Day's number was found at its top, not its foot, and its copy flew to the tile ~a figure's
   height too low, an ink number showing under the white one and over the post below */
function markOf(el: HTMLElement, shift: { x: number; y: number }): { x: number; y: number; size: number } {
  const probe = document.createElement('fm-mark');
  probe.style.cssText = 'all:initial !important;display:inline-block !important;position:static !important;width:0 !important;height:0 !important;vertical-align:baseline !important';
  el.prepend(probe);
  const box = probe.getBoundingClientRect();
  probe.remove();
  return { x: box.left + shift.x, y: box.bottom + shift.y, size: parseFloat(getComputedStyle(el).fontSize) || 1 };
}
// a still copy of a number where its own stands (shifted to where it stood), in the layer, its type as it is drawn
function rankTwin(end: RankEnd, layer: HTMLElement, layerBox: Rect): HTMLElement {
  const box = rectOf(end.el);
  const twin = end.el.cloneNode(true) as HTMLElement;
  twin.removeAttribute('data-rank');
  twin.removeAttribute('aria-live');
  twin.setAttribute('aria-hidden', 'true');
  twin.querySelectorAll('[id]').forEach((node) => node.removeAttribute('id'));
  // (no roll of its figures again, nor the old figures still rolling out; a card's "Top" stays with its words)
  twin.querySelectorAll('.st-roll-in').forEach((node) => node.classList.remove('st-roll-in'));
  twin.querySelectorAll('.st-roll > .absolute').forEach((node) => node.remove());
  if (end.value !== end.el) {
    const top = twin.firstElementChild as HTMLElement | null;
    if (top && !top.classList.contains('st-roll')) top.style.visibility = 'hidden';
  }
  const style = getComputedStyle(end.el);
  Object.assign(twin.style, {
    position: 'absolute',
    left: `${(box.left + end.shift.x - layerBox.left).toFixed(2)}px`,
    top: `${(box.top + end.shift.y - layerBox.top).toFixed(2)}px`,
    width: `${box.width.toFixed(2)}px`,
    height: `${box.height.toFixed(2)}px`,
    margin: '0px',
    zIndex: '8',
    pointerEvents: 'none',
    visibility: 'visible',
    opacity: '0',
    color: style.color,
    fontFamily: style.fontFamily,
    fontWeight: style.fontWeight,
    letterSpacing: style.letterSpacing,
    lineHeight: style.lineHeight,
    textShadow: style.textShadow,
    whiteSpace: 'nowrap',
  });
  layer.appendChild(twin);
  return twin;
}
/* A sweep in place of the hand over (a wide window's Day, its number ink on the page, its tile's white on the picture):
   the tile's copy cut to the picture's box as the move carries it, the Day's cut to all of the window but that box, the
   same box (`boxes`: sampled in the layer's terms, linear in time), so the colour goes over with the picture's edge and
   no figure is ever drawn twice. The Day's copy also passes under the flying picture (put before `under`, the pictures'
   box). A hand over mid-air read as a fade; and with the ink copy left whole under the white one, its edges showed round
   the white figures (the two numbers are not drawn alike) as a dark shadow in light, a light one in dark, worst as it
   settled into the tile, where the picture no longer covered it */
export type SweepBox = { offset: number; left: number; top: number; right: number; bottom: number };
export type RankSweep = { day: 'from' | 'to'; under: HTMLElement; size: { width: number; height: number }; boxes: SweepBox[] };
const px = (value: number) => `${value.toFixed(1)}px`;
// the box (clip-path keyframes): its inside, and all but its inside (one ring of points, even-odd, the box a hole in it)
function sweepClips(sweep: RankSweep): { inside: Keyframe[]; outside: Keyframe[] } {
  const { width, height } = sweep.size;
  const inside: Keyframe[] = [];
  const outside: Keyframe[] = [];
  for (const box of sweep.boxes) {
    const l = Math.max(0, Math.min(width, box.left));
    const t = Math.max(0, Math.min(height, box.top));
    const r = Math.max(l, Math.min(width, box.right));
    const b = Math.max(t, Math.min(height, box.bottom));
    inside.push({ offset: box.offset, clipPath: `inset(${px(t)} ${px(width - r)} ${px(height - b)} ${px(l)})` });
    outside.push({
      offset: box.offset,
      clipPath: `polygon(evenodd, 0px 0px, ${px(width)} 0px, ${px(width)} ${px(height)}, 0px ${px(height)}, 0px 0px, ${px(l)} ${px(t)}, ${px(r)} ${px(t)}, ${px(r)} ${px(b)}, ${px(l)} ${px(b)}, ${px(l)} ${px(t)})`,
    });
  }
  return { inside, outside };
}
/* The number riding its tile's corner near the tile (a wide window's Day): the tile there is under the grid's zoom, its
   corner moving and growing with it, and a straight line to where the corner rests left the number hanging off the
   tile's edge, half ink and half white, all through the settle. Near the tile it goes where the corner is now: going
   out it reaches the corner by RIDE_AT of the move and rides it in; coming in it leaves the corner from RIDE_AT's
   mirror. `box`: the tile at rest; `zoomed`: the tile where the grid's zoom puts it at the Day (a move's camera eases
   between the two on the carry curve) */
export type RankRide = { tile: 'from' | 'to'; box: Rect; zoomed: Rect };
const RIDE_AT = 0.8;
const RIDE_SAMPLES = 24;
// (measured and copied as the move is laid out, before any of its carries moves what they stand in; flown on its clock)
/* NEXT MOTION (nextMotion.ts): the number as ONE piece. Of its two ends the bigger is drawn (the Day's), and scaled down
   to the other's on a straight line, on the picture's own curve: no second copy fading in, no corner ridden, nothing
   ever blown up past its drawing. Its colour is the Day's all the way; where the tile's differs (a light wide Day: ink
   on the page, white on the picture) a white drawing of it lies over it and the two trade in one blink as it crosses
   the picture's edge (`boxes`: the picture's box through the move, as the sweep samples it) */
export type RankSingle = { tile: 'from' | 'to'; boxes?: SweepBox[] };
type Ends = { from: RankEnd; to: RankEnd; a: Mark; b: Mark; k: number; dx: number; dy: number; one: HTMLElement; two: HTMLElement; hidden: HTMLElement[] };
type Mark = { x: number; y: number; size: number };
const BLINK = 0.05;
/* The weight of the number: the tile draws it heavier than the Day (its face's heaviest cut and a hairline stroke, and
   looser), so the Day's drawing landing in the tile was swapped for the tile's a frame after it settled: the figures
   thickened once it stood still. The tile's own drawing now flies with it, matched at the first figure's baseline, and
   the two trade while the number is near the tile's size (the last stretch home, the first stretch out), the heavier
   laid over the lighter: the weight changes in the move, never after it */
const WEIGHT_IN: [number, number] = [0.58, 0.9];
const WEIGHT_OUT: [number, number] = [0.06, 0.38];
function singleFlight(layerBox: Rect, ends: Ends, single: RankSingle): (flight: Flight, duration: number) => void {
  const { from, to, a, b, k, dx, dy, one, two, hidden } = ends;
  const tileFrom = single.tile === 'from';
  const [dayTwin, tileTwin] = tileFrom ? [two, one] : [one, two];
  dayTwin.style.zIndex = '9';
  tileTwin.style.zIndex = '11';
  const tileEnd = tileFrom ? from : to;
  const tileStyle = getComputedStyle(tileEnd.el);
  /* A light wide Day (the tile's white, the Day's ink): the two drawings trade once, as the number crosses the picture's
     edge, the weight and the colour together. Before, a white copy of the Day's drawing stood between them: the weight
     traded white to white early on, then the colour in a blink at the edge, three drawings over each other in the first
     part of the move (read as a double print, Nov 29) */
  let cross: number | null = null;
  if (single.boxes?.length && tileStyle.color !== dayTwin.style.color) {
    // where the number first stands on the other side of the picture's edge than it set off
    const inside = (o: number, box: SweepBox) => {
      const e = carryCurve(o);
      const x = a.x + (b.x - a.x) * e - layerBox.left;
      const y = a.y + (b.y - a.y) * e - layerBox.top;
      return x > box.left && x < box.right && y > box.top - 4 && y < box.bottom + 4;
    };
    const first = inside(0, single.boxes[0]);
    cross = single.boxes.find((box) => inside(box.offset, box) !== first)?.offset ?? null;
  }
  return (flight, duration) => {
    hidden.forEach((el) => (el.style.visibility = 'hidden'));
    const still = 'translate3d(0px, 0px, 0px) scale(1)';
    // (both drawings on one path: from where the first stood, as itself, to where the second stands)
    const there = `translate3d(${dx.toFixed(2)}px, ${dy.toFixed(2)}px, 0px) scale(${k.toFixed(4)})`;
    const back = `translate3d(${(-dx).toFixed(2)}px, ${(-dy).toFixed(2)}px, 0px) scale(${(1 / k).toFixed(4)})`;
    const timing: KeyframeAnimationOptions = { duration, easing: CARRY_EASE_CSS, fill: 'both' };
    const linear: KeyframeAnimationOptions = { duration, easing: 'linear', fill: 'both' };
    const clamp01 = (value: number) => Math.min(1, Math.max(0, value));
    const ramp = (o: number, lo: number, hi: number) => (hi <= lo ? (o >= hi ? 1 : 0) : clamp01((o - lo) / (hi - lo)));
    // the weight's trade: the tile's drawing laid over the Day's near the tile (gone from it going out, whole coming in);
    // where the colours differ, in one blink as it crosses the picture's edge
    const [w0, w1] = cross != null ? [clamp01(cross - BLINK), clamp01(cross + BLINK)] : tileFrom ? WEIGHT_OUT : WEIGHT_IN;
    const tileOp = (o: number) => (tileFrom ? 1 - ramp(o, w0, w1) : ramp(o, w0, w1));
    // the Day's drawings: whole wherever the tile's isn't wholly over them (hidden under it at the tile end)
    const shownOp = (o: number) => (tileFrom ? ramp(o, w0 - 0.01, w0) : 1 - ramp(o, w1, w1 + 0.02));
    const marks = Array.from(new Set([0, 1, w0, w1, clamp01(w0 - 0.01), clamp01(w1 + 0.02)].map((o) => Math.round(o * 1e4) / 1e4))).sort((x, y) => x - y);
    const opacityOf = (value: (o: number) => number): Keyframe[] => marks.map((offset) => ({ offset, opacity: Number(value(offset).toFixed(4)) }));
    run(flight, tileTwin, tileTo(tileFrom, there, back, still), timing);
    run(flight, tileTwin, opacityOf(tileOp), linear);
    run(flight, dayTwin, opacityOf(shownOp), linear);
    run(flight, dayTwin, tileTo(!tileFrom, there, back, still), timing);
    let landed = false;
    const land = () => {
      if (landed) return;
      landed = true;
      dayTwin.remove();
      tileTwin.remove();
      hidden.forEach((el) => (el.style.visibility = ''));
    };
    const flying = flight.animations[flight.animations.length - 1];
    void flying.finished.then(land, land);
    flight.cleanups.push(land);
  };
}
// a drawing's path: the one standing at the move's start goes from still to there; the one at its end comes from back
function tileTo(atStart: boolean, there: string, back: string, still: string): Keyframe[] {
  return atStart ? [{ transform: still }, { transform: there }] : [{ transform: back }, { transform: still }];
}

export function rankFlight(layer: HTMLElement, from: RankEnd, to: RankEnd, options: { sweep?: RankSweep; ride?: RankRide; single?: RankSingle } = {}): (flight: Flight, duration: number) => void {
  const { sweep, ride } = options;
  const layerBox = rectOf(layer);
  const a = markOf(from.value, from.shift);
  const b = markOf(to.value, to.shift);
  const fromBox = rectOf(from.el);
  const toBox = rectOf(to.el);
  const k = b.size / Math.max(a.size, 0.01);
  const dx = b.x - a.x;
  const dy = b.y - a.y;
  const one = rankTwin(from, layer, layerBox);
  const two = rankTwin(to, layer, layerBox);
  one.style.transformOrigin = `${(a.x - fromBox.left - from.shift.x).toFixed(2)}px ${(a.y - fromBox.top - from.shift.y).toFixed(2)}px`;
  two.style.transformOrigin = `${(b.x - toBox.left).toFixed(2)}px ${(b.y - toBox.top).toFixed(2)}px`;
  // (what each real one hides meanwhile: its figures and its %, never a card's "Top", which stays with its words)
  const parts = (end: RankEnd) => (end.value === end.el ? [end.el] : Array.from(end.el.children).filter((child): child is HTMLElement => child instanceof HTMLElement && (child === end.value || child.previousElementSibling !== null)));
  const hidden = [...parts(from), ...parts(to)];
  if (options.single) return singleFlight(layerBox, { from, to, a, b, k, dx, dy, one, two, hidden }, options.single);
  // (the sweep's two copies: the Day's under the pictures, the tile's in a box cut to the picture)
  let cut: HTMLElement | null = null;
  let rest: HTMLElement | null = null;
  if (sweep) {
    const [day, tile] = sweep.day === 'from' ? [one, two] : [two, one];
    day.style.zIndex = '';
    rest = document.createElement('div');
    rest.setAttribute('aria-hidden', 'true');
    rest.style.cssText = 'position:absolute;inset:0;pointer-events:none';
    layer.insertBefore(rest, sweep.under);
    rest.appendChild(day);
    cut = document.createElement('div');
    cut.setAttribute('aria-hidden', 'true');
    cut.style.cssText = 'position:absolute;inset:0;z-index:8;pointer-events:none';
    layer.appendChild(cut);
    cut.appendChild(tile);
  }
  return (flight, duration) => {
    hidden.forEach((el) => (el.style.visibility = 'hidden'));
    const still = 'translate3d(0px, 0px, 0px) scale(1)';
    const timing: KeyframeAnimationOptions = { duration, easing: CARRY_EASE_CSS, fill: 'both' };
    if (sweep && cut && rest) {
      const clips = sweepClips(sweep);
      run(flight, cut, clips.inside, { duration, easing: 'linear', fill: 'both' });
      run(flight, rest, clips.outside, { duration, easing: 'linear', fill: 'both' });
    }
    if (ride) {
      // (where the number is at each step: between the Day's mark and the tile's mark as the zoom has it then)
      const [tileMark, dayMark] = ride.tile === 'from' ? [a, b] : [b, a];
      const grow = ride.zoomed.width / Math.max(ride.box.width, 0.01);
      const oneFrames: Keyframe[] = [];
      const twoFrames: Keyframe[] = [];
      for (let step = 0; step <= RIDE_SAMPLES; step += 1) {
        const offset = step / RIDE_SAMPLES;
        const e = carryCurve(offset);
        // (how far the zoom has the tile from its rest, and how far the number is from the tile toward the Day)
        const p = ride.tile === 'from' ? e : 1 - e;
        const u = ride.tile === 'from' ? Math.max(0, (e - (1 - RIDE_AT)) / RIDE_AT) ** 2 : 1 - (1 - Math.min(1, e / RIDE_AT)) ** 2;
        const toDay = ride.tile === 'from' ? u : 1 - u;
        const tileX = ride.box.left + (tileMark.x - ride.box.left) * (1 + (grow - 1) * p) + (ride.zoomed.left - ride.box.left) * p;
        const tileY = ride.box.top + (tileMark.y - ride.box.top) * (1 + (grow - 1) * p) + (ride.zoomed.top - ride.box.top) * p;
        const tileSize = tileMark.size * (1 + (grow - 1) * p);
        const x = tileX + (dayMark.x - tileX) * toDay;
        const y = tileY + (dayMark.y - tileY) * toDay;
        const size = tileSize + (dayMark.size - tileSize) * toDay;
        const at = (mark: { x: number; y: number; size: number }) => `translate3d(${(x - mark.x).toFixed(2)}px, ${(y - mark.y).toFixed(2)}px, 0px) scale(${(size / Math.max(mark.size, 0.01)).toFixed(4)})`;
        oneFrames.push({ offset, transform: at(a), opacity: 1 });
        twoFrames.push({ offset, transform: at(b), opacity: 1 });
      }
      run(flight, one, oneFrames, { duration, easing: 'linear', fill: 'both' });
      run(flight, two, twoFrames, { duration, easing: 'linear', fill: 'both' });
    } else if (sweep) {
      run(flight, one, [{ transform: still, opacity: 1 }, { transform: `translate3d(${dx.toFixed(2)}px, ${dy.toFixed(2)}px, 0px) scale(${k.toFixed(4)})`, opacity: 1 }], timing);
      run(flight, two, [{ transform: `translate3d(${(-dx).toFixed(2)}px, ${(-dy).toFixed(2)}px, 0px) scale(${(1 / k).toFixed(4)})`, opacity: 1 }, { transform: still, opacity: 1 }], timing);
    } else run(flight, one, [
      { offset: 0, transform: still, opacity: 1 },
      { offset: RANK_HAND[0], opacity: 1 },
      { offset: RANK_HAND[1], opacity: 0 },
      { offset: 1, transform: `translate3d(${dx.toFixed(2)}px, ${dy.toFixed(2)}px, 0px) scale(${k.toFixed(4)})`, opacity: 0 },
    ], timing);
    if (!sweep && !ride) run(flight, two, [
      { offset: 0, transform: `translate3d(${(-dx).toFixed(2)}px, ${(-dy).toFixed(2)}px, 0px) scale(${(1 / k).toFixed(4)})`, opacity: 0 },
      { offset: RANK_HAND[0], opacity: 0 },
      { offset: RANK_HAND[1], opacity: 1 },
      { offset: 1, transform: still, opacity: 1 },
    ], timing);
    // (the real ones back the moment it lands, not when the flight is let go: that can be a while on)
    let back = false;
    const land = () => {
      if (back) return;
      back = true;
      one.remove();
      two.remove();
      cut?.remove();
      rest?.remove();
      hidden.forEach((el) => (el.style.visibility = ''));
    };
    const flying = flight.animations[flight.animations.length - 1];
    void flying.finished.then(land, land);
    flight.cleanups.push(land);
  };
}
// a post's number in one of its layers, and the figures in it (a card's after its "Top")
export function rankIn(cell: HTMLElement, name: string, shift = { x: 0, y: 0 }): RankEnd | null {
  const el = cell.querySelector<HTMLElement>(`:scope > [data-layer="${name}"] [data-rank]`);
  if (!el) return null;
  return { el, value: el.querySelector<HTMLElement>('.st-roll') ?? el, shift };
}

