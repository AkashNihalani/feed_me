'use client';

/* ─────────────────────────────────────────────────────────────
   POST CELL — one post on the Feed, the same element in every
   view (WEEK, MONTH and the Day view), so a move between views
   carries the post itself, its picture drawn once.

   It is a box at its place (FeedStream lays it out; nothing here
   moves it) holding layers the moves can take hold of:
     frame   — the picture's box: a grid's whole tile, a card's
               4:5 across its top, a row's 4:5 at its left. Under
               the picture it is the media's dark ground in both
               themes (never the page's light surface), and in the
               Day view the picture's wash, which a landscape
               picture shows whole over;
     bg      — a card's ground under its frame: the picture's own
               colour, taken deep (PostMedia, Tone), which the
               picture melts into;
     chrome  — what reads it: a tile's number (inside its frame,
               so it scales with it from one grid to the other),
               a card's reading (who, its lead, the rest of it on
               a tap), a row's reading beside it.
   During a move out of a view, that view's chrome is drawn as it
   was, at its old size (the *-out layers), for the move to hold
   where it stood while it goes; the new view's chrome comes in on
   the move's own clock, whole as the picture lands (FeedStream:
   bringChrome).

   The wide Day view's row on the focus line has the spotlight
   (spot): its reading comes in a piece at a time and its picture
   is lit; the rest of the column is dimmed, its reading away.

   A card (a phone's or a tablet's Day view) reads on itself: one
   tap anywhere on it lifts its foot into the whole reading (the
   rest coming up from under it, the picture's top left clear),
   the next tap puts it back, from wherever it is mid-way. A reel
   with a preview clip, and a carousel on a video slide, has a ▶
   that clears the picture of its melt while the clip plays, and a
   carousel clears it as its slides are swiped, until a tap or its
   first slide again (the reading stays under the picture; where it
   stands over it, on a short screen, it goes too). A phone's cards
   also stack as they scroll, each over the one before (depth:
   stream.css, st-yield).
   ───────────────────────────────────────────────────────────── */

import { memo, useCallback, useEffect, useLayoutEffect, useRef, useState, type CSSProperties, type MouseEvent as ReactMouseEvent, type RefObject, type TouchEvent as ReactTouchEvent } from 'react';
import { ArrowUpRight, ChevronUp, Pause, Play } from 'lucide-react';
import FeederStoryAvatar from '@/components/feed/FeederStoryAvatar';
import CheckpointStrip, { LineSwap } from '@/components/feed/stream/CheckpointStrip';
import CheckpointTrail from '@/components/feed/stream/CheckpointTrail';
import { gainOf, moveOf, readAt, readLine, type PostRead } from '@/components/feed/stream/checkpointPick';
import { Bleed, Blur, PostPicture, Tone, Wash, useMediaRatio, type Fall } from '@/components/feed/stream/PostMedia';
import RollText from '@/components/feed/stream/RollText';
import PostReading, { formatRate, postedLabel } from '@/components/feed/stream/PostReading';
import { pageGliding, press } from '@/components/feed/stream/press';
import {
  formatCount,
  formatMultiple,
  formatTopPercent,
  groupParts,
  isWinner,
  istDay,
  relativeTime,
  shiftDay,
  type FeedMode,
  type StreamCheckpoint,
  type StreamFeeder,
  type StreamMediaType,
  type StreamPost,
  withinDay,
} from '@/lib/feedStream/contract';
import { POST_ASPECT, READING_GAP } from '@/lib/feedStream/layout';
import { CARRY_EASE_CSS, reducedMotion } from '@/lib/feedStream/motion';
import { nextMotion } from '@/lib/feedStream/nextMotion';
import { ms } from '@/lib/tempo';
import { holdsFlights } from '@/lib/webkitMotion';
import { playHaptic } from '@/lib/haptics';
import { wentUpAt } from '@/lib/postMoment';
import { cn } from '@/lib/utils';
import '@/components/feed/stream/stream.css';

const useIsoLayoutEffect = typeof window !== 'undefined' ? useLayoutEffect : useEffect;

// type over a picture: the scrim does the work, a soft shadow keeps it crisp on the brightest spots
const ON_PICTURE = '[text-shadow:0_1px_2px_rgb(0_0_0/0.35)]';
// something new (the last 24 hours) on a card: its words in a red pill (red is never a pick)
const FRESH_PILL = 'rounded-full bg-[var(--fm-accent)] px-2 py-[3px] text-[11px] font-bold leading-none text-white [text-shadow:none]';

/* ── the box a post has in a view ─────────────────────────── */

// (clear: a phone's card, how far its reading is lifted to clear the dock)
export type CellShape = { w: number; h: number; cols: number; rows: number; mediaWidth: number; wide: boolean; clear?: number; lift?: number; rise?: number };

// the picture's frame inside the cell, and its corners
function frameOf(mode: FeedMode, shape: CellShape): { width: number; height: number; radius: string } {
  if (mode !== 'today') return { width: shape.w, height: shape.h, radius: '6px' };
  if (shape.wide) return { width: shape.mediaWidth, height: shape.h, radius: '28px' };
  const height = Math.min(shape.h, Math.round(shape.w / POST_ASPECT));
  return { width: shape.w, height, radius: height >= shape.h - 0.5 ? '28px' : '28px 28px 0 0' };
}

/* ── a tile's chrome (WEEK, MONTH): minimal but bold ──────────
   1×1 — the number alone · 1×2 — a TOP kicker over it · 2×2 — TOP · D3 over it, and in a mixed scope a tiny face
   and @handle top-left. The number is sized by the tile's width, white on the picture; a winner wears a white ring. A reel has a small ▶. */

type Shape = 'one' | 'tall' | 'big';
const NUMBER: Record<Shape, { share: number; min: number; max: number }> = {
  one: { share: 0.2, min: 20, max: 60 },
  tall: { share: 0.22, min: 24, max: 64 },
  big: { share: 0.2, min: 44, max: 104 },
};
const SIGN_SHARE = 0.64;
const INSET: Record<Shape, number> = { one: 8, tall: 9, big: 12 };
const SCRIM: Record<Shape, string> = { one: 'h-[68%]', tall: 'h-[44%]', big: 'h-[52%]' };
/* The floating Day's wall (html[data-fm-tags], dayStage.css): the number on a tag of the dock's glass at the tile's corner
   instead of on its picture, this size (px of its figures). Both sizes always laid, the stylesheet picks (the flag is the
   browser's alone: nothing a render decides) */
const TAG: Record<Shape, { share: number; min: number; max: number }> = {
  one: { share: 0.13, min: 14, max: 22 },
  tall: { share: 0.14, min: 15, max: 24 },
  big: { share: 0.12, min: 22, max: 34 },
};

function GridChips({ post, cols, rows, width, feeder }: { post: StreamPost; cols: number; rows: number; width: number; feeder: StreamFeeder | null }) {
  const shape: Shape = cols >= 2 && rows >= 2 ? 'big' : rows >= 2 ? 'tall' : 'one';
  const top = post.topPercent;
  const measured = top != null && Number.isFinite(top);
  const rule = NUMBER[shape];
  const size = Math.round(Math.min(rule.max, Math.max(rule.min, width * rule.share)));
  const tag = TAG[shape];
  const tagSize = Math.round(Math.min(tag.max, Math.max(tag.min, width * tag.share)));
  const inset = INSET[shape];
  const kicker = shape === 'big' ? (post.latestCheckpoint ? `Top · ${post.latestCheckpoint}` : 'Top') : shape === 'tall' ? 'Top' : null;
  const showFace = shape === 'big' && feeder != null;
  const reel = post.mediaType === 'reel';
  const value = measured ? formatTopPercent(top).slice(0, -1) : '';
  return (
    <>
      {showFace ? (
        <>
          <span data-st-fade="" aria-hidden="true" className="st-scrim-top pointer-events-none absolute inset-x-0 top-0 h-[34%]" />
          <span data-st="" className={cn('st-tag-who absolute flex items-center gap-1.5', ON_PICTURE)} style={{ top: inset, left: inset, maxWidth: `calc(100% - ${inset * 2 + (reel ? 18 : 0)}px)` }}>
            <span className="relative h-[18px] w-[18px] shrink-0 overflow-hidden rounded-full shadow-[0_0_0_1px_rgba(255,255,255,0.24)]">
              <FeederStoryAvatar feeder={feeder} className="text-[8px]" />
            </span>
            <span className="truncate text-[10px] font-bold leading-none text-white">@{feeder.handle}</span>
          </span>
        </>
      ) : null}
      {reel ? (
        // a white ▶ with a faint dark edge painted under it (no plate, no filter)
        <svg data-st="" aria-hidden="true" viewBox="0 0 12 12" width={12} height={12} className="pointer-events-none absolute" style={{ top: inset, right: inset }}>
          <path d="M3.4 2.1 10 6l-6.6 3.9Z" fill="#fff" stroke="rgba(0, 0, 0, 0.32)" strokeWidth={2} strokeLinejoin="round" paintOrder="stroke" />
        </svg>
      ) : null}
      {measured ? (
        <>
          <span data-st-fade="" aria-hidden="true" className={cn('st-scrim-soft pointer-events-none absolute inset-x-0 bottom-0', SCRIM[shape])} />
          <span data-st="" className={cn('st-tag-wrap pointer-events-none absolute flex flex-col items-start', ON_PICTURE)} style={{ left: inset, bottom: inset - 1 }}>
            {kicker ? <span className="st-tag-kicker mb-1.5 text-[10px] font-black uppercase leading-none tracking-[0.14em] text-white/75">{kicker}</span> : null}
            {/* past the face's heaviest cut (700): a hairline stroke in its own colour, painted under the fill */}
            <span
              data-rank=""
              className={cn(
                'st-tag flex items-baseline font-black leading-[0.82] tracking-[-0.03em] tabular-nums [-webkit-text-stroke:0.045em_currentColor] [paint-order:stroke_fill]',
                // white on every picture (an accent number over a bright photo reads ~2:1); a winner is marked by its ring
                'text-white',
              )}
              style={{ fontSize: size, '--st-tag-size': `${tagSize}px` } as CSSProperties}
            >
              {value}
              <span className="st-tag-sign ml-[0.04em] tracking-[-0.02em]" style={{ fontSize: Math.round(size * SIGN_SHARE) }}>%</span>
            </span>
          </span>
        </>
      ) : null}
    </>
  );
}

/* ── a card's chrome: its reading, under its picture ── */

const TRAIL_MIN = 380;
// the reading's foot stands this far over the dock, and is cut off this far under its foot: just where the rest of it,
// waiting under there, begins (stream.css .st-read-more's margin: its reads' glow showed as a line in any more)
const FOOT_PAD = 8;
const POCKET_PAD = 2;
/* under its foot, the reading melts into the ground over this much (stream.css .st-read-pocket's mask): the rest sinks
   into it closing and rises out of it opening, whole, never cut at a line (its white was seen chopped there, a flash
   over the dock) and never dimmed on a clock of its own (its pieces were seen ghosting over each other). It ends short
   of the dock's circle */
const READ_FOG = 36;
// ...and shut, the rest waits this far under its place (stream.css .st-read-more): past the melt before the glide slows,
// so none of it is seen creeping through it at the end
const READ_SINK = READ_FOG * 2;
// the room under the picture (over the dock) a reading needs to stand clear of it, and to carry a line of the caption too
const FOOT_ROOM = 84;
const FOOT_ROOMY = 168;
// a card's reading, shut, is a box this tall (who, and the number's line), its pieces from its top: the same box whatever
// a post has in it, so nothing stands higher on one card than on the next. Just as tall as a number's card fills it, and
// its foot on the dock's circle (layout: footClear), so no dark stands empty between the two (before: ~26pt under the
// number, and the foot cleared for the smaller viewport, ~40pt more over the circle)
const FOOT_WHO = 40;
const NUMBER_LINE = 0.78;
// the card's lead, as tall as it is let be (it stands beside its strip, so fewer for three figures: numberSize)
const NUMBER_WANTED = 88;
const FOOT_BOX = FOOT_WHO + 12 + Math.round(NUMBER_WANTED * NUMBER_LINE);
const FOOT_BOX_ROOMY = FOOT_WHO + 16 + Math.round(NUMBER_WANTED * NUMBER_LINE);
/* A phone card's picture runs on to 5:8 of its width from the screen's top (FRAME_SHARE: 643pt on a 402pt phone), the
   4:5 kept where it was, near the middle of it: as much of the post as there is down to there (a reel's 9:16 shows ~90%
   of itself, before ~79%; a 3:4 shows whole), and the rest of the card its own colours. A photo has no more of itself
   below (nothing is made up) */
const FRAME_SHARE = 8 / 5;
// the picture melts into the card going to a grid over this share of its height, at its foot (a card's own fall, as it
// rested, once it is known)
const MELT_SHARE = 0.3;
/* A phone card's ground (PostMedia groundAt): its fall begins this far over the reading's first line and is as deep as
   it goes this far under it. Where the picture ends before that, it dissolves into its bleed over its last BLEED_FEATHER */
const GROUND_ABOVE = 150;
const GROUND_UNDER = 40;
const BLEED_FEATHER = 44;
// the open reading's ground comes up out of the picture over this much, and starts this far above its first line
const SHADE_MELT = 190;
const SHADE_LEAD = 170;
// a stacked card's ground runs on this far past its foot
export const DECK_TAIL = 48;
// the shade for the clock over a picture under the status bar goes on this far past the bar
export const STATUS_SHADE_PAST = 28;
// a reel's picture (9:16), guessed until its own is known (anything else: 4:5)
const REEL_RATIO = 16 / 9;
/* A phone's Day card as a cover (nextMotion): the picture all of itself, from the screen's top on down as far as it
   goes (no 5:8 stop), and the reading one band on it, at its foot: the number and its strip alone, part of the picture
   (never a panel of its own under it). Under the band the picture darkens a little (a plain gradient: no blurred
   copies, nothing drawn per frame), and where a photo ends above the screen's foot it melts into its own colours
   (Bleed). A tap opens the rest (who, the reads, the counts, the caption) from the dock up. The band is the number's row */
const COVER_BOX = Math.round(NUMBER_WANTED * NUMBER_LINE);
// the picture darkens this much under the band (white type over any picture), coming in over SCRIM_ABOVE over it
const COVER_DIM = 0.42;
const SCRIM_ABOVE = 96;
const SCRIM_UNDER = 6;
/* The band is locked low, the same on every post (desktop's number never moves either): this much nearer the screen's
   foot than a card's reading stood over the dock (the dock stands down for a cover). A picture shorter than COVER_TALL
   (square, wide) stands centred over it; a taller one runs from the screen's top. What the picture doesn't fill is its
   own blur (PostMedia Blur), dimmed a little; the picture melts into it at its foot over COVER_MELT */
const DOCKLESS_DROP = 58;
const COVER_TALL = 1.2;
const COVER_GAP = 18;
const COVER_MELT = 72;
const COVER_BLUR_DIM = 0.24;
const COVER_MELT_MASK = `linear-gradient(to bottom, transparent calc(100% - ${COVER_MELT}px), rgb(0 0 0 / 0.5) calc(100% - ${COVER_MELT / 2}px), #000 100%)`;
// (a standing cover melts into its blur at its head the same way, never an edge over the blur: both ends in one mask)
const COVER_ENDS_MASK = `linear-gradient(to bottom, #000 0px, rgb(0 0 0 / 0.5) ${COVER_MELT / 2}px, transparent ${COVER_MELT}px, transparent calc(100% - ${COVER_MELT}px), rgb(0 0 0 / 0.5) calc(100% - ${COVER_MELT / 2}px), #000 100%)`;
// the dim under the band: up from its first line this far, as dark as COVER_DIM
// a fall from nothing at `from` px to `alpha` black by `to` px, smooth at both ends (no line where it starts)
function scrimFall(from: number, to: number, alpha: number): string {
  const stops = Array.from({ length: 9 }, (_, step) => {
    const t = step / 8;
    return `rgb(0 0 0 / ${(alpha * t * t * (3 - 2 * t)).toFixed(3)}) ${(from + (to - from) * t).toFixed(1)}px`;
  });
  return `linear-gradient(to bottom, ${stops.join(', ')})`;
}

function standoutText(post: StreamPost, today: string) {
  if (post.day === today || post.resultDay === today) return "Today's standout";
  const yesterday = shiftDay(today, -1);
  if (post.day === yesterday || post.resultDay === yesterday) return "Yesterday's standout";
  return 'Standout';
}

// a row's standout mark
function Marks({ post }: { post: StreamPost }) {
  return (
    <span className="st-card-marks pointer-events-none absolute left-4 top-4 z-[4] flex flex-col gap-2">
      <span data-st="" className="inline-flex w-fit items-center gap-1.5 rounded-[6px] bg-black/55 px-2 py-[5px] text-[10px] font-black uppercase leading-none tracking-[0.14em] text-white" style={{ '--i': 1 } as CSSProperties}>
        <span aria-hidden="true" className="h-1.5 w-1.5 shrink-0 rounded-full bg-[var(--fm-accent)]" />
        {standoutText(post, istDay())}
      </span>
    </span>
  );
}

/* A phone card's foot, the same on every card of a screen whatever its picture's shape (worked out from the card alone,
   as a 4:5 window drawn `lift` up): whether its reading has room under the picture (over: it stands on it; roomy: a line
   of what it says too), the box it stands in, where its first line is, and where its ground falls (the card's own px,
   from its top). Its chrome is drawn `rise` up, and stands `clear` over the card's foot */
type DeckFoot = { over: boolean; roomy: boolean; box: number; top: number; fall: number; deep: number };
function deckFootOf(width: number, height: number, clear: number, lift: number, rise: number, cover = false): DeckFoot {
  const picture = Math.min(height, Math.round(width / POST_ASPECT)) - lift;
  const bottom = height - rise - clear - FOOT_PAD;
  // (a cover's band stands over its picture, always)
  if (cover) {
    const top = bottom - COVER_BOX;
    return { over: true, roomy: false, box: COVER_BOX, top, fall: top - SCRIM_ABOVE, deep: top + SCRIM_UNDER };
  }
  const room = bottom - picture;
  const roomy = room >= FOOT_ROOMY;
  const box = roomy ? FOOT_BOX_ROOMY : FOOT_BOX;
  const top = bottom - box;
  return { over: room < FOOT_ROOM, roomy, box, top, fall: top - GROUND_ABOVE, deep: top + GROUND_UNDER };
}
// the share of a card's ground's fall at y (the card's own px)
const fallAt = (foot: DeckFoot, y: number) => (y - foot.fall) / Math.max(1, foot.deep - foot.fall);

/* The card's lead: where the post ranks, as one line of type, rolling to another of its reads as it is picked. Its size
   leaves the strip its room at the row's end, the same for every read of a post (its longest) */
const STRIP_ROOM = 170;
function numberSize(post: StreamPost, width: number, wanted: number) {
  const digits = Math.max(1, ...post.results.map((result) => (result.topPercent == null ? 0 : formatTopPercent(result.topPercent).length - 1)));
  const ems = digits >= 3 ? 2.9 : digits === 2 ? 2.3 : 1.75;
  return Math.round(Math.min(wanted, (Math.min(width, 460) - 32 - STRIP_ROOM) / ems));
}

// "Top" and the % beside the figures, as a share of them
const TOP_SHARE = 0.38;
function CardNumber({ topPercent, at, size }: { topPercent: number | null; at: number; size: number }) {
  const value = topPercent != null && Number.isFinite(topPercent) ? formatTopPercent(topPercent).slice(0, -1) : '—';
  return (
    <span aria-live="polite" data-rank="" className={cn('flex items-baseline whitespace-nowrap font-black leading-none text-white', ON_PICTURE)}>
      <span className="mr-[0.16em] tracking-[-0.03em] text-white/70" style={{ fontSize: Math.round(size * TOP_SHARE) }}>Top</span>
      <RollText
        value={value}
        at={at}
        className="-mb-[0.12em] -mt-[0.1em] leading-none tracking-[-0.05em] tabular-nums"
        style={{ fontSize: size }}
        after={<span className="ml-[0.04em]" style={{ fontSize: Math.round(size * 0.44) }}>%</span>}
      />
    </span>
  );
}

/* A post with no number yet: the number's row keeps its place with what is under way, "Measuring" behind a live dot,
   and when its first read lands, the strip's D1 filling as the day to it goes. Before, its caption stood there as its
   lead and "Measuring" in its line: every new post's card looked different, and none said what was coming. A tap on it
   nudges it (nothing to open yet: PostCell nudge) */
const FIRST_READ_MS = 24 * 60 * 60 * 1000;
function waitOf(postedAt: string, now: number): { line: string; progress: number } {
  const posted = Date.parse(postedAt);
  const left = posted + FIRST_READ_MS - now;
  const progress = Number.isFinite(posted) ? Math.min(1, Math.max(0.04, (now - posted) / FIRST_READ_MS)) : 0.04;
  if (!Number.isFinite(left) || left <= 0) return { line: 'First read due soon', progress };
  if (left < 60 * 60 * 1000) return { line: `First read in ${Math.max(1, Math.ceil(left / 60_000))}m`, progress };
  return { line: `First read in ${Math.ceil(left / 3_600_000)}h`, progress };
}
// the time now, a minute at a time
function useMinute(on: boolean): number {
  const [now, setNow] = useState(() => Date.now());
  useEffect(() => {
    if (!on) return;
    const id = window.setInterval(() => setNow(Date.now()), 60_000);
    return () => window.clearInterval(id);
  }, [on]);
  return now;
}
function CardWait({ wait }: { wait: ReturnType<typeof waitOf> }) {
  return (
    <span className={cn('flex min-w-0 items-center gap-3 text-white', ON_PICTURE)}>
      <span aria-hidden="true" className="st-wait-dot relative block h-2.5 w-2.5 shrink-0 rounded-full bg-white" />
      <span className="flex min-w-0 flex-col gap-1.5">
        <span className="text-[26px] font-bold leading-none tracking-[-0.02em]">Measuring</span>
        <span className="truncate text-[14px] font-medium leading-none text-white/65">{wait.line}</span>
      </span>
    </span>
  );
}

/* How its rank moved since the read before, and when this one landed: at the row's end in the open reading, where the
   strip is on the closed card */
function CardMove({ read }: { read: PostRead }) {
  const move = moveOf(read);
  if (!move) return null;
  return (
    <span className={cn('flex flex-col items-end text-right', ON_PICTURE)}>
      <LineSwap id={`${read.checkpoint}:${move.way}:${move.text}`} className="justify-items-end text-[15px] font-bold leading-tight text-white">
        {move.way === 'up' || move.way === 'down' ? <span className={cn('mr-1 align-[1px] text-[10px]', move.way === 'up' ? 'text-[var(--fm-accent-bright)]' : 'text-white/55')}>{move.way === 'up' ? '▲' : '▼'}</span> : null}
        {move.text}
      </LineSwap>
      <LineSwap id={`${read.checkpoint}:${read.day ?? ''}`} className="mt-0.5 justify-items-end text-[12px] font-medium leading-tight text-white/60">
        {[read.checkpoint, read.day].filter(Boolean).join(' · ')}
      </LineSwap>
    </span>
  );
}

// the reading's pieces a live card moves itself (PostCell, setRead)
type ReadParts = {
  read: RefObject<HTMLSpanElement | null>;
  // a post still being measured: its wait, which a tap nudges (nothing to open yet)
  wait?: RefObject<HTMLSpanElement | null>;
  inner: RefObject<HTMLSpanElement | null>;
  more: RefObject<HTMLSpanElement | null>;
  shade: RefObject<HTMLSpanElement | null>;
  toggle: RefObject<HTMLButtonElement | null>;
  ring: RefObject<SVGCircleElement | null>;
  strip: RefObject<HTMLSpanElement | null>;
};

const NO_PICK = () => {};

// the play button's ring (r 20.5): its length, run round as the clip plays
const RING = 2 * Math.PI * 20.5;

/* A card's chrome: its reading between the picture and the dock (over the picture's foot on a screen too short for
   that). Who (unless the whole feed is one feeder's: solo), what and when; then one lead, where the post ranks, or, not
   measured yet, when its first read lands (CardWait; a tap nudges it). The lead is of the read picked (pick, its latest by default), on the strip beside it. Live
   (the card on the page, not the copy a move out of the Day view lets go): the rest of its reading waits under its foot
   for a tap, a ▶ sits on a reel that has a clip, and the reading clears its foot of the dock (clear). It stands in one
   box of the card's (foot: deckFootOf), the same on every card, and is cut off at its foot: what rises out of it as it
   opens rises from there, and sinks back under it, never down over the dock */
function CardChrome({ post, feeder, solo = false, width, height, standout, date, live = false, clear = 0, openClear, foot, parts, pick = null, onPick = NO_PICK, playable = false, playSlides = false, playOff = false, watching = false, cover = false, onToggle, onPlay, onWho }: {
  // a cover's (nextMotion): the band alone on the card, who and what with the rest
  cover?: boolean;
  // a cover's open reading stands clear of the dock by this (shut, it stands on the picture: `clear`)
  openClear?: number;
  post: StreamPost;
  feeder: StreamFeeder | null;
  solo?: boolean;
  width: number;
  height: number;
  standout: boolean;
  date: { kicker: string; title: string } | null;
  live?: boolean;
  clear?: number;
  parts?: ReadParts;
  pick?: StreamCheckpoint | null;
  onPick?: (checkpoint: StreamCheckpoint) => void;
  playable?: boolean;
  // a carousel's ▶: under its count, and away while its slide is a picture
  playSlides?: boolean;
  playOff?: boolean;
  // the card's foot (deckFootOf): whether the screen has room for a line of what it says, and the box it stands in
  foot: Pick<DeckFoot, 'roomy' | 'box'>;
  // its preview playing (its ▶ now a pause)
  watching?: boolean;
  onToggle?: () => void;
  onPlay?: () => void;
  // who it is, tapped: their page
  onWho?: () => void;
}) {
  const { roomy } = foot;
  const face = feeder ?? { handle: post.handle, profilePicUrl: null };
  const measured = post.topPercent != null && Number.isFinite(post.topPercent);
  // when it went up: today, yesterday, or its date
  const day = date ? (date.kicker === 'Today' || date.kicker === 'Yesterday' ? date.kicker : date.title) : null;
  // the moment it went up (its shortcode's: the stored time is only its date); posted in the last 24 hours, its age is
  // marked red (something new)
  const wentUp = wentUpAt(post.postedAt, post.url);
  const fresh = withinDay(wentUp);
  // the read it shows, and its numbers there as figures: each a number over what it counts, and what it gained since the
  // read before (a figure stays put whichever read is picked)
  const read = readAt(post, pick);
  const before = read.before;
  const figures = [
    post.likes != null ? { key: 'likes', value: formatCount(read.likes), label: read.likes === 1 ? 'like' : 'likes', gain: gainOf(read.likes, before?.likes) } : null,
    post.comments != null ? { key: 'comments', value: formatCount(read.comments), label: read.comments === 1 ? 'comment' : 'comments', gain: gainOf(read.comments, before?.comments) } : null,
    post.engagementRate != null ? { key: 'er', value: formatRate(read.engagementRate), label: 'engagement', gain: null } : null,
    post.multiple != null ? { key: 'usual', value: formatMultiple(read.multiple), label: 'vs usual', gain: null } : null,
  ].filter((figure): figure is { key: string; value: string; label: string; gain: string | null } => figure != null);
  // what and when; and, an earlier read picked, what it had then in its place (the open reading has that as its figures)
  const told = [KIND[post.mediaType], day].filter(Boolean).join(' · ');
  const now = useMinute(!measured);
  // (the countdown keeps the stored posted_at: the worker plans the first read from it)
  const wait = measured ? null : waitOf(post.postedAt, now);
  const then = read.latest ? null : [read.day, readLine(read)].filter(Boolean).join(' · ');
  const line = (
    <span className="flex min-w-0 items-center gap-1.5">
      <span className="st-line grid min-w-0" data-then={then ? '' : undefined}>
        <span className="st-told col-start-1 row-start-1 truncate">{told}</span>
        {measured ? <LineSwap id={then ?? ''} className="st-then col-start-1 row-start-1">{then ?? ' '}</LineSwap> : null}
      </span>
      {fresh ? <span className={cn('shrink-0', FRESH_PILL)}>{relativeTime(wentUp)}</span> : null}
    </span>
  );
  const when = postedLabel(wentUp);
  // a tap on these is theirs, not the card's
  const own = (action?: () => void) => (event: ReactMouseEvent) => {
    event.stopPropagation();
    action?.();
  };
  // who, what and when (a cover's waits with the rest of the reading)
  const whoLine = (
    <span data-st="" className={cn('flex min-w-0 items-center gap-3', ON_PICTURE)} style={{ '--i': 0 } as CSSProperties}>
      {solo ? (
        // (the dock says whose feed it is)
        <span className="min-w-0 flex-1 text-[16px] font-semibold leading-tight text-white/80">{line}</span>
      ) : (
        <>
          {/* who: their face and name open their page (a tap on the rest is the card's) */}
          {onWho ? (
            <button
              type="button"
              onClick={own(onWho)}
              aria-label={`Open @${post.handle}'s page`}
              className="pointer-events-auto relative h-10 w-10 shrink-0 overflow-hidden rounded-full shadow-[0_0_0_1px_rgba(255,255,255,0.22)] outline-none [-webkit-tap-highlight-color:transparent] focus-visible:ring-2 focus-visible:ring-white/80 active:scale-95"
            >
              <FeederStoryAvatar feeder={face} className="text-[14px]" />
            </button>
          ) : (
            <span className="relative h-10 w-10 shrink-0 overflow-hidden rounded-full shadow-[0_0_0_1px_rgba(255,255,255,0.22)]">
              <FeederStoryAvatar feeder={face} className="text-[14px]" />
            </span>
          )}
          <span className="min-w-0 flex-1">
            {onWho ? (
              <button
                type="button"
                onClick={own(onWho)}
                tabIndex={-1}
                className="pointer-events-auto block max-w-full truncate text-left text-[17px] font-bold leading-tight tracking-[-0.01em] text-white outline-none [-webkit-tap-highlight-color:transparent] active:opacity-70"
              >
                @{post.handle}
              </button>
            ) : (
              <span className="block truncate text-[17px] font-bold leading-tight tracking-[-0.01em] text-white">@{post.handle}</span>
            )}
            <span className="mt-0.5 block min-w-0 text-[13px] font-medium leading-tight text-white/65">{line}</span>
          </span>
        </>
      )}
      {live && measured && !cover ? (
        <button
          ref={parts?.toggle}
          type="button"
          onClick={own(onToggle)}
          aria-expanded="false"
          aria-label="Show the details"
          className={cn(
            'st-read-toggle pointer-events-auto -mr-1 grid shrink-0 place-items-center rounded-full bg-white/[0.12] text-white outline-none [-webkit-tap-highlight-color:transparent] [text-shadow:none] active:bg-white/25 focus-visible:ring-2 focus-visible:ring-white/80',
            solo ? 'h-9 w-9' : 'h-10 w-10',
          )}
        >
          <ChevronUp aria-hidden="true" className="h-[18px] w-[18px]" strokeWidth={2.4} />
        </button>
      ) : null}
    </span>
  );
  return (
    <>
      {/* the open reading's ground: the card's own colour, risen over the picture with it (its place set as it opens), the
          picture melting into it as it does into the card's foot */}
      {live ? (
        <span ref={parts?.shade} aria-hidden="true" className="st-read-shade pointer-events-none absolute inset-0 block">
          <Tone src={post.thumbnailUrl} melt className="inset-x-0 top-0" style={{ height: SHADE_MELT + 1 }} />
          <Tone src={post.thumbnailUrl} className="inset-x-0 bottom-0" style={{ top: SHADE_MELT }} />
        </span>
      ) : null}
      {live && playable ? (
        <button
          type="button"
          onClick={own(onPlay)}
          aria-label={watching ? 'Pause the preview' : 'Play the preview'}
          aria-pressed={watching}
          data-off={playOff ? '' : undefined}
          inert={playOff}
          className={cn(
            'st-play pointer-events-auto absolute right-3 z-[5] grid h-11 w-11 place-items-center rounded-full bg-black/45 text-white shadow-[inset_0_0_0_1px_rgba(255,255,255,0.2)] outline-none [-webkit-tap-highlight-color:transparent] active:scale-[0.92] focus-visible:ring-2 focus-visible:ring-white/80',
            playSlides ? 'top-[calc(39px+var(--st-chrome-drop,0px))]' : 'top-[calc(0.75rem+var(--st-chrome-drop,0px))]',
          )}
        >
          <svg aria-hidden="true" viewBox="0 0 44 44" className="pointer-events-none absolute inset-0 h-11 w-11 -rotate-90">
            <circle ref={parts?.ring} className="st-play-ring" cx="22" cy="22" r="20.5" fill="none" stroke="currentColor" strokeWidth="2.5" strokeLinecap="round" strokeDasharray={RING} strokeDashoffset={RING} />
          </svg>
          <Play aria-hidden="true" className="st-play-on ml-0.5 h-[18px] w-[18px]" fill="currentColor" strokeWidth={0} />
          <Pause aria-hidden="true" className="st-play-off h-[18px] w-[18px]" fill="currentColor" strokeWidth={0} />
        </button>
      ) : null}
      {/* (its ground under its foot: what goes under there melts away over READ_FOG, never cut at a line; the foot itself
          stands over it whole) */}
      <span
        className={cn('st-read-pocket pointer-events-none absolute inset-x-0 top-0 block overflow-clip', cover && openClear != null && 'st-pocket-cover')}
        style={cover && openClear != null
          ? ({ '--st-pocket-shut': `${clear + POCKET_PAD - READ_FOG}px`, '--st-pocket-open': `${openClear + POCKET_PAD - READ_FOG}px`, '--st-fog': `${READ_FOG}px` } as CSSProperties)
          : ({ bottom: clear + POCKET_PAD - READ_FOG, '--st-fog': `${READ_FOG}px` } as CSSProperties)}
      >
      <span
        ref={parts?.read}
        className="st-read st-on-media absolute inset-x-0 bottom-0 block px-4 pt-4 sm:px-5"
        style={{ paddingBottom: FOOT_PAD - POCKET_PAD + READ_FOG }}
      >
        <span ref={parts?.inner} className="st-read-in relative block" style={{ maxWidth: Math.min(width, 460) }}>
          <span className="st-foot relative flex min-w-0 flex-col gap-(--st-gap)" style={{ '--st-gap': roomy ? '16px' : '12px', '--st-foot-box': `${foot.box}px` } as CSSProperties}>
            {/* (over the box, not in it: a standout's first line stands where every other card's does) */}
            {standout && !cover ? (
              <span data-st="" className={cn('absolute bottom-full left-0 mb-(--st-gap) flex items-center gap-1.5 text-[12px] font-bold leading-none text-white', ON_PICTURE)} style={{ '--i': 0 } as CSSProperties}>
                <span aria-hidden="true" className="h-1.5 w-1.5 shrink-0 rounded-full bg-[var(--fm-accent)]" />
                {standoutText(post, istDay())}
              </span>
            ) : null}
            {cover ? null : whoLine}
            {measured ? (
              <span data-st="" className="flex min-w-0 items-end justify-between gap-3" style={{ '--i': 1 } as CSSProperties}>
                <CardNumber topPercent={read.topPercent} at={read.order} size={numberSize(post, width, NUMBER_WANTED)} />
                <span className="grid shrink-0 items-end justify-items-end">
                  <span ref={parts?.strip} inert={!live} className="st-strip-place col-start-1 row-start-1 block">
                    <CheckpointStrip post={post} at={read.checkpoint} topPercent={read.topPercent} onPick={onPick} onOpen={onToggle ?? NO_PICK} />
                  </span>
                  {live ? <span className="st-move col-start-1 row-start-1 block"><CardMove read={read} /></span> : null}
                </span>
              </span>
            ) : null}
            {wait ? (
              // (the wait in the number's row, the strip beside it: one row, one place, on every card)
              <span data-st="" className="flex min-w-0 items-end" style={{ '--i': 1 } as CSSProperties}>
                <span ref={parts?.wait} className="flex min-w-0 flex-1 items-end justify-between gap-3" style={{ minHeight: Math.round(NUMBER_WANTED * NUMBER_LINE) }}>
                  <CardWait wait={wait} />
                  <span className="st-strip-place block shrink-0">
                    <CheckpointStrip post={post} at={null} topPercent={null} onPick={onPick} onOpen={onToggle ?? NO_PICK} progress={wait.progress} />
                  </span>
                </span>
              </span>
            ) : null}
          </span>
          {/* the rest of the reading, under the foot (the card itself stays minimal: who, and the number): the four reads,
              the counts as figures, the caption whole, when, the way out */}
          {live ? (
            <span ref={parts?.more} className="st-read-more flex flex-col gap-3.5">
              {cover ? whoLine : null}
              {height >= TRAIL_MIN ? (
                <span className="block">
                  <CheckpointTrail results={post.results} latest={post.latestCheckpoint} postedDay={post.day} size="lg" at={read.checkpoint} onPick={onPick} />
                </span>
              ) : null}
              {figures.length ? (
                // (as wide as each other, so none shifts as they roll; a hairline before each but the first)
                <span className="grid min-w-0" style={{ gridTemplateColumns: `repeat(${figures.length}, minmax(0, 1fr))` }}>
                  {figures.map((figure, index) => (
                    <span key={figure.key} data-figure="" className={cn('flex min-w-0 flex-col', index && 'border-l border-white/[0.16] pl-3', ON_PICTURE)}>
                      <RollText value={figure.value} at={read.order} className="w-fit text-[19px] font-black leading-none tracking-[-0.04em] tabular-nums text-white" />
                      <span className="mt-[3px] truncate text-[11px] font-medium leading-[14px] text-white/60">{figure.label}</span>
                      <LineSwap id={`${read.checkpoint}:${figure.gain ?? ''}`} className="mt-0.5 h-[14px] text-[11px] font-bold leading-[14px] tabular-nums text-white/85">{figure.gain ?? ' '}</LineSwap>
                    </span>
                  ))}
                </span>
              ) : null}
              {post.caption ? (
                <span className={cn('block whitespace-pre-line break-words text-[14px] font-medium leading-[1.5] text-white/[0.88]', ON_PICTURE)}>{post.caption}</span>
              ) : null}
              <span className="flex flex-wrap items-center justify-between gap-x-3 gap-y-2.5">
                {when ? <span className={cn('text-[12px] font-medium leading-tight text-white/60', ON_PICTURE)}>{when}</span> : null}
                {post.url ? (
                  <a
                    href={post.url}
                    target="_blank"
                    rel="noopener noreferrer"
                    onClick={own()}
                    className="group/ig inline-flex h-10 shrink-0 items-center gap-2 rounded-full bg-white pl-4 pr-3.5 text-[13px] font-bold text-[#0b0b0f] outline-none transition-transform duration-150 ease-out [-webkit-tap-highlight-color:transparent] active:scale-[0.97] focus-visible:ring-2 focus-visible:ring-white/80"
                  >
                    Open on Instagram
                    <ArrowUpRight aria-hidden="true" className="h-4 w-4 transition-transform duration-200 ease-out group-hover/ig:-translate-y-px group-hover/ig:translate-x-px" strokeWidth={2.4} />
                  </a>
                ) : null}
              </span>
            </span>
          ) : null}
        </span>
      </span>
      </span>
    </>
  );
}

/* ── a row's reading (the wide Day view): measured to fit the row, never cut ── */

const READING_SIZES = ['stage', 'sheet', 'compact', 'tight'] as const;
type ReadingSize = (typeof READING_SIZES)[number];
// where to start for the room it has (the measuring corrects it either way)
function readingStart(room: number): ReadingSize {
  if (room >= 680) return 'stage';
  if (room >= 560) return 'sheet';
  return 'compact';
}

function RowReading({ post, feeder, solo, height, onWho }: { post: StreamPost; feeder: StreamFeeder | null; solo: boolean; height: number; onWho?: () => void }) {
  const boxRef = useRef<HTMLDivElement | null>(null);
  const [reading, setReading] = useState<{ height: number; size: ReadingSize }>(() => ({ height, size: readingStart(height) }));
  if (reading.height !== height) setReading({ height, size: readingStart(height) });
  useIsoLayoutEffect(() => {
    const box = boxRef.current;
    const content = box?.firstElementChild as HTMLElement | null;
    if (!box || !content) return;
    const at = READING_SIZES.indexOf(reading.size);
    if (content.offsetHeight > box.clientHeight && at < READING_SIZES.length - 1) setReading({ height, size: READING_SIZES[at + 1] });
  }, [height, reading.size, post.key, post.caption]);
  return (
    <div ref={boxRef} className="flex h-full min-w-0 items-center overflow-hidden py-1">
      <div className="w-full min-w-0 max-w-[520px]">
        <PostReading post={post} feeder={feeder} solo={solo} size={reading.size} onWho={onWho} />
      </div>
    </div>
  );
}

/* ── the cell ──────────────────────────────────────────────── */

export type PostCellProps = {
  cellKey: string;
  // the post's place across views (day:slot)
  zid: string | null;
  post: StreamPost;
  mode: FeedMode;
  // its box in this view (plain values, so a cell whose box didn't change never draws again)
  x: number;
  y: number;
  w: number;
  h: number;
  cols: number;
  rows: number;
  // a row (the wide Day view): the media frame's width, at its left
  mediaWidth: number;
  wide: boolean;
  // a move out of a view: the view being left and the post's box in it (its chrome drawn there, going)
  leaving: FeedMode | null;
  leavingShape: CellShape | null;
  leavingDate?: string | null;
  leavingFeeder?: StreamFeeder | null;
  // a move out of the Day view, its post: how far its card's frame stood grown up under the clock, and on down past its
  // 4:5 (the card's px)
  cardTop?: number;
  cardBelow?: number;
  // the post a move centres on: above the rest while it moves
  focal: boolean;
  // the Day view's post in view: its preview plays, its slides swipe
  active: boolean;
  // the wide Day view's post on the focus line: lit at once (the rest of the column dimmed), its reading in (spot) a
  // moment after a move lands
  lit: boolean;
  spot: boolean;
  standout: boolean;
  // a phone card: the day it sits under (it wears the date)
  date: string | null;
  eager: boolean;
  feeder: StreamFeeder | null;
  // the whole feed is one feeder's: a post never says whose it is
  solo?: boolean;
  // the old view's leftover during a move (hidden unless the move lets it go from where it was)
  gone?: boolean;
  // a phone's Day view, not mid-move: the cards stack as they scroll, each over the one before (stream.css, st-yield), in
  // their order
  depth?: boolean;
  order?: number;
  // a phone's card: how far its reading is lifted to clear the dock
  clear?: number;
  // a phone's stacked card: how far it runs on over its picture (its head, up to the screen's top as it rests)
  head?: number;
  // a phone's card: how far its picture is drawn up into its head, and its reading and buttons
  lift?: number;
  rise?: number;
  /* a phone Day's cover (the pager, DayLayer): the room its picture is centred in, in the card's px (the status bar's
     foot to the band's top), whatever its shape; what it doesn't fill is its own blur, the picture melting into it */
  room?: { top: number; bottom: number };
  onOpenTile: (post: StreamPost, element: HTMLElement) => void;
  // a tap on a card that isn't the one in view: the page brings it there. True when it is the one in view now after
  // all (the page rests on it, the scroll that brought it there not settled yet; or the tap stopped the page gliding
  // onto it: gliding), and the tap goes on to read it
  onFocusCard: (post: StreamPost, gliding?: boolean) => boolean;
  // its @handle tapped: that feeder's page (absent on a feeder's own page, where no post says whose it is)
  onFeeder?: (handle: string) => void;
};

const KIND: Record<StreamMediaType, string> = { reel: 'Reel', carousel: 'Carousel', image: 'Post', unknown: 'Post' };
const FOCUS = 'outline-none [-webkit-tap-highlight-color:transparent] focus-visible:ring-2 focus-visible:ring-inset focus-visible:ring-[var(--fm-accent-bright)]';

/* A card's reading opening and closing: one glide each way (the carry's curve), every piece of it on the one clock,
   started on the tap and turned round from wherever it is by the next. The rest of it rises with it out of the ground
   under its foot, and sinks back into it (READ_FOG), going that much further than the foot so it is under it all once
   shut. Its ground rises with it, deepening; the strip gives its place to how the rank moved, the one gone before the
   other comes (never the two at once in one place) */
const READ_OPEN_MS = ms(460);
const READ_CLOSE_MS = ms(440);
/* WebKit shows a glide's first frame a while after its clock starts, and ends it on the clock: the start was skipped
   (a jump, then a hitch) and the end cut. Held at its first pose this long and at its last this long, inside its
   keyframes, it is seen whole (as the Read page's moves: readOneEngine LEAD, TAIL) */
const READ_LEAD_MS = 100;
const READ_TAIL_MS = 240;
// how deep the open reading's ground lies (stream.css, .st-read-shade opened): the picture shows through it a little
const READ_SHADE_OPEN = 0.86;
// the strip going, in the glide's first part; how the rank moved coming once it has gone, there before the glide settles
// (and back)
const READ_SWAP_OUT = 0.26;
const READ_SWAP_IN = 0.34;
const READ_SWAP_IN_END = 0.86;
const READ_SWAP_OUT_EASE = 'cubic-bezier(0.4, 0, 1, 1)';
// the open reading leaves at least this much of the picture's top clear (past that, its rest scrolls)
const READ_TOP_ROOM = 56;
// a reading open as its card clears is shut once it has slid off (stream.css, .st-read in [data-clean])
const CLEAR_MS = ms(420);
// a touch that stops the page gliding is a tap if it lifts this near where it landed, this soon; a click that follows
// it anyway, this soon, is that tap's
const TAP_SLOP_PX = 10;
const TAP_MAX_MS = 500;
const TAP_CLICK_MS = 600;

type Clean = 'watch' | 'slides' | null;

// a reading's glide: its whole length, and where in it a share of its move falls
type ReadGlide = { all: number; at: (share: number) => number };
function readGlide(move: number): ReadGlide {
  const webkit = holdsFlights();
  const lead = webkit ? READ_LEAD_MS : 0;
  const all = lead + move + (webkit ? READ_TAIL_MS : 0);
  return { all, at: (share) => (lead + share * move) / all };
}

// one piece of it: at `from` until `start` of the move, at `to` by `end` (on `easing`), and there after. Once it has
// ended it lets go: what it ends on is where the piece stands by itself (its own style), so nothing jumps
function glideOn(el: Element, glide: ReadGlide, from: Keyframe, to: Keyframe, start = 0, end = 1, easing = CARRY_EASE_CSS) {
  const a = glide.at(start);
  const b = glide.at(end);
  const frames: Keyframe[] = [];
  if (a > 0) frames.push({ ...from, offset: 0, easing: 'linear' });
  frames.push({ ...from, offset: a, easing });
  frames.push({ ...to, offset: b, easing: 'linear' });
  if (b < 1) frames.push({ ...to, offset: 1 });
  const animation = el.animate(frames, { duration: glide.all, easing: 'linear', fill: 'both' });
  animation.finished.then(() => animation.cancel(), () => {});
}

// where a piece is drawn now (mid-way, if it is moving): its opacity, how far it is lifted, how far turned
function drawnAt(el: Element | null) {
  if (!el) return null;
  const style = getComputedStyle(el);
  const matrix = style.transform && style.transform !== 'none' ? new DOMMatrixReadOnly(style.transform) : null;
  let turn = matrix ? (Math.atan2(matrix.m12, matrix.m11) * 180) / Math.PI : 0;
  if (turn < -90) turn += 360;
  return { opacity: Number(style.opacity), y: matrix ? matrix.m42 : 0, turn };
}

const lifted = (y: number) => `translate3d(0px, ${y.toFixed(1)}px, 0px)`;

function PostCell({
  cellKey,
  zid,
  post,
  mode,
  x,
  y,
  w,
  h,
  cols,
  rows,
  mediaWidth,
  wide,
  leaving,
  leavingShape,
  leavingDate = null,
  leavingFeeder = null,
  cardTop = 0,
  cardBelow = 0,
  focal,
  active,
  lit,
  spot,
  standout,
  date,
  eager,
  feeder,
  solo = false,
  gone = false,
  depth = false,
  order = 0,
  clear = 0,
  head = 0,
  lift = 0,
  rise = 0,
  room,
  onOpenTile,
  onFocusCard,
  onFeeder,
}: PostCellProps) {
  const shape: CellShape = { w, h, cols, rows, mediaWidth, wide };
  const dateParts = date ? groupParts(date, 'day', istDay()) : null;
  const grid = mode !== 'today';
  const card = mode === 'today' && !shape.wide;
  const row = mode === 'today' && shape.wide;
  const frame = frameOf(mode, shape);
  // a phone's Day card as a cover (nextMotion: COVER_BOX)
  const cover = card && nextMotion();
  const stacked = card && depth;
  const headed = stacked && head > 0;
  /* A phone's card: its picture runs on up to the screen's very top (under the status bar), never anything made up in
     its place. Above its 4:5 is as much of the picture's own frame as there is (a reel's 9:16 has plenty, shown once it
     rests: `grown`); what is missing (a photo, 4:5 or 3:4) it is drawn higher for, its own top under the clock. Its
     chrome and reading are drawn `upChrome` up, the same on every card */
  const ratio = useMediaRatio(post.thumbnailUrl, post.mediaType === 'reel' ? REEL_RATIO : 1 / POST_ASPECT);
  const reach = card && head > 0 ? Math.max(0, head - lift) : 0;
  /* (a cover shows all of a tall picture's top, from the screen's: its 4:5 lies that much lower, below the card's own top
     if need be (up < 0), so a reel is whole, top to foot, never cut at the clock and ended short over the band) */
  const tallTop = Math.max(0, Math.floor((ratio * frame.width - frame.height) / 2));
  const above = cover && head > 0 ? tallTop : Math.min(reach, tallTop);
  // (a cover's band, locked low; a short picture centred over it: the screen's top to the band's, the card's top at `head`)
  const shutClear = cover ? Math.max(0, clear - DOCKLESS_DROP) : clear;
  const coverFoot = cover ? deckFootOf(shape.w, shape.h, shutClear, lift, rise, true) : null;
  const short = cover && ratio < COVER_TALL && head > 0;
  const shortTop = coverFoot ? Math.max(Math.round(head * 0.6), Math.round((coverFoot.top + head - COVER_GAP - frame.height) / 2)) : 0;
  /* (centred in its room: the whole picture (its 4:5 drawn `above` lower in its grown frame) in the middle of it, one
     taller than the room centred on it too, running on under the band, never above the screen's top) */
  const standing = cover && head > 0 && room != null;
  const roomTop = room ? Math.max(-head, Math.round(room.top + (room.bottom - room.top - (frame.height + 2 * tallTop)) / 2)) : 0;
  const up = standing ? -roomTop - tallTop : card ? (short ? head - shortTop : lift + reach - above) : 0;
  /* (the card a move into the Day view is about has its own top from the start, opened by the move as it grows
     (FeedStream): grown only once it rested, a reel's frame above its 4:5 came in under the clock as the move landed) */
  const arriving = card && focal && leaving != null && leaving !== 'today';
  /* (...and its tile, as a move out of the Day view takes it back: that top still over it in the tile's terms (as much of
     it as its picture has), cut off by the move as it shrinks (FeedStream) and held cut off (clipPath) until it rests.
     Without it the card's top went at the move's start, a strip under the clock gone at once) */
  const spare = Math.max(0, (ratio * frame.width - frame.height) / 2);
  const backTop = grid && focal && cardTop > 0 && leavingShape ? Math.round(Math.min(spare, (cardTop * frame.width) / leavingShape.w) * 100) / 100 : 0;
  const backBelow = grid && focal && cardBelow > 0 && leavingShape ? Math.round(Math.min(spare, (cardBelow * frame.width) / leavingShape.w) * 100) / 100 : 0;
  const rests = headed || (arriving && head > 0);
  const grown = rests ? above : backTop;
  /* ...and on down past its 4:5 to its 5:8 (FRAME_SHARE), as much as there is of it: the frame's foot on the screen is its
     4:5's (its top on the screen's, the 4:5 drawn `above` lower) */
  // (a cover's on down to the card's foot, as much as there is of it)
  const belowRoom = cover ? shape.h + up - frame.height : Math.round(frame.width * FRAME_SHARE) - frame.height - above;
  const below = rests ? Math.max(0, Math.min(Math.floor(spare), belowRoom)) : backBelow;
  const upChrome = card ? rise : 0;
  /* Its foot is the same on every card (deckFootOf): the reading stands in one place, and the ground falls over the
     picture and the picture's bleed in one place, whatever its picture's shape. Where the picture ends, and what of the
     ground's fall lies over it (and over the card under it) */
  const pictureFoot = frame.height - up + below;
  const deck = card ? coverFoot ?? deckFootOf(shape.w, shape.h, clear, lift, rise) : null;
  // (a cover's blur: the whole card and its head, the screen's top to its foot)
  const blurTop = -head;
  const blurHeight = head + shape.h + (stacked ? DECK_TAIL : 0);
  // where the picture stands in a grown frame (stream.css --st-pic-y)
  const picY = grown ? `${(grown - (ratio * frame.width - frame.height + (card ? 2 : 0)) / 2).toFixed(2)}px` : undefined;
  const pictureFall = deck ? fallAt(deck, pictureFoot) : 1;
  const groundTop = pictureFoot - 2;
  const groundHeight = card ? shape.h - pictureFoot + 2 + (stacked ? DECK_TAIL : 0) : shape.h;
  // ...kept, in shares of its 4:5, for the picture to let go of as it flies to a grid (its melt as it rested)
  const restMelt = useRef<{ top: number; height: number; fall: Fall } | null>(null);
  if (deck) restMelt.current = { top: (deck.fall + up) / frame.height, height: (pictureFoot - deck.fall) / frame.height, fall: [0, pictureFall] };
  const winner = isWinner(post.topPercent);
  // what of the view being left goes, drawn as it was
  const was = leaving && leavingShape ? { grid: leaving !== 'today', card: leaving === 'today' && !leavingShape.wide, row: leaving === 'today' && leavingShape.wide } : null;
  const chipsOut = was?.grid && !grid;
  const cardOut = was?.card && !card;
  const rowOut = was?.row && !row;
  // a card whose frame is all of it (a phone's) has no surface of its own to show
  const fullFrame = (cardShape: CellShape) => frameOf('today', cardShape).height >= cardShape.h - 0.5;
  const bg = card ? !fullFrame(shape) : Boolean(cardOut && leavingShape && !fullFrame(leavingShape));

  const style = { left: x, top: y, width: shape.w, height: shape.h, '--st-z': stacked ? order + 1 : undefined } as CSSProperties;
  const top = post.topPercent;
  const measured = top != null && Number.isFinite(top);
  const label = `${KIND[post.mediaType]} by @${post.handle}, ${measured ? `top ${formatTopPercent(top)}${post.latestCheckpoint ? ` at ${post.latestCheckpoint}` : ''}` : 'not measured yet'}`;

  /* ── a card's reading: open or shut, moved from wherever it is (a tap mid-way turns it round) ── */
  const cellRef = useRef<HTMLDivElement | null>(null);
  const readRef = useRef<HTMLSpanElement | null>(null);
  const innerRef = useRef<HTMLSpanElement | null>(null);
  const moreRef = useRef<HTMLSpanElement | null>(null);
  const shadeRef = useRef<HTMLSpanElement | null>(null);
  const toggleRef = useRef<HTMLButtonElement | null>(null);
  const ringRef = useRef<SVGCircleElement | null>(null);
  const stripRef = useRef<HTMLSpanElement | null>(null);
  const waitRef = useRef<HTMLSpanElement | null>(null);
  /* A post with no number yet has nothing to open: a tap nudges its wait instead (a small shake, "not yet", and the
     phone's tick where it has one) */
  const nudge = useCallback(() => {
    playHaptic('pick');
    const row = waitRef.current;
    if (!row || reducedMotion()) return;
    row.getAnimations().forEach((animation) => animation.cancel());
    row.animate(
      [
        { transform: 'translate3d(0px, 0px, 0px)' },
        { transform: 'translate3d(-7px, 0px, 0px)', offset: 0.16 },
        { transform: 'translate3d(6px, 0px, 0px)', offset: 0.38 },
        { transform: 'translate3d(-3.5px, 0px, 0px)', offset: 0.6 },
        { transform: 'translate3d(1.5px, 0px, 0px)', offset: 0.8 },
        { transform: 'translate3d(0px, 0px, 0px)' },
      ],
      { duration: ms(460), easing: 'cubic-bezier(0.3, 0.6, 0.4, 1)' },
    );
  }, []);
  const openRef = useRef(false);
  const setRead = useCallback((open: boolean, animate = true) => {
    const cell = cellRef.current;
    const read = readRef.current;
    const block = innerRef.current;
    if (!cell || !read || !block || openRef.current === open) return;
    openRef.current = open;
    const more = moreRef.current;
    const shade = shadeRef.current;
    const strip = stripRef.current;
    const toggle = toggleRef.current;
    const turner = toggle?.querySelector('svg') ?? null;
    const move = block.querySelector<HTMLElement>('.st-move');
    const says = block.querySelector<HTMLElement>('.st-says');
    // where each piece is drawn now (mid-way, if it is moving), then where it belongs: it goes from the one to the other
    const before = block.getBoundingClientRect().top;
    const moreBefore = more?.getBoundingClientRect().top ?? 0;
    const shadeAt = drawnAt(shade);
    const stripAt = drawnAt(strip);
    const moveAt = drawnAt(move);
    const saysAt = drawnAt(says);
    const turnerAt = drawnAt(turner);
    [block, shade, more, strip, move, says, turner].forEach((el) => el?.getAnimations().forEach((animation) => animation.cancel()));
    if (open) cell.dataset.read = '';
    else delete cell.dataset.read;
    // opening: the rest gets the room the card has left under the foot (past it, it scrolls), from its top
    if (open && more) {
      const pad = getComputedStyle(read);
      const foot = (block.firstElementChild as HTMLElement | null)?.offsetHeight ?? 0;
      const room = (read.parentElement?.clientHeight ?? cell.clientHeight) - READ_TOP_ROOM - parseFloat(pad.paddingTop) - parseFloat(pad.paddingBottom) - foot - 16;
      more.style.setProperty('--st-more-max', `${Math.max(96, Math.floor(room))}px`);
      more.scrollTop = 0;
    }
    if (more) more.inert = !open;
    // (the open reading's own reads take its strip's place)
    if (strip) strip.inert = open;
    toggle?.setAttribute('aria-expanded', String(open));
    toggle?.setAttribute('aria-label', open ? 'Hide the details' : 'Show the details');
    if (open && more) more.toggleAttribute('data-scrolls', more.scrollHeight > more.clientHeight + 1);
    const after = block.getBoundingClientRect().top;
    const moreAfter = more?.getBoundingClientRect().top ?? 0;
    /* the ground's top sits a little over the reading's, open or shut, so it goes up and comes down with it. Placed by
       its top, its foot pushed down as far (the card's height whole, its foot covered all the way), as the block is
       placed by its layout: never by translate. WebKit at times began the glide (a transform) on the old translate, the
       ground lifted a whole reading too high for two frames as it closed: dark over the picture's top, the foot bare */
    if (shade) {
      const place = Math.max(0, after - cell.getBoundingClientRect().top - SHADE_LEAD);
      shade.style.top = `${place.toFixed(1)}px`;
      shade.style.bottom = `${(-place).toFixed(1)}px`;
    }
    const dy = before - after;
    if (!animate || reducedMotion() || Math.abs(dy) < 0.5) return;
    const glide = readGlide(open ? READ_OPEN_MS : READ_CLOSE_MS);
    glideOn(block, glide, { transform: lifted(dy) }, { transform: lifted(0) });
    if (shade && shadeAt) glideOn(shade, glide, { opacity: shadeAt.opacity, transform: lifted(dy) }, { opacity: open ? READ_SHADE_OPEN : 0, transform: lifted(0) });
    /* the rest, whole all the way: the ground under the foot is what hides it; shut, it lies under all of that. It sets off
       from where it is drawn (its own place moves too: shut, the foot is a box, deeper than the open foot on a post with
       no number yet, and it was seen jumping that much down as it began to close) */
    if (more) {
      const end = open ? 0 : READ_SINK;
      glideOn(more, glide, { opacity: 1, transform: lifted(moreBefore - (moreAfter - end) - dy) }, { opacity: 1, transform: lifted(end) });
    }
    if (turner && turnerAt) glideOn(turner, glide, { transform: `rotate(${turnerAt.turn.toFixed(1)}deg)` }, { transform: `rotate(${open ? 180 : 0}deg)` });
    // the strip gives its place to how the rank moved (and takes it back): the one going, then the one coming
    const [going, goingAt, coming, comingAt] = open ? [strip, stripAt, move, moveAt] : [move, moveAt, strip, stripAt];
    if (going && goingAt) glideOn(going, glide, { opacity: goingAt.opacity, transform: lifted(goingAt.y) }, { opacity: 0, transform: lifted(open ? -10 : 10) }, 0, READ_SWAP_OUT, READ_SWAP_OUT_EASE);
    if (coming && comingAt) glideOn(coming, glide, { opacity: comingAt.opacity, transform: lifted(comingAt.y) }, { opacity: 1, transform: lifted(0) }, READ_SWAP_IN, READ_SWAP_IN_END);
    // what it says under the number (a roomy screen): the open reading has it whole in its place
    if (says && saysAt) glideOn(says, glide, { opacity: saysAt.opacity }, { opacity: open ? 0 : 1 }, open ? 0 : 0.55, open ? 0.25 : 1);
  }, []);

  /* ── cleared: a clip playing (its ▶), or a carousel's slides past the first ── */
  const [clean, setClean] = useState<Clean>(null);
  // the read picked (its latest until one is)
  const [pick, setPick] = useState<StreamCheckpoint | null>(null);
  // the slide a card's carousel shows: one with video slides has its ▶ on those
  const [slideAt, setSlideAt] = useState(0);
  const slideClips = card && post.slides.length > 1 && post.slides.some((slide) => slide.video);
  const playable = card && ((post.mediaType === 'reel' && Boolean(post.previewUrl) && post.slides.length <= 1) || slideClips);
  const playOff = slideClips && !post.slides[slideAt]?.video;
  // what a card is once its clip stops: cleared past a carousel's first slide, itself on it
  const rest: Clean = slideAt > 0 ? 'slides' : null;
  // a reading open as the card clears closes with it; one that stands over the picture (a short screen) goes down off the
  // card with the rest instead, and is shut once it is out of sight
  const shutWhenClear = useCallback(() => {
    if (!openRef.current) return;
    if (cellRef.current?.dataset.over === undefined) {
      setRead(false);
      return;
    }
    window.setTimeout(() => {
      if (cellRef.current?.dataset.clean) setRead(false, false);
    }, CLEAR_MS);
  }, [setRead]);
  // a tap taken as its touch lifted, the page gliding (onCardTouchEnd, below): the card it lands on is the one in view
  const glideTapRef = useRef(false);
  const togglePlay = useCallback(() => {
    // (a card peeking under the one in view is brought into view first)
    if (!active && !onFocusCard(post, glideTapRef.current)) return;
    setClean((current) => (current === 'watch' ? rest : 'watch'));
    shutWhenClear();
  }, [active, onFocusCard, post, shutWhenClear, rest, setClean]);
  const onProgress = useCallback((fraction: number) => {
    const ring = ringRef.current;
    if (ring) ring.style.strokeDashoffset = String(RING * (1 - Math.min(1, Math.max(0, fraction))));
  }, []);
  const onPlayFail = useCallback(() => setClean((current) => (current === 'watch' ? rest : current)), [rest, setClean]);
  // a swipe stops a slide's clip too: cleared past the first slide, itself again on it
  const onSlide = useCallback((index: number) => {
    if (index > 0) shutWhenClear();
    setSlideAt(index);
    setClean(index > 0 ? 'slides' : null);
  }, [shutWhenClear, setClean]);
  // the ring empty again whenever the clip isn't playing
  useEffect(() => {
    const ring = ringRef.current;
    if (clean !== 'watch' && ring) ring.style.strokeDashoffset = String(RING);
  }, [clean]);

  // the card leaving view (a swipe on, a move): it is itself again, its reading shut
  const [wasActive, setWasActive] = useState(active);
  if (active !== wasActive) {
    setWasActive(active);
    if (!active) {
      setClean(null);
      setSlideAt(0);
      setPick(null);
    }
  }
  useEffect(() => {
    if (!active) setRead(false, card);
  }, [active, card, setRead]);
  // the card another size (a rotation): its open reading was placed for the old one
  useIsoLayoutEffect(() => {
    setRead(false, false);
  }, [w, h, clear, setRead]);
  // no longer a card (a move to a grid or a row): nothing of its reading stays on it
  useIsoLayoutEffect(() => {
    if (card) {
      const more = moreRef.current;
      if (more && !openRef.current) more.inert = true;
      return;
    }
    openRef.current = false;
    if (cellRef.current) delete cellRef.current.dataset.read;
  }, [card]);

  // a tap anywhere on a card: the one in view reads (or, its clip playing, comes back); another is brought into view
  const tap = () => {
    if (!active && !onFocusCard(post, glideTapRef.current)) return;
    if (clean) {
      setClean(null);
      // (a tap on a clip only stops it; on a swiped carousel whose reading never left, it reads)
      if (clean === 'watch' || deck?.over) return;
    }
    // (a cover's opens on any post: who, the caption and the way to it are there before its first read)
    if (!measured && !cover) nudge();
    else setRead(!openRef.current);
  };
  // (a click after a tap its touch already gave the card is that tap's)
  const tookTapRef = useRef(Number.NEGATIVE_INFINITY);
  const onCardTap = (event: ReactMouseEvent<HTMLDivElement>) => {
    if ((event.target as Element).closest('a, button')) return;
    if (performance.now() - tookTapRef.current < TAP_CLICK_MS) return;
    tap();
  };
  /* A touch that lands while the page is still gliding (the swipe that brought the card, its snap settling) is spent by
     iOS on stopping the glide, and no click follows: lifted where it landed, it is the card's tap here (a control's
     too: its ▶, its arrow). Links are left to the browser */
  const touchRef = useRef<{ x: number; y: number; t: number } | null>(null);
  const onCardTouchStart = (event: ReactTouchEvent<HTMLDivElement>) => {
    // (a cover's: a touch on a gliding deck only stops it, as iOS has it: never a tap that opens its reading by chance)
    if (cover) {
      touchRef.current = null;
      return;
    }
    const touch = event.touches[0];
    touchRef.current = event.touches.length === 1 && touch && pageGliding() ? { x: touch.clientX, y: touch.clientY, t: performance.now() } : null;
  };
  const onCardTouchEnd = (event: ReactTouchEvent<HTMLDivElement>) => {
    const start = touchRef.current;
    touchRef.current = null;
    const touch = event.changedTouches[0];
    if (!start || !touch || event.touches.length) return;
    if (Math.hypot(touch.clientX - start.x, touch.clientY - start.y) > TAP_SLOP_PX || performance.now() - start.t > TAP_MAX_MS) return;
    const control = (event.target as Element).closest('a, button');
    if (control instanceof HTMLAnchorElement) return;
    event.preventDefault();
    tookTapRef.current = performance.now();
    glideTapRef.current = true;
    try {
      if (control instanceof HTMLButtonElement) control.click();
      else tap();
    } finally {
      glideTapRef.current = false;
    }
  };
  const onCardTouchCancel = () => {
    touchRef.current = null;
  };

  return (
    <div
      ref={cellRef}
      data-cell={cellKey}
      data-zid={zid ?? undefined}
      data-post-key={post.key}
      // (a phone Day cover's picture, in its page's px: where a pinch out fills the screen from (DayLayer, fill))
      data-fill-top={standing ? y + roomTop : undefined}
      data-fill-h={standing ? frame.height + 2 * tallTop : undefined}
      data-kind="post"
      data-focal={focal ? '' : undefined}
      data-card={card ? '' : undefined}
      data-lit={lit ? '' : undefined}
      data-spot={spot ? '' : undefined}
      data-gone={gone ? '' : undefined}
      data-depth={stacked ? '' : undefined}
      data-over={deck?.over ? '' : undefined}
      data-clean={card && clean ? clean : undefined}
      // a card reads from anywhere on it (its chrome lets touches through, to a carousel's slides); the keys have its
      // arrow button
      onClick={card ? onCardTap : undefined}
      onTouchStart={card ? onCardTouchStart : undefined}
      onTouchEnd={card ? onCardTouchEnd : undefined}
      onTouchCancel={card ? onCardTouchCancel : undefined}
      className={cn('st-cell', row && 'st-row', card && 'cursor-pointer rounded-[28px] [-webkit-tap-highlight-color:transparent]')}
      style={style}
    >
      {bg ? (
        // (from a hair under the picture's foot, so no seam shows between them, and never behind its round top corners,
        // where its dark would show as a fringe; stacked, on past the card's own foot, behind the next one's corners)
        <div
          data-layer="bg"
          className={cn('overflow-hidden bg-[#17171a]', cover ? 'rounded-t-[28px]' : null, !stacked && 'rounded-b-[28px]')}
          style={cover ? { left: 0, top: blurTop, width: shape.w, height: blurHeight } : { left: 0, top: card ? groundTop : 0, width: shape.w, height: groundHeight }}
        >
          {deck && cover ? (
            // (a cover's: the picture's own blur wherever the picture isn't, dimmed a little)
            <>
              <Blur src={post.thumbnailUrl} className="inset-0" />
              <span className="absolute inset-0" style={{ background: `rgb(0 0 0 / ${COVER_BLUR_DIM})` }} />
            </>
          ) : deck ? (
            // the picture's own colours run on under the reading, the ground falling over them (never whole)
            <>
              <Bleed src={post.thumbnailUrl} className="inset-0" />
              <Tone src={post.thumbnailUrl} fall={[fallAt(deck, groundTop), fallAt(deck, groundTop + groundHeight)]} deep className="inset-0" />
            </>
          ) : (
            <Tone src={post.thumbnailUrl} className="inset-0" />
          )}
        </div>
      ) : null}

      <div
        data-layer="frame"
        className={cn('group overflow-hidden [contain:strict]', grid ? 'bg-[var(--st-surface)]' : 'isolate', row && 'bg-[var(--st-media)]')}
        // (grown, its picture is placed in it just where it stood in its 4:5 (--st-pic-y, stream.css), and the frame is
        // measured as its 4:5 for a move (data-grown). Drawn up, the picture's own buttons stay below the status bar:
        // --st-pic-top)
        data-grown={grown || undefined}
        data-below={below || undefined}
        style={{
          left: 0,
          top: -up - grown,
          width: frame.width,
          height: frame.height + grown + below,
          borderRadius: standing ? '0px' : frame.radius,
          '--st-pic-top': up + grown > 0 ? `${up + grown}px` : undefined,
          '--st-pic-y': picY,
          clipPath: backTop || backBelow ? `inset(${backTop}px 0px ${backBelow}px 0px round ${frame.radius})` : undefined,
        } as CSSProperties}
        {...(grid ? press : null)}
      >
        {/* the Day view's frame shows a landscape picture whole, over its own wash */}
        {/* (a card's, and its picture, stop a hair short of the frame's foot and its wash of its corners: drawn to the edge,
            their last pixels bleed past what covers them, as a line and a fringe) */}
        {row || (card && !cover) ? <Wash src={post.thumbnailUrl} className={card ? 'bottom-[2px] rounded-t-[36px]' : undefined} /> : null}
        {/* the picture gives under the finger (inside the frame: the moves own the frame's transform), and never while
            the finger scrolls the page (press.ts) */}
        <span className={cn('absolute inset-x-0 top-0 block', card ? 'bottom-[2px]' : 'bottom-0 transition-transform duration-200 ease-out', grid ? 'group-data-[pressed]:scale-[0.97]' : null)}>
          <PostPicture
            post={post}
            active={active && !grid}
            eager={eager}
            framed={!grid}
            controls={card ? 'top' : 'bottom'}
            // a card's preview plays on its ▶ (a row's plays as it comes into view)
            play={card ? clean === 'watch' : undefined}
            onProgress={card ? onProgress : undefined}
            onPlayFail={card ? onPlayFail : undefined}
            onSlide={card ? onSlide : undefined}
          />
        </span>
        {grid ? (
          <span data-layer="chips" className="pointer-events-none absolute inset-0 block" style={grown || below ? { top: grown, bottom: below } : undefined}>
            <GridChips post={post} cols={shape.cols} rows={shape.rows} width={shape.w} feeder={feeder} />
          </span>
        ) : null}
        {/* a card's picture melts into what the card runs on in under it: dissolving into its own colours over its foot
            (where the ground over it is light enough to show them), the ground falling over it */}
        {/* (on every card: a picture reaching past where the ground is deep (a reel to its 5:8) ended on a line without it,
            its last of itself against its colours under the ground) */}
        {deck && !cover ? <Bleed src={post.thumbnailUrl} ramp className="st-card-scrim" style={{ left: 0, right: 0, bottom: 0, height: BLEED_FEATHER }} /> : null}
        {/* (a cover's: a tall picture melts into its blur at its foot, the blur laid just where the card's own lies) */}
        {cover && (!short || standing) ? (
          <span aria-hidden="true" className="st-card-scrim pointer-events-none absolute inset-0 block overflow-hidden" style={standing && headed ? { maskImage: COVER_ENDS_MASK, WebkitMaskImage: COVER_ENDS_MASK } : { maskImage: COVER_MELT_MASK, WebkitMaskImage: COVER_MELT_MASK }}>
            <Blur src={post.thumbnailUrl} className="inset-x-0" style={{ top: up + grown - head, height: blurHeight }} />
            <span className="absolute inset-0" style={{ background: `rgb(0 0 0 / ${COVER_BLUR_DIM})` }} />
          </span>
        ) : null}
        {/* (a standing cover's head melts the same way, in the same overlay: one layer, not two) */}
        {deck && !cover && pictureFoot > deck.fall ? (
          <Tone src={post.thumbnailUrl} fall={[0, pictureFall]} className="st-card-scrim" style={{ left: 0, right: 0, bottom: 0, height: pictureFoot - deck.fall }} />
        ) : null}
        {/* ...and, under the status bar, is shaded for the clock, gone a little way below it */}
        {/* (a cover at rest in the deck has the screen's own instead (DayLayer): one carried up by the card coming in
            showed as a dark band along its edge) */}
        {up - lift + grown > 0 && !(cover && stacked) ? (
          <span
            aria-hidden="true"
            data-back-shade={backTop ? '' : undefined}
            className="st-status-shade pointer-events-none absolute inset-x-0 top-0 block"
            // (a tile taking its card's top back wears its shade too, in its terms, gone as it goes: FeedStream)
            style={backTop && leavingShape ? { height: backTop + (STATUS_SHADE_PAST * frame.width) / leavingShape.w, opacity: 0 } : { height: up - lift + grown + STATUS_SHADE_PAST }}
          />
        ) : null}
        {/* ...and, going to a grid, lets go of it as it flies (drawn in shares of the frame: it is carried with it) */}
        {cardOut && restMelt.current ? (
          <Tone
            src={post.thumbnailUrl}
            fall={restMelt.current.fall}
            className="st-melt-out"
            // (in shares of its 4:5, under a top it still wears)
            style={{ left: 0, right: 0, top: `calc(${grown}px + ${restMelt.current.top} * (100% - ${grown + below}px))`, height: `calc(${restMelt.current.height} * (100% - ${grown + below}px))` }}
          />
        ) : cardOut ? (
          <Tone src={post.thumbnailUrl} melt className="st-melt-out" style={{ left: 0, right: 0, bottom: below, height: `calc(${MELT_SHARE} * (100% - ${grown + below}px))` }} />
        ) : null}
        {row && standout ? <Marks post={post} /> : null}
        {/* a winner (top 10%): a white ring (what is new is marked on its feeder's circle, not on the post) */}
        {winner && !card ? (
          <span data-ring="" aria-hidden="true" className={cn('pointer-events-none absolute inset-0 z-[4] shadow-[inset_0_0_0_1.5px_rgb(255_255_255/0.8)]', grid ? 'rounded-[6px]' : 'rounded-[28px]')} style={backTop || backBelow ? { top: backTop, bottom: backBelow } : undefined} />
        ) : null}
        {/* the wide Day view's column out of the spotlight: it recedes into the page (dimmed on dark, washed out on light) */}
        {row ? <span aria-hidden="true" className="st-dim pointer-events-none absolute inset-0 z-[5] bg-black light:bg-[var(--st-bg)]" /> : null}
        {grid ? (
          <button
            type="button"
            aria-label={label}
            onClick={(event) => onOpenTile(post, event.currentTarget)}
            className={cn('absolute inset-0 z-[6] block rounded-[inherit] bg-transparent p-0', FOCUS)}
          />
        ) : null}
      </div>


      {/* (a phone Day's cover in the pager has none: the Day's band reads for it (DayBand); built hidden on every mounted
          card, it was most of a card's mount for nothing) */}
      {card && !standing ? (
        <div data-layer="chrome" className="pointer-events-none overflow-hidden rounded-[28px]" style={{ left: 0, top: -upChrome, width: shape.w, height: shape.h, '--st-chrome-drop': upChrome ? `${upChrome}px` : undefined } as CSSProperties}>
          {/* (a cover's: everything darkens a little under its band, one plain gradient, whatever lies there) */}
          {cover && deck ? <span aria-hidden="true" className="pointer-events-none absolute inset-x-0 bottom-0 block" style={{ top: deck.top + upChrome - SCRIM_ABOVE, background: scrimFall(0, SCRIM_ABOVE + 24, COVER_DIM) }} /> : null}
          <CardChrome
            post={post}
            feeder={feeder}
            solo={solo}
            width={shape.w}
            height={shape.h}
            standout={standout}
            date={dateParts}
            live
            clear={shutClear}
            openClear={shutClear}
            foot={deck ?? { roomy: false, box: 0 }}
            cover={cover}
            parts={{ read: readRef, wait: waitRef, inner: innerRef, more: moreRef, shade: shadeRef, toggle: toggleRef, ring: ringRef, strip: stripRef }}
            pick={pick}
            onPick={setPick}
            playable={playable}
            playSlides={slideClips}
            playOff={playOff}
            watching={clean === 'watch'}
            onWho={onFeeder ? () => onFeeder(post.handle) : undefined}
            onToggle={() => {
              if (!active && !onFocusCard(post, glideTapRef.current)) return;
              // (a cleared card: its reading back, then open)
              if (clean) setClean(null);
              if (!measured) nudge();
              else setRead(!openRef.current);
            }}
            onPlay={togglePlay}
          />
        </div>
      ) : null}

      {/* a phone's card going under the next one (st-sink) */}
      {card ? <span data-depth-dim="" aria-hidden="true" className="pointer-events-none absolute inset-0 z-[6] rounded-[28px] bg-black opacity-0" style={headed ? { top: -head } : undefined} /> : null}

      {row ? (
        <div data-layer="reading" data-reading="" style={{ left: shape.mediaWidth + READING_GAP, top: 0, width: Math.max(0, shape.w - shape.mediaWidth - READING_GAP), height: shape.h }}>
          <RowReading post={post} feeder={feeder} solo={solo} height={shape.h} onWho={onFeeder ? () => onFeeder(post.handle) : undefined} />
        </div>
      ) : null}

      {/* the view being left: its chrome as it was, for the move to hold where it stood while it goes */}
      {chipsOut && leavingShape ? (
        <div data-layer="chips-out" className="pointer-events-none" style={{ left: 0, top: 0, width: leavingShape.w, height: leavingShape.h }}>
          <GridChips post={post} cols={leavingShape.cols} rows={leavingShape.rows} width={leavingShape.w} feeder={feeder} />
        </div>
      ) : null}
      {cardOut && leavingShape ? (
        <div data-layer="chrome-out" className="pointer-events-none" style={{ left: 0, top: 0, width: leavingShape.w, height: leavingShape.h }}>
          <CardChrome post={post} feeder={leavingFeeder ?? feeder} solo={solo} width={leavingShape.w} height={leavingShape.h} standout={standout} date={leavingDate ? groupParts(leavingDate, 'day', istDay()) : dateParts} clear={leavingShape.clear} foot={deckFootOf(leavingShape.w, leavingShape.h, leavingShape.clear ?? 0, leavingShape.lift ?? 0, leavingShape.rise ?? 0, nextMotion())} cover={nextMotion()} />
        </div>
      ) : null}
      {rowOut && leavingShape ? (
        <div
          data-layer="reading-out"
          className="pointer-events-none"
          style={{ left: 0, top: 0, width: Math.max(0, leavingShape.w - leavingShape.mediaWidth - READING_GAP), height: leavingShape.h }}
        >
          <RowReading post={post} feeder={feeder} solo={solo} height={leavingShape.h} />
        </div>
      ) : null}
    </div>
  );
}

export default memo(PostCell);

/* ── a slot whose day hasn't loaded: a still block where the post will be ── */

export const PlaceholderCell = memo(function PlaceholderCell({ cellKey, mode, x, y, w, h, mediaWidth, wide, gone = false, lift = 0 }: {
  cellKey: string;
  mode: FeedMode;
  x: number;
  y: number;
  w: number;
  h: number;
  mediaWidth: number;
  wide: boolean;
  gone?: boolean;
  // a phone's card: its picture drawn this far up, where the post's will be (PostCell)
  lift?: number;
}) {
  const shape: CellShape = { w, h, cols: 1, rows: 1, mediaWidth, wide };
  const frame = frameOf(mode, shape);
  const card = mode === 'today' && !shape.wide;
  const style: CSSProperties = { left: x, top: y, width: shape.w, height: shape.h };
  return (
    <div data-cell={cellKey} data-kind="placeholder" data-card={card ? '' : undefined} data-gone={gone ? '' : undefined} aria-hidden="true" className={cn('st-cell', card && 'rounded-[28px]')} style={style}>
      {card && frame.height < shape.h - 0.5 ? <div className="st-placeholder absolute inset-0 rounded-[28px]" /> : null}
      <div data-layer="frame" className="st-placeholder" style={{ left: 0, top: card ? -lift : 0, width: frame.width, height: frame.height, borderRadius: frame.radius }} />
    </div>
  );
});
