'use client';

/* ─────────────────────────────────────────────────────────────
   DAY BAND — a phone Day's one reading, at the screen's foot over
   the posts (the desktop Day's words, as a band): who, what and
   when of the post in view on one line (its @handle a way to their
   page), then its number and its four reads. It stays where it is
   as the posts go by under it; when the post in view changes only
   what changed turns in its place (RollText: the figures, the %
   gliding after them; the line rolls over), and the strip's glide
   goes to the new read. One ground under it, the same on every
   post: a soft fall to dark at the foot.

   A tap on the post (DayLayer) opens the rest of its reading under
   the number: its counts, its caption, when, the way to it. It is
   one piece on one clock: the whole column (line, number, the
   rest) rises out of the band's foot, the rest coming up through a
   soft edge at the foot, never cut at a line (user, Nov 30: "pop up
   view is missing on mobile… place it much lower"). It opens only
   as tall as it needs, from the band's foot, never from the top.

   Before, every card carried its own reading at its own foot: on
   every swipe the coming card's top covered the number at once and
   its own came up out of the toolbar in the last frames, gradient
   and all, a blink at the foot (user, Nov 29).

   The deck tells it which post is in view (show), never through a
   render of the deck.
   ───────────────────────────────────────────────────────────── */

import { ArrowUpRight } from 'lucide-react';
import { createPortal } from 'react-dom';
import { memo, useCallback, useImperativeHandle, useLayoutEffect, useRef, useState, type CSSProperties, type MouseEvent as ReactMouseEvent, type ReactNode, type Ref } from 'react';
import FeederStoryAvatar from '@/components/feed/FeederStoryAvatar';
import CheckpointStrip, { LineSwap } from '@/components/feed/stream/CheckpointStrip';
import RollText from '@/components/feed/stream/RollText';
import { gainOf, readAt, type PostRead } from '@/components/feed/stream/checkpointPick';
import { formatRate, postedLabel } from '@/components/feed/stream/PostReading';
import { STREAM_CHECKPOINTS, formatCount, formatMultiple, formatTopPercent, groupParts, istDay, relativeTime, withinDay, type StreamCheckpoint, type StreamFeeder, type StreamMediaType, type StreamPost } from '@/lib/feedStream/contract';
import { CARRY_EASE_CSS, reducedMotion } from '@/lib/feedStream/motion';
import { wentUpAt } from '@/lib/postMoment';
import { cn } from '@/lib/utils';

export type DayBandHandle = {
  // the post in view now (its place in the deck: a later place rolls the figures up, an earlier one down)
  show: (post: StreamPost | null, place: number) => void;
  // the rest of its reading, opened or shut (a tap on the post); shut at once by anything that moves the deck
  toggle: () => void;
  shut: () => void;
  open: () => boolean;
  /* the line and the number: where they stand (the layer's px), and hidden while the reel carries a copy of them (DayReel:
     its words fly up out of the band as it opens and back down into it as it lands, never the band's rolling over) */
  words: () => DOMRect | null;
  hide: (on: boolean) => void;
  /* (the floating Day's bar, held: its four reads slid among by the finger, the reading turning to each that landed as the
     finger comes to it (DayStage: a long press on the bar); on, the track lifts) */
  scrub: (on: boolean) => void;
  scrubTo: (fraction: number) => void;
};

// the number's size, and "Top" and the % beside it
const NUMBER = 76;
const TOP_SHARE = 0.36;
const PCT_SHARE = 0.44;
const NO_OPEN = () => undefined;
// the rest comes up through this soft edge at the band's foot (and goes down through it)
const FOOT_FOG = 26;
// opening and shutting: one move on the carry curve
const OPEN_MS = 320;
const SHUT_MS = 240;
/* (floating: the bar goes up and its card comes up under it, a readable move, the way the back button's is: user, Dec 1,
   the pop-up's way in "still horrible… Set everything to same standards as the back button") */
const CALM_OPEN_MS = 660;
const CALM_SHUT_MS = 380;
const KIND: Record<StreamMediaType, string> = { reel: 'Reel', carousel: 'Carousel', image: 'Post', unknown: 'Post' };
// a tap on these is theirs, not the post's
const own = (action?: () => void) => (event: ReactMouseEvent) => {
  event.stopPropagation();
  action?.();
};

function DayBand({ ref, first, place: firstPlace, bottom, fall, feeders, solo, onFeeder, onOpen, calm = false, restHost = null }: {
  ref?: Ref<DayBandHandle>;
  first: StreamPost | null;
  place: number;
  // its foot, up from the layer's (px), and how far up its ground's fall reaches
  bottom: number;
  fall: number;
  feeders: ReadonlyMap<string, StreamFeeder>;
  // the whole feed is one feeder's: what and when alone
  solo: boolean;
  onFeeder?: (handle: string) => void;
  /* the rest of the reading opening or shutting: how far it rises, on what clock (the Day's stage carries its glass up
     into the sheet on the same one) */
  onOpen?: (open: boolean, rise: number, ms: number, moving: boolean) => void;
  /* the floating Day's: the whole reading swapped as one, a quiet crossfade, no row or figure rolling (user, Dec 1: "the
     handle and date shift… too random and all over the place", "on arrival the % number does a random shift") */
  calm?: boolean;
  /* floating: where the rest of the reading stands, apart from the bar (DayStage: its card, moved up under the bar as the
     bar goes up; never grown out of the glass) */
  restHost?: HTMLElement | null;
}) {
  /* (floating, the rest is always the card's, even before the card is there: laid in the column for its first draw, it
     pushed the words down by its height, and the way in measured them there) */
  const apart = calm;
  const apartRef = useRef(apart);
  useLayoutEffect(() => {
    apartRef.current = apart;
  }, [apart]);
  const onOpenRef = useRef(onOpen);
  useLayoutEffect(() => {
    onOpenRef.current = onOpen;
  });
  const [shown, setShown] = useState<{ post: StreamPost | null; place: number }>({ post: first, place: firstPlace });
  // a read picked on the strip, for the post it was picked on
  const [pick, setPick] = useState<{ key: string; checkpoint: StreamCheckpoint } | null>(null);
  const [opened, setOpened] = useState(false);
  const shownRef = useRef(shown);
  useLayoutEffect(() => {
    shownRef.current = shown;
  }, [shown]);
  const colRef = useRef<HTMLDivElement | null>(null);
  const wordsRef = useRef<HTMLDivElement | null>(null);
  const moreRef = useRef<HTMLDivElement | null>(null);
  const openRef = useRef(false);
  const moveRef = useRef<Animation | null>(null);
  // how far the rest stands under the foot while shut (its height)
  /* (apart, its card's height kept as it changes, so opening reads nothing of the page's layout as the move sets off: a
     forced layout there held the move's first frames, probed on the iPhone Dec 1) */
  const restHRef = useRef(0);
  const restOf = () => (apartRef.current && restHRef.current ? restHRef.current : moreRef.current?.offsetHeight ?? 0);
  // (shut, the card is out of sight in its box and takes no touch there; marked hidden, not inert, which restyles it)
  const hideRest = (hidden: boolean) => {
    const more = moreRef.current;
    if (!more) return;
    if (apartRef.current) more.setAttribute('aria-hidden', hidden ? 'true' : 'false');
    else more.inert = hidden;
  };

  // the column to where it stands, shut (its rest under the foot) or open, moving there or put there at once
  const place = useCallback((open: boolean, moving: boolean) => {
    const col = colRef.current;
    if (!col) return;
    // (apart: the column never moves in the bar; the bar and the card move, DayStage)
    if (apartRef.current) {
      moveRef.current?.cancel();
      moveRef.current = null;
      col.style.transform = '';
      return;
    }
    const shutAt = `translate3d(0px, ${restOf()}px, 0px)`;
    const openAt = 'translate3d(0px, 0px, 0px)';
    const to = open ? openAt : shutAt;
    const from = getComputedStyle(col).transform;
    moveRef.current?.cancel();
    moveRef.current = null;
    col.style.transform = to;
    if (!moving || reducedMotion()) return;
    // (the sheet the rest stands on is the Day's stage's to draw in and out, on this clock: onOpen)
    const move = col.animate([{ transform: from === 'none' ? (open ? shutAt : openAt) : from }, { transform: to }], { duration: open ? OPEN_MS : SHUT_MS, easing: CARRY_EASE_CSS });
    moveRef.current = move;
  }, []);

  const setOpen = useCallback((open: boolean, moving = true) => {
    if (openRef.current === open) return;
    openRef.current = open;
    const apartNow = apartRef.current;
    /* (apart, nothing is redrawn or restyled as the move sets off, or its first frame waits on it: filmed Dec 1, a 65 ms
       stall right as the card came up. Nothing of the band's reads its open state then; the card takes touches once up) */
    if (!apartNow) setOpened(open);
    const ms = apartNow ? (open ? CALM_OPEN_MS : CALM_SHUT_MS) : open ? OPEN_MS : SHUT_MS;
    onOpenRef.current?.(open, restOf(), ms, moving && !reducedMotion());
    hideRest(!open);
    place(open, moving);
  }, [place]);

  useImperativeHandle(ref, () => ({
    show: (post, at) => {
      setShown((was) => (was.post?.key === post?.key && was.place === at ? was : { post, place: at }));
      // (another post: its reading starts shut)
      if (openRef.current) setOpen(false, false);
    },
    toggle: () => setOpen(!openRef.current),
    shut: () => setOpen(false),
    open: () => openRef.current,
    words: () => wordsRef.current?.getBoundingClientRect() ?? null,
    hide: (on) => {
      if (wordsRef.current) wordsRef.current.style.visibility = on ? 'hidden' : '';
    },
    scrub: (on) => {
      if (!on) wordsRef.current?.querySelectorAll('.sd-ck-cell[data-under]').forEach((cell) => cell.removeAttribute('data-under'));
    },
    scrubTo: (fraction) => {
      const now = shownRef.current.post;
      if (!now) return;
      // (the read under the finger, or the last that landed before it: a read to come can't be shown)
      const at = Math.max(0, Math.min(STREAM_CHECKPOINTS.length - 1, Math.floor(fraction * STREAM_CHECKPOINTS.length)));
      wordsRef.current?.querySelectorAll('.sd-ck').forEach((row) => row.querySelectorAll('.sd-ck-cell').forEach((cell, index) => cell.toggleAttribute('data-under', index === at)));
      const landed = STREAM_CHECKPOINTS.slice(0, at + 1).filter((checkpoint) => now.results.some((result) => result.checkpoint === checkpoint));
      const checkpoint = landed[landed.length - 1];
      if (checkpoint) setPick((was) => (was && was.key === now.key && was.checkpoint === checkpoint ? was : { key: now.key, checkpoint }));
    },
  }), [setOpen]);

  const post = shown.post;
  // (the rest's height changes with the post: shut, the column stands with its number on the foot whatever it is)
  useLayoutEffect(() => {
    hideRest(!openRef.current);
    if (!openRef.current) place(false, false);
    // (and again once its card is there: the column laid before it, pushed down by a rest that is no longer in it, came back)
  }, [post?.key, pick, place, apart, restHost]);
  // (apart: the card's height as it is drawn, read by the browser's own observer, off any move)
  const hasPost = post != null;
  useLayoutEffect(() => {
    const more = moreRef.current;
    if (!apart || !hasPost || !more || typeof ResizeObserver === 'undefined') return;
    const watch = new ResizeObserver((entries) => {
      const box = entries[0]?.borderBoxSize?.[0];
      if (box) restHRef.current = box.blockSize;
    });
    watch.observe(more);
    return () => watch.disconnect();
  }, [apart, hasPost, restHost]);

  const read = post ? readAt(post, pick && pick.key === post.key ? pick.checkpoint : null) : null;
  const measured = read?.topPercent != null && Number.isFinite(read.topPercent);
  // (a later read rolls up, an earlier down; a post further on, up)
  const at = shown.place * 8 + (read?.order ?? 0);
  const feeder = post ? feeders.get(post.handle) ?? null : null;
  const wentUp = post ? wentUpAt(post.postedAt, post.url) : '';
  // its counts at the read shown: each a number over what it counts, and what it gained since the read before
  const figures = post && read
    ? [
        post.likes != null ? { key: 'likes', value: formatCount(read.likes), label: read.likes === 1 ? 'like' : 'likes', gain: gainOf(read.likes, read.before?.likes) } : null,
        post.comments != null ? { key: 'comments', value: formatCount(read.comments), label: read.comments === 1 ? 'comment' : 'comments', gain: gainOf(read.comments, read.before?.comments) } : null,
        post.engagementRate != null ? { key: 'er', value: formatRate(read.engagementRate), label: 'engagement', gain: null } : null,
        post.multiple != null ? { key: 'usual', value: formatMultiple(read.multiple), label: 'vs usual', gain: null } : null,
      ].filter((figure): figure is { key: string; value: string; label: string; gain: string | null } => figure != null)
    : [];
  const when = post ? postedLabel(wentUp) : null;
  // (apart, on its card: the counts the bar leaves out; how far each came since the read before)
  const details = post && read
    ? [
        post.likes != null ? { key: 'likes', label: 'Likes', value: formatCount(read.likes), gain: gainOf(read.likes, read.before?.likes) } : null,
        post.comments != null ? { key: 'comments', label: 'Comments', value: formatCount(read.comments), gain: gainOf(read.comments, read.before?.comments) } : null,
        post.engagementRate != null ? { key: 'er', label: 'Engagement', value: formatRate(read.engagementRate), gain: null } : null,
      ].filter((figure): figure is { key: string; label: string; value: string; gain: string | null } => figure != null)
    : [];
  const toFeeder = post && onFeeder && !solo ? () => onFeeder(post.handle) : undefined;

  return (
    <div
      data-day-band=""
      data-open={opened ? '' : undefined}
      className="st-day-band pointer-events-none absolute inset-x-0 bottom-0"
      style={{ '--st-band-foot': `${bottom}px`, '--st-band-fall': `${fall}px`, '--st-band-fog': `${FOOT_FOG}px` } as CSSProperties}
    >
      {/* (the column stands in a box as tall as the screen, its foot soft at the band's: the rest rises through it) */}
      <div className="st-day-band-clip pointer-events-none absolute inset-x-0 bottom-0">
        <div ref={colRef} className="st-day-band-col absolute inset-x-0 px-4" style={{ bottom }}>
          {/* the sheet the whole reading stands on while it is open (the Day's stage: dayStage.css), there only then */}
          {apart ? null : <span aria-hidden="true" className="st-day-band-sheet pointer-events-none absolute inset-x-0 -bottom-[240px] -top-[18px]" />}
          {post ? (
            <div className="relative">
              {/* who, what and when, and the number; the strip beside them (only the @handle and the strip take a touch) */}
              <div className="relative">
                {/* (the line runs the band's whole width, as the reel's copy of it does; the strip beside the number) */}
                <div ref={wordsRef} className="min-w-0">
                  {calm ? (
                    <RowSwap id={post.key} order={at} className="st-read-swap">
                      <DayInstrument post={post} read={read} feeder={feeder} solo={solo} onFeeder={toFeeder} />
                    </RowSwap>
                  ) : (
                    <DayWords post={post} read={read} at={at} feeder={feeder} solo={solo} onFeeder={toFeeder} />
                  )}
                </div>
                {calm ? null : <span className="st-band-strip pointer-events-auto absolute bottom-0 right-0">
                  {/* (one strip for every post: its glide goes to the new post's read, never rebuilt and popped in) */}
                  <CheckpointStrip
                    post={post}
                    at={measured ? read?.checkpoint ?? null : null}
                    topPercent={measured ? read?.topPercent ?? null : null}
                    onPick={(checkpoint) => setPick({ key: post.key, checkpoint })}
                    onOpen={NO_OPEN}
                  />
                </span>}
              </div>
              {/* the rest: under the foot while shut */}
              {apart ? null : (
                <div ref={moreRef} className="st-band-more pointer-events-auto relative flex flex-col gap-3.5 pt-5" onClick={(event) => event.stopPropagation()}>
                  <span aria-hidden="true" className="st-day-band-ground pointer-events-none absolute -inset-x-4 -bottom-[240px] top-0" />
                  {figures.length ? (
                    <span className="relative grid min-w-0" style={{ gridTemplateColumns: `repeat(${figures.length}, minmax(0, 1fr))` }}>
                      {figures.map((figure, index) => (
                        <span key={figure.key} className={cn('flex min-w-0 flex-col', index && 'border-l border-white/[0.16] pl-3')}>
                          <RollText value={figure.value} at={read?.order ?? 0} className="w-fit text-[19px] font-black leading-none tracking-[-0.04em] tabular-nums text-white" />
                          <span className="mt-[3px] truncate text-[11px] font-medium leading-[14px] text-white/60">{figure.label}</span>
                          <LineSwap id={`${read?.checkpoint}:${figure.gain ?? ''}`} className="mt-0.5 h-[14px] text-[11px] font-bold leading-[14px] tabular-nums text-white/85">{figure.gain ?? ' '}</LineSwap>
                        </span>
                      ))}
                    </span>
                  ) : null}
                  {post.caption ? <span className="relative line-clamp-4 block whitespace-pre-line break-words text-[14px] font-medium leading-[1.45] text-white/[0.86]">{post.caption}</span> : null}
                  <span className="relative flex flex-wrap items-center justify-between gap-x-3 gap-y-2.5">
                    {when ? <span className="text-[12px] font-medium leading-tight text-white/60">{when}</span> : null}
                    {post.url ? (
                      <a
                        href={post.url}
                        target="_blank"
                        rel="noopener noreferrer"
                        onClick={own()}
                        className="group/ig inline-flex h-10 shrink-0 items-center gap-2 rounded-full bg-white pl-4 pr-3.5 text-[13px] font-bold text-[#0b0b0f] outline-none transition-transform duration-150 ease-out [-webkit-tap-highlight-color:transparent] active:scale-[0.97] focus-visible:ring-2 focus-visible:ring-white/80"
                      >
                        Open on Instagram
                        <ArrowUpRight aria-hidden="true" className="h-4 w-4" strokeWidth={2.4} />
                      </a>
                    ) : null}
                  </span>
                </div>
              )}
            </div>
          ) : null}
        </div>
      </div>
      {apart && restHost && post ? createPortal(
        /* the rest of the reading on its card: its counts (a reel's views first, the day there are any), what it said, and the
           way to it on Instagram */
        <div ref={moreRef} className="sd-detail-body" onClick={(event) => event.stopPropagation()}>
          {details.length ? (
            <span className="sd-detail-figs" style={{ gridTemplateColumns: `repeat(${details.length}, minmax(0, 1fr))` }}>
              {details.map((figure) => (
                <span key={figure.key} className="sd-detail-fig">
                  <span className="sd-ins-lab">{figure.label}</span>
                  <span className="sd-detail-v">{figure.value}</span>
                  <span className="sd-detail-gain">{figure.gain ?? '\u00a0'}</span>
                </span>
              ))}
            </span>
          ) : null}
          {post.caption ? <span className="sd-detail-cap">{post.caption}</span> : null}
          <span className="sd-detail-foot">
            {when ? <span className="sd-detail-when">{when}</span> : <span />}
            {post.url ? (
              <a href={post.url} target="_blank" rel="noopener noreferrer" onClick={own()} className="sd-detail-ig">
                Open on Instagram
                <ArrowUpRight aria-hidden="true" className="h-4 w-4" strokeWidth={2.6} />
              </a>
            ) : null}
          </span>
        </div>,
        restHost,
      ) : null}
    </div>
  );
}

export default memo(DayBand);

/* A row swapped whole, in place: the old one rolls out as the new one rolls in, stacked in one cell, so nothing beside
   them is pushed about (a row of separate swaps held both widths for a moment, then shrank, and everything after slid
   sideways, user Nov 30). The same row again stays where it is, only what changes inside it (a number's figures) rolling
   in place. A later post rolls up, an earlier one down */
export function RowSwap({ id, order, children, className }: { id: string; order: number; children: ReactNode; className?: string }) {
  const [shown, setShown] = useState<{ id: string; node: ReactNode; previous: ReactNode; turn: number; order: number; dir: number }>({ id, node: children, previous: null, turn: 0, order, dir: 1 });
  if (shown.id !== id) setShown({ id, node: children, previous: shown.node, turn: shown.turn + 1, order, dir: order < shown.order ? -1 : 1 });
  const clear = (turn: number) => setShown((now) => (now.turn === turn ? { ...now, previous: null } : now));
  return (
    <span className={cn('relative grid min-w-0', className)}>
      {shown.previous !== null ? (
        <span key={`out:${shown.turn}`} aria-hidden="true" inert data-dir={shown.dir} className="sd-row-out pointer-events-none col-start-1 row-start-1 min-w-0" onAnimationEnd={() => clear(shown.turn)}>
          {shown.previous}
        </span>
      ) : null}
      <span key={`in:${shown.turn}`} data-dir={shown.dir} className={cn('col-start-1 row-start-1 min-w-0', shown.turn ? 'sd-row-in' : null)}>
        {children}
      </span>
    </span>
  );
}

/* who, what and when on one line (the @handle a way to their page, when there is one), and the number under it: the
   band's, and the reel's copy of it, the same type, so the one hands over to the other in place (DayReel) */
export function DayWords({ post, read, at, feeder, solo, onFeeder, plain = false }: {
  post: StreamPost;
  read: PostRead | null;
  // the number's roll (RollText): a later place rolls it up
  at: number;
  feeder: StreamFeeder | null;
  solo: boolean;
  onFeeder?: () => void;
  // (swapped whole by the band: its rows and figures simply drawn, nothing of their own rolling)
  plain?: boolean;
}) {
  const measured = read?.topPercent != null && Number.isFinite(read.topPercent);
  const value = measured && read ? formatTopPercent(read.topPercent as number).slice(0, -1) : '';
  const wentUp = wentUpAt(post.postedAt, post.url);
  const fresh = withinDay(wentUp);
  const parts = post.day ? groupParts(post.day, 'day', istDay()) : null;
  const day = parts ? (parts.kicker === 'Today' || parts.kicker === 'Yesterday' ? parts.kicker : parts.title) : null;
  const told = [KIND[post.mediaType], day].filter(Boolean).join(' · ');
  const face = (
    <span className="st-band-face relative h-6 w-6 shrink-0 overflow-hidden rounded-full shadow-[0_0_0_1px_rgba(255,255,255,0.24)]">
      <FeederStoryAvatar feeder={feeder ?? { handle: post.handle, profilePicUrl: null }} className="text-[10px]" loading="eager" />
    </span>
  );
  return (
    <>
      {/* who, what and when: one row, swapped whole only when any of it changes (another feeder, kind, day or age) */}
      <Swap plain={plain} id={`${post.handle}|${told}|${fresh ? relativeTime(wentUp) : ''}`} order={at} className="st-band-line mb-2.5">
        <span className="flex min-w-0 items-center gap-2 text-[13px] leading-tight [text-shadow:0_1px_2px_rgb(0_0_0/0.35)]">
          {solo ? null : onFeeder ? (
            <button
              type="button"
              onClick={own(onFeeder)}
              aria-label={`Open @${post.handle}'s page`}
              className="pointer-events-auto flex min-w-0 shrink items-center gap-2 rounded-full outline-none [-webkit-tap-highlight-color:transparent] active:opacity-70 focus-visible:ring-2 focus-visible:ring-white/80"
            >
              {face}
              <span className="min-w-0 truncate font-bold text-white">@{post.handle}</span>
            </button>
          ) : (
            <span className="flex min-w-0 shrink items-center gap-2">
              {face}
              <span className="min-w-0 truncate font-bold text-white">@{post.handle}</span>
            </span>
          )}
          <span className="min-w-0 shrink truncate font-medium text-white/70">{solo ? told : `· ${told}`}</span>
          {fresh ? <span className="shrink-0 rounded-full bg-[var(--fm-accent)] px-2 py-[3px] text-[11px] font-bold leading-none text-white [text-shadow:none]">{relativeTime(wentUp)}</span> : null}
        </span>
      </Swap>
      {/* the number: Top % rolls its figures in place from post to post; to or from Measuring, the row swaps whole */}
      <Swap plain={plain} id={measured ? 'top' : 'measuring'} order={at} className="st-band-number">
        {measured ? (
          <span data-rank="" className="flex items-baseline whitespace-nowrap font-black leading-none text-white">
            <span className="mr-[0.16em] tracking-[-0.03em] text-white/70" style={{ fontSize: Math.round(NUMBER * TOP_SHARE) }}>Top</span>
            {plain ? (
              <span className="st-roll inline-flex items-baseline -mb-[0.12em] -mt-[0.1em] leading-none tracking-[-0.05em] tabular-nums" style={{ fontSize: NUMBER }}>
                {value}
                <span className="ml-[0.04em]" style={{ fontSize: Math.round(NUMBER * PCT_SHARE) }}>%</span>
              </span>
            ) : (
              <RollText
                value={value}
                at={at}
                className="-mb-[0.12em] -mt-[0.1em] leading-none tracking-[-0.05em] tabular-nums"
                style={{ fontSize: NUMBER }}
                after={<span className="ml-[0.04em]" style={{ fontSize: Math.round(NUMBER * PCT_SHARE) }}>%</span>}
              />
            )}
          </span>
        ) : (
          <span className="st-band-wait flex items-center gap-2 text-[30px] font-black leading-none tracking-[-0.03em] text-white">
            <span aria-hidden="true" className="h-2 w-2 rounded-full bg-[var(--fm-accent)]" />
            Measuring
          </span>
        )}
      </Swap>
    </>
  );
}

/* the floating Day's bar as one instrument, the same on every post (user, Dec 1: "a bold beautiful design… with the Liquid
   Glass"; then "keep the top % biggest and multiple rather than squeezing every metric upfront"): who and when on one line,
   the Top % as its hero with how many times its usual beside it, and its four reads as one bold control along its foot,
   the read shown a red block with its name in white that glides from read to read. The number rolls with it, up to a
   later read, down to an earlier. A read that hasn't come yet says when it will. The counts are on its card (DayStage) */
const FIRST_READ_H = 24;
/* (the red block's glide to the read picked: started by script from where it stands, a still beat first inside its own
   keyframes (the iPhone's ~77 ms frame that hands a move over never eats the start of it, probed Dec 1), then 400 ms on
   the sheet's curve; never a transition, whose start that frame ate) */
const CK_LEAD = 110;
const CK_MS = 400;
const CK_EASE = 'cubic-bezier(0.32, 0.72, 0, 1)';
const thumbAt = (index: number) => `translate3d(calc(${index * 100}% + ${index * 4}px), 0px, 0px)`;
const namesAt = (index: number) => `translate3d(calc(${index * -25}% - ${index}px), 0px, 0px)`;
// (each read's hour after the post went up: the next one's block fills with the time to it)
const READ_AT_H: Record<StreamCheckpoint, number> = { D1: 24, D3: 72, D7: 168, D21: 504 };
const hoursSince = (iso: string) => (Date.now() - Date.parse(iso)) / 3_600_000;
function DayInstrument({ post, read, feeder, solo, onFeeder }: {
  post: StreamPost;
  read: PostRead | null;
  feeder: StreamFeeder | null;
  solo: boolean;
  onFeeder?: () => void;
}) {
  const measured = read?.topPercent != null && Number.isFinite(read.topPercent);
  const value = measured && read ? formatTopPercent(read.topPercent as number).slice(0, -1) : '';
  const multiple = measured && read?.multiple != null && Number.isFinite(read.multiple) ? formatMultiple(read.multiple).slice(0, -1) : null;
  const wentUp = wentUpAt(post.postedAt, post.url);
  const fresh = withinDay(wentUp);
  const parts = post.day ? groupParts(post.day, 'day', istDay()) : null;
  const day = parts ? (parts.kicker === 'Today' || parts.kicker === 'Yesterday' ? parts.kicker : parts.title) : null;
  // (not read yet: the hours to its first read, a day after it went up; its age and these always a day together)
  const hoursUp = wentUp ? hoursSince(wentUp) : null;
  const toFirst = hoursUp != null && Number.isFinite(hoursUp) ? Math.max(1, FIRST_READ_H - Math.round(hoursUp)) : null;
  const landed = new Set(post.results.map((result) => result.checkpoint));
  /* (the next read to come, the one after the last that landed, its block filled with how far the post has come to it: on
     every post, user Dec 1: "i also liked the half filled bars to indicate probable time before next checkpoint") */
  const lastIn = STREAM_CHECKPOINTS.reduce((last, checkpoint, index) => (landed.has(checkpoint) ? index : last), -1);
  const next = lastIn + 1 < STREAM_CHECKPOINTS.length ? lastIn + 1 : -1;
  const fromH = next > 0 ? READ_AT_H[STREAM_CHECKPOINTS[next - 1]] : 0;
  const nextShare = next >= 0 && hoursUp != null && Number.isFinite(hoursUp) ? Math.max(0.04, Math.min(1, (hoursUp - fromH) / (READ_AT_H[STREAM_CHECKPOINTS[next]] - fromH))) : 0;
  const at = measured && read?.checkpoint ? STREAM_CHECKPOINTS.indexOf(read.checkpoint) : -1;
  const roll = read?.checkpoint ?? 'none';
  const thumbRef = useRef<HTMLSpanElement | null>(null);
  const namesRef = useRef<HTMLSpanElement | null>(null);
  const wasAtRef = useRef(at);
  useLayoutEffect(() => {
    const was = wasAtRef.current;
    wasAtRef.current = at;
    const thumb = thumbRef.current;
    const names = namesRef.current;
    if (was === at || was < 0 || at < 0 || !thumb || !names || reducedMotion()) return;
    // (from where it stands: mid-glide, where the glide has it)
    const midway = thumb.getAnimations().some((move) => move.playState === 'running');
    const thumbFrom = midway ? getComputedStyle(thumb).transform : thumbAt(was);
    const namesFrom = midway ? getComputedStyle(names).transform : namesAt(was);
    thumb.getAnimations().forEach((move) => move.cancel());
    names.getAnimations().forEach((move) => move.cancel());
    const total = CK_LEAD + CK_MS;
    const lead = CK_LEAD / total;
    const timing = { duration: total, easing: 'linear' };
    thumb.animate([{ transform: thumbFrom, offset: 0 }, { transform: thumbFrom, offset: lead, easing: CK_EASE }, { transform: thumbAt(at), offset: 1 }], timing);
    names.animate([{ transform: namesFrom, offset: 0 }, { transform: namesFrom, offset: lead, easing: CK_EASE }, { transform: namesAt(at), offset: 1 }], timing);
  }, [at]);
  const face = (
    <span className="sd-ins-face">
      <FeederStoryAvatar feeder={feeder ?? { handle: post.handle, profilePicUrl: null }} className="text-[9px]" loading="eager" />
    </span>
  );
  return (
    <span className="sd-ins">
      <span className="sd-ins-meta">
        {solo ? null : onFeeder ? (
          <button type="button" onClick={own(onFeeder)} aria-label={`Open @${post.handle}'s page`} className="sd-ins-who pointer-events-auto">
            {face}
            <span className="sd-ins-handle">@{post.handle}</span>
          </button>
        ) : (
          <span className="sd-ins-who">
            {face}
            <span className="sd-ins-handle">@{post.handle}</span>
          </span>
        )}
        <span className="sd-ins-tag">
          {KIND[post.mediaType]}
          {fresh ? (
            <>
              {' · '}
              <b>{relativeTime(wentUp)}</b>
            </>
          ) : day ? ` · ${day}` : null}
        </span>
      </span>
      <span className="sd-ins-main">
        {/* (the number set as the tile's tag is, to the px: the tag that flies up into it lands on it exactly) */}
        <span className="sd-ins-hero st-band-number">
          {measured ? (
            <>
              <span className="sd-ins-pre">Top</span>
              <RowSwap id={roll} order={read?.order ?? 0} className="sd-roll">
                <span className="sd-ins-num st-roll" data-rank="">
                  {value}
                  <small>%</small>
                </span>
              </RowSwap>
            </>
          ) : toFirst != null && toFirst <= FIRST_READ_H ? (
            <>
              <span className="sd-ins-pre">D1 in</span>
              <span className="sd-ins-num">
                {toFirst}
                <small>h</small>
              </span>
            </>
          ) : (
            <>
              <span className="sd-ins-pre">Top</span>
              <span className="sd-ins-num">—</span>
            </>
          )}
        </span>
        {multiple ? (
          <span className="sd-ins-multi">
            <RowSwap id={roll} order={read?.order ?? 0} className="sd-roll">
              <span className="sd-ins-x">
                {multiple}
                <small>×</small>
              </span>
            </RowSwap>
            <span className="sd-ins-post">usual</span>
          </span>
        ) : null}
      </span>
      <span className="sd-ins-track sd-ck" aria-hidden="true">
        {STREAM_CHECKPOINTS.map((checkpoint, index) => (
          <span key={checkpoint} className="sd-ck-cell" data-off={landed.has(checkpoint) ? undefined : ''}>
            {index === next && nextShare > 0 ? <i className="sd-ck-fill" style={{ '--sd-fill': nextShare.toFixed(3) } as CSSProperties} /> : null}
            <b>{checkpoint}</b>
          </span>
        ))}
        {/* (the read shown: one red block over its cell, its name in white, gliding to the next one picked; the white names
            ride inside it the other way, so the white is only ever where the red is. Its place set on it directly, never
            through a custom property: a transition then always runs) */}
        {at >= 0 ? (
          <span ref={thumbRef} className="sd-ck-thumb" style={{ transform: thumbAt(at) }}>
            <span ref={namesRef} className="sd-ck-row" style={{ transform: namesAt(at) }}>
              {STREAM_CHECKPOINTS.map((checkpoint) => (
                <b key={checkpoint}>{checkpoint}</b>
              ))}
            </span>
          </span>
        ) : null}
      </span>
    </span>
  );
}

// a row swapped in place (RowSwap), or, plain, simply drawn: the band swaps the whole reading round it
function Swap({ plain, id, order, className, children }: { plain: boolean; id: string; order: number; className?: string; children: ReactNode }) {
  if (plain) return <span className={cn('relative grid min-w-0', className)}>{children}</span>;
  return (
    <RowSwap id={id} order={order} className={className}>
      {children}
    </RowSwap>
  );
}
