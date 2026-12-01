'use client';

/* ─────────────────────────────────────────────────────────────
   DAY REEL — a phone's quick scroll through the Day (nextMotion).

   A long press on a post opens it, and it lives while that finger
   stays down. The post shrinks out of its cover into a big preview
   (its rank in bold, who and when under it), and the feed's posts
   stand in a column at the screen's right edge, the post in view
   level with the preview's middle. From wherever the press began,
   the finger moving down runs the column on down the feed (older
   posts), up runs it back up (newer), the further the quicker, and
   back to where it began it stops. Each post swells as it passes
   the middle (a Mac dock's magnification); the preview and its
   words roll to the one there. Letting go lands on that post: it
   grows back into its cover.

   Only transform and opacity move: the column's few thumbnails set
   from one loop while it runs, the preview on WAAPI. Nothing is
   blurred. A phone's only (a wide window's Day has its rail).

   Its words are the band's (DayWords, the same type): they lift
   out of the band as the reel opens and ride under the preview,
   the number rolling as the column runs, and go back down into the
   band as it lands, the band's own shown only then (user, Nov 30:
   "transition to top % is very flashy and jittery": the band's
   number had rolled across posts and its line popped in after).

   Days are what it runs through (user, Nov 30: "people can scroll
   last friday or 8 days back rather than just seeing a strip
   endlessly"): each day's first post has its weekday and date
   beside it in the column, the day on the line stands over the
   preview (Friday, 28 Nov · 3 days ago), and from a little way
   out the finger's pace is days, not posts: the column glides
   from one day's first post to the next.
   ───────────────────────────────────────────────────────────── */

import { useCallback, useEffect, useLayoutEffect, useRef, useState } from 'react';
import { flushSync } from 'react-dom';
import { DayWords, RowSwap, type DayBandHandle } from '@/components/feed/stream/DayBand';
import { readAt } from '@/components/feed/stream/checkpointPick';
import { DAY_REEL_EVENT, type DayReelDetail } from '@/lib/feedStream/nextMotion';
import { dayLabel, istDay, isWinner, type StreamFeeder, type StreamPost } from '@/lib/feedStream/contract';
import { steady } from '@/components/feed/stream/dayMove';
import { CARRY_EASE_CSS, reducedMotion } from '@/lib/feedStream/motion';

export type ReelRect = { x: number; y: number; w: number; h: number };

type DayReelProps = {
  // the feed's posts, by place (a day not loaded yet: null, a plain block in the column)
  count: number;
  postAt: (index: number) => StreamPost | null;
  // the day each place is in (known for days not loaded yet too; without it, the post's own, when loaded)
  dayAt?: (index: number) => string | null;
  // the post in view as it opened, its picture on screen then (the layer's px) and shape (height over width), and where
  // the press began (the screen's y)
  at: number;
  from: ReelRect;
  ratio: number;
  anchor: number;
  // the layer's width, and the room on it clear of the clock and the screen's foot (its px)
  width: number;
  safeTop: number;
  safeBottom: number;
  // a place the column has run to whose day isn't loaded (load round it)
  onNear: (index: number) => void;
  // the band its words lift out of and go back into, and who the posts are by
  band: DayBandHandle | null;
  feeders: ReadonlyMap<string, StreamFeeder>;
  solo: boolean;
  // the deck put on a post: where its picture stands then (null: not drawn), for the preview to grow into
  jump: (index: number) => Promise<{ rect: ReelRect; ratio: number } | null>;
  onDone: () => void;
  /* armed: laid and its pictures decoding, unseen, while a press is still only holding (DayStage), so the long press
     opens one already built: mounted at the press, its first frame took 105ms (filmed Nov 30). Opens as it turns false */
  armed?: boolean;
};

// the column: each post's thumbnail (4:5), the room between, and its distance from the screen's right edge
const ITEM_W = 64;
const ITEM_H = 80;
const ITEM_GAP = 10;
const PITCH = ITEM_H + ITEM_GAP;
const EDGE = 14;
// the swell on the line: how much larger the post on it stands, and how many posts either side it reaches
const SWELL = 0.62;
const REACH = 1.8;
// the thumbnails drawn either side of the line (the rest are off screen)
const SLOTS = 9;
// the pace: the finger's way from where the press began sets how quickly the column runs (none within DEAD of it; the
// most, PACE posts a second, from TRAVEL on), easing in so a little is slow
const DEAD = 14;
const TRAVEL = 150;
const PACE = 4;
const PACE_CURVE = 1.6;
/* ...from this share of TRAVEL on, the pace is days: this many a second there, rising to the most at TRAVEL; the column
   glides to each day's first post (its way there eased over about GLIDE_MS) */
const DAY_FROM = 0.6;
const DAY_PACE_LEAST = 1.2;
const DAY_PACE_MOST = 3.4;
const GLIDE_MS = 70;
// the day over the preview: its two lines' height and the room under them
const WHEN_H = 52;
const WHEN_GAP = 12;
// the preview: its room from the column, and the words under it (its corners: stream.css .dr-pic)
const PREVIEW_GAP = 46;
const WORDS = 104;
// (the finger's pace, not the app's tempo: user Nov 30, the Day is browsed quickly)
const OPEN_MS = 320;
const CLOSE_MS = 320;
const ROLL_MS = 180;
const SETTLE_MS = 120;

/* Each move's first pose held this long inside its own keyframes before it moves: WebKit shows a new move's first frame
   late and skipped its start (the cover jumping into the preview, the preview into the cover) */
const LEAD_MS = 90;
// the thumbnails decoded ahead of the column, this many either side of the post on its line
const WARM_AHEAD = SLOTS + 10;

const clampTo = (value: number, low: number, high: number) => Math.max(low, Math.min(high, value));
const ease = (t: number) => 1 - (1 - t) ** 3;

// the swell's shape (1 on the line, 0 from REACH on) and its integral (how far it pushes the posts past it apart)
const bump = (d: number) => (Math.abs(d) >= REACH ? 0 : (Math.cos((Math.PI * d) / REACH) + 1) / 2);
function pushed(d: number) {
  const u = Math.min(Math.abs(d), REACH);
  return Math.sign(d) * (u / 2 + (REACH / (2 * Math.PI)) * Math.sin((Math.PI * u) / REACH));
}

/* a day as the reel says it: its name (Today, Yesterday, the weekday) and its date with how long ago */
function whenOf(day: string | null): { name: string; date: string; short: string; num: string } | null {
  if (!day) return null;
  const today = istDay();
  const label = dayLabel(day, today);
  const [y1, m1, d1] = today.split('-').map(Number);
  const [y2, m2, d2] = day.split('-').map(Number);
  const ago = Math.round((Date.UTC(y1, m1 - 1, d1) - Date.UTC(y2, m2 - 1, d2)) / 86_400_000);
  const name = label.long === 'Today' || label.long === 'Yesterday' ? label.long : FULL_DAYS[label.weekday] ?? label.weekday;
  const date = `${label.date} ${label.month}`;
  return { name, date: ago >= 2 ? `${date} · ${ago} days ago` : date, short: label.weekday.toUpperCase(), num: String(label.date) };
}
const FULL_DAYS: Record<string, string> = { Sun: 'Sunday', Mon: 'Monday', Tue: 'Tuesday', Wed: 'Wednesday', Thu: 'Thursday', Fri: 'Friday', Sat: 'Saturday' };

export default function DayReel({ count, postAt, dayAt, at, from, ratio, anchor, width, safeTop, safeBottom, onNear, band, feeders, solo, jump, onDone, armed = false }: DayReelProps) {
  // the box the preview stands in (its picture drawn whole in it, left and foot aligned), and the line through its middle
  const columnLeft = width - EDGE - ITEM_W;
  const boxW = Math.max(120, columnLeft - PREVIEW_GAP - 16);
  const boxH = Math.max(140, Math.min(boxW * 1.6, safeBottom - safeTop - WORDS - WHEN_H - WHEN_GAP - 16));
  const boxTop = Math.round(safeTop + WHEN_H + WHEN_GAP + (safeBottom - safeTop - WHEN_H - WHEN_GAP - boxH - WORDS) / 2);
  const line = boxTop + boxH / 2;
  const pictureIn = useCallback((r: number): ReelRect => {
    const shape = clampTo(r || 1.25, 0.5, 2);
    const w = shape > boxH / boxW ? boxH / shape : boxW;
    const h = w * shape;
    return { x: 16, y: boxTop + boxH - h, w, h };
  }, [boxH, boxTop, boxW]);

  const rootRef = useRef<HTMLDivElement | null>(null);
  const groundRef = useRef<HTMLDivElement | null>(null);
  const boxRef = useRef<HTMLDivElement | null>(null);
  const wordsRef = useRef<HTMLDivElement | null>(null);
  const columnRef = useRef<HTMLDivElement | null>(null);
  const slotsRef = useRef<HTMLDivElement[]>([]);
  const daysRef = useRef<HTMLSpanElement[]>([]);
  const whenRef = useRef<HTMLDivElement | null>(null);
  const dayAtRef = useRef<(index: number) => string | null>(() => null);
  dayAtRef.current = dayAt ?? ((index: number) => postAt(index)?.day ?? null);
  // where the column stands (the place on the line, fractional), and the post shown
  const posRef = useRef(at);
  const hotRef = useRef(at);
  const [hot, setHot] = useState(at);
  const leavingRef = useRef(false);
  const postAtRef = useRef(postAt);
  postAtRef.current = postAt;

  /* ── the column, drawn from the place on the line ── */
  const slotIndex = useRef<number[]>([]);
  // (the post on the line last time the pictures round it were decoded ahead)
  const warmBase = useRef<number | null>(null);
  const draw = useCallback(() => {
    const pos = posRef.current;
    const base = Math.round(pos);
    if (warmBase.current !== base) {
      warmBase.current = base;
      for (let index = Math.max(0, base - WARM_AHEAD); index <= Math.min(count - 1, base + WARM_AHEAD); index += 1) warmPicture(postAtRef.current(index)?.thumbnailUrl);
    }
    slotsRef.current.forEach((slot, k) => {
      const index = base - SLOTS + k;
      const mark = daysRef.current[k];
      if (index < 0 || index >= count) {
        slot.style.visibility = 'hidden';
        if (mark) mark.style.visibility = 'hidden';
        slotIndex.current[k] = -1;
        return;
      }
      slot.style.visibility = '';
      if (slotIndex.current[k] !== index) {
        slotIndex.current[k] = index;
        const post = postAtRef.current(index);
        const img = slot.firstElementChild as HTMLImageElement | null;
        if (img) {
          const src = post?.thumbnailUrl ?? '';
          if (img.getAttribute('src') !== src) {
            if (src) img.src = src;
            else img.removeAttribute('src');
          }
        }
        slot.toggleAttribute('data-win', Boolean(post && isWinner(post.topPercent)));
        slot.toggleAttribute('data-blank', !post?.thumbnailUrl);
        // (a day's first post: its weekday and date beside it)
        if (mark) {
          const day = dayAtRef.current(index);
          const first = Boolean(day) && (index === 0 || dayAtRef.current(index - 1) !== day);
          const when = first ? whenOf(day) : null;
          mark.dataset.on = when ? '1' : '';
          if (when) {
            (mark.firstElementChild as HTMLElement).textContent = when.short;
            (mark.lastElementChild as HTMLElement).textContent = when.num;
          }
        }
      }
      const d = index - pos;
      const scale = 1 + SWELL * bump(d);
      const y = line + (d + SWELL * pushed(d)) * PITCH - ITEM_H / 2;
      slot.style.transform = `translate3d(0px, ${y.toFixed(2)}px, 0px) scale(${scale.toFixed(4)})`;
      if (mark) {
        mark.style.visibility = mark.dataset.on ? '' : 'hidden';
        // (level with the top of its post as it stands, swollen or not)
        if (mark.dataset.on) mark.style.transform = `translate3d(0px, ${(y + (ITEM_H * (1 - scale)) / 2).toFixed(2)}px, 0px)`;
      }
      slot.classList.toggle('dr-on', index === hotRef.current);
    });
  }, [count, line]);

  /* ── the preview and its words, rolled to a post from the way the column ran ── */
  const placed = (pic: HTMLElement): ReelRect => ({ x: 16 + parseFloat(pic.style.left), y: boxTop + parseFloat(pic.style.top), w: parseFloat(pic.style.width), h: parseFloat(pic.style.height) });
  const place = (pic: HTMLElement, rect: ReelRect) => {
    pic.style.left = `${rect.x - 16}px`;
    pic.style.top = `${rect.y - boxTop}px`;
    pic.style.width = `${rect.w}px`;
    pic.style.height = `${rect.h}px`;
  };
  const rolledRef = useRef(0);
  const previewTo = useCallback((index: number, dir: number) => {
    const box = boxRef.current;
    const post = postAtRef.current(index);
    if (!box) return;
    const old = box.lastElementChild as HTMLElement | null;
    const pic = document.createElement('div');
    pic.className = 'dr-pic';
    place(pic, pictureIn(post ? ratioOf(post) : 1.25));
    if (post?.thumbnailUrl) {
      const img = document.createElement('img');
      img.alt = '';
      img.decoding = 'async';
      img.src = post.thumbnailUrl;
      img.onload = () => {
        // (its own shape once known: drawn whole)
        if (!img.naturalWidth || leavingRef.current) return;
        ratios.set(post.thumbnailUrl ?? '', img.naturalHeight / img.naturalWidth);
        place(pic, pictureIn(img.naturalHeight / img.naturalWidth));
      };
      pic.append(img);
    }
    box.append(pic);
    const now = performance.now();
    // (quicker than a roll takes: swapped outright, never two rolling over each other)
    const quick = now - rolledRef.current < ROLL_MS * 1.15;
    rolledRef.current = now;
    if (old && dir && !quick && !reducedMotion()) {
      const travel = boxH * 0.45;
      pic.animate([{ transform: `translate3d(0px, ${dir * travel}px, 0px)`, opacity: 0 }, { transform: 'translate3d(0px, 0px, 0px)', opacity: 1 }], { duration: ROLL_MS, easing: CARRY_EASE_CSS });
      old.animate([{ transform: 'translate3d(0px, 0px, 0px)', opacity: 1 }, { transform: `translate3d(0px, ${-dir * travel * 0.4}px, 0px)`, opacity: 0 }], { duration: ROLL_MS, easing: CARRY_EASE_CSS, fill: 'forwards' }).finished.then(() => old.remove(), () => old.remove());
    } else {
      [...box.children].forEach((child) => {
        if (child !== pic) child.remove();
      });
    }
    while (box.children.length > 3) box.firstElementChild?.remove();
    // (its words roll in place themselves: the number's figures, the line over)
    // (place reads boxTop: fixed while the reel is up)
    // eslint-disable-next-line react-hooks/exhaustive-deps
  }, [boxH, pictureIn]);

  const focus = useCallback((index: number) => {
    if (index === hotRef.current) return;
    const dir = Math.sign(index - hotRef.current);
    hotRef.current = index;
    // (its words drawn before they roll in: set later, the old post's number dimmed for two frames, then the new one came)
    flushSync(() => setHot(index));
    previewTo(index, dir);
    if (!postAtRef.current(index)) onNear(index);
  }, [onNear, previewTo]);

  /* ── the pace: the finger's way from where the press began, in posts near it and in days further out ── */
  const rateRef = useRef(0);
  const daysRateRef = useRef(0);
  // (where the column is going: the post on the line in posts, a day's first post in days; and the part of a day run)
  const targetRef = useRef(at);
  const carryRef = useRef(0);
  const loopRef = useRef(0);
  // a day's first post (in the feed's order, newest first) from a place: the next day's down the feed, or this or the
  // newer day's up it
  const dayStep = useCallback((index: number, dir: number) => {
    const dayOf = dayAtRef.current;
    const day = dayOf(index);
    if (!day) return clampTo(index + dir, 0, count - 1);
    if (dir > 0) {
      let j = index;
      while (j < count - 1 && dayOf(j) === day) j += 1;
      return dayOf(j) === day ? index : j;
    }
    const startOf = (i: number) => {
      const d = dayOf(i);
      let j = i;
      while (j > 0 && dayOf(j - 1) === d) j -= 1;
      return j;
    };
    const start = startOf(index);
    if (start < index) return start;
    return start === 0 ? 0 : startOf(start - 1);
  }, [count]);
  const runOn = useCallback(() => {
    if (loopRef.current) return;
    let last = performance.now();
    const step = (now: number) => {
      const posts = rateRef.current;
      const days = daysRateRef.current;
      const gliding = Math.abs(targetRef.current - posRef.current) > 0.002;
      if ((!posts && !days && !gliding) || leavingRef.current) {
        loopRef.current = 0;
        return;
      }
      const dt = Math.min(48, now - last);
      last = now;
      if (days) {
        // (a day at a time: the line goes to each day's first post, the column gliding there)
        carryRef.current += (Math.abs(days) * dt) / 1000;
        while (carryRef.current >= 1) {
          carryRef.current -= 1;
          targetRef.current = dayStep(targetRef.current, Math.sign(days));
        }
        focus(targetRef.current);
      } else if (posts) {
        targetRef.current = clampTo(targetRef.current + (posts * dt) / 1000, 0, count - 1);
        carryRef.current = 0;
      }
      if (days) posRef.current += (targetRef.current - posRef.current) * (1 - Math.exp(-dt / GLIDE_MS));
      else posRef.current = targetRef.current;
      if (!days) focus(Math.round(posRef.current));
      draw();
      loopRef.current = requestAnimationFrame(step);
    };
    loopRef.current = requestAnimationFrame(step);
  }, [count, dayStep, draw, focus]);
  const runMove = useCallback((y: number) => {
    if (leavingRef.current) return;
    const dy = y - anchor;
    const reach = Math.min(1, Math.max(0, Math.abs(dy) - DEAD) / (TRAVEL - DEAD));
    // (down runs on down the feed, to older posts; up back up it, to newer)
    const dir = Math.sign(dy);
    if (reach > DAY_FROM) {
      const into = (reach - DAY_FROM) / (1 - DAY_FROM);
      // (into days from posts: the run starts on the post now on the line)
      if (!daysRateRef.current) {
        targetRef.current = Math.round(posRef.current);
        carryRef.current = 0.6;
      }
      daysRateRef.current = dir * (DAY_PACE_LEAST + (DAY_PACE_MOST - DAY_PACE_LEAST) * into);
      rateRef.current = 0;
    } else {
      // (back into posts from days: from the day's first post the line went to)
      if (daysRateRef.current) posRef.current = targetRef.current;
      daysRateRef.current = 0;
      rateRef.current = dir * PACE * (reach / DAY_FROM) ** PACE_CURVE;
    }
    if (rateRef.current || daysRateRef.current) runOn();
  }, [anchor, runOn]);

  /* ── a tween on one loop (a settle) ── */
  const tweenRef = useRef(0);
  const tween = useCallback((duration: number, step: (t: number) => void) => new Promise<void>((resolve) => {
    cancelAnimationFrame(tweenRef.current);
    const start = performance.now();
    const frame = (now: number) => {
      const t = Math.min(1, (now - start) / Math.max(1, duration));
      step(ease(t));
      draw();
      if (t < 1) tweenRef.current = requestAnimationFrame(frame);
      else resolve();
    };
    tweenRef.current = requestAnimationFrame(frame);
  }), [draw]);

  /* ── out (the finger lifted): the post on the line grows back into its cover ── */
  const bandRef = useRef(band);
  bandRef.current = band;
  const leave = useCallback(async () => {
    if (leavingRef.current) return;
    leavingRef.current = true;
    rateRef.current = 0;
    daysRateRef.current = 0;
    cancelAnimationFrame(loopRef.current);
    loopRef.current = 0;
    // (where it was going: a day's first post it was gliding to, or the post on the line)
    const index = Math.round(targetRef.current);
    if (Math.abs(posRef.current - index) > 0.001) {
      const startPos = posRef.current;
      await tween(SETTLE_MS, (t) => {
        posRef.current = startPos + (index - startPos) * t;
      });
    }
    const landing = await jump(index);
    /* (the post laid under the reel by now, its frames through, before the way home sets off: laid and grown in the same
       frames, the grow ran on a busy page and stuttered) */
    await steady();
    const pic = boxRef.current?.lastElementChild as HTMLElement | null;
    if (!rootRef.current || reducedMotion()) {
      onDone();
      return;
    }
    const animations: Animation[] = [];
    const duration = CLOSE_MS;
    if (pic && landing) {
      const now = placed(pic);
      const scale = landing.rect.w / now.w;
      pic.style.transformOrigin = '0 0';
      pic.getAnimations().forEach((animation) => animation.finish());
      // (its corners round as the preview's all the way, grown with it: a changing radius is drawn on the main thread
      // every frame; grown, it reads as the screen's own corners)
      animations.push(moveFrom(pic, { transform: 'translate3d(0px, 0px, 0px) scale(1)' }, { transform: `translate3d(${(landing.rect.x - now.x).toFixed(2)}px, ${(landing.rect.y - now.y).toFixed(2)}px, 0px) scale(${scale.toFixed(4)})` }, duration, CARRY_EASE_CSS, LEAD_MS, 'forwards'));
    }
    if (columnRef.current) animations.push(moveFrom(columnRef.current, { transform: 'translate3d(0px, 0px, 0px)', opacity: 1 }, { transform: `translate3d(${ITEM_W + EDGE + 40}px, 0px, 0px)`, opacity: 0 }, 220, 'cubic-bezier(0.4, 0, 1, 1)', LEAD_MS, 'forwards'));
    if (whenRef.current) animations.push(moveFrom(whenRef.current, { opacity: 1 }, { opacity: 0 }, 140, 'linear', LEAD_MS, 'forwards'));
    // (its words down into the band, where the band's own (the same post's, the same type) take over as they land)
    const words = wordsRef.current;
    const home = bandRef.current?.words() ?? null;
    if (words && home) {
      const box = words.getBoundingClientRect();
      animations.push(moveFrom(words, { transform: 'translate3d(0px, 0px, 0px)' }, { transform: `translate3d(${(home.left - box.left).toFixed(2)}px, ${(home.bottom - box.bottom).toFixed(2)}px, 0px)` }, duration, CARRY_EASE_CSS, LEAD_MS, 'forwards'));
    } else if (words) animations.push(moveFrom(words, { opacity: 1 }, { opacity: 0 }, 120, 'linear', LEAD_MS, 'forwards'));
    if (groundRef.current) {
      const total = duration + LEAD_MS;
      animations.push(groundRef.current.animate([{ opacity: 1 }, { opacity: 1, offset: (LEAD_MS + duration * 0.4) / total }, { opacity: 0 }], { duration: total, easing: 'linear', fill: 'forwards' }));
    }
    await Promise.all(animations.map((animation) => animation.finished.catch(() => undefined)));
    bandRef.current?.hide(false);
    onDone();
    // (placed reads boxTop: fixed while the reel is up)
    // eslint-disable-next-line react-hooks/exhaustive-deps
  }, [jump, onDone, tween]);

  // the finger that pressed, told on by the Day layer: where it is, and when it lifts
  useLayoutEffect(() => {
    const onReel = (event: Event) => {
      const detail = (event as CustomEvent<DayReelDetail>).detail;
      if (!detail) return;
      if (detail.phase === 'move') runMove(detail.y);
      else if (detail.phase === 'end') void leave();
    };
    window.addEventListener(DAY_REEL_EVENT, onReel);
    return () => window.removeEventListener(DAY_REEL_EVENT, onReel);
  }, [leave, runMove]);

  /* ── laid (armed or not): the preview, the column and the pictures round it decoding ── */
  useLayoutEffect(() => {
    const first = postAtRef.current(at);
    if (first?.thumbnailUrl && ratio) ratios.set(first.thumbnailUrl, ratio);
    previewTo(at, 0);
    draw();
    // (once per opening)
    // eslint-disable-next-line react-hooks/exhaustive-deps
  }, []);

  /* ── in: the cover shrinks into the preview, the column comes in from the edge (once it is no longer only armed) ── */
  const openedRef = useRef(false);
  useLayoutEffect(() => {
    if (armed || openedRef.current) return;
    openedRef.current = true;
    const root = rootRef.current;
    if (root) {
      root.style.opacity = '';
      root.style.pointerEvents = '';
    }
    if (reducedMotion()) {
      band?.hide(true);
      return;
    }
    const pic = boxRef.current?.lastElementChild as HTMLElement | null;
    const duration = OPEN_MS;
    /* (each piece's first pose held inside its own keyframes (LEAD_MS), not paused and played two frames on: WebKit's
       play arrives late as well, and the reel's first paint ate a third of the move, the cover cut to a small picture.
       The preview's corners round as at rest all the way: a changing radius is drawn on the main thread every frame) */
    if (pic) {
      const now = placed(pic);
      const scale = from.w / now.w;
      pic.style.transformOrigin = '0 0';
      moveFrom(pic, { transform: `translate3d(${(from.x - now.x).toFixed(2)}px, ${(from.y - now.y).toFixed(2)}px, 0px) scale(${scale.toFixed(4)})` }, { transform: 'translate3d(0px, 0px, 0px) scale(1)' }, duration, CARRY_EASE_CSS, LEAD_MS);
    }
    if (groundRef.current) {
      const total = duration + LEAD_MS;
      groundRef.current.animate([{ opacity: 0 }, { opacity: 0, offset: LEAD_MS / total }, { opacity: 1, offset: (LEAD_MS + duration * 0.5) / total }, { opacity: 1 }], { duration: total, easing: 'linear' });
    }
    if (columnRef.current) moveFrom(columnRef.current, { transform: `translate3d(${ITEM_W + EDGE + 40}px, 0px, 0px)`, opacity: 0 }, { transform: 'translate3d(0px, 0px, 0px)', opacity: 1 }, 300, CARRY_EASE_CSS, LEAD_MS + 40);
    if (whenRef.current) moveFrom(whenRef.current, { transform: 'translate3d(0px, 10px, 0px)', opacity: 0 }, { transform: 'translate3d(0px, 0px, 0px)', opacity: 1 }, 260, CARRY_EASE_CSS, LEAD_MS + 120);
    // (its words out of the band: from just where the band's stand, the band's own hidden while the reel carries them)
    const words = wordsRef.current;
    const home = band?.words() ?? null;
    band?.hide(true);
    if (words && home) {
      const box = words.getBoundingClientRect();
      moveFrom(words, { transform: `translate3d(${(home.left - box.left).toFixed(2)}px, ${(home.bottom - box.bottom).toFixed(2)}px, 0px)` }, { transform: 'translate3d(0px, 0px, 0px)' }, duration, CARRY_EASE_CSS, LEAD_MS);
    } else if (words) moveFrom(words, { transform: 'translate3d(0px, 12px, 0px)', opacity: 0 }, { transform: 'translate3d(0px, 0px, 0px)', opacity: 1 }, 240, CARRY_EASE_CSS, LEAD_MS + 140);
    // (once per opening)
    // eslint-disable-next-line react-hooks/exhaustive-deps
  }, [armed]);

  // a day coming in under it: the column's blocks take their pictures
  useEffect(() => {
    slotIndex.current = [];
    warmBase.current = null;
    draw();
  }, [postAt, draw]);

  useEffect(() => () => {
    cancelAnimationFrame(loopRef.current);
    cancelAnimationFrame(tweenRef.current);
    // (gone any way at all: the band's words are its own again)
    bandRef.current?.hide(false);
  }, []);

  // the column fades out where it runs under the clock and at the screen's foot
  const columnMask = `linear-gradient(to bottom, transparent ${safeTop - 8}px, #000 ${safeTop + 36}px, #000 ${safeBottom - 36}px, transparent ${safeBottom + 8}px)`;
  const post = postAt(hot);
  const hotDay = dayAtRef.current(hot);
  const when = whenOf(hotDay);
  return (
    // (armed: drawn, its layers made, unseen and untouchable; opened, as it is)
    <div ref={rootRef} className="dr absolute inset-0 select-none" style={{ zIndex: 50000, touchAction: 'none', WebkitTouchCallout: 'none', opacity: armed ? 0 : undefined, pointerEvents: armed ? 'none' : undefined }}>
      <div ref={groundRef} aria-hidden="true" className="dr-ground pointer-events-none absolute inset-0" />
      {/* the day on the line: rolled over as the run crosses into another (a later day rolls up, an earlier down) */}
      <div ref={whenRef} className="dr-when absolute" style={{ left: 16, top: boxTop - WHEN_GAP - WHEN_H, width: boxW, height: WHEN_H }}>
        {when ? (
          <RowSwap id={hotDay ?? ''} order={hot} className="h-full">
            <span className="flex h-full flex-col justify-end">
              <span className="dr-when-name">{when.name}</span>
              <span className="dr-when-date">{when.date}</span>
            </span>
          </RowSwap>
        ) : null}
      </div>
      <div ref={boxRef} className="dr-box absolute" style={{ left: 16, top: boxTop, width: boxW, height: boxH }} />
      <div ref={wordsRef} className="dr-words absolute" style={{ left: 16, top: boxTop + boxH + 14, width: Math.max(boxW, width - 32 - ITEM_W - EDGE) }}>
        {post ? <DayWords post={post} read={readAt(post, null)} at={hot * 8 + (readAt(post, null).order ?? 0)} feeder={feeders.get(post.handle) ?? null} solo={solo} /> : null}
      </div>
      <div ref={columnRef} className="dr-column absolute" style={{ left: columnLeft - 48, top: 0, width: ITEM_W + 48 + EDGE, bottom: 0, maskImage: columnMask, WebkitMaskImage: columnMask }}>
        {Array.from({ length: SLOTS * 2 + 1 }, (_, k) => (
          <div
            key={k}
            ref={(el) => {
              if (el) slotsRef.current[k] = el;
            }}
            className="dr-slot absolute top-0"
            style={{ left: 48, width: ITEM_W, height: ITEM_H }}
          >
            <img alt="" decoding="async" draggable={false} />
          </div>
        ))}
        {/* each day's first post's weekday and date, beside it */}
        {Array.from({ length: SLOTS * 2 + 1 }, (_, k) => (
          <span
            key={`d${k}`}
            ref={(el) => {
              if (el) daysRef.current[k] = el;
            }}
            aria-hidden="true"
            className="dr-day absolute top-0"
          >
            <b />
            <i />
          </span>
        ))}
      </div>
    </div>
  );
}

// each picture's shape, once one has been drawn (the preview's next look at it lands on it at once)
const ratios = new Map<string, number>();

/* Pictures decoded ahead (an Image held per address): a thumbnail or the preview taking one of them is drawn from what
   is already decoded. Before, every slot the column handed to the next post, and every new preview, set a picture that
   had to be decoded there and then, in the middle of the run (filmed Nov 29: 17 frames over 34ms in 3.5s) */
const WARM_KEEP = 160;
const warmed = new Map<string, HTMLImageElement>();
function warmPicture(src: string | null | undefined) {
  if (!src || warmed.has(src)) return;
  const image = new Image();
  image.decoding = 'async';
  image.src = src;
  void image.decode().then(() => {
    if (image.naturalWidth && !ratios.has(src)) ratios.set(src, image.naturalHeight / image.naturalWidth);
  }, () => undefined);
  if (warmed.size >= WARM_KEEP) warmed.delete(warmed.keys().next().value as string);
  warmed.set(src, image);
}

// a move with its first pose held `lead` ms inside its keyframes (see LEAD_MS), then from → to on `easing`
function moveFrom(el: Element, from: Keyframe, to: Keyframe, duration: number, easing: string, lead: number, fill: FillMode = 'none'): Animation {
  const total = duration + lead;
  const still = lead / total;
  return el.animate([{ ...from, offset: 0, easing: 'linear' }, { ...from, offset: still, easing }, { ...to, offset: 1 }], { duration: total, easing: 'linear', fill });
}
function ratioOf(post: StreamPost) {
  const known = post.thumbnailUrl ? ratios.get(post.thumbnailUrl) : undefined;
  return known ?? (post.mediaType === 'reel' ? 16 / 9 : 1.25);
}
