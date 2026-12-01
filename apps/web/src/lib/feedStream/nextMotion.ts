/* ─────────────────────────────────────────────────────────────
   NEXT MOTION — the Feed's new way of moving, on trial in the real
   page beside the one it would replace (?motion=next turns it on,
   ?motion=old off; the choice is kept on this device).

   What it changes: the post's number flies as one piece (drawn at
   the Day's size, a straight line on the picture's curve, never a
   second copy, never a colour change on a phone or in the wide
   Day's post colours); the grid leans in under a Day instead of
   zooming into its tile; the wide Day can take its post's colours
   (look A) or stay light (look B), and show its picture filling its
   frame or whole in it (fit); a zoom between Week and Month lands
   on the post last opened or tapped.
   ───────────────────────────────────────────────────────────── */

const KEY = 'fm-motion';
// (a new key: a choice of A kept from the trials gives way to the light default)
const LOOK = 'fm-daylook-2';
const FIT = 'fm-dayfit';

function read(key: string, param: string, values: readonly string[]): string | null {
  if (typeof window === 'undefined') return null;
  try {
    const asked = new URLSearchParams(window.location.search).get(param);
    if (asked && values.includes(asked)) {
      window.localStorage.setItem(key, asked);
      return asked;
    }
    return window.localStorage.getItem(key);
  } catch {
    return null;
  }
}

/* On unless ?motion=old asks for the one it replaces (Nov 29: a browser without the flag ran the old open, whose grid
   zoomed into the post, every post round it blown up toward the whole window till the Day's ground came over it) */
let motion: boolean | null = null;
export function nextMotion(): boolean {
  if (motion == null) motion = read(KEY, 'motion', ['next', 'old']) !== 'old';
  return motion;
}

export type DayLook = 'a' | 'b';
let look: DayLook | null = null;
/* (B, the app's own page, light or dark as the theme is: the user's pick, Nov 29, "desktop can remain white/dark". The
   post's colours (A) only when the address asks for them this visit (?daylook=a), never kept) */
export function dayLook(): DayLook {
  if (look == null) {
    let asked: string | null = null;
    try {
      asked = typeof window === 'undefined' ? null : new URLSearchParams(window.location.search).get('daylook');
    } catch {
      asked = null;
    }
    look = asked === 'a' ? 'a' : 'b';
  }
  return look;
}
export function setDayLook(next: DayLook) {
  look = next;
  try {
    window.localStorage.setItem(LOOK, next);
  } catch {
    /* private mode: for this visit only */
  }
}

let fit: boolean | null = null;
export function dayFit(): boolean {
  if (fit == null) fit = read(FIT, 'dayfit', ['fit', 'fill']) === 'fit';
  return fit;
}
export function setDayFit(next: boolean) {
  fit = next;
  try {
    window.localStorage.setItem(FIT, next ? 'fit' : 'fill');
  } catch {
    /* private mode: for this visit only */
  }
}

// the grid under a Day leans in this much after its post (instead of zooming into its tile)
export const LEAN = 1.06;

/* A phone's Day as covers: the dock's swipe up opens the Day's reel (DayReel: every post in a column, scrubbed with a
   finger), told as this event; the same finger sliding on scrubs it (move) and letting go ends it (end), y the finger's */
export const DAY_REEL_EVENT = 'fm:day-reel';
export type DayReelPhase = 'open' | 'move' | 'end';
export type DayReelDetail = { phase: DayReelPhase; x: number; y: number };

// (read as the page loads, before anything tidies the address: ?motion=next is kept from the first visit on)
if (typeof window !== 'undefined') {
  nextMotion();
  dayLook();
  dayFit();
}
