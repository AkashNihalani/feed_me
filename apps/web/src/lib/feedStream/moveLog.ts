/* ─────────────────────────────────────────────────────────────
   MOVE LOG — every move between a grid and the Day, said once:
   which Day (a phone's layer, a wide window's), in or out, whether
   its flight ran, and when it didn't, why (the move it took
   instead). A move that should fly and didn't is the bug this is
   for: "sometimes it plays, sometimes it doesn't".

   Kept on window.__fmMoves (the last 60), and said in the console
   with ?movelog. ?daydebug shows it on screen with the Day's other
   notes. Nothing is drawn or sent otherwise.
   ───────────────────────────────────────────────────────────── */

export type MoveSurface = 'phone' | 'wide';
export type MoveWay = 'in' | 'out';
// how it went: flown (the shared move), risen/sunk (no tile to fly from or to: the whole Day comes up or goes down),
// cut (nothing moved: reduced motion, a Day there from the start)
export type MoveKind = 'flew' | 'rose' | 'sank' | 'cut';

export type MoveEntry = {
  at: number;
  surface: MoveSurface;
  way: MoveWay;
  kind: MoveKind;
  // why it didn't fly (null: it flew)
  why: string | null;
  // from the ask (a tap, a key, the dock) to the move's first frame running, ms
  startMs: number | null;
  // the post it was about
  key: string | null;
};

declare global {
  interface Window {
    __fmMoves?: MoveEntry[];
  }
}

const KEEP = 60;

export function logMove(entry: Omit<MoveEntry, 'at'>) {
  if (typeof window === 'undefined') return;
  const full: MoveEntry = { ...entry, at: Math.round(performance.now()) };
  const list = (window.__fmMoves ??= []);
  list.push(full);
  if (list.length > KEEP) list.splice(0, list.length - KEEP);
  const search = window.location.search;
  const line = `${full.surface} ${full.way} ${full.kind}${full.why ? ` (${full.why})` : ''}${full.startMs != null ? ` +${Math.round(full.startMs)}ms` : ''}`;
  if (search.includes('movelog')) console.info('[feed-move]', line, full.key ?? '');
  if (search.includes('daydebug')) {
    let out = document.getElementById('fm-day-debug');
    if (!out) {
      out = document.createElement('pre');
      out.id = 'fm-day-debug';
      out.style.cssText = 'position:fixed;left:8px;top:120px;z-index:9999;margin:0;padding:6px 8px;border-radius:8px;background:rgba(0,0,0,.75);color:#0f0;font:600 11px/1.35 ui-monospace,monospace;pointer-events:none;white-space:pre';
      document.body.appendChild(out);
    }
    const lines = (out.textContent ?? '').split('\n').filter(Boolean);
    lines.push(`${full.at} MOVE ${line}`);
    out.textContent = lines.slice(-14).join('\n');
  }
}
