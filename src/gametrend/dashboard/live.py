"""Animated dashboard elements (Streamlit custom components v2, inline): headline tiles and a ranking table.

A component with the same key is not rebuilt on a rerun: its JS runs again with the new data on the same DOM, so the
old values and row positions are still there to animate from. Numbers count from the old to the new value, a changed
cell flashes green (up) or red (down), rows slide to their new rank (FLIP: measure, reorder, slide from the old
place), new rows fade in, a new name in a tile fades in. The first render does not animate.

Python sends only JSON values; formatting happens in JS (missing values show as "unavailable", never as 0).
"""

from __future__ import annotations

import streamlit as st

DURATION_MS = 700

_SHARED_CSS = """
:host { font-family: var(--st-font); color: var(--st-text-color); }
.missing { opacity: .55; }
@keyframes flash-up { from { background: var(--st-green-background-color, rgba(33, 195, 84, .25)); } to { background: transparent; } }
@keyframes flash-down { from { background: var(--st-red-background-color, rgba(255, 43, 43, .2)); } to { background: transparent; } }
.flash-up { animation: flash-up 1.4s ease-out; }
.flash-down { animation: flash-down 1.4s ease-out; }
button.open { background: var(--st-primary-color); color: #fff; border: none; cursor: pointer; font: inherit;
              font-size: .875rem; border-radius: var(--st-button-radius, .5rem); padding: .2rem .75rem; }
button.open:hover { filter: brightness(1.1); }
button.open:focus-visible { outline: 2px solid var(--st-text-color); outline-offset: 2px; }
"""

_SHARED_JS = """
const DURATION = %(duration)d
const STATE = new WeakMap()

function fmt(v, kind) {
  if (v === null || v === undefined) return "unavailable"
  if (kind === "int") return Math.round(v).toLocaleString("en-US")
  if (kind === "pct") return (v >= 0 ? "+" : "") + v.toFixed(1) + " %%"
  if (kind === "float2") return v.toFixed(2)
  return String(v)
}

function flash(el, up) {
  el.classList.remove("flash-up", "flash-down")
  void el.offsetWidth
  el.classList.add(up ? "flash-up" : "flash-down")
}

// Count from the shown value to `to`; animate only when both are known and the element was rendered before.
function tween(el, to, kind, animate) {
  const from = el._value
  el._value = to
  if (el._raf) cancelAnimationFrame(el._raf)
  el.classList.toggle("missing", to === null || to === undefined)
  if (!animate || from === null || from === undefined || to === null || to === undefined || from === to) {
    el.textContent = fmt(to, kind)
    return
  }
  flash(el, to > from)
  const start = performance.now()
  const step = (now) => {
    const t = Math.min(1, (now - start) / DURATION)
    const e = 1 - Math.pow(1 - t, 3)
    el.textContent = fmt(t < 1 ? from + (to - from) * e : to, kind)
    if (t < 1) el._raf = requestAnimationFrame(step)
  }
  el._raf = requestAnimationFrame(step)
}
""" % {"duration": DURATION_MS}

_TILES = st.components.v2.component(
    "gametrend_live_tiles",
    html="<div class='tiles'></div>",
    css=_SHARED_CSS + """
.tiles { display: flex; gap: 1rem; flex-wrap: wrap; }
.tile { flex: 1 1 200px; border: 1px solid var(--st-border-color); border-radius: var(--st-base-radius);
        padding: .75rem 1rem; min-width: 0; }
.label { font-size: .875rem; opacity: .8; }
.big { font-size: 1.75rem; line-height: 1.25; margin-top: .25rem; white-space: nowrap; overflow: hidden;
       text-overflow: ellipsis; border-radius: .25rem; }
.foot { display: flex; align-items: center; justify-content: space-between; gap: .5rem; margin-top: .25rem;
        min-height: 1.75rem; }
.sub { font-size: .875rem; display: inline-block; padding: 0 .25rem; border-radius: .25rem; }
""",
    js=_SHARED_JS + """
export default function (component) {
  const { data, parentElement, setTriggerValue } = component
  const root = parentElement.querySelector(".tiles")
  if (!root || !data) return
  let state = STATE.get(parentElement)
  const animate = !!state
  if (!state) { state = new Map(); STATE.set(parentElement, state) }
  const seen = new Set()
  for (const t of data.tiles) {
    seen.add(t.id)
    let el = state.get(t.id)
    if (!el) {
      el = document.createElement("div")
      el.className = "tile"
      el.innerHTML = "<div class='label'></div><div class='big'></div>" +
                     "<div class='foot'><span class='sub'></span><button class='open' hidden>Open</button></div>"
      state.set(t.id, el)
    }
    root.appendChild(el)
    el.title = t.help || ""
    el.querySelector(".label").textContent = t.label
    const big = el.querySelector(".big"), sub = el.querySelector(".sub")
    const open = el.querySelector("button.open")
    open.hidden = !t.open                    // the leader's details page; no button without a leader
    open.onclick = () => setTriggerValue("open", t.open)
    if ("text" in t) {                       // a name with its value below it
      const text = t.text === null ? "unavailable" : t.text
      if (big.textContent !== text) {
        big.textContent = text
        big.title = text
        big.classList.toggle("missing", t.text === null)
        if (animate) big.animate([{ opacity: 0, transform: "translateY(6px)" }, { opacity: 1, transform: "none" }],
                                 { duration: DURATION, easing: "ease-out" })
      }
      tween(sub, t.value, t.format, animate)
    } else {
      sub.textContent = ""
      tween(big, t.value, t.format, animate)
    }
  }
  for (const [id, el] of state) if (!seen.has(id)) { el.remove(); state.delete(id) }
}
""",
)

_TABLE = st.components.v2.component(
    "gametrend_live_table",
    html="<div class='wrap'><div class='grid'><div class='head row'></div><div class='body'></div></div></div>",
    css=_SHARED_CSS + """
.wrap { overflow: auto; border: 1px solid var(--st-dataframe-border-color, var(--st-border-color));
        border-radius: var(--st-base-radius); font-size: .875rem; }
/* one grid for the whole table: every row takes the same column tracks (subgrid), so the columns line up */
.grid { display: grid; }
.body { display: contents; }
.row { display: grid; grid-template-columns: subgrid; grid-column: 1 / -1; align-items: center;
       border-bottom: 1px solid var(--st-dataframe-border-color, var(--st-border-color)); }
.body .row:last-child { border-bottom: none; }
.row > div { padding: .45rem .6rem; white-space: nowrap; overflow: hidden; text-overflow: ellipsis; min-width: 0; }
.row > div.center { text-align: center; }
.head { position: sticky; top: 0; z-index: 1; font-weight: 500;
        background: var(--st-dataframe-header-background-color, var(--st-secondary-background-color));
        color: var(--st-dataframe-header-text-color, var(--st-text-color)); }
.body .row { background: var(--st-background-color); position: relative; }
.num { text-align: right; font-variant-numeric: tabular-nums; }
.barcell { display: flex; align-items: center; gap: .5rem; }
.bar { flex: 1; height: 6px; border-radius: 3px; background: var(--st-secondary-background-color); overflow: hidden; }
.fill { height: 100%; border-radius: 3px; background: var(--st-primary-color); width: 0;
        transition: width .7s cubic-bezier(.2, .8, .2, 1); }
.barcell .value { min-width: 3.2rem; text-align: right; font-variant-numeric: tabular-nums; border-radius: .25rem; }
.num span { border-radius: .25rem; padding: 0 .2rem; }
""",
    js=_SHARED_JS + """
function makeCell(col) {
  const c = document.createElement("div")
  if (col.kind === "bar") {
    c.className = "barcell"
    c.innerHTML = "<div class='bar'><div class='fill'></div></div><span class='value'></span>"
  } else if (col.kind === "int" || col.kind === "pct" || col.kind === "float2") {
    c.className = "num"
    c.innerHTML = "<span></span>"
  } else if (col.kind === "button") {
    c.className = "center"
  }
  return c
}

function fillCell(c, col, row, animate, setTriggerValue) {
  const v = row[col.id]
  if (col.kind === "bar") {
    const max = col.max || 1
    c.querySelector(".fill").style.width = v === null || v === undefined ? "0" : Math.min(100, 100 * v / max) + "%"
    tween(c.querySelector(".value"), v, "float2", animate)
  } else if (col.kind === "int" || col.kind === "pct" || col.kind === "float2") {
    tween(c.querySelector("span"), v, col.kind, animate)
  } else if (col.kind === "button") {
    if (!v) { c.textContent = ""; return }
    let b = c.querySelector("button")
    if (!b) { c.textContent = ""; b = document.createElement("button"); b.className = "open"; c.appendChild(b) }
    b.textContent = v
    b.onclick = () => setTriggerValue("open", row._id)
  } else {
    const text = v === null || v === undefined ? "unavailable" : String(v)
    c.textContent = text
    c.title = text
    c.classList.toggle("missing", v === null || v === undefined)
  }
}

export default function (component) {
  const { data, parentElement, setTriggerValue } = component
  const wrap = parentElement.querySelector(".wrap")
  const grid = parentElement.querySelector(".grid")
  const head = parentElement.querySelector(".head")
  const body = parentElement.querySelector(".body")
  if (!wrap || !data) return
  wrap.style.maxHeight = data.height + "px"
  const template = data.columns.map(c => c.width).join(" ")
  const signature = JSON.stringify(data.columns.map(c => [c.id, c.kind]))
  let state = STATE.get(parentElement)
  if (!state || state.signature !== signature) {      // first render, or other columns: start without animation
    if (state) for (const el of state.rows.values()) el.remove()
    state = { rows: new Map(), signature }
    STATE.set(parentElement, state)
    head.innerHTML = ""
    for (const col of data.columns) {
      const h = document.createElement("div")
      h.textContent = col.label
      h.title = col.help || ""
      if (col.kind === "int" || col.kind === "pct" || col.kind === "float2") h.className = "num"
      if (col.kind === "button") h.className = "center"
      head.appendChild(h)
    }
  }
  grid.style.gridTemplateColumns = template
  const animate = state.rows.size > 0
  const before = new Map()
  for (const [id, el] of state.rows) before.set(id, el.getBoundingClientRect().top)
  const seen = new Set()
  for (const row of data.rows) {
    seen.add(row._id)
    let el = state.rows.get(row._id)
    const isNew = !el
    if (isNew) {
      el = document.createElement("div")
      el.className = "row"
      for (const col of data.columns) el.appendChild(makeCell(col))
      state.rows.set(row._id, el)
    }
    data.columns.forEach((col, i) => fillCell(el.children[i], col, row, animate && !isNew, setTriggerValue))
    body.appendChild(el)                               // in rank order
  }
  for (const [id, el] of state.rows) if (!seen.has(id)) { el.remove(); state.rows.delete(id) }
  if (!animate) return
  for (const [id, el] of state.rows) {
    const old = before.get(id)
    if (old === undefined) {
      el.animate([{ opacity: 0 }, { opacity: 1 }], { duration: DURATION, easing: "ease-out" })
      continue
    }
    const dy = old - el.getBoundingClientRect().top
    if (Math.abs(dy) > 0.5) {
      el.animate([{ transform: `translateY(${dy}px)`, zIndex: 2 }, { transform: "none", zIndex: 2 }],
                 { duration: DURATION, easing: "cubic-bezier(.2, .8, .2, 1)" })
    }
  }
}
""",
)


def live_tiles(tiles: list[dict], *, key: str):
    """Headline tiles: each {id, label, value, format: int | float2 | pct, help?, text?, open?}; with `text` (a game
    name, None when missing) the name is the big line and the value the small one; with `open` (a game id) an Open
    button. Returns the `open` id of the clicked tile, only on the rerun the click triggers."""
    result = _TILES(key=key, data={"tiles": tiles}, on_open_change=lambda: None)
    return getattr(result, "open", None)


def live_table(columns: list[dict], rows: list[dict], *, key: str, height: int = 560):
    """Ranking table: columns [{id, label, kind: text | int | pct | float2 | bar | button, width (CSS grid track),
    max (bar), help?}], rows in rank order, each with a stable `_id`. A button cell holds its label ("" for none).
    Returns the `_id` of the row whose button was clicked, only on the rerun the click triggers."""
    result = _TABLE(key=key, data={"columns": columns, "rows": rows, "height": height},
                    on_open_change=lambda: None)
    return getattr(result, "open", None)
