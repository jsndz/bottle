export const $ = id => document.getElementById(id);
export function svgElement(tag, attrs = {}) {
  const node = document.createElementNS("http://www.w3.org/2000/svg", tag);
  for (const [name, value] of Object.entries(attrs)) node.setAttribute(name, value);
  return node;
}
export function icon(name, className = "icon") {
  const svg = svgElement("svg", { class: className, "aria-hidden": "true" });
  svg.append(svgElement("use", { href: `#icon-${name}` }));
  return svg;
}
export function element(tag, text = "", className) {
  const node = document.createElement(tag);
  node.textContent = text;
  if (className) node.className = className;
  return node;
}
// Keep keyboard focus on the same recording or event when live data updates its row.
export function replaceRows(container, rows) {
  const focused = container.contains(document.activeElement) ? document.activeElement.dataset.item : null;
  container.replaceChildren(...rows);
  if (focused) rows.find(row => row.dataset.item === focused)?.focus({ preventScroll: true });
}
