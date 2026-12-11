function edgePort(box, side, offset, clearance) {
  const vertical = side === "top" || side === "bottom";
  const direction = side === "left" || side === "top" ? -1 : 1;
  const anchor = vertical
    ? { x: (box.left + box.right) / 2 + offset, y: box[side] }
    : { x: box[side], y: (box.top + box.bottom) / 2 + offset };
  const end = {
    x: anchor.x + (vertical ? 0 : direction * clearance),
    y: anchor.y + (vertical ? direction * clearance : 0),
  };
  return { anchor, end, axis: vertical ? "y" : "x" };
}

function segmentBounds(a, b, clearance) {
  return {
    left: Math.min(a.x, b.x) - clearance, right: Math.max(a.x, b.x) + clearance,
    top: Math.min(a.y, b.y) - clearance, bottom: Math.max(a.y, b.y) + clearance,
  };
}

function segmentClear(a, b, obstacles) {
  const { left, right, top, bottom } = segmentBounds(a, b, 0);
  return obstacles.every(box => right <= box.left || left >= box.right || bottom <= box.top || top >= box.bottom);
}

function simplifyRoute(points) {
  const route = [];
  for (const point of points) {
    const previous = route.at(-1);
    if (previous?.x === point.x && previous.y === point.y) continue;
    const before = route.at(-2);
    if (before && ((before.x === previous.x && previous.x === point.x) ||
        (before.y === previous.y && previous.y === point.y))) route.pop();
    route.push(point);
  }
  return route;
}

function orthogonalRoute(source, target, obstacles) {
  const { end: start } = source;
  const { end } = target;
  // Adjacent rows and columns provide a visibility grid around nodes and occupied tracks.
  const coordinates = values => [...new Set(values)].sort((a, b) => a - b);
  const xs = coordinates([start.x, end.x, ...obstacles.flatMap(box => [box.left, box.right])]);
  const ys = coordinates([start.y, end.y, ...obstacles.flatMap(box => [box.top, box.bottom])]);
  const distance = (a, b) => Math.abs(a.x - b.x) + Math.abs(a.y - b.y);
  const first = { point: start, col: xs.indexOf(start.x), row: ys.indexOf(start.y), axis: source.axis, cost: 0, estimate: distance(start, end) };
  const queue = [first];
  const best = new Map();
  while (queue.length) {
    queue.sort((a, b) => b.estimate - a.estimate);
    const next = queue.pop();
    if (next.key && best.get(next.key) !== next.cost) continue;
    if (next.point.x === end.x && next.point.y === end.y) {
      const points = [];
      for (let step = next; step; step = step.previous) points.push(step.point);
      return simplifyRoute(points.reverse());
    }

    for (const [dx, dy, axis] of [[-1, 0, "x"], [1, 0, "x"], [0, -1, "y"], [0, 1, "y"]]) {
      const col = next.col + dx;
      const row = next.row + dy;
      const x = xs[col];
      const y = ys[row];
      if (x === undefined || y === undefined) continue;
      const point = { x, y };
      if (!segmentClear(next.point, point, obstacles)) continue;
      const turn = next.axis === axis ? 0 : 24;
      const arrivalTurn = x === end.x && y === end.y && axis !== target.axis ? 24 : 0;
      const cost = next.cost + distance(next.point, point) + turn + arrivalTurn;
      const key = `${col},${row},${axis}`;
      if (cost >= (best.get(key) ?? Infinity)) continue;
      best.set(key, cost);
      queue.push({ point, col, row, axis, key, cost, estimate: cost + distance(point, end), previous: next });
    }
  }
  return null;
}

export function routeTopology(boxes, edges) {
  const routes = routeLinks(boxes, edges, { node: 9, edge: 6, port: 11 });
  if (routes.length === edges.length) return routes;

  // A tighter layout can still leave enough space for distinct paths.
  const tightRoutes = routeLinks(boxes, edges, { node: 5, edge: 4, port: 9 });
  return tightRoutes.length > routes.length ? tightRoutes : routes;
}

function routeLinks(boxes, edges, clearance) {
  const nodes = Object.values(boxes).map(({ left, right, top, bottom }) =>
    segmentBounds({ x: left, y: top }, { x: right, y: bottom }, clearance.node));
  const links = edges.map(([from, exit, exitOffset, to, entry, entryOffset, secondary]) => ({
    from, to, secondary, source: edgePort(boxes[from], exit, exitOffset, clearance.port),
    target: edgePort(boxes[to], entry, entryOffset, clearance.port),
  }));
  const ports = links.flatMap(({ source, target }) => [source, target]);
  const occupied = [];
  const paths = [];

  for (const link of links) {
    const { source, target } = link;
    // Leave room at every port, including those used by routes planned later.
    const reserved = ports.map(port => {
      if (port !== source && port !== target) return segmentBounds(port.anchor, port.end, clearance.edge);
      const box = segmentBounds(port.anchor, port.end, clearance.edge);
      if (port.anchor.x < port.end.x) box.right = port.end.x;
      if (port.anchor.x > port.end.x) box.left = port.end.x;
      if (port.anchor.y < port.end.y) box.bottom = port.end.y;
      if (port.anchor.y > port.end.y) box.top = port.end.y;
      return box;
    });
    const route = orthogonalRoute(source, target, [...nodes, ...reserved, ...occupied]);
    if (!route) continue;
    const points = simplifyRoute([source.anchor, ...route, target.anchor]);
    for (let i = 1; i < route.length; i++) {
      occupied.push(segmentBounds(route[i - 1], route[i], clearance.edge));
    }
    paths.push({ ...link, points });
  }
  return paths;
}
