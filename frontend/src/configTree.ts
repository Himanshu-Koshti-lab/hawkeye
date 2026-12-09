import type { ConfigItem } from './api'

/** A config, shown under its group by the rest of its name (log.cleaner.threads → "threads" under log → cleaner). */
export interface Leaf {
  kind: 'leaf'
  label: string
  item: ConfigItem
}

/** Configs sharing a dotted prefix. `path` is the full prefix ("log.cleaner"); `label` the part shown ("cleaner"). */
export interface Group {
  kind: 'group'
  path: string
  label: string
  children: Node[]
  /** Configs in it, at any depth. */
  count: number
  /** Of those, how many are not at their default. */
  changed: number
}

export type Node = Leaf | Group

interface Raw {
  item?: ConfigItem
  children: Map<string, Raw>
}

/**
 * Groups configs by the dots in their names: ab.cd.ef and ab.cd.gh become ab → cd → (ef, gh).
 * To keep the tree shallow, a chain with one branch is merged ("ab.cd" as one group), and a group that would hold a
 * single config is not made: the config is shown at the level above, with the rest of its name.
 */
export function buildTree(items: ConfigItem[]): Node[] {
  const root: Raw = { children: new Map() }
  for (const item of items) {
    let node = root
    for (const part of item.name.split('.')) {
      let next = node.children.get(part)
      if (!next) {
        next = { children: new Map() }
        node.children.set(part, next)
      }
      node = next
    }
    node.item = item
  }
  return nodes(root, '')
}

function nodes(raw: Raw, prefix: string): Node[] {
  const out: Node[] = []
  for (const [segment, start] of raw.children) {
    let child = start
    let label = segment
    // ab → cd with nothing else under ab: one group "ab.cd".
    while (!child.item && child.children.size === 1) {
      const [seg, only] = [...child.children][0]
      label += `.${seg}`
      child = only
    }
    const path = prefix ? `${prefix}.${label}` : label
    if (child.item) out.push({ kind: 'leaf', label, item: child.item })
    if (child.children.size === 0) continue
    const inner = nodes(child, path)
    const leaves = inner.reduce((n, x) => n + (x.kind === 'leaf' ? 1 : x.count), 0)
    if (leaves === 1) {
      // A group of one is just noise: show the config here, named from this level down.
      const only = inner[0].kind === 'leaf' ? inner[0] : firstLeaf(inner[0])
      out.push({ kind: 'leaf', label: only.item.name.slice(prefix ? prefix.length + 1 : 0), item: only.item })
      continue
    }
    out.push({
      kind: 'group',
      path,
      label,
      children: inner,
      count: leaves,
      changed: inner.reduce((n, x) => n + (x.kind === 'leaf' ? (x.item.isDefault ? 0 : 1) : x.changed), 0),
    })
  }
  return out.sort((a, b) => a.label.localeCompare(b.label) || (a.kind === 'leaf' ? -1 : 1))
}

function firstLeaf(g: Group): Leaf {
  const c = g.children[0]
  return c.kind === 'leaf' ? c : firstLeaf(c)
}

/** Every group's path, to expand all. */
export function groupPaths(tree: Node[]): string[] {
  return tree.flatMap((n) => (n.kind === 'group' ? [n.path, ...groupPaths(n.children)] : []))
}

/** The rows to show, depth-first, with each row's depth; children only of open groups. */
export function visibleRows(tree: Node[], open: (path: string) => boolean, depth = 0): { node: Node; depth: number }[] {
  return tree.flatMap((n) => [
    { node: n, depth },
    ...(n.kind === 'group' && open(n.path) ? visibleRows(n.children, open, depth + 1) : []),
  ])
}
