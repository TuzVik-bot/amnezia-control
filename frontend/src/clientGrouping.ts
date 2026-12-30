export type ClientMetadata = { group_name?: string; device_name?: string }
export type PersonClient = ClientMetadata & { id: string; name: string }

/** Группы меняют только порядок строк. Идентификаторы/ключи остаются у клиента. */
export function groupClients<T extends ClientMetadata>(clients: readonly T[], enabled: boolean): T[] {
  if (!enabled) return [...clients]
  // Точное имя группы: регистр сохраняет различие явно введенных имен.
  const groups = new Map<string, T[]>()
  for (const client of clients) {
    const key = client.group_name?.trim() ?? ''
    const rows = groups.get(key) ?? []
    rows.push(client)
    groups.set(key, rows)
  }
  return [...groups.entries()]
    .sort(([a], [b]) => !a ? 1 : !b ? -1 : a.localeCompare(b, 'ru'))
    .flatMap(([, rows]) => rows)
}

export function clientGroupNames(clients: readonly ClientMetadata[]): string[] {
  return [...new Set(clients.map((client) => client.group_name ?? '').filter(Boolean))]
    .sort((a, b) => a.localeCompare(b, 'ru'))
}

function countByGroup(clients: readonly ClientMetadata[]) {
  const counts = new Map<string, number>()
  for (const client of clients) {
    // Sorting trims names, but header boundaries and counts use the raw value.
    const name = client.group_name ?? ''
    counts.set(name, (counts.get(name) ?? 0) + 1)
  }
  return counts
}

export function clientGroupRows<T extends ClientMetadata>(visible: readonly T[], all: readonly T[], grouped: boolean) {
  if (!grouped || !all.some((client) => client.group_name)) {
    return visible.map((client) => ({ client, heading: null }))
  }
  const totals = countByGroup(all)
  const counts = countByGroup(visible)
  return groupClients(visible, true).map((client, index, rows) => {
    const name = client.group_name ?? ''
    const continued = index > 0 && (rows[index - 1].group_name ?? '') === name
    const heading = continued ? null : { name, visible: counts.get(name) ?? 0, total: totals.get(name) ?? 0 }
    return { client, heading }
  })
}
