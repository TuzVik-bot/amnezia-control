import assert from 'node:assert/strict'
import test from 'node:test'
import { groupClients, clientGroupNames, clientGroupRows } from '../src/clientGrouping.ts'

test('optional grouping retains client objects, duplicate names, devices and stable identities', () => {
  const clients = [
    { id: 'key-a', name: 'same', group_name: 'Person B', device_name: 'Laptop' },
    { id: 'key-b', name: 'same', group_name: '', device_name: '' },
    { id: 'key-c', name: 'same', group_name: 'Person A', device_name: 'Work' },
    { id: 'key-d', name: 'same', group_name: 'Person B', device_name: 'Phone' },
  ]
  assert.deepEqual(groupClients(clients, false), clients)
  const grouped = groupClients(clients, true)
  assert.deepEqual(grouped.map((client) => client.id), ['key-c', 'key-a', 'key-d', 'key-b'])
  assert.equal(grouped[1], clients[0])
  assert.deepEqual(clients.map((client) => client.id), ['key-a', 'key-b', 'key-c', 'key-d'])
})

test('empty metadata keeps the existing flat order', () => {
  const clients = [{ id: 'a' }, { id: 'b', group_name: '' }, { id: 'c', group_name: '  ' }]
  assert.deepEqual(groupClients(clients, true), clients)
})


test('group headers distinguish exact client names and count filtered devices without counting headers as configs', () => {
  const clients = [
    { id: 'a', group_name: 'Alex', device_name: 'Phone' },
    { id: 'b', group_name: 'alex', device_name: 'Phone' },
    { id: 'c', group_name: 'Alex', device_name: 'Laptop' },
    { id: 'd', group_name: '', device_name: 'Tablet' },
  ]
  assert.deepEqual(new Set(clientGroupNames(clients)), new Set(['Alex', 'alex']))
  const visible = clientGroupRows([clients[0], clients[3]], clients, true)
  assert.deepEqual(visible[0].heading, { name: 'Alex', visible: 1, total: 2 })
  assert.deepEqual(visible[1].heading, { name: '', visible: 1, total: 1 })
  assert.equal(clientGroupRows([clients[0], clients[2]], clients, true)[1].heading, null)
  assert.equal(clientGroupRows([clients[3]], [clients[3]], true)[0].heading, null)
  assert.deepEqual(clients.map((client) => client.device_name), ['Phone', 'Phone', 'Laptop', 'Tablet'])
})

test('group headers count exact names across separate runs in the same trimmed group', () => {
  const clients = Object.freeze([
    { group_name: ' Alex ' }, { group_name: 'Alex' }, { group_name: ' Alex ' },
    { group_name: 'Alex' }, { group_name: '  ' }, { group_name: '' }, { group_name: undefined },
  ].map((client) => Object.freeze(client)))
  const rows = clientGroupRows(clients.filter((_, i) => i !== 3), clients, true)
  assert.deepEqual(rows.map(({ heading }) => heading), [
    { name: ' Alex ', visible: 2, total: 2 },
    { name: 'Alex', visible: 1, total: 2 },
    { name: ' Alex ', visible: 2, total: 2 },
    { name: '  ', visible: 1, total: 1 },
    { name: '', visible: 2, total: 2 },
    null,
  ])
})

test('preparing many group headers does not rescan the client list for each group', () => {
  let reads = 0
  const clients = Array.from({ length: 256 }, (_, i) => ({
    get group_name() { reads++; return `Group ${Math.floor(i / 2)}` },
  }))
  const rows = clientGroupRows(clients, clients, true)
  const headings = rows.map(({ heading }) => heading)
  assert.equal(headings.filter(Boolean).length, 128)
  assert.ok(reads <= 10 * clients.length, `read group names ${reads} times for ${clients.length} clients`)
})
