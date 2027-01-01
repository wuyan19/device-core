// Run against one installed product UI at a time. Bundle its real WS client.
import assert from 'node:assert/strict'
import { readFileSync } from 'node:fs'
import { createRequire } from 'node:module'
import { resolve } from 'node:path'

const ui = resolve(process.argv[2])
const { buildSync } = createRequire(resolve(ui, 'package.json'))('esbuild')
const rack = ui.endsWith('ui-rack')
const result = buildSync({
  entryPoints: [resolve(ui, rack ? 'src/ws.ts' : 'src/transport.ts')],
  bundle: true, write: false, format: 'esm', platform: 'browser',
})
let socket
globalThis.location = new URL('http://localhost/')
globalThis.window = globalThis
globalThis.WebSocket = class {
  static OPEN = 1
  readyState = 1
  constructor() { socket = this }
  close() {}
  send(text) { this.last = JSON.parse(text) }
}
const mod = await import('data:text/javascript;base64,' + Buffer.from(result.outputFiles[0].contents).toString('base64'))
const client = rack ? new mod.Ws() : new mod.RemoteTransport('localhost', 18700, 'fixture')
if (rack) client.start()
assert.equal(socket.binaryType, 'arraybuffer')
const events = []
for (const kind of ['ports', 'holders', 'metaChanged', 'data']) {
  const cb = (...args) => events.push([kind, ...args.map(x => x instanceof Uint8Array ? [...x] : x)])
  if (rack) client.on(kind, cb)
  else client['on' + kind[0].toUpperCase() + kind.slice(1)](cb)
}
for (const [frame, expected] of JSON.parse(readFileSync(new URL('v1.json', import.meta.url)))) {
  socket.onmessage({data: Array.isArray(frame) ? Uint8Array.from(frame).buffer : JSON.stringify(frame)})
  assert.deepEqual(events.splice(0), [expected])
}
const { config, errors } = JSON.parse(readFileSync(new URL('open-v1.json', import.meta.url)))
socket.onopen()
try {
  for (const ssh of errors) {
    const request = client.open('ssh::shell', rack ? undefined : config)
    await new Promise(resolve => setImmediate(resolve))
    assert.deepEqual(socket.last, { action: 'open', port: 'ssh::shell', config })
    socket.onmessage({ data: JSON.stringify({type: 'error', port: 'ssh::shell', message: 'failed', ssh}) })
    await assert.rejects(request, err => {
      assert.deepEqual(err.ssh, ssh)
      return true
    })
  }
} finally {
  client.dispose?.()
  client.stop?.()
}
console.log(ui, 'WS v1 passed')
