import { after, before, beforeEach, describe, test } from 'node:test'
import assert from 'node:assert/strict'
import { Readable } from 'node:stream'
import { MAX_POOLED_FRAMES } from '../src/body.ts'
import { acquire, capacity, release, retainedBytes } from '../src/pool.ts'
import { CaptureServer } from './helpers/capture.ts'

const server = new CaptureServer()
before(() => server.start())
after(() => server.stop())

const KB = 1024
const MB = 1024 * KB
const input = { Bucket: 'bucket', Key: 'key' }

/** Empties the pool, which is shared by all the tests. */
function drain (): void {
  for (const size of [64 * KB, 256 * KB, MB, 5 * MB, 16 * MB, 64 * MB]) {
    while (retainedBytes() > 0) {
      const before = retainedBytes()
      acquire(size)
      if (retainedBytes() === before) break
    }
  }
}

function allocations (t: { mock: any }): number[] {
  const sizes: number[] = []
  const allocUnsafeSlow = Buffer.allocUnsafeSlow
  t.mock.method(Buffer, 'allocUnsafeSlow', (size: number) => {
    if (size >= 64 * KB) sizes.push(size)
    return allocUnsafeSlow(size)
  })
  return sizes
}

const chunks = (size: number, chunk = 100 * KB): Readable =>
  Readable.from((function * () { for (let i = 0; i < size; i += chunk) yield Buffer.alloc(Math.min(chunk, size - i), 'x') })())

describe('pool', () => {
  beforeEach(() => {
    server.requests = []
    server.handler = (req, res) => { res.writeHead(200, { etag: '"etag"' }).end() }
  })

  test('a buffer which is given back is used again', () => {
    const buffer = acquire(MB)
    assert.equal(buffer.length, MB)
    assert.notEqual(acquire(MB), buffer)
    release(buffer)
    assert.equal(retainedBytes(), MB)
    assert.equal(acquire(2 * MB).length, 2 * MB)
    assert.equal(acquire(MB), buffer)
    assert.equal(retainedBytes(), 0)
  })

  test('small buffers and those over the limit are not kept', () => {
    release(Buffer.alloc(KB))
    assert.equal(retainedBytes(), 0)
    release(Buffer.allocUnsafeSlow(48 * MB))
    release(Buffer.allocUnsafeSlow(48 * MB))
    assert.equal(retainedBytes(), 48 * MB)
    drain()
    assert.equal(acquire(48 * MB).length, 48 * MB)
    assert.equal(retainedBytes(), 0)
  })

  test('the buffers are shared by contents of similar size', () => {
    assert.equal(capacity(1, 16 * MB), 64 * KB)
    assert.equal(capacity(64 * KB + 1, 16 * MB), 128 * KB)
    assert.equal(capacity(MB, 16 * MB), MB)
    assert.equal(capacity(6 * MB, 5 * MB), 6 * MB)
    assert.equal(capacity(9 * MB, 10 * MB), 10 * MB)
  })

  test('small uploads of a stream share their buffer', async (t) => {
    const sizes = allocations(t)
    for (let i = 0; i < 3; i++) {
      await server.client().upload({ ...input, Body: chunks(900 * KB + i) }, { partSize: 16 * MB })
      assert.equal(server.last().body.length, 900 * KB + i)
    }
    assert.deepEqual(sizes, [MB])
    assert.equal(retainedBytes(), MB)
    drain()
  })

  test('the buffer of a failed upload is not used again', async () => {
    server.handler = (req, res) => { res.writeHead(500).end() }
    await assert.rejects(server.client().upload({ ...input, Body: chunks(900 * KB) }))
    assert.equal(retainedBytes(), 0)
  })

  test('the parts are given back', async (t) => {
    server.handler = (req, res) => {
      if (req.query.some((q) => q.startsWith('uploads'))) res.end('<InitiateMultipartUploadResult><UploadId>id</UploadId></InitiateMultipartUploadResult>')
      else if (req.method === 'POST') res.end('<CompleteMultipartUploadResult><ETag>"all"</ETag></CompleteMultipartUploadResult>')
      else res.writeHead(200, { etag: '"etag"' }).end()
    }
    const sizes = allocations(t)
    await server.client().upload({ ...input, Body: chunks(11 * MB, MB) }, { queueSize: 1 })
    await server.client().upload({ ...input, Body: chunks(11 * MB, MB) }, { queueSize: 1 })
    assert.ok(sizes.filter((size) => size === 5 * MB).length <= 2, `${sizes}`)
    assert.ok(retainedBytes() >= 5 * MB)
    drain()
  })

  test('the chunks of a stream are given back when the dispatcher is shared', async (t) => {
    const sizes = allocations(t)
    const client = server.client()
    for (let i = 0; i < 3; i++) {
      await client.putObject({ ...input, Body: chunks(600 * KB), ContentLength: 600 * KB })
    }
    // Two full chunks, plus the last one which is not reused
    assert.equal(sizes.filter((size) => size > 256 * KB).length, 2, `${sizes}`)
    assert.ok(retainedBytes() > 512 * KB)
    drain()

    server.handler = (req, res) => { res.writeHead(500).end() }
    await assert.rejects(client.putObject({ ...input, Body: chunks(600 * KB), ContentLength: 600 * KB }))
    assert.equal(retainedBytes(), 0)
  })

  test('a large stream does not keep all its chunks until the response', async (t) => {
    const sizes = allocations(t)
    const client = server.client()
    const frame = 256 * KB + 9
    await client.putObject({ ...input, Body: chunks(16 * MB, MB), ContentLength: 16 * MB })
    assert.equal(sizes.filter((size) => size === frame).length, 64, `${sizes}`)
    // Only the chunks of the pool are referenced until the response, and given back
    assert.equal(retainedBytes(), MAX_POOLED_FRAMES * frame)

    sizes.length = 0
    await client.putObject({ ...input, Body: chunks(16 * MB, MB), ContentLength: 16 * MB })
    assert.equal(sizes.filter((size) => size === frame).length, 64 - MAX_POOLED_FRAMES, `${sizes}`)
    assert.equal(retainedBytes(), MAX_POOLED_FRAMES * frame)
    drain()
  })
})
