import { after, before, beforeEach, describe, test } from 'node:test'
import assert from 'node:assert/strict'
import { once } from 'node:events'
import { createHmac, hash, randomBytes } from 'node:crypto'
import { close as fsClose, createReadStream, mkdtempSync, open as fsOpen, read as fsRead, rmSync, writeFileSync } from 'node:fs'
import { open as openFile } from 'node:fs/promises'
import { tmpdir } from 'node:os'
import { join } from 'node:path'
import { createServer } from 'node:http'
import { PassThrough, Readable } from 'node:stream'
import { pipeline } from 'node:stream/promises'
import { setTimeout as sleep } from 'node:timers/promises'
import { crc32 } from 'node:zlib'
import { SelectObjectContentCommand } from '@aws-sdk/client-s3'
import { decode } from './helpers/aws-chunked.ts'
import { CaptureServer, credentials } from './helpers/capture.ts'
import { ChecksumMismatchError, NoSuchKey, S3Client, S3ServiceError } from '../src/index.ts'
import type { S3ClientOptions } from '../src/index.ts'

const server = new CaptureServer()
before(() => server.start())
after(() => server.stop())
beforeEach(() => { server.requests = [] })

const input = { Bucket: 'bucket', Key: 'key' }
const crc = (data: string | Buffer): string => {
  const b = Buffer.alloc(4)
  b.writeUInt32BE(crc32(data))
  return b.toString('base64')
}
const xmlError = (code: string): string => `<Error><Code>${code}</Code><Message>message</Message></Error>`

/** Replies with each response in turn, then with the last one. */
function respond (...responses: Array<[number, string?, Record<string, string>?]>): void {
  let i = 0
  server.handler = (_, res) => {
    const [status, body = '', headers = {}] = responses[Math.min(i++, responses.length - 1)]
    res.writeHead(status, headers)
    res.end(body)
  }
}

describe('retries', () => {
  const retrying = (options: S3ClientOptions = {}): S3Client => server.client({ maxAttempts: 3, ...options })

  test('server errors, sending the same body', async () => {
    respond([500, xmlError('InternalError')], [503, xmlError('ServiceUnavailable')], [200, '', { etag: '"a"' }])
    const res = await retrying().putObject({ ...input, Body: 'hello' })
    assert.equal(res.ETag, '"a"')
    assert.equal(res.$metadata.attempts, 3)
    assert.deepEqual(server.requests.map((r) => r.body.toString()), ['hello', 'hello', 'hello'])
    assert.equal(new Set(server.requests.map((r) => r.headers['x-amz-checksum-crc32'])).size, 1)
  })

  test('gives up after maxAttempts', async () => {
    respond([500, xmlError('InternalError')])
    await assert.rejects(retrying().getObject(input), (err: any) => err instanceof S3ServiceError && err.name === 'InternalError' && err.$metadata.attempts === 3)
    assert.equal(server.requests.length, 3)
  })

  test('does not retry the errors of the client', async () => {
    respond([403, xmlError('AccessDenied')])
    await assert.rejects(retrying().getObject(input), { name: 'AccessDenied', message: 'message' })
    assert.equal(server.requests.length, 1)
  })

  test('connection errors', async () => {
    let n = 0
    server.handler = (_, res) => { if (n++ === 0) res.destroy(); else res.end('ok') }
    const res = await retrying().getObject(input)
    assert.equal(await res.Body!.text(), 'ok')
    assert.equal(res.$metadata.attempts, 2)
  })

  // Without keep-alive, undici reports a cut response as a length mismatch or as a parser error
  for (const [name, headers] of Object.entries({ 'content-length': { 'content-length': '100' }, chunked: { 'transfer-encoding': 'chunked' } })) {
    test(`responses cut on a connection that closes (${name})`, async () => {
      const xml = '<ListBucketResult><Name>bucket</Name></ListBucketResult>'
      let n = 0
      server.handler = (_, res) => {
        if (n++ > 0) return res.end(xml)
        res.writeHead(200, { ...headers, connection: 'close' })
        res.write(xml.slice(0, 20), () => res.socket!.end())
      }
      const res = await retrying().listObjectsV2({ Bucket: 'bucket' })
      assert.equal(res.Name, 'bucket')
      assert.equal(res.$metadata.attempts, 2)
    })
  }

  test('error responses cut on a connection that closes', async () => {
    let n = 0
    server.handler = (_, res) => {
      if (n++ > 0) return res.end('ok')
      const body = xmlError('SlowDown')
      res.writeHead(503, { 'content-length': String(body.length), connection: 'close' })
      res.write(body.slice(0, 20), () => res.socket!.end())
    }
    const res = await retrying().getObject(input)
    assert.equal(await res.Body!.text(), 'ok')
    assert.equal(res.$metadata.attempts, 2)
  })

  test('streams cannot be sent twice', async () => {
    respond([500])
    await assert.rejects(retrying().putObject({ ...input, Body: Readable.from(['a']) }))
    assert.equal(server.requests.length, 1)
  })

  test('blobs can', async () => {
    respond([500], [200])
    await retrying().putObject({ ...input, Body: new Blob(['hello']) })
    assert.equal(server.requests.length, 2)
    assert.deepEqual(server.requests[0].body, server.requests[1].body)
    assert.match(server.requests[0].body.toString(), /^5\r\nhello\r\n0\r\nx-amz-checksum-crc32:/)
  })

  test('errors in a successful response', async () => {
    const ok = '<CompleteMultipartUploadResult><ETag>"a"</ETag></CompleteMultipartUploadResult>'
    respond([200, xmlError('InternalError')], [200, ''], [200, ok])
    const res = await retrying().completeMultipartUpload({ ...input, UploadId: 'a' })
    assert.equal(res.ETag, '"a"')
    assert.equal(res.$metadata.attempts, 3)
  })

  test('the delay can be aborted', async () => {
    respond([503, xmlError('SlowDown'), { 'retry-after': '4' }])
    const start = Date.now()
    await assert.rejects(retrying().getObject(input, { signal: AbortSignal.timeout(100) }), { name: 'TimeoutError' })
    assert.ok(Date.now() - start < 1000)
  })

  test('adaptive mode', async () => {
    respond([503, xmlError('SlowDown')], [200, 'ok'])
    const res = await retrying({ retryMode: 'adaptive' }).getObject(input)
    assert.equal(await res.Body!.text(), 'ok')
  })

  test('corrects the clock', async () => {
    const date = new Date(Date.now() + 3600_000).toUTCString()
    respond([403, xmlError('RequestTimeTooSkewed'), { date }], [200, 'ok'])
    const client = retrying()
    await client.getObject(input)
    const hour = (i: number): string => server.requests[i].headers['x-amz-date'].slice(0, 11)
    assert.equal(hour(1), new Date(date).toISOString().replace(/[-:]/g, '').slice(0, 11))
    assert.notEqual(hour(0), hour(1))
    await client.getObject(input)
    assert.equal(hour(2), hour(1))
  })

  test('corrects the clock after a stream upload too', async () => {
    const date = new Date(Date.now() + 3600_000).toUTCString()
    respond([403, xmlError('RequestTimeTooSkewed'), { date }], [200, '', { etag: '"a"' }])
    const client = retrying()
    // A stream can't be sent again, but the next requests must use the right clock
    await assert.rejects(client.putObject({ ...input, Body: Readable.from(['a']) }), { name: 'RequestTimeTooSkewed' })
    await client.putObject({ ...input, Body: Readable.from(['b']) })
    assert.equal(server.requests.length, 2)
    assert.equal(server.requests[1].headers['x-amz-date'].slice(0, 11), new Date(date).toISOString().replace(/[-:]/g, '').slice(0, 11))
  })

  test('refreshes expired credentials once', async () => {
    const calls: any[] = []
    respond([400, xmlError('ExpiredToken')], [200, 'ok'])
    const client = retrying({
      credentials: async (options) => { calls.push(options); return { ...credentials, accessKeyId: `KEY${calls.length}` } }
    })
    await client.getObject(input)
    assert.deepEqual(calls, [undefined, { forceRefresh: true }])
    assert.match(server.last().headers.authorization, /KEY2/)

    respond([400, xmlError('ExpiredToken')])
    server.requests = []
    await assert.rejects(client.getObject(input), { name: 'ExpiredToken' })
    assert.equal(server.requests.length, 2)
  })

  test('refreshes expired credentials after a stream upload too', async () => {
    const calls: any[] = []
    respond([400, xmlError('ExpiredToken')], [200, '', { etag: '"a"' }])
    const client = retrying({
      credentials: async (options) => { calls.push(options); return { ...credentials, accessKeyId: `KEY${calls.length}` } }
    })
    await assert.rejects(client.putObject({ ...input, Body: Readable.from(['a']) }), { name: 'ExpiredToken' })
    await client.putObject({ ...input, Body: Readable.from(['b']) })
    assert.deepEqual(calls, [undefined, { forceRefresh: true }])
    assert.match(server.last().headers.authorization, /KEY2/)
  })
})

describe('checksums', () => {
  const body = Buffer.alloc(300_000, 'abc')
  const good = { 'x-amz-checksum-crc32': crc(body), 'content-length': String(body.length) }
  const bad = { ...good, 'x-amz-checksum-crc32': 'AAAAAA==' }
  const consumers: Record<string, (b: Readable & { bytes: () => Promise<Uint8Array>, text: () => Promise<string> }) => Promise<unknown>> = {
    bytes: (b) => b.bytes(),
    text: (b) => b.text(),
    iteration: async (b) => { for await (const _ of b); },
    pipeline: (b) => pipeline(b, new PassThrough().resume())
  }
  for (const [name, consume] of Object.entries(consumers)) {
    test(`${name} verifies the response`, async () => {
      const client = server.client()
      respond([200, body as any, good])
      await consume((await client.getObject(input)).Body! as any)
      assert.equal(server.last().headers['x-amz-checksum-mode'], 'ENABLED')
      respond([200, body as any, bad])
      await assert.rejects(consume((await client.getObject(input)).Body! as any), (err) =>
        err instanceof ChecksumMismatchError && err.expected === 'AAAAAA==' && err.received === crc(body))
    })
  }

  test('late consumption', async () => {
    respond([200, body as any, bad])
    const res = await server.client().getObject(input)
    await sleep(50)
    await assert.rejects(res.Body!.bytes(), ChecksumMismatchError)
  })

  test('what cannot be verified is skipped', async () => {
    const client = server.client()
    respond([200, 'abc', { 'x-amz-checksum-crc32': 'AAAAAA==-3' }])
    await (await client.getObject(input)).Body!.text()
    respond([206, 'abc', { 'x-amz-checksum-crc32': 'AAAAAA==' }])
    await (await client.getObject({ ...input, Range: 'bytes=0-2' })).Body!.text()
    respond([200, 'abc', { 'x-amz-checksum-crc32': 'AAAAAA==' }])
    await (await server.client({ responseChecksumValidation: 'WHEN_REQUIRED' }).getObject(input)).Body!.text()
    assert.equal(server.last().headers['x-amz-checksum-mode'], undefined)
  })

  test('only when required', async () => {
    const client = server.client({ requestChecksumCalculation: 'WHEN_REQUIRED' })
    respond([200])
    await client.putObject({ ...input, Body: 'a' })
    assert.equal(server.last().headers['x-amz-checksum-crc32'], undefined)
    await client.putObject({ ...input, Body: Readable.from(['a']), ContentLength: 1 })
    assert.equal(server.last().body.toString(), 'a')
    assert.equal(server.last().headers['x-amz-content-sha256'], 'UNSIGNED-PAYLOAD')
    await client.deleteObjects({ Bucket: 'bucket', Delete: { Objects: [{ Key: 'a' }] } }).catch(() => {})
    assert.equal(server.last().headers['x-amz-checksum-crc32'], crc(server.last().body))
  })

  test('custom algorithms', async () => {
    class Length { #n = 0; update (d: Uint8Array): void { this.#n += d.length } digest (): Uint8Array { return Buffer.from([this.#n]) } }
    const client = server.client({ checksumAlgorithms: { XXHASH64: Length as any } })
    respond([200])
    await client.putObject({ ...input, Body: 'abc', ChecksumAlgorithm: 'XXHASH64' })
    assert.equal(server.last().headers['x-amz-checksum-xxhash64'], 'Aw==')
    await assert.rejects(server.client().putObject({ ...input, Body: 'abc', ChecksumAlgorithm: 'XXHASH64' }), /XXHASH64/)
  })
})

describe('request bodies', () => {
  const dir = mkdtempSync(join(tmpdir(), 'fast-s3-'))
  after(() => rmSync(dir, { recursive: true }))

  for (const size of [0, 1, 65537, 262143, 262144, 262145, 524288, 1_000_000]) {
    const data = Buffer.alloc(size, 'abcdefg')
    const file = join(dir, String(size))
    writeFileSync(file, data)
    const bodies: Record<string, () => any> = {
      stream: () => Readable.from(size === 0 ? [] : [data.subarray(0, 10), data.subarray(10)].filter((b) => b.length > 0)),
      'web stream': () => new Blob([data]).stream(),
      blob: () => new Blob([data]),
      file: () => createReadStream(file)
    }
    for (const [name, body] of Object.entries(bodies)) {
      test(`${name} of ${size} bytes`, async () => {
        respond([200])
        await server.client().putObject({ ...input, Body: body() })
        const { headers, body: received } = server.last()
        const { data: decoded, trailer } = decode(received)
        assert.ok(decoded.equals(data))
        assert.equal(trailer, `x-amz-checksum-crc32:${crc(data)}\r\n\r\n`)
        assert.equal(headers['content-encoding'], 'aws-chunked')
        assert.equal(headers['x-amz-content-sha256'], 'STREAMING-UNSIGNED-PAYLOAD-TRAILER')
        const known = name === 'blob' || name === 'file'
        assert.equal(headers['x-amz-decoded-content-length'], known ? String(size) : undefined)
        assert.equal(headers['content-length'], known ? String(received.length) : undefined)
      })
    }
  }

  /** Decodes signed chunks verifying all the signatures, as a server does. */
  function verify ({ headers, body }: { headers: Record<string, string>, body: Buffer }): { data: Buffer, trailer: string } {
    const [, scope, seed] = /Credential=[^/]+\/([^,]+),.*Signature=(\w+)/.exec(headers.authorization)!
    const key = scope.split('/').reduce<any>((k, part) => createHmac('sha256', k).update(part).digest(), 'AWS4' + credentials.secretAccessKey)
    let previous = seed
    const check = (algorithm: string, hashes: string, signature: string): void => {
      previous = createHmac('sha256', key).update([algorithm, headers['x-amz-date'], scope, previous, hashes].join('\n')).digest('hex')
      assert.equal(signature, previous)
    }
    const chunks: Buffer[] = []
    for (let i = 0; ;) {
      const eol = body.indexOf('\r\n', i)
      const [size, signature] = body.toString('latin1', i, eol).split(';chunk-signature=')
      const end = eol + 2 + parseInt(size, 16)
      const data = body.subarray(eol + 2, end)
      check('AWS4-HMAC-SHA256-PAYLOAD', hash('sha256', '') + '\n' + hash('sha256', data), signature)
      if (data.length === 0) {
        const [trailer, rest] = body.toString('latin1', end).split('x-amz-trailer-signature:')
        if (rest !== undefined) {
          check('AWS4-HMAC-SHA256-TRAILER', hash('sha256', trailer.replace('\r\n', '\n')), rest.slice(0, 64))
          assert.equal(rest.slice(64), '\r\n\r\n')
        } else assert.equal(trailer, '\r\n')
        return { data: Buffer.concat(chunks), trailer }
      }
      chunks.push(data)
      assert.equal(body.toString('latin1', end, end + 2), '\r\n')
      i = end + 2
    }
  }

  for (const size of [0, 1, 262143, 262144, 262145, 1_000_000]) {
    const data = Buffer.alloc(size, 'abcdefg')
    for (const known of [true, false]) {
      for (const checksum of [true, false]) {
        test(`signed chunks: ${size} bytes, ${known ? 'known' : 'unknown'} length, ${checksum ? 'with' : 'without'} checksum`, async () => {
          respond([200])
          const client = server.client({ payloadSigning: 'always', requestChecksumCalculation: checksum ? 'WHEN_SUPPORTED' : 'WHEN_REQUIRED' })
          await client.putObject({ ...input, Body: known ? new Blob([data]) : Readable.from(size === 0 ? [] : [data]) })
          const { headers, body } = server.last()
          const { data: decoded, trailer } = verify(server.last())
          assert.ok(decoded.equals(data))
          assert.equal(trailer, checksum ? `x-amz-checksum-crc32:${crc(data)}\r\n` : '\r\n')
          assert.equal(headers['x-amz-trailer'], checksum ? 'x-amz-checksum-crc32' : undefined)
          assert.equal(headers['content-encoding'], 'aws-chunked')
          assert.equal(headers['x-amz-content-sha256'], 'STREAMING-AWS4-HMAC-SHA256-PAYLOAD' + (checksum ? '-TRAILER' : ''))
          assert.equal(headers['x-amz-decoded-content-length'], known ? String(size) : undefined)
          assert.equal(headers['content-length'], known ? String(body.length) : undefined)
        })
      }
    }
  }

  test('signed chunks are signed again when retrying', async () => {
    respond([500], [200])
    server.requests = []
    await server.client({ payloadSigning: 'always', maxAttempts: 2 }).putObject({ ...input, Body: new Blob(['abc']) })
    assert.equal(server.requests.length, 2)
    for (const request of server.requests) assert.equal(verify(request).data.toString(), 'abc')
  })

  test('anonymous requests cannot be signed', async () => {
    respond([200])
    await server.client({ payloadSigning: 'always', credentials: false }).putObject({ ...input, Body: new Blob(['abc']) })
    assert.equal(server.last().headers['x-amz-content-sha256'], 'STREAMING-UNSIGNED-PAYLOAD-TRAILER')
    assert.equal(decode(server.last().body).data.toString(), 'abc')
  })

  // The buffer of the chunks is reused only with the default dispatcher
  for (const payloadSigning of ['auto', 'always'] as const) {
    test(`the content is not overwritten before it is sent, payloadSigning ${payloadSigning}`, async () => {
      const received: Array<{ headers: any, body: Buffer }> = []
      const slow = createServer(async (req, res) => {
        const chunks: Buffer[] = []
        let read = 0
        for await (const chunk of req) {
          chunks.push(chunk)
          // Slow enough to fill all the buffers between the client and the server
          if ((read += chunk.length) > 1024 * 1024) { read = 0; await sleep(5) }
        }
        received.push({ headers: req.headers, body: Buffer.concat(chunks) })
        res.end()
      })
      slow.listen(0, '127.0.0.1')
      await once(slow, 'listening')
      const client = new S3Client({ endpoint: `http://127.0.0.1:${(slow.address() as any).port}`, region: 'us-east-1', credentials, forcePathStyle: true, payloadSigning })
      try {
        const data = randomBytes(20_000_000)
        const split = function * (size: number): Generator<Buffer> { for (let i = 0; i < data.length; i += size) yield data.subarray(i, i + size) }
        for (const Body of [Readable.from(split(65536)), Readable.from(split(1000), { objectMode: false }), Readable.from(split(700_000)), new Blob([data])]) {
          await client.putObject({ ...input, Body, ContentLength: data.length })
          const request = received.pop()!
          const { data: decoded } = payloadSigning === 'always' ? verify(request) : decode(request.body)
          assert.ok(decoded.equals(data))
        }
      } finally {
        await client.destroy()
        slow.close()
      }
    })
  }

  test('streams in any state', async () => {
    respond([200])
    const send = async (Body: Readable): Promise<string> => {
      await server.client().putObject({ ...input, Body })
      return decode(server.last().body).data.toString()
    }
    const paused = Readable.from(['a', 'b'])
    paused.pause()
    assert.equal(await send(paused), 'ab')
    const encoded = Readable.from([Buffer.from('é')], { objectMode: false })
    encoded.setEncoding('utf8')
    assert.equal(await send(encoded), 'é')
    const listened = Readable.from(['a', 'b'])
    listened.on('readable', () => {})
    assert.equal(await send(listened), 'ab')
    const destroyed = Readable.from(['a'])
    destroyed.destroy()
    await assert.rejects(send(destroyed), { code: 'ERR_STREAM_PREMATURE_CLOSE' })
    const errored = new PassThrough()
    errored.on('error', () => {})
    errored.destroy(new Error('kaboom'))
    await assert.rejects(send(errored), /kaboom/)
  })

  test('content which does not match its length', async () => {
    respond([200])
    for (const length of [1, 299_999, 300_001, 600_000]) {
      const Body = Readable.from([Buffer.alloc(100_000), Buffer.alloc(200_000)])
      await assert.rejects(server.client().putObject({ ...input, Body, ContentLength: length }), { code: 'UND_ERR_REQ_CONTENT_LENGTH_MISMATCH' })
    }
  })

  test('files are read in large chunks, in any state', async () => {
    respond([200])
    const data = randomBytes(1_000_000)
    const path = join(dir, 'large')
    writeFileSync(path, data)
    const send = async (Body: any, expected: Buffer, options?: S3ClientOptions): Promise<void> => {
      await server.client(options).putObject({ ...input, Body })
      const { body } = server.last()
      assert.ok((options === undefined ? decode(body).data : body).equals(expected))
    }
    const sizes: number[] = []
    const observed = createReadStream(path)
    observed.on('data', (chunk) => sizes.push(chunk.length)).pause()
    await send(observed, data)
    assert.ok(Math.max(...sizes) > 65536)
    await send(createReadStream(path), data, { requestChecksumCalculation: 'WHEN_REQUIRED' })
    await send(createReadStream(path, { start: 1000, end: 900_000 }), data.subarray(1000, 900_001))
    await send(createReadStream(path, { highWaterMark: 1024 }), data)
    // Something was already read
    for (const file of [path, join(dir, '65537')]) {
      const started = createReadStream(file)
      started.read(0)
      await sleep(20)
      assert.ok(started.readableLength > 0)
      await send(started, file === path ? data : Buffer.alloc(65537, 'abcdefg'))
    }
    // Small files do not need larger buffers
    const small = createReadStream(join(dir, '1'))
    await send(small, Buffer.from('a'))
    assert.equal(small.readableHighWaterMark, 65536)
  })

  test('a file is read without its stream', async () => {
    respond([200])
    const data = Buffer.alloc(65537, 'abcdefg')
    const path = join(dir, '65537')
    for (const options of [undefined, { start: 10, end: 60_000 }, { autoClose: false }]) {
      const stream = createReadStream(path, options)
      const events: string[] = []
      stream.on('end', () => events.push('end')).on('close', () => events.push('close'))
      await server.client().putObject({ ...input, Body: stream })
      assert.ok(decode(server.last().body).data.equals(options?.start === undefined ? data : data.subarray(10, 60_001)))
      assert.equal(stream.bytesRead, 0)
      await sleep(20)
      assert.deepEqual(events, options?.autoClose === false ? ['end'] : ['end', 'close'])
      stream.destroy()
    }
  })

  test('a file with its own way to read is read with its stream', async () => {
    respond([200])
    const data = Buffer.alloc(65537, 'abcdefg')
    const path = join(dir, '65537')
    const custom = createReadStream(path, { fs: { open: fsOpen, read: fsRead, close: fsClose } })
    await server.client().putObject({ ...input, Body: custom })
    assert.ok(decode(server.last().body).data.equals(data))
    assert.equal(custom.bytesRead, 65537)
    const handle = await openFile(path)
    const fromHandle = handle.createReadStream()
    await server.client().putObject({ ...input, Body: fromHandle })
    assert.ok(decode(server.last().body).data.equals(data))
    assert.equal(fromHandle.bytesRead, 65537)
  })

  test('a file destroyed before it is sent', async () => {
    respond([200])
    const stream = createReadStream(join(dir, '65537'))
    const sent = server.client().putObject({ ...input, Body: stream })
    stream.destroy(new Error('gone'))
    await assert.rejects(sent, { message: 'gone' })
  })

  test('part of a file', async () => {
    respond([200])
    await server.client().putObject({ ...input, Body: createReadStream(join(dir, '65537'), { start: 10, end: 19 }) })
    assert.equal(server.last().headers['x-amz-decoded-content-length'], '10')
  })

  test('typed arrays, with an offset too', async () => {
    respond([200])
    const bytes = new Uint8Array([1, 2, 3, 4, 5, 6, 7, 8])
    for (const [body, expected] of [[bytes.subarray(2, 4), [3, 4]], [bytes.buffer, [...bytes]], [new Uint16Array(bytes.buffer, 2, 1), [3, 4]], [new DataView(bytes.buffer, 1, 1), [2]]] as const) {
      await server.client().putObject({ ...input, Body: body as any })
      assert.deepEqual([...server.last().body], expected)
    }
  })

  test('the content encoding is preserved', async () => {
    respond([200])
    await server.client().putObject({ ...input, Body: Readable.from(['a']), ContentEncoding: 'gzip' })
    assert.equal(server.last().headers['content-encoding'], 'gzip,aws-chunked')
    await server.client().putObject({ ...input, Body: Readable.from(['a']), ContentEncoding: '' })
    assert.equal(server.last().headers['content-encoding'], 'aws-chunked')
    await server.client().putObject({ ...input, Body: Readable.from(['a']), Metadata: { 'removed-header': 'content-encoding' } })
    assert.equal(server.last().headers['content-encoding'], 'aws-chunked')
  })

  test('errors of the source', async () => {
    respond([200])
    const failing = Readable.from((async function * () { yield 'a'; throw new Error('kaboom') })())
    await assert.rejects(server.client().putObject({ ...input, Body: failing }), /kaboom/)
    await assert.rejects(server.client().putObject({ ...input, Body: createReadStream(join(dir, 'missing')) }), { code: 'ENOENT' })
  })

  test('the source is destroyed when the request is aborted', async () => {
    const source = new PassThrough()
    source.write('a')
    const controller = new AbortController()
    const promise = server.client().putObject({ ...input, Body: source }, { signal: controller.signal })
    await sleep(50)
    controller.abort()
    await assert.rejects(promise, { name: 'AbortError' })
    if (!source.closed) await once(source, 'close')
  })

  test('the payload is hashed only if needed', async () => {
    respond([200])
    for (const [payloadSigning, expected] of [['auto', hash('sha256', 'a')], ['always', hash('sha256', 'a')], ['never', 'UNSIGNED-PAYLOAD']] as const) {
      await server.client({ payloadSigning }).putObject({ ...input, Body: 'a' })
      assert.equal(server.last().headers['x-amz-content-sha256'], expected)
    }
  })
})

describe('aborting', () => {
  test('before, while waiting and while reading', async () => {
    server.handler = () => {}
    await assert.rejects(server.client().getObject(input, { signal: AbortSignal.abort() }), { name: 'AbortError' })
    await assert.rejects(server.client().getObject(input, { signal: AbortSignal.timeout(50) }), { name: 'TimeoutError' })
    server.handler = (_, res) => { res.writeHead(200, { 'content-length': 10 }); res.write('a') }
    const controller = new AbortController()
    const { Body } = await server.client().getObject(input, { signal: controller.signal })
    setTimeout(() => controller.abort(), 20)
    await assert.rejects(Body!.text(), { name: 'AbortError' })
  })

  test('does not leak listeners', async () => {
    const { signal } = new AbortController()
    const { getEventListeners } = await import('node:events')
    respond([200, '', { 'content-length': '0' }])
    const client = server.client()
    for (let i = 0; i < 20; i++) {
      await client.putObject({ ...input, Body: 'a' }, { signal })
      await client.headObject(input, { signal })
    }
    await sleep(20)
    assert.ok(getEventListeners(signal, 'abort').length <= 1)
  })
})

describe('regions', () => {
  test('redirects are followed and remembered', async () => {
    const regions: string[] = []
    server.handler = (req, res) => {
      const region = /Credential=[^/]+\/\d+\/([^/]+)/.exec(req.headers.authorization)![1]
      regions.push(region)
      if (region === 'eu-west-1') res.end('ok')
      else res.writeHead(301, { 'x-amz-bucket-region': 'eu-west-1' }).end(xmlError('PermanentRedirect'))
    }
    const client = server.client({ followRegionRedirects: true })
    await client.getObject(input)
    await client.getObject(input)
    await client.getObject({ ...input, Bucket: 'other' })
    assert.deepEqual(regions, ['us-east-1', 'eu-west-1', 'eu-west-1', 'us-east-1', 'eu-west-1'])
    await assert.rejects(server.client().getObject(input), { name: 'PermanentRedirect' })
  })

  test('the location constraint is added automatically', async () => {
    respond([200])
    const client = server.client({ region: 'eu-west-1' })
    const params = { Bucket: 'bucket' }
    await client.createBucket(params)
    assert.match(server.last().body.toString(), /<LocationConstraint>eu-west-1</)
    assert.deepEqual(params, { Bucket: 'bucket' })
    await server.client().createBucket(params)
    assert.equal(server.last().body.length, 0)
  })
})

describe('S3 Express', () => {
  const Bucket = 'my-bucket--usw2-az1--x-s3'
  const session = (n: number, ttl: number): string => `<CreateSessionResult><Credentials><SessionToken>token${n}</SessionToken><SecretAccessKey>secret</SecretAccessKey><AccessKeyId>SESSION${n}</AccessKeyId><Expiration>${new Date(Date.now() + ttl).toISOString()}</Expiration></Credentials></CreateSessionResult>`
  const setup = (ttl: number, options: S3ClientOptions = {}): { client: S3Client, sessions: () => number } => {
    let n = 0
    server.handler = (req, res) => { res.end(req.query.some((q) => q.startsWith('session')) ? session(++n, ttl) : 'ok') }
    return { client: server.client({ region: 'us-west-2', ...options }), sessions: () => n }
  }

  test('one session is shared by all the requests', async () => {
    const { client, sessions } = setup(300_000)
    await Promise.all(Array.from({ length: 5 }, () => client.getObject({ Bucket, Key: 'a' })))
    await client.getObject({ Bucket, Key: 'a' })
    assert.equal(sessions(), 1)
    const { headers } = server.last()
    assert.match(headers.authorization, /Credential=SESSION1\/\d+\/us-west-2\/s3express\/aws4_request/)
    assert.match(headers.authorization, /x-amz-s3session-token/)
    assert.equal(headers['x-amz-s3session-token'], 'token1')
    assert.equal(headers['x-amz-security-token'], undefined)
    assert.match(server.requests[0].headers.authorization, /AKIDEXAMPLE/)
  })

  test('sessions about to expire are never used', async () => {
    const { client, sessions } = setup(10_000)
    await client.getObject({ Bucket, Key: 'a' })
    await client.getObject({ Bucket, Key: 'a' })
    assert.equal(sessions(), 2)
    assert.equal(server.last().headers['x-amz-s3session-token'], 'token2')
  })

  test('can be disabled', async () => {
    const { client, sessions } = setup(300_000, { disableS3ExpressSessionAuth: true })
    await client.getObject({ Bucket, Key: 'a' })
    assert.equal(sessions(), 0)
    assert.match(server.last().headers.authorization, /AKIDEXAMPLE.*s3express/)
  })

  test('presigned URLs use the session too', async () => {
    const { client } = setup(300_000)
    const url = new URL(await client.presign('getObject', { Bucket, Key: 'a' }))
    assert.equal(url.searchParams.get('X-Amz-S3session-Token'), 'token1')
    assert.equal(url.searchParams.get('X-Amz-Security-Token'), null)
  })
})

describe('endpoints', () => {
  const hostOf = async (options: S3ClientOptions, params: any = input): Promise<string> => {
    let seen = ''
    const client = new S3Client({
      region: 'eu-west-1',
      credentials,
      maxAttempts: 1,
      onRequest: (req) => { seen = req.origin + req.path; throw new Error('stop') },
      ...options
    })
    await assert.rejects(client.getObject(params), /stop/)
    await client.close()
    return seen
  }

  test('AWS', async () => {
    assert.equal(await hostOf({}), 'https://bucket.s3.eu-west-1.amazonaws.com/key')
    assert.equal(await hostOf({ forcePathStyle: true }), 'https://s3.eu-west-1.amazonaws.com/bucket/key')
    assert.equal(await hostOf({ useDualstackEndpoint: true, useFipsEndpoint: true }), 'https://bucket.s3-fips.dualstack.eu-west-1.amazonaws.com/key')
    assert.equal(await hostOf({ useAccelerateEndpoint: true }), 'https://bucket.s3-accelerate.amazonaws.com/key')
    assert.equal(await hostOf({}, { ...input, Bucket: 'with.dots' }), 'https://s3.eu-west-1.amazonaws.com/with.dots/key')
    assert.equal(await hostOf({}, { ...input, Bucket: 'arn:aws:s3:eu-west-1:123456789012:accesspoint:ap' }), 'https://ap-123456789012.s3-accesspoint.eu-west-1.amazonaws.com/key')
    assert.equal(await hostOf({ bucketEndpoint: true }, { ...input, Bucket: 'https://example.com/base' }), 'https://example.com/base/key')
  })

  test('multi-region access points use SigV4a', async () => {
    respond([200, 'ok'])
    let authorization = ''
    const { MockAgent } = await import('undici')
    const agent = new MockAgent()
    agent.disableNetConnect()
    agent.get('https://mrap.accesspoint.s3-global.amazonaws.com').intercept({ path: '/key' }).reply(({ headers }: any) => {
      authorization = JSON.stringify(headers)
      return { statusCode: 200, data: 'ok' }
    })
    const client = new S3Client({ region: 'eu-west-1', credentials, dispatcher: agent })
    await client.getObject({ ...input, Bucket: 'arn:aws:s3::123456789012:accesspoint:mrap' })
    assert.match(authorization, /AWS4-ECDSA-P256-SHA256/)
    await agent.close()
  })
})

describe('input validation', () => {
  const client = (): S3Client => server.client()
  test('missing parameters', async () => {
    await assert.rejects(client().getObject({ Bucket: 'a' } as any), /"Key"/)
    await assert.rejects(client().getObject({ ...input, Key: '' }), /"Key"/)
    await assert.rejects(client().getObject({ Key: 'a' } as any), /"Bucket"/)
    await assert.rejects(client().getObject(undefined as any), TypeError)
    await assert.rejects(client().getObject({ ...input, Bucket: 'a/b' }), { name: 'InvalidBucketName' })
    await assert.rejects(client().putObject({ ...input, Body: {} as any }), /body/)
    assert.equal(server.requests.length, 0)
  })

  test('header injection', async () => {
    await assert.rejects(client().putObject({ ...input, Metadata: { a: 'b\r\nx-evil: 1' } }))
    await assert.rejects(client().putObject({ ...input, ContentType: 'a\nb' }))
    assert.equal(server.requests.length, 0)
  })

  test('numbers and booleans given as strings', async () => {
    const PartNumber = '1&x-amz-copy-source=%2Fbucket%2Fother' as any
    const encoded = 'partNumber=1%26x-amz-copy-source%3D%252Fbucket%252Fother'
    await client().uploadPart({ ...input, UploadId: 'id', PartNumber, Body: 'a' })
    assert.deepEqual(server.last().query, [encoded, 'uploadId=id'])
    const url = new URL(await client().presign('uploadPart', { ...input, UploadId: 'id', PartNumber }))
    assert.equal(url.searchParams.get('partNumber'), PartNumber)
    assert.equal(url.searchParams.has('x-amz-copy-source'), false)

    const Quiet = 'true</Quiet><Object><Key>other</Key></Object><Quiet>true' as any
    respond([200, '<DeleteResult/>'])
    await client().deleteObjects({ Bucket: 'bucket', Delete: { Objects: [{ Key: 'a' }], Quiet } })
    const body = server.last().body.toString()
    assert.equal(body.match(/<Object>/g)!.length, 1)
    assert.ok(body.includes('<Quiet>true&lt;/Quiet&gt;'))
  })

  test('keys which look like relative paths', async () => {
    respond([200, 'ok'])
    for (const [Key, path] of [['../a', '/bucket/../a'], ['a//b/', '/bucket/a//b/'], ['/a', '/bucket//a'], ['.', '/bucket/.']]) {
      await client().getObject({ ...input, Key })
      assert.equal(server.last().path, path)
    }
  })
})

test('anonymous requests', async () => {
  respond([200, 'ok'])
  const client = server.client({ credentials: false })
  await client.getObject(input)
  assert.equal(server.last().headers.authorization, undefined)
  assert.equal(server.last().headers['x-amz-date'], undefined)
})

test('hooks', async () => {
  respond([500, xmlError('InternalError')], [200, 'ok'])
  const events: any[] = []
  const client = server.client({
    maxAttempts: 2,
    onRequest: (req) => { events.push([req.operation, req.method, req.path, req.attempt]); req.headers.push('x-custom', 'a') },
    onResponse: (res) => { events.push([res.statusCode, res.attempt]) }
  })
  await client.getObject(input)
  assert.deepEqual(events, [['GetObject', 'GET', '/bucket/key', 1], [500, 1], ['GetObject', 'GET', '/bucket/key', 2], [200, 2]])
  assert.equal(server.last().headers['x-custom'], 'a')
  assert.match(server.last().headers.authorization, /x-custom/)
})

test('errors', async () => {
  respond([404, '<Error><Code>NoSuchKey</Code><Message>m</Message><Key>k</Key><RequestId>r</RequestId><HostId>h</HostId></Error>'])
  await assert.rejects(server.client().getObject(input), (err: any) => {
    assert.ok(err instanceof NoSuchKey && err instanceof S3ServiceError && err instanceof Error)
    assert.equal(err.name, 'NoSuchKey')
    assert.equal(err.$metadata.requestId, 'r')
    assert.equal(err.$metadata.extendedRequestId, 'h')
    assert.equal(err.$response!.statusCode, 404)
    return true
  })
  // Not everything is able to speak XML
  respond([502, '<html>Bad Gateway</html>'])
  await assert.rejects(server.client().getObject(input), (err: any) => err.$metadata.httpStatusCode === 502)
  respond([403, '<Error><Code>__proto__</Code><constructor>x</constructor></Error>'])
  await assert.rejects(server.client().getObject(input), S3ServiceError)
  respond([200, '<ListBucketResult><Contents>'])
  await assert.rejects(server.client().listObjectsV2({ Bucket: 'bucket' }))
})

test('SelectObjectContent', async () => {
  const message = (headers: Record<string, string>, payload: string): Buffer => {
    const h = Buffer.concat(Object.entries(headers).map(([k, v]) => {
      const length = Buffer.alloc(2)
      length.writeUInt16BE(v.length)
      return Buffer.concat([Buffer.from([k.length]), Buffer.from(k), Buffer.from([7]), length, Buffer.from(v)])
    }))
    const data = Buffer.from(payload)
    const out = Buffer.alloc(16 + h.length + data.length)
    out.writeUInt32BE(out.length, 0)
    out.writeUInt32BE(h.length, 4)
    out.writeUInt32BE(crc32(out.subarray(0, 8)), 8)
    h.copy(out, 12)
    data.copy(out, 12 + h.length)
    out.writeUInt32BE(crc32(out.subarray(0, -4)), out.length - 4)
    return out
  }
  const event = (type: string, payload = ''): Buffer => message({ ':message-type': 'event', ':event-type': type }, payload)
  const stats = (name: string): string => `<${name}><BytesScanned>1</BytesScanned><BytesProcessed>2</BytesProcessed><BytesReturned>3</BytesReturned></${name}>`
  const stream = Buffer.concat([event('Records', 'a,b\n'), event('Cont'), event('Progress', stats('Progress')), event('Records', 'c,d\n'), event('Stats', stats('Stats')), event('End')])
  const params = { ...input, Expression: 'SELECT 1', ExpressionType: 'SQL', InputSerialization: { CSV: {} }, OutputSerialization: { CSV: {} } } as const
  const collect = async (iterable: any): Promise<any[]> => {
    const out = []
    for await (const e of iterable) out.push(e.Records ? Buffer.from(e.Records.Payload).toString() : e)
    return out
  }
  // Split in pieces of any size
  for (const size of [1, 7, 100, stream.length]) {
    server.handler = async (_, res) => {
      for (let i = 0; i < stream.length; i += size) {
        res.write(stream.subarray(i, i + size))
        if (size > 1) await sleep(1)
      }
      res.end()
    }
    const actual = await collect((await server.client().selectObjectContent(params)).Payload)
    assert.equal(actual.length, 6)
    if (size === stream.length) {
      assert.deepEqual(actual, await collect((await server.aws().send(new SelectObjectContentCommand(params))).Payload))
    }
  }

  server.handler = (_, res) => { res.end(message({ ':message-type': 'error', ':error-code': 'CastFailed', ':error-message': 'nope' }, '')) }
  await assert.rejects(async () => collect((await server.client().selectObjectContent(params)).Payload), { name: 'CastFailed', message: 'nope' })
  const corrupted = event('Records', 'abc')
  corrupted[corrupted.length - 6] ^= 1
  server.handler = (_, res) => { res.end(corrupted) }
  await assert.rejects(async () => collect((await server.client().selectObjectContent(params)).Payload), /Corrupted/)
  server.handler = (_, res) => { res.end(stream.subarray(0, -3)) }
  await assert.rejects(async () => collect((await server.client().selectObjectContent(params)).Payload), /truncated/)
})
