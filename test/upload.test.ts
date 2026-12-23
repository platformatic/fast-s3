import { after, before, beforeEach, describe, test } from 'node:test'
import assert from 'node:assert/strict'
import { once } from 'node:events'
import { PassThrough, Readable } from 'node:stream'
import { setTimeout as sleep } from 'node:timers/promises'
import { CaptureServer } from './helpers/capture.ts'
import type { CapturedRequest } from './helpers/capture.ts'

const server = new CaptureServer()
before(() => server.start())
after(() => server.stop())

const MB = 1024 * 1024
const input = { Bucket: 'bucket', Key: 'some key' }
let parts: Map<number, Buffer>
let active = 0
let maxActive = 0
let onPart: (number: number, req: CapturedRequest) => number | undefined

beforeEach(() => {
  server.requests = []
  parts = new Map()
  active = maxActive = 0
  onPart = () => undefined
  server.handler = (req, res) => {
    const number = Number(req.query.find((q) => q.startsWith('partNumber='))?.slice(11))
    if (number) {
      const status = onPart(number, req)
      if (status === 0) return
      maxActive = Math.max(maxActive, ++active)
      parts.set(number, req.body)
      // Complete them in a different order
      setTimeout(() => { active--; res.writeHead(status ?? 200, { etag: `"${number}"`, 'x-amz-checksum-crc32': 'c' + number }).end() }, 30 - number * 3)
    } else if (req.query.some((q) => q.startsWith('uploads'))) {
      res.end('<InitiateMultipartUploadResult><UploadId>id&amp;1</UploadId></InitiateMultipartUploadResult>')
    } else if (req.method === 'POST') {
      res.end('<CompleteMultipartUploadResult><ETag>"all"</ETag><Location>http://host/bucket/some%2Fkey</Location></CompleteMultipartUploadResult>')
    } else {
      res.writeHead(req.method === 'DELETE' ? 204 : 200, { etag: '"single"' }).end()
    }
  }
})

const data = Buffer.from(Array.from({ length: 17 * MB / 4 }, (_, i) => i % 251))
const big = Buffer.concat([data, data, data, data])
const aborted = (): boolean => server.requests.some((r) => r.method === 'DELETE')

describe('upload', () => {
  const sources: Record<string, () => any> = {
    buffer: () => big,
    stream: () => Readable.from((function * () { for (let i = 0; i < big.length; i += 70_001) yield big.subarray(i, i + 70_001) })()),
    'large chunks': () => Readable.from([big]),
    blob: () => new Blob([big])
  }
  for (const [name, source] of Object.entries(sources)) {
    test(`${name} in parts`, async () => {
      const progress: number[] = []
      const result = await server.client().upload({ ...input, Body: source(), ContentType: 'a/b', Metadata: { a: 'b' } }, { onProgress: (p) => progress.push(p.loaded) })
      assert.equal(result.ETag, '"all"')
      assert.equal(result.Location, 'http://host/bucket/some/key')
      assert.equal(result.Key, input.Key)
      assert.ok(Buffer.concat([1, 2, 3, 4].map((n) => parts.get(n)!)).equals(big))
      assert.equal(parts.size, 4)
      assert.equal(progress.at(-1), big.length)
      const [create] = server.requests
      assert.equal(create.headers['content-type'], 'a/b')
      assert.equal(create.headers['x-amz-checksum-algorithm'], 'CRC32')
      assert.equal(create.headers['x-amz-meta-a'], 'b')
      assert.equal(server.last().body.toString().replace(/^.*?<Part>/s, '<Part>'),
        [1, 2, 3, 4].map((n) => `<Part><ETag>&quot;${n}&quot;</ETag><ChecksumCRC32>c${n}</ChecksumCRC32><PartNumber>${n}</PartNumber></Part>`).join('') + '</CompleteMultipartUpload>')
    })
  }

  test('small content is sent with a single request', async () => {
    for (const body of ['hello', Readable.from(['hel', 'lo']), new Blob(['hello']), big.subarray(0, 5 * MB)]) {
      server.requests = []
      const result = await server.client().upload({ ...input, Body: body })
      assert.equal(server.requests.length, 1)
      assert.equal(server.last().method, 'PUT')
      assert.equal(result.ETag, '"single"')
      assert.equal(result.Location, `${server.endpoint}/bucket/some%20key`)
    }
    await server.client().upload({ ...input, Body: Readable.from([]) })
    assert.equal(server.last().body.length, 0)
  })

  test('a stream which fits in a part does not allocate one', async (t) => {
    const sizes: number[] = []
    const allocUnsafeSlow = Buffer.allocUnsafeSlow
    t.mock.method(Buffer, 'allocUnsafeSlow', (size: number) => {
      sizes.push(size)
      return allocUnsafeSlow(size)
    })
    const chunk = big.subarray(0, 1000)
    await server.client().upload({ ...input, Body: Readable.from([chunk]) }, { partSize: 16 * MB })
    assert.ok(server.last().body.equals(chunk))
    await server.client().upload({ ...input, Body: Readable.from([chunk, Buffer.alloc(0), chunk, chunk]) }, { partSize: 16 * MB })
    assert.ok(server.last().body.equals(Buffer.concat([chunk, chunk, chunk])))
    assert.equal(server.requests.length, 2)
    assert.deepEqual(sizes.filter((size) => size >= 5 * MB), [])
  })

  test('a stream is split exactly at the size of a part', async () => {
    const chunks = (data: Buffer): Readable =>
      Readable.from((function * () { for (let i = 0; i < data.length; i += 70_001) yield data.subarray(i, i + 70_001) })())
    await server.client().upload({ ...input, Body: chunks(big.subarray(0, 5 * MB)) })
    assert.equal(server.requests.length, 1)
    assert.ok(server.last().body.equals(big.subarray(0, 5 * MB)))

    server.requests = []
    await server.client().upload({ ...input, Body: chunks(big.subarray(0, 5 * MB + 1)) })
    assert.deepEqual([...parts.keys()].sort(), [1, 2])
    assert.ok(parts.get(1)!.equals(big.subarray(0, 5 * MB)))
    assert.ok(parts.get(2)!.equals(big.subarray(5 * MB, 5 * MB + 1)))
  })

  test('the concurrency is limited', async () => {
    await server.client().upload({ ...input, Body: big }, { queueSize: 2 })
    assert.equal(maxActive, 2)
    await assert.rejects(server.client().upload({ ...input, Body: big }, { queueSize: 0 }), TypeError)
    await assert.rejects(server.client().upload({ ...input, Body: big }, { partSize: 1000 }), TypeError)
  })

  test('tags', async () => {
    await server.client().upload({ ...input, Body: 'a' }, { tags: [{ Key: 'k', Value: 'v' }] })
    assert.ok(server.last().query.some((q) => q.startsWith('tagging')))
    assert.match(server.last().body.toString(), /<Tag><Key>k<\/Key><Value>v<\/Value><\/Tag>/)
  })

  test('failures abort the upload', async () => {
    onPart = (n) => n === 2 ? 403 : undefined
    const source = sources.stream()
    await assert.rejects(server.client().upload({ ...input, Body: source }), (err: any) => err.$metadata.httpStatusCode === 403)
    assert.ok(aborted())
    assert.ok(server.last().query.includes('uploadId=id%261'))
    if (!source.closed) await once(source, 'close')
  })

  test('unless asked not to', async () => {
    onPart = () => 403
    await assert.rejects(server.client().upload({ ...input, Body: big }, { leavePartsOnError: true }))
    assert.ok(!aborted())
  })

  test('a part is retried with the same content', async () => {
    let failures = 0
    onPart = (n) => n === 1 && failures++ === 0 ? 500 : undefined
    await server.client({ maxAttempts: 3 }).upload({ ...input, Body: sources.stream() })
    assert.ok(Buffer.concat([1, 2, 3, 4].map((n) => parts.get(n)!)).equals(big))
  })

  test('errors of the source', async () => {
    const failing = Readable.from((async function * () { yield big; throw new Error('kaboom') })())
    await assert.rejects(server.client().upload({ ...input, Body: failing }), /kaboom/)
    assert.ok(aborted())
  })

  test('can be aborted, even if the source is stuck', async () => {
    const source = new PassThrough({ highWaterMark: 100 * MB })
    source.write(big)
    const controller = new AbortController()
    const promise = server.client().upload({ ...input, Body: source }, { signal: controller.signal })
    await sleep(100)
    controller.abort()
    await assert.rejects(promise, { name: 'AbortError' })
    assert.ok(aborted())
    if (!source.closed) await once(source, 'close')
    await assert.rejects(server.client().upload({ ...input, Body: 'a' }, { signal: AbortSignal.abort() }), { name: 'AbortError' })
  })
})

describe('pagination', () => {
  test('follows the tokens', async () => {
    server.handler = (req, res) => {
      const token = req.query.find((q) => q.startsWith('continuation-token='))?.slice(19)
      const page = token === undefined ? 1 : Number(token)
      res.end(`<ListBucketResult><IsTruncated>${page < 3}</IsTruncated>${page < 3 ? `<NextContinuationToken>${page + 1}</NextContinuationToken>` : ''}<Contents><Key>${page}</Key></Contents></ListBucketResult>`)
    }
    const params = { Bucket: 'bucket' }
    const keys: any[] = []
    for await (const page of server.client().paginateListObjectsV2(params, { pageSize: 10 })) keys.push(page.Contents![0].Key)
    assert.deepEqual(keys, ['1', '2', '3'])
    assert.ok(server.requests.every((r) => r.query.includes('max-keys=10')))
    assert.deepEqual(params, { Bucket: 'bucket' })
    const rest = await Array.fromAsync(server.client().paginateListObjectsV2(params, { startingToken: '3' }))
    assert.equal(rest.length, 1)
  })
})

describe('waiters', () => {
  const statuses = (...list: number[]): void => {
    server.handler = (_, res) => { res.writeHead(list.length > 1 ? list.shift()! : list[0]).end() }
  }
  const options = { maxWaitTime: 5, minDelay: 0.01, maxDelay: 0.02 }

  test('exists', async () => {
    statuses(404, 403, 200)
    const result = await server.client().waitUntilObjectExists(input, options)
    assert.equal(result.$metadata.httpStatusCode, 200)
    statuses(404, 200)
    await server.client().waitUntilBucketExists(input, options)
  })

  test('not exists', async () => {
    statuses(200, 200, 404)
    await server.client().waitUntilObjectNotExists(input, options)
    assert.equal(server.requests.length, 3)
    statuses(200, 404)
    await server.client().waitUntilBucketNotExists(input, options)
  })

  test('timeout, abort and invalid input', async () => {
    statuses(404)
    await assert.rejects(server.client().waitUntilObjectExists(input, { ...options, maxWaitTime: 0.1 }), { name: 'TimeoutError' })
    await assert.rejects(server.client().waitUntilObjectExists(input, { maxWaitTime: 10, signal: AbortSignal.timeout(50) }), (err: any) => /Abort|Timeout/.test(err.name))
    await assert.rejects(server.client().waitUntilObjectExists({ Bucket: 'a' } as any, options), TypeError)
    await assert.rejects(server.client().waitUntilObjectExists(input, {} as any), TypeError)
  })
})
