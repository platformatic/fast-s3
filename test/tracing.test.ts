import { after, before, beforeEach, describe, test } from 'node:test'
import type { TestContext } from 'node:test'
import assert from 'node:assert/strict'
import { AsyncLocalStorage } from 'node:async_hooks'
import { subscribe, tracingChannel, unsubscribe } from 'node:diagnostics_channel'
import type { TracingChannel } from 'node:diagnostics_channel'
import { CaptureServer, credentials } from './helpers/capture.ts'
import { NoSuchKey, operationChannel, uploadChannel } from '../src/index.ts'
import type { OperationEvent, UploadEvent } from '../src/index.ts'

const server = new CaptureServer()
before(() => server.start())
after(() => server.stop())
beforeEach(() => { server.requests = [] })

const input = { Bucket: 'bucket', Key: 'key' }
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

/** Records the events of a tracing channel until the end of the test. */
function record<T extends object> (t: TestContext, channel: TracingChannel<T>): Array<[string, T]> {
  const events: Array<[string, T]> = []
  const handlers = {
    start: (context: T) => { events.push(['start', context]) },
    end: (context: T) => { events.push(['end', context]) },
    asyncStart: (context: T) => { events.push(['asyncStart', context]) },
    asyncEnd: (context: T) => { events.push(['asyncEnd', context]) },
    error: (context: T) => { events.push(['error', context]) }
  }
  channel.subscribe(handlers)
  t.after(() => channel.unsubscribe(handlers))
  return events
}

/** Makes the context of the start event available to everything that runs within it. */
function bind<T extends object> (t: TestContext, channel: TracingChannel<T>): AsyncLocalStorage<T> {
  const storage = new AsyncLocalStorage<T>()
  channel.start.bindStore(storage)
  t.after(() => channel.start.unbindStore(storage))
  return storage
}

describe('operations', () => {
  test('are traced once, with their result', async (t) => {
    // Instrumentations can find the channel by name, without importing the client
    const events = record(t, tracingChannel<OperationEvent>('plt:fast-s3:operation'))
    respond([200, '', { etag: '"a"' }])
    const s3 = server.client()
    const options = { headersTimeout: 1000 }
    const res = await s3.headObject(input, options)

    assert.deepEqual(events.map(([name]) => name), ['start', 'end', 'asyncStart', 'asyncEnd'])
    const context = events[0][1]
    assert.ok(events.every(([, c]) => c === context))
    assert.equal(context.client, s3)
    assert.equal(context.operation, 'HeadObject')
    assert.equal(context.input, input)
    assert.equal(context.options, options)
    assert.equal(context.result, res)
    assert.equal(context.result.$metadata.httpStatusCode, 200)
    assert.equal(context.error, undefined)
  })

  test('fail after the last attempt', async (t) => {
    const events = record(t, operationChannel)
    respond([503, xmlError('ServiceUnavailable')], [503, xmlError('ServiceUnavailable')], [404, xmlError('NoSuchKey')])
    await assert.rejects(server.client({ maxAttempts: 3 }).getObject(input), NoSuchKey)

    assert.equal(server.requests.length, 3)
    assert.deepEqual(events.map(([name]) => name), ['start', 'end', 'error', 'asyncStart', 'asyncEnd'])
    const context = events[0][1]
    assert.equal(context.operation, 'GetObject')
    assert.ok(context.error instanceof NoSuchKey)
    assert.equal(context.error.$metadata.attempts, 3)
    assert.equal(context.result, undefined)
  })

  test('fail before sending anything', async (t) => {
    const events = record(t, operationChannel)
    await assert.rejects(server.client().getObject({ Bucket: 'bucket' } as any), TypeError)
    assert.deepEqual(events.map(([name]) => name), ['start', 'end', 'error', 'asyncStart', 'asyncEnd'])
    assert.ok(events[0][1].error instanceof TypeError)
    assert.equal(server.requests.length, 0)
  })

  test('settle after the end, in their context, also right away', async (t) => {
    const events = record(t, operationChannel)
    const storage = bind(t, operationChannel)
    const inContext: boolean[] = []
    const onAsyncEnd = (context: unknown): void => { inContext.push(storage.getStore() === context) }
    operationChannel.asyncEnd.subscribe(onAsyncEnd)
    t.after(() => operationChannel.asyncEnd.unsubscribe(onAsyncEnd))
    const answers = server.client({ dispatcher: { request: (_: unknown, callback: Function) => callback(null, { statusCode: 200, headers: {}, body: null }) } as any })
    const throws = server.client({ dispatcher: { request: () => { throw new Error('boom') } } as any })

    await answers.headObject(input)
    await assert.rejects(throws.headObject(input), { message: 'boom' })
    await assert.rejects(answers.getObject({ Bucket: 'bucket' } as any), TypeError)
    const failure = ['start', 'end', 'error', 'asyncStart', 'asyncEnd']
    assert.deepEqual(events.map(([name]) => name), ['start', 'end', 'asyncStart', 'asyncEnd', ...failure, ...failure])
    assert.deepEqual(inContext, [true, true, true])
  })

  for (const [name, options] of Object.entries({ 'static credentials': {}, 'a credentials provider': { credentials: async () => credentials } })) {
    test(`send all their attempts in their context, with ${name}`, async (t) => {
      const events = record(t, operationChannel)
      const storage = bind(t, operationChannel)
      const seen: unknown[] = []
      const onRequest = (): void => { seen.push(storage.getStore()) }
      subscribe('undici:request:create', onRequest)
      t.after(() => unsubscribe('undici:request:create', onRequest))
      respond([500, xmlError('InternalError')], [200])

      await server.client({ maxAttempts: 2, ...options }).headObject(input)
      assert.equal(seen.length, 2)
      assert.ok(seen.every((store) => store === events[0][1]))
    })
  }
})

describe('upload', () => {
  const MB = 1024 * 1024
  const body = Buffer.alloc(11 * MB, 'x')
  let failPart = 0

  beforeEach(() => {
    failPart = 0
    server.handler = (req, res) => {
      const part = Number(req.query.find((q) => q.startsWith('partNumber='))?.slice(11))
      if (part === failPart) res.writeHead(403).end(xmlError('AccessDenied'))
      else if (part) res.writeHead(200, { etag: `"${part}"` }).end()
      else if (req.query.some((q) => q.startsWith('uploads'))) res.end('<InitiateMultipartUploadResult><UploadId>id</UploadId></InitiateMultipartUploadResult>')
      else if (req.method === 'POST') res.end('<CompleteMultipartUploadResult><ETag>"all"</ETag></CompleteMultipartUploadResult>')
      else res.writeHead(204).end()
    }
  })

  /** Records the operations, with the upload they belong to. */
  function operations (t: TestContext): Array<[string, UploadEvent | undefined]> {
    const storage = bind(t, uploadChannel)
    const seen: Array<[string, UploadEvent | undefined]> = []
    const start = (context: OperationEvent): void => { seen.push([context.operation, storage.getStore()]) }
    operationChannel.start.subscribe(start as (message: unknown) => void)
    t.after(() => operationChannel.start.unsubscribe(start as (message: unknown) => void))
    return seen
  }

  test('contains the operations it sends', async (t) => {
    const events = record(t, uploadChannel)
    const seen = operations(t)
    const s3 = server.client()
    const options = { partSize: 5 * MB }
    const res = await s3.upload({ ...input, Body: body }, options)

    assert.deepEqual(events.map(([name]) => name), ['start', 'end', 'asyncStart', 'asyncEnd'])
    const context = events[0][1]
    assert.equal(context.client, s3)
    assert.equal(context.input.Body, body)
    assert.equal(context.options, options)
    assert.equal(context.result, res)
    assert.equal(res.ETag, '"all"')
    assert.deepEqual(seen.map(([operation]) => operation), ['CreateMultipartUpload', 'UploadPart', 'UploadPart', 'UploadPart', 'CompleteMultipartUpload'])
    assert.ok(seen.every(([, upload]) => upload === context))
  })

  test('contains the abort when a part fails', async (t) => {
    const events = record(t, uploadChannel)
    const seen = operations(t)
    failPart = 2
    await assert.rejects(server.client().upload({ ...input, Body: body }, { partSize: 5 * MB, queueSize: 1 }), { name: 'AccessDenied' })

    assert.deepEqual(events.map(([name]) => name), ['start', 'end', 'error', 'asyncStart', 'asyncEnd'])
    const context = events[0][1]
    assert.equal((context.error as Error).name, 'AccessDenied')
    assert.deepEqual(seen.map(([operation]) => operation), ['CreateMultipartUpload', 'UploadPart', 'UploadPart', 'AbortMultipartUpload'])
    assert.ok(seen.every(([, upload]) => upload === context))
  })
})
