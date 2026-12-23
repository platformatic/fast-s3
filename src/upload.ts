import { Readable } from 'node:stream'
import type { BaseClient } from './base-client.ts'
import { prepareBody, toBuffers } from './body.ts'
import { acquire, capacity, release } from './pool.ts'
import {
  AbortMultipartUpload, CompleteMultipartUpload, CreateMultipartUpload, PutObject, PutObjectTagging, UploadPart
} from './generated/operations.ts'
import type {
  CompletedPart, CompleteMultipartUploadOutput, CompleteMultipartUploadRequest, CreateMultipartUploadRequest,
  PutObjectOutput, PutObjectRequest, Tag, UploadPartRequest
} from './generated/types.ts'
import { encodePath } from './serde.ts'
import type { RequestOptions } from './types.ts'

export type UploadInput = PutObjectRequest & Partial<CreateMultipartUploadRequest & UploadPartRequest & CompleteMultipartUploadRequest>

export type UploadOutput = PutObjectOutput & CompleteMultipartUploadOutput & { Bucket: string, Key: string, Location: string }

export interface UploadProgress {
  Bucket: string
  Key: string
  /** Bytes uploaded so far. */
  loaded: number
  /** Total number of bytes, if known. */
  total: number | undefined
  /** Number of the part that was just completed. */
  part: number
}

export interface UploadOptions extends RequestOptions {
  /** Number of parts to upload in parallel. At most `queueSize * partSize` bytes are kept in memory. Default: 4. */
  queueSize?: number | undefined
  /** Size of the parts in bytes, at least 5 MB. Default: 5 MB, or more if needed to stay within 10,000 parts. */
  partSize?: number | undefined
  /** Do not abort the multipart upload in case of errors. */
  leavePartsOnError?: boolean | undefined
  /** Tags to apply to the object. */
  tags?: Tag[] | undefined
  onProgress?: ((progress: UploadProgress) => void) | undefined
}

export const MIN_PART_SIZE = 5 * 1024 * 1024
const MAX_PARTS = 10_000

interface Part {
  data: Buffer
  last: boolean
  /** Gives the memory back, once the part has been uploaded. It must not be called if the upload failed. */
  release: () => void
}

function * splitBuffer (data: Buffer, partSize: number): Generator<Part> {
  const release = (): void => {}
  for (let i = 0; i === 0 || i < data.length; i += partSize) {
    yield { data: data.subarray(i, i + partSize), last: i + partSize >= data.length, release }
  }
}

/**
 * Splits a stream in parts. The content is copied in buffers of the size of a part, which are given back
 * once the part has been uploaded.
 * Nothing is allocated until the stream is known to be longer than a part: what was read is only kept,
 * so that a small object does not pay for a buffer which is thousands of times its size.
 */
async function * splitStream (source: AsyncIterable<Buffer>, partSize: number): AsyncGenerator<Part> {
  let pending: Buffer[] | undefined = []
  let current: Buffer | undefined
  let used = 0
  // A full buffer is emitted only when there is more data, to know which one is the last
  for await (const chunk of source) {
    if (pending !== undefined) {
      if (used + chunk.length <= partSize) {
        if (chunk.length > 0) pending.push(chunk)
        used += chunk.length
        continue
      }
      current = join(pending, partSize)
      pending = undefined
    }
    let offset = 0
    while (offset < chunk.length) {
      if (current !== undefined && used === partSize) {
        yield pooled(current, partSize, false)
        current = undefined
      }
      if (current === undefined) {
        current = acquire(partSize)
        used = 0
      }
      const n = chunk.copy(current, used, offset, offset + partSize - used)
      used += n
      offset += n
    }
  }
  if (pending === undefined) {
    yield pooled(current!, used, true)
  } else if (pending.length <= 1) {
    // A single chunk is sent as it is
    yield { data: pending[0] ?? Buffer.alloc(0), last: true, release: () => {} }
  } else {
    yield pooled(join(pending, capacity(used, partSize)), used, true)
  }
}

function join (chunks: Buffer[], size: number): Buffer {
  const buffer = acquire(size)
  let copied = 0
  for (const chunk of chunks) copied += chunk.copy(buffer, copied)
  return buffer
}

function pooled (buffer: Buffer, used: number, last: boolean): Part {
  return { data: used === buffer.length ? buffer : buffer.subarray(0, used), last, release: () => { release(buffer) } }
}

const CHECKSUMS = [
  'ChecksumCRC32', 'ChecksumCRC32C', 'ChecksumCRC64NVME', 'ChecksumSHA1', 'ChecksumSHA256',
  'ChecksumSHA512', 'ChecksumMD5', 'ChecksumXXHASH64', 'ChecksumXXHASH3', 'ChecksumXXHASH128'
] as const

export async function upload (client: BaseClient, input: UploadInput, options: UploadOptions = {}): Promise<UploadOutput> {
  const { queueSize = 4, leavePartsOnError = false, tags, onProgress, signal, headersTimeout, bodyTimeout } = options
  const { Bucket, Key } = input
  const { Body, ContentLength, ...params } = input as UploadInput & Record<string, any>
  if (!Number.isInteger(queueSize) || queueSize < 1) throw new TypeError('queueSize must be a positive integer')
  signal?.throwIfAborted()

  const body = prepareBody(Body ?? '', ContentLength)
  const total = body.length
  const partSize = options.partSize ?? Math.max(MIN_PART_SIZE, Math.ceil((total ?? 0) / MAX_PARTS))
  if (!Number.isInteger(partSize) || partSize < MIN_PART_SIZE) throw new TypeError(`partSize must be at least ${MIN_PART_SIZE} bytes`)

  // Stops everything as soon as one of the parts fails
  const failure = new AbortController()
  const requestOptions: RequestOptions = {
    signal: signal === undefined ? failure.signal : AbortSignal.any([signal, failure.signal]),
    headersTimeout,
    bodyTimeout
  }
  const parts: AsyncIterator<Part> | Iterator<Part> = body.data !== null
    ? splitBuffer(body.data, partSize)
    : splitStream(toBuffers(body.stream!, total), partSize)

  const finish = async (result: any, location: string): Promise<UploadOutput> => {
    if (tags !== undefined && tags.length > 0) {
      await client.send(PutObjectTagging, { Bucket, Key, ExpectedBucketOwner: params.ExpectedBucketOwner, RequestPayer: params.RequestPayer, Tagging: { TagSet: tags } }, { signal, headersTimeout, bodyTimeout })
    }
    return { ...result, Bucket, Key, Location: location }
  }

  const abortReading = (): void => {
    void Promise.resolve((parts as AsyncIterator<Part>).return?.(undefined)).catch(() => {})
    // A generator which is waiting for data cannot be stopped from the outside
    if (Body instanceof Readable) Body.destroy()
  }

  let first: Part
  // A source which is stuck must not prevent the upload from being aborted
  const next = (): Promise<IteratorResult<Part>> => withSignal(Promise.resolve(parts.next()), requestOptions.signal!)
  try {
    first = (await next()).value
  } catch (err) {
    abortReading()
    throw err
  }
  if (first.last) {
    // The checksum of the whole object can be used only here
    const result = await client.send(PutObject, { ...params as UploadInput, Body: first.data }, requestOptions)
    first.release()
    onProgress?.({ Bucket, Key, loaded: first.data.length, total: first.data.length, part: 1 })
    const endpoint = client.endpoint(PutObject, input)
    return await finish(result, `${endpoint.origin}${endpoint.basePath}/${encodePath(Key)}`)
  }

  const algorithm = params.ChecksumAlgorithm ?? (client.config.requestChecksumCalculation === 'WHEN_SUPPORTED' ? 'CRC32' : undefined)
  const wholeObject = CHECKSUMS.filter((name) => params[name] != null)
  // Each part is validated with its own checksum, the one of the object is verified at the end
  const partParams: Record<string, any> = { ...params }
  for (const name of wholeObject) delete partParams[name]
  delete partParams.ContentMD5

  let uploadId: string | undefined = params.UploadId
  const completed: CompletedPart[] = []
  try {
    if (uploadId === undefined) {
      const created = await client.send(CreateMultipartUpload, { ...params as UploadInput, ChecksumAlgorithm: algorithm }, requestOptions)
      uploadId = created.UploadId
      if (uploadId === undefined) throw new Error('Missing UploadId in the CreateMultipartUpload response')
    }

    let number = 0
    let loaded = 0
    let queued: Part | undefined = first
    let reading: Promise<unknown> = Promise.resolve()
    let done = false
    const read = async (): Promise<{ part: Part, partNumber: number } | undefined> => {
      if (done) return undefined
      const part = queued ?? (await next()).value as Part
      queued = undefined
      done = part.last
      if (++number > MAX_PARTS) throw new RangeError(`The upload requires more than ${MAX_PARTS} parts, increase partSize`)
      return { part, partNumber: number }
    }

    const worker = async (): Promise<void> => {
      for (;;) {
        // Only one worker can read at a time
        const turn = reading.then(read)
        reading = turn.catch(() => {})
        const item = await turn
        if (item === undefined) return
        const { part, partNumber } = item
        const size = part.data.length
        const result = await client.send(UploadPart, { ...partParams as UploadInput, UploadId: uploadId!, PartNumber: partNumber, Body: part.data }, requestOptions)
        part.release()
        if (result.ETag === undefined) throw new Error(`Missing ETag for the part ${partNumber}`)
        const entry: CompletedPart = { PartNumber: partNumber, ETag: result.ETag }
        for (const name of CHECKSUMS) {
          if (result[name] !== undefined) entry[name] = result[name]
        }
        completed.push(entry)
        loaded += size
        onProgress?.({ Bucket, Key, loaded, total, part: partNumber })
      }
    }

    const workers = Array.from({ length: queueSize }, () => worker().catch((err) => {
      failure.abort(err)
      throw err
    }))
    const results = await Promise.allSettled(workers)
    if (results.some((r) => r.status === 'rejected')) {
      signal?.throwIfAborted()
      throw failure.signal.reason
    }
    if (total !== undefined && loaded !== total) {
      throw new Error(`Expected ${total} bytes but the body contained ${loaded}`)
    }

    completed.sort((a, b) => a.PartNumber! - b.PartNumber!)
    const result = await client.send(CompleteMultipartUpload, {
      ...params as UploadInput,
      UploadId: uploadId,
      MultipartUpload: { Parts: completed }
    }, requestOptions)
    return await finish(result, result.Location?.replace(/%2F/g, '/') ?? `${client.endpoint(PutObject, input).origin}${client.endpoint(PutObject, input).basePath}/${encodePath(Key)}`)
  } catch (err: any) {
    abortReading()
    if (uploadId !== undefined && !leavePartsOnError) {
      try {
        await client.send(AbortMultipartUpload, { Bucket, Key, UploadId: uploadId, ExpectedBucketOwner: params.ExpectedBucketOwner, RequestPayer: params.RequestPayer })
      } catch (abortError) {
        if (err instanceof Error && err.cause === undefined) err.cause = abortError
      }
    }
    throw err
  }
}

function withSignal<T> (promise: Promise<T>, signal: AbortSignal): Promise<T> {
  return new Promise((resolve, reject) => {
    const onAbort = (): void => { reject(signal.reason) }
    if (signal.aborted) {
      promise.catch(() => {})
      onAbort()
      return
    }
    signal.addEventListener('abort', onAbort, { once: true })
    promise.then(resolve, reject).finally(() => { signal.removeEventListener('abort', onAbort) })
  })
}
