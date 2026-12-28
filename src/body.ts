import fs, { fstatSync, ReadStream, statSync } from 'node:fs'
import { once } from 'node:events'
import { finished, Readable } from 'node:stream'
import type { ChecksumAlgorithmInfo } from './checksums.ts'
import { acquire, release } from './pool.ts'
import { toBuffer } from './serde.ts'
import type { ChunkSigner } from './signer.ts'

const noop = (): void => {}

/** A request body, either completely in memory or streamed. */
export interface PreparedBody {
  data: Buffer | null
  stream: AsyncIterable<Uint8Array | string> | Blob | null
  length: number | undefined
  /** Whether the body can be sent again in case of errors. */
  replayable: boolean
}

export function prepareBody (body: unknown, contentLength?: number): PreparedBody {
  if (typeof body === 'string' || ArrayBuffer.isView(body) || body instanceof ArrayBuffer || body instanceof SharedArrayBuffer) {
    const data = toBuffer(body)
    return { data, stream: null, length: data.length, replayable: true }
  }
  if (body instanceof Blob) {
    return { data: null, stream: body, length: body.size, replayable: true }
  }
  if (typeof (body as any)?.[Symbol.asyncIterator] === 'function') {
    // It can fail before it is read, for example while waiting for a connection.
    // The error is not lost, as it is reported when the iteration starts.
    if (typeof (body as any).on === 'function') (body as Readable).on('error', noop)
    return { data: null, stream: body as AsyncIterable<Uint8Array>, length: contentLength ?? streamLength(body), replayable: false }
  }
  throw new TypeError('The body must be a string, a Buffer, a TypedArray, an ArrayBuffer, a Blob, a stream or an async iterable')
}

function streamLength (stream: unknown): number | undefined {
  if (!(stream instanceof ReadStream)) return undefined
  const { fd, path, start, end } = stream as ReadStream & { fd: number | null, start?: number, end?: number }
  try {
    const stats = typeof fd === 'number' ? fstatSync(fd) : statSync(path)
    if (!stats.isFile()) return undefined
    const last = Math.min(end ?? Infinity, stats.size - 1)
    return Math.max(0, last - (start ?? 0) + 1)
  } catch {
    // Opening the file is going to fail too, with a better error
    return undefined
  }
}

/** The content of a body. The length, if known, is only used to choose how to read it. */
export function toBuffers (source: AsyncIterable<Uint8Array | string> | Blob, length?: number): AsyncGenerator<Buffer, void, undefined> {
  // The streams which already have a listener for 'readable' do not emit 'data'
  if (source instanceof Readable && source.listenerCount('readable') === 0) return readStream(source, length)
  return readIterable(source instanceof Blob ? source.stream() as unknown as AsyncIterable<Uint8Array> : source)
}

async function * readIterable (source: AsyncIterable<Uint8Array | string>): AsyncGenerator<Buffer, void, undefined> {
  for await (const chunk of source) yield toBuffer(chunk)
}

/**
 * Reads a stream with its events. The async iterator of the streams joins all the buffered data
 * with a copy, which here would be copied again.
 */
async function * readStream (stream: Readable, length = Infinity): AsyncGenerator<Buffer, void, undefined> {
  let queue: Array<Uint8Array | string> = []
  let queued = 0
  let done = false
  let error: Error | null | undefined
  let wake = noop
  const onData = (chunk: Uint8Array | string): void => {
    queue.push(chunk)
    queued += chunk.length
    if (queued >= CHUNK) stream.pause()
    wake()
  }
  const cleanup = finished(stream, { writable: false }, (err) => {
    error = err
    done = true
    wake()
  })
  stream.on('data', onData)
  // By default the files are read 64 KB at a time. Asking for more increases the size of all the reads:
  // it returns nothing, and if there is something already it is emitted too.
  if (stream instanceof ReadStream && Math.min(length, CHUNK) > stream.readableHighWaterMark) stream.read(CHUNK)
  try {
    for (;;) {
      if (queue.length > 0) {
        const chunks = queue
        queue = []
        queued = 0
        for (const chunk of chunks) yield toBuffer(chunk)
      } else if (done) {
        if (error != null) throw error
        return
      } else {
        const ready = new Promise<void>((resolve) => { wake = resolve })
        stream.resume()
        await ready
      }
    }
  } finally {
    cleanup()
    stream.off('data', onData)
    if (!done) stream.destroy()
  }
}

// S3 requires chunks of at least 8 KB. A fixed size makes the length of the encoded body predictable.
// Each chunk is a single write on the socket: with TLS a few large writes are much faster than many small ones,
// even if the content has to be copied. More than this is only slightly faster, and uses more memory.
const CHUNK = 256 * 1024
const CHUNK_SIGNATURE = ';chunk-signature='
const TRAILER_SIGNATURE = 'x-amz-trailer-signature:'
const SIGNATURE_LENGTH = 64

/**
 * Length of the output of {@link awsChunked}, or undefined if it is not known in advance.
 * Without a checksum there is no trailer.
 */
export function awsChunkedLength (length: number | undefined, checksum: ChecksumAlgorithmInfo | undefined, signed: boolean, chunkSize = CHUNK): number | undefined {
  if (length === undefined || checksum?.length === 0) return undefined
  const signature = signed ? CHUNK_SIGNATURE.length + SIGNATURE_LENGTH : 0
  const chunkLength = (size: number): number => size.toString(16).length + signature + 2 + size + 2
  const rest = length % chunkSize
  let total = Math.floor(length / chunkSize) * chunkLength(chunkSize) + (rest > 0 ? chunkLength(rest) : 0) + chunkLength(0)
  if (checksum !== undefined) {
    total += checksum.header.length + 1 + checksum.length + 2
    if (signed) total += TRAILER_SIGNATURE.length + SIGNATURE_LENGTH + 2
  }
  return total
}

type FileStream = ReadStream & { fd: number | null, start?: number, end?: number }

/**
 * A stream of a file which nobody has read yet, so that the file can be read without it.
 * The streams with their own way to read, like the ones of a FileHandle, are read as any other stream.
 */
function isUnreadFile (source: unknown): source is FileStream {
  if (!(source instanceof ReadStream) || source.destroyed || source.readableDidRead || source.readableLength > 0 ||
    source.readableEncoding !== null || source.listenerCount('data') > 0 || source.listenerCount('readable') > 0) return false
  const kFs = Object.getOwnPropertySymbols(source).find((symbol) => symbol.description === 'kFs')
  return kFs !== undefined && (source as any)[kFs] === fs
}

function readInto (stream: FileStream, buffer: Buffer, offset: number, length: number, position: number | null): Promise<number> {
  return new Promise((resolve, reject) => {
    fs.read(stream.fd as number, buffer, offset, length, position, (err, n) => {
      // Once it is destroyed its descriptor is closed, and what was read could be of another file
      if (stream.destroyed) reject(stream.errored ?? new Error('The stream was destroyed while it was read'))
      else if (err != null) reject(err)
      else resolve(n)
    })
  })
}

/**
 * Chunks of a body which can be taken from the pool. They are referenced until the response, so a
 * larger body allocates the others, which are freed as soon as they are sent.
 */
export const MAX_POOLED_FRAMES = 32

/** The buffers that a body took from the pool. */
export interface Frames {
  buffers: Buffer[]
  /** Whether the whole body was produced. */
  complete: boolean
}

export interface AwsChunkedOptions {
  /** Length of the content if known, to not allocate more memory than needed. */
  length?: number | undefined
  /** Signs each chunk. */
  signer?: ChunkSigner | undefined
  /** Use the same buffer for all the chunks. Each one must have been sent before asking for the next. */
  reuse?: boolean | undefined
  /** Takes the buffers of the chunks from the pool, when they are not reused. Who sends the body gives them back. */
  frames?: Frames | undefined
  chunkSize?: number | undefined
}

/**
 * Encodes a stream with `aws-chunked`, which allows to send the checksum at the end and to sign
 * the content while it is sent.
 * The content is copied in chunks of a fixed size, to reduce both the overhead and the number of writes.
 */
export async function * awsChunked (source: AsyncIterable<Uint8Array | string> | Blob, checksum: ChecksumAlgorithmInfo | undefined, options: AwsChunkedOptions = {}): AsyncGenerator<Buffer, void, undefined> {
  const { length, signer, reuse = false, frames, chunkSize = CHUNK } = options
  const header = (data: Buffer): string =>
    data.length.toString(16) + (signer === undefined ? '' : CHUNK_SIGNATURE + signer.chunk(data)) + '\r\n'
  const start = chunkSize.toString(16).length + (signer === undefined ? 0 : CHUNK_SIGNATURE.length + SIGNATURE_LENGTH) + 2
  const frameSize = start + chunkSize + 2
  const hasher = checksum?.create()
  let frame: Buffer | undefined
  let pooled: Buffer | undefined
  let used = 0
  let remaining = length ?? Infinity
  /** The chunk to fill, which has room for some content. */
  const current = (): Buffer => {
    if (frame === undefined) {
      // If there is more content than expected the length does not match anyway, but it must not be lost
      const size = start + (remaining > 0 ? Math.min(remaining, chunkSize) : chunkSize) + 2
      if (frames !== undefined && !reuse && size === frameSize && frames.buffers.length < MAX_POOLED_FRAMES) {
        frame = acquire(size)
        frames.buffers.push(frame)
      } else if (reuse && size === frameSize) {
        frame = pooled = acquire(size)
      } else {
        frame = Buffer.allocUnsafeSlow(size)
      }
    } else if (start + used + 2 === frame.length) {
      frame = Buffer.concat([frame], frameSize)
    }
    return frame
  }
  /** Completes a full chunk. */
  const complete = (full: Buffer): Buffer => {
    full.write(header(full.subarray(start, start + chunkSize)), 0, 'latin1')
    full.write('\r\n', start + chunkSize, 'latin1')
    remaining -= chunkSize
    if (!reuse) frame = undefined
    used = 0
    return full
  }
  if (isUnreadFile(source)) {
    // The file is read directly in the chunks, without the buffers and the copy of the stream
    let ended = false
    try {
      if (source.pending) await once(source, 'open')
      let position = source.start ?? null
      let left = (source.end ?? Infinity) - (source.start ?? 0) + 1
      while (left > 0) {
        if (source.destroyed) throw source.errored ?? new Error('The stream was destroyed while it was read')
        const target = current()
        const offset = start + used
        const n = await readInto(source, target, offset, Math.min(target.length - offset - 2, left), position)
        if (n === 0) break
        hasher?.update(target.subarray(offset, offset + n))
        used += n
        left -= n
        if (position !== null) position += n
        if (used === chunkSize) yield complete(target)
      }
      // The stream ends as if it was read, which also closes the file
      ended = true
      source.push(null)
      source.resume()
    } finally {
      if (!ended) source.destroy()
    }
  } else {
    for await (const buffer of toBuffers(source, length)) {
      hasher?.update(buffer)
      let offset = 0
      while (offset < buffer.length) {
        const target = current()
        const n = Math.min(target.length - start - used - 2, buffer.length - offset)
        buffer.copy(target, start + used, offset, offset + n)
        offset += n
        used += n
        if (used === chunkSize) yield complete(target)
      }
    }
  }

  const last: Buffer[] = []
  if (frame !== undefined && used > 0) {
    const data = frame.subarray(start, start + used)
    last.push(Buffer.from(header(data)), data, Buffer.from('\r\n'))
  }
  let end = header(Buffer.alloc(0))
  if (checksum !== undefined) {
    const value = hasher!.digest()
    end += `${checksum.header}:${value}\r\n`
    if (signer !== undefined) end += `${TRAILER_SIGNATURE}${signer.trailer(checksum.header, value)}\r\n`
  }
  last.push(Buffer.from(end + '\r\n'))
  yield Buffer.concat(last)
  // Released only on completion, as an interrupted iteration may still have a write in flight
  if (pooled !== undefined) release(pooled)
  if (frames !== undefined) frames.complete = true
}
