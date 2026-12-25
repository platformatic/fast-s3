import { setTimeout as sleep } from 'node:timers/promises'
import { hash } from 'node:crypto'
import { Readable } from 'node:stream'
import { Agent } from 'undici'
import type { Dispatcher } from 'undici'
import { awsChunked, awsChunkedLength, prepareBody, toBuffers } from './body.ts'
import type { Frames, PreparedBody } from './body.ts'
import { ChecksumRegistry } from './checksums.ts'
import type { ChecksumAlgorithmInfo, Hasher } from './checksums.ts'
import type { S3Client } from './client.ts'
import { resolveConfig } from './config.ts'
import type { ResolvedConfig } from './config.ts'
import { CredentialsCache, defaultProvider } from './credentials.ts'
import { operationChannel, publishSettled } from './diagnostic.ts'
import type { OperationEvent } from './diagnostic.ts'
import { isValidHostLabel, parseArn } from './endpoint-functions.ts'
import { resolveEndpoint } from './endpoints.ts'
import { ChecksumMismatchError, S3ServiceError } from './errors.ts'
import { decodeEventStream } from './event-stream.ts'
import { errorClasses } from './generated/errors.ts'
import {
  BODY_BLOB, BODY_NONE, BODY_XML, CHECKSUM_NONE, CHECKSUM_REQUIRED,
  OUT_EVENTS, OUT_NONE, OUT_STREAM, OUT_STRING, OUT_XML,
  PATH_BUCKET, PATH_KEY, PATH_WRITE_GET_OBJECT_RESPONSE
} from './operation.ts'
import type { AnyOperation, Operation } from './operation.ts'
import { release } from './pool.ts'
import { classifyError, CLIENT_ERROR, CLOCK_SKEW_CODES, parseRetryAfter, RateLimiter, RetryPolicy, THROTTLING, TRANSIENT } from './retry.ts'
import { encodePath } from './serde.ts'
import {
  ChunkSigner, EMPTY_SHA256, Signer, SignerV4a, STREAMING_PAYLOAD, STREAMING_SIGNED_PAYLOAD,
  STREAMING_SIGNED_PAYLOAD_TRAILER, UNSIGNED_PAYLOAD
} from './signer.ts'
import type { Credentials, RequestOptions, ResponseBody, ResponseMetadata, S3ClientOptions } from './types.ts'
import { XmlReader } from './xml.ts'

const VERSION = '0.1.0'
const MAX_CACHED_ENDPOINTS = 1000
// The sessions of S3 Express only last for 5 minutes
const SESSION_WINDOW = 60 * 1000
const CLOCK_SKEW_THRESHOLD = 5 * 60 * 1000

const noop = (): void => {}

/** An endpoint with everything that can be precomputed for a bucket. */
export interface Endpoint {
  origin: string
  host: string
  /** Prefix of all the paths, without the trailing slash. */
  basePath: string
  secure: boolean
  /** Whether it needs the credentials of an S3 Express session. */
  session: boolean
  signer: Signer
}

function createSigner (scheme: { name: string, signingName: string, signingRegion: string }): Signer {
  return scheme.name === 'sigv4a'
    ? new SignerV4a(scheme.signingRegion, scheme.signingName)
    : new Signer(scheme.signingRegion, scheme.signingName)
}

export class BaseClient {
  /** @internal */
  readonly config: ResolvedConfig
  /** @internal */
  readonly options: S3ClientOptions
  /** @internal */
  readonly checksums: ChecksumRegistry
  /** @internal */
  readonly credentials: CredentialsCache | null
  /** @internal */
  readonly dispatcher: Dispatcher
  /** @internal */
  readonly retry: RetryPolicy
  /** @internal */
  readonly limiter: RateLimiter | null
  /** @internal */
  readonly userAgent: string
  /** @internal */
  readonly payloadSigning: 'auto' | 'always' | 'never'
  /** @internal */
  clockOffset: number
  /** @internal Set when running in AWS Lambda, to propagate the X-Ray traces. */
  readonly tracing: boolean
  /**
   * @internal Our dispatcher asks for the next chunk of a body only after the previous one has been
   * written, if it is larger than the buffer of the socket. The others could keep a reference to it.
   */
  readonly ownDispatcher: boolean
  #endpoints = new Map<string, Endpoint>()
  #regions = new Map<string, string>()
  #sessions = new Map<string, CredentialsCache>()

  constructor (options: S3ClientOptions = {}) {
    this.options = options
    this.config = resolveConfig(options)
    this.checksums = new ChecksumRegistry(options.checksumAlgorithms)
    this.credentials = options.credentials === false ? null : new CredentialsCache(options.credentials ?? defaultProvider(this.config.profile))
    this.retry = new RetryPolicy(this.config.maxAttempts)
    this.limiter = this.config.retryMode === 'adaptive' ? new RateLimiter() : null
    this.payloadSigning = options.payloadSigning ?? 'auto'
    this.clockOffset = options.systemClockOffset ?? 0
    this.tracing = process.env.AWS_LAMBDA_FUNCTION_NAME !== undefined
    this.userAgent = `fast-s3/${VERSION} node/${process.versions.node}` +
      (this.config.userAgentAppId ? ` app/${this.config.userAgentAppId}` : '') +
      (options.customUserAgent ? ` ${options.customUserAgent}` : '')
    this.ownDispatcher = options.dispatcher === undefined
    this.dispatcher = options.dispatcher ?? new Agent({
      connections: options.connections ?? 128,
      pipelining: 1,
      keepAliveTimeout: 20_000,
      connect: { timeout: options.connectTimeout ?? 10_000 },
      allowH2: false
    })
  }

  /** Executes an operation. Prefer the corresponding method. */
  send<I, O> (operation: Operation<I, O>, input: I, options?: RequestOptions): Promise<O> {
    if (operationChannel.hasSubscribers) return this.#trace(operation, input, options)
    return this.#execute(operation, input, options)
  }

  #trace<I, O> (operation: Operation<I, O>, input: I, options: RequestOptions | undefined): Promise<O> {
    const context: OperationEvent = { client: this as unknown as S3Client, operation: operation.name, input, options }
    return new Promise((resolve, reject) => {
      let ended = false
      const settled = (failed: boolean): void => {
        // An operation can settle before the end, such as when the input is invalid
        if (ended) publishSettled(operationChannel, context, failed)
        else queueMicrotask(() => { publishSettled(operationChannel, context, failed) })
      }
      const onError = (error: unknown): void => {
        context.error = error
        settled(true)
        reject(error)
      }
      const call = new Call(this, operation, input, options, (output: O) => {
        context.result = output
        settled(false)
        resolve(output)
      }, onError)
      operationChannel.start.runStores(context, startCall, undefined, call, onError)
      operationChannel.end.publish(context)
      ended = true
    })
  }

  #execute<I, O> (operation: Operation<I, O>, input: I, options: RequestOptions | undefined): Promise<O> {
    return new Promise((resolve, reject) => {
      new Call(this, operation, input, options, resolve, reject).start()
    })
  }

  /** Waits for the pending requests and closes all the connections. */
  async close (): Promise<void> {
    if (this.ownDispatcher) await this.dispatcher.close()
  }

  /** Closes all the connections immediately. */
  async destroy (): Promise<void> {
    if (this.ownDispatcher) await this.dispatcher.destroy()
  }

  async [Symbol.asyncDispose] (): Promise<void> {
    await this.close()
  }

  /** @internal */
  endpoint (operation: AnyOperation, input: any): Endpoint {
    const bucket: string | undefined = operation.path === PATH_BUCKET || operation.path === PATH_KEY ? input.Bucket : undefined
    const key = operation.endpoint + (bucket ?? '')
    const cached = this.#endpoints.get(key)
    if (cached !== undefined) return cached

    const { config, options } = this
    const region = (bucket !== undefined ? this.#regions.get(bucket) : undefined) ?? config.region
    if (region === undefined) throw new TypeError('The region is missing')
    if (bucket !== undefined && options.bucketEndpoint !== true && bucket.includes('/') && parseArn(bucket) === undefined) {
      throw Object.assign(new TypeError(`Invalid bucket name "${bucket}"`), { name: 'InvalidBucketName' })
    }
    const flags = operation.endpoint
    const rule = resolveEndpoint({
      Bucket: options.bucketEndpoint === true ? undefined : bucket,
      Region: region,
      Endpoint: options.bucketEndpoint === true && bucket !== undefined ? bucket : config.endpoint,
      UseFIPS: config.useFips,
      UseDualStack: config.useDualstack,
      ForcePathStyle: options.forcePathStyle ?? false,
      Accelerate: options.useAccelerateEndpoint ?? false,
      UseGlobalEndpoint: options.useGlobalEndpoint ?? false,
      DisableMultiRegionAccessPoints: config.disableMultiregionAccessPoints,
      UseArnRegion: config.useArnRegion,
      UseS3ExpressControlEndpoint: (flags & 1) !== 0 ? true : undefined,
      DisableAccessPoints: (flags & 2) !== 0 ? true : undefined,
      DisableS3ExpressSessionAuth: (flags & 4) !== 0 ? true : config.disableS3ExpressSessionAuth,
      UseObjectLambdaEndpoint: (flags & 8) !== 0 ? true : undefined
    })

    const url = new URL(rule.url)
    const regionSet = config.sigv4aSigningRegionSet?.join(',')
    const v4a = rule.authSchemes.find((s) => s.name === 'sigv4a')
    // SigV4 is an order of magnitude faster, so SigV4a is used only when there is no alternative or if explicitly configured
    const scheme = (regionSet !== undefined && v4a !== undefined ? v4a : rule.authSchemes.find((s) => s.name !== 'sigv4a')) ?? v4a ??
      { name: 'sigv4', signingName: 's3', signingRegion: region }
    const endpoint: Endpoint = {
      origin: url.origin,
      host: url.host,
      basePath: url.pathname.replace(/\/$/, ''),
      secure: url.protocol === 'https:',
      session: scheme.name === 'sigv4-s3express' && bucket !== undefined,
      signer: createSigner(scheme.name === 'sigv4a' && regionSet !== undefined ? { ...scheme, signingRegion: regionSet } : scheme)
    }
    if (this.#endpoints.size >= MAX_CACHED_ENDPOINTS) this.#endpoints.clear()
    this.#endpoints.set(key, endpoint)
    return endpoint
  }

  /** @internal Remembers that a bucket is in a different region. Returns false if it was known already. */
  redirect (bucket: string, region: string): boolean {
    if (this.#regions.get(bucket) === region) return false
    if (this.#regions.size >= MAX_CACHED_ENDPOINTS) this.#regions.clear()
    this.#regions.set(bucket, region)
    for (let flags = 0; flags < 16; flags++) this.#endpoints.delete(flags + bucket)
    return true
  }

  /** @internal */
  credentialsFor (endpoint: Endpoint, input: any): Credentials | Promise<Credentials> | null {
    if (this.credentials === null) return null
    return endpoint.session ? this.#session(input.Bucket).get() : this.credentials.get()
  }

  /** @internal Returns whether it makes sense to try again. */
  invalidateCredentials (endpoint: Endpoint, input: any, rejected: Credentials | undefined): boolean {
    return (endpoint.session ? this.#session(input.Bucket) : this.credentials)?.invalidate(rejected) ?? false
  }

  #session (bucket: string): CredentialsCache {
    let session = this.#sessions.get(bucket)
    if (session === undefined) {
      session = new CredentialsCache(async () => {
        const { CreateSession } = await import('./generated/operations.ts')
        const { Credentials: c } = await this.send(CreateSession, { Bucket: bucket })
        if (c === undefined) throw new Error('Missing credentials in the CreateSession response')
        return {
          accessKeyId: c.AccessKeyId,
          secretAccessKey: c.SecretAccessKey,
          sessionToken: c.SessionToken,
          expiration: c.Expiration
        }
      }, SESSION_WINDOW)
      if (this.#sessions.size >= MAX_CACHED_ENDPOINTS) this.#sessions.clear()
      this.#sessions.set(bucket, session)
    }
    return session
  }
}

/** Builds the path of a request, without the query string. */
export function buildPath (operation: AnyOperation, endpoint: Endpoint, input: any): string {
  switch (operation.path) {
    case PATH_KEY: {
      const key = input.Key
      if (key == null || key === '') throw new TypeError('The "Key" parameter is required')
      return endpoint.basePath + '/' + encodePath('' + key)
    }
    case PATH_WRITE_GET_OBJECT_RESPONSE: return endpoint.basePath + '/WriteGetObjectResponse'
    default: return endpoint.basePath === '' ? '/' : endpoint.basePath
  }
}

export function validateInput (operation: AnyOperation, input: any): void {
  if (input == null || typeof input !== 'object') throw new TypeError('The input must be an object')
  if ((operation.path === PATH_BUCKET || operation.path === PATH_KEY) && (typeof input.Bucket !== 'string' || input.Bucket === '')) {
    throw new TypeError('The "Bucket" parameter is required')
  }
}

/** Query string without the question mark. */
export function buildQuery (operation: AnyOperation, input: any): string {
  return (operation.query === null ? operation.staticQuery : operation.query(input)).slice(1)
}

export function routeHost (operation: AnyOperation, input: any): string {
  if (operation.path !== PATH_WRITE_GET_OBJECT_RESPONSE) return ''
  if (!isValidHostLabel(input.RequestRoute, false)) throw new TypeError('The "RequestRoute" parameter must be a valid host name')
  return input.RequestRoute + '.'
}

function startCall (call: Call, onError: (error: unknown) => void): void {
  try {
    call.start()
  } catch (err) {
    onError(err)
  }
}

function hasChecksum (headers: string[]): boolean {
  for (let i = 0; i < headers.length; i += 2) {
    if (headers[i].startsWith('x-amz-checksum-')) return true
  }
  return false
}

function findHeader (headers: string[], name: string): number {
  for (let i = 0; i < headers.length; i += 2) {
    if (headers[i] === name) return i
  }
  return -1
}

/** The state of an operation across all its attempts. */
class Call {
  #client: BaseClient
  #op: AnyOperation
  #input: any
  #options: RequestOptions | undefined
  #resolve: (output: any) => void
  #reject: (error: unknown) => void

  #endpoint!: Endpoint
  #path = ''
  #query = ''
  #credentials: Credentials | null = null
  #attempts = 0
  #totalDelay = 0
  #redirected = false
  #refreshed = false

  #body: PreparedBody | null = null
  /** Set once the body is ready, to not compute it again. */
  #algorithm: ChecksumAlgorithmInfo | undefined
  #checksum = ''
  #frames: Frames | undefined
  #payloadHash = ''

  constructor (client: BaseClient, op: AnyOperation, input: any, options: RequestOptions | undefined, resolve: (output: any) => void, reject: (error: unknown) => void) {
    this.#client = client
    this.#op = op
    this.#input = input
    this.#options = options
    this.#resolve = resolve
    this.#reject = reject
  }

  /** Fails the operation, releasing what is left of the body. */
  #giveUp (error: unknown): void {
    const source = this.#body?.stream
    if (source instanceof Readable) source.destroy()
    this.#reject(error)
  }

  start (): void {
    try {
      const op = this.#op
      validateInput(op, this.#input)
      if (op.name === 'CreateBucket') this.#addLocationConstraint()
      if (op.bodyKind !== BODY_NONE) this.#prepareBody()
    } catch (err) {
      this.#reject(err)
      return
    }
    this.#prepare()
  }

  #addLocationConstraint (): void {
    const configuration = this.#input.CreateBucketConfiguration
    const { region } = this.#client.config
    if (configuration?.LocationConstraint == null && configuration?.Location == null && region !== undefined && region !== 'us-east-1') {
      this.#input = { ...this.#input, CreateBucketConfiguration: { ...configuration, LocationConstraint: region } }
    }
  }

  #prepareBody (): void {
    const body = this.#op.body!(this.#input)
    if (body != null) this.#body = prepareBody(body, this.#input.ContentLength)
  }

  /** Everything that depends on the endpoint. */
  #prepare (): void {
    const client = this.#client
    try {
      const op = this.#op
      const endpoint = this.#endpoint = client.endpoint(op, this.#input)
      this.#path = buildPath(op, endpoint, this.#input)
      this.#query = buildQuery(op, this.#input)
      const credentials = client.credentialsFor(endpoint, this.#input)
      if (credentials instanceof Promise) {
        credentials.then((c) => { this.#credentials = c; this.#acquire() }, (err) => { this.#giveUp(err) })
        return
      }
      this.#credentials = credentials
    } catch (err) {
      this.#giveUp(err)
      return
    }
    this.#acquire()
  }

  #acquire (): void {
    const { limiter } = this.#client
    if (limiter === null) this.#dispatch()
    else limiter.acquire().then(() => { this.#dispatch() }, (err) => { this.#giveUp(err) })
  }

  #dispatch (): void {
    this.#attempts++
    let request: Dispatcher.RequestOptions
    try {
      request = this.#buildRequest()
    } catch (err) {
      this.#giveUp(err)
      return
    }
    // The callback API is not only faster, it also runs before the first chunk of the body is
    // received, which is required to calculate the checksum of everything that goes through it.
    this.#client.dispatcher.request(request, (err, data) => {
      if (err !== null) this.#fail(err, undefined)
      else this.#onResponse(data as Dispatcher.ResponseData)
    })
  }

  #buildRequest (): Dispatcher.RequestOptions {
    const client = this.#client
    const op = this.#op
    const input = this.#input
    const endpoint = this.#endpoint
    const body = this.#body
    const h: string[] = []

    let { origin, host } = endpoint
    if (op.path === PATH_WRITE_GET_OBJECT_RESPONSE) {
      const prefix = routeHost(op, input)
      host = prefix + host
      origin = origin.replace('://', '://' + prefix)
    }
    if (op.headers !== null) op.headers(input, h)
    // In WriteGetObjectResponse the content type is the one of the object, which has its own header
    if (op.bodyKind !== BODY_NONE && (input.ContentType == null || op.path === PATH_WRITE_GET_OBJECT_RESPONSE)) {
      h.push('content-type', op.bodyKind === BODY_XML ? 'application/xml' : op.bodyKind === BODY_BLOB ? 'application/octet-stream' : 'text/plain')
    }
    h.push('host', host)
    if (op.validateResponse && input.ChecksumMode == null && client.config.responseChecksumValidation === 'WHEN_SUPPORTED') {
      h.push('x-amz-checksum-mode', 'ENABLED')
    }

    const chunked = op.checksum !== CHECKSUM_NONE && this.#addChecksum(h)
    const signChunks = body !== null && body.data === null && this.#mustSignChunks()
    let payload: Buffer | AsyncIterable<Buffer> | null = null
    if (body === null) {
      this.#payloadHash = op.path === PATH_WRITE_GET_OBJECT_RESPONSE ? UNSIGNED_PAYLOAD : EMPTY_SHA256
    } else if (body.data !== null) {
      payload = body.data
      if (this.#payloadHash === '') this.#payloadHash = this.#hashPayload(body.data)
      if (input.ContentLength != null) h.push('content-length', '' + input.ContentLength)
    } else if (chunked || signChunks) {
      const algorithm = chunked ? this.#algorithm! : undefined
      // The signature of the chunks depends on the one of the request
      if (!signChunks) payload = awsChunked(body.stream!, algorithm, { length: body.length, reuse: client.ownDispatcher, frames: this.#newFrames() })
      const length = awsChunkedLength(body.length, algorithm, signChunks)
      if (length !== undefined) h.push('content-length', '' + length)
      if (body.length !== undefined) h.push('x-amz-decoded-content-length', '' + body.length)
      if (algorithm !== undefined) h.push('x-amz-trailer', algorithm.header)
      const i = findHeader(h, 'content-encoding')
      if (i === -1) h.push('content-encoding', 'aws-chunked')
      else h[i + 1] = h[i + 1] === '' ? 'aws-chunked' : h[i + 1] + ',aws-chunked'
      this.#payloadHash = !signChunks ? STREAMING_PAYLOAD : chunked ? STREAMING_SIGNED_PAYLOAD_TRAILER : STREAMING_SIGNED_PAYLOAD
    } else {
      payload = toBuffers(body.stream!, body.length)
      if (body.length !== undefined) h.push('content-length', '' + body.length)
      this.#payloadHash = UNSIGNED_PAYLOAD
    }

    const method = op.method
    const { onRequest } = client.options
    if (onRequest !== undefined) {
      onRequest({ operation: op.name, method, origin, path: this.#query === '' ? this.#path : `${this.#path}?${this.#query}`, headers: h, body: input.Body, attempt: this.#attempts })
    }

    let credentials = this.#credentials
    if (credentials !== null) {
      if (endpoint.session) {
        h.push('x-amz-s3session-token', credentials.sessionToken!)
        credentials = { accessKeyId: credentials.accessKeyId, secretAccessKey: credentials.secretAccessKey }
      }
      const time = Date.now() + client.clockOffset
      const signature = endpoint.signer.sign({
        method,
        path: this.#path,
        query: this.#query,
        headers: h,
        payloadHash: this.#payloadHash,
        credentials,
        time
      })
      if (signChunks) {
        payload = awsChunked(body.stream!, chunked ? this.#algorithm : undefined, {
          length: body.length,
          signer: new ChunkSigner(endpoint.signer, credentials, time, signature),
          reuse: client.ownDispatcher,
          frames: this.#newFrames()
        })
      }
    } else if (chunked) {
      h.push('x-amz-content-sha256', this.#payloadHash)
    }
    h.push('user-agent', client.userAgent)
    if (client.tracing && process.env._X_AMZN_TRACE_ID) h.push('x-amzn-trace-id', process.env._X_AMZN_TRACE_ID)

    const options = this.#options
    return {
      origin,
      path: this.#query === '' ? this.#path : this.#path + '?' + this.#query,
      method,
      headers: h,
      body: payload as any,
      signal: options?.signal,
      // By default undici closes the connection after every HEAD request
      reset: false,
      headersTimeout: options?.headersTimeout ?? client.options.headersTimeout,
      bodyTimeout: options?.bodyTimeout ?? client.options.bodyTimeout
    }
  }

  /** Adds the checksum of the request. Returns whether it must be sent as a trailer instead. */
  #addChecksum (h: string[]): boolean {
    if (hasChecksum(h)) return false
    const client = this.#client
    const requested = this.#input.ChecksumAlgorithm
    if (requested == null) {
      if (this.#op.checksum !== CHECKSUM_REQUIRED && client.config.requestChecksumCalculation !== 'WHEN_SUPPORTED') return false
      h.push('x-amz-sdk-checksum-algorithm', 'CRC32')
    }
    const algorithm = this.#algorithm ??= client.checksums.get(requested ?? 'CRC32')
    const body = this.#body
    if (body !== null && body.data === null) return true
    if (this.#checksum === '') this.#checksum = algorithm.oneShot(body === null ? Buffer.alloc(0) : body.data!)
    if (algorithm.header !== 'content-md5' || this.#input.ContentMD5 == null) h.push(algorithm.header, this.#checksum)
    return false
  }

  /** Whether the content of a stream must be signed, which is possible only in chunks. */
  #mustSignChunks (): boolean {
    return this.#client.payloadSigning === 'always' && this.#credentials !== null &&
      this.#op.path !== PATH_WRITE_GET_OBJECT_RESPONSE && !(this.#endpoint.signer instanceof SignerV4a)
  }

  #hashPayload (data: Buffer): string {
    const { payloadSigning } = this.#client
    if (this.#op.path === PATH_WRITE_GET_OBJECT_RESPONSE || payloadSigning === 'never') return UNSIGNED_PAYLOAD
    if (payloadSigning === 'auto' && this.#endpoint.secure && this.#op.bodyKind === BODY_BLOB) return UNSIGNED_PAYLOAD
    return hash('sha256', data, 'hex')
  }

  #metadata (statusCode: number, headers: Record<string, string>): ResponseMetadata {
    return {
      httpStatusCode: statusCode,
      requestId: headers['x-amz-request-id'],
      extendedRequestId: headers['x-amz-id-2'],
      cfId: headers['x-amz-cf-id'],
      attempts: this.#attempts,
      totalRetryDelay: this.#totalDelay
    }
  }

  #onResponse (data: Dispatcher.ResponseData): void {
    const { statusCode, body } = data
    const headers = data.headers as Record<string, string>
    const op = this.#op
    const client = this.#client
    if (client.options.onResponse !== undefined) {
      try {
        client.options.onResponse({ operation: op.name, statusCode, headers, attempt: this.#attempts })
      } catch (err) {
        body.on('error', noop).destroy()
        this.#giveUp(err)
        return
      }
    }
    if (statusCode >= 300) {
      this.#readError(statusCode, headers, body)
      return
    }

    let output: any
    try {
      output = {}
      if (op.readHeaders !== null) op.readHeaders(headers, output)
      output.$metadata = this.#metadata(statusCode, headers)

      if (op.outKind === OUT_STREAM) {
        if (op.validateResponse) this.#validate(statusCode, headers, body)
        output[op.outMember] = body
      } else if (op.outKind === OUT_EVENTS) {
        output[op.outMember] = decodeEventStream(body, output.$metadata)
      } else if (op.method === 'HEAD' || statusCode === 204 || (op.outKind === OUT_NONE && headers['content-length'] === '0')) {
        // There is nothing to read, so the body can be left alone. The only
        // exception is the listener on the signal, which is removed on close.
        if (this.#options?.signal != null) body.on('error', noop).resume()
      } else {
        this.#readText(statusCode, headers, body, output)
        return
      }
    } catch (err) {
      body.on('error', noop).destroy()
      this.#giveUp(err)
      return
    }
    this.#succeed(output)
  }

  /** The buffers of the chunks of this attempt. Those of a failed one are never used again. */
  #newFrames (): Frames | undefined {
    this.#frames = this.#client.ownDispatcher ? undefined : { buffers: [], complete: false }
    return this.#frames
  }

  #succeed (output: any): void {
    // The service has answered after reading the whole body, which then is not referenced by any pending write
    const frames = this.#frames
    if (frames?.complete === true) {
      for (const buffer of frames.buffers) release(buffer)
    }
    const { retry, limiter } = this.#client
    retry.success(this.#attempts)
    if (limiter !== null) limiter.update(false)
    this.#resolve(output)
  }

  #readText (statusCode: number, headers: Record<string, string>, body: ResponseBody, output: any): void {
    body.text().then((text) => {
      const op = this.#op
      try {
        if (text === '') {
          if (op.emptyIsError) {
            this.#failWith(503, headers, 'InternalError', 'The service closed the response without a result', text)
            return
          }
        } else if (op.outKind === OUT_STRING) {
          output[op.outMember] = text
        } else if (text.charCodeAt(0) === 60 /* < */ || op.outKind === OUT_XML) {
          const reader = new XmlReader(text)
          reader.next()
          // Some operations can fail after the headers are sent
          if (reader.is('Error')) {
            this.#parseError(503, headers, text)
            return
          }
          if (op.readBody !== null) op.readBody(reader, output)
        }
      } catch (err) {
        this.#giveUp(err)
        return
      }
      this.#succeed(output)
    }, (err) => { this.#fail(err, undefined) })
  }

  /** Verifies the checksum of the content while it is consumed, without any additional stream. */
  #validate (statusCode: number, headers: Record<string, string>, body: ResponseBody): void {
    const mode = this.#input.ChecksumMode
    if (mode != null ? mode !== 'ENABLED' : this.#client.config.responseChecksumValidation !== 'WHEN_SUPPORTED') return
    // Some services return the checksum of the whole object together with a part of it
    if (statusCode === 206 && this.#input.PartNumber == null) return
    const checksum = this.#client.checksums.forResponse(headers)
    if (checksum !== undefined) verifyBody(body, checksum.info.create(), checksum.header, checksum.expected)
  }

  #readError (statusCode: number, headers: Record<string, string>, body: ResponseBody): void {
    body.text().then((text) => { this.#parseError(statusCode, headers, text) }, (err) => { this.#fail(err, undefined) })
  }

  #parseError (statusCode: number, headers: Record<string, string>, text: string): void {
    const fields: Record<string, string> = {}
    if (text.includes('<Error')) {
      try {
        const reader = new XmlReader(text)
        reader.next()
        while (reader.next()) {
          const name = reader.name()
          const value = reader.text()
          if (/^[A-Z]\w*$/.test(name)) fields[name] = value
        }
      } catch {
        // Keep what we got so far: the status code is still meaningful
      }
    }
    const { Code = DEFAULT_CODES[statusCode] ?? 'UnknownError', Message = DEFAULT_CODES[statusCode] ?? 'UnknownError', ...extra } = fields
    this.#failWith(statusCode, headers, Code, Message, text, extra)
  }

  #failWith (statusCode: number, headers: Record<string, string>, code: string, message: string, body: string, extra?: Record<string, string>): void {
    const metadata = this.#metadata(statusCode, headers)
    metadata.requestId ??= extra?.RequestId
    metadata.extendedRequestId ??= extra?.HostId
    const ErrorClass = errorClasses[code] ?? S3ServiceError
    const error = new ErrorClass(code, message, metadata, { statusCode, headers, body })
    if (extra !== undefined) Object.assign(error, extra)
    this.#fail(error, headers)
  }

  #fail (error: any, headers: Record<string, string> | undefined): void {
    const client = this.#client
    const signal = this.#options?.signal
    if (signal?.aborted === true) {
      this.#giveUp(error)
      return
    }

    let kind = classifyError(error)
    if (client.limiter !== null) client.limiter.update(kind === THROTTLING)
    const replayable = this.#body === null || this.#body.replayable

    if (headers !== undefined && replayable) {
      if (this.#shouldRedirect(error, headers)) {
        this.#redirected = true
        this.#prepare()
        return
      }
      if (kind === CLIENT_ERROR && this.#recover(error, headers)) kind = TRANSIENT
    }
    // A body that can't be sent again is not retried, but the next requests can use the corrected clock and credentials
    if (headers !== undefined && !replayable && kind === CLIENT_ERROR) this.#recover(error, headers)

    const delay = replayable ? client.retry.next(kind, this.#attempts, parseRetryAfter(headers)) : -1
    if (delay === -1) {
      if (error.$metadata === undefined && typeof error === 'object') {
        error.$metadata = { attempts: this.#attempts, totalRetryDelay: this.#totalDelay }
      }
      this.#giveUp(error)
      return
    }
    this.#totalDelay += delay
    sleep(delay, undefined, signal == null ? undefined : { signal }).then(() => { this.#prepare() }, () => { this.#giveUp(signal!.reason) })
  }

  #shouldRedirect (error: S3ServiceError, headers: Record<string, string>): boolean {
    if (this.#client.options.followRegionRedirects !== true || this.#redirected) return false
    const region = headers['x-amz-bucket-region'] ?? error.Region as string | undefined
    const status = error.$metadata.httpStatusCode
    const applicable = status === 301 || (status === 400 && (
      error.name === 'IllegalLocationConstraintException' || error.name === 'AuthorizationHeaderMalformed' || this.#op.name === 'HeadBucket'))
    return applicable && region !== undefined && this.#input.Bucket !== undefined && this.#client.redirect(this.#input.Bucket, region)
  }

  /** Fixes the problems which would happen again with the same signature. */
  #recover (error: S3ServiceError, headers: Record<string, string>): boolean {
    const client = this.#client
    if (error.name === 'ExpiredToken' || error.name === 'ExpiredTokenException' || error.name === 'TokenRefreshRequired') {
      if (this.#refreshed) return false
      this.#refreshed = true
      return client.invalidateCredentials(this.#endpoint, this.#input, this.#credentials ?? undefined)
    }
    // There is no body in the responses to HEAD requests, so the actual reason is unknown
    if (CLOCK_SKEW_CODES.has(error.name) || (this.#op.method === 'HEAD' && error.$metadata.httpStatusCode === 403)) {
      const offset = Date.parse(headers.date) - Date.now()
      if (Math.abs(offset - client.clockOffset) >= CLOCK_SKEW_THRESHOLD) {
        client.clockOffset = offset
        return true
      }
    }
    return false
  }
}

// Names used by the AWS SDK, or by the HTTP specification, when there is no error code in the response
const DEFAULT_CODES: Record<number, string | undefined> = {
  304: 'NotModified',
  301: 'PermanentRedirect',
  307: 'TemporaryRedirect',
  400: 'BadRequest',
  403: 'Forbidden',
  404: 'NotFound',
  405: 'MethodNotAllowed',
  412: 'PreconditionFailed',
  416: 'InvalidRange',
  429: 'TooManyRequests',
  500: 'InternalError',
  503: 'ServiceUnavailable'
}

// undici delivers every chunk by calling `push()`, no matter how the body is consumed
export function verifyBody (body: ResponseBody, hasher: Hasher, header: string, expected: string): void {
  const push = body.push
  body.push = function (chunk: any, encoding?: BufferEncoding): boolean {
    if (chunk !== null) {
      hasher.update(chunk)
    } else {
      const received = hasher.digest()
      if (received !== expected) {
        this.destroy(new ChecksumMismatchError(header, expected, received))
        return false
      }
    }
    return push.call(this, chunk, encoding)
  }
}

