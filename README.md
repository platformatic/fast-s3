# fast-s3

[![npm version](https://img.shields.io/npm/v/@platformatic/fast-s3.svg)](https://www.npmjs.com/package/@platformatic/fast-s3)
[![CI](https://github.com/platformatic/fast-s3/actions/workflows/ci.yml/badge.svg)](https://github.com/platformatic/fast-s3/actions/workflows/ci.yml)

A fast Amazon S3 client for Node.js, built on [`undici`](https://undici.nodejs.org).

It supports all the 115 operations of `@aws-sdk/client-s3`, with the same parameters and the same results, plus
multipart uploads, presigned URLs and POST policies, paginators and waiters. On small objects it is 6-8x faster than
the AWS SDK, see [Performance](#performance).

- [Install](#install)
- [Quick start](#quick-start)
- [How-to guides](#how-to-guides)
  - [Upload large or streamed content](#upload-large-or-streamed-content)
  - [Create presigned URLs](#create-presigned-urls)
  - [Let a browser upload with a POST policy](#let-a-browser-upload-with-a-post-policy)
  - [List all the objects of a bucket](#list-all-the-objects-of-a-bucket)
  - [Wait for an object or a bucket](#wait-for-an-object-or-a-bucket)
  - [Handle errors](#handle-errors)
  - [Cancel a request or change its timeouts](#cancel-a-request-or-change-its-timeouts)
  - [Use an S3-compatible service](#use-an-s3-compatible-service)
  - [Use a proxy or a mock](#use-a-proxy-or-a-mock)
  - [Observe or change the requests](#observe-or-change-the-requests)
  - [Trace the operations](#trace-the-operations)
  - [Migrate from the AWS SDK v3](#migrate-from-the-aws-sdk-v3)
  - [Migrate from the AWS SDK v2](#migrate-from-the-aws-sdk-v2)
- [Reference](#reference)
  - [Client options](#client-options)
  - [Request options](#request-options)
  - [Environment variables](#environment-variables)
  - [Errors](#errors)
- [Differences from the AWS SDK](#differences-from-the-aws-sdk)
- [Performance](#performance)
- [Development](#development)
- [License](#license)

## Install

```sh
npm install @platformatic/fast-s3
```

It requires Node.js 22.19 or later, and it is only available as an ES module.

## Quick start

Create a client, write an object and read it back:

```ts
import { S3Client } from '@platformatic/fast-s3'

const s3 = new S3Client({ region: 'eu-west-1' })

await s3.putObject({ Bucket: 'my-bucket', Key: 'hello.txt', Body: 'Hello!' })

const { Body, ContentType } = await s3.getObject({ Bucket: 'my-bucket', Key: 'hello.txt' })
console.log(await Body!.text())

await s3.close()
```

The region and the credentials are found as in the AWS SDK: from the options, from the environment, from the shared
config files, and then from the default credentials chain.

Each operation of S3 is a method of the client, named as the operation in camel case: `getObject`, `deleteObjects`,
`putBucketPolicy`... The first argument is the same input of the corresponding command of the AWS SDK, the second one
is for the [request options](#request-options).

`Body` can be a string, a `Uint8Array`, an `ArrayBuffer`, a `Blob`, a Node.js `Readable`, a web `ReadableStream` or
an async iterable when sending.

When receiving, `Body` is a Node.js `Readable` with the `bytes()`, `text()`, `json()`, `blob()` and `arrayBuffer()`
shortcuts, which are faster than consuming the stream. As in the AWS SDK its type is optional, hence the `!` in
TypeScript.

`readInto(Body, buffer)` reads the whole body into a buffer of yours and returns the part it filled. A buffer reused
across many small downloads, such as ranged reads, saves the garbage collections that fresh buffers cause:

```ts
import { readInto } from '@platformatic/fast-s3'

const buffer = Buffer.allocUnsafe(64 * 1024)
const { Body } = await s3.getObject({ Bucket: 'my-bucket', Key: 'photo.jpg', Range: 'bytes=0-65535' })
const head = await readInto(Body!, buffer)
```

The returned part shares the memory of the buffer, so it changes when the buffer is reused. If the body is larger than
the buffer, it is destroyed and `readInto()` rejects with a `RangeError`.

> [!IMPORTANT]
> Always consume the `Body` of a response or call `Body.destroy()`, otherwise its connection can't be reused.

`close()` waits for the pending requests and closes the connections. `destroy()` closes them immediately.

## How-to guides

### Upload large or streamed content

Use `upload()` when the content is large or its size is unknown. It splits the content in parts and sends them in
parallel with a multipart upload:

```ts
import { createReadStream } from 'node:fs'

await s3.upload(
  { Bucket: 'my-bucket', Key: 'backup.tar', Body: createReadStream('backup.tar') },
  {
    partSize: 16 * 1024 * 1024,
    queueSize: 8,
    onProgress: ({ loaded, total }) => console.log(loaded, total)
  }
)
```

Content smaller than a part is sent with a single request. If a part fails the multipart upload is aborted.

| Option | Default | Description |
| --- | --- | --- |
| `partSize` | 5 MB, or more if needed to stay within 10,000 parts | Size of the parts in bytes, at least 5 MB |
| `queueSize` | `4` | Number of parts to upload in parallel. At most `partSize * queueSize` bytes are kept in memory |
| `leavePartsOnError` | `false` | Do not abort the multipart upload in case of errors |
| `tags` | | Tags to apply to the object, as a list of `{ Key, Value }` |
| `onProgress` | | Called after each part with `{ Bucket, Key, loaded, total, part }`. `total` is `undefined` if the size is unknown |

The [request options](#request-options) are accepted too.

The buffers used to send streams are shared by all the uploads of the process and used again, as allocating
them for every request keeps the garbage collector busy. Up to 64 MB are kept, and released after 10 seconds
without uploads. With a custom `dispatcher`, a stream sent by a single request takes at most 8 MB from them: what
follows is allocated, and freed as soon as it is sent.

The files opened with `createReadStream()` are read directly in the buffers which are sent, without going through
the stream: it still emits `end` and `close`, but its `bytesRead` does not change. The streams which were
already read, the ones of a `FileHandle` and the ones with a custom `fs` are read as any other stream.

### Create presigned URLs

`presign()` creates a URL for any operation, which can be used without credentials until it expires:

```ts
const url = await s3.presign('getObject', { Bucket: 'my-bucket', Key: 'hello.txt' }, { expiresIn: 3600 })
```

| Option | Default | Description |
| --- | --- | --- |
| `expiresIn` | `900` | Validity of the URL in seconds, up to 7 days |
| `signingDate` | now | Date to sign the URL with |
| `signableHeaders` | | Headers to include in the signature that are excluded by default, such as `content-type` |
| `unsignableHeaders` | | Headers to leave out of the signature |
| `hoistableHeaders` | | Headers to move to the query string, in addition to the `x-amz-*` ones |
| `unhoistableHeaders` | | Headers to sign and send as such, instead of moving them to the query string |

### Let a browser upload with a POST policy

`createPresignedPost()` creates the fields of an HTML form that uploads a file directly to S3:

```ts
const { url, fields } = await s3.createPresignedPost({
  Bucket: 'my-bucket',
  Key: 'uploads/${filename}',
  Conditions: [['content-length-range', 0, 10 * 1024 * 1024]],
  Expires: 600
})
```

Send a `multipart/form-data` POST request to `url`, with all the `fields` before the file.

`Key` can end with `${filename}`, which is replaced with the name of the uploaded file. `Expires` is in seconds and
defaults to 3600. `Fields` adds other fields to the form.

Multi-Region Access Points and directory buckets do not support POST policies.

### List all the objects of a bucket

The paginators are async generators that return one page at a time:

```ts
for await (const page of s3.paginateListObjectsV2({ Bucket: 'my-bucket', Prefix: 'logs/' }, { pageSize: 500 })) {
  for (const object of page.Contents ?? []) console.log(object.Key, object.Size)
}
```

There is a paginator for `listBuckets`, `listDirectoryBuckets`, `listObjectAnnotations`, `listObjectsV2` and
`listParts`.

| Option | Description |
| --- | --- |
| `pageSize` | Number of items per page, unless already set in the input |
| `startingToken` | Token to resume a previous pagination from |
| `stopOnSameToken` | Stop if the service returns the same token twice |

The [request options](#request-options) are accepted too, and apply to each page.

### Wait for an object or a bucket

The waiters poll the service with exponential backoff until the condition is met:

```ts
await s3.waitUntilObjectExists({ Bucket: 'my-bucket', Key: 'report.csv' }, { maxWaitTime: 60 })
```

There are `waitUntilBucketExists`, `waitUntilBucketNotExists`, `waitUntilObjectExists` and
`waitUntilObjectNotExists`. They reject with a `WaiterTimeoutError`, whose `name` is `TimeoutError`, when the time is
over.

| Option | Default | Description |
| --- | --- | --- |
| `maxWaitTime` | required | Maximum time to wait, in seconds |
| `minDelay` | `5` | Minimum time between two attempts, in seconds |
| `maxDelay` | `120` | Maximum time between two attempts, in seconds |
| `signal` | | An `AbortSignal` to stop waiting |

### Handle errors

The errors returned by the service are instances of `S3ServiceError`. The most common ones have their own class:

```ts
import { NoSuchKey, S3ServiceError } from '@platformatic/fast-s3'

try {
  await s3.getObject({ Bucket: 'my-bucket', Key: 'missing' })
} catch (err) {
  if (err instanceof NoSuchKey) {
    // the object does not exist
  } else if (err instanceof S3ServiceError) {
    console.log(err.name, err.$metadata.httpStatusCode, err.$metadata.requestId)
  } else {
    throw err
  }
}
```

For the errors without a class, check `err.name`, which is always the error code of S3. See [Errors](#errors) for
all the properties.

### Cancel a request or change its timeouts

Pass the [request options](#request-options) as the second argument of any operation:

```ts
const { Body } = await s3.getObject(
  { Bucket: 'my-bucket', Key: 'hello.txt' },
  { signal: AbortSignal.timeout(5000), headersTimeout: 2000 }
)
```

### Use an S3-compatible service

Set the `endpoint`, and `forcePathStyle` if the service does not support buckets in the host name:

```ts
const s3 = new S3Client({
  endpoint: 'http://localhost:9000',
  forcePathStyle: true,
  credentials: { accessKeyId, secretAccessKey }
})
```

If there is an endpoint and no region is set, in the options, in the environment or in the shared config file, the
region is `us-east-1`. Set `region` if the service expects a specific one.

If the service does not support the default checksums, set `requestChecksumCalculation` and
`responseChecksumValidation` to `'WHEN_REQUIRED'`.

### Use a proxy or a mock

The `dispatcher` option accepts any undici dispatcher, such as `Agent`, `ProxyAgent` or `MockAgent`:

```ts
import { ProxyAgent } from 'undici'

const dispatcher = new ProxyAgent('http://proxy.internal:3128')
const s3 = new S3Client({ region: 'eu-west-1', dispatcher })
```

A custom dispatcher is not closed with the client: you have to close it yourself. The `connections` and
`connectTimeout` options are ignored, as they belong to the dispatcher.

### Observe or change the requests

There is no middleware. `onRequest` is called before signing each attempt, and it can change the headers.
`onResponse` is called when the headers of each response are received:

```ts
const s3 = new S3Client({
  region: 'eu-west-1',
  onRequest (request) {
    // The headers are a flat list of names and values. The names must be lowercase.
    request.headers.push('x-trace-id', traceId)
  },
  onResponse ({ operation, statusCode, attempt }) {
    console.log(operation, statusCode, attempt)
  }
})
```

### Trace the operations

Each operation is published on the `plt:fast-s3:operation`
[tracing channel](https://nodejs.org/api/diagnostics_channel.html#class-tracingchannel), once for all its attempts.
Each call to `upload()` is published on `plt:fast-s3:upload`. When there are no subscribers nothing is published:

```ts
import { tracingChannel } from 'node:diagnostics_channel'

tracingChannel('plt:fast-s3:operation').subscribe({
  start ({ operation, input }) {
    console.log('start', operation, input.Bucket, input.Key)
  },
  asyncEnd ({ operation, result, error }) {
    const { requestId, attempts } = (error ?? result).$metadata ?? {}
    console.log('end', operation, requestId, attempts, error?.name)
  }
})
```

| Field | Description |
| --- | --- |
| `client` | The `S3Client` |
| `operation` | Name of the operation in the API of S3, such as `GetObject` |
| `input` | The input of the operation |
| `options` | The [request options](#request-options) |
| `result` | The output, when the operation succeeds. Its `$metadata` has the request ID and the number of attempts |
| `error` | The error, when the operation fails. The errors returned by the service have `$metadata` too |

The events of `plt:fast-s3:upload` have `client`, `input`, `options`, `result` and `error`.

The HTTP requests of an operation run in its context, and the operations sent by `upload()` run in the context of
the upload. With `bindStore()`, the spans of the requests can be children of the span of the operation, and the
spans of the operations children of the one of the upload. The channels are exported as `operationChannel` and
`uploadChannel` too.

### Migrate from the AWS SDK v3

There are no commands and no middleware: each operation is a method, with the second argument for the request options.
The inputs and the outputs do not change.

| AWS SDK v3 | fast-s3 |
| --- | --- |
| `client.send(new GetObjectCommand(input), { abortSignal })` | `s3.getObject(input, { signal })` |
| `Body.transformToString()` | `Body.text()` |
| `Body.transformToByteArray()` | `Body.bytes()` |
| `paginateListObjectsV2({ client, pageSize }, input)` | `s3.paginateListObjectsV2(input, { pageSize })` |
| `waitUntilObjectExists({ client, maxWaitTime }, input)` | `s3.waitUntilObjectExists(input, { maxWaitTime })` |
| `new Upload({ client, params, partSize }).done()` | `s3.upload(params, { partSize })` |
| `upload.on('httpUploadProgress', fn)` | `s3.upload(params, { onProgress: fn })` |
| `getSignedUrl(client, new GetObjectCommand(input), { expiresIn })` | `s3.presign('getObject', input, { expiresIn })` |
| `createPresignedPost(client, input)` | `s3.createPresignedPost(input)` |
| `client.middlewareStack` | the `onRequest` and `onResponse` options |
| `requestHandler` | the `dispatcher` option, any undici dispatcher |
| `client.destroy()` | `await s3.close()` or `await s3.destroy()` |

The environment variables, the shared config files and the default credentials chain work as in the AWS SDK.
Providers from `@aws-sdk/credential-providers` can be passed as `credentials`.

Check the [differences](#differences-from-the-aws-sdk) before switching.

### Migrate from the AWS SDK v2

The operations are methods of the client as in v2, but they return a promise directly and there are no callbacks.
The inputs and the outputs are the ones of v3.

```ts
// AWS SDK v2
const { Body } = await s3.getObject({ Bucket, Key }).promise()
const text = Body.toString()

// fast-s3
const { Body } = await s3.getObject({ Bucket, Key })
const text = await Body!.text()
```

| AWS SDK v2 | fast-s3 |
| --- | --- |
| `s3.getObject(input).promise()` | `s3.getObject(input)` |
| `s3.getObject(input).createReadStream()` | `(await s3.getObject(input)).Body` |
| `s3.upload(input, { partSize, queueSize }).promise()` | `s3.upload(input, { partSize, queueSize })` |
| `upload.on('httpUploadProgress', fn)` | `s3.upload(input, { onProgress: fn })` |
| `request.abort()`, `upload.abort()` | the `signal` option, as the second argument |
| `s3.listObjectsV2(input).eachPage(fn)` | `for await (const page of s3.paginateListObjectsV2(input))` |
| `s3.waitFor('objectExists', input).promise()` | `s3.waitUntilObjectExists(input, { maxWaitTime })` |
| `s3.getSignedUrl('getObject', { ...input, Expires })` | `await s3.presign('getObject', input, { expiresIn })` |
| `s3.createPresignedPost({ Bucket, Fields: { key } })` | `await s3.createPresignedPost({ Bucket, Key })` |
| `err.code`, `err.statusCode` | `err.name`, `err.$metadata.httpStatusCode` |
| `accessKeyId` and `secretAccessKey` options | `credentials: { accessKeyId, secretAccessKey }` |
| `s3ForcePathStyle` | `forcePathStyle` |
| `maxRetries: 3` | `maxAttempts: 4`, as it includes the first attempt |

Some differences do not cause an error at the call, so look for them in your code:

- **`Body` is a stream, not a `Buffer`.** Use `await Body.bytes()` to get all the content, and always consume or
  destroy it.
- **Empty lists are `undefined`.** v2 returns `[]` for `Contents` when a bucket is empty, so use
  `page.Contents ?? []`.
- **`putObject()` with a stream needs its length.** It is detected for the files opened with `createReadStream()`,
  otherwise set `ContentLength` or use `upload()`.
- **The redirects to another region are not followed**, unless `followRegionRedirects` is `true`.
- **There are 3 attempts by default**, while v2 makes 4.

Check the [differences](#differences-from-the-aws-sdk) before switching.

## Reference

### Client options

All the options of `new S3Client(options)` are optional. The types are in [`src/types.ts`](src/types.ts).

#### Region and credentials

| Option | Default | Description |
| --- | --- | --- |
| `region` | `AWS_REGION`, then the shared config file | Region of the buckets |
| `credentials` | The credentials chain of the AWS SDK | An object with `accessKeyId`, `secretAccessKey` and optionally `sessionToken` and `expiration`, a function returning a promise of it, or `false` for anonymous requests |
| `profile` | `AWS_PROFILE` | Profile to use from the shared config files |

#### Endpoint

| Option | Default | Description |
| --- | --- | --- |
| `endpoint` | | URL of an S3-compatible service |
| `forcePathStyle` | `false` | Use `https://host/bucket/key` instead of `https://bucket.host/key` |
| `bucketEndpoint` | `false` | Treat the `Bucket` parameter as the URL of the endpoint |
| `useAccelerateEndpoint` | `false` | Use S3 Transfer Acceleration |
| `useDualstackEndpoint` | `false` | Use the endpoints that support IPv6 |
| `useFipsEndpoint` | `false` | Use the FIPS endpoints |
| `useGlobalEndpoint` | `false` | Use the global endpoint for `us-east-1` |
| `useArnRegion` | | Use the region of the ARN passed as `Bucket` instead of the region of the client |
| `disableMultiregionAccessPoints` | `false` | Reject the ARNs of Multi-Region Access Points |
| `disableS3ExpressSessionAuth` | `false` | Do not use session credentials with directory buckets |
| `followRegionRedirects` | `false` | Retry in the right region when the bucket is somewhere else |
| `sigv4aSigningRegionSet` | | Set of regions to use when signing with SigV4a |

#### Checksums and signature

| Option | Default | Description |
| --- | --- | --- |
| `requestChecksumCalculation` | `'WHEN_SUPPORTED'` | `'WHEN_SUPPORTED'` or `'WHEN_REQUIRED'` |
| `responseChecksumValidation` | `'WHEN_SUPPORTED'` | `'WHEN_SUPPORTED'` or `'WHEN_REQUIRED'` |
| `checksumAlgorithms` | | Additional, or replacement, checksum algorithms: an object of classes with the `update(chunk)` and `digest()` methods, by name of the algorithm |
| `payloadSigning` | `'auto'` | Whether to include the SHA-256 of the content in the signature: `'auto'`, `'always'` or `'never'`. `'auto'` does it only for unencrypted connections, and never for streams. With `'always'` the streams are sent in signed chunks |

#### Retries

| Option | Default | Description |
| --- | --- | --- |
| `maxAttempts` | `3` | Number of attempts, including the first one |
| `retryMode` | `'standard'` | `'standard'` or `'adaptive'` |
| `systemClockOffset` | `0` | Difference between the clock of the server and the local one, in milliseconds. It is adjusted automatically |

#### Connections

| Option | Default | Description |
| --- | --- | --- |
| `dispatcher` | | Any undici dispatcher. It is not closed with the client |
| `connections` | `128` | Maximum number of connections per host. Ignored if `dispatcher` is set |
| `connectTimeout` | `10000` | In milliseconds. Ignored if `dispatcher` is set |
| `headersTimeout` | `300000` | Time to wait for the response headers, in milliseconds |
| `bodyTimeout` | `300000` | Maximum time between two chunks of the response body, in milliseconds |

#### User agent and hooks

| Option | Description |
| --- | --- |
| `userAgentAppId` | Application identifier added to the user agent |
| `customUserAgent` | Added at the end of the user agent |
| `onRequest` | Called before signing each attempt with `{ operation, method, origin, path, headers, body, attempt }` |
| `onResponse` | Called when the headers of each response are received, with `{ operation, statusCode, headers, attempt }` |

### Request options

The second argument of every operation.

| Option | Default | Description |
| --- | --- | --- |
| `signal` | | An `AbortSignal` to cancel the request |
| `headersTimeout` | The one of the client | Time to wait for the response headers, in milliseconds |
| `bodyTimeout` | The one of the client | Maximum time between two chunks of the response body, in milliseconds |

### Environment variables

An option of the client takes precedence over its environment variable, which takes precedence over the setting of
the shared config file.

| Environment variable | Config file | Option |
| --- | --- | --- |
| `AWS_REGION` | `region` | `region` |
| `AWS_PROFILE` | | `profile` |
| `AWS_ENDPOINT_URL_S3`, `AWS_ENDPOINT_URL` | `endpoint_url` | `endpoint` |
| `AWS_USE_FIPS_ENDPOINT` | `use_fips_endpoint` | `useFipsEndpoint` |
| `AWS_USE_DUALSTACK_ENDPOINT` | `use_dualstack_endpoint` | `useDualstackEndpoint` |
| `AWS_S3_USE_ARN_REGION` | `s3_use_arn_region` | `useArnRegion` |
| `AWS_S3_DISABLE_MULTIREGION_ACCESS_POINTS` | `s3_disable_multiregion_access_points` | `disableMultiregionAccessPoints` |
| `AWS_S3_DISABLE_EXPRESS_SESSION_AUTH` | `s3_disable_express_session_auth` | `disableS3ExpressSessionAuth` |
| `AWS_REQUEST_CHECKSUM_CALCULATION` | `request_checksum_calculation` | `requestChecksumCalculation` |
| `AWS_RESPONSE_CHECKSUM_VALIDATION` | `response_checksum_validation` | `responseChecksumValidation` |
| `AWS_MAX_ATTEMPTS` | `max_attempts` | `maxAttempts` |
| `AWS_RETRY_MODE` | `retry_mode` | `retryMode` |
| `AWS_SIGV4A_SIGNING_REGION_SET` | `sigv4a_signing_region_set` | `sigv4aSigningRegionSet` |
| `AWS_SDK_UA_APP_ID` | `sdk_ua_app_id` | `userAgentAppId` |

`AWS_CONFIG_FILE` and `AWS_SHARED_CREDENTIALS_FILE` change the location of the shared config files, which are
`~/.aws/config` and `~/.aws/credentials` by default.

### Errors

| Class | Thrown when |
| --- | --- |
| `S3ServiceError` | The service returned an error |
| `ChecksumMismatchError` | The content received does not match its checksum. It has the `expected` and `received` properties |
| `WaiterTimeoutError` | A waiter reached its `maxWaitTime` |
| `EndpointError` | The endpoint can't be resolved from the options and the input |

Properties of `S3ServiceError`:

| Property | Description |
| --- | --- |
| `name`, `Code` | The error code of S3, such as `NoSuchKey` |
| `message` | The message returned by the service |
| `$fault` | `'server'` if the status code is 500 or more, `'client'` otherwise |
| `$metadata.httpStatusCode` | Status code of the response |
| `$metadata.requestId` | Value of `x-amz-request-id` |
| `$metadata.extendedRequestId` | Value of `x-amz-id-2` |
| `$metadata.cfId` | Value of `x-amz-cf-id` |
| `$metadata.attempts` | Number of attempts made |
| `$metadata.totalRetryDelay` | Time spent waiting between retries, in milliseconds |
| `$response` | The raw response: `{ statusCode, headers, body }` |

All the other elements of the error response, such as `Key`, `BucketName` or `HostId`, are copied to the error as
they are.

These subclasses of `S3ServiceError` are exported: `AccessDenied`, `AnnotationLimitExceeded`,
`AnnotationNameTooLong`, `BucketAlreadyExists`, `BucketAlreadyOwnedByYou`, `EncryptionTypeMismatch`,
`IdempotencyParameterMismatch`, `InvalidAnnotationName`, `InvalidObjectState`, `InvalidPrefix`, `InvalidRequest`,
`InvalidWriteOffset`, `NoSuchAnnotation`, `NoSuchBucket`, `NoSuchKey`, `NoSuchPart`, `NoSuchUpload`, `NotFound`,
`ObjectAlreadyInActiveTierError`, `ObjectNotInActiveTierError`, `TooManyParts` and `UnsupportedMediaType`.

## Differences from the AWS SDK

The requests and the results are the same of the AWS SDK: `test/parity.test.ts` sends every operation with both
clients and compares them. The behavior differs in a few places, mostly to avoid work that is not needed.

- **The payload is not always hashed.** The SHA-256 of the content is included in the signature only over plain HTTP,
  and for the configuration documents. Over TLS the content of the objects is already protected from tampering by TLS
  and by its checksum, and hashing it is by far the most expensive part of an upload. Use `payloadSigning: 'always'`
  if a bucket policy requires it: the streams are then sent in
  [signed chunks](https://docs.aws.amazon.com/AmazonS3/latest/developerguide/sigv4-streaming.html), except to the
  Multi-Region Access Points, where their content is still not signed.
- **`Expect: 100-continue` is not sent**, as undici does not support it: the body of a rejected upload can be sent
  anyway.
- **Requests with a stream as the body are not retried**, because the stream can't be read again. Use a `Buffer`, a
  `Blob` or `upload()`.
- **The checksum of a range is not verified**, unless it is a whole part requested with `PartNumber`.
- **The `XXHASH*` checksums need an implementation** in the `checksumAlgorithms` option. All the others are built in.
- **SigV4a is built in.** It is required by the Multi-Region Access Points, and there is no CRT to install.

## Performance

Compared with `@aws-sdk/client-s3` 3.1191.0 on Node.js 24.18.0 and an Apple Silicon laptop, over plain HTTP.

The first table uses a fake server that does nothing, to measure the clients (`npm run bench`):

| Operation | AWS SDK | fast-s3 | Speedup |
| --- | ---: | ---: | ---: |
| `headObject` | 8,422 op/s | 65,712 op/s | 7.8x |
| `getObject`, 1 KB | 8,067 op/s | 54,522 op/s | 6.8x |
| `putObject`, 1 KB | 7,716 op/s | 61,434 op/s | 8.0x |
| `getObject`, 1 MB | 2,445 op/s | 5,351 op/s | 2.2x |
| `putObject`, 1 MB | 1,531 op/s | 1,947 op/s | 1.3x |
| `listObjectsV2`, 1000 keys | 179 op/s | 1,184 op/s | 6.6x |
| Presigned URL | 11,548 op/s | 359,205 op/s | 31x |

With a real server, rustfs (`npm run bench:rustfs`), reads of small objects are 6-8x faster. Writes and lists have the
same throughput with both clients, because the server is the bottleneck: what changes is the CPU time used by the client.

| Operation | Speedup | Less client CPU |
| --- | ---: | ---: |
| `headObject` | 7.7x | 8.7x |
| `getObject`, 1 KB | 6.3x | 5.9x |
| `putObject`, 1 KB | 1.0x | 4.9x |
| `getObject`, 1 MB | 1.9x | 1.7x |
| `listObjectsV2`, 1000 keys | 1.0x | 5.1x |
| `upload`, 64 MB | 1.05x | 1.3x |

Over a real network the latency of the service dominates, so expect lower CPU usage rather than faster responses.

## Development

The sources run directly with the type stripping of Node.js, only the release is compiled.

| Command | Description |
| --- | --- |
| `npm test` | Runs the tests. It downloads and starts rustfs, unless `S3_ENDPOINT`, `S3_ACCESS_KEY` and `S3_SECRET_KEY` are set |
| `npm run typecheck` | Checks the types |
| `npm run rustfs` | Keeps a rustfs server running on port 9000 |
| `npm run bench` | Runs the benchmarks against a fake server |
| `npm run bench:rustfs` | Runs the benchmarks against rustfs |
| `npm run build` | Compiles the package in `dist` |
| `npm run test:dist` | Verifies the package that would be published |
| `npm run codegen` | Regenerates `src/generated` from `codegen/s3.json`, the official model of S3 |

## License

Apache-2.0, see [LICENSE](LICENSE) and [NOTICE](NOTICE).
