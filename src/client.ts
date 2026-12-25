import { publishSettled, uploadChannel } from './diagnostic.ts'
import type { UploadEvent } from './diagnostic.ts'
import { GeneratedClient, operations } from './generated/client.ts'
import type { Operations } from './generated/client.ts'
import type { HeadBucketOutput, HeadBucketRequest, HeadObjectOutput, HeadObjectRequest } from './generated/types.ts'
import type { Operation } from './operation.ts'
import { createPresignedPost, presign } from './presign.ts'
import type { PresignedPost, PresignedPostInput, PresignOptions } from './presign.ts'
import { upload } from './upload.ts'
import type { UploadInput, UploadOptions, UploadOutput } from './upload.ts'
import { waitUntil } from './waiters.ts'
import type { WaitOptions } from './waiters.ts'

export type OperationName = keyof Operations
export type OperationInput<N extends OperationName> = Operations[N] extends Operation<infer I, any> ? I : never

const isMissing = (err: any): boolean => err?.$metadata?.httpStatusCode === 404

/**
 * A client for Amazon S3 and for all the compatible services.
 *
 * There is a method for each operation, with the same input and output of the AWS SDK.
 */
export class S3Client extends GeneratedClient {
  /** Creates a presigned URL for any operation, such as `getObject` or `putObject`. */
  presign<N extends OperationName> (operation: N, input: OperationInput<N>, options?: PresignOptions): Promise<string> {
    const op = operations[operation]
    if (op === undefined) return Promise.reject(new TypeError(`Unknown operation "${operation}"`))
    return presign(this, op, input, options)
  }

  /** Creates the fields of an HTML form that uploads a file directly to S3. */
  createPresignedPost (input: PresignedPostInput): Promise<PresignedPost> {
    return createPresignedPost(this, input)
  }

  /** Uploads content of any size, also when the size is unknown, in parallel parts if needed. */
  upload (input: UploadInput, options?: UploadOptions): Promise<UploadOutput> {
    if (uploadChannel.hasSubscribers) {
      const context: UploadEvent = { client: this, input, options }
      const promise = uploadChannel.start.runStores(context, traceUpload, undefined, context)
      uploadChannel.end.publish(context)
      return promise
    }
    return upload(this, input, options)
  }

  waitUntilBucketExists (input: HeadBucketRequest, options: WaitOptions): Promise<HeadBucketOutput> {
    return waitUntil(() => this.headBucket(input, options).catch(retryable), options)
  }

  async waitUntilBucketNotExists (input: HeadBucketRequest, options: WaitOptions): Promise<void> {
    await waitUntil(() => this.headBucket(input, options).then(() => undefined, missing), options)
  }

  waitUntilObjectExists (input: HeadObjectRequest, options: WaitOptions): Promise<HeadObjectOutput> {
    return waitUntil(() => this.headObject(input, options).catch(retryable), options)
  }

  async waitUntilObjectNotExists (input: HeadObjectRequest, options: WaitOptions): Promise<void> {
    await waitUntil(() => this.headObject(input, options).then(() => undefined, missing), options)
  }
}

async function traceUpload (context: UploadEvent): Promise<UploadOutput> {
  try {
    const result = context.result = await upload(context.client, context.input, context.options)
    publishSettled(uploadChannel, context, false)
    return result
  } catch (err) {
    context.error = err
    publishSettled(uploadChannel, context, true)
    throw err
  }
}

// Like in the AWS SDK all the errors are retried until the timeout, unless the request was not even sent
function retryable (err: any): undefined {
  if (err?.name === 'AbortError' || err?.$metadata === undefined) throw err
  return undefined
}

function missing (err: any): true | undefined {
  return isMissing(err) ? true : retryable(err)
}
