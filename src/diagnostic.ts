import { tracingChannel } from 'node:diagnostics_channel'
import type { TracingChannel } from 'node:diagnostics_channel'
import type { S3Client } from './client.ts'
import type { RequestOptions } from './types.ts'
import type { UploadInput, UploadOptions, UploadOutput } from './upload.ts'

/** The context of the events of `plt:fast-s3:operation`. */
export interface OperationEvent {
  client: S3Client
  /** Name of the operation in the API of S3, such as `GetObject`. */
  operation: string
  input: any
  options: RequestOptions | undefined
  /** Set when the operation succeeds. */
  result?: any
  /** Set when the operation fails, after the last attempt. */
  error?: unknown
}

/** The context of the events of `plt:fast-s3:upload`. */
export interface UploadEvent {
  client: S3Client
  input: UploadInput
  options: UploadOptions | undefined
  /** Set when the upload succeeds. */
  result?: UploadOutput
  /** Set when the upload fails. */
  error?: unknown
}

/** Traces each operation, with all its attempts. */
export const operationChannel = tracingChannel<OperationEvent>('plt:fast-s3:operation')

/** Traces each call to `upload()`. The operations it sends run in its context. */
export const uploadChannel = tracingChannel<UploadEvent>('plt:fast-s3:upload')

/** Publishes the events of a promise which settled, in the order of `tracePromise()`. */
export function publishSettled<T extends object> (channel: TracingChannel<T>, context: T, failed: boolean): void {
  if (failed) channel.error.publish(context)
  channel.asyncStart.publish(context)
  channel.asyncEnd.publish(context)
}
