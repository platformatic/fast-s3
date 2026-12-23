/**
 * Buffers which are used for a request and then given back, to be used by the next one.
 *
 * The large buffers are allocated outside of the heap of V8, which frees them only when it collects
 * the small objects that own them. A process which allocates a lot of them and little else spends
 * most of its time in major collections.
 */
const MIN_SIZE = 64 * 1024
const MAX_RETAINED = 64 * 1024 * 1024
const IDLE = 10_000

const free = new Map<number, Buffer[]>()
let retained = 0
let used = false
let timer: NodeJS.Timeout | undefined

/** Returns a buffer of exactly this size, whose content is undefined. */
export function acquire (size: number): Buffer {
  const buffer = free.get(size)?.pop()
  if (buffer === undefined) return Buffer.allocUnsafeSlow(size)
  retained -= size
  used = true
  return buffer
}

/** Gives back a buffer returned by {@link acquire}, which must not be used anymore. */
export function release (buffer: Buffer): void {
  const size = buffer.length
  if (size < MIN_SIZE || retained + size > MAX_RETAINED) return
  const list = free.get(size)
  if (list === undefined) free.set(size, [buffer])
  else list.push(buffer)
  retained += size
  used = true
  // The memory is not kept forever by a process which does not upload anymore
  timer ??= setInterval(trim, IDLE).unref()
}

function trim (): void {
  if (used) {
    used = false
    return
  }
  free.clear()
  retained = 0
  clearInterval(timer)
  timer = undefined
}

/** Size of the buffer to ask for some content, so that the buffers can be shared by contents of similar size. */
export function capacity (size: number, max: number): number {
  let result = MIN_SIZE
  while (result < size) result *= 2
  return Math.min(result, Math.max(max, size))
}

/** Number of bytes which are kept at the moment. */
export function retainedBytes (): number {
  return retained
}
