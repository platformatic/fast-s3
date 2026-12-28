import assert from 'node:assert/strict'

/** Decodes aws-chunked, verifying the framing. */
export function decode (body: Buffer): { data: Buffer, trailer: string } {
  const chunks: Buffer[] = []
  for (let i = 0; ;) {
    const eol = body.indexOf('\r\n', i)
    assert.notEqual(eol, -1)
    const size = parseInt(body.toString('latin1', i, eol), 16)
    assert.ok(Number.isInteger(size) && size >= 0)
    i = eol + 2
    if (size === 0) return { data: Buffer.concat(chunks), trailer: body.toString('latin1', i) }
    chunks.push(body.subarray(i, i + size))
    assert.equal(body.toString('latin1', i + size, i + size + 2), '\r\n')
    i += size + 2
  }
}
