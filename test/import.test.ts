import { test } from 'node:test'
import assert from 'node:assert/strict'
import { execFile } from 'node:child_process'
import { promisify } from 'node:util'

// In another process, as the tests import undici
test('importing the client does not change the global fetch()', async () => {
  // The client goes first, as importing node:http can set the dispatcher of Node.js
  const code = `
    const { S3Client } = await import(${JSON.stringify(new URL('../src/index.ts', import.meta.url).href)})
    const changed = [1, 2].some((version) => Symbol.for('undici.globalDispatcher.' + version) in globalThis)
    const { createServer } = await import('node:http')
    const { once } = await import('node:events')
    const server = createServer((req, res) => { req.resume().on('end', () => res.end('ok')) }).listen(0, '127.0.0.1')
    await once(server, 'listening')
    const endpoint = 'http://127.0.0.1:' + server.address().port
    const s3 = new S3Client({ endpoint, region: 'us-east-1', forcePathStyle: true, credentials: { accessKeyId: 'a', secretAccessKey: 'b' } })
    const { Body } = await s3.getObject({ Bucket: 'bucket', Key: 'key' })
    const object = await Body.text()
    const response = await fetch(endpoint, { method: 'POST', body: 'hello', headers: { 'content-length': '5' } })
    console.log(JSON.stringify({ changed, object, fetched: await response.text() }))
    process.exit(0)
  `
  // With a proxy in the environment Node.js sets the dispatcher at startup
  const env = { ...process.env, NODE_USE_ENV_PROXY: '0', NODE_OPTIONS: '' }
  const { stdout } = await promisify(execFile)(process.execPath, ['--input-type=module', '-e', code], { env })
  assert.deepEqual(JSON.parse(stdout), { changed: false, object: 'ok', fetched: 'ok' })
})
